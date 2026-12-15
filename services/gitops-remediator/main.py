import json
import logging
import os
import signal
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from confluent_kafka import Consumer, KafkaError, OFFSET_BEGINNING, Producer, TopicPartition
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest

from github_pr import GitHubPRClient
from guardrails import evaluate_guardrails
from rca import RCACallError, generate_remediation_plan

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("gitops-remediator")

KAFKA_BOOTSTRAP = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kubepulse-kafka-kafka-bootstrap.kafka.svc.cluster.local:9093",
)
SCHEMA_REGISTRY_URL = os.getenv(
    "SCHEMA_REGISTRY_URL",
    "http://schema-registry.kafka.svc.cluster.local:8081",
)
KAFKA_USERNAME = os.getenv("KAFKA_USERNAME", "gitops-remediator")
KAFKA_PASSWORD = os.getenv("KAFKA_PASSWORD", "")
KAFKA_CA_LOCATION = os.getenv("KAFKA_CA_LOCATION", "/etc/kafka/ca/ca.crt")
GROUP_ID = os.getenv("KAFKA_GROUP_ID", "gitops-remediator-cg")
INCIDENTS_TOPIC = os.getenv("INCIDENTS_TOPIC", "incidents.correlated")
STATE_TOPIC = os.getenv("STATE_TOPIC", "cluster.workload-state")
STATE_PARTITIONS = int(os.getenv("STATE_PARTITIONS", "6"))
DRY_RUN = os.getenv("DRY_RUN", "false").lower() == "true"
METRICS_PORT = int(os.getenv("METRICS_PORT", "8001"))

PRS_OPENED = Counter(
    "kubepulse_prs_opened_total",
    "Total remediation PRs opened on GitHub",
    ["workload", "failure_type"],
)
REMEDIATIONS_SKIPPED = Counter(
    "kubepulse_remediations_skipped_total",
    "Total incidents skipped without opening a PR",
    ["workload", "reason"],
)
GUARDRAIL_REJECTIONS = Counter(
    "kubepulse_guardrail_rejections_total",
    "Total remediation plans blocked by safety guardrails",
    ["workload", "rule"],
)
GROQ_LATENCY = Histogram(
    "kubepulse_groq_latency_seconds",
    "Groq Structured Output RCA latency in seconds",
)
MTTR_SECONDS = Histogram(
    "kubepulse_mttr_seconds",
    "Mean Time To Recovery from first_seen_ms to RECOVERED state",
)

running = True


def build_kafka_common() -> dict:
    return {
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "security.protocol": "SASL_SSL",
        "sasl.mechanism": "SCRAM-SHA-512",
        "sasl.username": KAFKA_USERNAME,
        "sasl.password": os.environ["KAFKA_PASSWORD"],
        "ssl.ca.location": KAFKA_CA_LOCATION,
    }


def build_consumer() -> Consumer:
    cfg = build_kafka_common()
    cfg.update(
        {
            "group.id": GROUP_ID,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "partition.assignment.strategy": "cooperative-sticky",
            "session.timeout.ms": 10000,
            "heartbeat.interval.ms": 3000,
        }
    )
    return Consumer(cfg)


def build_producer() -> Producer:
    cfg = build_kafka_common()
    cfg.update(
        {
            "acks": "all",
            "enable.idempotence": True,
            "partitioner": "murmur2_random",
            "retries": 5,
            "linger.ms": 10,
        }
    )
    return Producer(cfg)


def hydrate_workload_state(consumer: Consumer) -> dict[str, dict]:
    state: dict[str, dict] = {}
    partitions = [TopicPartition(STATE_TOPIC, p, OFFSET_BEGINNING) for p in range(STATE_PARTITIONS)]
    targets: dict[int, int] = {}

    for tp in partitions:
        low, high = consumer.get_watermark_offsets(tp, timeout=10.0)
        if high > low:
            targets[tp.partition] = high - 1

    if not targets:
        logger.info("Hydration complete: %s is empty", STATE_TOPIC)
        return state

    consumer.assign(partitions)
    for tp in partitions:
        consumer.seek(tp)

    reached: set[int] = set()
    deadline = time.time() + 15.0
    while len(reached) < len(targets) and time.time() < deadline:
        msg = consumer.poll(0.5)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                reached.add(msg.partition())
            continue
        if msg.value():
            try:
                rec = json.loads(msg.value().decode("utf-8"))
                wl = rec.get("workload")
                if wl:
                    state[wl] = rec
            except Exception as exc:
                logger.warning("Skipping invalid state record during hydration: %s", exc)
        p = msg.partition()
        if p in targets and msg.offset() >= targets[p]:
            reached.add(p)

    consumer.unassign()
    logger.info("Hydrated %d workload state entries from %s", len(state), STATE_TOPIC)
    return state


class HealthMetricsHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/healthz":
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"ok")
        elif self.path == "/metrics":
            output = generate_latest()
            self.send_response(200)
            self.send_header("Content-Type", CONTENT_TYPE_LATEST)
            self.end_headers()
            self.wfile.write(output)
        else:
            self.send_response(404)
            self.end_headers()

    def log_message(self, format, *args):
        return


def handle_state_record(rec: dict, workload_state: dict[str, dict]):
    wl = rec.get("workload")
    if not wl:
        return
    prev = workload_state.get(wl)
    if rec.get("status") == "RECOVERED" and prev and prev.get("status") == "PR_OPENED":
        first_seen_ms = prev.get("first_seen_ms") or prev.get("updated_at_ms")
        updated_at_ms = rec.get("updated_at_ms") or int(time.time() * 1000)
        if first_seen_ms and updated_at_ms >= first_seen_ms:
            mttr_sec = (updated_at_ms - first_seen_ms) / 1000.0
            MTTR_SECONDS.observe(mttr_sec)
            logger.info("Workload %s RECOVERED! MTTR=%.2fs", wl, mttr_sec)
        workload_state[wl] = rec
    else:
        workload_state[wl] = rec


def handle_incident(
    incident: dict,
    workload_state: dict[str, dict],
    gh_client: GitHubPRClient,
    producer: Producer,
    rca_fn=generate_remediation_plan,
):
    workload = incident["workload"]
    namespace = incident["namespace"]
    deployment = incident["deployment"]
    failure_type = incident["failure_type"]
    target_path = f"apps/sandbox-apps/{deployment}.yaml"

    if namespace != "sandbox-apps":
        logger.warning("Allowlist blocked %s (%s) -> TRIAGE_ONLY", workload, failure_type)
        GUARDRAIL_REJECTIONS.labels(workload=workload, rule="allowlist_rejected").inc()
        REMEDIATIONS_SKIPPED.labels(workload=workload, reason="allowlist_rejected").inc()
        return

    existing = workload_state.get(workload) or {}
    if existing.get("status") == "PR_OPENED" and existing.get("failure_type") == failure_type:
        logger.info("Skipping duplicate PR for %s (%s)", workload, failure_type)
        REMEDIATIONS_SKIPPED.labels(workload=workload, reason="duplicate_pr_state").inc()
        return

    if gh_client.has_open_pr_for_deployment(deployment):
        logger.info("Pre-LLM skip: open GitHub PR already exists for %s", deployment)
        REMEDIATIONS_SKIPPED.labels(workload=workload, reason="duplicate_pr_github").inc()
        return

    try:
        original_yaml, file_sha = gh_client.get_file_contents(target_path)
    except Exception as exc:
        logger.error("Failed to fetch %s from GitHub: %s", target_path, exc)
        REMEDIATIONS_SKIPPED.labels(workload=workload, reason="github_fetch_failed").inc()
        return

    t0 = time.monotonic()
    try:
        plan = rca_fn(incident, original_yaml, target_path)
    except RCACallError:
        REMEDIATIONS_SKIPPED.labels(workload=workload, reason="groq_error").inc()
        return
    finally:
        GROQ_LATENCY.observe(time.monotonic() - t0)

    result = evaluate_guardrails(
        incident=incident,
        target_path=target_path,
        original_yaml=original_yaml,
        plan=plan,
        workload_state=workload_state,
    )
    if not result.allowed:
        logger.warning("Guardrail blocked %s: rule=%s reason=%s", workload, result.rule, result.reason)
        if result.rule in ("triage_only", "duplicate_pr_state", "duplicate_pr_github"):
            REMEDIATIONS_SKIPPED.labels(workload=workload, reason=result.rule).inc()
        else:
            GUARDRAIL_REJECTIONS.labels(workload=workload, rule=result.rule).inc()
            REMEDIATIONS_SKIPPED.labels(workload=workload, reason=result.rule).inc()
        return

    if DRY_RUN:
        logger.info("DRY_RUN=true: would open PR for %s (%s)", workload, failure_type)
        REMEDIATIONS_SKIPPED.labels(workload=workload, reason="dry_run").inc()
        return

    pr_number, pr_url = gh_client.open_remediation_pr(
        incident=incident,
        target_path=target_path,
        original_yaml=original_yaml,
        candidate_yaml=plan["patched_yaml"],
        file_sha=file_sha,
        plan=plan,
    )
    PRS_OPENED.labels(workload=workload, failure_type=failure_type).inc()

    now_ms = int(time.time() * 1000)
    new_state = {
        "workload": workload,
        "status": "PR_OPENED",
        "incident_id": incident["incident_id"],
        "failure_type": failure_type,
        "pr_number": pr_number,
        "pr_url": pr_url,
        "first_seen_ms": incident.get("first_seen_ms", now_ms),
        "updated_at_ms": now_ms,
    }
    workload_state[workload] = new_state
    producer.produce(
        topic=STATE_TOPIC,
        key=workload.encode("utf-8"),
        value=json.dumps(new_state).encode("utf-8"),
    )
    producer.flush(5)


def main():
    global running

    def handle_sig(signum, frame):
        global running
        logger.info("Received signal %s; initiating graceful shutdown...", signum)
        running = False

    signal.signal(signal.SIGTERM, handle_sig)
    signal.signal(signal.SIGINT, handle_sig)

    server = ThreadingHTTPServer(("0.0.0.0", METRICS_PORT), HealthMetricsHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()

    sr_client = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
    avro_deserializer = AvroDeserializer(sr_client)
    consumer = build_consumer()
    producer = build_producer()
    gh_client = GitHubPRClient()

    workload_state = hydrate_workload_state(consumer)
    consumer.subscribe([INCIDENTS_TOPIC, STATE_TOPIC])
    logger.info("gitops-remediator started (dry_run=%s)", DRY_RUN)

    try:
        while running:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    logger.error("Consumer error: %s", msg.error())
                continue

            if msg.topic() == STATE_TOPIC:
                if msg.value():
                    try:
                        rec = json.loads(msg.value().decode("utf-8"))
                        handle_state_record(rec, workload_state)
                    except Exception as exc:
                        logger.warning("Invalid state JSON on %s: %s", STATE_TOPIC, exc)
                consumer.commit(message=msg, asynchronous=False)
                continue

            if msg.topic() == INCIDENTS_TOPIC:
                try:
                    incident = avro_deserializer(
                        msg.value(),
                        SerializationContext(INCIDENTS_TOPIC, MessageField.VALUE),
                    )
                    if incident:
                        handle_incident(incident, workload_state, gh_client, producer)
                except Exception as exc:
                    logger.exception("Failed handling incident: %s", exc)
                consumer.commit(message=msg, asynchronous=False)
    finally:
        server.shutdown()
        producer.flush(10)
        consumer.close()
        logger.info("[SHUTDOWN] Clean consumer.close() complete")


if __name__ == "__main__":
    main()

