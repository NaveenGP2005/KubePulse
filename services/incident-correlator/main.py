import json
import logging
import os
import signal
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from confluent_kafka import Consumer, KafkaError, Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest

from correlator import (
    CorrelationEngine,
    MalformedSignalError,
    TOPIC_ALERTS,
    TOPIC_EVENTS,
    TOPIC_LOGS,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("incident-correlator")

KAFKA_BOOTSTRAP = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kubepulse-kafka-kafka-bootstrap.kafka.svc.cluster.local:9093",
)
SCHEMA_REGISTRY_URL = os.getenv(
    "SCHEMA_REGISTRY_URL",
    "http://schema-registry.kafka.svc.cluster.local:8081",
)
KAFKA_USERNAME = os.getenv("KAFKA_USERNAME", "incident-correlator")
KAFKA_PASSWORD = os.environ["KAFKA_PASSWORD"]
KAFKA_CA_LOCATION = os.getenv("KAFKA_CA_LOCATION", "/etc/kafka/ca/ca.crt")
GROUP_ID = os.getenv("KAFKA_GROUP_ID", "incident-correlator-cg")
INCIDENTS_TOPIC = os.getenv("INCIDENTS_TOPIC", "incidents.correlated")
STATE_TOPIC = os.getenv("STATE_TOPIC", "cluster.workload-state")
DLQ_TOPIC = os.getenv("DLQ_TOPIC", "telemetry.dlq")
METRICS_PORT = int(os.getenv("METRICS_PORT", "8000"))

WINDOW_SEC = int(os.getenv("CORRELATION_WINDOW_SEC", "60"))
DEBOUNCE_SEC = int(os.getenv("CORRELATION_DEBOUNCE_SEC", "20"))
COOLDOWN_SEC = int(os.getenv("INCIDENT_COOLDOWN_SEC", "120"))
AVRO_SCHEMA_PATH = os.getenv("AVRO_SCHEMA_PATH", "/app/schemas/correlated_incident_v1.avsc")

SIGNALS_INGESTED = Counter(
    "kubepulse_signals_ingested_total",
    "Raw telemetry signals ingested by topic and workload",
    ["source_topic", "workload"],
)
INCIDENTS_EMITTED = Counter(
    "kubepulse_incidents_emitted_total",
    "Correlated incidents emitted to incidents.correlated",
    ["workload", "failure_type"],
)
SIGNALS_COLLAPSED = Counter(
    "kubepulse_signals_collapsed_total",
    "Signals collapsed during cooldown or multi-source deduplication",
    ["workload"],
)
DLQ_MESSAGES = Counter(
    "kubepulse_dlq_messages_total",
    "Malformed records routed to telemetry.dlq",
    ["source_topic"],
)
CORRELATION_LATENCY = Histogram(
    "kubepulse_correlation_latency_seconds",
    "Elapsed time from first signal in window to incident emission",
)

running = True


def load_schema_str() -> str:
    return Path(AVRO_SCHEMA_PATH).read_text(encoding="utf-8")


def build_consumer() -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            "security.protocol": "SASL_SSL",
            "sasl.mechanism": "SCRAM-SHA-512",
            "sasl.username": KAFKA_USERNAME,
            "sasl.password": KAFKA_PASSWORD,
            "ssl.ca.location": KAFKA_CA_LOCATION,
            "group.id": GROUP_ID,
            "partition.assignment.strategy": "range",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "session.timeout.ms": 10000,
            "heartbeat.interval.ms": 3000,
        }
    )


def build_producer() -> Producer:
    return Producer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            "security.protocol": "SASL_SSL",
            "sasl.mechanism": "SCRAM-SHA-512",
            "sasl.username": KAFKA_USERNAME,
            "sasl.password": KAFKA_PASSWORD,
            "ssl.ca.location": KAFKA_CA_LOCATION,
            "acks": "all",
            "enable.idempotence": True,
            "partitioner": "murmur2_random",
            "compression.type": "lz4",
            "retries": 5,
            "linger.ms": 10,
        }
    )


def on_assign(consumer, partitions):
    assigned = [(p.topic, p.partition) for p in partitions]
    logger.info("[REBALANCE - ASSIGNED] %s", assigned)


def on_revoke(consumer, partitions):
    revoked = [(p.topic, p.partition) for p in partitions]
    logger.info("[REBALANCE - REVOKED] %s", revoked)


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


def emit_incident_and_state(
    producer: Producer,
    avro_serializer: AvroSerializer,
    incident: dict | None,
    state: dict | None,
):
    if incident is not None:
        key_bytes = incident["workload"].encode("utf-8")
        val_bytes = avro_serializer(
            incident,
            SerializationContext(INCIDENTS_TOPIC, MessageField.VALUE),
        )
        producer.produce(topic=INCIDENTS_TOPIC, key=key_bytes, value=val_bytes)
        INCIDENTS_EMITTED.labels(
            workload=incident["workload"],
            failure_type=incident["failure_type"],
        ).inc()
        latency_sec = max(0.0, (incident["correlated_at_ms"] - incident["first_seen_ms"]) / 1000.0)
        CORRELATION_LATENCY.observe(latency_sec)
        if incident["signal_count"] > 1:
            SIGNALS_COLLAPSED.labels(workload=incident["workload"]).inc(incident["signal_count"] - 1)
        logger.info(
            "Emitted CorrelatedIncident id=%s workload=%s failure_type=%s signals=%d sources=%s",
            incident["incident_id"],
            incident["workload"],
            incident["failure_type"],
            incident["signal_count"],
            incident["sources"],
        )

    if state is not None:
        producer.produce(
            topic=STATE_TOPIC,
            key=state["workload"].encode("utf-8"),
            value=json.dumps(state).encode("utf-8"),
        )
    producer.poll(0)


def route_to_dlq(producer: Producer, msg, reason: str):
    now_ms = str(int(time.time() * 1000))
    headers = [
        ("x-error-reason", reason.encode("utf-8")),
        ("x-source-topic", msg.topic().encode("utf-8")),
        ("x-original-partition", str(msg.partition()).encode("utf-8")),
        ("x-original-offset", str(msg.offset()).encode("utf-8")),
        ("x-failed-at-ms", now_ms.encode("utf-8")),
    ]
    producer.produce(
        topic=DLQ_TOPIC,
        key=msg.key(),
        value=msg.value(),
        headers=headers,
    )
    producer.flush(5)
    DLQ_MESSAGES.labels(source_topic=msg.topic()).inc()
    logger.warning(
        "Routed malformed message to %s topic=%s partition=%s offset=%s reason=%s",
        DLQ_TOPIC,
        msg.topic(),
        msg.partition(),
        msg.offset(),
        reason,
    )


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
    avro_serializer = AvroSerializer(sr_client, load_schema_str())
    engine = CorrelationEngine(
        window_sec=WINDOW_SEC,
        debounce_sec=DEBOUNCE_SEC,
        cooldown_sec=COOLDOWN_SEC,
    )
    consumer = build_consumer()
    producer = build_producer()

    consumer.subscribe([TOPIC_EVENTS, TOPIC_LOGS, TOPIC_ALERTS], on_assign=on_assign, on_revoke=on_revoke)
    logger.info("incident-correlator started (window=%ss, debounce=%ss, cooldown=%ss)", WINDOW_SEC, DEBOUNCE_SEC, COOLDOWN_SEC)

    has_uncommitted = False
    try:
        while running:
            for due in engine.flush_due():
                if due.collapsed:
                    SIGNALS_COLLAPSED.labels(workload=due.workload).inc()
                else:
                    emit_incident_and_state(producer, avro_serializer, due.incident, due.state)

            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    logger.error("Consumer error: %s", msg.error())
                continue

            key_str = msg.key().decode("utf-8", errors="replace") if msg.key() else None
            try:
                res = engine.process_message(msg.topic(), key_str, msg.value())
                SIGNALS_INGESTED.labels(source_topic=msg.topic(), workload=res.workload).inc()
                if res.collapsed:
                    SIGNALS_COLLAPSED.labels(workload=res.workload).inc()
                elif res.incident or res.state:
                    emit_incident_and_state(producer, avro_serializer, res.incident, res.state)
                consumer.commit(message=msg, asynchronous=False)
                has_uncommitted = False
            except MalformedSignalError as exc:
                route_to_dlq(producer, msg, exc.reason)
                consumer.commit(message=msg, asynchronous=False)
                has_uncommitted = False
            except Exception as exc:
                logger.exception("Unexpected processing failure: %s", exc)
                route_to_dlq(producer, msg, f"unexpected:{type(exc).__name__}")
                consumer.commit(message=msg, asynchronous=False)
                has_uncommitted = False
    finally:
        server.shutdown()
        producer.flush(10)
        if has_uncommitted:
            try:
                consumer.commit(asynchronous=False)
            except Exception:
                pass
        consumer.close()
        logger.info("[SHUTDOWN] Clean consumer.close() complete")


if __name__ == "__main__":
    main()

