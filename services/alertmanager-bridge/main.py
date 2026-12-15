import json
import logging
import os
import re
from contextlib import asynccontextmanager

from confluent_kafka import Producer
from fastapi import FastAPI, Request, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("alertmanager-bridge")

KAFKA_BOOTSTRAP = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kubepulse-kafka-kafka-bootstrap.kafka.svc.cluster.local:9093",
)
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "k8s.alerts")
KAFKA_USERNAME = os.getenv("KAFKA_USERNAME", "alertmanager-bridge")
KAFKA_PASSWORD = os.environ["KAFKA_PASSWORD"]
KAFKA_CA_LOCATION = os.getenv("KAFKA_CA_LOCATION", "/etc/kafka/ca/ca.crt")

POD_HASH_RE = re.compile(r"-[a-z0-9]{8,10}-[a-z0-9]{5}$")

ALERTS_PRODUCED = Counter(
    "kubepulse_alerts_produced_total",
    "Total alerts produced to k8s.alerts",
    ["alertname", "status"],
)
PRODUCE_ERRORS = Counter(
    "kubepulse_alert_produce_errors_total",
    "Total Kafka delivery errors in alertmanager-bridge",
)

producer: Producer | None = None


def delivery_callback(err, msg):
    if err is not None:
        PRODUCE_ERRORS.inc()
        logger.error("Kafka delivery failed: %s", err)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global producer
    producer = Producer(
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
            "retries": 5,
            "linger.ms": 10,
        }
    )
    yield
    if producer is not None:
        logger.info("Flushing Kafka producer on shutdown...")
        producer.flush(10)


app = FastAPI(title="KubePulse Alertmanager Bridge", lifespan=lifespan)


def extract_namespace_workload(labels: dict) -> tuple[str, str]:
    namespace = labels.get("namespace") or "unknown"
    workload = (
        labels.get("deployment")
        or labels.get("app")
        or labels.get("workload")
    )
    if not workload and labels.get("pod"):
        workload = POD_HASH_RE.sub("", labels["pod"])
    if not workload:
        workload = labels.get("alertname", "unknown")
    return namespace, workload


@app.get("/healthz")
async def healthz():
    return {"status": "ok"}


@app.get("/metrics")
async def metrics():
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/webhook")
async def webhook(request: Request):
    body = await request.json()
    alerts = body.get("alerts", [])
    for alert in alerts:
        labels = alert.get("labels", {})
        annotations = alert.get("annotations", {})
        namespace, workload = extract_namespace_workload(labels)
        key = f"{namespace}/{workload}"
        payload = {
            "source": "alertmanager",
            "status": alert.get("status"),
            "alertname": labels.get("alertname"),
            "severity": labels.get("severity"),
            "namespace": namespace,
            "workload": workload,
            "pod": labels.get("pod"),
            "labels": labels,
            "annotations": annotations,
            "startsAt": alert.get("startsAt"),
            "endsAt": alert.get("endsAt"),
        }
        producer.produce(
            topic=KAFKA_TOPIC,
            key=key.encode("utf-8"),
            value=json.dumps(payload).encode("utf-8"),
            on_delivery=delivery_callback,
        )
        ALERTS_PRODUCED.labels(
            alertname=labels.get("alertname", "unknown"),
            status=alert.get("status", "unknown"),
        ).inc()
        logger.info("Produced alert key=%s alertname=%s status=%s", key, labels.get("alertname"), alert.get("status"))
    producer.poll(0)
    return {"received": len(alerts)}

