import json
import logging
import os
import re
import signal
import threading
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from confluent_kafka import Producer
from kubernetes import client, config, watch
from kubernetes.client.rest import ApiException
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("k8s-event-watcher")

TARGET_NAMESPACE = os.getenv("TARGET_NAMESPACE", "sandbox-apps")
KAFKA_BOOTSTRAP = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kubepulse-kafka-kafka-bootstrap.kafka.svc.cluster.local:9093",
)
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "k8s.events")
KAFKA_USERNAME = os.getenv("KAFKA_USERNAME", "k8s-event-watcher")
KAFKA_PASSWORD = os.environ["KAFKA_PASSWORD"]
KAFKA_CA_LOCATION = os.getenv("KAFKA_CA_LOCATION", "/etc/kafka/ca/ca.crt")
METRICS_PORT = int(os.getenv("METRICS_PORT", "8000"))

ABNORMAL_EVENT_REASONS = {"OOMKilling", "BackOff", "Failed", "Unhealthy", "Killing"}
ABNORMAL_WAITING_REASONS = {"CrashLoopBackOff", "ImagePullBackOff", "ErrImagePull", "OOMKilled"}
POD_HASH_RE = re.compile(r"-[a-z0-9]{8,10}-[a-z0-9]{5}$")
RS_HASH_RE = re.compile(r"-[a-z0-9]{8,10}$")

EVENTS_PRODUCED = Counter(
    "kubepulse_events_produced_total",
    "Total abnormal k8s events/pod transitions produced to Kafka",
    ["source", "reason"],
)
PRODUCE_ERRORS = Counter(
    "kubepulse_event_produce_errors_total",
    "Total Kafka delivery errors in k8s-event-watcher",
)

stop_event = threading.Event()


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
            "retries": 5,
            "linger.ms": 10,
        }
    )


def delivery_callback(err, msg):
    if err is not None:
        PRODUCE_ERRORS.inc()
        logger.error("Kafka delivery failed: %s", err)


def resolve_workload_from_pod(pod) -> str:
    labels = pod.metadata.labels or {}
    if labels.get("app"):
        return labels["app"]
    for ref in pod.metadata.owner_references or []:
        if ref.kind == "ReplicaSet":
            return RS_HASH_RE.sub("", ref.name)
        if ref.kind in ("StatefulSet", "DaemonSet", "Job"):
            return ref.name
    return POD_HASH_RE.sub("", pod.metadata.name)


def resolve_workload_name(core_v1: client.CoreV1Api, namespace: str, obj_name: str, kind: str) -> str:
    if kind == "Pod" and obj_name:
        try:
            pod = core_v1.read_namespaced_pod(name=obj_name, namespace=namespace)
            return resolve_workload_from_pod(pod)
        except ApiException:
            return POD_HASH_RE.sub("", obj_name)
    return POD_HASH_RE.sub("", obj_name or "unknown")


def produce_event(producer: Producer, namespace: str, workload: str, payload: dict, source: str, reason: str):
    key = f"{namespace}/{workload}"
    producer.produce(
        topic=KAFKA_TOPIC,
        key=key.encode("utf-8"),
        value=json.dumps(payload).encode("utf-8"),
        on_delivery=delivery_callback,
    )
    producer.poll(0)
    EVENTS_PRODUCED.labels(source=source, reason=reason).inc()
    logger.info("Produced %s event key=%s reason=%s", source, key, reason)


def watch_events_loop(core_v1: client.CoreV1Api, producer: Producer):
    resource_version = None
    while not stop_event.is_set():
        w = watch.Watch()
        try:
            if resource_version is None:
                initial = core_v1.list_namespaced_event(namespace=TARGET_NAMESPACE)
                resource_version = initial.metadata.resource_version
            stream = w.stream(
                core_v1.list_namespaced_event,
                namespace=TARGET_NAMESPACE,
                resource_version=resource_version,
                allow_watch_bookmarks=True,
                timeout_seconds=60,
            )
            for item in stream:
                if stop_event.is_set():
                    break
                ev_type = item.get("type")
                ev = item.get("object")
                if ev_type == "BOOKMARK":
                    resource_version = ev.metadata.resource_version
                    continue
                if ev and ev.metadata and ev.metadata.resource_version:
                    resource_version = ev.metadata.resource_version
                if not ev:
                    continue
                if ev.type != "Warning" and ev.reason not in ABNORMAL_EVENT_REASONS:
                    continue
                involved = ev.involved_object
                workload = resolve_workload_name(
                    core_v1,
                    TARGET_NAMESPACE,
                    involved.name if involved else "",
                    involved.kind if involved else "",
                )
                payload = {
                    "source": "k8s-event",
                    "namespace": TARGET_NAMESPACE,
                    "workload": workload,
                    "pod": involved.name if involved else None,
                    "kind": involved.kind if involved else None,
                    "event_type": ev.type,
                    "reason": ev.reason,
                    "message": ev.message,
                    "count": ev.count,
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                }
                produce_event(producer, TARGET_NAMESPACE, workload, payload, "event", ev.reason or "Unknown")
        except ApiException as exc:
            if exc.status == 410:
                logger.warning("Event watch 410 Gone; resetting resourceVersion")
                resource_version = None
            else:
                logger.error("Event watch ApiException: %s", exc)
                stop_event.wait(2)
        except Exception as exc:
            logger.error("Event watch error: %s", exc)
            stop_event.wait(2)
        finally:
            w.stop()


def watch_pods_loop(core_v1: client.CoreV1Api, producer: Producer):
    resource_version = None
    last_states = {}
    while not stop_event.is_set():
        w = watch.Watch()
        try:
            if resource_version is None:
                initial = core_v1.list_namespaced_pod(namespace=TARGET_NAMESPACE)
                resource_version = initial.metadata.resource_version
            stream = w.stream(
                core_v1.list_namespaced_pod,
                namespace=TARGET_NAMESPACE,
                resource_version=resource_version,
                allow_watch_bookmarks=True,
                timeout_seconds=60,
            )
            for item in stream:
                if stop_event.is_set():
                    break
                ev_type = item.get("type")
                pod = item.get("object")
                if ev_type == "BOOKMARK":
                    resource_version = pod.metadata.resource_version
                    continue
                if pod and pod.metadata and pod.metadata.resource_version:
                    resource_version = pod.metadata.resource_version
                if not pod or not pod.status:
                    continue
                workload = resolve_workload_from_pod(pod)
                for cs in pod.status.container_statuses or []:
                    reason = None
                    detail = None
                    if cs.state and cs.state.waiting and cs.state.waiting.reason in ABNORMAL_WAITING_REASONS:
                        reason = cs.state.waiting.reason
                        detail = cs.state.waiting.message
                    elif cs.last_state and cs.last_state.terminated and cs.last_state.terminated.reason == "OOMKilled":
                        reason = "OOMKilled"
                        detail = f"exitCode={cs.last_state.terminated.exit_code}"
                    if not reason:
                        continue
                    state_key = (pod.metadata.name, cs.name, reason, cs.restart_count)
                    if last_states.get(pod.metadata.name) == state_key:
                        continue
                    last_states[pod.metadata.name] = state_key
                    payload = {
                        "source": "pod-status",
                        "namespace": TARGET_NAMESPACE,
                        "workload": workload,
                        "pod": pod.metadata.name,
                        "container": cs.name,
                        "reason": reason,
                        "restart_count": cs.restart_count,
                        "message": detail,
                        "timestamp": datetime.now(timezone.utc).isoformat(),
                    }
                    produce_event(producer, TARGET_NAMESPACE, workload, payload, "pod", reason)
        except ApiException as exc:
            if exc.status == 410:
                logger.warning("Pod watch 410 Gone; resetting resourceVersion")
                resource_version = None
            else:
                logger.error("Pod watch ApiException: %s", exc)
                stop_event.wait(2)
        except Exception as exc:
            logger.error("Pod watch error: %s", exc)
            stop_event.wait(2)
        finally:
            w.stop()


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


def main():
    config.load_incluster_config()
    core_v1 = client.CoreV1Api()
    producer = build_producer()

    def handle_sig(signum, frame):
        logger.info("Received signal %s; shutting down cleanly...", signum)
        stop_event.set()

    signal.signal(signal.SIGTERM, handle_sig)
    signal.signal(signal.SIGINT, handle_sig)

    server = ThreadingHTTPServer(("0.0.0.0", METRICS_PORT), HealthMetricsHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    t_events = threading.Thread(target=watch_events_loop, args=(core_v1, producer), daemon=True)
    t_pods = threading.Thread(target=watch_pods_loop, args=(core_v1, producer), daemon=True)
    t_events.start()
    t_pods.start()

    stop_event.wait()
    server.shutdown()
    producer.flush(10)
    logger.info("Producer flushed. Exiting.")


if __name__ == "__main__":
    main()

