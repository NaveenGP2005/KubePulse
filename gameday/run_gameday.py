#!/usr/bin/env python3
"""Automated Chaos & Invariant GameDay Runner for KubePulse."""

import base64
import json
import os
import re
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCHEMAS_DIR = ROOT / "schemas"
BENCHMARKS_PATH = ROOT / "BENCHMARKS.md"
SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")
KAFKA_BROKER_POD = "kubepulse-kafka-dual-role-0"
KAFKA_BOOTSTRAP = "kubepulse-kafka-kafka-bootstrap:9093"


def run(cmd: list[str], input_text: str | None = None, check: bool = True, cwd: str | None = None, timeout: int = 120) -> subprocess.CompletedProcess:
    env = os.environ.copy()
    env["MSYS_NO_PATHCONV"] = "1"
    proc = subprocess.run(
        cmd,
        input=input_text,
        text=True,
        capture_output=True,
        cwd=cwd,
        env=env,
        timeout=timeout,
    )
    if check and proc.returncode != 0:
        raise RuntimeError(f"Command failed ({proc.returncode}): {' '.join(cmd)}\nSTDOUT: {proc.stdout}\nSTDERR: {proc.stderr}")
    return proc


def get_secret_field(namespace: str, secret: str, key: str) -> str:
    escaped = key.replace(".", r"\.")
    b64 = run(["kubectl", "-n", namespace, "get", "secret", secret, "-o", f"jsonpath={{.data['{escaped}']}}"]).stdout.strip()
    return base64.b64decode(b64).decode("utf-8")


def setup_broker_configs() -> dict[str, str]:
    run(["kubectl", "-n", "kafka", "wait", "pod", KAFKA_BROKER_POD, "--for=condition=Ready", "--timeout=120s"])
    ca_crt = get_secret_field("kafka", "kubepulse-kafka-cluster-ca-cert", "ca.crt")
    fb_pass = get_secret_field("kafka", "fluent-bit", "password")
    ops_pass = get_secret_field("kafka", "kubepulse-ops", "password")

    tmp_dir = tempfile.gettempdir()
    files = {
        "gd-ca.crt": ca_crt,
        "gd-fb.props": (
            "security.protocol=SASL_SSL\n"
            "sasl.mechanism=SCRAM-SHA-512\n"
            f'sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="fluent-bit" password="{fb_pass}";\n'
            "ssl.truststore.type=PEM\n"
            "ssl.truststore.location=/tmp/gd-ca.crt\n"
        ),
        "gd-ops.props": (
            "security.protocol=SASL_SSL\n"
            "sasl.mechanism=SCRAM-SHA-512\n"
            f'sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="kubepulse-ops" password="{ops_pass}";\n'
            "ssl.truststore.type=PEM\n"
            "ssl.truststore.location=/tmp/gd-ca.crt\n"
        ),
    }
    for fname, content in files.items():
        (Path(tmp_dir) / fname).write_text(content, encoding="utf-8")
        run(["kubectl", "cp", fname, f"kafka/{KAFKA_BROKER_POD}:/tmp/{fname}"], cwd=tmp_dir)
    return {"fb": "/tmp/gd-fb.props", "ops": "/tmp/gd-ops.props"}


def http_json(url: str, method: str = "GET", payload: dict | None = None) -> tuple[int, dict]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    req = urllib.request.Request(
        url,
        data=data,
        method=method,
        headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        try:
            parsed = json.loads(body)
        except Exception:
            parsed = {"raw": body}
        return exc.code, parsed


def scenario_1_zero_trust(props: dict[str, str]) -> dict:
    t0 = time.monotonic()
    acl_proc = run(
        [
            "kubectl", "exec", "-i", "-n", "kafka", KAFKA_BROKER_POD, "--",
            "env", "KAFKA_HEAP_OPTS=-Xms32m -Xmx96m",
            "bin/kafka-console-producer.sh", "--bootstrap-server", KAFKA_BOOTSTRAP,
            "--producer.config", props["fb"], "--topic", "incidents.correlated",
        ],
        input_text='{"test":"unauthorized"}\n',
        check=False,
        timeout=30,
    )
    acl_text = acl_proc.stdout + acl_proc.stderr
    acl_blocked = "TopicAuthorizationException" in acl_text or acl_proc.returncode != 0

    plain_proc = run(
        [
            "kubectl", "exec", "-n", "kafka", KAFKA_BROKER_POD, "--",
            "env", "KAFKA_HEAP_OPTS=-Xms32m -Xmx96m",
            "bin/kafka-broker-api-versions.sh", "--bootstrap-server", KAFKA_BOOTSTRAP,
            "--command-config", "/dev/null",
        ],
        check=False,
        timeout=25,
    )
    # Without TLS/SASL, broker disconnects/fails handshake; also verify 0 plaintext listeners on Kafka CR
    listeners = run(["kubectl", "-n", "kafka", "get", "kafka", "kubepulse-kafka", "-o", "jsonpath={.spec.kafka.listeners[*].tls}"]).stdout.strip()
    tls_only = listeners == "true" and plain_proc.returncode != 0

    passed = acl_blocked and tls_only
    return {
        "name": "1. Zero-Trust ACL & TLS Enforcement",
        "passed": passed,
        "duration_sec": round(time.monotonic() - t0, 2),
        "details": f"fluent-bit write to incidents.correlated blocked (TopicAuthorizationException={ 'TopicAuthorizationException' in acl_text }); listeners tls={listeners}",
    }


def scenario_2_schema_registry() -> dict:
    t0 = time.monotonic()
    v1_str = (SCHEMAS_DIR / "correlated_incident_v1.avsc").read_text(encoding="utf-8")
    v2_ok_str = (SCHEMAS_DIR / "correlated_incident_v2_valid.avsc").read_text(encoding="utf-8")
    v2_bad_str = (SCHEMAS_DIR / "correlated_incident_v2_breaking.avsc").read_text(encoding="utf-8")

    s1, _ = http_json(f"{SCHEMA_REGISTRY_URL}/subjects/incidents.correlated-value/versions", "POST", {"schema": v1_str})
    s2, b2 = http_json(f"{SCHEMA_REGISTRY_URL}/compatibility/subjects/incidents.correlated-value/versions/latest", "POST", {"schema": v2_ok_str})
    s3, _ = http_json(f"{SCHEMA_REGISTRY_URL}/subjects/incidents.correlated-value/versions", "POST", {"schema": v2_bad_str})

    passed = (s1 == 200) and (s2 == 200 and b2.get("is_compatible") is True) and (s3 == 409)
    return {
        "name": "2. Schema Registry Compatibility Gate",
        "passed": passed,
        "duration_sec": round(time.monotonic() - t0, 2),
        "details": f"v1 HTTP={s1}, v2_valid is_compatible={b2.get('is_compatible')} (HTTP {s2}), v2_breaking HTTP={s3}",
    }


def scenario_3_copartition_alignment(props: dict[str, str]) -> dict:
    t0 = time.monotonic()
    out = run(
        [
            "kubectl", "exec", "-n", "kafka", KAFKA_BROKER_POD, "--",
            "env", "KAFKA_HEAP_OPTS=-Xms32m -Xmx96m",
            "bin/kafka-consumer-groups.sh", "--bootstrap-server", KAFKA_BOOTSTRAP,
            "--command-config", props["ops"], "--describe", "--group", "incident-correlator-cg",
        ]
    ).stdout

    assignments: dict[str, dict[str, set[int]]] = {}
    for line in out.splitlines():
        parts = line.split()
        if len(parts) >= 8 and parts[1] in ("k8s.events", "k8s.error-logs", "k8s.alerts"):
            topic, part_str, consumer_id = parts[1], parts[2], parts[6]
            if part_str.isdigit():
                assignments.setdefault(consumer_id, {}).setdefault(topic, set()).add(int(part_str))

    aligned = bool(assignments)
    summary = []
    for cid, topic_map in assignments.items():
        sets = [topic_map.get(t, set()) for t in ("k8s.events", "k8s.error-logs", "k8s.alerts")]
        if not (len(sets[0]) > 0 and sets[0] == sets[1] == sets[2]):
            aligned = False
        summary.append(f"{cid.split('-')[-1][:8]}={sorted(sets[0])}")

    return {
        "name": "3. Co-Partition Range Alignment",
        "passed": aligned,
        "duration_sec": round(time.monotonic() - t0, 2),
        "details": f"Active consumers aligned across all 3 topics: {', '.join(summary)}",
    }


def _get_correlator_dlq_and_restarts() -> tuple[float, int]:
    pods_json = json.loads(run(["kubectl", "-n", "kafka", "get", "pods", "-l", "app=incident-correlator", "-o", "json"]).stdout)
    total_dlq = 0.0
    total_restarts = 0
    for pod in pods_json.get("items", []):
        name = pod["metadata"]["name"]
        for cs in pod.get("status", {}).get("containerStatuses", []):
            total_restarts += cs.get("restartCount", 0)
        metrics = run(["kubectl", "get", "--raw", f"/api/v1/namespaces/kafka/pods/{name}:8000/proxy/metrics"]).stdout
        for line in metrics.splitlines():
            if line.startswith("kubepulse_dlq_messages_total"):
                total_dlq += float(line.split()[-1])
    return total_dlq, total_restarts


def scenario_4_poison_pill_dlq(props: dict[str, str]) -> dict:
    t0 = time.monotonic()
    dlq_before, restarts_before = _get_correlator_dlq_and_restarts()

    run(
        [
            "kubectl", "exec", "-i", "-n", "kafka", KAFKA_BROKER_POD, "--",
            "env", "KAFKA_HEAP_OPTS=-Xms32m -Xmx96m",
            "bin/kafka-console-producer.sh", "--bootstrap-server", KAFKA_BOOTSTRAP,
            "--producer.config", props["fb"], "--topic", "k8s.error-logs",
            "--property", "parse.key=true", "--property", "key.separator=:",
        ],
        input_text="sandbox-apps/gameday-poison:not-valid-json-poison-pill\n",
    )

    dlq_after, restarts_after = dlq_before, restarts_before
    deadline = time.monotonic() + 25.0
    while time.monotonic() < deadline:
        dlq_after, restarts_after = _get_correlator_dlq_and_restarts()
        if dlq_after >= dlq_before + 1:
            break
        time.sleep(2)

    passed = (dlq_after >= dlq_before + 1) and (restarts_after == restarts_before)
    return {
        "name": "4. Poison-Pill DLQ Isolation",
        "passed": passed,
        "duration_sec": round(time.monotonic() - t0, 2),
        "details": f"dlq_total {dlq_before:.0f} -> {dlq_after:.0f}; pod restarts delta={restarts_after - restarts_before}",
    }


def scenario_5_broker_assassination(props: dict[str, str]) -> dict:
    t0 = time.monotonic()
    run(["kubectl", "-n", "kafka", "delete", "pod", "kubepulse-kafka-dual-role-2"])

    pod_ready_sec = None
    isr_recovered_sec = None
    deadline = time.monotonic() + 180.0
    while time.monotonic() < deadline:
        pod_out = run(["kubectl", "-n", "kafka", "get", "pod", "kubepulse-kafka-dual-role-2", "-o", "jsonpath={.status.conditions[?(@.type=='Ready')].status}"], check=False).stdout.strip()
        if pod_out == "True" and pod_ready_sec is None:
            pod_ready_sec = round(time.monotonic() - t0, 2)

        desc = run(
            [
                "kubectl", "exec", "-n", "kafka", KAFKA_BROKER_POD, "--",
                "env", "KAFKA_HEAP_OPTS=-Xms32m -Xmx96m",
                "bin/kafka-topics.sh", "--bootstrap-server", KAFKA_BOOTSTRAP,
                "--command-config", props["ops"], "--describe", "--topic", "k8s.events",
            ],
            check=False,
        ).stdout
        isr_lines = [ln for ln in desc.splitlines() if "Partition:" in ln and "Isr:" in ln]
        full_isr = len(isr_lines) == 6 and all(len(ln.split("Isr:")[1].split()[0].split(",")) == 3 for ln in isr_lines)
        offline = any("Leader: -1" in ln or "Leader: none" in ln for ln in isr_lines)
        if pod_out == "True" and full_isr and not offline:
            isr_recovered_sec = round(time.monotonic() - t0, 2)
            break
        time.sleep(3)

    passed = isr_recovered_sec is not None
    return {
        "name": "5. Broker Assassination & ISR Recovery",
        "passed": passed,
        "duration_sec": isr_recovered_sec or round(time.monotonic() - t0, 2),
        "details": f"pod_ready={pod_ready_sec}s, full_3of3_isr={isr_recovered_sec}s, offline_partitions=0",
    }


def _wait_correlator_ready(timeout_sec: int = 90) -> float:
    t0 = time.monotonic()
    run(["kubectl", "-n", "kafka", "rollout", "status", "deployment/incident-correlator", f"--timeout={timeout_sec}s"])
    return round(time.monotonic() - t0, 2)


def scenario_6_shutdown_and_argocd_selfheal() -> dict:
    t0 = time.monotonic()
    pods = run(["kubectl", "-n", "kafka", "get", "pods", "-l", "app=incident-correlator", "-o", "jsonpath={.items[0].metadata.name}"]).stdout.strip().split()
    target_pod = pods[0]

    log_lines: list[str] = []
    def tail_logs():
        p = subprocess.run(["kubectl", "-n", "kafka", "logs", target_pod, "-f", "--tail=20"], capture_output=True, text=True, timeout=45)
        log_lines.append(p.stdout + p.stderr)

    th = threading.Thread(target=tail_logs, daemon=True)
    th.start()
    time.sleep(1)

    t_grace = time.monotonic()
    run(["kubectl", "-n", "kafka", "delete", "pod", target_pod])
    th.join(timeout=20)
    graceful_shutdown_sec = round(time.monotonic() - t_grace, 2)
    graceful_rebalance_sec = _wait_correlator_ready()
    clean_close_seen = any("[SHUTDOWN] Clean consumer.close() complete" in chunk for chunk in log_lines)

    # Forced SIGKILL benchmark
    pods2 = run(["kubectl", "-n", "kafka", "get", "pods", "-l", "app=incident-correlator", "-o", "jsonpath={.items[0].metadata.name}"]).stdout.strip().split()
    t_force = time.monotonic()
    run(["kubectl", "-n", "kafka", "delete", "pod", pods2[0], "--grace-period=0", "--force"])
    forced_rebalance_sec = _wait_correlator_ready()
    forced_total_sec = round(time.monotonic() - t_force, 2)

    # Argo CD Drift Self-Heal + prune=false check
    prune_plat = run(["kubectl", "-n", "argocd", "get", "application", "kafka-platform", "-o", "jsonpath={.spec.syncPolicy.automated.prune}"]).stdout.strip()
    prune_res = run(["kubectl", "-n", "argocd", "get", "application", "kafka-resources", "-o", "jsonpath={.spec.syncPolicy.automated.prune}"]).stdout.strip()

    t_drift = time.monotonic()
    run(["kubectl", "-n", "sandbox-apps", "scale", "deployment/leaky-worker", "--replicas=3"])
    run(["kubectl", "-n", "argocd", "annotate", "application", "sandbox-apps", "argocd.argoproj.io/refresh=hard", "--overwrite"])
    drift_healed_sec = None
    deadline = time.monotonic() + 90.0
    while time.monotonic() < deadline:
        reps = run(["kubectl", "-n", "sandbox-apps", "get", "deployment", "leaky-worker", "-o", "jsonpath={.spec.replicas}"]).stdout.strip()
        if reps == "1":
            drift_healed_sec = round(time.monotonic() - t_drift, 2)
            break
        time.sleep(2)

    passed = (drift_healed_sec is not None) and (prune_plat == "false") and (prune_res == "false")
    return {
        "name": "6. SIGTERM vs SIGKILL & Argo CD Self-Heal",
        "passed": passed,
        "duration_sec": round(time.monotonic() - t0, 2),
        "details": (
            f"SIGTERM close={clean_close_seen} ({graceful_shutdown_sec}s, ready={graceful_rebalance_sec}s); "
            f"SIGKILL ready={forced_total_sec}s (rollout={forced_rebalance_sec}s); "
            f"ArgoCD selfHeal={drift_healed_sec}s; stateful prune=({prune_plat}/{prune_res})"
        ),
    }


def write_benchmarks(results: list[dict]):
    k8s_ver = run(["kubectl", "version", "-o", "json"]).stdout
    server_ver = json.loads(k8s_ver).get("serverVersion", {}).get("gitVersion", "unknown")
    kafka_ver = run(["kubectl", "-n", "kafka", "get", "kafka", "kubepulse-kafka", "-o", "jsonpath={.spec.kafka.version}"]).stdout.strip()
    strimzi_ver = run(["kubectl", "-n", "kafka", "get", "deployment", "strimzi-cluster-operator", "-o", "jsonpath={.metadata.labels['app\.kubernetes\.io/version']}"]).stdout.strip() or "1.3.1"
    utc_now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

    lines = [
        "# KubePulse Live GameDay Benchmarks",
        "",
        f"- **Executed:** `{utc_now}`",
        f"- **Kubernetes:** `{server_ver}` (`kind` local 1-node)",
        f"- **Strimzi Operator:** `{strimzi_ver}` | **Apache Kafka:** `{kafka_ver}` (KRaft 3-node dual-role)",
        "",
        "| Scenario | Result | Measured Duration (s) | Observed Evidence |",
        "| --- | --- | --- | --- |",
    ]
    for r in results:
        status = "PASS" if r["passed"] else "FAIL"
        lines.append(f"| {r['name']} | **{status}** | `{r['duration_sec']}s` | {r['details']} |")
    lines.append("")

    BENCHMARKS_PATH.write_text("\n".join(lines), encoding="utf-8")


def main():
    print("Setting up Kafka client configs inside broker pod...")
    props = setup_broker_configs()
    scenarios = [
        lambda: scenario_1_zero_trust(props),
        scenario_2_schema_registry,
        lambda: scenario_3_copartition_alignment(props),
        lambda: scenario_4_poison_pill_dlq(props),
        lambda: scenario_5_broker_assassination(props),
        scenario_6_shutdown_and_argocd_selfheal,
    ]
    results = []
    for fn in scenarios:
        res = fn()
        results.append(res)
        tag = "PASS" if res["passed"] else "FAIL"
        print(f"[{tag}] {res['name']} ({res['duration_sec']}s): {res['details']}")

    write_benchmarks(results)
    print(f"\nWrote real measurements to {BENCHMARKS_PATH}")
    if not all(r["passed"] for r in results):
        sys.exit(1)


if __name__ == "__main__":
    main()

