import json
import time
import uuid
from dataclasses import dataclass, field
from typing import Optional

TOPIC_EVENTS = "k8s.events"
TOPIC_LOGS = "k8s.error-logs"
TOPIC_ALERTS = "k8s.alerts"
ALL_SOURCES = {TOPIC_EVENTS, TOPIC_LOGS, TOPIC_ALERTS}
MAX_SAMPLE_LOGS = 5


class MalformedSignalError(ValueError):
    """Raised when a Kafka payload fails decoding or structure validation."""

    def __init__(self, reason: str, message: str = ""):
        self.reason = reason
        super().__init__(message or reason)


@dataclass
class WorkloadBuffer:
    workload: str
    namespace: str
    deployment: str
    first_seen_ms: int
    sources: set = field(default_factory=set)
    reasons: list = field(default_factory=list)
    sample_logs: list = field(default_factory=list)
    alert_names: list = field(default_factory=list)
    failure_types: list = field(default_factory=list)
    severities: list = field(default_factory=list)
    signal_count: int = 0


@dataclass
class ProcessResult:
    workload: str
    incident: Optional[dict] = None
    state: Optional[dict] = None
    collapsed: bool = False
    recovered: bool = False


def classify_failure_type(text: str) -> str:
    lowered = text.lower()
    if "oom" in lowered or "memoryerror" in lowered:
        return "OOMKilled"
    if "crashloop" in lowered or "backoff" in lowered:
        return "CrashLoopBackOff"
    if "imagepull" in lowered or "errimagepull" in lowered:
        return "ImagePullBackOff"
    if any(tok in lowered for tok in ("runtimeerror", "traceback", "exception", "error", "fatal")):
        return "RuntimeError"
    return "Unknown"


def pick_primary_failure_type(types: list[str]) -> str:
    priority = ["OOMKilled", "CrashLoopBackOff", "ImagePullBackOff", "RuntimeError", "Unknown"]
    for candidate in priority:
        if candidate in types:
            return candidate
    return "Unknown"


class CorrelationEngine:
    def __init__(self, window_sec: int = 60, debounce_sec: int = 20, cooldown_sec: int = 120):
        self.window_ms = window_sec * 1000
        self.debounce_ms = debounce_sec * 1000
        self.cooldown_ms = cooldown_sec * 1000
        self.buffers: dict[str, WorkloadBuffer] = {}
        self.cooldowns: dict[str, int] = {}

    @staticmethod
    def _parse_payload(source_topic: str, raw_bytes: Optional[bytes]) -> dict:
        if raw_bytes is None:
            raise MalformedSignalError("empty_payload", "Message value is None")
        try:
            text = raw_bytes.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise MalformedSignalError("invalid_utf8", str(exc)) from exc
        try:
            data = json.loads(text)
        except json.JSONDecodeError as exc:
            raise MalformedSignalError("invalid_json", str(exc)) from exc
        if not isinstance(data, dict):
            raise MalformedSignalError("expected_json_object", "Payload must be a JSON object")

        if source_topic == TOPIC_EVENTS and not (data.get("reason") or data.get("event_type")):
            raise MalformedSignalError("missing_event_fields", "Missing reason/event_type")
        if source_topic == TOPIC_LOGS and not (data.get("message") or data.get("log")):
            raise MalformedSignalError("missing_log_fields", "Missing message/log")
        if source_topic == TOPIC_ALERTS and not (data.get("alertname") or data.get("status")):
            raise MalformedSignalError("missing_alert_fields", "Missing alertname/status")
        return data

    @staticmethod
    def _extract_identity(key_str: Optional[str], data: dict) -> tuple[str, str, str]:
        if key_str and "/" in key_str:
            ns, dep = key_str.split("/", 1)
            return key_str, ns, dep

        k8s_meta = data.get("kubernetes") or {}
        labels = k8s_meta.get("labels") or {}
        ns = data.get("namespace") or k8s_meta.get("namespace_name") or "unknown"
        dep = (
            data.get("workload")
            or labels.get("app")
            or k8s_meta.get("container_name")
            or data.get("alertname")
            or "unknown"
        )
        return f"{ns}/{dep}", ns, dep

    def process_message(
        self,
        source_topic: str,
        key_str: Optional[str],
        raw_bytes: Optional[bytes],
        now_ms: Optional[int] = None,
    ) -> ProcessResult:
        now_ms = now_ms if now_ms is not None else int(time.time() * 1000)
        data = self._parse_payload(source_topic, raw_bytes)
        workload, ns, dep = self._extract_identity(key_str, data)

        if source_topic == TOPIC_ALERTS and str(data.get("status", "")).lower() == "resolved":
            self._clear_workload_cooldown(workload)
            self.buffers.pop(workload, None)
            state = {
                "workload": workload,
                "status": "RECOVERED",
                "incident_id": "",
                "failure_type": classify_failure_type(str(data.get("alertname", ""))),
                "signal_count": 0,
                "updated_at_ms": now_ms,
            }
            return ProcessResult(workload=workload, state=state, recovered=True)

        reason_hint = " ".join(
            str(x)
            for x in [
                data.get("reason", ""),
                data.get("alertname", ""),
                data.get("message", ""),
                data.get("log", ""),
            ]
            if x
        )
        failure_type = classify_failure_type(reason_hint)

        if self._in_cooldown(workload, now_ms):
            return ProcessResult(workload=workload, collapsed=True)

        if failure_type == "Unknown" and workload not in self.buffers:
            return ProcessResult(workload=workload)

        buf = self.buffers.get(workload)
        if buf is None or (now_ms - buf.first_seen_ms) > self.window_ms:
            buf = WorkloadBuffer(
                workload=workload,
                namespace=ns,
                deployment=dep,
                first_seen_ms=now_ms,
            )
            self.buffers[workload] = buf

        buf.sources.add(source_topic)
        buf.signal_count += 1
        buf.failure_types.append(failure_type)

        if source_topic == TOPIC_EVENTS and data.get("reason"):
            reason = str(data["reason"])
            if reason not in buf.reasons:
                buf.reasons.append(reason)
            buf.severities.append("CRITICAL" if failure_type in ("OOMKilled", "CrashLoopBackOff") else "WARNING")

        elif source_topic == TOPIC_LOGS:
            msg = str(data.get("message") or data.get("log") or "").strip()
            if msg and len(buf.sample_logs) < MAX_SAMPLE_LOGS:
                buf.sample_logs.append(msg[:500])
            buf.severities.append("CRITICAL" if failure_type == "OOMKilled" else "WARNING")

        elif source_topic == TOPIC_ALERTS:
            alert_name = str(data.get("alertname") or "Alert")
            if alert_name not in buf.alert_names:
                buf.alert_names.append(alert_name)
            sev = str(data.get("severity", "")).upper()
            buf.severities.append("CRITICAL" if sev == "CRITICAL" else "WARNING")

        if buf.sources == ALL_SOURCES:
            incident, state = self._finalize_buffer(workload, now_ms)
            return ProcessResult(workload=workload, incident=incident, state=state)

        return ProcessResult(workload=workload)

    def flush_due(self, now_ms: Optional[int] = None) -> list[ProcessResult]:
        now_ms = now_ms if now_ms is not None else int(time.time() * 1000)
        due_workloads = [
            wl
            for wl, buf in self.buffers.items()
            if (now_ms - buf.first_seen_ms) >= self.debounce_ms
        ]
        results = []
        for wl in due_workloads:
            buf = self.buffers.get(wl)
            if buf is None:
                continue
            primary_type = pick_primary_failure_type(buf.failure_types)
            if primary_type == "Unknown":
                self.buffers.pop(wl, None)
                continue
            if self._in_cooldown(wl, now_ms):
                self.buffers.pop(wl, None)
                results.append(ProcessResult(workload=wl, collapsed=True))
                continue
            incident, state = self._finalize_buffer(wl, now_ms)
            results.append(ProcessResult(workload=wl, incident=incident, state=state))
        return results

    def _in_cooldown(self, workload: str, now_ms: int) -> bool:
        expires_at = self.cooldowns.get(workload, 0)
        return now_ms < expires_at

    def _clear_workload_cooldown(self, workload: str) -> None:
        self.cooldowns.pop(workload, None)

    def _finalize_buffer(self, workload: str, now_ms: int) -> tuple[dict, dict]:
        buf = self.buffers.pop(workload)
        primary_type = pick_primary_failure_type(buf.failure_types)
        severity = "CRITICAL" if "CRITICAL" in buf.severities or primary_type in ("OOMKilled", "CrashLoopBackOff") else "WARNING"
        incident_id = str(uuid.uuid4())
        self.cooldowns[workload] = now_ms + self.cooldown_ms

        incident = {
            "incident_id": incident_id,
            "workload": buf.workload,
            "namespace": buf.namespace,
            "deployment": buf.deployment,
            "failure_type": primary_type,
            "severity": severity,
            "signal_count": buf.signal_count,
            "sources": sorted(buf.sources),
            "k8s_reasons": buf.reasons,
            "sample_error_logs": buf.sample_logs,
            "alert_names": buf.alert_names,
            "first_seen_ms": buf.first_seen_ms,
            "correlated_at_ms": now_ms,
        }
        state = {
            "workload": buf.workload,
            "status": "INCIDENT_OPEN",
            "incident_id": incident_id,
            "failure_type": primary_type,
            "signal_count": buf.signal_count,
            "updated_at_ms": now_ms,
        }
        return incident, state

