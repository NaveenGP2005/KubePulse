import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from correlator import (  # noqa: E402
    CorrelationEngine,
    MalformedSignalError,
    TOPIC_ALERTS,
    TOPIC_EVENTS,
    TOPIC_LOGS,
)


def test_three_way_correlation_collapse():
    engine = CorrelationEngine(window_sec=60, debounce_sec=20, cooldown_sec=120)
    t0 = 1_700_000_000_000

    r1 = engine.process_message(
        TOPIC_EVENTS,
        "sandbox-apps/leaky-worker",
        json.dumps({"reason": "OOMKilling", "namespace": "sandbox-apps", "workload": "leaky-worker"}).encode(),
        now_ms=t0,
    )
    assert r1.incident is None

    r2 = engine.process_message(
        TOPIC_LOGS,
        "sandbox-apps/leaky-worker",
        json.dumps({"message": "ERROR: Memory allocation spike 80MiB"}).encode(),
        now_ms=t0 + 2000,
    )
    assert r2.incident is None

    r3 = engine.process_message(
        TOPIC_ALERTS,
        "sandbox-apps/leaky-worker",
        json.dumps({"alertname": "SandboxPodOOMKilled", "status": "firing", "severity": "critical"}).encode(),
        now_ms=t0 + 5000,
    )
    assert r3.incident is not None
    assert r3.incident["workload"] == "sandbox-apps/leaky-worker"
    assert r3.incident["failure_type"] == "OOMKilled"
    assert r3.incident["severity"] == "CRITICAL"
    assert r3.incident["signal_count"] == 3
    assert r3.incident["sources"] == sorted([TOPIC_ALERTS, TOPIC_EVENTS, TOPIC_LOGS])
    assert r3.state is not None
    assert r3.state["status"] == "INCIDENT_OPEN"


def test_cooldown_deduplication():
    engine = CorrelationEngine(window_sec=60, debounce_sec=20, cooldown_sec=120)
    t0 = 1_700_000_000_000

    engine.process_message(
        TOPIC_EVENTS,
        "sandbox-apps/flaky-api",
        json.dumps({"reason": "BackOff"}).encode(),
        now_ms=t0,
    )
    due = engine.flush_due(now_ms=t0 + 25_000)
    assert len(due) == 1
    assert due[0].incident is not None

    dup = engine.process_message(
        TOPIC_EVENTS,
        "sandbox-apps/flaky-api",
        json.dumps({"reason": "CrashLoopBackOff"}).encode(),
        now_ms=t0 + 40_000,
    )
    assert dup.collapsed is True
    assert dup.incident is None


def test_malformed_payload_raises_for_dlq():
    engine = CorrelationEngine()

    with pytest.raises(MalformedSignalError) as exc_utf8:
        engine.process_message(TOPIC_EVENTS, "sandbox-apps/x", b"\xff\xfe\xfd")
    assert exc_utf8.value.reason == "invalid_utf8"

    with pytest.raises(MalformedSignalError) as exc_json:
        engine.process_message(TOPIC_LOGS, "sandbox-apps/x", b"{not-json")
    assert exc_json.value.reason == "invalid_json"

    with pytest.raises(MalformedSignalError) as exc_struct:
        engine.process_message(TOPIC_ALERTS, "sandbox-apps/x", b'{"unexpected": 123}')
    assert exc_struct.value.reason == "missing_alert_fields"


def test_resolved_alert_emits_recovered_state():
    engine = CorrelationEngine(window_sec=60, debounce_sec=20, cooldown_sec=120)
    t0 = 1_700_000_000_000

    engine.process_message(
        TOPIC_EVENTS,
        "sandbox-apps/leaky-worker",
        json.dumps({"reason": "OOMKilling"}).encode(),
        now_ms=t0,
    )
    engine.flush_due(now_ms=t0 + 25_000)

    resolved = engine.process_message(
        TOPIC_ALERTS,
        "sandbox-apps/leaky-worker",
        json.dumps({"alertname": "SandboxPodOOMKilled", "status": "resolved"}).encode(),
        now_ms=t0 + 50_000,
    )
    assert resolved.recovered is True
    assert resolved.state is not None
    assert resolved.state["status"] == "RECOVERED"
    assert resolved.state["workload"] == "sandbox-apps/leaky-worker"


def test_unclassified_event_does_not_overwrite_open_incident():
    engine = CorrelationEngine(window_sec=60, debounce_sec=20, cooldown_sec=120)
    t0 = 1_700_000_000_000

    # Standalone unclassified event should not emit an Unknown incident
    info_only = engine.process_message(
        TOPIC_EVENTS,
        "sandbox-apps/leaky-worker",
        json.dumps({"reason": "Killing", "message": "Stopping container"}).encode(),
        now_ms=t0,
    )
    assert info_only.incident is None
    assert engine.flush_due(now_ms=t0 + 25_000) == []

    # Real OOMKilled incident opens
    engine.process_message(
        TOPIC_EVENTS,
        "sandbox-apps/leaky-worker",
        json.dumps({"reason": "OOMKilling"}).encode(),
        now_ms=t0 + 30_000,
    )
    due = engine.flush_due(now_ms=t0 + 55_000)
    assert len(due) == 1
    assert due[0].incident["failure_type"] == "OOMKilled"

    # Subsequent unclassified event during cooldown is collapsed and never overwrites OOMKilled
    post_oom = engine.process_message(
        TOPIC_EVENTS,
        "sandbox-apps/leaky-worker",
        json.dumps({"reason": "Killing", "message": "Stopping container"}).encode(),
        now_ms=t0 + 60_000,
    )
    assert post_oom.collapsed is True
    assert post_oom.incident is None
    assert post_oom.state is None
    assert engine.flush_due(now_ms=t0 + 85_000) == []

