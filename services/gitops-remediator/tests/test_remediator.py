import sys
import types
from pathlib import Path
from unittest.mock import MagicMock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

try:
    import confluent_kafka  # noqa: F401
except Exception:
    ck = types.ModuleType("confluent_kafka")
    ck.Consumer = MagicMock
    ck.Producer = MagicMock
    ck.KafkaError = MagicMock()
    ck.OFFSET_BEGINNING = -2
    ck.TopicPartition = MagicMock
    sr = types.ModuleType("confluent_kafka.schema_registry")
    sr.SchemaRegistryClient = MagicMock
    avro_mod = types.ModuleType("confluent_kafka.schema_registry.avro")
    avro_mod.AvroDeserializer = MagicMock
    ser_mod = types.ModuleType("confluent_kafka.serialization")
    ser_mod.MessageField = MagicMock()
    ser_mod.SerializationContext = MagicMock
    sys.modules["confluent_kafka"] = ck
    sys.modules["confluent_kafka.schema_registry"] = sr
    sys.modules["confluent_kafka.schema_registry.avro"] = avro_mod
    sys.modules["confluent_kafka.serialization"] = ser_mod

try:
    import prometheus_client  # noqa: F401
except Exception:
    prom = types.ModuleType("prometheus_client")
    class _MetricVal:
        def __init__(self):
            self._val = 0
        def get(self):
            return self._val
        def inc(self, n=1):
            self._val += n
    class _Metric:
        def __init__(self, *a, **kw):
            self._children = {}
        def labels(self, **kw):
            key = tuple(sorted(kw.items()))
            if key not in self._children:
                self._children[key] = _MetricChild()
            return self._children[key]
        def observe(self, v):
            pass
    class _MetricChild:
        def __init__(self):
            self._value = _MetricVal()
        def inc(self, n=1):
            self._value.inc(n)
    prom.Counter = _Metric
    prom.Histogram = _Metric
    prom.CONTENT_TYPE_LATEST = "text/plain"
    prom.generate_latest = lambda: b""
    sys.modules["prometheus_client"] = prom

try:
    import github  # noqa: F401
except Exception:
    gh = types.ModuleType("github")
    gh.Github = MagicMock
    sys.modules["github"] = gh

try:
    import openai  # noqa: F401
except Exception:
    oa = types.ModuleType("openai")
    oa.OpenAI = MagicMock
    sys.modules["openai"] = oa

import main as remediator_main  # noqa: E402
from rca import generate_remediation_plan  # noqa: E402


def test_pre_llm_duplicate_pr_skips_groq_call():
    incident = {
        "incident_id": "11112222-3333-4444-5555-666677778888",
        "workload": "sandbox-apps/leaky-worker",
        "namespace": "sandbox-apps",
        "deployment": "leaky-worker",
        "failure_type": "OOMKilled",
        "severity": "CRITICAL",
        "signal_count": 3,
        "sources": ["k8s.alerts", "k8s.error-logs", "k8s.events"],
        "k8s_reasons": ["OOMKilling"],
        "sample_error_logs": ["ERROR: Memory allocation spike 80MiB"],
        "alert_names": ["SandboxPodOOMKilled"],
    }

    gh_client = MagicMock()
    gh_client.has_open_pr_for_deployment.return_value = True

    groq_client = MagicMock()
    producer = MagicMock()

    before = remediator_main.REMEDIATIONS_SKIPPED.labels(
        workload="sandbox-apps/leaky-worker",
        reason="duplicate_pr_github",
    )._value.get()

    remediator_main.handle_incident(
        incident=incident,
        workload_state={},
        gh_client=gh_client,
        producer=producer,
        rca_fn=lambda inc, yaml_str, path: generate_remediation_plan(
            inc, yaml_str, path, client=groq_client
        ),
    )

    after = remediator_main.REMEDIATIONS_SKIPPED.labels(
        workload="sandbox-apps/leaky-worker",
        reason="duplicate_pr_github",
    )._value.get()

    groq_client.chat.completions.create.assert_not_called()
    gh_client.get_file_contents.assert_not_called()
    gh_client.open_remediation_pr.assert_not_called()
    assert after == before + 1

