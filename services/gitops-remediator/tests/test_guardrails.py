import copy
import sys
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from guardrails import evaluate_guardrails  # noqa: E402

BASE_MANIFEST = """apiVersion: apps/v1
kind: Deployment
metadata:
  name: leaky-worker
  namespace: sandbox-apps
  labels:
    app: leaky-worker
spec:
  replicas: 1
  selector:
    matchLabels:
      app: leaky-worker
  template:
    metadata:
      labels:
        app: leaky-worker
    spec:
      containers:
        - name: leaky-worker
          image: kubepulse/sandbox-apps:0.1.0
          imagePullPolicy: IfNotPresent
          ports:
            - name: http
              containerPort: 8080
          resources:
            requests:
              cpu: 25m
              memory: 32Mi
            limits:
              cpu: 100m
              memory: 64Mi
---
apiVersion: v1
kind: Service
metadata:
  name: leaky-worker
  namespace: sandbox-apps
  labels:
    app: leaky-worker
spec:
  type: ClusterIP
  selector:
    app: leaky-worker
  ports:
    - name: http
      port: 8080
      targetPort: 8080
"""


def _ok_kubeconform(_yaml: str) -> tuple[bool, str]:
    return True, "ok"


def _make_incident(ns="sandbox-apps", dep="leaky-worker", ftype="OOMKilled"):
    return {
        "incident_id": "12345678-abcd-ef00-1111-222233334444",
        "workload": f"{ns}/{dep}",
        "namespace": ns,
        "deployment": dep,
        "failure_type": ftype,
        "signal_count": 3,
    }


def _patch_mem(limit="128Mi", req="64Mi") -> str:
    docs = list(yaml.safe_load_all(BASE_MANIFEST))
    docs[0]["spec"]["template"]["spec"]["containers"][0]["resources"]["limits"]["memory"] = limit
    docs[0]["spec"]["template"]["spec"]["containers"][0]["resources"]["requests"]["memory"] = req
    return yaml.safe_dump_all(docs, sort_keys=False)


def test_allowlist_rejects_non_sandbox_namespace():
    res = evaluate_guardrails(
        incident=_make_incident(ns="kafka", dep="kubepulse-kafka"),
        target_path="platform/strimzi/kafka-cluster.yaml",
        original_yaml=BASE_MANIFEST,
        plan={"action": "patch_memory", "patched_yaml": _patch_mem()},
        workload_state={},
        kubeconform_fn=_ok_kubeconform,
    )
    assert res.allowed is False
    assert res.rule == "allowlist_rejected"


def test_memory_cap_rejects_over_2x():
    res = evaluate_guardrails(
        incident=_make_incident(),
        target_path="apps/sandbox-apps/leaky-worker.yaml",
        original_yaml=BASE_MANIFEST,
        plan={"action": "patch_memory", "proposed_memory_limit_mi": 256, "patched_yaml": _patch_mem(limit="256Mi", req="64Mi")},
        workload_state={},
        kubeconform_fn=_ok_kubeconform,
    )
    assert res.allowed is False
    assert res.rule == "memory_cap_2x_exceeded"


def test_memory_cap_rejects_over_512mi():
    docs = list(yaml.safe_load_all(BASE_MANIFEST))
    docs[0]["spec"]["template"]["spec"]["containers"][0]["resources"]["limits"]["memory"] = "400Mi"
    orig_400 = yaml.safe_dump_all(docs, sort_keys=False)
    cand_600 = _patch_mem(limit="600Mi", req="128Mi")
    res = evaluate_guardrails(
        incident=_make_incident(),
        target_path="apps/sandbox-apps/leaky-worker.yaml",
        original_yaml=orig_400,
        plan={"action": "patch_memory", "proposed_memory_limit_mi": 600, "patched_yaml": cand_600},
        workload_state={},
        kubeconform_fn=_ok_kubeconform,
    )
    assert res.allowed is False
    assert res.rule == "memory_cap_512mi_exceeded"


def test_security_context_and_privileged_rejected():
    docs = list(yaml.safe_load_all(_patch_mem()))
    docs[0]["spec"]["template"]["spec"]["containers"][0]["securityContext"] = {"privileged": True}
    bad_yaml = yaml.safe_dump_all(docs, sort_keys=False)
    res = evaluate_guardrails(
        incident=_make_incident(),
        target_path="apps/sandbox-apps/leaky-worker.yaml",
        original_yaml=BASE_MANIFEST,
        plan={"action": "patch_memory", "proposed_memory_limit_mi": 128, "patched_yaml": bad_yaml},
        workload_state={},
        kubeconform_fn=_ok_kubeconform,
    )
    assert res.allowed is False
    assert res.rule == "privileged_forbidden"


def test_kubeconform_invalid_yaml_rejected():
    res = evaluate_guardrails(
        incident=_make_incident(),
        target_path="apps/sandbox-apps/leaky-worker.yaml",
        original_yaml=BASE_MANIFEST,
        plan={"action": "patch_memory", "proposed_memory_limit_mi": 128, "patched_yaml": _patch_mem()},
        workload_state={},
        kubeconform_fn=lambda _y: (False, "schema error: invalid field"),
    )
    assert res.allowed is False
    assert res.rule == "kubeconform_failed"


def test_duplicate_pr_skipped():
    res = evaluate_guardrails(
        incident=_make_incident(),
        target_path="apps/sandbox-apps/leaky-worker.yaml",
        original_yaml=BASE_MANIFEST,
        plan={"action": "patch_memory", "proposed_memory_limit_mi": 128, "patched_yaml": _patch_mem()},
        workload_state={"sandbox-apps/leaky-worker": {"status": "PR_OPENED", "failure_type": "OOMKilled"}},
        kubeconform_fn=_ok_kubeconform,
    )
    assert res.allowed is False
    assert res.rule == "duplicate_pr_state"


def test_valid_memory_bump_64_to_128_passes():
    res = evaluate_guardrails(
        incident=_make_incident(),
        target_path="apps/sandbox-apps/leaky-worker.yaml",
        original_yaml=BASE_MANIFEST,
        plan={"action": "patch_memory", "proposed_memory_limit_mi": 128, "patched_yaml": _patch_mem(limit="128Mi", req="64Mi")},
        workload_state={},
        has_open_pr_fn=lambda _dep: False,
        kubeconform_fn=_ok_kubeconform,
    )
    assert res.allowed is True
    assert res.rule == "passed"

