import os
import re
import subprocess
import tempfile
from dataclasses import dataclass
from typing import Callable, Optional

import yaml

ALLOWED_NAMESPACE = "sandbox-apps"
ALLOWED_PATH_RE = re.compile(r"^apps/sandbox-apps/[a-z0-9-]+(?:-[a-z0-9]+)*\.yaml$")
FORBIDDEN_KINDS = {"Role", "ClusterRole", "RoleBinding", "ClusterRoleBinding", "KafkaUser", "NetworkPolicy"}
MAX_MEMORY_LIMIT_MI = 512
KUBECONFORM_BIN = os.getenv("KUBECONFORM_BIN", "/usr/local/bin/kubeconform")
KUBECONFORM_CACHE = os.getenv("KUBECONFORM_CACHE", "/opt/kubeconform-cache")


@dataclass
class GuardrailResult:
    allowed: bool
    rule: str
    reason: str


def parse_memory_mi(value: str) -> int:
    s = str(value).strip()
    if s.endswith("Gi"):
        return int(float(s[:-2]) * 1024)
    if s.endswith("G"):
        return int(float(s[:-1]) * 1000)
    if s.endswith("Mi"):
        return int(float(s[:-2]))
    if s.endswith("M"):
        return int(float(s[:-1]))
    if s.endswith("Ki"):
        return max(1, int(float(s[:-2]) // 1024))
    if s.isdigit():
        return max(1, int(s) // (1024 * 1024))
    raise ValueError(f"Unsupported memory unit: {value}")


def run_kubeconform(candidate_yaml: str) -> tuple[bool, str]:
    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False, encoding="utf-8") as tmp:
        tmp.write(candidate_yaml)
        tmp_path = tmp.name
    try:
        cmd = [KUBECONFORM_BIN, "-strict", "-kubernetes-version", "1.33.0"]
        if KUBECONFORM_CACHE and os.path.isdir(KUBECONFORM_CACHE):
            cmd.extend(["-cache", KUBECONFORM_CACHE])
        cmd.append(tmp_path)
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=15)
        if proc.returncode != 0:
            err = (proc.stderr or proc.stdout or "kubeconform validation failed").strip()
            return False, err
        return True, "ok"
    except FileNotFoundError:
        return False, f"kubeconform binary not found at {KUBECONFORM_BIN}"
    except Exception as exc:
        return False, str(exc)
    finally:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)


def _strip_resources(container: dict) -> dict:
    copy = dict(container)
    copy.pop("resources", None)
    return copy


def _check_ast_immutability(original_yaml: str, candidate_yaml: str, action: str) -> Optional[GuardrailResult]:
    try:
        orig_docs = [d for d in yaml.safe_load_all(original_yaml) if d is not None]
        cand_docs = [d for d in yaml.safe_load_all(candidate_yaml) if d is not None]
    except yaml.YAMLError as exc:
        return GuardrailResult(False, "invalid_yaml", f"YAML parse error: {exc}")

    if not orig_docs or not cand_docs:
        return GuardrailResult(False, "empty_manifest", "Original or candidate YAML has no documents")

    for doc in cand_docs:
        if not isinstance(doc, dict):
            return GuardrailResult(False, "invalid_yaml", "YAML document must be a mapping")
        kind = doc.get("kind")
        if kind in FORBIDDEN_KINDS:
            return GuardrailResult(False, "forbidden_kind", f"Forbidden resource kind: {kind}")

    if len(orig_docs) != len(cand_docs):
        return GuardrailResult(False, "resource_count_mismatch", "Cannot add or delete Kubernetes resources")

    orig_deployments = [d for d in orig_docs if d.get("kind") == "Deployment"]
    cand_deployments = [d for d in cand_docs if d.get("kind") == "Deployment"]
    if len(orig_deployments) != 1 or len(cand_deployments) != 1:
        return GuardrailResult(False, "deployment_count_invalid", "Manifest must contain exactly 1 Deployment")

    orig_services = [d for d in orig_docs if d.get("kind") == "Service"]
    cand_services = [d for d in cand_docs if d.get("kind") == "Service"]
    if orig_services != cand_services:
        return GuardrailResult(False, "service_mutated", "Service resource must remain strictly unchanged")

    if len(orig_deployments) + len(orig_services) != len(orig_docs):
        return GuardrailResult(False, "unsupported_kind", "Only Deployment and optional Service are allowed")

    od = orig_deployments[0]
    cd = cand_deployments[0]

    if od.get("metadata", {}).get("name") != cd.get("metadata", {}).get("name"):
        return GuardrailResult(False, "immutable_metadata", "Deployment metadata.name cannot change")
    if od.get("metadata", {}).get("namespace") != cd.get("metadata", {}).get("namespace"):
        return GuardrailResult(False, "immutable_metadata", "Deployment metadata.namespace cannot change")

    op_spec = od.get("spec", {}).get("template", {}).get("spec", {})
    cp_spec = cd.get("spec", {}).get("template", {}).get("spec", {})

    for field in ("securityContext", "serviceAccountName", "automountServiceAccountToken", "volumes"):
        if op_spec.get(field) != cp_spec.get(field):
            return GuardrailResult(False, "immutable_pod_security", f"Pod spec.{field} cannot be modified")

    orig_containers = op_spec.get("containers") or []
    cand_containers = cp_spec.get("containers") or []
    if len(orig_containers) != len(cand_containers) or not orig_containers:
        return GuardrailResult(False, "container_count_mismatch", "Container list length cannot change")

    for oc, cc in zip(orig_containers, cand_containers):
        if cc.get("securityContext", {}).get("privileged") is True:
            return GuardrailResult(False, "privileged_forbidden", "privileged: true is forbidden")
        for c_field in ("name", "securityContext", "volumeMounts", "ports", "env", "envFrom"):
            if oc.get(c_field) != cc.get(c_field):
                return GuardrailResult(False, "immutable_container_field", f"Container {c_field} cannot be modified")
        if action == "patch_memory" and _strip_resources(oc) != _strip_resources(cc):
            return GuardrailResult(False, "non_resource_mutation", "patch_memory may only modify container resources")

    return None


def _check_memory_cap(original_yaml: str, candidate_yaml: str, plan: dict) -> Optional[GuardrailResult]:
    orig_docs = [d for d in yaml.safe_load_all(original_yaml) if d and d.get("kind") == "Deployment"]
    cand_docs = [d for d in yaml.safe_load_all(candidate_yaml) if d and d.get("kind") == "Deployment"]
    orig_res = orig_docs[0]["spec"]["template"]["spec"]["containers"][0].get("resources", {})
    cand_res = cand_docs[0]["spec"]["template"]["spec"]["containers"][0].get("resources", {})

    orig_limit_str = orig_res.get("limits", {}).get("memory")
    cand_limit_str = cand_res.get("limits", {}).get("memory")
    cand_req_str = cand_res.get("requests", {}).get("memory")
    if not orig_limit_str or not cand_limit_str or not cand_req_str:
        return GuardrailResult(False, "missing_memory_resources", "Memory requests and limits must be present")

    try:
        orig_limit_mi = parse_memory_mi(orig_limit_str)
        cand_limit_mi = parse_memory_mi(cand_limit_str)
        cand_req_mi = parse_memory_mi(cand_req_str)
    except ValueError as exc:
        return GuardrailResult(False, "invalid_memory_unit", str(exc))

    if cand_limit_mi > orig_limit_mi * 2:
        return GuardrailResult(
            False,
            "memory_cap_2x_exceeded",
            f"Proposed limit {cand_limit_mi}Mi exceeds 2x original {orig_limit_mi}Mi",
        )
    if cand_limit_mi > MAX_MEMORY_LIMIT_MI:
        return GuardrailResult(
            False,
            "memory_cap_512mi_exceeded",
            f"Proposed limit {cand_limit_mi}Mi exceeds hard {MAX_MEMORY_LIMIT_MI}Mi cap",
        )
    if cand_req_mi > cand_limit_mi:
        return GuardrailResult(
            False,
            "request_exceeds_limit",
            f"Proposed request {cand_req_mi}Mi exceeds limit {cand_limit_mi}Mi",
        )

    plan_limit = plan.get("proposed_memory_limit_mi")
    if plan_limit is not None and (plan_limit > orig_limit_mi * 2 or plan_limit > MAX_MEMORY_LIMIT_MI):
        return GuardrailResult(False, "plan_memory_cap_exceeded", "Groq proposed_memory_limit_mi violates cap")
    return None


def evaluate_guardrails(
    incident: dict,
    target_path: str,
    original_yaml: str,
    plan: dict,
    workload_state: dict[str, dict],
    has_open_pr_fn: Optional[Callable[[str], bool]] = None,
    kubeconform_fn: Optional[Callable[[str], tuple[bool, str]]] = None,
) -> GuardrailResult:
    namespace = incident.get("namespace", "")
    deployment = incident.get("deployment", "")
    workload = incident.get("workload", f"{namespace}/{deployment}")
    failure_type = incident.get("failure_type", "Unknown")

    # Rule 1: Namespace & Path Allowlist
    expected_path = f"apps/sandbox-apps/{deployment}.yaml"
    if namespace != ALLOWED_NAMESPACE or target_path != expected_path or not ALLOWED_PATH_RE.match(target_path):
        return GuardrailResult(
            False,
            "allowlist_rejected",
            f"Namespace '{namespace}' or path '{target_path}' is outside sandbox-apps allowlist (TRIAGE_ONLY)",
        )

    # Rule 2: Idempotency & Cooldown
    existing = workload_state.get(workload) or {}
    if existing.get("status") == "PR_OPENED" and existing.get("failure_type") == failure_type:
        return GuardrailResult(False, "duplicate_pr_state", f"PR already open for {workload} ({failure_type})")
    if has_open_pr_fn and has_open_pr_fn(deployment):
        return GuardrailResult(False, "duplicate_pr_github", f"Open GitHub PR already exists for {deployment}")

    action = plan.get("action")
    candidate_yaml = plan.get("patched_yaml")
    if action == "triage_only" or not candidate_yaml:
        return GuardrailResult(False, "triage_only", "Plan action is triage_only or patched_yaml is empty")

    # Rule 3: Immutable Security AST Diff
    ast_err = _check_ast_immutability(original_yaml, candidate_yaml, action)
    if ast_err is not None:
        return ast_err

    # Rule 4: Memory Blast-Radius Cap
    if action == "patch_memory":
        mem_err = _check_memory_cap(original_yaml, candidate_yaml, plan)
        if mem_err is not None:
            return mem_err

    # Rule 5: kubeconform Schema Validation
    validator = kubeconform_fn or run_kubeconform
    ok, msg = validator(candidate_yaml)
    if not ok:
        return GuardrailResult(False, "kubeconform_failed", msg)

    return GuardrailResult(True, "passed", "All 5 guardrail checks passed")

