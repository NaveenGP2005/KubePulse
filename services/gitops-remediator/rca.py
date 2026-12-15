import json
import logging
import os
from typing import Optional

from openai import OpenAI

logger = logging.getLogger("gitops-remediator.rca")

GROQ_BASE_URL = os.getenv("GROQ_BASE_URL", "https://api.groq.com/openai/v1")
GROQ_MODEL = os.getenv("GROQ_MODEL", "openai/gpt-oss-20b")
GROQ_TIMEOUT_SEC = float(os.getenv("GROQ_TIMEOUT_SEC", "20"))

REMEDIATION_SCHEMA = {
    "type": "object",
    "properties": {
        "root_cause_summary": {"type": "string"},
        "confidence": {"type": "string", "enum": ["high", "medium", "low"]},
        "action": {"type": "string", "enum": ["patch_memory", "rollback_image", "triage_only"]},
        "proposed_memory_limit_mi": {"type": ["integer", "null"]},
        "proposed_memory_request_mi": {"type": ["integer", "null"]},
        "patched_yaml": {"type": ["string", "null"]},
        "explanation": {"type": "string"},
    },
    "required": [
        "root_cause_summary",
        "confidence",
        "action",
        "proposed_memory_limit_mi",
        "proposed_memory_request_mi",
        "patched_yaml",
        "explanation",
    ],
    "additionalProperties": False,
}


class RCACallError(RuntimeError):
    """Raised when the Groq RCA call fails or times out."""


def build_groq_client(api_key: Optional[str] = None) -> OpenAI:
    key = api_key or os.environ["GROQ_API_KEY"]
    return OpenAI(base_url=GROQ_BASE_URL, api_key=key, timeout=GROQ_TIMEOUT_SEC)


def generate_remediation_plan(
    incident: dict,
    current_yaml: str,
    target_path: str,
    client: Optional[OpenAI] = None,
    model: Optional[str] = None,
) -> dict:
    llm = client or build_groq_client()
    chosen_model = model or GROQ_MODEL

    trimmed_incident = {
        "incident_id": incident.get("incident_id"),
        "workload": incident.get("workload"),
        "namespace": incident.get("namespace"),
        "deployment": incident.get("deployment"),
        "failure_type": incident.get("failure_type"),
        "severity": incident.get("severity"),
        "signal_count": incident.get("signal_count"),
        "sources": incident.get("sources", []),
        "k8s_reasons": incident.get("k8s_reasons", []),
        "sample_error_logs": (incident.get("sample_error_logs") or [])[:5],
        "alert_names": incident.get("alert_names", []),
    }

    system_prompt = (
        "You are an SRE remediation planner for Kubernetes GitOps. "
        "Analyze the correlated incident and current Kubernetes YAML manifest. "
        "For OOMKilled failures, propose action='patch_memory' with a safe memory increase "
        "(at most 2x current limit and <= 512Mi) and return the complete updated multi-document YAML "
        "in patched_yaml without altering securityContext, serviceAccountName, volumes, ports, or env. "
        "For CrashLoopBackOff or RuntimeError code bugs where memory is not the cause, propose action='triage_only' "
        "with patched_yaml=null unless an explicit safe image tag rollback is warranted."
    )
    user_prompt = (
        f"Target Git Path: {target_path}\n\n"
        f"Correlated Incident:\n{json.dumps(trimmed_incident, indent=2)}\n\n"
        f"Current YAML Manifest:\n```yaml\n{current_yaml}\n```"
    )

    try:
        resp = llm.chat.completions.create(
            model=chosen_model,
            temperature=0.1,
            messages=[
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
            response_format={
                "type": "json_schema",
                "json_schema": {
                    "name": "remediation_plan",
                    "strict": True,
                    "schema": REMEDIATION_SCHEMA,
                },
            },
        )
        content = resp.choices[0].message.content
        return json.loads(content)
    except Exception as exc:
        logger.error("Groq RCA call failed: %s", exc)
        raise RCACallError(str(exc)) from exc

