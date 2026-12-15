import difflib
import logging
import os
from typing import Optional

from github import Github

logger = logging.getLogger("gitops-remediator.github")


class GitHubPRClient:
    def __init__(
        self,
        repo_name: Optional[str] = None,
        token: Optional[str] = None,
        base_branch: str = "main",
    ):
        self.repo_name = repo_name or os.environ["GITHUB_REPO"]
        self.base_branch = base_branch
        self._gh = Github(token or os.environ["GITHUB_TOKEN"])
        self._repo = self._gh.get_repo(self.repo_name)

    def get_file_contents(self, path: str) -> tuple[str, str]:
        content_file = self._repo.get_contents(path, ref=self.base_branch)
        return content_file.decoded_content.decode("utf-8"), content_file.sha

    def has_open_pr_for_deployment(self, deployment: str) -> bool:
        prefix = f"kubepulse/fix-{deployment}-"
        for pr in self._repo.get_pulls(state="open", base=self.base_branch):
            if pr.head.ref.startswith(prefix):
                return True
        return False

    def open_remediation_pr(
        self,
        incident: dict,
        target_path: str,
        original_yaml: str,
        candidate_yaml: str,
        file_sha: str,
        plan: dict,
    ) -> tuple[int, str]:
        deployment = incident["deployment"]
        short_id = str(incident["incident_id"])[:8]
        branch_name = f"kubepulse/fix-{deployment}-{short_id}"

        base_ref = self._repo.get_git_ref(f"heads/{self.base_branch}")
        self._repo.create_git_ref(ref=f"refs/heads/{branch_name}", sha=base_ref.object.sha)

        commit_msg = f"fix({deployment}): remediate {incident['failure_type']} (incident {short_id})"
        self._repo.update_file(
            path=target_path,
            message=commit_msg,
            content=candidate_yaml,
            sha=file_sha,
            branch=branch_name,
        )

        diff_lines = "".join(
            difflib.unified_diff(
                original_yaml.splitlines(keepends=True),
                candidate_yaml.splitlines(keepends=True),
                fromfile=f"a/{target_path}",
                tofile=f"b/{target_path}",
            )
        )
        logs_block = "\n".join(f"- `{line}`" for line in (incident.get("sample_error_logs") or [])[:5]) or "- None"
        pr_body = (
            f"## KubePulse Automated Remediation\n\n"
            f"- **Incident ID:** `{incident['incident_id']}`\n"
            f"- **Workload:** `{incident['workload']}`\n"
            f"- **Failure Type:** `{incident['failure_type']}`\n"
            f"- **Signals Collapsed:** `{incident['signal_count']}`\n"
            f"- **Confidence:** `{plan.get('confidence')}`\n\n"
            f"### Sample Error Logs\n{logs_block}\n\n"
            f"### Groq RCA\n{plan.get('root_cause_summary')}\n\n"
            f"{plan.get('explanation')}\n\n"
            f"### Manifest Diff\n```diff\n{diff_lines}\n```\n\n"
            f"### Guardrail Pass Checklist\n"
            f"- [x] Rule 1: Namespace & Path Allowlist (`{target_path}`)\n"
            f"- [x] Rule 2: Idempotency & Cooldown (no duplicate PR)\n"
            f"- [x] Rule 3: Immutable Security AST Diff\n"
            f"- [x] Rule 4: Memory Blast-Radius Cap (<= 2x & <= 512Mi)\n"
            f"- [x] Rule 5: `kubeconform` v0.8.0 (Kubernetes 1.33.0 strict)\n"
        )

        pr = self._repo.create_pull(
            title=f"[KubePulse] Fix {incident['failure_type']} on {incident['workload']}",
            body=pr_body,
            head=branch_name,
            base=self.base_branch,
        )
        logger.info("Opened PR #%s: %s", pr.number, pr.html_url)
        return pr.number, pr.html_url

