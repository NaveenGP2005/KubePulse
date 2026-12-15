FROM python:3.11-slim AS builder

ARG KUBECONFORM_VERSION=v0.8.0
WORKDIR /build

RUN apt-get update && apt-get install -y --no-install-recommends curl tar ca-certificates \
    && curl -fsSL "https://github.com/yannh/kubeconform/releases/download/${KUBECONFORM_VERSION}/kubeconform-linux-amd64.tar.gz" \
       | tar -xz -C /usr/local/bin kubeconform \
    && chmod +x /usr/local/bin/kubeconform \
    && rm -rf /var/lib/apt/lists/*

COPY apps/sandbox-apps/leaky-worker.yaml /tmp/leaky-worker.yaml
RUN mkdir -p /opt/kubeconform-cache \
    && kubeconform -strict -kubernetes-version 1.33.0 -cache /opt/kubeconform-cache /tmp/leaky-worker.yaml \
    && rm -f /tmp/leaky-worker.yaml

COPY services/gitops-remediator/requirements.txt .
RUN pip install --no-cache-dir --prefix=/install -r requirements.txt

FROM python:3.11-slim

RUN useradd --create-home --uid 10001 --shell /sbin/nologin appuser
WORKDIR /app

COPY --from=builder /usr/local/bin/kubeconform /usr/local/bin/kubeconform
COPY --from=builder /opt/kubeconform-cache /opt/kubeconform-cache
COPY --from=builder /install /usr/local
COPY services/gitops-remediator/rca.py .
COPY services/gitops-remediator/guardrails.py .
COPY services/gitops-remediator/github_pr.py .
COPY services/gitops-remediator/main.py .

USER 10001
EXPOSE 8001
CMD ["python", "main.py"]

