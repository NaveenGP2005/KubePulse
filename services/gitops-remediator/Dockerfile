FROM golang:alpine AS kubeconform-builder
ARG KUBECONFORM_VERSION=v0.8.0
RUN apk add --no-cache git \
    && git clone --depth 1 --branch ${KUBECONFORM_VERSION} https://github.com/yannh/kubeconform.git /src \
    && cd /src \
    && go get golang.org/x/text@latest \
    && go mod tidy \
    && go mod vendor \
    && CGO_ENABLED=0 go build -o /go/bin/kubeconform ./cmd/kubeconform

FROM python:3.11-slim AS builder

WORKDIR /build

COPY --from=kubeconform-builder /go/bin/kubeconform /usr/local/bin/kubeconform

COPY apps/sandbox-apps/leaky-worker.yaml /tmp/leaky-worker.yaml
RUN mkdir -p /opt/kubeconform-cache \
    && kubeconform -strict -kubernetes-version 1.33.0 -cache /opt/kubeconform-cache /tmp/leaky-worker.yaml \
    && rm -f /tmp/leaky-worker.yaml

COPY services/gitops-remediator/requirements.txt .
RUN pip install --no-cache-dir --prefix=/install -r requirements.txt

FROM python:3.11-slim

RUN apt-get update && apt-get upgrade -y --no-install-recommends \
    && rm -rf /var/lib/apt/lists/* \
    && pip uninstall -y setuptools wheel pip || true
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

