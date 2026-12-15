FROM python:3.11-slim AS builder
WORKDIR /build
COPY app.py .

FROM python:3.11-slim
RUN apt-get update && apt-get upgrade -y --no-install-recommends \
    && rm -rf /var/lib/apt/lists/* \
    && pip uninstall -y setuptools wheel pip || true
RUN useradd --create-home --uid 10001 --shell /sbin/nologin appuser
WORKDIR /app
COPY --from=builder /build/app.py .

USER 10001
EXPOSE 8080
CMD ["python", "app.py"]

