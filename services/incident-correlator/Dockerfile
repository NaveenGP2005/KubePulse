FROM python:3.11-slim AS builder

WORKDIR /build
COPY services/incident-correlator/requirements.txt .
RUN pip install --no-cache-dir --prefix=/install -r requirements.txt

FROM python:3.11-slim

RUN apt-get update && apt-get upgrade -y --no-install-recommends \
    && rm -rf /var/lib/apt/lists/* \
    && pip uninstall -y setuptools wheel pip || true
RUN useradd --create-home --uid 10001 --shell /sbin/nologin appuser
WORKDIR /app

COPY --from=builder /install /usr/local
COPY schemas/correlated_incident_v1.avsc /app/schemas/correlated_incident_v1.avsc
COPY services/incident-correlator/correlator.py .
COPY services/incident-correlator/main.py .

USER 10001
EXPOSE 8000
CMD ["python", "main.py"]

