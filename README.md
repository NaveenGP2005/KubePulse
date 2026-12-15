# KubePulse

**Zero-Trust, Co-Partitioned Kafka Incident Correlator & Guardrailed GitOps Auto-Remediation Platform on Kubernetes**

---

## Problem Statement

Naive Kubernetes alerting fails in two ways during production incidents:
1. **Alert Storms & Fragmented Telemetry:** A single pod OOMKill emits Kubernetes Events, container `stderr` stack traces, and Prometheus alerts simultaneously—paging responders three times without unified context.
2. **Unsafe Auto-Remediation:** Letting scripts or LLMs run `kubectl patch` directly against a cluster creates configuration drift against GitOps controllers (Argo CD immediately reverts manual patches or fights cluster state) and exposes the cluster to privilege-escalation or unbounded resource blasts.

**KubePulse** solves both: it co-partitions Kubernetes Events, Fluent Bit logs, and Alertmanager webhooks onto a zero-trust KRaft Kafka cluster, collapses correlated bursts into strict Avro `CorrelatedIncident` records, hydrates lock state from a compacted Kafka topic, runs Groq Structured Output RCA behind a 5-layer deterministic policy engine, and opens schema-validated GitHub Pull Requests reconciled by Argo CD.

---

## Architecture

```mermaid
flowchart LR
  subgraph Sandbox["sandbox-apps (Target Workloads)"]
    LW["leaky-worker / flaky-api"]
  end

  subgraph Ingest["Ingestion Producers (kafka ns)"]
    EW["k8s-event-watcher"]
    FB["Fluent Bit 4.0.4 DaemonSet"]
    AM["Alertmanager -> alertmanager-bridge"]
  end

  subgraph Kafka["Strimzi KRaft Kafka 4.3.2 (TLS + SCRAM-SHA-512 + ACLs)"]
    T1["k8s.events (6p)"]
    T2["k8s.error-logs (6p)"]
    T3["k8s.alerts (6p)"]
    IC["incident-correlator (2 replicas, range)"]
    SR["Schema Registry 8.4.1 (Avro BACKWARD)"]
    T4["incidents.correlated (6p, Avro)"]
    T5["cluster.workload-state (6p, compact)"]
    DLQ["telemetry.dlq (3p)"]
  end

  subgraph Remediate["Guardrailed GitOps Loop"]
    GR["gitops-remediator"]
    LLM["Groq Structured RCA (openai/gpt-oss-20b)"]
    POL["5-Rule Guardrails + kubeconform v0.8.0"]
    GH["GitHub PR + CI Gate"]
    ARGO["Argo CD 3.6.6 (App-of-Apps)"]
  end

  LW --> EW & FB
  LW -.Prometheus/KSM.-> AM
  EW -->|"key: ns/workload (murmur2)"| T1
  FB -->|"key: ns/workload (murmur2)"| T2
  AM -->|"key: ns/workload (murmur2)"| T3
  T1 & T2 & T3 --> IC
  IC <--> SR
  IC --> T4 & T5
  IC -->|"malformed bytes + error headers"| DLQ
  T4 & T5 --> GR
  GR --> LLM --> POL --> GH --> ARGO --> Sandbox
```

---

## Engineering Tradeoffs

| Decision | Chosen Approach | Alternative Rejected | Why |
| --- | --- | --- | --- |
| **Partition Assignment** | `range` across 2 replicas (`incident-correlator`) | `cooperative-sticky` / `roundrobin` | `range` guarantees Pod 0 receives partitions `0–2` and Pod 1 receives `3–5` identically across all 3 co-partitioned topics (`k8s.events`, `k8s.error-logs`, `k8s.alerts`). |
| **Delivery Semantics** | At-least-once + `acks=all`, `enable.idempotence=True`, compacted state locks | Full Kafka EOS transactions | Avoids 2PC coordinator latency across heterogeneous producers (Fluent Bit + Python) while preventing duplicate GitHub PRs via `cluster.workload-state` + live PR checks. |
| **GitOps Pruning** | `prune: false` on stateful Kafka waves (`kafka-platform`, `kafka-resources`) | `prune: true` everywhere | Prevents accidental deletion of Kafka PVCs, topics, or SCRAM users during Git refactoring while keeping stateless waves `prune: true`. |
| **Remediator State Store** | Hydrate from compacted `cluster.workload-state` (`0 -> high watermark`) | External Postgres / Redis | Eliminates an extra stateful database and leverages Kafka's native log compaction as the source of truth for `PR_OPENED` / `RECOVERED` locks. |
| **LLM Safety & Cost** | Pre-LLM duplicate-PR short-circuit + 5-rule AST/memory/kubeconform gate | Unconstrained LLM output or direct `kubectl patch` | Prevents token exhaustion during incident storms and mathematically blocks privilege escalation, non-sandbox edits, >2x/>512Mi bumps, and invalid K8s schemas. |

---

## Closed-Loop Proof & Live Benchmarks

- **Closed-Loop Auto-Remediation Proof:** [PR #1 — `[KubePulse] Fix OOMKilled on sandbox-apps/leaky-worker`](https://github.com/NaveenGP2005/KubePulse/pull/1) (automated Groq RCA + 5-rule guardrail validation bumping `leaky-worker` memory limit `64Mi -> 128Mi`, reconciled by Argo CD).
- **Automated Chaos GameDay Results:** Run `make gameday` to execute all 6 live chaos & invariant proofs and populate [BENCHMARKS.md](BENCHMARKS.md) with measured recovery timings and cluster versions.

---

## Quickstart & Reproduction

```bash
# Check cluster, Argo CD sync, and pod health
make status

# Run unit tests across incident-correlator and gitops-remediator
make test

# Validate Helm chart and Kubernetes manifests
make lint

# Run all 6 automated chaos & invariant checks (generates BENCHMARKS.md)
make gameday
```

---

## Local Scope Limitations

- Runs on a 1-node `kind` control-plane cluster (`kindest/node:v1.33.1`) inside Windows/WSL2 (~7 GB host Docker budget), so multi-node `broker.rack` AZ anti-affinity and physical NVMe/EBS disk I/O contention are not exercised.
- Kafka broker JVM heaps are tuned conservatively (`-Xms256m -Xmx384m`) for local memory constraints rather than high-throughput multi-GB/s production ingestion.
