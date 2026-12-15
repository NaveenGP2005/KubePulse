# KubePulse

[![KubePulse CI](https://github.com/NaveenGP2005/KubePulse/actions/workflows/ci.yaml/badge.svg)](https://github.com/NaveenGP2005/KubePulse/actions/workflows/ci.yaml)
![Apache Kafka 4.3.2 (KRaft)](https://img.shields.io/badge/Apache%20Kafka-4.3.2%20(KRaft)-231F20?logo=apachekafka)
![Strimzi 1.3.1](https://img.shields.io/badge/Strimzi-1.3.1-19A974)
![Argo CD 3.6.6](https://img.shields.io/badge/Argo%20CD-3.6.6-EF7B4D?logo=argo)
![Kubernetes 1.33.1](https://img.shields.io/badge/Kubernetes-1.33.1-326CE5?logo=kubernetes)
![Schema Registry 8.4.1](https://img.shields.io/badge/Schema%20Registry-8.4.1-00599C)

KubePulse is a Kafka-backed Kubernetes incident correlator and GitOps auto-remediation platform running 100% locally on `kind`. It streams real cluster failures (zero fake simulators), correlates three co-partitioned telemetry feeds into deduplicated Avro incidents, and heals failing workloads exclusively via guardrail-validated GitHub Pull Requests reconciled by Argo CD.

---

## The Problem (Why Naive Self-Healing Fails)

1. **Fragmented Telemetry & Alert Storms:** Naive clusters leave Kubernetes Watch events, container `stderr` logs, and Prometheus alerts in separate silos—each firing independently on a single pod crash instead of collapsing into one correlated incident.
2. **GitOps Tug-of-War:** Auto-healing scripts that run `kubectl patch` or `kubectl edit` directly against the API server fight Argo CD's `selfHeal` loop, which reverts live cluster changes back to Git on the next sync cycle.
3. **Unbounded LLM Risk:** Dumping raw log floods into an LLM burns rate limits during crash loops and allows hallucinated YAML to mutate `securityContext`, widen RBAC, or patch protected control-plane namespaces.
4. **Toy Single-Broker Kafka Setups:** Local demos with plaintext listeners, `auto.create.topics.enable=true`, `enable.auto.commit=True`, and unverified ACLs hide broker failovers, schema evolution breaks, poison-pill crash loops, and rebalance storms.

---

## System Architecture

```mermaid
flowchart LR
  subgraph S1["1. Real Cluster Signals (sandbox-apps -> Ingestion)"]
    SA["leaky-worker / flaky-api"]
    EW["k8s-event-watcher (Watch + BOOKMARK)"]
    FB["Fluent Bit 4.0.4 (out_kafka + Lua key)"]
    AM["Alertmanager -> alertmanager-bridge"]
    SA --> EW
    SA --> FB
    SA -.-> AM
  end

  subgraph S2["2. Zero-Trust Kafka Data Plane (Strimzi 1.3.1 / Kafka 4.3.2 KRaft)"]
    K3["3x Dual-Role KRaft (RF=3, ISR>=2, TLS + SCRAM-SHA-512)"]
    T1["k8s.events (6p)"]
    T2["k8s.error-logs (6p)"]
    T3["k8s.alerts (6p)"]
    SR["Schema Registry 8.4.1 (Avro BACKWARD)"]
    T4["incidents.correlated (6p, Avro)"]
    T5["cluster.workload-state (6p, compact)"]
    DLQ["telemetry.dlq (3p)"]
    EW -->|"key: ns/workload (murmur2_random)"| T1
    FB -->|"key: ns/workload (murmur2_random)"| T2
    AM -->|"key: ns/workload (murmur2_random)"| T3
    T1 & T2 & T3 --- K3
  end

  subgraph S3["3. Correlation & Guardrailed Remediation"]
    IC["incident-correlator (2 replicas, range)"]
    GR["gitops-remediator (state hydration + pre-LLM dedup)"]
    LLM["Groq Strict JSON RCA (openai/gpt-oss-20b)"]
    POL["5 Guardrails + kubeconform v0.8.0"]
    T1 & T2 & T3 --> IC
    IC <--> SR
    IC --> T4
    IC --> T5
    IC -->|"malformed bytes + error headers"| DLQ
    T4 & T5 --> GR
    GR --> LLM --> POL
  end

  subgraph S4["4. Closed-Loop GitOps & Observability"]
    PR["GitHub PR -> CI (pytest, kubeconform, Trivy)"]
    AR["Argo CD 3.6.6 Sync (Waves 1-3)"]
    OBS["kube-prometheus-stack + Grafana (MTTR)"]
    POL --> PR -->|"Merge"| AR --> SA
    AM -. "resolved -> RECOVERED" .-> T5
    IC & GR -.-> OBS
  end
```

### End-to-End Signal Flow
1. **Co-Partitioned Ingestion:** `k8s-event-watcher`, Fluent Bit (`enrich_key.lua`), and `alertmanager-bridge` all hash `<namespace>/<workload>` with `murmur2_random`, `acks=all`, and `enable.idempotence=True` into three 6-partition topics (`k8s.events`, `k8s.error-logs`, `k8s.alerts`).
2. **Stateful Correlation & DLQ Isolation:** Two `incident-correlator` replicas consume with `partition.assignment.strategy=range`, buffering per-workload signals across a 60s window (`20s` debounce, `120s` workload cooldown), emitting Avro `CorrelatedIncident` records to `incidents.correlated`, maintaining compacted `INCIDENT_OPEN`/`RECOVERED` state on `cluster.workload-state`, and isolating malformed payloads to `telemetry.dlq` with error headers.
3. **Guardrailed GitOps Remediation:** `gitops-remediator` hydrates active `PR_OPENED` locks from `cluster.workload-state` (`0` -> high watermark), short-circuits duplicate PRs before calling Groq, validates Structured Output patches against 5 deterministic rules + `kubeconform v0.8.0`, and opens a GitHub PR reconciled by Argo CD.

---

## Verified Proof — Live Self-Healing & Chaos Benchmarks

### Recorded Closed-Loop Self-Healing Proof
- **Merged Remediation:** [PR #1 — `[KubePulse] Fix OOMKilled on sandbox-apps/leaky-worker`](https://github.com/NaveenGP2005/KubePulse/pull/1)
- **Verified Execution Chain:**
  1. Triggered a live `80MiB` allocation (`POST /alloc?mb=80`) against `leaky-worker` (`limits.memory: 64Mi`), causing a kernel `OOMKilled` (exit code `137`).
  2. `k8s-event-watcher`, Fluent Bit, and Alertmanager (`SandboxPodOOMKilled`) streamed correlated signals keyed by `sandbox-apps/leaky-worker` into `incident-correlator`, collapsing the burst into 1 Avro `CorrelatedIncident`.
  3. `gitops-remediator` queried Groq (`openai/gpt-oss-20b`), passed all 5 guardrails + `kubeconform v0.8.0`, and opened PR #1 bumping `apps/sandbox-apps/leaky-worker.yaml` from `64Mi` to `128Mi` (`requests: 64Mi`).
  4. Merging PR #1 triggered Argo CD sync on `sandbox-apps`; re-running the identical `80MiB` allocation completed with `0` container restarts, and Alertmanager's `resolved` webhook emitted `RECOVERED` to `cluster.workload-state` to record MTTR.

### Automated GameDay Results
Executed against the live cluster (`2026-12-15 10:51:31 UTC`, Kubernetes `v1.33.1`, Strimzi `1.3.1`, Apache Kafka `4.3.2`). Full log output in [BENCHMARKS.md](./BENCHMARKS.md).

| Scenario | Result | Measured Duration (s) | Observed Evidence |
| --- | --- | --- | --- |
| 1. Zero-Trust ACL & TLS Enforcement | **PASS** | `13.58s` | `fluent-bit` write to `incidents.correlated` blocked (`TopicAuthorizationException=True`); listeners `tls=true` |
| 2. Schema Registry Compatibility Gate | **PASS** | `6.2s` | `v1` HTTP `200`, `v2_valid` `is_compatible=True` (HTTP `200`), `v2_breaking` HTTP `409` |
| 3. Co-Partition Range Alignment | **PASS** | `8.31s` | Active consumers aligned across all 3 topics: `61c70e06=[0, 1, 2]`, `b9135809=[3, 4, 5]` |
| 4. Poison-Pill DLQ Isolation | **PASS** | `8.5s` | `dlq_total 0 -> 1`; pod restarts delta `0` |
| 5. Broker Assassination & ISR Recovery | **PASS** | `58.89s` | `pod_ready=51.06s`, `full_3of3_isr=58.89s`, `offline_partitions=0` |
| 6. SIGTERM vs SIGKILL & Argo CD Self-Heal | **PASS** | `32.41s` | `SIGTERM` `close=True` (`5.34s`, `ready=7.69s`); `SIGKILL` `ready=12.69s` (`rollout=12.3s`); ArgoCD `selfHeal=3.88s`; stateful `prune=(false/false)` |

---

## Key Engineering Decisions & Tradeoffs

| Decision | Alternative Rejected | Why We Chose This |
| --- | --- | --- |
| `partition.assignment.strategy=range` + `murmur2_random` | `cooperative-sticky` / `consistent_random` | Guarantees both `incident-correlator` replicas own identical partition IDs across all 3 co-partitioned topics (`k8s.events`, `k8s.error-logs`, `k8s.alerts`) so 60s joins stay pod-local with zero cross-pod shuffling. |
| Compacted topic (`cluster.workload-state`) state hydration | External Postgres / Redis | Eliminates an extra stateful database; `gitops-remediator` replays offset `0` to high watermark across all 6 partitions on startup to restore active PR locks cleanly. |
| GitHub PR + Argo CD sync | Direct `kubectl patch` remediation | Preserves Git as single source of truth, avoids fighting Argo CD `selfHeal`, and routes every AI-generated diff through CI gates (`kubeconform`, `pytest`, Trivy). |
| Argo CD `prune: false` on Waves 1–2 (`kafka-platform`, `kafka-resources`) | Global `prune: true` | Prevents accidental Git directory refactors from deleting stateful KRaft brokers, PVCs, or Strimzi `KafkaTopic` finalizers, while keeping `prune: true` on stateless Wave 3 apps. |
| At-least-once manual commits + idempotency + `telemetry.dlq` | `enable.auto.commit=True` or Kafka EOS | Prevents silent skips on crash, avoids EOS limitations across external HTTP calls (Groq/GitHub), and stops poison pills from crash-looping partitions. |
| Pre-LLM duplicate-PR short-circuit + 5 deterministic post-LLM guardrails | Unbounded LLM prompting | Prevents rate-limit burn during crash loops and enforces hard code-level bounds (namespace allowlist, 2x/512Mi cap, immutable `securityContext` AST diff, `kubeconform -strict`). |

---

## Zero-Trust Security & Guardrail Matrix

- **Transport & Auth:** Zero `PLAINTEXT` listeners anywhere in the cluster ([kafka-cluster.yaml](platform/strimzi/kafka-cluster.yaml) exposes only `tls` on port `9093` with `scram-sha-512` and `authorization.type: simple`).
- **Secrets Management:** Zero hardcoded secrets in Git. Kafka credentials come from Strimzi User Operator Secrets + PEM `ca.crt` (`kubepulse-kafka-cluster-ca-cert`), and `GROQ_API_KEY` / `GITHUB_TOKEN` are injected from out-of-band Secret `gitops-remediator-secrets`.

### Least-Privilege `KafkaUser` ACL Matrix (`platform/strimzi/kafka-users.yaml`)

| `KafkaUser` | Topic / Group / Cluster Resource (`patternType: literal`) | Granted Operations |
| --- | --- | --- |
| `k8s-event-watcher` | Topic `k8s.events`; Cluster | `Write, Describe` (`k8s.events`); `IdempotentWrite` (Cluster) |
| `fluent-bit` | Topic `k8s.error-logs`; Cluster | `Write, Describe` (`k8s.error-logs`); `IdempotentWrite` (Cluster) |
| `alertmanager-bridge` | Topic `k8s.alerts`; Cluster | `Write, Describe` (`k8s.alerts`); `IdempotentWrite` (Cluster) |
| `incident-correlator` | Topics `k8s.events`, `k8s.error-logs`, `k8s.alerts`; Group `incident-correlator-cg`; Topics `incidents.correlated`, `cluster.workload-state`, `telemetry.dlq`; Cluster | `Read, Describe` (input topics); `Read` (group); `Write, Describe` (output/DLQ); `Read, Write, Describe` (`cluster.workload-state`); `IdempotentWrite` (Cluster) |
| `gitops-remediator` | Topics `incidents.correlated`, `cluster.workload-state`; Group `gitops-remediator-cg`; Cluster | `Read, Describe` (`incidents.correlated`); `Read, Write, Describe` (`cluster.workload-state`); `Read` (group); `IdempotentWrite` (Cluster) |
| `schema-registry` | Topic `_schemas`; Group `schema-registry` | `Read, Write, Describe, DescribeConfigs` (`_schemas`); `Read` (group) |
| `kubepulse-ops` | All 7 literal topics; Groups `incident-correlator-cg`, `gitops-remediator-cg`; Cluster | `Describe, DescribeConfigs` (topics); `Describe` (groups & Cluster) |

### Deterministic Guardrails (`services/gitops-remediator/guardrails.py`)
1. **Rule 1 — Namespace & Path Allowlist:** Restricts edits strictly to `namespace == "sandbox-apps"` and `apps/sandbox-apps/<deployment>.yaml` (other namespaces return `TRIAGE_ONLY`).
2. **Rule 2 — Idempotency & Cooldown:** Skips remediation if `cluster.workload-state` shows `PR_OPENED` for the same `failure_type` or if an open GitHub PR already starts with `kubepulse/fix-<deployment>-`.
3. **Rule 3 — Immutable Security AST Diff:** Uses `yaml.safe_load_all` to ensure `Deployment` metadata, `securityContext`, `serviceAccountName`, `volumes`, `volumeMounts`, `ports`, `env`, and optional `Service` are unchanged, rejecting `Role`/`ClusterRole`/`KafkaUser`/`NetworkPolicy`/`privileged: true`.
4. **Rule 4 — Memory Blast-Radius Cap:** Enforces `proposed_limit_mi <= original_limit_mi * 2`, `proposed_limit_mi <= 512`, and `proposed_request_mi <= proposed_limit_mi`.
5. **Rule 5 — Strict Schema Validation:** Executes `/usr/local/bin/kubeconform -strict -kubernetes-version 1.33.0` offline using the image's pre-warmed `/opt/kubeconform-cache`.

---

## Real Issues Caught & Hardened During Build

<details>
<summary>Operational Bugs Caught & Fixed During Development</summary>

1. **Least-Privilege ACL Validation (`kubepulse-ops`):** Running `kafka-consumer-groups.sh --describe --group incident-correlator-cg` initially failed with `GroupAuthorizationException` because `kubepulse-ops` only had topic and cluster `Describe` permissions. Added explicit literal `Describe` ACLs for `incident-correlator-cg` and `gitops-remediator-cg` in [platform/strimzi/kafka-users.yaml](platform/strimzi/kafka-users.yaml) with zero wildcards.
2. **Fluent Bit SCRAM Auth & Log Partition Alignment:** Fluent Bit `3.2.10` failed `SCRAM-SHA-512` authentication against Kafka `4.3.2` (`librdkafka` nonce handling + `${KAFKA_PASSWORD}` unexpanded in `rdkafka.sasl.password`). Fixed by upgrading to `cr.fluentbit.io/fluent/fluent-bit:4.0.4`, rendering the mounted `fluent-bit` Secret via a `busybox:1.36` `initContainer`, and computing `kafka_key` in `enrich_key.lua` so logs land on the exact same partition as `k8s.events` and `k8s.alerts`.
3. **Post-OOM `Unknown` Incident Overwrite:** `CorrelationEngine` initially keyed cooldowns by `(workload, failure_type)`, allowing post-OOM `Killing` events (`Unknown`) to emit a second incident that overwrote `OOMKilled` (`signal_count: 49`) in `cluster.workload-state`. Fixed by enforcing per-workload cooldowns and dropping standalone `Unknown` signals, backed by `test_unclassified_event_does_not_overwrite_open_incident` in [services/incident-correlator/tests/test_correlator.py](services/incident-correlator/tests/test_correlator.py).
4. **Pre-LLM Duplicate-PR Storm Protection:** `gitops-remediator` previously called Groq before checking live open GitHub PRs (`duplicate_pr_github`). Moved `gh_client.has_open_pr_for_deployment()` ahead of file fetch and Groq invocation in [services/gitops-remediator/main.py](services/gitops-remediator/main.py), verified by a mocked zero-call assertion in [services/gitops-remediator/tests/test_remediator.py](services/gitops-remediator/tests/test_remediator.py).

</details>

---

## Repository Layout, CI Gates & Quickstart

```text
kubepulse/
├── .github/workflows/ci.yaml      # 4-job strict CI pipeline
├── apps/sandbox-apps/             # Target failure workloads (leaky-worker, flaky-api)
├── charts/kubepulse/              # Helm chart (incident-correlator + gitops-remediator)
├── cluster/kind-config.yaml       # 1-node kind cluster (K8s 1.33.1, NodePorts 30080/30443/30300)
├── gameday/run_gameday.py         # Automated 6-scenario chaos & invariant runner
├── gitops/                        # Argo CD 3.6.6 values + App-of-Apps (Sync Waves 1-3)
├── platform/                      # Strimzi 1.3.1, Schema Registry, Fluent Bit, Prometheus/Grafana
├── schemas/                       # Avro v1, backward-compatible v2, breaking v2 contracts
├── services/                      # k8s-event-watcher, alertmanager-bridge, incident-correlator, gitops-remediator
├── BENCHMARKS.md                  # Live GameDay measurements
├── Makefile                       # test, lint, gameday, status, clean-sandbox targets
└── SPEC.md                        # Engineering constraints and milestone rules
```

### GitHub Actions CI Gates (`.github/workflows/ci.yaml`)
- **`unit-tests`:** Runs `pytest -v` across `services/incident-correlator/tests/` and `services/gitops-remediator/tests/`, plus `avro.schema.parse` on `v1` and `v2_valid` schemas.
- **`manifest-validation`:** Runs `helm lint charts/kubepulse`, strict `kubeconform -kubernetes-version 1.33.0` on core manifests, and `-ignore-missing-schemas` on rendered Helm templates and CRDs.
- **`container-security`:** Matrix builds all 5 Dockerfiles and scans each image with `aquasecurity/trivy-action@v0.36.0` (`severity: HIGH,CRITICAL`, `ignore-unfixed: true`, `exit-code: "1"`).
- **`guardrail-policy-check`:** Fails CI on any `PLAINTEXT` listener, wildcard `'*'` ACL, `prune: true` on stateful Kafka Apps, or hardcoded `gsk_`/`github_pat_` tokens.

### Quickstart
**Prerequisites:** 16 GB host RAM with `memory=7GB` (or higher) in `%USERPROFILE%\.wslconfig`, Docker Desktop, `kind`, `kubectl`, `helm`, and Python 3.10+.

```bash
# 1. Provision out-of-band secrets for gitops-remediator (never commit to Git)
kubectl create secret generic gitops-remediator-secrets -n kafka \
  --from-literal=GROQ_API_KEY="<your-groq-key>" \
  --from-literal=GITHUB_TOKEN="<your-github-pat>"

# 2. Check Argo CD sync and pod health across all namespaces
make status

# 3. Run unit tests (13 tests across incident-correlator and gitops-remediator)
make test

# 4. Run all 6 automated chaos & invariant checks (updates BENCHMARKS.md)
make gameday

# 5. Pause / resume the local cluster cleanly without losing PVCs or state
docker stop kubepulse-control-plane
docker start kubepulse-control-plane
```

---

## Honest Scope & Production Limitations

- **Single-Node `kind` Topology:** Running 3 KRaft pods on 1 local Docker node proves replication protocol correctness (`RF=3`, `min.insync.replicas=2`) and pod-kill ISR recovery, but cannot test cross-AZ `broker.rack` anti-affinity or node-level EBS/NVMe disk contention.
- **Tuned Local Memory Bounds:** Kafka brokers run with `-Xms256m -Xmx384m` (`640Mi` limit) and Prometheus uses `6h` retention to fit comfortably within a 7 GB WSL2 VM; production throughput requires dedicated broker/controller node pools and larger page-cache headroom.
- **Managed Cluster Portability:** The same Strimzi `kafka.strimzi.io/v1` CRDs, Helm chart (`charts/kubepulse`), and Argo CD App-of-Apps port directly to EKS/GKE by swapping `kind-config.yaml` and NodePort exposure for cloud StorageClasses, Ingress/ALB controllers, and External Secrets Operator.
