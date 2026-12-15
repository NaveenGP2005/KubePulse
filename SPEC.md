# KubePulse — Engineering & Agent Rules

## Role Split
- You generate code, Dockerfiles, Helm charts, and manifests.
- I own all Kafka, Kubernetes, security, and GitOps configuration decisions.
- NEVER build multiple milestones at once. Stop after each milestone and give me exact manual CLI verification commands to run myself.
- Before applying any Kubernetes or Kafka manifest, list every non-default config parameter and explain in 1 line why it is set.

## Hard Technical Constraints
1. Environment: Local 1-node `kind` cluster (Kubernetes >= 1.32) on Windows/WSL2 (7GB RAM cap). Keep total stack under ~5GB RAM.
2. Kafka Stack: Strimzi Operator (`kafka.strimzi.io/v1`, KRaft-only, zero ZooKeeper), 3-node dual-role `KafkaNodePool`, JVM `-Xms256m -Xmx384m`, `requests: 448Mi`, `limits: 640Mi`, `PodDisruptionBudget` (`maxUnavailable: 1`).
3. Durability: `default.replication.factor=3`, `min.insync.replicas=2`, `unclean.leader.election.enable=false`, `auto.create.topics.enable=false`.
4. Zero-Trust Security: NO `PLAINTEXT` listeners anywhere. Use `TLS` + `SCRAM-SHA-512` + least-privilege `KafkaUser` ACLs (no `*` wildcards, no hardcoded secrets in Git). Use PEM CA truststore (`ca.crt`) for Schema Registry and Python clients.
5. Co-Partitioning Invariant: `k8s.events`, `k8s.error-logs`, and `k8s.alerts` MUST all have `6` partitions and use message key `<namespace>/<workload>`. `cluster.workload-state` MUST use `cleanup.policy=compact`.
6. Client Hygiene: Use `confluent-kafka` (never `kafka-python`), `acks=all`, `enable.idempotence=True`, `enable.auto.commit=False`, `cooperative-sticky`, `SIGTERM` handler calling `consumer.close()`, multi-stage non-root Docker images, and explicit K8s `requests`/`limits`.
7. GitOps Hygiene: Argo CD 3.6 App-of-Apps with Sync Waves. Stateful waves (Kafka cluster, `KafkaTopic`, `KafkaUser`) MUST set `prune: false, selfHeal: true`. Stateless app waves set `prune: true, selfHeal: true`.
8. Auto-Remediation Guardrails: `gitops-remediator` NEVER runs `kubectl patch/edit`. It ONLY opens GitHub PRs for `apps/sandbox-apps/`, enforces a 2x / 512Mi memory cap, forbids touching `securityContext`/RBAC/ACLs, and validates patched YAML with `kubeconform` before pushing.

## Milestones (Execute Strictly One at a Time)
- Milestone 1: 1-node `kind` + trimmed Argo CD 3.6 + Strimzi + 3-node KRaft Kafka + 6 Topics + Least-Privilege Users + Schema Registry.
- Milestone 2: Real signal ingestion — Fluent Bit (`out_kafka`), `k8s-event-watcher`, trimmed `kube-prometheus-stack`, `alertmanager-bridge`, and `apps/sandbox-apps/`.
- Milestone 3: `incident-correlator` (co-partitioned 60s join, Avro, `telemetry.dlq`, compacted `cluster.workload-state`) packaged in custom Helm chart.
- Milestone 4: `gitops-remediator` (Groq structured RCA + policy guardrails + GitHub PR loop) + Argo CD sync verification.
- Milestone 5: GitHub Actions strict CI (`pytest`, `helm lint`, `kubeconform`, Trivy `exit-code: 1`) + automated chaos/broker-kill report.