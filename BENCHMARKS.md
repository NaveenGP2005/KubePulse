# KubePulse Live GameDay Benchmarks

- **Executed:** `2026-12-15 10:51:31 UTC`
- **Kubernetes:** `v1.33.1` (`kind` local 1-node)
- **Strimzi Operator:** `1.3.1` | **Apache Kafka:** `4.3.2` (KRaft 3-node dual-role)

| Scenario | Result | Measured Duration (s) | Observed Evidence |
| --- | --- | --- | --- |
| 1. Zero-Trust ACL & TLS Enforcement | **PASS** | `13.58s` | fluent-bit write to incidents.correlated blocked (TopicAuthorizationException=True); listeners tls=true |
| 2. Schema Registry Compatibility Gate | **PASS** | `6.2s` | v1 HTTP=200, v2_valid is_compatible=True (HTTP 200), v2_breaking HTTP=409 |
| 3. Co-Partition Range Alignment | **PASS** | `8.31s` | Active consumers aligned across all 3 topics: 61c70e06=[0, 1, 2], b9135809=[3, 4, 5] |
| 4. Poison-Pill DLQ Isolation | **PASS** | `8.5s` | dlq_total 0 -> 1; pod restarts delta=0 |
| 5. Broker Assassination & ISR Recovery | **PASS** | `58.89s` | pod_ready=51.06s, full_3of3_isr=58.89s, offline_partitions=0 |
| 6. SIGTERM vs SIGKILL & Argo CD Self-Heal | **PASS** | `32.41s` | SIGTERM close=True (5.34s, ready=7.69s); SIGKILL ready=12.69s (rollout=12.3s); ArgoCD selfHeal=3.88s; stateful prune=(false/false) |
