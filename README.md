# acme-app

Two deliberately small Go services for the Acme reference platform. They exist so the platform has
something real to build, ship, observe, canary and recover; the interesting parts are the operational
contracts, not the business logic.

```
POST /items ─▶ acme-api ─▶ PostgreSQL (acme_api)
                   │
                   └─▶ Kafka item.created ─▶ acme-worker ─▶ PostgreSQL (acme_worker.item_audit)
                                                  └─ invalid ─▶ item.dlq (+ reason headers)
```

| Service | Responsibilities |
|---|---|
| `acme-api` | `GET/POST /items`, `GET /items/{id}`, `GET /version`; writes the row, then publishes `item.created` keyed by id |
| `acme-worker` | consumes `item.created` as group `acme-worker`, idempotent audit insert, dead-letters bad events, exports consumer lag |

## Operational contract

| Concern | How |
|---|---|
| Config | environment only (`DATABASE_URL`, `KAFKA_BROKERS`, `KAFKA_AUTH=none\|iam`, `VERSION`, `LOG_LEVEL`), delivered by External Secrets from `acme/<env>/<service>` |
| Ports | `:8080` traffic, `:9090` admin (`/healthz`, `/readyz`, `/metrics`), so probes and scrapes never go through the gateway |
| Schema | embedded goose migrations run at start-up, one version table per service, so a rebuilt database needs no manual step |
| Delivery semantics | at-least-once: offsets are committed only after a batch is handled; duplicates are absorbed by `ON CONFLICT DO NOTHING` |
| Poison messages | never block the partition: they go to `item.dlq` with `error`, `source-topic/partition/offset` headers |
| Metrics | `acme_http_requests_total`, `acme_http_request_duration_seconds`, `acme_event_publish_failures_total`, `acme_worker_events_total{result}`, `acme_worker_consumer_lag`, `acme_build_info{version}` |
| Logs | JSON (`log/slog`) with `service` and `version` on every line |
| Shutdown | SIGTERM drains HTTP servers and leaves the consumer group cleanly within the grace period |
| MSK | `KAFKA_AUTH=iam` switches to TLS + SASL/IAM using the pod's AWS credentials (EKS Pod Identity) |

## Build and test

```bash
make test-short   # unit tests
make test         # + end-to-end test with Testcontainers (PostgreSQL + Redpanda)
make lint
make images       # local images
```

## CI/CD

[`ci.yml`](.github/workflows/ci.yml) calls the shared workflows in
[acme-gha-workflows](https://github.com/yashpatilofficial/acme-gha-workflows):

1. `golangci-lint`, `go test -race` including the container-based flow test.
2. Native **amd64 + arm64** builds (no QEMU), merged into one manifest list.
3. **Trivy** gate (fixable HIGH/CRITICAL fail), CycloneDX **SBOM**, **cosign keyless** signature and SBOM attestation.
4. Images go to `ghcr.io/yashpatilofficial/acme-{api,worker}:<yyyymmdd>-<sha8>`. No `latest` tag exists.

Promotion is pull-based: [acme-deployments](https://github.com/yashpatilofficial/acme-deployments) detects
new signed tags and opens a pull request that canaries them. This repo holds no credentials for any other repo.
