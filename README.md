# IoT Conduit

**IoT Conduit** (core binary & service: `iot-hub`, version `v2.2.1`) is a high-performance, single-binary **Go 1.24+** multi-protocol IoT ingestion gateway, thing-model wide-table store, and reliable data forwarding hub built for industrial DTUs, field devices, and edge gateways.

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Go Version](https://img.shields.io/badge/Go-1.24+-00ADD8.svg)](go.mod)

---

## Key Highlights

- **Single-Binary Core + 1-Hop Embedded MQTT**: Built on MIT-licensed `mochi-mqtt` (`IOT_MQTT_MODE=embedded`) with zero external broker hops for both standalone and Nginx L4/L7 HA deployments.
- **Product-Level Decoupled 4-State Routing**:
  - **Mode 0 (Shadow-Only Debug)**: Zero historical DB writes; keeps latest per-device Reported Shadow and the last 20 in-memory message traces.
  - **Mode 1 (Local PostgreSQL Only)**: Synchronous direct write to lock-free wide tables (bypassing `sys_outbox` for zero write amplification), with auto-maintained read-only views `v_*` for `iot_reader`.
  - **Mode 2 (External Forwarding Only)**: Zero local business wide-table writes; transactional enqueue into `sys_outbox` for reliable delivery to 9 external sinks.
  - **Mode 3 (Local PG + External Forwarding)**: Atomic single PostgreSQL transaction performing both local wide-table persistence and `sys_outbox` enqueue.
- **At-Least-Once Transactional Outbox**: Self-cleaning `sys_outbox` (`IOT_OUTBOX_DELIVERED_RETENTION=24h`) retains `pending`, `retrying`, and `dead_letter` entries permanently for replay and troubleshooting. Preserves exact `int64 > 2^53` precision end to end via `dec.UseNumber()`.
- **Commit-Bound Business ACK**: Opt-in Stage 2 downstream ACK emitted only after PostgreSQL/Outbox commit — preventing premature DTU Flash erasure during network or DB outages. Supports `(device_id, reply_topic)` micro-batching and immediate 1:1 cloud protocol replies (Aliyun, OneNET, Huawei Cloud).
- **TimescaleDB 2.18+ Compatible**: Optional hypertable conversion, columnar compression (`-72.3%` measured storage footprint), and retention policies (`IOT_TIMESCALE_ENABLED=auto|true|false`) with zero intrusion on vanilla PostgreSQL 16.
- **Active-Active Multi-Instance HA**: PostgreSQL `LISTEN/NOTIFY` cluster sync (`iothub_cluster_events`) paired with hardened `nginx:1.27.5-alpine` L4/L7 failover (`deploy/profiles/multi-instance.yml` + `deploy/profiles/nginx-ha.yml`).
- **Custom Table & Column Mapping**: Configure custom lowercase `table_name` (strict `sys_*` prefix guard, `pgx.Identifier` escaping for PostgreSQL reserved words) and map mixed-case thing-model identifiers (`Dev_Temperature`, `MotorRPM`) directly to typed lowercase columns (`temperature`, `motor_rpm`).
- **Production Security Hardening**: Non-root, `read_only: true`, `cap_drop: [ALL]` containers, isolated `backend-db-net`, Go 1.24 hybrid post-quantum TLS (`X25519MLKEM768`), strict device registration (`one-device-one-secret`, claim token, X.509), SSRF protection, and trusted proxy CIDR handling.
- **Verified Performance**:
  - **4C8G Golden Stack** (Embedded MQTT + TimescaleDB 2.18.2): `2,000` steady MQTT connections (`12,561 pps`, 0 errors), `22.9k-23.8k pps` peak, `1,786,416 / 1,786,416` points persisted with `0` loss and `0` OOM.
  - **1C2G Low-Spec Preset** (Embedded MQTT + PostgreSQL 16.8): `1,000` MQTT devices @ `1s` = `999.83 pps` (`P99 13.71 ms`); @ `200ms` = `4,998.23 pps`; mixed MQTT + HTTP burst = `13.8k r/s`.

> For full architecture, deployment, credential setup, and runbook procedures, see [docs/deployment-and-operations-guide.md](docs/deployment-and-operations-guide.md) and [docs/stress-test-and-capacity-report.md](docs/stress-test-and-capacity-report.md).

---

## Quick Start

### Option A: Build & Run with Docker Compose (4C8G Golden Stack Defaults)

```bash
cd deploy
cp .env.example .env
chmod 600 .env
# Edit .env and replace all change_me_* placeholders with strong random secrets
docker compose up -d --build
```

### Option B: Automated Install & Smoke Check

```bash
cd deploy
bash scripts/install.sh
bash scripts/smoke-check.sh
```

`install.sh` generates randomized secrets in `.env` (if absent), issues a self-signed CA and server TLS certificate, starts the hardened `iot-hub` + `postgres:16.8-alpine` stack, waits for `--healthcheck`, and initializes the least-privilege `iot_reader` role.

### Option C: Low-Spec 1C2G Preset (`<= 1,000` devices)

```bash
cd deploy
ENV_EXAMPLE=profiles/low-spec-1c2g.env.example bash scripts/install.sh
```

### Option D: Optional Compose Profiles & Dual-Replica HA

- **TimescaleDB 2.18.2 Profile** (hypertable compression & retention; note TimescaleDB TSL applies to compression/retention for private self-hosted deployments only):
  ```bash
  cd deploy
  bash scripts/install.sh --profile timescaledb
  ```
- **Nginx L4/L7 Dual-Replica HA** (two active-active `iot-hub` replicas running embedded `mochi-mqtt` behind `nginx:1.27.5-alpine`):
  ```bash
  cd deploy
  cp profiles/nginx-ha.conf.example profiles/nginx-ha.conf
  # Set IOT_TRUSTED_PROXIES in .env
  docker compose -f docker-compose.yml -f profiles/multi-instance.yml -f profiles/nginx-ha.yml up -d
  ```
- **Additional Profiles**: `mysql-full` (MySQL 8.0 compatibility target), `influx-opt` (InfluxDB 2.7 target), and `edge-neuronex.yml` (optional industrial L3 companion for OPC UA / Modbus / DL/T 645 / CJ/T 188 — note EMQ commercial license / 30-tag free tier).

See [deploy/profiles/README.md](deploy/profiles/README.md) for complete profile instructions.

---

## Service Ports & Supported Protocols (17 Types)

| Surface | Ports | Protocols / Endpoints |
| :--- | :--- | :--- |
| **Admin Console & Read-Only API** | `:8088` | Web UI, `GET /api/v1/healthz`, `GET /api/v1/readonly/{tables,query}` |
| **MQTT / MQTTS / WebSocket** | `:1883` / `:8883` / `:8083` | Standard `MQTT`, `HuaweiCloud`, `Aliyun`, `OneNET`, `TxIOT`, `ThingsBoard`, `CTWing`, `JetLinks`, `SmartIOT`, `UniLINK`, `DevelopLink`, plus edge-bridged `OPC UA`, `Modbus`, `DL/T 645`, `CJ/T 188` |
| **HTTP / HTTPS Ingest** | `:8090` / `:8443` | `POST /api/v1/ingest`, `POST /api/v1/provision/claim` |
| **TCP / UDP / Industry Binary** | `:9001`, `:9002/udp`, `:6207`, `:2101` | Raw TCP passthrough, UDP, JT/T 808, NTRIP RTK (optional TCP TLS via `IOT_TCP_TLS_ADDR`) |

---

## Routing Outcomes & 9 External Forwarding Sinks

### 4-State Ingest Response

| Mode | Condition | `status` |
| :--- | :--- | :--- |
| **0 (Shadow-Only)** | `local_pg_enabled=false`, no external rules | `shadow_only` |
| **1 (Local PG Only)** | `local_pg_enabled=true`, no external rules | `persisted` |
| **2 (External Only)** | `local_pg_enabled=false`, external rule(s) matched | `routed` |
| **3 (Local PG + External)** | `local_pg_enabled=true`, external rule(s) matched | `persisted_and_routed` |

### 9 External Sinks

1. `webhook`: HTTP/HTTPS JSON with `X-Idempotency-Key` and optional HMAC-SHA256 signature.
2. `mysql_compat`: MySQL 8.0 / legacy dashboard tables with online schema discovery, 1:1 field mapping, `DATETIME(3)`, `+08:00`, and `INSERT IGNORE`.
3. `pg_external`: External PostgreSQL database with online schema/column discovery, 1:1 field mapping, and optional conflict deduplication.
4. `mqtt_external`: Forward to external MQTT brokers with templated topics.
5. `influx_optional`: InfluxDB 2.7 Line Protocol bypass sink.
6. `kafka`: Apache Kafka (Plain / SCRAM / TLS).
7. `s3_object`: S3-compatible object storage (OBS / OSS / MinIO; JSONL or CSV with optional `.gz`, pure Go AWS SigV4).
8. `amqp`: RabbitMQ Exchange + RoutingKey (Publisher Confirms, AMQPS TLS).
9. `rocketmq`: RocketMQ (NameServer TCP persistent pool and HTTP Proxy modes).

Deleting a forwarding rule safely handles orphaned sinks inside a single transaction: idle sinks are removed, sinks with pending queues transition to `draining`, and sinks with only `dead_letter` rows transition to `archived` so no Outbox data is lost.

---

## Key Environment Variables (`deploy/.env`)

| Variable | Default | Description |
| :--- | :--- | :--- |
| `IOT_STORAGE_MODE` | `decoupled` | `decoupled` (per-product `local_pg_enabled` checkbox) or deprecated `legacy_pg_primary` override |
| `IOT_MQTT_MODE` | `embedded` | Built-in MIT `mochi-mqtt` (1-Hop zero-loss for single-node & Nginx HA) |
| `IOT_OUTBOX_DELIVERED_RETENTION` | `24h` | Retention for `delivered` rows in `sys_outbox` (`0` disables cleanup) |
| `IOT_BUSINESS_ACK_ENABLED` / `PRODUCTS` | `false` / empty | Global toggle and product CSV/`*` allowlist for commit-bound Business ACK |
| `IOT_BUSINESS_ACK_BATCH_WINDOW` / `MAX_BATCH` / `QOS` | `50ms` / `100` / `0` | Micro-batch window, max entries per frame (`1..1000`), and MQTT QoS (`0`/`1`) |
| `IOT_TIMESCALE_ENABLED` | `auto` | `auto` (detect extension), `true` (require TimescaleDB), or `false` |
| `IOT_TIMESCALE_CHUNK_INTERVAL` / `COMPRESS_AFTER` | `7 days` / `7 days` | Hypertable chunk and columnar compression intervals |
| `IOT_TIMESCALE_RETENTION_DAYS` | `0` | Automatic chunk drop retention in days (`0` disables) |
| `IOT_CLUSTER_SYNC_ENABLED` | `true` | PostgreSQL `LISTEN/NOTIFY` multi-instance sync (`iothub_cluster_events`) |
| `IOT_TRUSTED_PROXIES` | empty | Trusted reverse-proxy CIDRs for accurate client IP extraction via `X-Forwarded-For` |
| `IOT_TLS_PQC_ENABLED` / `FALLBACK` | `true` / `true` | Hybrid post-quantum `X25519MLKEM768` TLS 1.3 with fallback for legacy clients |
| `IOT_STRICT_REGISTRATION` | `true` | Require device registration (per-device secret / Claim Token / X.509) |
| `IOT_INGEST_WORKERS` / `IOT_PG_MAX_CONNS` | `8` / `32` | Sharded ingestion workers (`1..16`) and PG pool cap (4C8G defaults; `2`/`12` in 1C2G preset) |
| `IOT_DEV_MODE` | `false` | Never enable in production; `false` enforces non-empty `IOT_MASTER_KEY` and forbids placeholder secrets |
| `IOT_ALLOW_LOOPBACK_SINKS` | `false` | Keep `false` in production (SSRF defense against loopback/metadata endpoints) |

---

## Operations Scripts & Testing

- `bash deploy/scripts/backup.sh` — Create a PostgreSQL backup.
- `bash deploy/scripts/restore.sh [--force] [--clean] <backup_file> [target_db]` — Restore backup and reapply `iot_reader` grants.
- `bash deploy/scripts/rotate-cert.sh` — Zero-downtime TLS certificate rotation (`SIGHUP` + `/api/v1/admin/tls/reload`).
- `bash deploy/scripts/smoke-check.sh` — Zero-dependency health, migrations (`001`–`013`), `iot_reader` privilege, and TLS verification.
- `bash deploy/scripts/build-offline.sh` — Build reproducible air-gapped release tarballs with SHA256 checksums and `BUILD_INFO.txt`.
- `python deploy/scripts/deploy-remote.py --all` — Optional SSH remote sync, test, deploy, and E2E pipeline (reads Git-ignored `deploy/.env.deploy`).
- `go run ./cmd/iot-bench` — Pure Go load generator supporting closed-loop (`-mode 0|1|2|3|mixed`), open-loop (`-target-rps`, `-mode-weights`), and MQTT (`-protocol mqtt`) benchmarks.
- **Unit & E2E Suites**:
  - `go vet ./... && go test -race -count=1 ./...`
  - `tests/verify_v2_phase2.py`, `tests/verify_v2_phase2_profiles.py`, `tests/verify_v2_decoupled.py`, `tests/verify_v2_thing_model.py`, `tests/verify_v2_crud.py`, and `tests/verify_acceptance.py`.

---

## Project Layout

```text
cmd/
  iot-hub/         Main service binary entrypoint
  iot-bench/       Pure Go load & benchmark CLI
internal/
  admin/           REST API, auth/CSRF middleware, and embedded Web Console (static/)
  cluster/         PostgreSQL LISTEN/NOTIFY multi-instance event bus
  codec/           17-protocol payload decoders & cloud adapters
  config/          Environment configuration loader & validation
  migrations/      Numbered SQL migrations (001–013)
  model/           Shared domain models
  pipeline/        Sharded Ingester & transactional OutboxDispatcher
  security/        TLS/PQC, local KMS, and secret management
  sink/            Local PG wide store & 9 external forwarding sinks + SSRF guard
  source/          Embedded/external MQTT, HTTP/HTTPS, TCP/UDP, JT/T 808, NTRIP, Business ACK
  store/           PostgreSQL repository, cache, and dynamic schema/column promotion
deploy/            Dockerfile-companion Compose stack, profiles, and ops scripts
docs/              Deployment & Operations Guide and Stress Test Report
tests/             Python end-to-end verification suites
```

---

## License

This project is licensed under the [MIT License](LICENSE).

> **Optional Third-Party Components**: The core stack (`iot-hub`, `postgres:16.8-alpine`, `mochi-mqtt`) uses permissive open-source licenses. Optional TimescaleDB compression/retention policies are governed by the Timescale License (TSL, private self-hosted deployments only). Optional `deploy/profiles/edge-neuronex.yml` references `emqx/neuronex:3.5.1` (EMQ commercial license, 30-tag free tier).

## Security & Contributing

- Please read [SECURITY.md](SECURITY.md) before reporting vulnerabilities or deploying to production.
- Contributions are welcome! See [CONTRIBUTING.md](CONTRIBUTING.md).
