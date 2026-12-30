# IoT Conduit

**A single Go binary that securely ingests industrial IoT telemetry and stores or forwards it — without dragging a full IoT platform into your stack.**

IoT Conduit (runtime binary and Docker service: `iot-hub`, version `v2.2.1`) is an open-source, MIT-licensed ingestion and forwarding hub for DTUs, sensors, vehicle trackers, and edge gateways. It speaks MQTT, HTTP, TCP, UDP, JT/T 808, and NTRIP, keeps a per-device shadow, and writes history to PostgreSQL / TimescaleDB or nine external sinks.

[![License: MIT](https://img.shields.io/github/license/eowencc-ui/iot-conduit)](LICENSE)
[![Go Version](https://img.shields.io/github/go-mod/go-version/eowencc-ui/iot-conduit)](go.mod)
[![Release](https://img.shields.io/badge/release-v2.2.1-0A7BBB)](internal/version/version.go)

![IoT Conduit English operations console walkthrough: overview dashboard, device inventory, forwarding rules, wide-table query, and device shadow](docs/images/demo.gif)

*Live English console from a seeded local demo: overview counters, device inventory, forwarding rules, wide-table query, and the device shadow.*

**Start here:** [Usage Guide](docs/USAGE.md) · [Quick Start](#quick-start) · [Deployment Guide](docs/deployment-and-operations-guide.md) · [Benchmarks](docs/stress-test-and-capacity-report.md)

---

## Table of Contents

- [Why IoT Conduit?](#why-iot-conduit)
- [Architecture](#architecture)
- [Feature Highlights](#feature-highlights)
- [Comparison with Alternatives](#comparison-with-alternatives)
- [Performance / Benchmarks](#performance--benchmarks)
- [Deployment Modes](#deployment-modes)
- [Quick Start](#quick-start)
- [Web Console](#web-console)
- [Protocols and Ports](#protocols-and-ports)
- [Storage and Forwarding](#storage-and-forwarding)
- [Documentation](#documentation)
- [Project Layout](#project-layout)
- [Roadmap](#roadmap)
- [License](#license)
- [Security and Contributing](#security-and-contributing)

---

## Why IoT Conduit?

Most IoT stacks force a choice between a cloud vendor console, a heavyweight device platform, or a pile of brokers plus glue code. IoT Conduit stays on the narrow job that plants and product teams actually need first:

1. **Authenticate the device** with a per-device secret, claim token, or X.509 certificate.
2. **Decode the payload** from the protocol the device already speaks.
3. **Persist and/or forward** the event with an explicit routing mode.
4. **Leave dashboards, BI, and business apps downstream** of PostgreSQL views, the read-only HTTP API, or a message queue.

That split is the product. The default deployment is two containers: `iot-hub` plus PostgreSQL 16. The same binary runs on a public cloud VM or in an air-gapped network. There is no device-count license wall and no required Grafana, rule engine, or tenant model.

| What you get | Why it matters |
| :--- | :--- |
| **2-container default stack** | Minimal Standalone: `iot-hub` + plain `postgres:16.8-alpine`. TimescaleDB and HA stay opt-in. |
| **Embedded MQTT broker** | MIT-licensed `mochi-mqtt` on `:1883` / `:8883` / `:8083`. No extra broker hop in the default path. |
| **Per-product routing** | Shadow-only debug, local PostgreSQL history, external forwarding, or both in one transaction. |
| **Nine external sinks** | Webhook, MySQL, external PostgreSQL, MQTT, InfluxDB, Kafka, S3-compatible object storage, RabbitMQ, RocketMQ. |
| **White-label friendly** | MIT license, embedded offline console, no proprietary activation server. |
| **Air-gap ready** | `deploy/scripts/build-offline.sh` packages images, scripts, and docs for isolated sites. |

---

## Architecture

```mermaid
flowchart LR
  subgraph Devices
    MQTT[MQTT / MQTTS / WS]
    HTTP[HTTP / HTTPS]
    TCP[TCP DTU]
    UDP[UDP]
    JT[JT/T 808]
    NTRIP[NTRIP RTK]
  end

  subgraph Hub["iot-hub single Go binary"]
    AUTH[Device auth<br/>secret / claim / X.509]
    CODEC[Protocol codecs]
    PIPE[Sharded ingester]
    SHADOW[Device shadow<br/>+ last 20 traces]
    OUTBOX[sys_outbox<br/>at-least-once]
  end

  PG[(PostgreSQL 16<br/>or TimescaleDB)]
  SINKS[Webhook · MySQL · PG · MQTT<br/>InfluxDB · Kafka · S3 · AMQP · RocketMQ]
  UI[Web console :8088]
  RO[Read-only API / iot_reader views]

  MQTT --> AUTH
  HTTP --> AUTH
  TCP --> AUTH
  UDP --> AUTH
  JT --> AUTH
  NTRIP --> AUTH
  AUTH --> CODEC --> PIPE
  PIPE --> SHADOW
  PIPE -->|Mode 1 / 3| PG
  PIPE -->|Mode 2 / 3| OUTBOX --> SINKS
  PG --> RO
  UI --> Hub
```

Data always lands in the gateway first. Local history is a product-level checkbox (`local_pg_enabled`). External delivery goes through the transactional Outbox so a downstream outage retries instead of dropping the event. Downstream systems read `v_*` views or `GET /api/v1/readonly/query`; they do not need write access to `sys_*` tables.

---

## Feature Highlights

- **17 product protocol profiles** covering standard MQTT/HTTP/TCP/UDP, Huawei Cloud IoTDA, Alibaba Cloud, OneNET, Tencent Cloud IoT, ThingsBoard, CTWing, JetLinks, SmartIOT, UniLINK, DevelopLink, JT/T 808, NTRIP, and OPC UA via an MQTT edge gateway.
- **Four routing modes** decided per product:
  - Mode 0 `shadow_only` — update the reported shadow and traces only.
  - Mode 1 `persisted` — write the local wide table directly.
  - Mode 2 `routed` — enqueue external sinks through `sys_outbox`.
  - Mode 3 `persisted_and_routed` — local write and Outbox enqueue in one PostgreSQL transaction.
- **Thing-model wide tables** with typed columns, mixed-case identifier mapping, and automatic `v_*` read-only views for the least-privilege `iot_reader` role.
- **Commit-bound Business ACK** (opt-in) so a DTU can wait for PostgreSQL / Outbox commit before clearing local flash.
- **TimescaleDB 2.18+ compatibility** (`IOT_TIMESCALE_ENABLED=auto|true|false`) for hypertables, compression, and retention. Vanilla PostgreSQL 16 remains the default.
- **Hardened runtime**: non-root container, `read_only: true`, `cap_drop: [ALL]`, strict registration, SSRF guards on sinks, TLS 1.3 with hybrid post-quantum `X25519MLKEM768`.
- **Active-active HA option**: PostgreSQL `LISTEN/NOTIFY` plus Nginx L4/L7 profiles in `deploy/profiles/`.
- **Embedded offline console** on `:8088` for products, devices, claim tokens, forwarding, Outbox replay, traces, and audit logs.

![Device shadow and last traces for a warehouse DTU](docs/images/console-device-shadow.png)

*Device shadow for `dtu-warehouse-01`: latest thing-model properties, routing mode, and recent ingest traces.*

---

## Comparison with Alternatives

The table below compares typical deployment characteristics. Competitor licensing and packaging change over time; the IoT Conduit column reflects this repository.

| Dimension | Public cloud IoT | ThingsBoard | JetLinks / ThingsPanel | EMQX + Magistrala-style stack | **IoT Conduit** |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Air-gapped / offline deploy | Cloud-dependent | Self-host possible, heavier footprint | Multi-middleware stack | Often 6–10+ containers | **2 containers, single binary, offline bundle** |
| Licensing and white-label | Usage billing and vendor APIs | Community vs commercial split | Paid tiers often gate protocols or branding | Broker + platform licenses to track | **MIT, full source, no device-count cap** |
| Scope | Vendor device cloud | Full IoT platform with dashboards and rule chains | Full platform with built-in business model | Broker plus separate platform services | **Ingest, shadow, store, forward** |
| Industrial DTU path | Tied to the vendor ecosystem | Possible, not the primary design center | Partial | Usually needs extra glue | **TCP/UDP/JT808/NTRIP plus MQTT cloud adapters** |
| Downstream integration | Vendor APIs | Platform APIs and dashboards | Platform APIs | Broker topics plus extra services | **PostgreSQL views, read-only HTTP API, 9 sinks** |

IoT Conduit is the better fit when you already have Grafana, a warehouse, or a business app and you want a small, inspectable pipe in front of them. Choose a full platform when you need built-in dashboards, tenant management, and visual rule chains in the same product.

---

## Performance / Benchmarks

The numbers below are **reference measurements published in this repository**, not CI guarantees. They come from the author's host-level runs documented in [docs/stress-test-and-capacity-report.md](docs/stress-test-and-capacity-report.md). Reproduce them with `go run ./cmd/iot-bench` on comparable hardware.

### 1 vCPU / 2 GiB reference host

Stack: `iot-hub:v2.2.1` + PostgreSQL 16, low-spec preset in `deploy/profiles/low-spec-1c2g.env.example`.

| Scenario | Result |
| :--- | :--- |
| 1,000 MQTT devices at 1 s interval | **999.83 points/s**, P99 **13.71 ms**, 0 errors |
| 1,000 MQTT devices at 200 ms interval | **4,998.23 points/s**, 0 errors |
| Mixed MQTT + HTTP burst | **13,826.79 requests/s**, 0 errors / 0 OOM / 100% persisted |

### 4 vCPU / 8 GiB golden stack

Stack: embedded MQTT + TimescaleDB 2.18.2, Round 4 in the capacity report.

| Scenario | Result |
| :--- | :--- |
| Steady MQTT connections | **2,000** concurrent devices, **12,560.88 points/s**, 0 errors / 0 disconnects |
| HTTP batch peak | **22,996.97 points/s** |
| MQTT full-rate batch | **22,875.10 points/s**, 15 s, 0 errors |
| Mixed HTTP + MQTT | **21,072.03 points/s**, 0 errors on both channels |
| Single-point MQTT | **17,218.53 points/s** |
| Round 4 persistence | **1,786,416 / 1,786,416** points reconciled |
| TimescaleDB compression | **1,573.56 MiB → 436.29 MiB (−72.3%)** on the measured wide table |

A separate 2 vCPU / 4 GiB figure set appears in the author's architecture notes. Those exact numbers are **not** in the in-repo stress report, so this README cites only the published 1C2G and 4C8G runs.

---

## Deployment Modes

IoT Conduit ships as one binary and one Compose file. Choose a mode; do not start TimescaleDB or a second replica unless you need them.

| Mode | Default? | Containers | When to use |
| :--- | :--- | :--- | :--- |
| **Minimal Standalone** | Yes | `iot-hub` + plain PostgreSQL 16 | Out-of-the-box start for single-node, edge, and on-prem installs. Sized for a 2 vCPU / 4 GiB host. Embedded MQTT, no extra plugins. |
| **TimescaleDB / Scale-Out** | No | TimescaleDB replaces PostgreSQL; optional second `iot-hub` + Nginx | High-volume hypertable compression and retention, or multi-instance HA. |

The default `docker compose up` path never starts TimescaleDB, MySQL, InfluxDB, or Nginx. Those services sit behind Compose profiles or overlay files.

### Upgrade from Minimal Standalone to TimescaleDB

1. Back up the current database: `bash deploy/scripts/backup.sh`
2. Stop the standalone stack: `docker compose -f deploy/docker-compose.yml down`
3. Point `IOT_PG_DSN` at `@timescaledb:5432` and set `IOT_TIMESCALE_ENABLED=true`
4. Start the opt-in profile: `bash deploy/scripts/install.sh --profile timescaledb`
5. Restore if you need the old rows: `bash deploy/scripts/restore.sh --force <backup_file>`

A fresh TimescaleDB install can skip the restore and start empty. Do not leave both `postgres` and `timescaledb` as the active primary.

## Quick Start

### Prerequisites

- Docker Engine 24+ and Docker Compose v2, **or** Go 1.24+ plus PostgreSQL 16
- `openssl` and `curl` for the install script
- 2 vCPU / 4 GiB RAM for the default standalone stack; use the 1C2G preset on smaller hosts

### Option A: Minimal Standalone (default)

```bash
git clone https://github.com/eowencc-ui/iot-conduit.git
cd iot-conduit/deploy
bash scripts/install.sh
bash scripts/smoke-check.sh
```

`install.sh` creates `deploy/.env` with random secrets, issues a local CA and server certificate, starts only `iot-hub` + `postgres:16.8-alpine`, waits for health, and creates the `iot_reader` role. TimescaleDB is not pulled or started.

Equivalent Compose invocation after `.env` and certificates exist:

```bash
cd deploy
docker compose up -d --build
```

That default command starts exactly two containers.

Then open:

- Console: [http://127.0.0.1:8088](http://127.0.0.1:8088)
- Admin user: value of `IOT_ADMIN_USER` in `deploy/.env` (default `admin`)
- Admin password: value of `IOT_ADMIN_PASSWORD` in `deploy/.env`

Health check:

```bash
curl -fsS http://127.0.0.1:8088/api/v1/healthz
```

![Health endpoints returning ok for the admin API and HTTP ingest listener](docs/images/terminal-health.png)

### Option B: TimescaleDB or scale-out (opt-in)

```bash
cd deploy

# TimescaleDB compression / retention on a fresh install
bash scripts/install.sh --profile timescaledb

# Larger 4C8G single node, still plain PostgreSQL unless you add the profile
ENV_EXAMPLE=profiles/high-capacity-4c8g.env.example bash scripts/install.sh

# Multi-instance HA (raise memory limits first; see deploy/profiles/README.md)
cp profiles/nginx-ha.conf.example profiles/nginx-ha.conf
docker compose -f docker-compose.yml -f profiles/multi-instance.yml -f profiles/nginx-ha.yml up -d
```

### Option C: Low-spec 1C2G preset

```bash
cd deploy
ENV_EXAMPLE=profiles/low-spec-1c2g.env.example bash scripts/install.sh
```

### Option D: Download a pre-built release binary

GitHub Releases publish `iot-hub` archives for Linux (`amd64`, `arm64`), macOS (`arm64`, `amd64`), and Windows (`amd64`), plus `SHA256SUMS.txt`. Tagged `v*` builds are produced by [`.github/workflows/release.yml`](.github/workflows/release.yml). The same workflow can be run with **workflow_dispatch** and an existing tag such as `v2.2.1` to attach binaries to that release.

```bash
# Linux amd64 example; pick the archive that matches your OS and CPU
curl -fsSLO https://github.com/eowencc-ui/iot-conduit/releases/download/v2.2.1/iot-hub_v2.2.1_linux_amd64.tar.gz
curl -fsSLO https://github.com/eowencc-ui/iot-conduit/releases/download/v2.2.1/SHA256SUMS.txt
sha256sum -c SHA256SUMS.txt --ignore-missing
tar -xzf iot-hub_v2.2.1_linux_amd64.tar.gz
# PostgreSQL 16 must already be reachable; then start the binary
./iot-hub
```

On macOS use the matching `darwin_arm64` or `darwin_amd64` tarball. On Windows download `iot-hub_v2.2.1_windows_amd64.zip`, extract `iot-hub.exe`, and run it from PowerShell. Docker and `install.sh` remain the recommended path when you also want the default PostgreSQL container.

### Option E: Build the Go binary from source

```bash
# PostgreSQL 16 must already be reachable
export IOT_DEV_MODE=true
export IOT_PG_DSN='postgres://iothub:iothub_pass@127.0.0.1:5432/iot_hub?sslmode=disable'
export IOT_ADMIN_PASSWORD='replace-with-a-lab-password'
go run ./cmd/iot-hub
```

`IOT_DEV_MODE=true` is for local labs only. Production startup refuses empty `IOT_MASTER_KEY` and placeholder secrets.

### First telemetry in 60 seconds

The first start seeds four products, including `sensor_env` and `dtu_temperature`, with local PostgreSQL storage enabled. Register a device, then publish:

```bash
# Replace ADMIN_TOKEN and DEVICE_SECRET with values from your environment / API response
curl -sS -X POST http://127.0.0.1:8088/api/v1/admin/devices \
  -H "Authorization: Bearer ${ADMIN_TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{"id":"env-coldroom-01","name":"Cold Room Sensor","product_id":"sensor_env","protocol":"http","secret":"'"${DEVICE_SECRET}"'","status":"active"}'

curl -sS -X POST http://127.0.0.1:8090/api/v1/ingest \
  -H "Content-Type: application/json" \
  -H "X-Device-Secret: ${DEVICE_SECRET}" \
  -d '{"device_id":"env-coldroom-01","temp":3.6,"humidity":80.4,"pressure":1012.8,"battery":91.8,"msg_id":"docs-http-1"}'
```

A successful Mode 1 write returns `"status":"persisted"`. Full protocol examples, claim-token activation, and verification queries are in the **[Usage Guide](docs/USAGE.md)**.

![HTTP ingest returning persisted after a successful local PostgreSQL write](docs/images/terminal-http-ingest.png)

---

## Web Console

The console is embedded in the binary and works offline.

| Screen | What you do there |
| :--- | :--- |
| Overview | Watch ingest, local persistence, Outbox delivery, TLS, and security counters |
| Products | Choose protocol, thing-model fields, and the local PostgreSQL history toggle |
| Devices | Register devices, issue claim tokens, open onboarding plans, inspect shadows |
| Forwarding | Create the nine external sink types and inspect Outbox delivery |
| Operations | Simulate an uplink, query wide tables, review audit logs |

![Operations console overview with live ingest, local PostgreSQL persistence, and webhook forwarding counters](docs/images/console-overview.png)

*Overview after a local demo run: gateway ingest, local wide-table storage, and Outbox delivery on one screen.*

![Device inventory with groups, protocols, and online state](docs/images/console-devices.png)

*Device list from the demo dataset: warehouse DTUs, cold-room sensors, a TCP packer, a JT/T 808 truck, and an NTRIP receiver.*

![Forwarding rule delivering warehouse telemetry to an operations webhook](docs/images/console-forwarding.png)

*Forwarding rule scoped to product `dtu_temperature`, delivering through the transactional Outbox.*

---

## Protocols and Ports

| Surface | Ports | What connects |
| :--- | :--- | :--- |
| Admin console and APIs | `:8088` | Web UI, `/api/v1/healthz`, admin REST, read-only query API |
| MQTT / MQTTS / WebSocket | `:1883` / `:8883` / `:8083` | Standard MQTT and cloud-compatible MQTT adapters |
| HTTP / HTTPS ingest | `:8090` / `:8443` | `POST /api/v1/ingest`, `POST /api/v1/provision/claim` |
| TCP DTU | `:9001` (optional TLS via `IOT_TCP_TLS_ADDR`) | `REG:<device_id>:<secret>` then JSON lines |
| UDP | `:9002/udp` | `REG:<device_id>:<secret>\|{json}` |
| JT/T 808 | `:6207` | Binary vehicle frames; device ID is the terminal phone BCD |
| NTRIP | `:2101` | Caster Basic auth or `REG:` plus `$GPGGA` / `$GNGGA` |

Standard MQTT devices authenticate with username = device ID and password = device secret, then publish to `devices/{device_id}/telemetry`.

---

## Storage and Forwarding

Fresh installs seed four products with local PostgreSQL history enabled:

| Product ID | Default table | Typical use |
| :--- | :--- | :--- |
| `dtu_temperature` | `dtu_temperature` / `v_dtu_temperature` | Temperature, humidity, voltage, current, RSSI, battery |
| `sensor_env` | `sensor_env` / `v_sensor_env` | Ambient temperature, humidity, pressure, battery |
| `vehicle_gps` | `vehicle_gps` / `v_vehicle_gps` | JT/T 808 and NTRIP position reports |
| `device_telemetry` | `device_telemetry` / `v_device_telemetry` | Generic fallback product |

External sink types implemented in `internal/sink`:

1. `webhook` — HTTP/HTTPS JSON, optional HMAC-SHA256, `X-Idempotency-Key`
2. `mysql_compat` — MySQL 8.0 tables with field mapping
3. `pg_external` — external PostgreSQL
4. `mqtt_external` — republish to another MQTT broker
5. `influx_optional` — InfluxDB 2.7 line protocol
6. `kafka` — Apache Kafka (plain / SCRAM / TLS)
7. `s3_object` — S3-compatible storage (MinIO, OSS, OBS)
8. `amqp` — RabbitMQ
9. `rocketmq` — RocketMQ

Local PostgreSQL history is **not** an external sink. Enable it on the product. The old `pg_local_wide` sink type is rejected by the admin API.

---

## Documentation

| Document | Audience |
| :--- | :--- |
| **[docs/USAGE.md](docs/USAGE.md)** | First-time operators: install, configure, register devices, send telemetry, verify storage |
| [docs/deployment-and-operations-guide.md](docs/deployment-and-operations-guide.md) | Production deploy, HA, backup, certificates, acceptance checks |
| [docs/stress-test-and-capacity-report.md](docs/stress-test-and-capacity-report.md) | Measured capacity on 1C2G and 4C8G hosts |
| [deploy/profiles/README.md](deploy/profiles/README.md) | Minimal Standalone defaults, TimescaleDB, 4C8G, Nginx HA, 1C2G presets |
| [SECURITY.md](SECURITY.md) | Vulnerability reporting and production hardening |
| [CONTRIBUTING.md](CONTRIBUTING.md) | Local checks and pull-request expectations |

---

## Project Layout

```text
cmd/iot-hub/          Service entrypoint
cmd/iot-bench/        Load generator
internal/admin/       REST API and embedded Web console
internal/codec/       Protocol decoders
internal/config/      Environment configuration
internal/pipeline/    Ingester and Outbox dispatcher
internal/sink/        Local PostgreSQL store and 9 external sinks
internal/source/      MQTT, HTTP, TCP, UDP, JT/T 808, NTRIP listeners
internal/store/       Metadata, cache, schema helpers
deploy/               Compose stack, profiles, ops scripts
docs/                 Usage, deployment, and benchmark docs
tests/                Python end-to-end suites
```

---

## Roadmap

These items are **not** native capabilities of the current binary:

- Direct OPC UA or Modbus polling inside `iot-hub`. Today those field protocols reach the hub as MQTT JSON from an edge gateway.
- A production Quantum KMS / HSM backend. `IOT_KMS_PROVIDER=quantum` is a crypto-agility stub; use `local` unless you are extending the provider.
- Built-in Grafana dashboards or a visual rule-chain designer. Downstream tools should read PostgreSQL views, the read-only API, or a sink.

---

## License

IoT Conduit is released under the [MIT License](LICENSE).

Optional components keep their own licenses: TimescaleDB compression and retention policies are Timescale License (TSL) features for private self-hosted use, and `deploy/profiles/edge-neuronex.yml` references a commercially licensed edge gateway with a limited free tier.

---

## Security and Contributing

- Read [SECURITY.md](SECURITY.md) before reporting a vulnerability or deploying to production.
- Contributions are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md).
- Keep documentation, UI copy, and examples in English, and never commit `.env` files, private keys, or real device secrets.
