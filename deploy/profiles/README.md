# IoT Conduit Compose Profiles and Scale-Out Templates

IoT Conduit uses one binary and one Compose file. The **default Quick Start is Minimal Standalone**: two containers (`iot-hub:v2.2.1` + `postgres:16.8-alpine`), embedded MQTT, and plain PostgreSQL 16. `deploy/.env.example` sizes that stack for a 2 vCPU / 4 GiB host.

TimescaleDB compression, the 4C8G high-capacity preset, and multi-instance HA are opt-in.

- By default (`IOT_STORAGE_MODE=decoupled`), the core 2-container stack stores lightweight metadata, per-device **Reported Shadow**, bounded **Message Traces** (in memory, last 20 per device), and a self-cleaning `sys_outbox` (`IOT_OUTBOX_DELIVERED_RETENTION=24h`).
- Full step-by-step deployment & operations guide: [../../docs/deployment-and-operations-guide.md](../../docs/deployment-and-operations-guide.md).
- Each product independently selects its storage & forwarding mode via the product-level **local PostgreSQL wide-table checkbox** (`local_pg_enabled`) and external forwarding rules: **Mode 0** (shadow-only debug), **Mode 1** (direct synchronous local PG wide table + `iot_reader` views, bypassing Outbox), **Mode 2** (9 pure external sinks via Outbox: `webhook`, `mysql_compat`, `pg_external`, `mqtt_external`, `influx_optional`, `kafka`, `s3_object`, `amqp`, `rocketmq`), or **Mode 3** (atomic single-tx local PG + external Outbox). (Set `IOT_STORAGE_MODE=legacy_pg_primary` only as a deprecated compatibility override forcing local PG for all products.)
- Phase 2 (`v2.2.1`) delivers **TimescaleDB 2.18+ hypertable compression & retention**, **PostgreSQL `LISTEN/NOTIFY` multi-instance cluster sync**, **Stage 2 commit-bound Business ACK**, and **Nginx L4/L7 Dual-Replica Embedded-MQTT HA** (`emqx/nanomq:0.22.8` / `ext-broker` has been completely removed from Phase 2 deliverables following Round 3 stress-test findings).

## Deployment modes

| Mode | How to start | What runs |
| :--- | :--- | :--- |
| **Minimal Standalone (default)** | `bash scripts/install.sh` | `iot-hub` + `postgres:16.8-alpine` |
| **TimescaleDB (opt-in)** | `bash scripts/install.sh --profile timescaledb` | `iot-hub` + `timescale/timescaledb:2.18.2-pg16` |
| **Scale-out HA (opt-in)** | `docker compose -f docker-compose.yml -f profiles/multi-instance.yml -f profiles/nginx-ha.yml up -d` | Two `iot-hub` replicas behind Nginx |

Upgrade an existing standalone install to TimescaleDB only after a backup. `install.sh --profile timescaledb` refuses to continue if `.env` still points `IOT_PG_DSN` at `@postgres:`.

## Available Profiles (`../docker-compose.yml`)

1. **`timescaledb`** (`timescale/timescaledb:2.18.2-pg16`, attached to `backend-db-net`)
   - Enables TimescaleDB hypertable conversion, columnar compression (`segmentby = 'device_id'`, `orderby = 'device_ts DESC'`), and automated retention policies for products with `local_pg_enabled=true` under heavy telemetry volume (`-72.3%` storage footprint measured in 4C8G Golden Stack stress tests).
   - Controlled via `.env`:
     - `IOT_TIMESCALE_ENABLED=false` on the default standalone template (`auto` auto-detects the extension; `true` requires TimescaleDB)
     - `IOT_TIMESCALE_CHUNK_INTERVAL="7 days"`
     - `IOT_TIMESCALE_COMPRESS_AFTER="7 days"`
     - `IOT_TIMESCALE_RETENTION_DAYS=0` (`> 0` adds automatic chunk drop retention policy)
     - `IOT_TIMESCALE_INIT_TIMEOUT=2m` (bounded startup timeout for TimescaleDB extension/hypertable initialization)
   - **License Notice**: TimescaleDB compression and retention policies use the Timescale License (**TSL**), which permits **private self-hosted deployments only** (not offered as a managed DBaaS).
   - Start with (from `deploy/`):
     ```bash
     # Fresh install automatically sets IOT_PG_DSN=@timescaledb:5432 and IOT_TIMESCALE_ENABLED=true:
     bash scripts/install.sh --profile timescaledb

     # Or manual start against an existing .env configured for @timescaledb:5432:
     IOT_PG_DSN="postgres://${PG_USER}:${PG_PASSWORD}@timescaledb:5432/${PG_DB}?sslmode=disable" \
       docker compose --profile timescaledb up -d --no-deps iot-hub timescaledb
     ```

2. **`mysql-full`** (`mysql:8.0.41`, attached to `default` network)
   - Dedicated MySQL 8.0 target/compatibility profile for testing `mysql_compat` forwarding or legacy dashboard integration.
   - Start with:
     ```bash
     docker compose --profile mysql-full up -d
     ```

3. **`influx-opt`** (`influxdb:2.7.11-alpine`, attached to `default` network)
   - Optional secondary telemetry time-series forwarding target (`InfluxDB 2.7` Line Protocol) configured via the `influx_optional` sink.
   - Start with:
     ```bash
     docker compose --profile influx-opt up -d
     ```

## High-Capacity 4C8G Preset (`high-capacity-4c8g.env.example`)

Use this on a 4 vCPU / 8 GiB host when the default 2C4G limits are too small:

```bash
ENV_EXAMPLE=profiles/high-capacity-4c8g.env.example bash scripts/install.sh
# Optional TimescaleDB on the same host:
ENV_EXAMPLE=profiles/high-capacity-4c8g.env.example bash scripts/install.sh --profile timescaledb
```

Key 4C8G values: `IOT_HUB_MEM_LIMIT=2g`, `IOT_HUB_GOMEMLIMIT=1700MiB`, `PG_MEM_LIMIT=2560m`, `IOT_INGEST_WORKERS=8`, `IOT_BATCH_SIZE=500`, `IOT_PG_MAX_CONNS=32`. Measured 4C8G capacity is in [../../docs/stress-test-and-capacity-report.md](../../docs/stress-test-and-capacity-report.md).

## Low-Spec 1C2G Preset (`low-spec-1c2g.env.example`)

For entry-level **1 vCPU / 2 GiB RAM** hosts serving **<= 1,000 devices**, deploy **Phase 2 (`v2.2.1`) + vanilla `postgres:16.8-alpine`** using the dedicated `low-spec-1c2g.env.example` template (recommended over `v2.1.0`, and preferred over `timescaledb` on 1C2G unless disk compression/retention is required for `>= 0.3 GiB/day` telemetry):

- **Memory & GUC Budget**: `IOT_HUB_MEM_LIMIT=640m` (`IOT_HUB_GOMEMLIMIT=520MiB`), `PG_MEM_LIMIT=896m`, `PG_SHM_SIZE=128m`, `PG_SHARED_BUFFERS=256MB`, `PG_WORK_MEM=4MB`, `PG_EFFECTIVE_CACHE_SIZE=640MB`, `PG_MAX_WAL_SIZE=512MB`, `PG_MAX_CONNECTIONS=60`.
- **Pipeline & Feature Tuning**: `IOT_MQTT_MODE=embedded`, `IOT_CLUSTER_SYNC_ENABLED=false`, `IOT_TIMESCALE_ENABLED=false`, `IOT_INGEST_WORKERS=2`, `IOT_BATCH_SIZE=200`, `IOT_FLUSH_INTERVAL=100ms`, `IOT_PG_MAX_CONNS=12`, `IOT_INGEST_QUEUE_SIZE=4096`, `IOT_OUTBOX_WORKERS_PER_SINK=1`.
- **Verified 1C2G Capacity (`P2-PG`, 0 OOM, 100% persistence)**:
  - `1,000` MQTT devices @ `1s`: **999.83 pps**, **P99 13.71 ms**
  - `1,000` MQTT devices @ `200ms`: **4,998.23 pps**
  - Mixed MQTT + HTTP burst: **13.8k r/s** (`997.99` MQTT + `12,828.80` HTTP)
- **Install Command** (from `deploy/`):
  ```bash
  ENV_EXAMPLE=profiles/low-spec-1c2g.env.example bash scripts/install.sh
  ```
  > If you enable `--profile timescaledb` on 1C2G for `>= 0.3 GiB/day` disk compression/retention, `low-spec-1c2g.env.example` pre-tunes `TSDB_MEM_LIMIT=896m`, `IOT_TIMESCALE_CHUNK_INTERVAL="1 day"`, and `IOT_TIMESCALE_COMPRESS_AFTER="1 day"` — also set `IOT_TIMESCALE_RETENTION_DAYS > 0`.

## Multi-Instance Cluster & Nginx L4/L7 HA Overlay (`multi-instance.yml` + `nginx-ha.yml`)

Deploy 2 active-active `iot-hub` replicas (`iot-hub` + `iot-hub-2`, both running **1-Hop Embedded MIT `mochi-mqtt`** with `GOMEMLIMIT=1700MiB`) behind `nginx-ha` (`nginx:1.27.5-alpine`), sharing PostgreSQL / TimescaleDB on `backend-db-net` with real-time `LISTEN/NOTIFY` cluster event sync (`IOT_CLUSTER_SYNC_ENABLED=true`, channel `iothub_cluster_events`):

```bash
# Run from deploy/ (add --profile timescaledb if using TimescaleDB):
docker compose -f docker-compose.yml -f profiles/multi-instance.yml -f profiles/nginx-ha.yml up -d
```

- **Full-Protocol L4/L7 Balancing (`nginx-ha.yml` + `nginx-ha.conf.example`)**:
  - Moves all 10 host ports on `iot-hub` (`127.0.0.1:11883/:18883/:18083/:18088/:18090/:18443/:19001/:19002/:16207/:12101`) and `iot-hub-2` (`127.0.0.1:21883/:28883/:28083/:28088/:28090/:28443/:29001/:29002/:26207/:22101`) to loopback so `nginx-ha` (`read_only: true`, `cap_drop: [ALL]`, non-root `101:101`, `nofile=65535`) owns all public ports without conflicts:
    - **L4 Stream (`least_conn` + `so_keepalive=on`)**: `:1883` MQTT, `:8883` MQTTS TLS/PQC passthrough, `:8083` MQTT WebSocket, `:8443` HTTPS/PQC TLS, `:9001` TCP, `:6207` JT808, `:2101` NTRIP, `:9002/udp` UDP.
    - **L7 HTTP (`resolver 127.0.0.11` + `resolve`)**: `:8088` Admin Console (`ip_hash` sticky sessions) and `:8090` HTTP ingest (`non_idempotent` automatic retry on `POST /api/v1/ingest`).
  - Set `IOT_TRUSTED_PROXIES=127.0.0.1/32,10.0.0.0/8,172.16.0.0/12,192.168.0.0/16` in `.env` so admin login rate-limiting and audit logs record real client IPs from `X-Forwarded-For`.
- **Real-Time Cluster Sync (`LISTEN/NOTIFY`)**: Cache reloads (`cache_reload`), sink reloads (`sink_reload`), device kicks (`kick_device`), local wide-table invalidations (`invalidate_table`), outbox backlog invalidations (`invalidate_backlog`), TLS reloads (`tls_reload`), and admin session revocations (`session_revoke`) propagate across both replicas automatically.
- **DB Pool Budgeting**: `multi-instance.yml` budgets per-replica PostgreSQL pool connections via `IOT_CLUSTER_PG_MAX_CONNS` (default `20` per replica, keeping `2 * 20 <= PG max_connections=100`).
- **Stage 2 DTU Business ACK (`IOT_BUSINESS_ACK_*` & `business_ack_enabled`)**:
  - Opt-in commit-bound downstream reply after PG/Outbox commit (1-Hop direct reply via embedded MQTT `InlineClient: true`; 0 ACKs emitted on DB failure/rollback): enable globally (`IOT_BUSINESS_ACK_ENABLED=true`), via product CSV (`IOT_BUSINESS_ACK_PRODUCTS`), or per product (`business_ack_enabled=true`).
  - Micro-batches by `(device_id, reply_topic)` (`IOT_BUSINESS_ACK_BATCH_WINDOW=50ms`, `IOT_BUSINESS_ACK_MAX_BATCH=100`, `IOT_BUSINESS_ACK_QOS=0|1`) on standard/custom topics, while Aliyun (`/sys/...`), OneNET (`$sys/...`), and Huawei (`$oc/...`) emit immediate 1:1 replies bypassing the 50ms micro-batch window.
- **HA SPOF Boundaries**: `multi-instance.yml` + `nginx-ha.yml` eliminates the `iot-hub` gateway replica SPOF while delivering 1-Hop zero-loss MQTT; in single-host Compose, `nginx-ha` (front externally with cloud SLB / Keepalived VIP in multi-node deployments) and `postgres`/`timescaledb` (target an external primary-standby PostgreSQL cluster via `IOT_PG_DSN` for DB HA) remain single-instance boundaries.

## Edge Polling Companion (`edge-neuronex.yml`)

For L3 industrial polling protocols (`OPC UA`, `Modbus TCP/RTU`, `DL/T 645`, `CJ/T 188`), deploy an edge gateway on the plant IPC to poll PLCs/meters locally and forward standardized JSON over MQTT (`:1883` / `:8883`) to `iot-hub`:

```bash
docker compose -f ../docker-compose.yml -f edge-neuronex.yml up -d
```

> **License & Tag Limit Notice**: `edge-neuronex.yml` uses `emqx/neuronex:3.5.1` (EMQ commercial license with a **30-tag free-tier limit**; commercial licensing is required beyond 30 tags). It is strictly an optional L3 companion template and is not part of the MIT/BSD/PostgreSQL core stack.
