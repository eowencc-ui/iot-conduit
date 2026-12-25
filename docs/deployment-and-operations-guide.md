# IoT Conduit v2.2.1 Deployment and Operations Guide

> **Applicable Version**: `iot-hub:v2.2.1` (Phase 2 expansion and clustering delivery release; upgraded from `v2.2.0` with traceable build version metadata, console polling diff-gating, DLQ payload modal inspection, and field acceptance specifications for the two core business chains)
>
> **Core Component Naming**: The project is branded **IoT Conduit**, with `iot-hub` as the core Go binary, Docker service, and image name (`iot-hub:v2.2.1`).
>
> **Security Red Line**: This document is a Git-tracked operations guide. **Never commit real production passwords, API tokens, master keys (`IOT_MASTER_KEY`), or SSH credentials.** Keep environment-specific credentials in a local file ignored by `.gitignore` (matching `*.local.md`), and treat `/opt/iot-hub-p2/deploy/.env` (mode `600`) on the production host as the source of truth.
>
> **Related Documentation**: [README](../README.md) | [Stress Test and Capacity Report](stress-test-and-capacity-report.md)

---

## 1. Architecture Overview and Version / Branch Layout

### 1.1 Version and Branch Positioning

| Version / Tag | Git Branch | Server Deploy Dir | Data Volume / Image | Role and Rollback Strategy |
| :--- | :--- | :--- | :--- | :--- |
| **`v2.2.1` (Phase 2 traceable release, succeeds `v2.2.0`)** | `v2.2-phase2` | `/opt/iot-hub-p2` | `iot-hub:v2.2.1` / `iothub-p2_pg_data` | **Current recommended production release**: uses the **TimescaleDB 2.18.2 + embedded MIT `mochi-mqtt` golden two-container stack** and **Nginx L4/L7 full-protocol dual-replica cluster** (synced via PG `LISTEN/NOTIFY`; external `emqx/nanomq:0.22.8` has been completely removed from deliverables). Supports custom table names / `column_name` mapping, `-ldflags` build metadata (`version`/`git_commit`/`build_time`), console polling diff-gate, DLQ payload modal, and dual business-chain acceptance standards. |
| **`v2.1.0` (Phase 1 frozen baseline)** | `v2-storage-as-sink` | `/opt/iot-hub` | `iot-hub:v2.1.0` / `deploy_pg_data` | **Frozen rollback stack**: preserved untouched for fast, lossless rollback via `/opt/iot-hub-switch.sh`. |
| `v1.0-core` (initial archive) | `v1-pg-default-store` / `main` | -- | -- | Historical store-everything-by-default architecture archived; legacy `iot-gateway/` is archived under `archive/v1-iot-gateway/` (never use for new production deployments). |

### 1.2 Storage-as-a-Sink Core Data Flow

IoT Conduit uses a **single-image, multi-profile** delivery architecture (Go 1.24+ statically compiled single binary + `//go:embed` fully offline console):

- **Mode 0 (Shadow Debug Only)**: When "Enable local PostgreSQL history storage" (`local_pg_enabled=false`) is unchecked and no external forwarding rule matches, zero PG history rows are written; only the 64-shard in-memory state, device shadow, and last 20 message traces are updated.
- **Mode 1 (Direct Local PG History)**: When `local_pg_enabled=true` and no external rule matches, `Ingester` batches rows in a single transaction directly into the lock-free wide table and `v_*` read-only view (bypassing `sys_outbox`), automatically granting access to the restricted read-only role `iot_reader`.
- **Mode 2 (External Forwarding Only)**: When local PG is disabled and external forwarding rules match, zero local business wide-table writes occur; messages are enqueued into `sys_outbox` in a single transaction and delivered **At-Least-Once** to 9 external sink types (`webhook`, `mysql_compat`, `pg_external`, `mqtt_external`, `influx_optional`, `kafka`, `s3_object`, `amqp`, `rocketmq`).
- **Mode 3 (Dual-Path: Local PG + External Forwarding)**: When both are enabled, the local wide table write and the external `sys_outbox` enqueue commit atomically within a single PostgreSQL transaction.

---

## 2. Four Complete Deployment Profiles

### Option A: Single-Host Two-Container Deployment (Recommended Starting Architecture)

Suitable for standard cloud servers (e.g., Ubuntu 22.04/24.04 or Debian 12). Runs only `iot-hub` + `postgres:16.8-alpine` by default with security hardening (non-root UID `10001`, `read_only: true`, `cap_drop: [ALL]`, isolated backend DB network).

#### Prerequisites
- Docker Engine `>= 24.0` and Docker Compose v2 plugin (`docker compose version`)
- `openssl` and `curl` available
- Available host RAM `>= 2 GiB`, free disk space `>= 20 GiB`
- **Default Quick Start**: `bash scripts/install.sh` starts Minimal Standalone (`iot-hub` + plain PostgreSQL 16) with the 2C4G limits in `deploy/.env.example`.
- **1 vCPU / 2 GiB Low-Spec Requirement**: On a `1 vCPU / 2 GiB RAM` host (`<= 1,000` devices), you **must** use the low-spec template `profiles/low-spec-1c2g.env.example` (`ENV_EXAMPLE=profiles/low-spec-1c2g.env.example bash scripts/install.sh`). **Never** apply the 4C8G container memory limits (`IOT_HUB_MEM_LIMIT=2g` + `PG_MEM_LIMIT=2560m`) on a 2 GiB host, or you risk host OOM kills or severe swap thrashing.

#### Step-by-Step Commands
```bash
# 1. Enter the deploy directory (example: Phase 2 production path /opt/iot-hub-p2/deploy)
cd /opt/iot-hub-p2/deploy

# 2. Optional: build iot-hub:v2.2.1 from source with traceable version metadata
docker compose build \
  --build-arg APP_VERSION=v2.2.1 \
  --build-arg GIT_COMMIT="$(git rev-parse --short HEAD 2>/dev/null || echo dev)" \
  --build-arg BUILD_TIME="$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
  iot-hub

# 3. Generate a strong random .env, issue self-signed TLS certs, start both containers, and initialize iot_reader
bash scripts/install.sh

# To customize external port bindings or env vars, edit .env first, then run:
# chmod 600 .env && docker compose up -d
```

#### Verification Criteria
```bash
# 1. Both containers report healthy
docker compose ps

# 2. Health endpoint and version return v2.2.1 (with git_commit / build_time)
curl -fsS http://127.0.0.1:8088/api/v1/healthz | grep -E '"status":"ok"|"version":"v2\.2\.1"'
# Read Admin Token from .env to verify overview endpoint (never paste plaintext output into tickets or chats)
ADMIN_TOK="$(grep -E '^IOT_ADMIN_API_TOKEN=' .env | cut -d= -f2-)"
curl -fsS -H "Authorization: Bearer ${ADMIN_TOK}" http://127.0.0.1:8088/api/v1/admin/overview | grep -E '"version":"v2\.2\.1"|"git_commit"|"db_ok":true'

# 3. Confirm iot_reader cannot read sensitive system tables (expect Permission denied)
PG_READER_PASS="$(grep -E '^IOT_READONLY_PG_PASSWORD=' .env | cut -d= -f2-)"
docker exec -e "PGPASSWORD=${PG_READER_PASS}" iot-hub-postgres \
  psql -U iot_reader -d iot_hub -c "SELECT count(*) FROM sys_devices;"
```

---

### Option B: Fully Air-Gapped Offline Bundle Deployment

Designed for completely isolated customer data centers with zero internet access. Every component (Go binary, frontend assets, PostgreSQL / TimescaleDB / Nginx HA images) operates with zero external network validation.

#### 1. Package on an Online Build Host (`build-offline.sh`)
```bash
cd deploy/

# Base offline bundle (iot-hub:v2.2.1 + postgres:16.8-alpine + all scripts and profile templates)
bash scripts/build-offline.sh

# To also include TimescaleDB 2.18.2 and Nginx HA images offline, pass --include-profiles:
bash scripts/build-offline.sh --include-profiles

# For ARM64 edge/server targets (requires pre-built arm64 iot-hub:v2.2.1 via buildx):
# bash scripts/build-offline.sh --arch arm64 --include-profiles
```
Artifacts are written to `dist/` (at release packaging time, `build-offline.sh` binds the current `v2.2.1` Git commit + image digest and generates matching checksums; **never hand-edit or overwrite legacy `iot-hub-v2.2.0-offline.tar.gz.sha256`**):
- `iot-hub-v2.2.1-offline.tar.gz`
- `iot-hub-v2.2.1-offline.tar.gz.sha256`

> **Bundle Compliance Checks**: `build-offline.sh` verifies CPU architecture consistency between local and target images (re-pulling if `--arch` differs from local cache; `--include-profiles` adds `timescale/timescaledb:2.18.2-pg16` and `nginx:1.27.5-alpine`, for 4 clean NanoMQ-free images total). It bundles `BUILD_INFO.txt`, `README.md`, `docs/deployment-and-operations-guide.md`, `docs/stress-test-and-capacity-report.md`, `profiles/{README.md,multi-instance.yml,nginx-ha.yml,nginx-ha.conf.example}`, and `scripts/{install,backup,restore,rotate-cert,smoke-check}.sh` (stripping `\r` CRLF from `.env.example`, `*.sh`, `*.yml`, and `*.conf.example`), builds reproducible tarballs (`--sort=name --owner=0 --group=0 --numeric-owner` + `gzip -n`), and excludes developer-only `build-offline.sh`. If `edge-neuronex.yml` (`emqx/neuronex:3.5.1`) is included, the terminal warns that it is commercially licensed by EMQ as an optional L3 edge polling sidecar and its free tier has a **30-tag limit**.

#### 2. Install on the Air-Gapped Target Host (`install.sh`)
```bash
# 1. Transfer the tarball and checksum file to the target host (e.g., /opt/iot-hub-p2/) and verify integrity
sha256sum -c iot-hub-v2.2.1-offline.tar.gz.sha256

# 2. Extract and run one-click install + offline smoke check
tar -xzf iot-hub-v2.2.1-offline.tar.gz
cd iot-hub-offline
bash scripts/install.sh
bash scripts/smoke-check.sh

# If built with --include-profiles and deploying directly with TimescaleDB:
# bash scripts/install.sh --profile timescaledb
```
`install.sh` automatically:
1. Runs `docker load -i images.tar` to import offline images;
2. Copies `.env.example` (stripping potential CRLF `\r`) if `.env` does not exist, generates strong random secrets via `openssl rand` (`PG_PASSWORD`, `IOT_READONLY_PG_PASSWORD`, `IOT_MASTER_KEY`, `IOT_ADMIN_PASSWORD`, `IOT_ADMIN_API_TOKEN`, `IOT_READONLY_API_TOKEN`), and sets `chmod 600`;
3. Runs `scripts/rotate-cert.sh --no-reload` if `./certs/server.{crt,key}` are missing to generate an internal CA and ECDSA server certificate;
4. Starts containers and waits for PG and `/app/iot-hub --healthcheck` readiness using resolved Compose container IDs;
5. Creates/updates the least-privilege read-only role `iot_reader`, granting `SELECT` on `v_*` and custom views/wide tables registered in `sys_products.view_name`, and revoking access to all 11 `sys_*` system tables (including `sys_runtime_meta`).

#### Verification Criteria
- Run the zero-dependency offline script `bash scripts/smoke-check.sh` inside `iot-hub-offline/` (checks container health, `/api/v1/healthz`, `sys_schema_migrations`, `iot_reader` least privilege, and TLS certs). If full source and Python are available, you can also run `python3 tests/verify_acceptance.py --section 3` to cover `backup.sh`/`restore.sh`/`rotate-cert.sh`.
- Open `http://<TARGET_IP>:8088` in an air-gapped browser and confirm console CSS and all 7 JS modules load `200 OK` with zero external CDN errors.

---

### Option C: TimescaleDB 2.18.2 Time-Series Compression and Retention Profile

Suitable when `local_pg_enabled=true` is enabled and single-table volumes reach tens or hundreds of millions of points requiring automatic columnar compression and chunk expiration.

> [!IMPORTANT]
> **TimescaleDB TSL License Notice**: Automatic columnar compression (`add_compression_policy`) and automatic retention (`add_retention_policy`) in `timescale/timescaledb:2.18.2-pg16` are **Timescale License (TSL)** features. They are **permitted only for private self-hosted deployments** and may not be packaged or sold as a managed DBaaS offering.

#### Prerequisites
Configure in `.env`:
- `IOT_TIMESCALE_ENABLED=true` (or `auto`)
- `IOT_TIMESCALE_CHUNK_INTERVAL="7 days"` (allowlisted intervals such as `"1 day"`, `"7 days"`)
- `IOT_TIMESCALE_COMPRESS_AFTER="7 days"`
- `IOT_TIMESCALE_RETENTION_DAYS=0` (set `> 0`, e.g. `90`, to automatically drop chunks older than 90 days; setting it back to `0` removes the retention policy during startup/reconciliation)
- `IOT_TIMESCALE_INIT_TIMEOUT="2m"` (bounded startup timeout covering extension checks and hypertable/policy reconciliation across all materialized wide and archive tables)
- **Critical DSN**: Point `IOT_PG_DSN` at the `timescaledb` container hostname:
  `IOT_PG_DSN=postgres://iothub:<PG_PASSWORD>@timescaledb:5432/iot_hub?sslmode=disable`
  (A fresh run of `bash scripts/install.sh --profile timescaledb` automatically writes `@timescaledb:5432` and `IOT_TIMESCALE_ENABLED=true`, skips the default `postgres` container, and starts `timescaledb` and `iot-hub` in order. If `.env` already exists and still points to `@postgres:`, the script **fails immediately with `exit 1`** so you do not wait on a doomed timeout.)

#### Step-by-Step Commands
```bash
cd /opt/iot-hub-p2/deploy

# 1. Fresh one-click TimescaleDB 2.18.2 deployment (configures DSN, skips vanilla postgres, initializes iot_reader)
bash scripts/install.sh --profile timescaledb

# 2. Manual start/rebuild of TimescaleDB 2.18.2 and iot-hub only (avoids mixing data dirs with vanilla postgres)
# docker compose --profile timescaledb up -d --no-deps timescaledb iot-hub
```

#### TimescaleDB-Specific Backup and Restore
Because TimescaleDB maintains internal `_timescaledb_catalog` / `_timescaledb_internal` metadata and compressed chunks, **never overwrite it using a plain `pg_dump --clean`**. Both `backup.sh` and `restore.sh` natively detect and handle TimescaleDB:
```bash
# Backup (auto-detects running iot-hub-timescaledb, omits --clean, injects -- # IOT_HUB_TIMESCALE=1 header)
bash scripts/backup.sh backups/tsdb_$(date +%Y%m%d).sql.gz

# Restore into a drill or DR database (recreates clean DB, CREATE EXTENSION timescaledb,
# timescaledb_pre_restore() -> import SQL -> timescaledb_post_restore() -> rebuild iot_reader least privilege)
bash scripts/restore.sh backups/tsdb_20261209.sql.gz iot_hub_restore_check
```

#### Verification Criteria
- Open the console "Overview" page and confirm the bottom "TimescaleDB" card shows extension version, hypertable count, compressed chunks, and TSL notice.
- After creating a product with `local_pg_enabled=true`, verify in SQL:
  `SELECT hypertable_name, compression_enabled FROM timescaledb_information.hypertables;`
- Run `python3 tests/verify_v2_phase2_profiles.py --profile timescaledb` and confirm `ALL_PASS` (including column promotion on compressed hypertables, `iot_hub_tsdb_restore_test` row-count parity, and `TSDB-6` `policy_retention` `run_job()` chunk eviction).

---

### Option D: Nginx L4/L7 Full-Protocol HA + Dual `iot-hub` Embedded MQTT Cluster

Designed for high-concurrency MQTT/HTTP device fleets requiring horizontal `iot-hub` scaling and **dual-replica Hub failover**. The entire stack strictly uses **1-Hop embedded MIT `mochi-mqtt` (`IOT_MQTT_MODE=embedded`) + Nginx L4/L7 (`nginx:1.27.5-alpine`) + PostgreSQL `LISTEN/NOTIFY`**. (`emqx/nanomq:0.22.8` has been completely removed from Phase 2 deliverables due to its 28k ephemeral port exhaustion and 2-Hop drop bottleneck.)

#### Topology and Failover Design
- **Full-Protocol HA Load Balancer (Nginx `http {}` + `stream {}`)**: Runs pinned `nginx:1.27.5-alpine` on `iot-hub-net` (`read_only: true`, `cap_drop: [ALL]`, non-root `101:101`, `nofile=65535`, `worker_connections=16384`; template at `profiles/nginx-ha.conf.example`), owning all external ports and dynamically routing to active-active backends `iot-hub` and `iot-hub-2`:
  - **MQTT L4 Pass-Through (1-Hop, Zero Drops)**: `stream {}` balances `:1883` (MQTT TCP), `:8883` (MQTTS TLS 1.3 + PQC end-to-end pass-through), and `:8083` (MQTT over WS) using `least_conn` and `so_keepalive=on`. Devices connect directly to each replica's embedded `mochi-mqtt`, eliminating HTTP ACL webhook port storms and 2-Hop message loss.
  - **Dynamic DNS Resolution**: `nginx-ha.conf.example` sets `resolver 127.0.0.11 valid=5s ipv6=off;`, `zone ... 64k;`, and `resolve` in both `http {}` and `stream {}`, allowing container IP changes after recreation to refresh within seconds without restarting Nginx.
  - **Sticky Sessions and Non-Idempotent Retries**: `:8088` console/DLQ upstream uses `ip_hash;` so an operator session stays on one replica. `:8090` `location = /api/v1/ingest` enables `proxy_next_upstream ... non_idempotent` to fail over automatically during single-replica restarts.
  - **Full-Protocol L4 Pass-Through**: `stream {}` also proxies `:8443` (HTTPS/PQC TLS), `:9001` (TCP), `:6207` (JT/T 808), `:2101` (NTRIP), and `:9002/udp` (UDP). Configure `IOT_TRUSTED_PROXIES=127.0.0.1/32,10.0.0.0/8,172.16.0.0/12,192.168.0.0/16` so right-to-left XFF parsing logs real client IPs.
- **Real-Time State Sync and Cross-Replica Kick**: Both replicas share `postgres` / `timescaledb` (`backend-db-net`) and sync 7 event types over PostgreSQL `LISTEN/NOTIFY` (channel `iothub_cluster_events`): `cache_reload` (including targeted `device:`/`product:` partial reloads via `ReloadDevice`/`ReloadProduct`), `sink_reload`, `kick_device`, `invalidate_table`, `invalidate_backlog`, `session_revoke`, and `tls_reload`.
- **Stage 2 DTU Post-Commit Business ACK (`internal/source/business_ack.go`)**: For industrial DTUs that lack MQTT QoS 2 or require "storage-committed confirmation" semantics, Stage 2 business ACKs can be opted in per product (`business_ack_enabled=true`, default `false` for legacy compatibility) or globally via `.env` (`IOT_BUSINESS_ACK_ENABLED=true` / `IOT_BUSINESS_ACK_PRODUCTS`):
  - **1-Hop Commit-Bound Semantics**: Only after an uplink message containing `msg_id` commits to PG or enqueues into `sys_outbox` does `BusinessAckDispatcher` (bounded non-blocking queue `cap=4096`) micro-batch by `(device_id, reply_topic)` (`IOT_BUSINESS_ACK_BATCH_WINDOW=50ms`, `0` sends immediately; `IOT_BUSINESS_ACK_MAX_BATCH=100`; `IOT_BUSINESS_ACK_QOS=0|1`) and publish a JSON ACK (**Aliyun `/sys/...`, OneNET `$sys/...`, and Huawei `$oc/...` always send immediate 1:1 replies with `id`/`code:200`**). `EmbeddedMQTTSource` sets `InlineClient: true` to bypass auth/ingest for internal ACKs while blocking external devices from spoofing reply topics.
- **Memory Guardrails and HA SPOF Boundaries (Delivery Scope)**:
  1. **OOM Guard and PG Pool Budget**: `multi-instance.yml` gives `iot-hub-2` the same `mem_limit: 2g` + `GOMEMLIMIT=1700MiB` as the primary replica. `IOT_CLUSTER_PG_MAX_CONNS` (default `20` per replica) keeps total connections within budget (`2 x 20 + LISTEN/NOTIFY <= PG max_connections=100`).
  2. **Single Point of Failure (SPOF) Boundaries**: `multi-instance.yml` + `nginx-ha.yml` deliver **dual-replica Hub failover**. In the single-host Compose layout, **`nginx-ha` (single reverse proxy; put a cloud SLB / Keepalived VIP in front for multi-node HA)** and **`postgres` / `timescaledb` (single DB node; point `IOT_PG_DSN` at an external primary/standby or Patroni PostgreSQL cluster for DB HA)** remain single-instance boundaries.
  3. **Replica-Local Views**: The cluster bus synchronizes metadata, rules, kicks, sessions, and TLS reloads; the in-memory last-20 trace buffer is replica-local, and Overview aggregates dual-replica status via `sys_runtime_meta`.

#### Prerequisites and Key `.env` Settings
Verify or update these settings in `deploy/.env` (`install.sh` generates all secrets):
```dotenv
IOT_MQTT_MODE=embedded
IOT_HUB_MEM_LIMIT=2g
IOT_HUB_GOMEMLIMIT=1700MiB
IOT_BUSINESS_ACK_ENABLED=false
IOT_BUSINESS_ACK_PRODUCTS=
IOT_BUSINESS_ACK_BATCH_WINDOW=50ms
IOT_BUSINESS_ACK_MAX_BATCH=100
IOT_BUSINESS_ACK_QOS=0
IOT_CLUSTER_SYNC_ENABLED=true
IOT_CLUSTER_PG_MAX_CONNS=20
IOT_TRUSTED_PROXIES=127.0.0.1/32,10.0.0.0/8,172.16.0.0/12,192.168.0.0/16
IOT_DEVICE_TOUCH_INTERVAL=5s
IOT_DEVICE_OFFLINE_TIMEOUT=2m
```

#### Step-by-Step Commands
Use the conflict-free `profiles/nginx-ha.yml` overlay (remaps all 10 direct ports of `iot-hub` to `127.0.0.1:11883/:18883/:18083/:18088/:18090/:18443/:19001/:19002/:16207/:12101` and `iot-hub-2` to `127.0.0.1:21883/:28883/:28083/:28088/:28090/:28443/:29001/:29002/:26207/:22101`, letting `nginx:1.27.5-alpine` own all external ports):

```bash
cd /opt/iot-hub-p2/deploy

# Start PostgreSQL + iot-hub + iot-hub-2 + Nginx HA (zero port conflicts; append --profile timescaledb for TSDB)
docker compose \
  -f docker-compose.yml \
  -f profiles/multi-instance.yml \
  -f profiles/nginx-ha.yml up -d
```

> If using an external cloud SLB / L4 load balancer instead of local `nginx-ha`, mount `profiles/multi-instance.yml` directly and target `:1883/:8088/:8090/...` on both hosts.

| Node | Host Listen Ports | Purpose |
| :--- | :--- | :--- |
| **`nginx-ha`** | `:1883` / `:8883` / `:8083` / `:8088` / `:8090` / `:8443` / `:9001` / `:9002(udp)` / `:6207` / `:2101` | Unified L4/L7 ingress (MQTT/MQTTS/WS L4 balancing, console `ip_hash`, HTTP including `/api/v1/ingest` `non_idempotent` failover, HTTPS/TCP/UDP/JT808/NTRIP pass-through) |
| **`iot-hub`** | `127.0.0.1:11883` / `18883` / `18083` / `18088` / `18090` / `18443` / `19001` / `19002(udp)` / `16207` / `12101` | Primary replica (embedded MQTT, loopback-only for per-replica metrics and hot-reload targeting) |
| **`iot-hub-2`** | `127.0.0.1:21883` / `28883` / `28083` / `28088` / `28090` / `28443` / `29001` / `29002(udp)` / `26207` / `22101` | Secondary replica (embedded MQTT, pool capped via `IOT_CLUSTER_PG_MAX_CONNS=20`) |

#### Verification Criteria
- The console "Overview" page shows the cluster sync card as connected, and the latency/asset card displays the live replica badge (`iot-hub-1` / `iot-hub-2`).
- Run `bash scripts/smoke-check.sh` and `python3 tests/verify_v2_phase2.py --env-file deploy/.env` to verify dual-replica health, `LISTEN/NOTIFY` sync, and `nginx-ha` `:1883/:8088/:8090` load balancing and failover.

---

### Option E: One-Click Remote Sync, Test, and Release Pipeline (`deploy-remote.py`)

For local development workstations (Windows / macOS / Linux, without local Go or Docker installed) to sync code over SSH to a target Linux server for containerized builds, race tests, deployment, and full E2E verification:

1. **Create a local target config** (permanently ignored by `.gitignore` via `**/.env.deploy`; **never commit to Git**):
   ```bash
   cp deploy/.env.deploy.example deploy/.env.deploy
   chmod 600 deploy/.env.deploy
   # Fill in DEPLOY_HOST / DEPLOY_USER / DEPLOY_PASSWORD (or DEPLOY_SSH_KEY), DEPLOY_REMOTE_DIR=/opt/iot-hub-p2, etc.
   ```
2. **Common pipeline commands** (requires `python3` and `paramiko`: `pip install paramiko`):
   ```bash
   # Inspect active remote stack and /api/v1/healthz status
   python deploy/scripts/deploy-remote.py --status

   # Sync source and scripts only (converts text to LF, cleans remote managed dirs, strictly skips .env / certs / backups)
   python deploy/scripts/deploy-remote.py --sync
   # Supports DEPLOY_SSH_STRICT_HOST_KEY=true|false (loads ~/.ssh/known_hosts by default; rejects key mismatches; warns once on unknown hosts; set true to reject unknown hosts)

   # Run full go vet and go test -race inside remote Docker (golang:1.24.2-bookworm)
   python deploy/scripts/deploy-remote.py --test

   # Full pipeline: sync -> Go race tests -> inject GIT_COMMIT/BUILD_TIME -> build/deploy iot-hub:v2.2.1 -> core E2E -> TSDB/cluster E2E -> status
   python deploy/scripts/deploy-remote.py --all
   ```

---

### 2.6 Hardware Sizing and Capacity Planning Reference

> For complete 4-round benchmark data, reconciliation details, and scaling projections, see [Stress Test and Capacity Report](stress-test-and-capacity-report.md).

| Scale Tier | Recommended Spec (CPU / RAM / Disk) | Recommended Profile and Measured Capacity | Key Resource and Pipeline Tuning |
| :--- | :--- | :--- | :--- |
| **Ultra-Light 1C2G** (`<= 1,000` devices) | `1 vCPU / 2 GiB RAM / 20~40 GiB SSD` | **Phase 2 `v2.2.1` + Vanilla PG 16 (Option A + `profiles/low-spec-1c2g.env.example`)**<br>1C isolated benchmark: 1,000 MQTT @ 1s steady **`999.83 pps`** (P99 **`13.71ms`**), 1,000 MQTT @ 200ms **`4,998.23 pps`**, mixed **`13,827 r/s`** (MQTT `997.99` + HTTP `12,828.80`), **`0` OOM / 100% persisted** | `IOT_HUB_MEM_LIMIT=640m`, `IOT_HUB_GOMEMLIMIT=520MiB`, `PG_MEM_LIMIT=896m` (`PG_SHM_SIZE=128m`, `PG_SHARED_BUFFERS=256MB`, `PG_WORK_MEM=4MB`, `PG_EFFECTIVE_CACHE_SIZE=640MB`, `PG_MAX_WAL_SIZE=512MB`, `PG_MAX_CONNECTIONS=60`), `IOT_MQTT_MODE=embedded`, `IOT_CLUSTER_SYNC_ENABLED=false`, `IOT_TIMESCALE_ENABLED=false`, `IOT_INGEST_WORKERS=2`, `IOT_BATCH_SIZE=200`, `IOT_FLUSH_INTERVAL=100ms`, `IOT_PG_MAX_CONNS=12`, `IOT_INGEST_QUEUE_SIZE=4096`, `IOT_OUTBOX_WORKERS_PER_SINK=1` (see Section 2.6.1) |
| **Small Starter / Edge (default Quick Start)** | 2 vCPU / 4 GiB RAM / 40 GiB SSD | **Minimal Standalone**: Option A (two-container) or Option B (offline bundle) | `IOT_HUB_MEM_LIMIT=1g`, `PG_MEM_LIMIT=1536m`, `IOT_PG_MAX_CONNS=20`, `IOT_TIMESCALE_ENABLED=false`, `IOT_CLUSTER_SYNC_ENABLED=false` |
| **Medium Production 4C8G Golden Stack** (steady 2,000 / limit 3,000 devices; batch **21k~23.8k pts/s**, strong consistency, 0 drops) | 4 vCPU / 8 GiB RAM / 40~100+ GiB SSD | Option C (**Embedded MQTT + TimescaleDB 2.18.2**, measured compression **-72.3%**: `1.57 GiB -> 436 MiB`) | `IOT_HUB_MEM_LIMIT=2g`, `IOT_HUB_GOMEMLIMIT=1700MiB`, `TSDB_MEM_LIMIT=2560m` (`shm=256m`, `shared_buffers=768MB`, `work_mem=16MB`, `effective_cache_size=2GB`, `max_wal_size=2GB`), `IOT_INGEST_WORKERS=8`, `IOT_BATCH_SIZE=500`, `IOT_FLUSH_INTERVAL=50ms`, `IOT_PG_MAX_CONNS=32`, `IOT_INGEST_QUEUE_SIZE=16384`; for existing million-row tables migrating to hypertables, set `IOT_TIMESCALE_INIT_TIMEOUT=5m` |
| **Large HA Dedicated Cluster** (30,000~50,000 online; strong consistency **70k~100k pts/s** / peak **120k~150k pts/s**; 10~22B points retained) | 3 nodes: `2x Gateway 8C16G` + `1x DB 16C32G / 1~2T NVMe SSD` | Option D (active-active `nginx-ha.yml` / L4 LB + dedicated TimescaleDB 2.18.2 node) | Per-gateway `IOT_CLUSTER_PG_MAX_CONNS=40~50` (budget: `replicas x IOT_CLUSTER_PG_MAX_CONNS + 20 <= PG max_connections`); DB: `shared_buffers=8GB`, `effective_cache_size=24GB`, `max_wal_size=8GB~16GB` |

#### 2.6.1 1C2G Low-Spec (`<= 1,000` Devices): Phase 1 vs Phase 2 Selection and Parameters

On strictly isolated single-core hardware (`cpuset="3"`, `hub=640m / GOMEMLIMIT=520MiB`, `db=896m / shm=128m / shared_buffers=256MB`, uniform pipeline `workers=2, batch=200, flush=100ms, pg_conns=12, queue=4096`), we compared three stacks (full breakdown in [Stress Test and Capacity Report](stress-test-and-capacity-report.md), Chapter 6):

| Metric | `P1-PG` (Phase 1 `v2.1.0` + PG 16) | `P2-PG` (Phase 2 `v2.2.1` + PG 16, **Recommended Default**) | `P2-TSDB` (Phase 2 `v2.2.1` + TSDB 2.18.2) |
| :--- | :---: | :---: | :---: |
| **Cold start / Idle RSS (Hub / DB)** | `8,249 ms` / `7.54` / `32.44 MiB` | `8,285 ms` / `10.13` / `34.16 MiB` | `8,255 ms` / `9.33` / `48.14 MiB` |
| **Active PG Connections (idle -> end)** | `2` -> `13` | `3` -> `14` | `5` -> `15` |
| **S1: 500 MQTT @ 1s** (tput / P99 / E2E P99) | `499.93 pps` / `9.76ms` / `8.31ms` | `499.95 pps` / `13.46ms` / `10.54ms` | `499.86 pps` / `13.14ms` / `10.78ms` |
| **S2: 1,000 MQTT @ 1s** (tput / P99 / E2E P99) | `999.80 pps` / `13.04ms` / `13.17ms` | **`999.83 pps` / `13.71ms` / `9.35ms`** | `999.70 pps` / `17.74ms` / `13.45ms` |
| **S3: 1,000 MQTT @ 200ms** (tput / P99 / E2E P99) | `4,998.00 pps` / `45.08ms` / `13.93ms` | **`4,998.23 pps` / `53.95ms` / `22.83ms`** | `4,996.43 pps` / `76.73ms` / `19.99ms` |
| **S4: Mixed (500 MQTT@500ms + 20 HTTPx10)** | `13,701.95 r/s` (`999.22 + 12,702.73`) | **`13,826.79 r/s` (`997.99 + 12,828.80`)** | `12,061.87 r/s` (`999.05 + 11,062.82`) |
| **Hub CPU / Mem Peak (max across S1~S4)** | `45.16%` / `263.0 MiB` | `47.01%` / `265.3 MiB` | `47.62%` / `265.0 MiB` |
| **DB CPU / Mem Peak (max across S1~S4)** | `53.12%` / `201.9 MiB` | `55.09%` / `206.3 MiB` | `62.99%` / `220.7 MiB` |
| **OOM / Restarts / 100% Reconciliation** | `0` / `0` / `310,687` (100%) | **`0` / `0` / `312,817` (100%)** | `0` / `0` / `286,099` (100%) |

- **Selection Rules**:
  1. **Default choice: `v2.2.1 + Vanilla PG 16` (`P2-PG`)**: Idle and peak memory match Phase 1 with generous headroom (Hub peak `265.3 MiB < 640m`, DB peak `206.3 MiB < 896m`), while S2 steady-state and S4 mixed throughput (`13,827 r/s`) outperform both alternatives and include all Phase 2 features (Business ACK, custom tables/columns, build metadata traceability, DLQ payload modal, polling diff-gate).
  2. **Avoid new Phase 1 `v2.1.0` (`P1-PG`) installs**: `v2.1.0` is retained strictly as a frozen rollback baseline; it offers no meaningful resource advantage and lacks Phase 2 stability and ops improvements.
  3. **When to use `v2.2.1 + TimescaleDB` (`P2-TSDB`) on 1C2G**: Under single-core sharing, TSDB uses ~`14 MiB` more idle DB RSS, `8~15` percentage points higher DB CPU peak, and ~`12.8%` lower mixed throughput; before compression kicks in, per-row size (`428.73 B/row`) is slightly higher than vanilla PG (`408.82 B/row`). Enable TSDB only when `local_pg_enabled=true` and **expected long-term retention is `>= 5M~10M` rows (or `> 15~30` days)** requiring automatic columnar compression and lock-free chunk drops. Set `IOT_TIMESCALE_CHUNK_INTERVAL="1 day"` with `IOT_TIMESCALE_COMPRESS_AFTER` and `IOT_TIMESCALE_RETENTION_DAYS > 0`.
     > [!NOTE]
     > **TSL License Reminder**: TimescaleDB automatic columnar compression (`add_compression_policy`) and automatic retention (`add_retention_policy`) are **Timescale License (TSL)** features, **for private self-hosted deployments only** (not commercial managed DBaaS).

- **1C2G One-Click Install and `.env` Override Template**:
  ```bash
  cd /opt/iot-hub-p2/deploy
  ENV_EXAMPLE=profiles/low-spec-1c2g.env.example bash scripts/install.sh
  ```
  Manual override block for an existing `.env` (matches parameterized `PG_*` vars in `deploy/docker-compose.yml` and `profiles/low-spec-1c2g.env.example`):
  ```dotenv
  IOT_HUB_MEM_LIMIT=640m
  IOT_HUB_GOMEMLIMIT=520MiB
  PG_MEM_LIMIT=896m
  PG_SHM_SIZE=128m
  PG_SHARED_BUFFERS=256MB
  PG_WORK_MEM=4MB
  PG_EFFECTIVE_CACHE_SIZE=640MB
  PG_MAX_WAL_SIZE=512MB
  PG_MAX_CONNECTIONS=60
  IOT_MQTT_MODE=embedded
  IOT_CLUSTER_SYNC_ENABLED=false
  IOT_TIMESCALE_ENABLED=false
  IOT_INGEST_WORKERS=2
  IOT_BATCH_SIZE=200
  IOT_FLUSH_INTERVAL=100ms
  IOT_PG_MAX_CONNS=12
  IOT_INGEST_QUEUE_SIZE=4096
  IOT_OUTBOX_WORKERS_PER_SINK=1
  ```

> **Why NanoMQ `0.22.8` Was Removed from Phase 2 Deliverables**: Round 3 benchmarks showed NanoMQ `0.22.8` with `http_auth` webhook enabled opens a short-lived HTTP POST for every `PUBLISH`, exhausting Linux's default `28,231` ephemeral ports with `TIME_WAIT` sockets and causing disconnects and 2-Hop message loss (see [Stress Test and Capacity Report](stress-test-and-capacity-report.md)). `v2.2.1` therefore removes `emqx/nanomq:0.22.8` and the `ext-broker` profile: single-host deployments use the **Embedded MQTT + TimescaleDB golden 2-container stack**, and multi-instance HA uses **Nginx L4/L7 + dual-replica Embedded MQTT**.

---

## 3. Port Plan, Firewall, and Security Group Hardening

| Host Port | Protocol / Service | Default Bind | Public / Security Group Policy | Purpose |
| :--- | :--- | :--- | :--- | :--- |
| **`1883`** | MQTT (TCP) | `0.0.0.0:1883` | Allow device subnets as needed | Embedded `mochi-mqtt` plaintext ingress (standard / cloud protocols) |
| **`8883`** | MQTTS (TLS 1.3 + PQC) | `0.0.0.0:8883` | **Recommended primary public device port** | `X25519MLKEM768` + classic ECDHE automatic fallback |
| **`8083`** | MQTT over WebSocket | `0.0.0.0:8083` | Allow as needed | Web / mini-app / H5 MQTT client ingress |
| **`8088`** | Web Console & Admin/Readonly API | `0.0.0.0:8088` | **Restrict to office IPs / VPN / internal network** | Ops console, `/api/v1/healthz`, read-only API (do not expose openly) |
| **`8090`** | HTTP JSON Ingress | `0.0.0.0:8090` | Allow device subnets as needed | `POST /api/v1/ingest` and `/api/v1/provision/claim` |
| **`8443`** | HTTPS JSON Ingress | `0.0.0.0:8443` | **Recommended primary public device port** | TLS 1.3 encrypted HTTP ingress |
| **`9001`** | TCP Pass-Through | `0.0.0.0:9001` | Allow DTU subnets as needed | `REG:` handshake and first-packet scanner rejection |
| **`9002/udp`** | UDP Pass-Through | `0.0.0.0:9002` | Allow DTU subnets as needed | Connectionless sensor UDP uplink |
| **`6207`** | JT/T 808 Binary | `0.0.0.0:6207` | Allow vehicle terminal subnets as needed | Standard `0x0200` location reports and `0x8001` ACK |
| **`2101`** | NTRIP RTK | `0.0.0.0:2101` | Allow surveying device subnets as needed | `$GPGGA` high-precision positioning stream |
| **`5432 / 5433`** | PG 16 / TimescaleDB | `127.0.0.1:5432` / `5433` | **Never expose publicly** | Local ops or controlled SSH tunnel access only |
| **`3306 / 8086`** | MySQL 8.0 / InfluxDB 2.7 (`Profiles`) | `127.0.0.1:3306` / `8086` | **Never expose publicly** | Local access only for optional test/sidecar profiles |

---

## 4. Accounts, Credentials, and Key Management Inventory

> **Security Note**: This table lists only variable names, default roles, and safe local inspection commands. Real secrets are randomly generated at deploy time into `/opt/iot-hub-p2/deploy/.env` (mode `600`). Maintain any environment-specific inventory exclusively in a gitignored local file (`*.local.md`).

| Component / System | Account / Identifier | Source (`.env` Variable) | Privilege Boundary and Purpose | Safe Inspection Command (on Authorized Host Only) |
| :--- | :--- | :--- | :--- | :--- |
| **Web Ops Console** | `IOT_ADMIN_USER` (default `admin`) | `IOT_ADMIN_USER` / `IOT_ADMIN_PASSWORD` | Login to `:8088` console (cookie sessions protected by `sys_runtime_meta.admin_session_epoch` and same-origin CSRF) | `grep -E '^IOT_ADMIN_(USER\|PASSWORD)=' /opt/iot-hub-p2/deploy/.env` |
| **Admin API Token** | Bearer Token | `IOT_ADMIN_API_TOKEN` | Access to `/api/v1/admin/*` management write endpoints and automated acceptance | `grep -E '^IOT_ADMIN_API_TOKEN=' /opt/iot-hub-p2/deploy/.env` |
| **Readonly API Token** | Header `X-Readonly-Token` | `IOT_READONLY_API_TOKEN` | Access to `/api/v1/readonly/{tables,query}` read-only queries (no write permissions) | `grep -E '^IOT_READONLY_API_TOKEN=' /opt/iot-hub-p2/deploy/.env` |
| **PostgreSQL Admin** | `PG_USER` (default `iothub`) | `PG_USER` / `PG_PASSWORD` / `IOT_PG_DSN` | Read/write on `iot_hub`, DDL migrations, backup/restore (`127.0.0.1:5432` only) | `grep -E '^(PG_USER\|PG_PASSWORD\|IOT_PG_DSN)=' /opt/iot-hub-p2/deploy/.env` |
| **PostgreSQL Read-Only** | `IOT_READONLY_PG_USER` (default `iot_reader`) | `IOT_READONLY_PG_USER` / `IOT_READONLY_PG_PASSWORD` | `SELECT` only on enabled wide tables and `v_*` views; **all 11 `sys_*` tables explicitly revoked** (incl. `sys_devices`, `sys_runtime_meta`) | `grep -E '^IOT_READONLY_PG_' /opt/iot-hub-p2/deploy/.env` |
| **TimescaleDB Instance** | `PG_USER` (default `iothub`) | Same as PG, bound to `TSDB_BIND` (default `127.0.0.1:5433`) | Used with `--profile timescaledb`; DSN hostname must be `timescaledb:5432` | `grep -E '^(TSDB_BIND\|IOT_TIMESCALE_)' /opt/iot-hub-p2/deploy/.env` |
| **MySQL Compat (`mysql-full`)** | `root` | `MYSQL_ROOT_PASSWORD` / `MYSQL_DATABASE` | `--profile mysql-full` only; tests `mysql_compat` forwarding | `grep -E '^MYSQL_' /opt/iot-hub-p2/deploy/.env` |
| **InfluxDB 2.7 (`influx-opt`)** | `INFLUX_USER` (default `admin`) | `INFLUX_USER` / `INFLUX_PASSWORD` / `INFLUX_TOKEN` | `--profile influx-opt` only; tests `influx_optional` sidecar writes | `grep -E '^INFLUX_' /opt/iot-hub-p2/deploy/.env` |
| **Master Key (Local KMS)** | `IOT_MASTER_KEY` | `IOT_MASTER_KEY` (64 hex chars / 32 bytes) | AES-256-GCM encryption for `sys_devices` secrets and `sys_sinks` credentials. **Losing it makes existing encrypted secrets unrecoverable -- back up offline encrypted.** | `grep -E '^IOT_MASTER_KEY=' /opt/iot-hub-p2/deploy/.env` |
| **Host SSH and TLS Certs** | `root` (SSH key recommended) | Local `~/.ssh/config` and untracked `deploy/.env.deploy` | Host operations and `deploy/certs/` (`ca.key`/`ca.crt`/`server.key`/`server.crt`, private key owned by `10001:10001` mode `600`) | `ls -la /opt/iot-hub-p2/deploy/certs/` |

---

## 5. Day-to-Day Operations Runbook

### 5.1 Dual-Stack Phase 1 / Phase 2 Switching (`/opt/iot-hub-switch.sh`)

For dual-stack production hosts using isolated directories and volumes: Phase 1 frozen stack (`/opt/iot-hub` + `deploy_pg_data`) and Phase 2 stack (`/opt/iot-hub-p2` + `iothub-p2_pg_data`) share host service ports while keeping data volumes **completely separate**, switched in seconds via `/opt/iot-hub-switch.sh`:

```bash
# Check which stack is currently running and container health
/opt/iot-hub-switch.sh status

# Switch to Phase 2 v2.2.1 stack (gracefully stops Phase 1, preserves Phase 1 volume, starts Phase 2)
/opt/iot-hub-switch.sh phase2

# Emergency rollback to Phase 1 v2.1.0 frozen stack
/opt/iot-hub-switch.sh phase1
```

> [!WARNING]
> **Independent Volume Rollback Policy**: `/opt/iot-hub-switch.sh` only stops/starts each stack's containers and leaves their volumes untouched. It **does not automatically sync or migrate business data between `deploy_pg_data` (Phase 1) and `iothub-p2_pg_data` (Phase 2)**. Devices, rules, and telemetry written during Phase 2 reside exclusively in `iothub-p2_pg_data`; rolling back to `phase1` returns to the pre-cutover frozen baseline. To migrate data across volumes, export separately via `backup.sh` or external sink replay before switching.

### 5.2 Zero-Restart TLS Certificate Rotation (`rotate-cert.sh`)

Rotates server TLS certificates without disconnecting online devices or restarting `iot-hub` (automatically broadcasting `tls_reload` to all replicas in cluster mode):

```bash
cd /opt/iot-hub-p2/deploy

# Rotate server certificate only (keeps existing internal CA; recommended for routine rotation)
bash scripts/rotate-cert.sh

# Rotate internal root CA as well (devices must update ca.crt trust chain)
bash scripts/rotate-cert.sh --renew-ca

# Issue certificates to disk only, skipping SIGHUP / API reload (used automatically by install.sh)
bash scripts/rotate-cert.sh --no-reload

# Extend SAN with custom domains and public IPs
TLS_SAN_DNS="iot.example.com" TLS_SAN_IPS="<PROD_HOST_IP>" bash scripts/rotate-cert.sh
```
> For containers running as UID `10001`, `rotate-cert.sh` writes to temporary files and atomically swaps via `mv` (with an `EXIT` trap for cleanup, `chown 10001:10001`, `chmod 600`). Before reloading, it filters candidate containers by `COMPOSE_PROJECT_NAME` label (if set), **verifies each container's `/app/certs` bind-mount source (`realpath`/`readlink -f`) matches `CERT_DIR`**, resolves admin ports via `docker port` / `IOT_HUB_1_ADMIN_BIND` / `NGINX_ADMIN_BIND`, sends `SIGHUP`, and calls `POST /api/v1/admin/tls/reload` against all matching running `iot-hub` / `iot-hub-2` containers (**zero-restart hot reload**).

### 5.3 Database Backup and Restore (`backup.sh` / `restore.sh`)

```bash
cd /opt/iot-hub-p2/deploy

# 1. Full logical backup (supports vanilla PG 16 and TimescaleDB 2.18.2; writes to deploy/backups/)
bash scripts/backup.sh

# 2. Restore drill into a separate test database (validates integrity and iot_reader least privilege)
bash scripts/restore.sh backups/iothub_iot_hub_20261209_120000.sql.gz restore_verify_db

# 3. Before production DR restore into primary DB, stop write-traffic containers (keep DB running):
# (restore.sh fails closed by default if running iot-hub/iot-hub-2 target the DB unless --force is passed;
#  for vanilla PG clean drop/recreate, append --clean)
docker compose stop iot-hub iot-hub-2 2>/dev/null || docker compose stop iot-hub
bash scripts/restore.sh --clean backups/iothub_iot_hub_20261209_120000.sql.gz iot_hub
docker compose start iot-hub iot-hub-2 2>/dev/null || docker compose start iot-hub
```
> **Critical Reminder**: `backup.sh` backs up PostgreSQL data only. **You must also store encrypted offline copies of `deploy/.env` (containing `IOT_MASTER_KEY`) and `deploy/certs/`**, otherwise restored encrypted device secrets cannot be decrypted.

### 5.4 Outbox Backlog and Dead-Letter Troubleshooting

1. **Console Diagnostics**: Open "Forwarding -> Outbox Queue & Dead-Letter" and filter by sink and status:
   - Rising `pending` / `retrying`: verify downstream network reachability (external PG/MySQL/Kafka/Webhook) and check the rule row's connectivity test error. Note that dial-time SSRF protection (`NewSafeDialer` / `safeDialContext`, covering HTTP and all 6 non-HTTP sink channels) blocks `127.0.0.1` and cloud metadata endpoints by default (set `IOT_ALLOW_LOOPBACK_SINKS=true` in `.env` only for local debugging).
   - `dead_letter` (shown as failed deliveries): entries that exceeded max retries or TTL are **retained permanently without auto-purge**. After fixing the downstream outage, click single or batch "Retry" to re-enqueue.
   - `draining` / `archived` orphan sinks: deleting a forwarding rule whose sink still holds pending or dead-letter rows transitions it to `draining` or `archived` to prevent data loss.
2. **SQL Inspection**:
   ```bash
   docker exec iot-hub-postgres psql -U iothub -d iot_hub -c \
     "SELECT sink_id, status, count(*), min(created_at), max(last_error) FROM sys_outbox GROUP BY sink_id, status ORDER BY sink_id, status;"
   ```

### 5.5 Standard Upgrade and Rollback Procedures

#### Upgrade Procedure
1. **Back up first**: run `bash scripts/backup.sh` and copy `.env` plus `certs/` to a secure location.
2. **Load or build the new image**: extract offline bundle (`tar -xzf iot-hub-v2.2.1-offline.tar.gz && docker load -i iot-hub-offline/images.tar`), or build from source via `deploy-remote.py --deploy` or `docker compose build --build-arg APP_VERSION=v2.2.1 --build-arg GIT_COMMIT=$(git rev-parse --short HEAD) --build-arg BUILD_TIME=$(date -u +%Y-%m-%dT%H:%M:%SZ) iot-hub`.
3. **Rolling recreate of the app container**: `docker compose up -d --no-deps iot-hub` (`iot-hub` idempotently applies embedded SQL migrations `001`~`013` under a transaction lock on startup, including `009_runtime_meta_and_fixes.sql`, `010_outbox_index_optimizations.sql`, `011_outbox_device_and_index_cleanup.sql`, `012_product_business_ack.sql`, and `013_outbox_indexes_and_audit_target.sql`).
4. **Verify health**: confirm `/api/v1/healthz` returns `200`, Overview counts look normal, and device heartbeats resume.

#### Rollback Procedure
- On dual-stack hosts: run `/opt/iot-hub-switch.sh phase1` for immediate rollback to `v2.1.0`.
- On single-stack hosts with schema changes: stop `iot-hub`, restore the pre-upgrade dump via `bash scripts/restore.sh <pre_upgrade_backup.sql.gz>`, revert the image tag, and run `docker compose up -d`.

### 5.6 Secure Access to Localhost-Bound PostgreSQL (SSH Tunnel + Client Tools)

By default, PostgreSQL (`5432`) and TimescaleDB (`5433`) bind only to `127.0.0.1`. **Never expose 5432/5433 to the public internet.** Use SSH port forwarding for Navicat / DBeaver / `psql`:

```bash
# Establish an encrypted SSH tunnel mapping remote 127.0.0.1:5432 to local 127.0.0.1:15432
ssh -N -L 15432:127.0.0.1:5432 root@<PROD_HOST_IP>
```

Connect your SQL client using:
- **Host / Port**: `127.0.0.1` / `15432` (while the SSH tunnel is open; forward `5433` for TimescaleDB)
- **Database**: `iot_hub`
- **Routine queries / BI (strongly recommended)**: use read-only role `iot_reader` (password in `IOT_READONLY_PG_PASSWORD`), scoped to enabled wide tables and `v_*` views with all 11 `sys_*` tables isolated.
- **Schema ops**: use admin role `iothub` (password in `PG_PASSWORD`).

---

## 6. Go-Live Acceptance Checklist and Troubleshooting Reference

### 6.1 Go-Live Checklist

1. **Containers and health probe**: `/opt/iot-hub-switch.sh status` (or `docker compose ps`) shows all containers `healthy`, and `GET /api/v1/healthz` returns `{"db":"ok","status":"ok","version":"v2.2.1",...}`.
2. **Migrations and least privilege**: `sys_schema_migrations` contains `001`~`013`, and querying `sys_devices` or `sys_runtime_meta` as `iot_reader` returns `permission denied`.
3. **Offline encrypted secret backups**: `/opt/iot-hub-p2/deploy/.env` (mode `600`, incl. `IOT_MASTER_KEY`) and `deploy/certs/` are backed up securely off-host.
4. **TLS SANs and firewall hardening**: `certs/server.crt` SAN includes the public IP / DNS (add via `TLS_SAN_DNS` / `TLS_SAN_IPS` with `rotate-cert.sh`); security groups block public `5432/5433/3306/8086` and ideally restrict `:8088` to allowlisted IPs.
5. **E2E and production-ratio capacity validation**: run offline smoke, extended E2E, and open-loop load testing matching production Mode 0~3 weights:
   ```bash
   bash scripts/smoke-check.sh
   python3 tests/verify_v2_phase2.py --env-file deploy/.env   # covers P2-8 embedded MQTT Business ACK & dedup/compat
   python3 tests/verify_v2_phase2_profiles.py --profile timescaledb   # TSDB hypertable compression, promote-column, backup/restore
   # Optional: open-loop paced load test matching production Mode 0~3 weights (-protocol http|mqtt)
   go run ./cmd/iot-bench -mode mixed -target-rps <RPS> -mode-weights <w0,w1,w2,w3> -duration 2m
   ```

### 6.2 `v2.2.1` Version-Binding Verification Standard

To eliminate untraceable deployments reusing a stale `v2.2.0` tag, enforce all four checks on every release and field install:
1. **Build-time injection**: build `iot-hub:v2.2.1` with `--build-arg APP_VERSION=v2.2.1 --build-arg GIT_COMMIT=$(git rev-parse --short HEAD) --build-arg BUILD_TIME=$(date -u +%Y-%m-%dT%H:%M:%SZ)` (`deploy-remote.py --deploy` injects local `HEAD` and UTC time via `-ldflags` automatically).
2. **Runtime endpoints and UI**: startup logs, `GET /api/v1/healthz`, and `GET /api/v1/admin/overview` must return `"version": "v2.2.1"` with non-empty `"git_commit"` and `"build_time"`. Console `#sidebarVersion` shows `v2.2.1` with matching commit and build time in its hover tooltip.
3. **Image digest check**: run `docker image inspect iot-hub:v2.2.1 --format '{{.Id}} {{.RepoDigests}} {{index .Config.Labels "org.opencontainers.image.version"}}'` and record image ID / digest and OCI label `v2.2.1`.
4. **Offline bundle binding**: `bash scripts/build-offline.sh` generates `iot-hub-v2.2.1-offline.tar.gz`, `iot-hub-v2.2.1-offline.tar.gz.sha256`, and embedded `BUILD_INFO.txt` bound to the exact `v2.2.1` commit and digest. Verify `sha256sum -c iot-hub-v2.2.1-offline.tar.gz.sha256` and `BUILD_INFO.txt` before installation; never alter or reuse historical `v2.2.0` checksums.

### 6.3 Field Acceptance Checklist for the Two Core Business Chains

1. **Chain 1: Primary DTU Network Loss / Power Loss / Retransmit / Business ACK / Flash Erase Loop**
   - [ ] **Product toggle, topic mapping, and clockless retransmit identity**: target product has `business_ack_enabled=true` (legacy products remain opt-out with 0 ACKs); confirm reply topic matches protocol (standard `devices/{dev}/telemetry/ack`, Aliyun `/sys/.../post_reply`, OneNET `$sys/.../post/reply`, Huawei `$oc/.../response/request_id=...`, or `$thing/down/...`); confirm firmware `msg_id` uniqueness window, reboot behavior, and whether retransmits preserve original `device_ts` (standard MQTT fills receive time if `ts` is omitted, which affects `dedup_key` across milliseconds).
   - [ ] **Zero false ACKs during DB/network outage**: stream telemetry with `msg_id` (including multi-metric packets sharing one `msg_id`) from a real DTU, then pause PostgreSQL (`docker compose pause postgres`) or disconnect uplink. Verify the DTU **does not erase local Flash** without a Business ACK; in external-broker mode verify `withheld_ack_total` rises while sent Business ACKs remain 0.
   - [ ] **Power-cycle retransmit and WAL replay dedup**: restore PG/network and power-cycle the DTU. Verify retransmits and Hub WAL replays trigger commit-bound Business ACKs (duplicate `msg_id+ts` returns `dedup: true` with zero duplicate rows in PG or `sys_outbox`; shared-`msg_id` packets emit one ACK only after all metrics reach terminal state). Confirm the DTU safely clears its Flash queue after ACK and stops retransmitting.
   - [ ] **TLS handshake compatibility**: if `:8883` / `:8443` are enabled, verify long-lived DTU firmware stability against `X25519MLKEM768` (or `IOT_TLS_PQC_FALLBACK=true` classic ECDHE fallback).
2. **Chain 2: Legacy MySQL + Live Dashboard Row Count, 64-Bit Integer, Time Precision, and Timezone Parity**
   - [ ] **Table/column mapping and idempotency constraint**: compare against the legacy dashboard's live SQL queries; verify `mysql_compat` target table, 1-to-1 `field_mappings`, and `uk_dedup` unique index on `dedup_key`.
   - [ ] **Four-way count parity on identical batches**: for a batch containing normal reports, retries, and intra-batch duplicates, verify `DTU valid sent = IoT Conduit local PG net rows (if enabled) = legacy MySQL net rows = dashboard displayed count & aggregates`.
   - [ ] **Zero precision loss on 64-bit integers (`int64 > 2^53`)**: inject values `> 9007199254740992` (e.g., `9007199254740993` cumulative pulse or long ID) and verify exact trailing digits survive decoding, WAL replay, `sys_outbox`, MySQL `BIGINT`, and dashboard rendering (not rounded to `...992` by JSON float64 or JS `Number`).
   - [ ] **Millisecond precision and `+08:00` timezone consistency**: verify `device_ts` with milliseconds and `00:00` midnight boundaries match local `+08:00` time in MySQL (`DATETIME(3)` / `+08:00`) and dashboard charts/cards (no 8-hour UTC shift, sub-second truncation, or date slip).

### 6.4 Common Troubleshooting Quick Reference

| Symptom | Common Cause | Resolution |
| :--- | :--- | :--- |
| **Container fails with `open /app/certs/server.key: permission denied`** | Host private key is not owned by non-root UID `10001` or mode is not `600/640` | Re-run `bash scripts/rotate-cert.sh` in `deploy/` (auto-sets `chown 10001:10001` and `chmod 600`) |
| **External sink connectivity test/write fails for `127.0.0.1` or metadata IP** | Dial-time SSRF protection blocks loopback and `169.254.0.0/16` | Use a real LAN or Docker service hostname; for temporary local loopback testing only, set `IOT_ALLOW_LOOPBACK_SINKS=true` in `.env` and restart |
| **All admins intermittently hit login rate limit (429) behind Nginx HA** | Backend sees Nginx's internal IP in `r.RemoteAddr`, sharing one rate-limit bucket | Set `IOT_TRUSTED_PROXIES=127.0.0.1/32,10.0.0.0/8,172.16.0.0/12,192.168.0.0/16` in `.env` and restart to enable right-to-left XFF parsing |
| **Initial TimescaleDB cutover times out on 10M+ row legacy table** | `create_hypertable(..., migrate_data => TRUE)` exceeds default 2 minutes | Increase `IOT_TIMESCALE_INIT_TIMEOUT=10m` in `.env` and restart `iot-hub` |
