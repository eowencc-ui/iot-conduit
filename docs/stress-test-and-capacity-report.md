# IoT Conduit v2.2.1 Stress Test and Capacity Evaluation Report

> **Applicable Version**: `iot-hub:v2.2.1` (`git_commit: 8cf1358`, measured on a 4 vCPU / 8 GiB host)
>
> **Default install note**: The repository Quick Start is now **Minimal Standalone** (`iot-hub` + plain PostgreSQL 16, sized for 2C4G). The 4C8G numbers below remain valid reference measurements for the high-capacity preset in `deploy/profiles/high-capacity-4c8g.env.example`, optionally with TimescaleDB.
>
> **Core Component Naming**: The project is branded **IoT Conduit**, with `iot-hub` as the core Go binary, Docker service, and image name (`iot-hub:v2.2.1`).
>
> **Test Date**: 2026-12-11 (four complete benchmark rounds on a real 4 vCPU / 8 GiB cloud host)
>
> **Security Statement**: This Git-tracked report is fully sanitized and **contains no passwords, Admin Tokens, KMS master keys, database connection strings, or private credentials**.
>
> **Related Documentation**: [README](../README.md) | [Deployment and Operations Guide](deployment-and-operations-guide.md)

---

## Chapter 1: Production Golden Stack Configuration (4C8G Golden Stack)

After four rounds of architectural evolution and full-chain limit testing, the measured high-capacity configuration for a single **4 vCPU / 8 GiB RAM** host is validated as follows. Those limits now live in `deploy/profiles/high-capacity-4c8g.env.example`. The default `deploy/.env.example` is the smaller Minimal Standalone preset.

| Component / Layer | Finalized Production Parameters | Engineering Rationale and Effect |
| :--- | :--- | :--- |
| **`iot-hub` Core Gateway** | Image `iot-hub:v2.2.1`<br>`mem_limit: 2g` (`IOT_HUB_MEM_LIMIT=2g`)<br>`GOMEMLIMIT: 1700MiB` (`IOT_HUB_GOMEMLIMIT=1700MiB`) | Eliminates 512 MiB hard-limit OOM kills at 2,000+ persistent connections; Go runtime triggers smooth GC within the 1,700 MiB soft limit. |
| **MQTT Ingress Mode** | `IOT_MQTT_MODE=embedded` (embedded `mochi-mqtt v2.7.9`)<br>Direct host binds `:1883` (TCP) / `:8883` (TLS) / `:8083` (WS) | 1-Hop direct enqueue and persist; eliminates external NanoMQ `0.22.8` HTTP ACL short-connection port storms and 2-Hop drops, freeing 768 MiB RAM and 2.5~3.7 vCPU contention. |
| **Pipeline & DB Pool** | `IOT_INGEST_WORKERS=8`<br>`IOT_BATCH_SIZE=500`<br>`IOT_FLUSH_INTERVAL=50ms`<br>`IOT_PG_MAX_CONNS=32`<br>`IOT_INGEST_QUEUE_SIZE=16384` | Larger transactional batching plus doubled worker concurrency and queue depth (16,384) allow queues to drain cleanly under heavy batch and mixed load (`q_peak` down to `0`~`114`). |
| **Time-Series Database** | `timescale/timescaledb:2.18.2-pg16` (`IOT_TIMESCALE_ENABLED=true`)<br>`mem_limit: 2560m` (`TSDB_MEM_LIMIT=2560m`), `shm_size: 256m`<br>`shared_buffers=768MB`, `work_mem=16MB`<br>`effective_cache_size=2GB`, `max_wal_size=2GB` | Compact hypertable chunk indexes and columnar compression shrink DB size from `1,573.56 MiB` to `436.29 MiB` (**-72.3%**), with up to +14% batch write efficiency. |

> **Note 1 (Deliverable Cleanup)**: Based on Round 3 and Round 4 evidence, `iot-hub:v2.2.1` deliverables (`deploy/docker-compose.yml`, `.env.example`, `profiles/multi-instance.yml`, `profiles/nginx-ha.yml`, `scripts/build-offline.sh`, and `iot-hub-v2.2.1-offline.tar.gz`) have completely removed `emqx/nanomq:0.22.8`, `profiles/nanomq.conf`, and `--profile ext-broker`. Multi-instance HA now uses **Nginx L4/L7 + dual-replica embedded MQTT** exclusively.
>
> **Note 2**: For workloads prioritizing **2,500~3,000+ low-frequency persistent connections** over peak batch ingest, `IOT_INGEST_WORKERS` may be tuned down to `4~6` to leave extra MQTT goroutine scheduling headroom on 4 vCPU. For **high-concurrency batch and dual-protocol mixed ingest**, keep `IOT_INGEST_WORKERS=8` and `IOT_BATCH_SIZE=500`.

---

## Chapter 2: Measured Single-Host 4C8G Capacity Verdict

Based on Round 4 (Golden Stack) and the three prior rounds, reliable capacity boundaries for a single 4 vCPU / 8 GiB server are:

| Dimension | Steady Zero-Drop Target (Recommended Production) | Peak / Boundary Measured | Key Notes and First Bottleneck |
| :--- | :--- | :--- | :--- |
| **MQTT Concurrent Connections** (QoS 1, `100ms` interval) | **2,000 concurrent connections**<br>(`12,560.88 pps`, P50 `27.71ms` / P99 `542.68ms`, **0 errors / 0 disconnects**, `hub Mem=535.6 MiB`) | **3,000 connections**<br>R2 reached `13,343.27 pps` (`hub Mem=711.6 MiB`); R4 reached `8,923.42 pps` (`hub Mem=756.6 MiB`, 302 disconnects / 72 timeouts) | ~`0.23 MiB` per connection; `2G + GOMEMLIMIT=1700MiB` achieves **0 OOM** at 3,000~4,000 connections. At 4,000 connections, 4 vCPU scheduling saturates (P99 `3,265ms`). |
| **HTTP Single-Point** (`batch=1`) | **200 concurrency: 7,914.25 QPS/pps**<br>(P50 `23.78ms` / P99 `35.90ms`, **0 errors / 100% persisted**) | Latency knee at `400` concurrency (P99 `273.15ms`); drops to `7,334.57 QPS` at `800` | Optimal steady window is `100 ~ 200` concurrency; beyond 200, connection/goroutine switching elevates tail latency. |
| **HTTP Batch Write** (`batch=20`) | **13,430.55 pps** (`50x20`, P99 `92.33ms`, **0 errors**) | **22,996.97 pps** (R4 `100x20`) / **23,838.29 pps** (R3 `100x20`) | `100x20` saturates DB CPU at `96.8% ~ 173.9%` in `8.8s~14.8s`, triggering the 2s `/api/v1/healthz` `Ping` timeout (**still 100% zero-drop persisted**). |
| **MQTT Full-Rate** (`interval=0`, QoS 1) | **500x1: 17,218.53 pps** (P99 `263.45ms`)<br>**200x10: 22,875.10 pps** (P99 `297.32ms`, 15s **0 errors / 0 red-line trips**) | **22,907.15 pps** (R1 `200x10`) | Round 4 `200x10` was the most stable across all four rounds (`q_peak=0`, `422,560/422,560` full 15s run). |
| **Mixed Dual-Protocol** (`300 HTTPx10 + 800 MQTTx1`) | **21,072.03 pps** (HTTP `17,017.54` + MQTT `4,054.49`, **full 15s, 0 errors / 0 timeouts / 0 disconnects on both channels**) | `22,508.19 pps` (R1, tripped at 11.27s) / `23,069.48 pps` (R3, HTTP 0 err but NanoMQ dropped 1,598) | Round 4 is the only stack across all four rounds to complete 15s with zero errors on both channels (`334,818/334,818` 100% persisted). |
| **Persistence & Compression** | **Single-host strong-consistency ceiling: 21,000 ~ 23,800 pps** (`synchronous_commit=on`) | `1,573.56 MiB` -> **`436.29 MiB` (-72.3%)** | Measured after migrating the 951,369-row production wide table `dtu_temperature` to a compressed hypertable. |

---

## Chapter 3: Four-Round Evolution Matrix and Full Reconciliation Evidence

### 3.1 Four-Round Configuration Matrix

| Round | Database Engine and Quota | MQTT Mode and Quota | `iot-hub` Quota and Pipeline | Goal |
| :--- | :--- | :--- | :--- | :--- |
| **Round 1 (Baseline)** | Vanilla PG 16 (`1g`, default GUC) | Embedded Mochi (`512m`) | `512m`, `workers=4, batch=200, flush=100ms, pg_conns=24, q=8192` | Establish baseline limits and first bottleneck |
| **Round 2 (Memory Scale-Up)** | Vanilla PG 16 (`2560m, shm=256m, shared_buffers=768MB`) | Embedded Mochi (`2g`) | `2g, GOMEMLIMIT=1700MiB`, `workers=4, batch=200, q=8192` | Eliminate 512 MiB OOM; measure memory and connection ceiling |
| **Round 3 (External Broker Trial)** | TimescaleDB `2.18.2` (`2560m, shm=256m, shared_buffers=768MB`) | External NanoMQ `0.22.8` (`768m`, `nofile=65535`) | `1536m, GOMEMLIMIT=1280MiB`, `workers=8, batch=500, pg_conns=32, q=16384` | Evaluate TSDB compression/throughput and external NanoMQ concurrency |
| **Round 4 (Golden Stack)** | **TimescaleDB `2.18.2` (`2560m, shm=256m, shared_buffers=768MB`)** | **Embedded Mochi (`2g`)** | **`2g, GOMEMLIMIT=1700MiB`, `workers=8, batch=500, flush=50ms, pg_conns=32, q=16384`** | **Combine TSDB compression/throughput with 1-Hop zero-drop stability** |

### 3.2 Core Scenario Comparison Table (R1 -> R2 -> R3 -> R4)

| Scenario | Round | Window | Client Points/s | P50 / P99 (ms) | Errors / Timeouts / Disconnects | hub CPU / Mem Peak | DB CPU / Mem Peak | 2-Hop / Persist Drops | Verdict |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| **HTTP Single (`200x1`)** | R1 | 15.00s | 7,850.97 | 23.63 / 40.56 | 0 / 0 / -- | 113.9% / 34.9M | 61.1% / 576.6M | 0 | Baseline |
| | R3 | 15.00s | **7,923.45** | 23.16 / 61.59 | 0 / 0 / -- | 123.4% / 102.8M | 138.5% / 708.0M | 0 | High throughput |
| | **R4** | **15.00s** | **7,914.25** | **23.78 / 35.90** | **0 / 0 / --** | 122.8% / 44.4M | 134.6% / 678.0M | **0** | **Lowest P99 across 4 rounds** |
| **HTTP Batch (`100x20`)** | R1 | 13.01s *(tripped)* | 20,912.58 | 82.06 / 435.41 | 0 / 0 / -- | 79.9% / 37.3M | 96.8% / 576.6M | 0 | `/healthz` timeout |
| | R2 | 14.81s *(tripped)* | 22,080.89 | 85.17 / 430.47 | 0 / 0 / -- | 105.4% / 924.2M | 100.7% / 300.1M | 0 | `/healthz` timeout |
| | R3 | 11.81s *(tripped)* | **23,838.29** | 80.85 / **348.90** | 0 / 0 / -- | 85.4% / 91.1M | 143.0% / 705.9M | 0 | HTTP single-channel peak |
| | **R4** | 8.81s *(tripped)* | **22,996.97** | **80.81** / 421.25 | **0 / 0 / --** | 104.9% / 56.2M | **173.9%** / 686.8M | **0** | TSDB probe timeout under full load |
| **MQTT `2000` Conns** (`b=1, int=100`) | R1 | 4.09s *(tripped)* | 7,716.64 | 31.65 / 1,155.2 | 0 / 0 / 0 | 96.6% / **477.6M** | 60.5% / 591.6M | 0 | **Subsequent OOM (`rc=1`)** |
| | R2 | 15.00s | **13,184.11** | 26.92 / 564.71 | 0 / 0 / 0 | 146.8% / 514.2M | 85.0% / 206.9M | 0 | Lossless pass |
| | R3 | 15.00s | 1,410.84 | 845.98 / 2,907.7 | 1,503 / 0 / 2,000 | 98.1% / 93.3M | 72.7% / 685.4M | **-9,117** | NanoMQ port exhaustion crash |
| | **R4** | **15.00s** | **12,560.88** | **27.71 / 542.68** | **0 / 0 / 0** | 149.3% / 535.6M | **160.9%** / 689.5M | **0** | **0 err / 0 disc / 0 OOM** |
| **MQTT `3000` Conns** (`b=1, int=100`) | R2 | 15.00s | **13,343.27** | 37.94 / 942.84 | 0 / 7 / 0 | 134.1% / 711.6M | 82.5% / 217.4M | 0 | R2 0 disconnects (7 timeouts) |
| | **R4** | 15.00s | 8,923.42 | 48.07 / 1,642.1 | 302 / 72 / 302 | 131.1% / **756.6M** | **138.4%** / 717.8M | **0** *(142,311)* | TSDB CPU contention lifts tail latency |
| **MQTT Full-Rate `500x1`** (`int=0`) | R1 | 15.00s | **17,619.11** | 22.88 / 261.24 | 0 / 0 / 0 | 174.5% / 149.7M | 101.8% / 560.7M | 0 | Baseline |
| | **R4** | **15.00s** | **17,218.53** | 24.15 / 263.45 | **0 / 0 / 0** | 180.0% / 765.9M->382.9M | **172.1%** / 716.4M | **0** | **0 err / 0 timeout steady run** |
| **MQTT Full-Rate `200x10`** (`int=0`) | R1 | 15.00s | **22,907.15** | 26.93 / 288.41 | 0 / 0 / 0 | 97.5% / 160.9M | 117.7% / 590.1M | 0 | Baseline |
| | R2 | 10.26s *(tripped)* | 22,497.25 | 27.86 / 296.08 | 0 / 0 / 0 | 101.6% / 357.4M | 122.1% / 306.6M | 0 | `/healthz` timeout |
| | R3 | 15.00s | 11,971.65 | 97.24 / 304.87 | 184 / 0 / 200 | 101.0% / 173.4M | 134.6% / 714.4M | **-32,160** | NanoMQ port exhaustion drops |
| | **R4** | **15.00s** | **22,875.10** | 27.32 / 297.32 | **0 / 0 / 0** | 112.7% / 384.9M->283.5M | **184.4%** / 722.0M | **0** | **15s clean 0-error full run** |
| **Mixed Heavy `mix-step3`** (`300Hx10 + 800Mx1`) | R1 | 11.27s *(tripped)* | H:18,342 + M:4,166 = 22,508 | H:696.9 / M:667.4 | M: 1 timeout | 128.8% / 240.2M | 132.4% / 579.0M | 0 | `/healthz` tripped |
| | R2 | 15.00s | H:17,303 + M:4,024 = 21,327 | H:740.8 / M:739.0 | M: 2 timeout | 131.5% / 464.8M | 117.8% / 309.6M | 0 | Full run, 2 timeouts |
| | R3 | 15.00s | H:21,508 + M:1,562 = **23,069** | H:380.6 / M:1,434.0 | M: 315 err / 317 disc | 123.1% / 166.8M | 138.1% / 721.1M | **-1,598** | NanoMQ port exhaustion drops |
| | **R4** | **15.00s** | H:17,018 + M:4,054 = **21,072.03** | H:**626.2** / M:**661.5** | **0 / 0 / 0** | 126.6% / 424.1M | **189.0%** / 722.9M | **0** | **Only stack with 0 err on both channels** |

### 3.3 Full 100% Persistence Reconciliation Evidence

1. **Cumulative Four-Round Zero-Mismatch Summary**:
   - **Round 1** (Vanilla PG, `512m`): **3,209,753 points** persisted across all phases and smoke tests (`3,198,734` across the 20 formal phases + smoke); PG `SELECT COUNT(*)` matched client acks **100%**, with 0 `dedup_skipped` and 0 `rejected_backpressure`.
   - **Round 2** (Vanilla PG, `2G`): **1,666,317 points** persisted across 6 phases; `Overview` `gateway_received == primary_db_persisted == PG SELECT COUNT(*)` **100%**, `RestartCount=0`.
   - **Round 3** (TSDB + NanoMQ): `iot-hub` side matched `Overview` `gateway_received == primary_db_persisted == TSDB SELECT COUNT(*) == 1,178,233`, 0 WAL Spool drops, 0 `dedup_skipped`. Hop 1 -> NanoMQ lost `47,673` points due to short-connection port exhaustion (see Chapter 4).
   - **Round 4** (TSDB + Embedded `2G` Golden Stack): **1,786,416 points** **100% reconciled**, `RestartCount=0, OOMKilled=false`.

2. **Round 4 Per-Phase Reconciliation Detail**:

| Phase | Attempted | Client Acked (HTTP 200 / PUBACK) | Overview Delta (Recv / Persisted) | TSDB `SELECT COUNT(*)` (`http` + `mqtt` = `total`) | Dedup / BP / PersistErr | Drain Time (`driver` + `ext_ms`) | Result |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| `r4-smoke` | 983 | 983 (H:818, M:165) | 983 / 983 | 818 + 165 = **983** | 0 / 0 / 0 | 37.84ms | **100% match** |
| `r4-http1-200` | 131,573 | 131,573 | 131,573 / 131,573 | 131,573 + 0 = **131,573** | 0 / 0 / 0 | 23.04ms + 105.83ms | **100% match** |
| `r4-http20-100` | 286,380 | 286,380 | 286,380 / 286,380 | 286,380 + 0 = **286,380** | 0 / 0 / 0 | 23.20ms + 88.62ms | **100% match** |
| `r4-mqtt-2000` | 196,316 | 196,316 | 196,316 / 196,316 | 0 + 196,316 = **196,316** | 0 / 0 / 0 | 166.25ms + 110.36ms | **100% match** |
| `r4-mqtt-3000` | 142,915 | 142,101 *(Note 1)* | 142,311 / 142,311 | 0 + 142,311 = **142,311** | 0 / 0 / 0 | 599.65ms + 1,255.00ms | **100% persisted** *(Note 1)* |
| `r4-mqtt-full-500-b1` | 271,475 | 271,475 | 271,475 / 271,475 | 0 + 271,475 = **271,475** | 0 / 0 / 0 | 87.70ms + 102.41ms | **100% match** |
| `r4-mqtt-full-200-b10` | 422,560 | 422,560 | 422,560 / 422,560 | 0 + 422,560 = **422,560** | 0 / 0 / 0 | 31.24ms + 115.57ms | **100% match** |
| `r4-mix-step3` | 334,818 | 334,818 (H:269,290, M:65,528) | 334,818 / 334,818 | 269,290 + 65,528 = **334,818** | 0 / 0 / 0 | 140.42ms + 119.63ms | **100% match** |
| **Round 4 Total** | **1,787,020** | **1,786,206** | **1,786,416 / 1,786,416** | **1,786,416** | **0 / 0 / 0** | -- | **Zero loss / mismatch** |

> *Note 1 (`r4-mqtt-3000`)*: Under 3,000-connection load, the client saw `warmup err=440`, window `pub_err=302 / disconnects=302`, and `pub_timeout=72` (`604` failed client-side sends never reached the server). All **`142,311`** messages that actually reached the server (including timed-out in-flight packets) were **100% persisted to TimescaleDB**.

---

## Chapter 4: External NanoMQ `0.22.8` Concurrency Limits and Post-Mortem

Five Round 3 test suites against `emqx/nanomq:0.22.8` (MIT) with `http_auth` webhook authorization (200 / 500 / 800 / 2,000 connections, `batch=1` and `batch=10`) identified the exact high-concurrency failure mechanism:

1. **28,231 Ephemeral Port `TIME_WAIT` Short-Connection Storm**:
   - Inside the NanoMQ container, `ip_local_port_range = 32768..60999` provides exactly **`28,231`** ephemeral source ports.
   - Despite `auth.cache.max_size = 16384, ttl = 30s` and `http_auth.pool_size = 64`, NanoMQ `0.22.8` still issued a **short-lived HTTP POST** to `http://iot-hub:8088/api/v1/broker/acl` on every `PUBLISH`.
   - Across all 5 tests (`r3-mqtt-200` / `500` / `2000` / `200-b10` / `mix-step3`), ports exhausted reliably after **`28,045 ~ 28,335`** cumulative `PUBACK`s (`nanomq_tw_after = 28,231 ~ 28,236`).
2. **Log Forensics and 2-Hop Drop Chain**:
   - Port exhaustion triggered NNG HTTP client failures: `auth_http.c:286 send_request: Connect failed: Address invalid` -> `pub_handler.c:1148 handle_pub: Auth failed! publish packet!` -> `deny_action = disconnect` dropped all connections, alongside **76,112** `no ctx found` errors and `nmq_mqtt.c:411 pipe id ... is gone, pub failed`.
   - Devices had already received NanoMQ's Hop 1 `PUBACK`, yet buffered messages not yet delivered to `iot-hub`'s `$share/iot-hub/#` subscription were lost when pipes tore down, totaling **47,673** Hop 1 -> Hop 2 drops (`r3-mqtt-200`: 214, `500`: 4,584, `2000`: 9,117, `200-b10`: 32,160, `mix-step3`: 1,598).
   - Additionally, every connect triggered a `$SYS/brokers/connected` ACL check generating extra `acl_denied` counts (`200->200`, `500->500`, `800->800`, `2000->2000`).
3. **Production Selection Guidance**:
   - **Do not run NanoMQ `http_auth` on high-rate single-host 4C8G deployments**: keep `IOT_MQTT_MODE=embedded` (1-Hop zero-drop, steady 2,000~3,000 connections, `22.8k pps`).
   - **Prerequisites for external brokers**: isolate the broker on dedicated nodes (not contending with DB on 4 vCPU), replace per-packet HTTP ACL webhooks with local cache / static ACL / JWT or a broker with healthy connection pooling, and raise `net.ipv4.ip_local_port_range = 1024 65535` plus `net.ipv4.tcp_tw_reuse = 1`.

---

## Chapter 5: Production Scaling Plan (4C8G Single Host vs 3-Node Dedicated Cluster)

| Dimension | Single-Host 4C8G Golden Stack (Measured Production) | 3-Node Dedicated Cluster (`2x Gateway 8C16G` + `DB 16C32G / 1~2T NVMe SSD`) |
| :--- | :--- | :--- |
| **Topology** | Single `4 vCPU / 8 GiB / 40+ GiB SSD`<br>(`iot-hub` 2G + `TimescaleDB` 2.5G) | 2 gateway nodes (`8 vCPU / 16 GiB`, Nginx HA or L4 LB + active-active `iot-hub`)<br>+ 1 dedicated DB node (`16 vCPU / 32 GiB / 1~2 TB NVMe SSD`) |
| **MQTT & Core Parameters** | `IOT_MQTT_MODE=embedded`<br>`IOT_HUB_MEM_LIMIT=2g`, `GOMEMLIMIT=1700MiB`<br>`IOT_INGEST_WORKERS=8`, `IOT_BATCH_SIZE=500`<br>`IOT_FLUSH_INTERVAL=50ms`, `IOT_PG_MAX_CONNS=32`<br>`IOT_INGEST_QUEUE_SIZE=16384` | Active-active gateways or dedicated broker (avoiding HTTP ACL short-conn bottlenecks)<br>Per gateway: `mem_limit: 10g~12g`, `GOMEMLIMIT=9GiB`<br>`IOT_INGEST_WORKERS=12~16`, `IOT_BATCH_SIZE=500~1000`<br>`IOT_CLUSTER_PG_MAX_CONNS=40~50` (total pool `< PG max_connections=200`) |
| **Database Tuning** | `TimescaleDB 2.18.2`, `mem_limit: 2560m`, `shm=256m`<br>`shared_buffers=768MB`, `work_mem=16MB`<br>`effective_cache_size=2GB`, `max_wal_size=2GB`<br>`synchronous_commit=on` | `TimescaleDB 2.18.2` (NVMe RAID / high-IOPS volume)<br>`shared_buffers=8GB`, `work_mem=32MB`<br>`effective_cache_size=24GB`, `max_wal_size=8GB~16GB`<br>`max_worker_processes=16`, `max_parallel_workers=8` |
| **Online Devices** | **Steady 2,000 (0 err) / Limit 3,000** | **30,000 ~ 50,000** typical devices online (based on ~0.23 MiB/conn split across 2 nodes) |
| **Persisted Throughput** | **Steady 21,000 ~ 23,800 pts/s** (strong consistency, 0 drops) | **Strong consistency 70,000 ~ 100,000 pts/s**; **Peak 120,000 ~ 150,000 pts/s** (batched writes + async WAL tuning) |
| **History Retention** | ~**100M ~ 300M points** (bounded by 40 GiB OS disk, ~72% TSDB compression savings) | **10B ~ 22B points** (based on measured TSDB compression ratio and `1~2 TB NVMe SSD` with `IOT_TIMESCALE_COMPRESS_AFTER` and `RETENTION_DAYS`) |
| **Follow-Up Engineering** | 1. After a successful upgrade window, remove any leftover unused database volume from the previous install;<br>2. Optional: cache `/api/v1/healthz` DB ping for 1~2s to prevent spurious alerts during 23k+ pps spikes. | 1. Front with L4 load balancer (SLB/HAProxy/Keepalived) for long-lived connections and `:8883/:8443`;<br>2. Use local/JWT/cached auth and expanded `ip_local_port_range` for any external broker. |

---

## Chapter 6: 1C2G Low-Spec (`<= 1,000` Devices) Phase 1 vs Phase 2 Isolated Comparison

To evaluate `iot-hub:v2.2.1` throughput boundaries, memory headroom, and database choice on **1 vCPU / 2 GiB RAM** micro cloud hosts or edge gateways, we applied strict Docker cgroup 1C2G isolation on the same production-spec host and benchmarked Phase 1 (`v2.1.0`) against Phase 2 (`v2.2.1` + PG 16 / TimescaleDB 2.18.2).

### 6.1 Isolation Method and 1C2G Constraints

| Constraint | Measured Isolation Parameters | Notes |
| :--- | :--- | :--- |
| **CPU Pinning** | Server shares `cpuset="3"` (`iot-hub` + DB on 1 core)<br>Load generator pinned to `cpuset="0,1,2"` | Models real 1 vCPU contention between gateway and database while isolating load generation onto cores `0-2`. |
| **Container Memory & SHM** | `iot-hub`: `mem_limit=640m` (`671,088,640 B`), `GOMEMLIMIT=520MiB`<br>DB: `mem_limit=896m` (`939,524,096 B`), `shm_size=128m` | Combined limit `640m + 896m = 1,536 MiB`, reserving ~`512 MiB` for kernel and OS overhead on a 2 GiB host. |
| **Database GUC Budget** | `shared_buffers=256MB`, `work_mem=4MB`<br>`effective_cache_size=640MB`, `max_wal_size=512MB`<br>`max_connections=60` | Prevents high-capacity 4C8G sizing (`768MB` buffer + `2560m` limit) from causing OOM or disk thrashing on 2 GiB RAM. |
| **Identical Pipeline Settings** | `IOT_MQTT_MODE=embedded`, `storage_mode=decoupled`<br>`IOT_INGEST_WORKERS=2`, `IOT_BATCH_SIZE=200`<br>`IOT_FLUSH_INTERVAL=100ms`, `IOT_PG_MAX_CONNS=12`<br>`IOT_INGEST_QUEUE_SIZE=4096`, `IOT_OUTBOX_WORKERS_PER_SINK=1` | Kept identical across all three stacks (`cluster_sync_enabled=true` during test to capture full pool overhead; standalone template defaults to `IOT_CLUSTER_SYNC_ENABLED=false`). |
| **Stacks & Scenarios** | **`P1-PG`**: `iot-hub:v2.1.0` + `postgres:16.8-alpine`<br>**`P2-PG`**: `iot-hub:v2.2.1` + `postgres:16.8-alpine`<br>**`P2-TSDB`**: `iot-hub:v2.2.1` + `timescale/timescaledb:2.18.2-pg16` | Sequential runs: **S1** (500 MQTT @ 1s, 20s), **S2** (1,000 MQTT @ 1s, 20s), **S3** (1,000 MQTT @ 200ms, 15s), and **S4** (500 MQTT @ 500ms + 20 HTTPx10 mixed, 15s). |

### 6.2 Three-Stack Benchmark Summary (`P1-PG` vs `P2-PG` vs `P2-TSDB`)

#### 1. Baseline Startup, Memory Footprint, and Cumulative Storage Size

| Baseline / Summary Item | `P1-PG` (`v2.1.0` + PG 16) | `P2-PG` (`v2.2.1` + PG 16) | `P2-TSDB` (`v2.2.1` + TSDB 2.18.2) |
| :--- | :---: | :---: | :---: |
| **Cold Start Readiness** | `8,249 ms` | `8,285 ms` | `8,255 ms` |
| **Idle RSS (Hub / DB)** | `7.54 MiB` / `32.44 MiB` | `10.13 MiB` / `34.16 MiB` | `9.33 MiB` / `48.14 MiB` |
| **PG Connections (idle -> end)** | `2` -> `13` | `3` -> `14` | `5` -> `15` (incl. 5 hypertables) |
| **Cumulative Rows Persisted (S1~S4)** | `310,687` rows | `312,817` rows | `286,099` rows |
| **Table Size at End (uncompressed)** | `126,091,264 B` (`120.25 MiB`)<br>table `53,379,072 B` + index `72,663,040 B`<br>avg **`405.85 B/row`** | `127,885,312 B` (`121.96 MiB`)<br>table `54,558,720 B` + index `73,277,440 B`<br>avg **`408.82 B/row`** | `122,658,816 B` (`116.98 MiB`)<br>hypertable chunks total<br>avg **`428.73 B/row`** |
| **Restarts / OOM / Reconciliation** | `0` / `0` / **100% match** | `0` / `0` / **100% match** | `0` / `0` / **100% match** |

#### 2. S1-S4 Throughput, Latency, Resource Peaks, and Reconciliation

| Scenario | Stack | Client Throughput | Client Latency P50 / P95 / P99 / Max (ms) | Server E2E P95 / P99 (ms) | Queue Peak / End | Hub CPU (avg / peak) & Mem Peak | DB CPU (avg / peak) & Mem Peak | Err / Disc / TO | Rows Added / Check |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **S1: 500 MQTT @ 1s** (`20s`) | `P1-PG` | `499.93 pps` | `3.55 / 6.23 / 9.76 / 39.95` | `5.98 / 8.31` | `10 / 0` | `14.32% / 16.62%` · `110.9 MiB` | `15.06% / 18.20%` · `65.58 MiB` | `0 / 0 / 0` | `10,000` · **100%** |
| | `P2-PG` | `499.95 pps` | `3.74 / 7.32 / 13.46 / 40.29` | `6.62 / 10.54` | `2 / 0` | `15.93% / 19.46%` · `125.5 MiB` | `15.95% / 18.56%` · `68.07 MiB` | `0 / 0 / 0` | `10,000` · **100%** |
| | `P2-TSDB` | `499.86 pps` | `4.44 / 7.93 / 13.14 / 41.07` | `7.50 / 10.78` | `2 / 0` | `15.58% / 19.11%` · `125.4 MiB` | `23.63% / 30.66%` · `89.37 MiB` | `0 / 0 / 0` | `10,000` · **100%** |
| **S2: 1,000 MQTT @ 1s** (`20s`) | `P1-PG` | `999.80 pps` | `3.87 / 6.98 / 13.04 / 42.44` | `6.79 / 13.17` | `10 / 0` | `18.27% / 25.31%` · `219.3 MiB` | `15.61% / 19.99%` · `77.97 MiB` | `0 / 0 / 0` | `20,000` · **100%** |
| | **`P2-PG`** | **`999.83 pps`** | **`3.97 / 7.79 / 13.71 / 48.28`** | **`6.50 / 9.35`** | `7 / 0` | `19.72% / 27.12%` · `222.7 MiB` | `16.36% / 21.27%` · `80.60 MiB` | **`0 / 0 / 0`** | `20,000` · **100%** |
| | `P2-TSDB` | `999.70 pps` | `4.74 / 8.89 / 17.74 / 59.60` | `7.54 / 13.45` | `3 / 0` | `19.25% / 27.68%` · `222.3 MiB` | `28.92% / 35.17%` · `100.1 MiB` | `0 / 0 / 0` | `20,000` · **100%** |
| **S3: 1,000 MQTT @ 200ms** (`15s`) | `P1-PG` | `4,998.00 pps` | `5.90 / 23.39 / 45.08 / 102.13` | `8.31 / 13.93` | `46 / 0` | `38.94% / 45.16%` · `263.0 MiB` | `28.37% / 32.76%` · `112.7 MiB` | `0 / 0 / 0` | `74,997` · **100%** |
| | **`P2-PG`** | **`4,998.23 pps`** | **`6.17 / 27.27 / 53.95 / 93.92`** | `17.98 / 22.83` | `122 / 0` | `41.64% / 47.01%` · `265.3 MiB` | `28.19% / 31.77%` · `115.6 MiB` | **`0 / 0 / 0`** | `74,997` · **100%** |
| | `P2-TSDB` | `4,996.43 pps` | `8.30 / 44.73 / 76.73 / 124.58` | `14.61 / 19.99` | `96 / 0` | `41.36% / 47.62%` · `265.0 MiB` | `39.94% / 46.79%` · `138.7 MiB` | `0 / 0 / 0` | `74,999` · **100%** |
| **S4: Mixed** (`500M@500ms + 20Hx10`, `15s`) | `P1-PG` | M: `999.22`<br>H: `12,702.73`<br>**Total `13,701.95 r/s`** | M: `17.74 / 36.46 / 50.62 / 84.27`<br>H: `12.88 / 31.72 / 43.21` | `31.31 / 52.04` | `37 / 0` | `40.19% / 43.42%` · `171.5 MiB` | `49.59% / 53.12%` · `201.9 MiB` | `0 / 0 / 0` | `205,690` · **100%** |
| | **`P2-PG`** | M: `997.99`<br>H: **`12,828.80`**<br>**Total `13,826.79 r/s`** | M: **`17.55 / 35.23 / 45.85 / 71.24`**<br>H: **`12.84 / 30.75 / 40.71`** | **`27.67 / 31.80`** | `24 / 0` | `40.75% / 44.55%` · `226.9 MiB` | `49.73% / 55.09%` · `206.3 MiB` | **`0 / 0 / 0`** | **`207,820` · 100%** |
| | `P2-TSDB` | M: `999.05`<br>H: `11,062.82`<br>**Total `12,061.87 r/s`** | M: `20.29 / 42.98 / 57.25 / 77.23`<br>H: `14.82 / 36.86 / 49.77` | `42.74 / 57.62` | `28 / 0` | `36.42% / 42.18%` · `238.9 MiB` | `54.06% / 62.99%` · `220.7 MiB` | `0 / 0 / 0` | `181,100` · **100%** |

### 6.3 Selection Verdict and Recommended Low-Spec Parameters

1. **Primary 1C2G Choice: `iot-hub:v2.2.1` + Vanilla PostgreSQL 16 (`P2-PG`)**
   - **Easily handles `<= 1,000` devices**: under strict single-core sharing, 1,000 devices at `1s` sustain `999.83 pps` (P99 `13.71ms`, server E2E P99 `9.35ms`), `200ms` bursts hit `4,998.23 pps`, and mixed dual-protocol traffic reaches `13,826.79 r/s`, all with **0 errors, 0 disconnects, 0 timeouts, 0 OOMs, and 100% reconciliation**.
   - **Generous memory headroom**: `iot-hub` peaked at `265.3 MiB` (under half of `640m`), PostgreSQL peaked at `206.3 MiB` (under a quarter of `896m`), total peak RSS ~`472 MiB` with ample buffer on a 2 GiB host.
   - **Why not Phase 1 `v2.1.0` (`P1-PG`)**: idle and peak resource usage are essentially equal (`P2-PG` idle is only ~`2.6 MiB` higher while S4 mixed throughput and tail latency are better). `v2.1.0` is kept solely as a frozen rollback baseline; new deployments should use `v2.2.1`.
2. **When to Enable TimescaleDB on 1C2G (`P2-TSDB`)**
   - Under single-core sharing, TimescaleDB adds ~`14 MiB` idle DB RSS, 2 background PG connections, and `8~15` percentage points higher DB CPU peaks across S1~S4, lowering S4 mixed throughput by **`-12.8%`** (HTTP `11,062.82` vs `12,828.80 r/s`, `-13.8%`), while uncompressed per-row size (`428.73 B/row`) exceeds vanilla PG (`408.82 B/row`).
   - **Adoption threshold**: enable `--profile timescaledb` only when `local_pg_enabled=true` and **projected retention is `>= 5M~10M` rows (or `> 15~30` days)** requiring automatic columnar compression (up to `-72.3%` measured savings) and chunk-level expiration (instead of `DELETE` + `VACUUM` table churn). Use `IOT_TIMESCALE_CHUNK_INTERVAL="1 day"` with `IOT_TIMESCALE_COMPRESS_AFTER` and `IOT_TIMESCALE_RETENTION_DAYS > 0`.
   - **TSL License Boundary**: TimescaleDB automatic compression and retention policies are **Timescale License (TSL)** features, **for private self-hosted deployments only** (not commercial managed DBaaS).
3. **Low-Spec Template Reference**
   - Standard 1C2G parameters live in [deploy/profiles/low-spec-1c2g.env.example](../deploy/profiles/low-spec-1c2g.env.example). One-click install: `ENV_EXAMPLE=profiles/low-spec-1c2g.env.example bash scripts/install.sh` (core limits: `IOT_HUB_MEM_LIMIT=640m`, `IOT_HUB_GOMEMLIMIT=520MiB`, `PG_MEM_LIMIT=896m`, `PG_SHM_SIZE=128m`, `PG_SHARED_BUFFERS=256MB`, `PG_WORK_MEM=4MB`, `PG_EFFECTIVE_CACHE_SIZE=640MB`, `PG_MAX_WAL_SIZE=512MB`, `PG_MAX_CONNECTIONS=60`, `IOT_MQTT_MODE=embedded`, `IOT_CLUSTER_SYNC_ENABLED=false`, `IOT_TIMESCALE_ENABLED=false`, `IOT_INGEST_WORKERS=2`, `IOT_BATCH_SIZE=200`, `IOT_FLUSH_INTERVAL=100ms`, `IOT_PG_MAX_CONNS=12`, `IOT_INGEST_QUEUE_SIZE=4096`, `IOT_OUTBOX_WORKERS_PER_SINK=1`).
