# IoT Conduit Usage Guide

This guide walks through a first successful run of IoT Conduit (`iot-hub` `v2.2.1`): install, configure, open the console, register devices, send telemetry on each supported southbound protocol, and confirm that data was stored or forwarded.

For production topology, HA, backup, and certificate rotation, continue with the [Deployment and Operations Guide](deployment-and-operations-guide.md). For measured capacity, see the [Stress Test and Capacity Report](stress-test-and-capacity-report.md).

![Operations console overview](images/console-overview.png)

*Overview page after devices have published telemetry. Counters show gateway ingest, local PostgreSQL writes, and Outbox delivery.*

---

## Table of Contents

1. [Prerequisites](#1-prerequisites)
2. [Install and start](#2-install-and-start)
3. [Configuration reference](#3-configuration-reference)
4. [Open the Web Console](#4-open-the-web-console)
5. [Register and activate devices](#5-register-and-activate-devices)
6. [Send sample telemetry](#6-send-sample-telemetry)
7. [Verify stored and forwarded data](#7-verify-stored-and-forwarded-data)
8. [Forwarding and Outbox](#8-forwarding-and-outbox)
9. [Operational commands](#9-operational-commands)
10. [Troubleshooting](#10-troubleshooting)

---

## 1. Prerequisites

### Docker Compose path

- Docker Engine 24 or newer
- Docker Compose v2 (`docker compose version`)
- `openssl` and `curl`
- 2 vCPU / 4 GiB RAM for the default Minimal Standalone stack; 2 GiB hosts should use the 1C2G preset

### Pre-built binary path

- A GitHub Release archive for your OS and CPU (`linux/amd64`, `linux/arm64`, `darwin/arm64`, `darwin/amd64`, or `windows/amd64`)
- PostgreSQL 16 reachable from the process
- Optional: `sha256sum` or `shasum -a 256` to verify `SHA256SUMS.txt`

### Source path

- Go 1.24.0 or newer (`go.mod` declares `go 1.24.0`)
- PostgreSQL 16 reachable from the process
- Optional: `mosquitto_pub` for MQTT examples, Python 3 for the repository E2E suites

Default listen addresses from `internal/config/config.go`:

| Listener | Default |
| :--- | :--- |
| Admin console / API | `:8088` |
| HTTP ingest | `:8090` |
| HTTPS ingest | `:8443` |
| MQTT | `:1883` |
| MQTT TLS | `:8883` |
| MQTT WebSocket | `:8083` |
| TCP DTU | `:9001` |
| UDP | `:9002` |
| JT/T 808 | `:6207` |
| NTRIP | `:2101` |

---

## 2. Install and start

IoT Conduit has two deployment modes on `main`:

| Mode | Default? | Command | Result |
| :--- | :--- | :--- | :--- |
| **Minimal Standalone** | Yes | `bash scripts/install.sh` | 2 containers: `iot-hub` + plain PostgreSQL 16 |
| **TimescaleDB / Scale-Out** | No | `bash scripts/install.sh --profile timescaledb` or the HA overlays | Hypertables, compression, retention, or multi-instance HA |

The default path is the recommended starting point for most single-node, edge, and on-prem installs. It uses the embedded MQTT broker and needs no extra plugin images.

### 2.1 Minimal Standalone (default)

```bash
git clone https://github.com/eowencc-ui/iot-conduit.git
cd iot-conduit/deploy
bash scripts/install.sh
bash scripts/smoke-check.sh
```

What `install.sh` does:

1. Creates `deploy/.env` from `.env.example` if needed and replaces `change_me_*` placeholders with random secrets.
2. Generates `deploy/certs/` if certificates are missing.
3. Starts only `iot-hub` and `postgres:16.8-alpine`.
4. Waits for PostgreSQL and `iot-hub --healthcheck`.
5. Creates or updates the read-only role `iot_reader`.

After `.env` and certificates exist, the same default stack is:

```bash
cd deploy
docker compose up -d --build
docker compose ps
```

`docker compose ps` should list exactly two services: `iot-hub` and `postgres`.

The default `.env.example` is sized for a 2 vCPU / 4 GiB host (`IOT_HUB_MEM_LIMIT=1g`, `PG_MEM_LIMIT=1536m`, `IOT_TIMESCALE_ENABLED=false`, `IOT_CLUSTER_SYNC_ENABLED=false`).

On a 1 vCPU / 2 GiB host:

```bash
cd deploy
ENV_EXAMPLE=profiles/low-spec-1c2g.env.example bash scripts/install.sh
```

On a 4 vCPU / 8 GiB host that still wants plain PostgreSQL:

```bash
cd deploy
ENV_EXAMPLE=profiles/high-capacity-4c8g.env.example bash scripts/install.sh
```

### 2.2 TimescaleDB / Scale-Out (opt-in)

Use this only when you need hypertable compression, retention, or more than one gateway replica.

Fresh TimescaleDB install:

```bash
cd deploy
bash scripts/install.sh --profile timescaledb
```

That command writes `IOT_PG_DSN` to `@timescaledb:5432`, sets `IOT_TIMESCALE_ENABLED=true`, skips the vanilla `postgres` container, and starts `timescaledb` plus `iot-hub`.

If you start Compose by hand, use the same skip:

```bash
docker compose --profile timescaledb up -d --no-deps timescaledb iot-hub
```

A bare `docker compose --profile timescaledb up -d` also starts the unused vanilla `postgres` service, because that service is not behind a profile.

Upgrade an existing Minimal Standalone database:

```bash
cd deploy
bash scripts/backup.sh
docker compose down

# Edit .env:
#   IOT_PG_DSN=postgres://iothub:<PG_PASSWORD>@timescaledb:5432/iot_hub?sslmode=disable
#   IOT_TIMESCALE_ENABLED=true
# install.sh refuses --profile timescaledb while the DSN still contains @postgres:

bash scripts/install.sh --profile timescaledb
bash scripts/restore.sh --force backups/<your-backup>.sql.gz
```

Multi-instance HA is a separate overlay. Raise memory limits first, then:

```bash
cd deploy
cp profiles/nginx-ha.conf.example profiles/nginx-ha.conf
# Set IOT_TRUSTED_PROXIES in .env
docker compose -f docker-compose.yml -f profiles/multi-instance.yml -f profiles/nginx-ha.yml up -d
```

See [deploy/profiles/README.md](../deploy/profiles/README.md) for HA port mapping and TimescaleDB license notes.

Confirm health:

```bash
curl -fsS http://127.0.0.1:8088/api/v1/healthz
# {"status":"ok","db":"ok","version":"v2.2.1",...}

curl -fsS http://127.0.0.1:8090/healthz
# {"status":"ok"}
```

![Health check output](images/terminal-health.png)

Read the generated admin credentials from `deploy/.env`. Do not commit that file.

```bash
grep -E '^IOT_ADMIN_USER=|^IOT_ADMIN_PASSWORD=|^IOT_ADMIN_API_TOKEN=|^IOT_READONLY_API_TOKEN=' deploy/.env
```

### 2.2 Download a pre-built release binary

Tagged releases publish static `iot-hub` binaries (`CGO_ENABLED=0`) as `.tar.gz` archives on Linux and macOS and a `.zip` archive on Windows, together with `SHA256SUMS.txt`. The [Release binaries workflow](../.github/workflows/release.yml) runs on `v*` tags and can also be started with **workflow_dispatch** plus an existing tag such as `v2.2.1`.

```bash
curl -fsSLO https://github.com/eowencc-ui/iot-conduit/releases/download/v2.2.1/iot-hub_v2.2.1_linux_amd64.tar.gz
curl -fsSLO https://github.com/eowencc-ui/iot-conduit/releases/download/v2.2.1/SHA256SUMS.txt
sha256sum -c SHA256SUMS.txt --ignore-missing
tar -xzf iot-hub_v2.2.1_linux_amd64.tar.gz
```

Use `iot-hub_v2.2.1_darwin_arm64.tar.gz` or `iot-hub_v2.2.1_darwin_amd64.tar.gz` on macOS. On Windows, download `iot-hub_v2.2.1_windows_amd64.zip` and extract `iot-hub.exe`.

The binary still needs PostgreSQL 16 and the same environment variables as a source run. Docker Compose remains the default when you want `iot-hub` and PostgreSQL started together. Phase 1 Minimal Standalone is still `iot-hub` plus plain PostgreSQL 16; TimescaleDB and HA stay opt-in.

### 2.3 Build and run the single binary

```bash
# Create a local database first
sudo -u postgres psql -c "CREATE USER iothub WITH PASSWORD 'replace-me' SUPERUSER;"
sudo -u postgres psql -c "CREATE DATABASE iot_hub OWNER iothub;"

export IOT_DEV_MODE=true
export IOT_PG_DSN='postgres://iothub:replace-me@127.0.0.1:5432/iot_hub?sslmode=disable'
export IOT_ADMIN_USER=admin
export IOT_ADMIN_PASSWORD='replace-with-a-lab-password'
export IOT_ADMIN_API_TOKEN='replace-with-a-lab-admin-token'
export IOT_READONLY_API_TOKEN='replace-with-a-lab-readonly-token'
export IOT_MASTER_KEY='replace-with-64-hex-chars-or-a-long-passphrase'

go run ./cmd/iot-hub
```

TLS listeners start even if certificates are missing, but MQTTS / HTTPS handshakes fail until `IOT_TLS_CERT_PATH` and `IOT_TLS_KEY_PATH` point at readable files. The Compose install script generates those files for you.

On first start the process applies SQL migrations `001`–`013` and seeds four products. On a fresh database with no devices and no sinks, those four products have `local_pg_enabled=true`.

![Startup listeners for HTTP, MQTT, TCP, UDP, JT/T 808, NTRIP, and the admin console](images/terminal-startup.png)

---

## 3. Configuration reference

Configuration is environment-driven. There is no separate YAML config file. Compose loads `deploy/.env`. Source runs read the process environment.

### 3.1 Files

| File | Role |
| :--- | :--- |
| `deploy/.env.example` | Default Minimal Standalone template for a 2 vCPU / 4 GiB host. Copy to `.env` or let `install.sh` do it. |
| `deploy/profiles/low-spec-1c2g.env.example` | Memory and pool settings for 1 vCPU / 2 GiB. |
| `deploy/profiles/high-capacity-4c8g.env.example` | Higher limits for a 4 vCPU / 8 GiB single node. |
| `deploy/docker-compose.yml` | Default two-container stack. TimescaleDB, MySQL, and InfluxDB stay behind profiles. |
| `deploy/.env` | Local secrets. Git-ignored. Mode `0600`. |
| `internal/config/config.go` | Authoritative loader, defaults, and validation. |

### 3.2 Settings you will actually change

| Variable | Code default | Compose example | Meaning |
| :--- | :--- | :--- | :--- |
| `IOT_PG_DSN` | `postgres://iothub:iothub_pass@postgres:5432/iot_hub?sslmode=disable` | set in `.env` | PostgreSQL DSN. Also accepts `PG_DSN`. |
| `IOT_MQTT_MODE` | `embedded` | `embedded` | `embedded` or `external`. |
| `IOT_STORAGE_MODE` | `decoupled` | `decoupled` | Per-product local PG flag. `legacy_pg_primary` is deprecated. |
| `IOT_STRICT_REGISTRATION` | `true` | `true` | Reject unregistered devices. |
| `IOT_DEV_MODE` | `false` | `false` | Lab-only bypass of production secret checks. |
| `IOT_ADMIN_USER` | `admin` | `admin` | Console username. |
| `IOT_ADMIN_PASSWORD` | `admin123` | placeholder | Must be changed unless `IOT_DEV_MODE=true`. |
| `IOT_ADMIN_API_TOKEN` | empty | placeholder | Bearer / `X-API-Key` for admin REST. |
| `IOT_READONLY_API_TOKEN` | empty | placeholder | Token for `/api/v1/readonly/*`. |
| `IOT_MASTER_KEY` | empty | placeholder | Seals device secrets and sink credentials. |
| `IOT_TIMESCALE_ENABLED` | `auto` | `false` | Default Compose template keeps TimescaleDB off. Use `true` only with the TimescaleDB profile. |
| `IOT_ALLOW_LOOPBACK_SINKS` | `false` | `false` | Keep `false` in production. SSRF guard. |
| `IOT_BUSINESS_ACK_ENABLED` | `false` | `false` | Global commit-bound ACK toggle. |
| `IOT_CLUSTER_SYNC_ENABLED` | `true` | `false` | Off on the default standalone template. HA overlays turn it on. |
| `IOT_INGEST_WORKERS` | `4` | `4` | Clamped to `1..16`. The 4C8G preset raises this to `8`. |
| `IOT_PG_MAX_CONNS` | `32` | `20` | PostgreSQL pool size for the 2C4G default. |
| `IOT_OUTBOX_DELIVERED_RETENTION` | `24h` | `24h` | Delivered Outbox rows older than this are cleaned. |
| `IOT_LOG_LEVEL` | `info` | `info` | `debug`, `info`, `warn`, `error`. |

Listener overrides: `IOT_ADMIN_ADDR`, `IOT_HTTP_ADDR`, `IOT_HTTPS_ADDR`, `IOT_MQTT_ADDR`, `IOT_MQTT_TLS_ADDR`, `IOT_MQTT_WS_ADDR`, `IOT_TCP_ADDR`, `IOT_TCP_TLS_ADDR`, `IOT_UDP_ADDR`, `IOT_JT808_ADDR`, `IOT_NTRIP_ADDR`. Set `IOT_JT808_ENABLED=false` or `IOT_NTRIP_ENABLED=false` to disable those industry listeners.

TLS files default to `/app/certs/server.crt`, `/app/certs/server.key`, `/app/certs/ca.crt`, and `/app/certs/ca.key`. Hybrid post-quantum TLS is on by default (`IOT_TLS_PQC_ENABLED=true`, `IOT_TLS_PQC_FALLBACK=true`).

External MQTT mode also requires `IOT_MQTT_EXTERNAL_BROKER`, `IOT_MQTT_EXTERNAL_USER`, `IOT_MQTT_EXTERNAL_PASSWORD`, and `IOT_MQTT_BROKER_WEBHOOK_SECRET` unless `IOT_DEV_MODE=true`.

---

## 4. Open the Web Console

1. Browse to [http://127.0.0.1:8088](http://127.0.0.1:8088).
2. Sign in with `IOT_ADMIN_USER` and either `IOT_ADMIN_PASSWORD` or `IOT_ADMIN_API_TOKEN`.

![Console login screen](images/console-login.png)

The console is served from the binary. It does not load a CDN.

Suggested first-run path, matching the Overview quick-start strip:

1. **Products** — confirm the seeded products and leave local PostgreSQL enabled for the ones you want historized.
2. **Devices** — register a device and copy the onboarding plan.
3. **Operations** — simulate an uplink or publish from a real client, then inspect traces.
4. **Forwarding** — optional. Add a webhook or database sink when you need data outside this PostgreSQL instance.

![Seeded products and routing modes](images/console-products.png)

Admin REST calls accept:

```http
Authorization: Bearer <IOT_ADMIN_API_TOKEN>
```

or

```http
X-API-Key: <IOT_ADMIN_API_TOKEN>
```

---

## 5. Register and activate devices

Strict registration is on by default. An unknown device ID is rejected.

### 5.1 Create a device with a known secret

```bash
export ADMIN_TOKEN='paste-IOT_ADMIN_API_TOKEN'
export DEVICE_SECRET='choose-a-device-secret'

curl -sS -X POST http://127.0.0.1:8088/api/v1/admin/devices \
  -H "Authorization: Bearer ${ADMIN_TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{
    "id": "dtu-warehouse-01",
    "name": "Warehouse Climate DTU",
    "product_id": "dtu_temperature",
    "protocol": "mqtt_std",
    "group_id": "",
    "secret": "'"${DEVICE_SECRET}"'",
    "status": "active"
  }'
```

The response includes `device_secret`. If you omit `secret`, the server generates one.

Useful follow-up calls:

```bash
# List devices
curl -sS -H "Authorization: Bearer ${ADMIN_TOKEN}" \
  http://127.0.0.1:8088/api/v1/admin/devices

# Onboarding plan for one device
curl -sS -H "Authorization: Bearer ${ADMIN_TOKEN}" \
  http://127.0.0.1:8088/api/v1/admin/devices/dtu-warehouse-01/onboarding-guide

# Latest shadow
curl -sS -H "Authorization: Bearer ${ADMIN_TOKEN}" \
  http://127.0.0.1:8088/api/v1/admin/devices/dtu-warehouse-01/shadow
```

In the console, **Onboarding Plan** prints the exact host, ports, credentials, topic, and sample payload for that device's protocol. The screenshot below redacts the live secret.

![Device onboarding plan with credentials redacted](images/console-onboarding-plan.png)

![Device inventory](images/console-devices.png)

### 5.2 Factory claim token (one-time activation)

Use this when a device should receive its secret only at first boot.

```bash
curl -sS -X POST http://127.0.0.1:8088/api/v1/admin/claim-tokens \
  -H "Authorization: Bearer ${ADMIN_TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{
    "device_id": "factory-new-01",
    "product_id": "device_telemetry",
    "protocol": "mqtt_std",
    "ttl_hours": 24
  }'
```

The response field `claim_token` is shown once. The device redeems it on the ingest listener:

```bash
curl -sS -X POST http://127.0.0.1:8090/api/v1/provision/claim \
  -H "Content-Type: application/json" \
  -d '{"claim_token":"paste-claim-token"}'
```

A successful claim returns `device_id`, `device_secret`, and optional certificate PEMs. Reusing the token returns HTTP 409.

![Claim token list in the console](images/console-claim-tokens.png)

### 5.3 Optional product settings

```bash
curl -sS -X PUT http://127.0.0.1:8088/api/v1/admin/products/sensor_env \
  -H "Authorization: Bearer ${ADMIN_TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{"local_pg_enabled": true, "business_ack_enabled": false}'
```

`local_pg_enabled=false` plus no matching external rule yields Mode 0: the shadow updates, history is not written.

---

## 6. Send sample telemetry

Every example below was exercised against a live `iot-hub` process with strict registration enabled. Replace secrets with the values issued for your devices.

Standard MQTT username and password are the device ID and device secret. Cloud adapters use their own username formats; the console onboarding plan prints those formats.

### 6.1 HTTP / HTTPS JSON (`:8090` / `:8443`)

```bash
curl -sS -X POST http://127.0.0.1:8090/api/v1/ingest \
  -H "Content-Type: application/json" \
  -H "X-Device-Secret: ${DEVICE_SECRET}" \
  -d '{
    "device_id": "env-coldroom-01",
    "temp": 3.6,
    "humidity": 80.4,
    "pressure": 1012.8,
    "battery": 91.8,
    "msg_id": "docs-http-1"
  }'
```

You can also send `device_secret` in the JSON body or `Authorization: Bearer <device_secret>`. A Mode 1 success looks like:

```json
{"accepted":1,"persisted":1,"dedup_skipped":0,"outbox_queued":0,"routed":0,"unrouted":0,"local_pg_persisted":true,"status":"persisted"}
```

![HTTP ingest success](images/terminal-http-ingest.png)

### 6.2 Standard MQTT (`:1883`)

```bash
mosquitto_pub -h 127.0.0.1 -p 1883 \
  -i dtu-warehouse-01 -u dtu-warehouse-01 -P "${DEVICE_SECRET}" \
  -t devices/dtu-warehouse-01/telemetry -q 1 \
  -m '{"temp":25.1,"humidity":47.0,"voltage":221.2,"current":3.3,"rssi":-65,"battery":87.9,"msg_id":"docs-mqtt-1"}'
```

MQTTS uses port `8883` and the server certificate. MQTT over WebSocket uses port `8083`.

![MQTT publish command](images/terminal-mqtt-ingest.png)

Cloud-compatible MQTT topics accepted by the codecs include:

| Profile | Example publish topic |
| :--- | :--- |
| Huawei Cloud IoTDA | `$oc/devices/{device_id}/sys/properties/report` |
| Alibaba Cloud | `/sys/{productKey}/{device_id}/thing/event/property/post` |
| OneNET | `$sys/{productKey}/{device_id}/dp/post/json` |
| Tencent Cloud IoT | `$thing/up/property/{productKey}/{device_id}` |
| ThingsBoard | `v1/devices/me/telemetry` |
| CTWing | `ctwing/{device_id}/up/data` |
| JetLinks / SmartIOT / UniLINK / DevelopLink / OPC UA gateway | `devices/{device_id}/telemetry` |

### 6.3 TCP DTU (`:9001`)

```bash
python3 - <<'PY'
import json, os, socket
secret = os.environ["DEVICE_SECRET"]
with socket.create_connection(("127.0.0.1", 9001), timeout=10) as s:
    s.sendall(f"REG:tcp-pack-03:{secret}\n".encode())
    print(s.recv(1024).decode().strip())  # REG_OK
    s.sendall((json.dumps({
        "temp": 26.2, "humidity": 49.5, "voltage": 220.1,
        "current": 2.4, "rssi": -63, "battery": 81.0, "msg_id": "docs-tcp-1"
    }) + "\n").encode())
    print(s.recv(1024).decode().strip())  # OK
PY
```

Register `tcp-pack-03` first. Heartbeats such as `www.usr.cn` are accepted after authentication and answered with `OK`.

### 6.4 UDP (`:9002`)

```bash
python3 - <<'PY'
import json, os, socket
secret = os.environ["DEVICE_SECRET"]
payload = {"device_id": "env-lab-02", "temp": 22.6, "humidity": 51.4, "pressure": 1008.3, "battery": 95.0, "msg_id": "docs-udp-1"}
frame = f"REG:env-lab-02:{secret}|{json.dumps(payload)}"
sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
sock.settimeout(5)
sock.sendto(frame.encode(), ("127.0.0.1", 9002))
print(sock.recvfrom(1024)[0].decode().strip())  # OK
PY
```

### 6.5 JT/T 808 (`:6207`)

The device ID is the 12-digit terminal phone encoded in the frame BCD field. Register that ID on product `vehicle_gps`. Authentication uses message `0x0102` with the device secret as the body; location reports use `0x0200`. The repository helper that builds those frames lives in `tests/verify_acceptance.py` (`build_jt808_frame`, `build_jt808_0200`). A successful exchange returns a `0x8001` platform ACK.

### 6.6 NTRIP (`:2101`)

Caster-style clients send HTTP Basic auth where username is the device ID and password is the device secret, then stream `$GPGGA` / `$GNGGA` sentences. A successful handshake returns `ICY 200 OK`.

```bash
python3 - <<'PY'
import base64, os, socket
device_id = "rtk-yard-01"
secret = os.environ["DEVICE_SECRET"]
gga = "$GPGGA,123519,3113.8240,N,12128.4220,E,1,08,0.9,12.0,M,0.0,M,,"
cs = 0
for ch in gga[1:]:
    cs ^= ord(ch)
sentence = f"{gga}*{cs:02X}"
token = base64.b64encode(f"{device_id}:{secret}".encode()).decode()
req = f"GET /RTK HTTP/1.0\r\nAuthorization: Basic {token}\r\n\r\n{sentence}\r\n"
with socket.create_connection(("127.0.0.1", 2101), timeout=10) as s:
    s.sendall(req.encode())
    print(s.recv(1024).decode())
PY
```

Serial DTUs can instead send `REG:<device_id>:<secret>` and wait for `REG_OK` before the NMEA sentences.

### 6.7 Console simulator

Open **Operations → Simulator & Live Trace**, pick a registered device, and click **Send Simulated Uplink**. This path uses the admin API and does not require the device secret.

![Live traces after mixed protocol ingest](images/console-ops-traces.png)

---

## 7. Verify stored and forwarded data

### 7.1 Console

- **Devices → Shadow / Traces** shows the latest properties and the last 20 ingest records.
- **Operations → Local Wide-Table Query** reads `v_*` views and wide tables.
- **Overview** shows whether events were persisted, forwarded, or left in shadow-only mode.

![Wide-table query of v_dtu_temperature](images/console-ops-query.png)

![Device shadow with latest warehouse readings](images/console-device-shadow.png)

### 7.2 Admin telemetry API

```bash
curl -sS -H "Authorization: Bearer ${ADMIN_TOKEN}" \
  "http://127.0.0.1:8088/api/v1/admin/telemetry?table=v_dtu_temperature&device_id=dtu-warehouse-01&limit=5"
```

### 7.3 Read-only downstream API

```bash
export READONLY_TOKEN='paste-IOT_READONLY_API_TOKEN'

curl -sS -H "Authorization: Bearer ${READONLY_TOKEN}" \
  http://127.0.0.1:8088/api/v1/readonly/tables

curl -sS -H "Authorization: Bearer ${READONLY_TOKEN}" \
  "http://127.0.0.1:8088/api/v1/readonly/query?table=v_dtu_temperature&device_id=dtu-warehouse-01&limit=2"
```

![Read-only query returning stored warehouse points](images/terminal-readonly-query.png)

The read-only API is GET-only. Non-GET requests return 405.

### 7.4 SQL as `iot_reader`

`iot_reader` can `SELECT` from `v_*` views and registered wide tables. It cannot read `sys_devices` or other `sys_*` tables.

```sql
SELECT device_id, device_ts, recv_ts, protocol, temp, humidity, extra
FROM v_dtu_temperature
ORDER BY device_ts DESC
LIMIT 20;
```

---

## 8. Forwarding and Outbox

Local history and external forwarding are independent.

1. Open **Forwarding → + New Rule**.
2. Choose a sink type, scope it to a product / group / device / protocol, and save.
3. Publish telemetry. Matching events enqueue `sys_outbox` and the dispatcher delivers them.

![Forwarding rule for warehouse telemetry](images/console-forwarding.png)

![Outbox rows marked delivered](images/console-outbox.png)

Create the same webhook rule over the API:

```bash
curl -sS -X POST http://127.0.0.1:8088/api/v1/admin/forwarding-rules \
  -H "Authorization: Bearer ${ADMIN_TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{
    "id": "rule-warehouse-webhook",
    "name": "Warehouse telemetry to operations webhook",
    "product_id": "dtu_temperature",
    "enabled": true,
    "new_sink": {
      "id": "sink-ops-webhook",
      "name": "Operations Webhook",
      "type": "webhook",
      "enabled": true,
      "config": {
        "url": "https://hooks.example.com/iot/webhook",
        "timeout_seconds": 5
      }
    }
  }'
```

Inspect and replay:

```bash
curl -sS -H "Authorization: Bearer ${ADMIN_TOKEN}" \
  "http://127.0.0.1:8088/api/v1/admin/outbox?limit=20"

curl -sS -X POST http://127.0.0.1:8088/api/v1/admin/outbox/replay \
  -H "Authorization: Bearer ${ADMIN_TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{}'
```

Loopback webhook URLs such as `http://127.0.0.1:...` are blocked unless `IOT_ALLOW_LOOPBACK_SINKS=true`. Keep that flag off outside a lab.

---

## 9. Operational commands

```bash
# Compose status and logs
cd deploy
docker compose ps
docker compose logs -f iot-hub

# Health
curl -fsS http://127.0.0.1:8088/api/v1/healthz
docker compose exec iot-hub /app/iot-hub --healthcheck

# Smoke check: health, migrations, iot_reader grants, TLS files
bash scripts/smoke-check.sh

# Backup / restore
bash scripts/backup.sh
bash scripts/restore.sh backups/<file>.sql.gz

# Certificate rotation
bash scripts/rotate-cert.sh

# Offline bundle
bash scripts/build-offline.sh

# Unit tests
go test ./...
```

SIGHUP reloads TLS certificates, the metadata cache, and sinks. The admin API equivalent is `POST /api/v1/admin/tls/reload`.

Audit trail:

![Security audit log](images/console-ops-audit.png)

---

## 10. Troubleshooting

| Symptom | Likely cause | What to do |
| :--- | :--- | :--- |
| Process exits with `IOT_MASTER_KEY must be set` or `IOT_ADMIN_PASSWORD must be changed` | Production secret checks | Set real secrets, or use `IOT_DEV_MODE=true` only in a lab. |
| `device authentication failed` | Wrong secret, unregistered ID, or disabled device | Recreate the device, rotate the secret, or confirm `status=active`. |
| MQTT connect rejected | Username/password mismatch | Standard MQTT uses device ID + device secret. Cloud profiles need the adapter username format from the onboarding plan. |
| HTTP ingest returns `device_id is required` | Missing ID | Send `device_id` in JSON or `X-Device-ID`. |
| Ingest returns `shadow_only` | Product local PG is off and no external rule matched | Enable **Local PostgreSQL History Storage** or add a forwarding rule. |
| Sink test fails for `127.0.0.1` | SSRF guard | Use a reachable hostname, or set `IOT_ALLOW_LOOPBACK_SINKS=true` only for local tests. |
| Console login returns 429 | More than 10 login attempts per minute from one IP | Wait a minute. Behind Nginx, set `IOT_TRUSTED_PROXIES`. |
| TLS handshake fails on `:8883` / `:8443` | Missing or unreadable certs | Run `bash deploy/scripts/rotate-cert.sh` and confirm the container user can read the key. |
| `iot_reader` cannot see new tables | Grants not refreshed | Restart `iot-hub` or re-run the install/smoke path so reader grants are reapplied. |
| JT/T 808 device never appears | Device ID is not the 12-digit phone | Register the BCD phone string used in the frame. |
| NTRIP returns 401 | Basic auth mismatch | Username = device ID, password = device secret. |

If a container fails immediately, check:

```bash
cd deploy
docker compose logs --tail=100 iot-hub
docker compose logs --tail=50 postgres
```

Then re-run `bash scripts/smoke-check.sh`.

---

## Next steps

- Stay on Minimal Standalone unless you need TimescaleDB compression or multi-instance HA.
- Tune memory and pool settings with [deploy/profiles/README.md](../deploy/profiles/README.md).
- Follow the production checklist in [SECURITY.md](../SECURITY.md).
- Read [deployment-and-operations-guide.md](deployment-and-operations-guide.md) before exposing ports beyond a lab network.
