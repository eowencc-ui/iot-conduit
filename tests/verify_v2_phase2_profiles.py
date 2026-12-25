#!/usr/bin/env python3
"""
IoT-Hub Phase 2 (v2.2.1) Optional Profiles Live E2E Verification Suite

Spins up fully ISOLATED transient Docker Compose stacks (never touches an existing
host install's volumes or containers, uses unique project names, dynamically allocated
ephemeral host ports, and cryptographically random runtime secrets):

  1. --profile timescaledb (project: iot-conduit-test-tsdb-<uid>, dynamic localhost ports):
     - Runs iot-hub:v2.2.1 against timescale/timescaledb:2.18.2-pg16
       (IOT_TIMESCALE_ENABLED=true, chunk=1 day, compress_after=1 day, retention=30d).
     - Verifies /api/v1/admin/overview timescale fields (available, enabled, version, license_notice).
     - Creates product (local_pg_enabled=true, custom table_name, mixed-case column_name mapping),
       verifies hypertable + compression & retention jobs in timescaledb_information.
     - Ingests backdated (3d/2d ago) + live rows, triggers compress_chunk(), verifies
       compressed_chunks_count >= 1 in PG and overview, verifies Readonly API + iot_reader queries,
       verifies PromoteColumn (ALTER TABLE ADD COLUMN) + ingest on compressed hypertable,
       and verifies TSDB-6 actual retention chunk drop via CALL run_job(<policy_retention>).

  2. --profile cluster (project: iot-conduit-test-cluster-<uid>, dynamic localhost ports):
     - Runs 2 replicas (iot-hub-1 + iot-hub-2) behind MIT NanoMQ 0.22.8 ($share/iot-hub/#)
       sharing PostgreSQL 16.8 + PG LISTEN/NOTIFY cluster event bus.
     - Verifies both replicas subscribe to $share/iot-hub/# through NanoMQ HTTP Auth/ACL.
     - Verifies fail-closed webhook secret (401), wrong device secret rejection,
       $SYS/# subscribe denial, and cross-device publish ACL denial.
     - Publishes 200 MQTT QoS1 messages across multiple devices -> verifies 200/200 in PG with
       0 duplicates AND both replicas processed messages (gateway_received delta > 0 on both).
     - Verifies real-time PG LISTEN/NOTIFY sync:
       cache_reload, kick_device (NanoMQ disconnect + reject reconnect), invalidate_table
       (PromoteColumn on hub-1 -> ingest on hub-2), session_revoke (logout cookie sync),
       and overview.cluster (connected=true, events_sent>0, events_received>0 on both).
     - Verifies CL-5 External MQTT Stage 1 msg_id-reconciled Fault Compensation (Mode 3 PG
       wide + external PG/HTTP Webhook + sys_outbox: CL-5a outage recovery 12/12, CL-5b persistent
       /app/spool WAL + restart 8/8 with int64 9007199254740993 precision verified in local PG,
       external PG, and local Webhook raw JSON, CL-5c committed WAL replay 0 dupes, CL-5d queue-full
       stop-ACK + alert + NanoMQ 0.22.8 retry_interval redelivery 8/8, CL-5e SIGKILL WAL crash
       recovery, CL-5f poison-pill DLQ bisection + GET/replay/DELETE API, CL-5g read-only :ro
       spool in always mode + non-zero disk watermark), and CL-6 2,000-msg burst stress.

  3. --profile ha-failover (project: iot-conduit-test-ha-<uid>, shipped compose + dynamic ports):
     - Drives the literal shipped deploy/docker-compose.yml + deploy/profiles/multi-instance.yml
       + deploy/profiles/nginx-ha.yml (nginx:1.27.5-alpine + nginx-ha.conf.example) via a thin
       isolated port/volume override YAML + .env so HA-2 boot order & nginx config are tested directly.
     - HA-1: Verifies Nginx L7/L4 ingress (Admin/Healthz, HTTP, TCP), Browser Cookie CSRF
             (POST /api/v1/admin/login + Origin check), and NanoMQ Auth/ACL.
     - HA-2: docker kill hub-1 mid-flight -> NanoMQ auth via nginx-ha -> hub-2, HTTP -> 200,
             MQTT telemetry lands in PG via hub-2, then docker start hub-1 & verify cluster rejoin.
     - HA-3: Stage 2 DTU Business ACK full closure (Mode 3 local PG + pg_external, QoS=1 ACKs):
       * HA-3a: single + 5-msg burst QoS=1 Business ACK, legacy opt-out (0 ACKs), zero echo loop.
       * HA-3b: docker pause PG -> 0 ACKs while paused -> unpause -> WAL replay commits 3/3 + 3 ACKs.
       * HA-3c: dedup retry -> 0 duplicate rows in PG & sys_outbox + Business ACK dedup=True.
       * HA-3d: docker restart nanomq mid-stream -> both hubs auto-reconnect cleanly -> DTU retry 100% reconciled.
       * HA-3e: 201-point shared msg_id packet -> point 201 overflow rejection rolls back atomically
                with 0 premature ACKs -> capacity increase -> replay emits exactly 1 success ACK.
       * HA-3f: Cloud reply topics (/sys/, $oc/, $thing/down/) with QoS=1 Business ACKs.
     - HA-4: docker restart nginx-ha & force-recreate iot-hub -> recovery RTO + Admin/HTTP/fresh MQTT
             Auth/ACL/telemetry routing to recreated container IP verified.

Python 3 stdlib only. Zero hardcoded secrets.
"""

import argparse
import base64
import concurrent.futures
import datetime
import gzip
import hashlib
import hmac
import http.server
import json
import os
import secrets
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request


def log(msg):
    ts = datetime.datetime.now().strftime("%H:%M:%S")
    print(f"[{ts}] {msg}", flush=True)


def run_cmd(cmd, check=True, timeout=120, env=None):
    merged_env = os.environ.copy()
    if env:
        merged_env.update(env)
    proc = subprocess.run(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        timeout=timeout,
        env=merged_env,
    )
    if check and proc.returncode != 0:
        raise RuntimeError(
            f"command failed ({proc.returncode}): {' '.join(cmd)}\nstdout: {proc.stdout}\nstderr: {proc.stderr}"
        )
    return proc.returncode, proc.stdout.strip(), proc.stderr.strip()


def alloc_free_ports(count, host="127.0.0.1"):
    socks = []
    ports = []
    try:
        for _ in range(count):
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.bind((host, 0))
            ports.append(s.getsockname()[1])
            socks.append(s)
        return ports
    finally:
        for s in socks:
            try:
                s.close()
            except Exception:
                pass


def alloc_free_port(host="127.0.0.1"):
    return alloc_free_ports(1, host=host)[0]


def api_req(base_url, method, path, body=None, headers=None, expected_statuses=None, timeout=15):
    url = base_url.rstrip("/") + path
    data = None
    hdrs = {}
    if headers:
        hdrs.update(headers)
    if body is not None:
        if isinstance(body, (dict, list)):
            data = json.dumps(body).encode("utf-8")
            hdrs.setdefault("Content-Type", "application/json")
        elif isinstance(body, str):
            data = body.encode("utf-8")
        else:
            data = body
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    resp_headers = {}
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            resp_headers = {k.lower(): v for k, v in resp.headers.items()}
            try:
                parsed = json.loads(raw) if raw else {}
            except Exception:
                parsed = {"raw": raw}
            status = resp.status
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", errors="replace")
        resp_headers = {k.lower(): v for k, v in e.headers.items()}
        try:
            parsed = json.loads(raw) if raw else {}
        except Exception:
            parsed = {"raw": raw}
        status = e.code
    if expected_statuses is not None:
        if isinstance(expected_statuses, int):
            expected_statuses = (expected_statuses,)
        if status not in expected_statuses:
            raise AssertionError(f"{method} {url} expected {expected_statuses}, got {status}: {parsed}")
    return status, parsed, resp_headers


def wait_until(desc, fn, timeout=60, interval=0.5):
    deadline = time.time() + timeout
    last_err = None
    while time.time() < deadline:
        try:
            res = fn()
            if res:
                return res
        except Exception as e:
            last_err = e
        time.sleep(interval)
    raise AssertionError(f"timeout waiting for {desc} (last_err={last_err})")


def pg_exec(container, user, password, db, sql, check=True):
    cmd = [
        "docker", "exec", "-i",
        "-e", f"PGPASSWORD={password}",
        container,
        "psql", "-U", user, "-d", db,
        "-t", "-A", "-v", "ON_ERROR_STOP=1", "-c", sql,
    ]
    return run_cmd(cmd, check=check, timeout=45)


# ---------- Minimal MQTT 3.1.1 Client Helpers (stdlib only) ----------

def _mqtt_enc_str(s):
    b = s.encode("utf-8")
    return struct.pack("!H", len(b)) + b


def _mqtt_enc_len(n):
    out = bytearray()
    while True:
        d = n % 128
        n //= 128
        if n > 0:
            d |= 0x80
        out.append(d)
        if n == 0:
            break
    return bytes(out)


def _recv_exact(sock, n):
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            return bytes(buf)
        buf.extend(chunk)
    return bytes(buf)


def _mqtt_read_packet(sock, timeout=5.0):
    sock.settimeout(timeout)
    try:
        hdr = _recv_exact(sock, 1)
    except (socket.timeout, TimeoutError):
        return None, None, None
    if not hdr:
        return None, None, None
    first = hdr[0]
    pkt_type = first >> 4
    flags = first & 0x0F
    mult = 1
    rem_len = 0
    for _ in range(4):
        b = _recv_exact(sock, 1)
        if not b:
            return None, None, None
        digit = b[0]
        rem_len += (digit & 0x7F) * mult
        if (digit & 0x80) == 0:
            break
        mult *= 128
    body = _recv_exact(sock, rem_len) if rem_len > 0 else b""
    if len(body) < rem_len:
        return None, None, None
    return pkt_type, flags, body


def _parse_mqtt_publish(flags, body):
    qos = (flags >> 1) & 0x03
    if len(body) < 2:
        return None, None, qos, None
    tlen = struct.unpack("!H", body[:2])[0]
    pos = 2 + tlen
    if len(body) < pos:
        return None, None, qos, None
    topic = body[2:pos].decode("utf-8", errors="replace")
    pkt_id = None
    if qos > 0:
        if len(body) < pos + 2:
            return None, None, qos, None
        pkt_id = struct.unpack("!H", body[pos:pos + 2])[0]
        pos += 2
    payload = body[pos:].decode("utf-8", errors="replace")
    return topic, payload, qos, pkt_id


def mqtt_connect(host, port, client_id, username="", password="", keepalive=30, timeout=10):
    sock = socket.create_connection((host, port), timeout=timeout)
    sock.settimeout(timeout)
    flags = 0x02  # clean session
    payload = _mqtt_enc_str(client_id)
    if username:
        flags |= 0x80
        payload += _mqtt_enc_str(username)
    if password:
        flags |= 0x40
        payload += _mqtt_enc_str(password)
    var_hdr = _mqtt_enc_str("MQTT") + bytes([0x04, flags]) + struct.pack("!H", keepalive)
    pkt = bytes([0x10]) + _mqtt_enc_len(len(var_hdr) + len(payload)) + var_hdr + payload
    sock.sendall(pkt)
    resp = _recv_exact(sock, 4)
    if len(resp) < 4:
        sock.close()
        return None, None
    if resp[0] != 0x20:
        sock.close()
        raise RuntimeError(f"unexpected MQTT packet instead of CONNACK: {resp!r}")
    return sock, resp[3]


def mqtt_subscribe(sock, topic, qos=1, packet_id=1, inbound=None, inbound_qos=None, timeout=10.0):
    payload = _mqtt_enc_str(topic) + bytes([qos])
    var_hdr = struct.pack("!H", packet_id)
    pkt = bytes([0x82]) + _mqtt_enc_len(len(var_hdr) + len(payload)) + var_hdr + payload
    sock.sendall(pkt)
    deadline = time.time() + timeout
    while time.time() < deadline:
        rem = max(0.2, deadline - time.time())
        ptype, flags, body = _mqtt_read_packet(sock, timeout=rem)
        if ptype is None:
            return None  # disconnected by broker
        if ptype == 9 and len(body) >= 3:
            return body[2]  # granted QoS or 0x80 failure
        if ptype == 3:
            t, pl, in_qos, pid = _parse_mqtt_publish(flags, body)
            if in_qos == 1 and pid is not None:
                sock.sendall(bytes([0x40, 0x02]) + struct.pack("!H", pid))
            if t is not None:
                if inbound is not None:
                    inbound.append((t, pl))
                if inbound_qos is not None:
                    inbound_qos.append((t, pl, in_qos))
    return None


def mqtt_publish(sock, topic, payload_str, qos=1, packet_id=1, inbound=None, inbound_qos=None, timeout=10.0):
    payload = payload_str.encode("utf-8")
    var_hdr = _mqtt_enc_str(topic)
    hdr_byte = 0x30
    if qos == 1:
        hdr_byte = 0x32
        var_hdr += struct.pack("!H", packet_id)
    pkt = bytes([hdr_byte]) + _mqtt_enc_len(len(var_hdr) + len(payload)) + var_hdr + payload
    sock.sendall(pkt)
    if qos == 1:
        deadline = time.time() + timeout
        while time.time() < deadline:
            rem = max(0.2, deadline - time.time())
            ptype, flags, body = _mqtt_read_packet(sock, timeout=rem)
            if ptype is None:
                return b""
            if ptype == 4 and len(body) >= 2:
                return bytes([0x40, len(body)]) + body
            if ptype == 3:
                t, pl, in_qos, pid = _parse_mqtt_publish(flags, body)
                if in_qos == 1 and pid is not None:
                    sock.sendall(bytes([0x40, 0x02]) + struct.pack("!H", pid))
                if t is not None:
                    if inbound is not None:
                        inbound.append((t, pl))
                    if inbound_qos is not None:
                        inbound_qos.append((t, pl, in_qos))
        return b""
    return b""


def mqtt_recv_publishes(sock, wait_sec=2.0, stop_when=None, existing=None):
    msgs = list(existing) if existing else []
    deadline = time.time() + wait_sec
    while True:
        if stop_when is not None and stop_when(msgs):
            break
        rem = deadline - time.time()
        if rem <= 0:
            break
        ptype, flags, body = _mqtt_read_packet(sock, timeout=min(rem, 0.4))
        if ptype is None:
            continue
        if ptype == 3:
            t, pl, in_qos, pid = _parse_mqtt_publish(flags, body)
            if in_qos == 1 and pid is not None:
                sock.sendall(bytes([0x40, 0x02]) + struct.pack("!H", pid))
            if t is not None:
                msgs.append((t, pl))
    return msgs


def mqtt_recv_publishes_qos(sock, wait_sec=2.0, stop_when=None, existing=None):
    msgs = list(existing) if existing else []
    deadline = time.time() + wait_sec
    while True:
        if stop_when is not None and stop_when(msgs):
            break
        rem = deadline - time.time()
        if rem <= 0:
            break
        ptype, flags, body = _mqtt_read_packet(sock, timeout=min(rem, 0.4))
        if ptype is None:
            continue
        if ptype == 3:
            t, pl, in_qos, pid = _parse_mqtt_publish(flags, body)
            if in_qos == 1 and pid is not None:
                sock.sendall(bytes([0x40, 0x02]) + struct.pack("!H", pid))
            if t is not None:
                msgs.append((t, pl, in_qos))
    return msgs


def _extract_ack_events(msgs, expected_topic):
    ack_objs = []
    acked_ids = []
    for topic, payload in msgs:
        if topic != expected_topic:
            continue
        obj = json.loads(payload)
        ack_objs.append(obj)
        mids = obj.get("acked")
        if isinstance(mids, list) and mids:
            acked_ids.extend(str(m) for m in mids)
        elif obj.get("msg_id"):
            acked_ids.append(str(obj["msg_id"]))
    return ack_objs, acked_ids


def mqtt_ping(sock):
    sock.sendall(b"\xc0\x00")
    resp = _recv_exact(sock, 2)
    return resp == b"\xd0\x00"


def mqtt_disconnect(sock):
    try:
        sock.sendall(b"\xe0\x00")
    except Exception:
        pass
    try:
        sock.close()
    except Exception:
        pass


# ---------- Stage 4: Live TimescaleDB 2.18.2 Profile Verification ----------

def run_timescaledb_profile(app_image, tsdb_image, keep_on_fail=False):
    log("=== PROFILE 1: TimescaleDB 2.18.2 Hypertable, Compression & Retention ===")
    run_uid = secrets.token_hex(3)
    project = f"iot-conduit-test-tsdb-{run_uid}"
    net_name = f"iot-conduit-test-tsdb-{run_uid}-net"
    pg_container = f"iot-conduit-test-tsdb-{run_uid}-pg"
    hub_container = f"iot-conduit-test-tsdb-{run_uid}-hub"
    tsdb_admin_port, tsdb_http_port = alloc_free_ports(2)
    admin_url = f"http://127.0.0.1:{tsdb_admin_port}"
    http_url = f"http://127.0.0.1:{tsdb_http_port}"

    # Cryptographically random per-run runtime secrets (never hardcoded)
    pg_user = "iothub"
    pg_db = "iot_hub"
    pg_pass = secrets.token_hex(16)
    reader_user = "iot_reader"
    reader_pass = secrets.token_hex(16)
    master_key = secrets.token_hex(32)
    admin_pass = secrets.token_hex(16)
    admin_token = secrets.token_hex(24)
    readonly_token = secrets.token_hex(24)

    tmp_dir = tempfile.mkdtemp(prefix="iot-conduit-test-tsdb-")
    compose_path = os.path.join(tmp_dir, "docker-compose.yml")
    compose_yaml = f"""
services:
  timescaledb:
    image: {tsdb_image}
    container_name: {pg_container}
    environment:
      POSTGRES_DB: {pg_db}
      POSTGRES_USER: {pg_user}
      POSTGRES_PASSWORD: {pg_pass}
      TZ: Asia/Shanghai
    volumes:
      - tsdb_test_data:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "PGPASSWORD={pg_pass} psql -U {pg_user} -d {pg_db} -tAc 'SELECT 1' >/dev/null 2>&1"]
      interval: 3s
      timeout: 3s
      retries: 20
    networks:
      - default

  iot-hub:
    image: {app_image}
    container_name: {hub_container}
    ports:
      - "127.0.0.1:{tsdb_admin_port}:8088"
      - "127.0.0.1:{tsdb_http_port}:8090"
    environment:
      IOT_PG_DSN: postgres://{pg_user}:{pg_pass}@timescaledb:5432/{pg_db}?sslmode=disable
      IOT_PG_MAX_CONNS: "16"
      IOT_READONLY_PG_USER: {reader_user}
      IOT_STORAGE_MODE: decoupled
      IOT_TIMESCALE_ENABLED: "true"
      IOT_TIMESCALE_CHUNK_INTERVAL: "1 day"
      IOT_TIMESCALE_COMPRESS_AFTER: "1 day"
      IOT_TIMESCALE_RETENTION_DAYS: "30"
      IOT_CLUSTER_SYNC_ENABLED: "true"
      IOT_CLUSTER_INSTANCE_ID: tsdb-verify-1
      IOT_MQTT_MODE: embedded
      IOT_KMS_PROVIDER: local
      IOT_MASTER_KEY: {master_key}
      IOT_STRICT_REGISTRATION: "true"
      IOT_DEV_MODE: "false"
      IOT_ADMIN_USER: admin
      IOT_ADMIN_PASSWORD: {admin_pass}
      IOT_ADMIN_API_TOKEN: {admin_token}
      IOT_READONLY_API_TOKEN: {readonly_token}
      IOT_LOG_LEVEL: info
    depends_on:
      timescaledb:
        condition: service_healthy
    cap_drop:
      - ALL
    security_opt:
      - no-new-privileges:true
    read_only: true
    tmpfs:
      - /tmp
    networks:
      - default

volumes:
  tsdb_test_data:

networks:
  default:
    name: {net_name}
    driver: bridge
"""
    with open(compose_path, "w", encoding="utf-8") as f:
        f.write(compose_yaml.strip() + "\n")

    failed = False
    report = {"status": "RUNNING", "project": project, "tsdb_image": tsdb_image}
    admin_hdr = {"Authorization": f"Bearer {admin_token}"}
    ro_hdr = {"X-Readonly-Token": readonly_token}

    try:
        # Clean any stale project before starting
        run_cmd(["docker", "compose", "-p", project, "-f", compose_path, "down", "-v"], check=False)

        log("Starting isolated TimescaleDB 2.18.2 container...")
        run_cmd(["docker", "compose", "-p", project, "-f", compose_path, "up", "-d", "timescaledb"], timeout=120)
        wait_until(
            "timescaledb database ready",
            lambda: pg_exec(pg_container, pg_user, pg_pass, pg_db, "SELECT 1;", check=False)[0] == 0,
            timeout=60,
            interval=1.0,
        )

        # Provision restricted iot_reader role so EnsureReaderGrants / grantReaderInTx apply automatically
        log("Provisioning restricted iot_reader role in isolated TimescaleDB...")
        pg_exec(
            pg_container, pg_user, pg_pass, pg_db,
            f"CREATE ROLE {reader_user} WITH LOGIN PASSWORD '{reader_pass}' NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT; "
            f"REVOKE ALL ON SCHEMA public FROM {reader_user}; "
            f"GRANT USAGE ON SCHEMA public TO {reader_user};",
        )

        log("Starting isolated iot-hub against TimescaleDB 2.18.2...")
        run_cmd(["docker", "compose", "-p", project, "-f", compose_path, "up", "-d", "iot-hub"], timeout=120)
        wait_until(
            "tsdb iot-hub /api/v1/healthz",
            lambda: api_req(admin_url, "GET", "/api/v1/healthz", expected_statuses=(200, 503))[0] == 200,
            timeout=60,
            interval=1.0,
        )

        # 1. Verify /api/v1/admin/overview timescale fields
        _, ov, _ = api_req(admin_url, "GET", "/api/v1/admin/overview", headers=admin_hdr, expected_statuses=200)
        ts_info = ov.get("timescale") or {}
        assert ov.get("version") == "v2.2.1", f"expected v2.2.1, got {ov.get('version')}"
        assert ts_info.get("available") is True, f"expected timescale.available=true, got {ts_info}"
        assert ts_info.get("enabled") is True, f"expected timescale.enabled=true, got {ts_info}"
        assert ts_info.get("mode") == "true", f"expected timescale.mode=true, got {ts_info}"
        assert ts_info.get("version"), f"expected non-empty timescale.version, got {ts_info}"
        assert ts_info.get("chunk_interval") == "1 day", f"unexpected chunk_interval: {ts_info}"
        assert ts_info.get("compress_after") == "1 day", f"unexpected compress_after: {ts_info}"
        assert ts_info.get("retention_days") == 30, f"unexpected retention_days: {ts_info}"
        assert ts_info.get("license_notice"), f"expected license_notice in overview.timescale: {ts_info}"
        log(f"TSDB-1 PASS: overview reports TimescaleDB {ts_info['version']} enabled (chunk=1 day, compress=1 day, retention=30d)")
        report["tsdb_1_overview"] = {
            "version": ts_info["version"],
            "available": ts_info["available"],
            "enabled": ts_info["enabled"],
            "chunk_interval": ts_info["chunk_interval"],
            "compress_after": ts_info["compress_after"],
            "retention_days": ts_info["retention_days"],
            "has_license_notice": bool(ts_info.get("license_notice")),
        }

        # 2. Create product with local_pg_enabled=true, custom table_name, mixed-case column_name mapping
        run_id = str(int(time.time()))
        tbl_name = f"tsdb_custom_{run_id}"
        view_name = f"v_{tbl_name}"
        _, prod, _ = api_req(admin_url, "POST", "/api/v1/admin/products", {
            "name": f"TSDB Hypertable Test {run_id}",
            "default_codec": "http",
            "table_name": tbl_name,
            "local_pg_enabled": True,
            "properties": [
                {"identifier": "Dev_Temperature", "column_name": "temperature", "name": "Device Temperature", "data_type": "decimal", "unit": "C"},
                {"identifier": "MotorRPM", "column_name": "motor_rpm", "name": "Motor RPM", "data_type": "int", "unit": "rpm"},
                {"identifier": "Humidity", "column_name": "humidity", "name": "Humidity", "data_type": "decimal", "unit": "%"},
            ],
        }, headers=admin_hdr, expected_statuses=200)
        prod_id = prod["id"]
        assert prod["table_name"] == tbl_name, f"expected table_name={tbl_name}, got {prod}"

        # Verify hypertable & compression/retention jobs in timescaledb_information
        _, ht_out, _ = pg_exec(
            pg_container, pg_user, pg_pass, pg_db,
            f"SELECT hypertable_name || '|' || compression_enabled FROM timescaledb_information.hypertables WHERE hypertable_name='{tbl_name}';",
        )
        assert ht_out in (f"{tbl_name}|t", f"{tbl_name}|true"), f"expected compressed hypertable {tbl_name}|true, got {ht_out!r}"

        _, jobs_out, _ = pg_exec(
            pg_container, pg_user, pg_pass, pg_db,
            f"SELECT proc_name FROM timescaledb_information.jobs WHERE hypertable_name='{tbl_name}' ORDER BY proc_name;",
        )
        job_procs = [ln.strip() for ln in jobs_out.splitlines() if ln.strip()]
        assert "policy_compression" in job_procs, f"missing policy_compression job for {tbl_name}: {job_procs}"
        assert "policy_retention" in job_procs, f"missing policy_retention job for {tbl_name}: {job_procs}"
        log(f"TSDB-2 PASS: hypertable {tbl_name} created with compression_enabled=true and jobs={job_procs}")
        report["tsdb_2_hypertable_and_jobs"] = {
            "product_id": prod_id,
            "table_name": tbl_name,
            "compression_enabled": True,
            "jobs": job_procs,
        }

        # 3. Ingest backdated (3 days ago, 2 days ago) + live rows, compress chunks, query via Readonly API & iot_reader
        dev_id = f"tsdb-dev-{run_id}"
        _, dev_resp, _ = api_req(admin_url, "POST", "/api/v1/admin/devices", {
            "id": dev_id,
            "product_id": prod_id,
            "name": dev_id,
            "protocol": "http",
            "status": "active",
        }, headers=admin_hdr, expected_statuses=200)
        dev_secret = dev_resp["device_secret"]

        now_utc = datetime.datetime.now(datetime.timezone.utc)
        samples = [
            (now_utc - datetime.timedelta(days=3, hours=2), 21.5, 1100, 40.0, 10.1, "backdated-3d-1"),
            (now_utc - datetime.timedelta(days=3, hours=1), 22.5, 1200, 41.0, 10.2, "backdated-3d-2"),
            (now_utc - datetime.timedelta(days=2, hours=1), 23.5, 1300, 42.0, 10.3, "backdated-2d-1"),
            (now_utc - datetime.timedelta(minutes=5), 24.5, 1400, 43.0, 10.4, "live-1"),
            (now_utc, 25.5, 1500, 44.0, 10.5, "live-2"),
        ]
        for ts_dt, temp_v, rpm_v, hum_v, diag_v, tag in samples:
            api_req(http_url, "POST", "/api/v1/ingest", {
                "device_id": dev_id,
                "msg_id": f"tsdb-{tag}-{run_id}",
                "ts": int(ts_dt.timestamp() * 1000),
                "Dev_Temperature": temp_v,
                "MotorRPM": rpm_v,
                "Humidity": hum_v,
                "diag_score": diag_v,
            }, headers={"X-Device-Secret": dev_secret}, expected_statuses=200)

        wait_until(
            "5 rows persisted in hypertable",
            lambda: int(pg_exec(pg_container, pg_user, pg_pass, pg_db, f"SELECT COUNT(*) FROM {tbl_name};")[1]) == 5,
            timeout=15,
        )

        # Verify column_name mapping worked with zero extra JSONB duplication
        _, extra_chk, _ = pg_exec(
            pg_container, pg_user, pg_pass, pg_db,
            f"SELECT COUNT(*) FROM {tbl_name} WHERE temperature IS NOT NULL AND motor_rpm IS NOT NULL "
            f"AND NOT (extra ? 'Dev_Temperature') AND NOT (extra ? 'MotorRPM') AND (extra ? 'diag_score');",
        )
        assert int(extra_chk) == 5, f"expected all 5 rows mapped cleanly to columns without extra duplication, got {extra_chk}"

        # Compress all chunks
        _, chunks_before, _ = pg_exec(
            pg_container, pg_user, pg_pass, pg_db,
            f"SELECT COUNT(*) FROM show_chunks('{tbl_name}');",
        )
        assert int(chunks_before) >= 2, f"expected >=2 time chunks for 3d-spread data, got {chunks_before}"

        pg_exec(
            pg_container, pg_user, pg_pass, pg_db,
            f"SELECT compress_chunk(c) FROM show_chunks('{tbl_name}') c;",
        )
        _, comp_chunks_pg, _ = pg_exec(
            pg_container, pg_user, pg_pass, pg_db,
            f"SELECT COUNT(*) FROM timescaledb_information.chunks WHERE hypertable_name='{tbl_name}' AND is_compressed = TRUE;",
        )
        assert int(comp_chunks_pg) >= 1, f"expected >=1 compressed chunk in PG, got {comp_chunks_pg}"

        # Wait past overview 2s cache TTL and verify overview counts
        time.sleep(2.5)
        _, ov2, _ = api_req(admin_url, "GET", "/api/v1/admin/overview", headers=admin_hdr, expected_statuses=200)
        ts2 = ov2.get("timescale") or {}
        assert int(ts2.get("hypertables_count", 0)) >= 1, f"expected hypertables_count>=1, got {ts2}"
        assert int(ts2.get("compressed_chunks_count", 0)) >= int(comp_chunks_pg), f"expected compressed_chunks_count>={comp_chunks_pg}, got {ts2}"

        # Query compressed hypertable via Readonly HTTP API & iot_reader PG role
        _, ro_res, _ = api_req(admin_url, "GET", f"/api/v1/readonly/query?table={view_name}&limit=20", headers=ro_hdr, expected_statuses=200)
        assert ro_res.get("count") == 5, f"expected 5 rows from readonly API on compressed hypertable, got {ro_res}"

        _, reader_cnt, _ = pg_exec(pg_container, reader_user, reader_pass, pg_db, f"SELECT COUNT(*) FROM {view_name};")
        assert int(reader_cnt) == 5, f"expected iot_reader to read 5 rows from {view_name}, got {reader_cnt}"
        rc_sys, _, _ = pg_exec(pg_container, reader_user, reader_pass, pg_db, "SELECT COUNT(*) FROM sys_devices;", check=False)
        assert rc_sys != 0, "iot_reader should be denied SELECT on sys_devices"
        log(f"TSDB-3 PASS: {chunks_before} chunks created, {comp_chunks_pg} compressed (overview={ts2['compressed_chunks_count']}), Readonly API & iot_reader read all 5 rows")
        report["tsdb_3_compression_and_reads"] = {
            "chunks_total": int(chunks_before),
            "compressed_chunks_pg": int(comp_chunks_pg),
            "overview_hypertables_count": ts2["hypertables_count"],
            "overview_compressed_chunks_count": ts2["compressed_chunks_count"],
            "readonly_api_rows": ro_res["count"],
            "iot_reader_rows": int(reader_cnt),
            "iot_reader_sys_denied": True,
        }

        # 4. PromoteColumn (ALTER TABLE ADD COLUMN) on compressed hypertable + ingest into newly promoted column
        _, prom_resp, _ = api_req(admin_url, "POST", f"/api/v1/admin/products/{prod_id}/promote-column", {
            "column_name": "diag_score",
            "column_type": "DOUBLE PRECISION",
            "unit": "pts",
        }, headers=admin_hdr, expected_statuses=200)
        fixed_names = [c["name"] for c in (prom_resp.get("fixed_columns") or [])]
        assert "diag_score" in fixed_names, f"diag_score not in fixed_columns after promote: {fixed_names}"

        api_req(http_url, "POST", "/api/v1/ingest", {
            "device_id": dev_id,
            "msg_id": f"tsdb-post-promote-{run_id}",
            "ts": int((now_utc + datetime.timedelta(seconds=5)).timestamp() * 1000),
            "Dev_Temperature": 29.8,
            "MotorRPM": 1900,
            "Humidity": 50.0,
            "diag_score": 99.5,
        }, headers={"X-Device-Secret": dev_secret}, expected_statuses=200)

        wait_until(
            "6th row written to promoted diag_score column",
            lambda: int(pg_exec(pg_container, pg_user, pg_pass, pg_db, f"SELECT COUNT(*) FROM {tbl_name} WHERE diag_score = 99.5;")[1]) == 1,
            timeout=15,
        )
        _, ro_after, _ = api_req(admin_url, "GET", f"/api/v1/readonly/query?table={view_name}&limit=20", headers=ro_hdr, expected_statuses=200)
        assert ro_after.get("count") == 6, f"expected 6 rows after promote-column ingest, got {ro_after}"
        diag_vals = [r.get("diag_score") for r in (ro_after.get("items") or []) if r.get("diag_score") is not None]
        assert 99.5 in diag_vals, f"expected 99.5 in promoted diag_score column via readonly API, got {ro_after}"
        _, reader_after, _ = pg_exec(pg_container, reader_user, reader_pass, pg_db, f"SELECT COUNT(*) FROM {view_name};")
        assert int(reader_after) == 6, f"expected iot_reader to read 6 rows after view recreate, got {reader_after}"

        log("TSDB-4 PASS: PromoteColumn (ALTER TABLE ADD COLUMN) on compressed hypertable + new ingest + iot_reader view re-grant verified")
        report["tsdb_4_promote_on_compressed"] = {
            "promoted_column": "diag_score",
            "post_promote_rows": 6,
            "promoted_value_verified": 99.5,
            "iot_reader_regranted": True,
        }

        # 5. Verify backup.sh + restore.sh into verification DB (iot_hub_tsdb_restore_test)
        script_dir = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "deploy", "scripts"))
        backup_sh = os.path.join(script_dir, "backup.sh")
        restore_sh = os.path.join(script_dir, "restore.sh")
        tsdb_env_path = os.path.join(tmp_dir, ".env")
        with open(tsdb_env_path, "w", encoding="utf-8", newline="\n") as ef:
            ef.write(
                f"PG_USER={pg_user}\n"
                f"PG_DB={pg_db}\n"
                f"PG_PASSWORD={pg_pass}\n"
                f"IOT_READONLY_PG_USER={reader_user}\n"
                f"IOT_READONLY_PG_PASSWORD={reader_pass}\n"
            )
        backup_file = os.path.join(tmp_dir, "tsdb_backup.sql.gz")
        restore_db = "iot_hub_tsdb_restore_test"
        script_env = {
            "ENV_FILE": tsdb_env_path,
            "PG_CONTAINER": pg_container,
            "BACKUP_DIR": tmp_dir,
        }
        run_cmd(["bash", backup_sh, backup_file], timeout=90, env=script_env)
        assert os.path.exists(backup_file) and os.path.getsize(backup_file) > 512, f"missing/empty TSDB backup: {backup_file}"
        with gzip.open(backup_file, "rt", encoding="utf-8", errors="replace") as gf:
            head_lines = "".join(gf.readline() for _ in range(20))
        assert "# IOT_HUB_TIMESCALE=1" in head_lines, f"expected # IOT_HUB_TIMESCALE=1 marker in TSDB backup, got {head_lines[:200]!r}"

        try:
            run_cmd(["bash", restore_sh, backup_file, restore_db], timeout=120, env=script_env)
            _, orig_cnt, _ = pg_exec(pg_container, pg_user, pg_pass, pg_db, f"SELECT COUNT(*) FROM {tbl_name};")
            _, rest_cnt, _ = pg_exec(pg_container, pg_user, pg_pass, restore_db, f"SELECT COUNT(*) FROM {tbl_name};")
            assert int(rest_cnt) == int(orig_cnt) == 6, f"TSDB restore row count mismatch: orig={orig_cnt}, restored={rest_cnt}"

            _, rest_diag_cnt, _ = pg_exec(pg_container, pg_user, pg_pass, restore_db, f"SELECT COUNT(*) FROM {tbl_name} WHERE diag_score = 99.5;")
            assert int(rest_diag_cnt) == 1, f"expected promoted diag_score=99.5 in {restore_db}, got {rest_diag_cnt}"

            _, priv_devices, _ = pg_exec(pg_container, pg_user, pg_pass, restore_db, f"SELECT has_table_privilege('{reader_user}', 'sys_devices', 'SELECT');")
            assert priv_devices == "f", f"expected {reader_user} revoked on sys_devices in {restore_db}, got {priv_devices!r}"

            _, priv_meta, _ = pg_exec(pg_container, pg_user, pg_pass, restore_db, f"SELECT has_table_privilege('{reader_user}', 'sys_runtime_meta', 'SELECT');")
            assert priv_meta == "f", f"expected {reader_user} revoked on sys_runtime_meta in {restore_db}, got {priv_meta!r}"

            _, reader_rest_cnt, _ = pg_exec(pg_container, reader_user, reader_pass, restore_db, f"SELECT COUNT(*) FROM {view_name};")
            assert int(reader_rest_cnt) == 6, f"expected {reader_user} to read 6 rows from {view_name} in {restore_db}, got {reader_rest_cnt}"
        finally:
            pg_exec(pg_container, pg_user, pg_pass, pg_db, f"DROP DATABASE IF EXISTS {restore_db} WITH (FORCE);", check=False)

        log(f"TSDB-5 PASS: backup.sh & restore.sh verified in {restore_db} (rows=6, sys_devices & sys_runtime_meta revoked for {reader_user})")
        report["tsdb_5_backup_restore"] = {
            "restore_db": restore_db,
            "row_count_parity": 6,
            "iot_reader_sys_devices_revoked": True,
            "iot_reader_sys_runtime_meta_revoked": True,
        }

        # 6. TSDB-6: Actual retention chunk drop via policy_retention run_job()
        expired_ts = now_utc - datetime.timedelta(days=45)
        api_req(http_url, "POST", "/api/v1/ingest", {
            "device_id": dev_id,
            "msg_id": f"tsdb-expired-45d-{run_id}",
            "ts": int(expired_ts.timestamp() * 1000),
            "Dev_Temperature": 11.1,
            "MotorRPM": 900,
            "Humidity": 30.0,
            "diag_score": 1.5,
        }, headers={"X-Device-Secret": dev_secret}, expected_statuses=200)

        wait_until(
            "backdated 45d row persisted before retention drop",
            lambda: int(pg_exec(pg_container, pg_user, pg_pass, pg_db, f"SELECT COUNT(*) FROM {tbl_name} WHERE device_ts < NOW() - INTERVAL '40 days';")[1]) == 1,
            timeout=15,
        )
        _, total_before_drop, _ = pg_exec(pg_container, pg_user, pg_pass, pg_db, f"SELECT COUNT(*) FROM {tbl_name};")
        assert int(total_before_drop) == 7, f"expected 7 rows before retention drop, got {total_before_drop}"

        _, ret_job_raw, _ = pg_exec(
            pg_container, pg_user, pg_pass, pg_db,
            f"SELECT job_id FROM timescaledb_information.jobs WHERE hypertable_name='{tbl_name}' AND proc_name='policy_retention' LIMIT 1;",
        )
        ret_job_id = int(ret_job_raw.strip())
        assert ret_job_id > 0, f"expected valid policy_retention job_id, got {ret_job_raw!r}"

        pg_exec(pg_container, pg_user, pg_pass, pg_db, f"CALL run_job({ret_job_id});")

        _, expired_after_drop, _ = pg_exec(
            pg_container, pg_user, pg_pass, pg_db,
            f"SELECT COUNT(*) FROM {tbl_name} WHERE device_ts < NOW() - INTERVAL '40 days';",
        )
        _, surviving_after_drop, _ = pg_exec(
            pg_container, pg_user, pg_pass, pg_db,
            f"SELECT COUNT(*) FROM {tbl_name};",
        )
        assert int(expired_after_drop) == 0, f"expected expired 45d row dropped by policy_retention job {ret_job_id}, got {expired_after_drop}"
        assert int(surviving_after_drop) == 6, f"expected 6 recent rows to survive retention drop, got {surviving_after_drop}"

        log(f"TSDB-6 PASS: policy_retention job {ret_job_id} dropped expired 45d chunk (expired=0, surviving=6)")
        report["tsdb_6_retention_drop"] = {
            "job_id": ret_job_id,
            "expired_rows_before": 1,
            "expired_rows_after": 0,
            "surviving_rows": int(surviving_after_drop),
        }
        report["status"] = "ALL_PASS"
        return report
    except Exception:
        failed = True
        log("--- Diagnostics: TimescaleDB iot-hub logs ---")
        _, hub_logs, _ = run_cmd(["docker", "logs", "--tail", "80", hub_container], check=False)
        print(hub_logs, flush=True)
        raise
    finally:
        try:
            wh_server.shutdown()
            wh_server.server_close()
        except Exception:
            pass
        if not (failed and keep_on_fail):
            log(f"Cleaning up transient TimescaleDB stack ({project})...")
            run_cmd(["docker", "compose", "-p", project, "-f", compose_path, "down", "-v"], check=False, timeout=90)
            shutil.rmtree(tmp_dir, ignore_errors=True)
        else:
            log(f"Keeping failed stack {project} in {tmp_dir} (--keep-on-fail)")


# ---------- Stage 5: Live 2-Replica + MIT NanoMQ 0.22.8 + PG LISTEN/NOTIFY Cluster ----------

def _expected_dedup_key(device_id, ts_ms, msg_id):
    raw = f"{device_id}|{ts_ms}|{msg_id}".encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def _fetch_cluster_spool(hub1_admin, hub2_admin, admin_hdr, include_hub2=True):
    out = {}
    targets = [("hub1", hub1_admin)]
    if include_hub2:
        targets.append(("hub2", hub2_admin))
    for name, base_url in targets:
        st, ov, _ = api_req(
            base_url,
            "GET",
            "/api/v1/admin/overview?fresh=1",
            headers=admin_hdr,
            expected_statuses=200,
            timeout=15,
        )
        if st == 200:
            out[name] = ((ov.get("cluster") or {}).get("spool") or {})
    return out


def _wait_hub_subscribed(container, since_ts=None, timeout=30):
    def _chk():
        cmd = ["docker", "logs"]
        if since_ts:
            cmd.extend(["--since", since_ts])
        cmd.append(container)
        _, out, err = run_cmd(cmd, check=False)
        logs = out + "\n" + err
        return "external mqtt subscribed" in logs and "$share/iot-hub/#" in logs

    wait_until(f"{container} subscribed to $share/iot-hub/#", _chk, timeout=timeout, interval=0.5)


def _parse_wal_entries(spool_dir):
    entries = []
    if not os.path.isdir(spool_dir):
        return entries
    for name in sorted(os.listdir(spool_dir)):
        if not name.endswith(".wal"):
            continue
        path = os.path.join(spool_dir, name)
        if not os.path.isfile(path):
            continue
        with open(path, "r", encoding="utf-8", errors="replace") as f:
            for line in f:
                s = line.strip()
                if not s:
                    continue
                obj = json.loads(s)
                entries.append((name, obj.get("msg_id", ""), obj.get("dedup_key", ""), obj))
    return entries


def _write_cl5c_wal_segment(spool_dir, payload_rows, big_int_val=9007199254740993):
    seg_name = f"seg-{time.time_ns()}-999999.wal"
    seg_path = os.path.join(spool_dir, seg_name)
    lines = []
    for raw_json in payload_rows:
        ev = json.loads(raw_json)
        fields = ev.get("fields")
        if not isinstance(fields, dict):
            fields = {}
        fields["big_int"] = big_int_val
        ev["fields"] = fields
        lines.append(json.dumps(ev, separators=(",", ":"), ensure_ascii=False))
    with open(seg_path, "w", encoding="utf-8", newline="\n") as f:
        f.write("\n".join(lines) + "\n")
    os.chmod(seg_path, 0o666)
    return seg_path


def _reconcile_cl5_messages(pg_container, pg_user, pg_pass, pg_db, spool_tbl, sink_id, device_id, expected_msgs, label):
    """Verify every expected msg_id exists exactly once (0 loss, 0 dupes) in BOTH PG wide table and sys_outbox."""
    expected_by_mid = {mid: _expected_dedup_key(device_id, ts_ms, mid) for mid, ts_ms, _, _ in expected_msgs}

    _, pg_raw, _ = pg_exec(
        pg_container,
        pg_user,
        pg_pass,
        pg_db,
        f"SELECT dedup_key || '|' || COALESCE(extra->>'msg_ref', '') || '|' || COUNT(*) "
        f"FROM {spool_tbl} WHERE device_id='{device_id}' GROUP BY dedup_key, COALESCE(extra->>'msg_ref', '');",
    )
    pg_counts = {}
    pg_total = 0
    for ln in pg_raw.splitlines():
        ln = ln.strip()
        if not ln:
            continue
        dk, mref, cnt_s = ln.split("|", 2)
        cnt = int(cnt_s)
        pg_total += cnt
        pg_counts[(dk, mref)] = pg_counts.get((dk, mref), 0) + cnt

    if pg_total != len(expected_msgs):
        return False, f"{label} PG wide table total={pg_total}, want {len(expected_msgs)}"
    for mid, dk in expected_by_mid.items():
        if pg_counts.get((dk, mid), 0) != 1:
            return False, f"{label} PG wide table missing/dup for msg_id={mid} dk={dk}: count={pg_counts.get((dk, mid), 0)}"

    _, ob_raw, _ = pg_exec(
        pg_container,
        pg_user,
        pg_pass,
        pg_db,
        f"SELECT COALESCE(payload->>'msg_id', '') || '|' || dedup_key || '|' || COUNT(*) "
        f"FROM sys_outbox WHERE sink_id='{sink_id}' AND device_id='{device_id}' "
        f"GROUP BY COALESCE(payload->>'msg_id', ''), dedup_key;",
    )
    ob_counts = {}
    ob_total = 0
    for ln in ob_raw.splitlines():
        ln = ln.strip()
        if not ln:
            continue
        mid, dk, cnt_s = ln.split("|", 2)
        cnt = int(cnt_s)
        ob_total += cnt
        ob_counts[(mid, dk)] = ob_counts.get((mid, dk), 0) + cnt

    if ob_total != len(expected_msgs):
        return False, f"{label} sys_outbox total={ob_total}, want {len(expected_msgs)}"
    for mid, dk in expected_by_mid.items():
        if ob_counts.get((mid, dk), 0) != 1:
            return False, f"{label} sys_outbox missing/dup for msg_id={mid} dk={dk}: count={ob_counts.get((mid, dk), 0)}"

    return True, "ok"


def run_cluster_profile(
    app_image,
    pg_image,
    nanomq_image,
    nanomq_conf_template,
    keep_on_fail=False,
    burst_devices=20,
    burst_per_dev=100,
):
    log("=== PROFILE 2: 2-Replica Multi-Instance + MIT NanoMQ 0.22.8 ($share) + PG LISTEN/NOTIFY ===")
    run_uid = secrets.token_hex(3)
    project = f"iot-conduit-test-cluster-{run_uid}"
    net_name = f"iot-conduit-test-cluster-{run_uid}-net"
    pg_container = f"iot-conduit-test-cluster-{run_uid}-pg"
    nmq_container = f"iot-conduit-test-cluster-{run_uid}-nanomq"
    hub1_container = f"iot-conduit-test-cluster-{run_uid}-hub1"
    hub2_container = f"iot-conduit-test-cluster-{run_uid}-hub2"

    (
        nmq_port,
        nmq_api_port,
        hub1_admin_port,
        hub1_http_port,
        hub2_admin_port,
        hub2_http_port,
        wh_port,
    ) = alloc_free_ports(7)
    hub1_admin = f"http://127.0.0.1:{hub1_admin_port}"
    hub1_http = f"http://127.0.0.1:{hub1_http_port}"
    hub2_admin = f"http://127.0.0.1:{hub2_admin_port}"
    hub2_http = f"http://127.0.0.1:{hub2_http_port}"
    nmq_host = "127.0.0.1"
    nmq_api_url = f"http://127.0.0.1:{nmq_api_port}"

    # Cryptographically random per-run runtime secrets (never hardcoded)
    pg_user = "iothub"
    pg_db = "iot_hub"
    pg_pass = secrets.token_hex(16)
    master_key = secrets.token_hex(32)
    admin_pass = secrets.token_hex(16)
    admin_token = secrets.token_hex(24)
    readonly_token = secrets.token_hex(24)
    webhook_secret = secrets.token_hex(24)
    nmq_api_pass = secrets.token_hex(16)
    ingest_user = "iothub_ingest"
    ingest_pass = secrets.token_hex(20)

    tmp_dir = tempfile.mkdtemp(prefix="iot-conduit-test-cluster-")
    hub1_spool_dir = os.path.join(tmp_dir, "hub1-spool")
    hub1_ro_spool_dir = os.path.join(tmp_dir, "hub1-spool-ro")
    hub2_spool_dir = os.path.join(tmp_dir, "hub2-spool")
    os.makedirs(hub1_spool_dir, exist_ok=True)
    os.makedirs(hub1_ro_spool_dir, exist_ok=True)
    os.makedirs(hub2_spool_dir, exist_ok=True)
    os.chmod(hub1_spool_dir, 0o777)
    os.chmod(hub1_ro_spool_dir, 0o777)
    os.chmod(hub2_spool_dir, 0o777)
    nmq_conf_path = os.path.join(tmp_dir, "nanomq.conf")
    compose_path = os.path.join(tmp_dir, "docker-compose.yml")

    wh_lock = threading.Lock()
    wh_records = []

    class _ClusterWebhookHandler(http.server.BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):
            pass

        def _reply_json(self, code, obj):
            raw = json.dumps(obj).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self):
            if self.path == "/healthz":
                self._reply_json(200, {"status": "ok"})
            else:
                self._reply_json(404, {"error": "not found"})

        def do_HEAD(self):
            self.send_response(200)
            self.end_headers()

        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0"))
            raw_bytes = self.rfile.read(length) if length > 0 else b""
            raw_text = raw_bytes.decode("utf-8", errors="replace")
            with wh_lock:
                wh_records.append({
                    "path": self.path,
                    "raw": raw_text,
                    "idem": self.headers.get("X-Idempotency-Key", ""),
                })
            self._reply_json(200, {"ok": True})

    wh_server = http.server.ThreadingHTTPServer(("0.0.0.0", wh_port), _ClusterWebhookHandler)
    wh_thread = threading.Thread(target=wh_server.serve_forever, daemon=True)
    wh_thread.start()

    with open(nanomq_conf_template, "r", encoding="utf-8") as f:
        conf_text = f.read()
    conf_text = conf_text.replace("change_me_broker_webhook_secret", webhook_secret)
    conf_text = conf_text.replace("change_me_nanomq_api_password", nmq_api_pass)
    # Point auth/acl callbacks to iot-hub-1 service alias (or iot-hub alias on cluster network)
    with open(nmq_conf_path, "w", encoding="utf-8", newline="\n") as f:
        f.write(conf_text)

    shared_env = f"""
      IOT_PG_DSN: postgres://{pg_user}:{pg_pass}@postgres:5432/{pg_db}?sslmode=disable
      IOT_PG_MAX_CONNS: "16"
      IOT_STORAGE_MODE: decoupled
      IOT_TIMESCALE_ENABLED: auto
      IOT_CLUSTER_SYNC_ENABLED: "true"
      IOT_MQTT_MODE: external
      IOT_MQTT_EXTERNAL_BROKER: tcp://nanomq:1883
      IOT_MQTT_EXTERNAL_GROUP: iot-hub
      IOT_MQTT_EXTERNAL_USER: {ingest_user}
      IOT_MQTT_EXTERNAL_PASSWORD: {ingest_pass}
      IOT_MQTT_BROKER_WEBHOOK_SECRET: {webhook_secret}
      IOT_MQTT_EXTERNAL_API_URL: http://nanomq:8081
      IOT_MQTT_EXTERNAL_API_USER: admin
      IOT_MQTT_EXTERNAL_API_PASSWORD: {nmq_api_pass}
      IOT_MQTT_EXTERNAL_CLEAN_SESSION: "true"
      IOT_MQTT_EXTERNAL_SPOOL_ALWAYS_PRODUCTS: ""
      IOT_MQTT_EXTERNAL_SPOOL_MAX_BYTES: "67108864"
      IOT_MQTT_EXTERNAL_SPOOL_GROUP_MAX: "64"
      IOT_ALLOW_LOOPBACK_SINKS: "true"
      IOT_KMS_PROVIDER: local
      IOT_MASTER_KEY: {master_key}
      IOT_STRICT_REGISTRATION: "true"
      IOT_DEV_MODE: "false"
      IOT_ADMIN_USER: admin
      IOT_ADMIN_PASSWORD: {admin_pass}
      IOT_ADMIN_API_TOKEN: {admin_token}
      IOT_READONLY_API_TOKEN: {readonly_token}
      IOT_LOG_LEVEL: info
"""

    compose_yaml = f"""
services:
  postgres:
    image: {pg_image}
    container_name: {pg_container}
    environment:
      POSTGRES_DB: {pg_db}
      POSTGRES_USER: {pg_user}
      POSTGRES_PASSWORD: {pg_pass}
      TZ: Asia/Shanghai
    volumes:
      - cluster_pg_data:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "PGPASSWORD={pg_pass} psql -U {pg_user} -d {pg_db} -tAc 'SELECT 1' >/dev/null 2>&1"]
      interval: 3s
      timeout: 3s
      retries: 20
    networks:
      - default

  nanomq:
    image: {nanomq_image}
    container_name: {nmq_container}
    ports:
      - "127.0.0.1:{nmq_port}:1883"
      - "127.0.0.1:{nmq_api_port}:8081"
    command:
      - sh
      - -c
      - 'if [ "$$CL_NMQ_PIN_IP" = "true" ]; then HUB_IP=$$(getent hosts iot-hub | awk "NR==1{{print \\$$1}}"); else HUB_IP=""; fi; if [ -n "$$HUB_IP" ]; then sed "s|http://iot-hub:8088|http://$${{HUB_IP}}:8088|g" /etc/nanomq.conf > /tmp/nanomq.conf; else cp /etc/nanomq.conf /tmp/nanomq.conf; fi; exec nanomq start --conf /tmp/nanomq.conf'
    depends_on:
      iot-hub:
        condition: service_healthy
    environment:
      CL_NMQ_PIN_IP: "${{CL_NMQ_PIN_IP:-false}}"
      NANOMQ_HTTP_SERVER_PORT: "8081"
      NANOMQ_HTTP_SERVER_USERNAME: admin
      NANOMQ_HTTP_SERVER_PASSWORD: {nmq_api_pass}
    volumes:
      - {nmq_conf_path}:/etc/nanomq.conf:ro
    healthcheck:
      test: ["CMD-SHELL", "grep -q ':075B ' /proc/net/tcp /proc/net/tcp6 2>/dev/null || nc -z 127.0.0.1 1883"]
      interval: 3s
      timeout: 3s
      retries: 20
    networks:
      - default

  iot-hub:
    image: {app_image}
    container_name: {hub1_container}
    ports:
      - "127.0.0.1:{hub1_admin_port}:8088"
      - "127.0.0.1:{hub1_http_port}:8090"
    extra_hosts:
      - "host.docker.internal:host-gateway"
    environment:
      IOT_CLUSTER_INSTANCE_ID: iot-hub-1
      IOT_MQTT_EXTERNAL_SPOOL_DIR: "${{CL_HUB1_SPOOL_DIR:-/app/spool}}"
      IOT_MQTT_EXTERNAL_SPOOL_MODE: "${{CL_HUB1_SPOOL_MODE:-failover}}"
      IOT_MQTT_EXTERNAL_SPOOL_MAX_EVENTS: "${{CL_HUB1_SPOOL_MAX_EVENTS:-100000}}"
      IOT_MQTT_EXTERNAL_SPOOL_MIN_FREE_BYTES: "${{CL_HUB1_MIN_FREE_BYTES-0}}"
{shared_env}
    volumes:
      - {hub1_spool_dir}:/app/spool
      - {hub1_ro_spool_dir}:/app/spool_ro:ro
    depends_on:
      postgres:
        condition: service_healthy
    healthcheck:
      test: ["CMD", "/app/iot-hub", "--healthcheck"]
      interval: 2s
      timeout: 3s
      retries: 20
    cap_drop:
      - ALL
    security_opt:
      - no-new-privileges:true
    read_only: true
    tmpfs:
      - /tmp
      - /app/spool_tmpfs:size=4m,mode=1777
    networks:
      - default

  iot-hub-2:
    image: {app_image}
    container_name: {hub2_container}
    ports:
      - "127.0.0.1:{hub2_admin_port}:8088"
      - "127.0.0.1:{hub2_http_port}:8090"
    extra_hosts:
      - "host.docker.internal:host-gateway"
    environment:
      IOT_CLUSTER_INSTANCE_ID: iot-hub-2
      IOT_MQTT_EXTERNAL_SPOOL_DIR: /app/spool
      IOT_MQTT_EXTERNAL_SPOOL_MODE: failover
      IOT_MQTT_EXTERNAL_SPOOL_MAX_EVENTS: "100000"
      IOT_MQTT_EXTERNAL_SPOOL_MIN_FREE_BYTES: "0"
{shared_env}
    volumes:
      - {hub2_spool_dir}:/app/spool
    depends_on:
      postgres:
        condition: service_healthy
      nanomq:
        condition: service_healthy
    cap_drop:
      - ALL
    security_opt:
      - no-new-privileges:true
    read_only: true
    tmpfs:
      - /tmp
    networks:
      - default

volumes:
  cluster_pg_data:

networks:
  default:
    name: {net_name}
    driver: bridge
"""
    with open(compose_path, "w", encoding="utf-8") as f:
        f.write(compose_yaml.strip() + "\n")

    failed = False
    report = {"status": "RUNNING", "project": project, "nanomq_image": nanomq_image}
    admin_hdr = {"Authorization": f"Bearer {admin_token}"}

    try:
        run_cmd(["docker", "compose", "-p", project, "-f", compose_path, "down", "-v"], check=False)

        log("Starting isolated 2-replica cluster (postgres + nanomq + iot-hub-1 + iot-hub-2)...")
        run_cmd(["docker", "compose", "-p", project, "-f", compose_path, "up", "-d"], timeout=120)

        wait_until(
            "iot-hub-1 healthz",
            lambda: api_req(hub1_admin, "GET", "/api/v1/healthz", expected_statuses=(200, 503))[0] == 200,
            timeout=60,
            interval=1.0,
        )
        wait_until(
            "iot-hub-2 healthz",
            lambda: api_req(hub2_admin, "GET", "/api/v1/healthz", expected_statuses=(200, 503))[0] == 200,
            timeout=60,
            interval=1.0,
        )

        # 1. Verify BOTH iot-hub-1 and iot-hub-2 subscribed to $share/iot-hub/# via NanoMQ HTTP Auth & ACL
        def both_subscribed():
            _, l1, e1 = run_cmd(["docker", "logs", hub1_container], check=False)
            _, l2, e2 = run_cmd(["docker", "logs", hub2_container], check=False)
            s1 = l1 + "\n" + e1
            s2 = l2 + "\n" + e2
            return ("external mqtt subscribed" in s1 and "$share/iot-hub/#" in s1
                    and "external mqtt subscribed" in s2 and "$share/iot-hub/#" in s2)

        wait_until("both replicas subscribed to $share/iot-hub/# on NanoMQ", both_subscribed, timeout=30, interval=1.0)
        log("CL-1 PASS: both iot-hub-1 & iot-hub-2 connected and subscribed to $share/iot-hub/# via NanoMQ HTTP Auth/ACL")
        report["cl_1_shared_subscribe"] = {"hub1_subscribed": True, "hub2_subscribed": True, "topic": "$share/iot-hub/#"}

        # 2. Fail-closed checks: missing/wrong X-Broker-Secret -> 401; wrong device secret denied; $SYS/# sub & cross-device pub denied
        for base in (hub1_admin, hub2_admin):
            api_req(base, "POST", "/api/v1/broker/auth", {"clientid": "x", "username": "x", "password": "y"}, expected_statuses=401)
            api_req(base, "POST", "/api/v1/broker/auth", {"clientid": "x", "username": "x", "password": "y"},
                    headers={"X-Broker-Secret": "wrong-secret"}, expected_statuses=401)
            api_req(base, "POST", "/api/v1/broker/acl", {"clientid": "x", "username": "x", "access": "1", "topic": "$SYS/#"},
                    headers={"X-Broker-Secret": "wrong-secret"}, expected_statuses=401)

        run_id = str(int(time.time()))
        tbl_name = f"cl_mqtt_{run_id}"
        _, prod, _ = api_req(hub1_admin, "POST", "/api/v1/admin/products", {
            "name": f"Cluster MQTT Product {run_id}",
            "default_codec": "mqtt_std",
            "table_name": tbl_name,
            "local_pg_enabled": True,
            "properties": [
                {"identifier": "temp", "name": "Temperature", "data_type": "decimal", "unit": "C"},
                {"identifier": "seq", "name": "Sequence", "data_type": "int"},
            ],
        }, headers=admin_hdr, expected_statuses=200)
        prod_id = prod["id"]

        devices = []
        for idx in range(4):
            did = f"cl-dev-{idx}-{run_id}"
            _, dresp, _ = api_req(hub1_admin, "POST", "/api/v1/admin/devices", {
                "id": did,
                "product_id": prod_id,
                "name": did,
                "protocol": "mqtt_std",
                "status": "active",
            }, headers=admin_hdr, expected_statuses=200)
            devices.append((did, dresp["device_secret"]))

        # Wait briefly for hub-2 cache_reload so both replicas know the devices
        time.sleep(1.0)

        # Wrong device secret rejected by NanoMQ
        bad_sock, bad_rc = mqtt_connect(nmq_host, nmq_port, devices[0][0], devices[0][0], "definitely-wrong-secret")
        if bad_sock is not None:
            mqtt_disconnect(bad_sock)
        assert bad_rc is None or bad_rc != 0, f"expected NanoMQ to reject wrong device secret, got CONNACK rc={bad_rc}"

        # Valid device connects; test $SYS/# subscribe denial & cross-device publish denial
        _, ov_acl_before, _ = api_req(hub1_admin, "GET", "/api/v1/admin/overview", headers=admin_hdr, expected_statuses=200)
        acl_denied_before = int((ov_acl_before.get("stats") or {}).get("acl_denied", 0))

        acl_sock, acl_rc = mqtt_connect(nmq_host, nmq_port, devices[0][0], devices[0][0], devices[0][1])
        assert acl_rc == 0 and acl_sock is not None, f"expected valid device CONNACK=0, got rc={acl_rc}"
        sub_rc = mqtt_subscribe(acl_sock, "$SYS/#", qos=1, packet_id=1)
        mqtt_disconnect(acl_sock)
        assert sub_rc is None or sub_rc >= 0x80, f"expected $SYS/# subscribe denied (None or >=0x80, e.g. 0x80/0x87), got {sub_rc!r}"
        time.sleep(0.1)

        # Reconnect fresh socket for each cross-device / allow-list spoof publish test
        # (NanoMQ deny_action=disconnect closes the connection on each denied publish)
        spoof_cases = [
            ("devices_other", f"devices/{devices[1][0]}/telemetry", {"msg_id": f"spoof-std-{run_id}", "temp": 99.9}),
            ("iot_v1_other", f"iot/v1/devices/{devices[1][0]}/telemetry", {"msg_id": f"spoof-iotv1-{run_id}", "temp": 99.8}),
            ("tb_me_spoof", "v1/devices/me/telemetry", {"device_id": devices[1][0], "msg_id": f"spoof-tb-{run_id}", "temp": 99.7}),
            ("arbitrary_custom", "custom/spoof", {"device_id": devices[1][0], "msg_id": f"spoof-custom-{run_id}", "temp": 99.6}),
        ]
        spoof_acks = {}
        for idx, (case_name, spoof_topic, spoof_payload) in enumerate(spoof_cases):
            spoof_cid = f"{devices[0][0]}-spoof-{idx}"
            acl_sock_s, acl_rc_s = mqtt_connect(nmq_host, nmq_port, spoof_cid, devices[0][0], devices[0][1])
            assert acl_rc_s == 0 and acl_sock_s is not None, f"expected reconnect CONNACK=0 for {case_name}, got rc={acl_rc_s}"
            ack_s = b""
            try:
                ack_s = mqtt_publish(acl_sock_s, spoof_topic, json.dumps(spoof_payload), qos=1, packet_id=2)
            except (ConnectionResetError, BrokenPipeError, OSError):
                ack_s = b""
            finally:
                mqtt_disconnect(acl_sock_s)
            # MQTT 3.1.1 PUBACK has no reason code; NanoMQ 0.22.8 may send PUBACK while
            # rejecting publish ACL (HTTP 403) and dropping delivery / disconnecting.
            spoof_acks[case_name] = ack_s.hex() if ack_s else "disconnected"

        time.sleep(1.5)
        _, spoof_cnt, _ = pg_exec(pg_container, pg_user, pg_pass, pg_db, f"SELECT COUNT(*) FROM {tbl_name} WHERE device_id='{devices[1][0]}';")
        assert int(spoof_cnt) == 0, f"cross-device spoofed publishes must NOT land in PG, got {spoof_cnt} rows (acks={spoof_acks})"

        time.sleep(2.2)
        _, ov_acl_after, _ = api_req(hub1_admin, "GET", "/api/v1/admin/overview", headers=admin_hdr, expected_statuses=200)
        acl_denied_after = int((ov_acl_after.get("stats") or {}).get("acl_denied", 0))
        expected_acl_min = acl_denied_before + 1 + len(spoof_cases)
        assert acl_denied_after >= expected_acl_min, f"expected acl_denied >= {expected_acl_min}, got {acl_denied_after}"
        log(
            f"CL-2 PASS: fail-closed webhook 401, wrong secret rejected (rc={bad_rc}), $SYS/# sub denied (rc={sub_rc}), "
            f"all {len(spoof_cases)} spoof publishes denied (0 PG rows, acl_denied {acl_denied_before}->{acl_denied_after})"
        )
        report["cl_2_fail_closed_security"] = {
            "webhook_missing_wrong_401": True,
            "wrong_secret_rc": bad_rc,
            "sys_sub_denied_rc": sub_rc,
            "spoof_cases_denied": list(spoof_acks.keys()),
            "cross_device_rows": 0,
            "acl_denied": f"{acl_denied_before}->{acl_denied_after}",
        }

        # 3. Shared subscription distribution: 200 MQTT QoS1 messages across 4 devices -> 200 in PG, 0 dupes, BOTH replicas > 0
        _, ov1_pre, _ = api_req(hub1_admin, "GET", "/api/v1/admin/overview", headers=admin_hdr, expected_statuses=200)
        _, ov2_pre, _ = api_req(hub2_admin, "GET", "/api/v1/admin/overview", headers=admin_hdr, expected_statuses=200)
        rx1_pre = int((ov1_pre.get("stats") or {}).get("gateway_received", 0))
        rx2_pre = int((ov2_pre.get("stats") or {}).get("gateway_received", 0))

        pub_socks = []
        try:
            for did, dsec in devices:
                s, rc = mqtt_connect(nmq_host, nmq_port, did, did, dsec)
                assert rc == 0 and s is not None, f"connect {did} failed rc={rc}"
                pub_socks.append((did, s))

            pkt_id = 10
            for i in range(200):
                did, s = pub_socks[i % len(pub_socks)]
                topic = f"devices/{did}/telemetry"
                payload = json.dumps({"msg_id": f"sh-{run_id}-{i:04d}", "temp": 20.0 + (i % 10), "seq": i})
                ack = mqtt_publish(s, topic, payload, qos=1, packet_id=pkt_id)
                assert len(ack) == 4 and ack[0] == 0x40, f"expected PUBACK for msg {i}, got {ack!r}"
                pkt_id = (pkt_id % 60000) + 1
        finally:
            for _, s in pub_socks:
                mqtt_disconnect(s)

        wait_until(
            "all 200 shared-sub messages persisted in PG",
            lambda: int(pg_exec(pg_container, pg_user, pg_pass, pg_db, f"SELECT COUNT(*) FROM {tbl_name};")[1]) == 200,
            timeout=30,
        )
        _, uniq_cnt, _ = pg_exec(pg_container, pg_user, pg_pass, pg_db, f"SELECT COUNT(DISTINCT dedup_key) FROM {tbl_name};")
        assert int(uniq_cnt) == 200, f"expected 200 unique dedup_keys (0 duplicates), got {uniq_cnt}"

        time.sleep(2.5)
        _, ov1_post, _ = api_req(hub1_admin, "GET", "/api/v1/admin/overview", headers=admin_hdr, expected_statuses=200)
        _, ov2_post, _ = api_req(hub2_admin, "GET", "/api/v1/admin/overview", headers=admin_hdr, expected_statuses=200)
        rx1_delta = int((ov1_post.get("stats") or {}).get("gateway_received", 0)) - rx1_pre
        rx2_delta = int((ov2_post.get("stats") or {}).get("gateway_received", 0)) - rx2_pre
        assert rx1_delta > 0 and rx2_delta > 0, (
            f"expected BOTH replicas to receive shared-sub messages, got hub1={rx1_delta}, hub2={rx2_delta}"
        )
        assert rx1_delta + rx2_delta == 200, f"expected sum=200 across both replicas, got hub1={rx1_delta}, hub2={rx2_delta}"
        log(f"CL-3 PASS: 200/200 MQTT QoS1 persisted with 0 dupes; distribution hub-1={rx1_delta}, hub-2={rx2_delta}")
        report["cl_3_shared_sub_distribution"] = {
            "published": 200,
            "persisted_rows": 200,
            "unique_dedup_keys": 200,
            "duplicates": 0,
            "hub1_gateway_received": rx1_delta,
            "hub2_gateway_received": rx2_delta,
        }

        # 4a. PG LISTEN/NOTIFY cache_reload: create device on hub-1 -> immediately ingest via hub-2
        sync_dev = f"cl-sync-http-{run_id}"
        _, sd_resp, _ = api_req(hub1_admin, "POST", "/api/v1/admin/devices", {
            "id": sync_dev,
            "product_id": prod_id,
            "name": sync_dev,
            "protocol": "http",
            "status": "active",
        }, headers=admin_hdr, expected_statuses=200)
        sync_sec = sd_resp["device_secret"]

        def hub2_ingest_new_dev():
            st, body, _ = api_req(hub2_http, "POST", "/api/v1/ingest", {
                "device_id": sync_dev,
                "msg_id": f"sync-create-{run_id}",
                "temp": 33.1,
                "seq": 901,
            }, headers={"X-Device-Secret": sync_sec}, expected_statuses=(200, 401, 403))
            return st == 200 and body.get("persisted") == 1

        t0 = time.monotonic()
        wait_until("hub-2 accepts newly created device via cache_reload", hub2_ingest_new_dev, timeout=10, interval=0.1)
        cache_sync_ms = round((time.monotonic() - t0) * 1000, 1)
        log(f"CL-4a PASS: cache_reload synced new device from hub-1 -> hub-2 in {cache_sync_ms}ms")

        # 4b. PG LISTEN/NOTIFY kick_device: connect MQTT device -> disable on hub-1 -> NanoMQ kicks + hub-2 rejects
        kick_dev = f"cl-kick-{run_id}"
        _, kd_resp, _ = api_req(hub1_admin, "POST", "/api/v1/admin/devices", {
            "id": kick_dev,
            "product_id": prod_id,
            "name": kick_dev,
            "protocol": "mqtt_std",
            "status": "active",
        }, headers=admin_hdr, expected_statuses=200)
        kick_sec = kd_resp["device_secret"]
        time.sleep(0.5)

        kick_sock, krc = mqtt_connect(nmq_host, nmq_port, kick_dev, kick_dev, kick_sec)
        assert krc == 0 and kick_sock is not None, f"expected kick test device CONNACK=0, got {krc}"
        kick_sock.settimeout(5.0)

        t_kick = time.monotonic()
        api_req(hub1_admin, "PUT", f"/api/v1/admin/devices/{kick_dev}", {
            "name": kick_dev,
            "product_id": prod_id,
            "protocol": "mqtt_std",
            "status": "disabled",
        }, headers=admin_hdr, expected_statuses=200)

        # Wait for NanoMQ to close the kicked TCP connection
        kicked_closed = False
        try:
            data = kick_sock.recv(16)
            if data == b"":
                kicked_closed = True
        except (ConnectionResetError, BrokenPipeError, OSError):
            kicked_closed = True
        finally:
            try:
                kick_sock.close()
            except Exception:
                pass
        kick_elapsed_ms = round((time.monotonic() - t_kick) * 1000, 1)
        assert kicked_closed, "expected NanoMQ to disconnect kicked client socket within 5s"

        # Verify reconnect to NanoMQ is rejected AND hub-2 rejects HTTP ingest
        re_sock, re_rc = mqtt_connect(nmq_host, nmq_port, kick_dev, kick_dev, kick_sec)
        if re_sock is not None:
            mqtt_disconnect(re_sock)
        assert re_rc is None or re_rc != 0, f"expected NanoMQ to reject reconnect for disabled device, got rc={re_rc}"

        def hub2_rejects_disabled():
            st, _, _ = api_req(hub2_http, "POST", "/api/v1/ingest", {
                "device_id": kick_dev,
                "msg_id": f"post-kick-{run_id}",
                "temp": 12.3,
            }, headers={"X-Device-Secret": kick_sec}, expected_statuses=(200, 401, 403))
            return st in (401, 403)

        wait_until("hub-2 rejects disabled device", hub2_rejects_disabled, timeout=10, interval=0.1)
        log(f"CL-4b PASS: kick_device disconnected live NanoMQ client in {kick_elapsed_ms}ms, reconnect rejected (rc={re_rc}), hub-2 rejected")

        # 4c. PG LISTEN/NOTIFY invalidate_table: promote column on hub-1 -> ingest into promoted column via hub-2
        api_req(hub1_admin, "POST", f"/api/v1/admin/products/{prod_id}/promote-column", {
            "column_name": "vibration_rms",
            "column_type": "DOUBLE PRECISION",
            "unit": "mm/s",
        }, headers=admin_hdr, expected_statuses=200)

        def hub2_writes_promoted():
            msg_id = f"sync-prom-{run_id}-{int(time.time()*1000)}"
            api_req(hub2_http, "POST", "/api/v1/ingest", {
                "device_id": sync_dev,
                "msg_id": msg_id,
                "temp": 34.5,
                "seq": 902,
                "vibration_rms": 77.75,
            }, headers={"X-Device-Secret": sync_sec}, expected_statuses=200)
            _, cnt, _ = pg_exec(
                pg_container, pg_user, pg_pass, pg_db,
                f"SELECT COUNT(*) FROM {tbl_name} WHERE vibration_rms = 77.75 AND NOT (extra ? 'vibration_rms');",
            )
            return int(cnt) >= 1

        wait_until("hub-2 writes into promoted column via invalidate_table+cache_reload", hub2_writes_promoted, timeout=10, interval=0.2)
        log("CL-4c PASS: invalidate_table propagated promoted column vibration_rms from hub-1 -> hub-2")

        # 4d. PG LISTEN/NOTIFY session_revoke: login hub-1 -> cookie works on hub-2 -> logout hub-1 -> hub-2 rejects cookie
        _, _, login_hdrs = api_req(hub1_admin, "POST", "/api/v1/admin/login", {
            "username": "admin",
            "password": admin_pass,
        }, expected_statuses=200)
        set_cookie = login_hdrs.get("set-cookie", "")
        assert "iot_hub_session=" in set_cookie, f"missing iot_hub_session cookie: {login_hdrs}"
        cookie_pair = set_cookie.split(";", 1)[0].strip()

        # Verify same session cookie works on hub-2 BEFORE logout
        api_req(hub2_admin, "GET", "/api/v1/admin/overview", headers={"Cookie": cookie_pair}, expected_statuses=200)

        # Unauthenticated POST /api/v1/admin/logout must NOT revoke an active admin session
        api_req(hub1_admin, "POST", "/api/v1/admin/logout", {}, expected_statuses=200)
        api_req(hub1_admin, "GET", "/api/v1/admin/overview", headers={"Cookie": cookie_pair}, expected_statuses=200)
        api_req(hub2_admin, "GET", "/api/v1/admin/overview", headers={"Cookie": cookie_pair}, expected_statuses=200)

        # Authenticated same-origin logout on hub-1 (broadcasts session_revoke)
        api_req(hub1_admin, "POST", "/api/v1/admin/logout", {},
                headers={"Cookie": cookie_pair, "Origin": hub1_admin}, expected_statuses=200)

        def hub2_rejects_revoked_cookie():
            st, _, _ = api_req(hub2_admin, "GET", "/api/v1/admin/overview",
                               headers={"Cookie": cookie_pair}, expected_statuses=(200, 401))
            return st == 401

        wait_until("hub-2 rejects revoked cookie after hub-1 logout", hub2_rejects_revoked_cookie, timeout=10, interval=0.1)
        log("CL-4d PASS: session_revoke propagated logout cookie invalidation from hub-1 -> hub-2")

        # Trigger one mutation on hub-2 so BOTH replicas have events_sent > 0 AND events_received > 0
        rev_dev = f"cl-hub2-origin-{run_id}"
        api_req(hub2_admin, "POST", "/api/v1/admin/devices", {
            "id": rev_dev,
            "product_id": prod_id,
            "name": rev_dev,
            "protocol": "http",
            "status": "active",
        }, headers=admin_hdr, expected_statuses=200)

        time.sleep(2.5)
        _, ov1_end, _ = api_req(hub1_admin, "GET", "/api/v1/admin/overview", headers=admin_hdr, expected_statuses=200)
        _, ov2_end, _ = api_req(hub2_admin, "GET", "/api/v1/admin/overview", headers=admin_hdr, expected_statuses=200)
        cl1 = ov1_end.get("cluster") or {}
        cl2 = ov2_end.get("cluster") or {}

        for name, cl in (("iot-hub-1", cl1), ("iot-hub-2", cl2)):
            assert cl.get("enabled") is True, f"{name} cluster.enabled != true: {cl}"
            assert cl.get("connected") is True, f"{name} cluster.connected != true: {cl}"
            assert cl.get("mqtt_mode") == "external", f"{name} mqtt_mode != external: {cl}"
            assert int(cl.get("events_sent", 0)) > 0, f"{name} expected events_sent > 0: {cl}"
            assert int(cl.get("events_received", 0)) > 0, f"{name} expected events_received > 0: {cl}"

        log(
            f"CL-4e PASS: cluster overview verified — "
            f"hub-1(sent={cl1['events_sent']}, recv={cl1['events_received']}) | "
            f"hub-2(sent={cl2['events_sent']}, recv={cl2['events_received']})"
        )
        report["cl_4_cluster_sync"] = {
            "cache_reload_ms": cache_sync_ms,
            "kick_device_ms": kick_elapsed_ms,
            "kick_reconnect_rc": re_rc,
            "invalidate_table_promoted": "vibration_rms",
            "unauth_logout_no_revoke": True,
            "session_revoke_401": True,
            "hub1_cluster": cl1,
            "hub2_cluster": cl2,
        }

        # 4f. Multi-instance partial shadow reporting ({temp: 26.5} -> hub-1, {hum: 58} -> hub-2) merges cleanly
        shadow_dev = f"cl-shadow-{run_id}"
        _, shd_resp, _ = api_req(hub1_admin, "POST", "/api/v1/admin/devices", {
            "id": shadow_dev,
            "product_id": prod_id,
            "name": shadow_dev,
            "protocol": "http",
            "status": "active",
        }, headers=admin_hdr, expected_statuses=200)
        shadow_sec = shd_resp["device_secret"]

        api_req(hub1_http, "POST", "/api/v1/ingest", {
            "device_id": shadow_dev,
            "msg_id": f"sh-p1-{run_id}",
            "temp": 26.5,
        }, headers={"X-Device-Secret": shadow_sec}, expected_statuses=200)

        def hub2_partial_shadow_hum():
            st, body, _ = api_req(hub2_http, "POST", "/api/v1/ingest", {
                "device_id": shadow_dev,
                "msg_id": f"sh-p2-{run_id}",
                "hum": 58,
            }, headers={"X-Device-Secret": shadow_sec}, expected_statuses=(200, 401, 403))
            return st == 200 and body.get("persisted") == 1

        wait_until("hub-2 accepts partial shadow {hum: 58}", hub2_partial_shadow_hum, timeout=10, interval=0.1)

        def db_shadow_merged():
            _, raw_sh, _ = pg_exec(
                pg_container, pg_user, pg_pass, pg_db,
                f"SELECT COALESCE(shadow_reported::text, '{{}}') FROM sys_devices WHERE id='{shadow_dev}';",
            )
            obj = json.loads(raw_sh or "{}")
            return obj.get("temp") == 26.5 and obj.get("hum") == 58

        wait_until("DB shadow_reported merges temp=26.5 and hum=58", db_shadow_merged, timeout=15, interval=0.3)
        for h_admin in (hub1_admin, hub2_admin):
            _, sh_view, _ = api_req(h_admin, "GET", f"/api/v1/admin/devices/{shadow_dev}/shadow", headers=admin_hdr, expected_statuses=200)
            rep_map = sh_view.get("shadow_reported") or {}
            assert rep_map.get("temp") == 26.5 and rep_map.get("hum") == 58, (
                f"expected merged shadow {{temp: 26.5, hum: 58}} on {h_admin}, got {rep_map}"
            )
        log("CL-4f PASS: multi-instance partial shadow reporting merged {temp: 26.5, hum: 58} in DB and /shadow on both replicas")

        # 4g. Huawei $oc/devices/... and OneNET $sys/... topics deliver via NanoMQ default topics
        hw_dev = f"cl-hw-{run_id}"
        _, hw_resp, _ = api_req(hub1_admin, "POST", "/api/v1/admin/devices", {
            "id": hw_dev,
            "product_id": prod_id,
            "name": hw_dev,
            "protocol": "huaweicloud",
            "status": "active",
        }, headers=admin_hdr, expected_statuses=200)
        hw_sec = hw_resp["device_secret"]

        on_dev = f"cl-on-{run_id}"
        _, on_resp, _ = api_req(hub1_admin, "POST", "/api/v1/admin/devices", {
            "id": on_dev,
            "product_id": prod_id,
            "name": on_dev,
            "protocol": "onenet",
            "product_key": "pid888",
            "status": "active",
        }, headers=admin_hdr, expected_statuses=200)
        on_sec = on_resp["device_secret"]
        time.sleep(1.0)

        hw_ts = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%d%H")
        hw_cid = f"{hw_dev}_0_0_{hw_ts}"
        hw_pass = hmac.new(hw_ts.encode(), hw_sec.encode(), hashlib.sha256).hexdigest()
        s_hw, rc_hw = mqtt_connect(nmq_host, nmq_port, hw_cid, username=hw_dev, password=hw_pass)
        assert rc_hw == 0 and s_hw is not None, f"Huawei NanoMQ auth failed rc={rc_hw}"
        try:
            ack_hw = mqtt_publish(s_hw, f"$oc/devices/{hw_dev}/sys/properties/report", json.dumps({
                "msg_id": f"nmq-hw-{run_id}",
                "services": [{"service_id": "env", "properties": {"temp": 27.4}}],
            }), qos=1, packet_id=31)
            assert len(ack_hw) == 4 and ack_hw[0] == 0x40, f"expected PUBACK for Huawei $oc publish, got {ack_hw!r}"
        finally:
            mqtt_disconnect(s_hw)

        s_on, rc_on = mqtt_connect(nmq_host, nmq_port, on_dev, username="pid888", password=on_sec)
        assert rc_on == 0 and s_on is not None, f"OneNET NanoMQ auth failed rc={rc_on}"
        try:
            ack_on = mqtt_publish(s_on, f"$sys/pid888/{on_dev}/dp/post/json", json.dumps({
                "id": f"nmq-on-{run_id}",
                "dp": {"temp": [{"v": 28.6}]},
            }), qos=1, packet_id=32)
            assert len(ack_on) == 4 and ack_on[0] == 0x40, f"expected PUBACK for OneNET $sys publish, got {ack_on!r}"
        finally:
            mqtt_disconnect(s_on)

        wait_until(
            "Huawei $oc and OneNET $sys messages persisted via NanoMQ default topics",
            lambda: (
                int(pg_exec(pg_container, pg_user, pg_pass, pg_db, f"SELECT COUNT(*) FROM {tbl_name} WHERE device_id='{hw_dev}' AND temp = 27.4;")[1]) == 1
                and int(pg_exec(pg_container, pg_user, pg_pass, pg_db, f"SELECT COUNT(*) FROM {tbl_name} WHERE device_id='{on_dev}' AND temp = 28.6;")[1]) == 1
            ),
            timeout=15,
        )
        log("CL-4g PASS: Huawei $oc/devices/... and OneNET $sys/... topics delivered cleanly via NanoMQ default topics")

        # 4h. Non-matching ClientID/Username kick across replicas: Huawei-style client ({dev}_0_0_{ts})
        # authenticates via hub-1, gets disabled on hub-2, and NanoMQ disconnects it + rejects reconnect.
        hw_kick_dev = f"cl-hw-kick-{run_id}"
        _, hwk_resp, _ = api_req(hub1_admin, "POST", "/api/v1/admin/devices", {
            "id": hw_kick_dev,
            "product_id": prod_id,
            "name": hw_kick_dev,
            "protocol": "huaweicloud",
            "status": "active",
        }, headers=admin_hdr, expected_statuses=200)
        hw_kick_sec = hwk_resp["device_secret"]
        time.sleep(0.5)

        hw_kick_cid = f"{hw_kick_dev}_0_0_{hw_ts}"
        hw_kick_pass = hmac.new(hw_ts.encode(), hw_kick_sec.encode(), hashlib.sha256).hexdigest()
        hw_kick_sock, hwk_rc = mqtt_connect(nmq_host, nmq_port, hw_kick_cid, username=hw_kick_dev, password=hw_kick_pass)
        assert hwk_rc == 0 and hw_kick_sock is not None, f"expected Huawei kick client CONNACK=0, got {hwk_rc}"
        hw_kick_sock.settimeout(5.0)

        t_hw_kick = time.monotonic()
        # Disable on hub-2 (different replica from hub-1 which handled NanoMQ /broker/auth)
        api_req(hub2_admin, "PUT", f"/api/v1/admin/devices/{hw_kick_dev}", {
            "name": hw_kick_dev,
            "product_id": prod_id,
            "protocol": "huaweicloud",
            "status": "disabled",
        }, headers=admin_hdr, expected_statuses=200)

        hw_kicked_closed = False
        try:
            data = hw_kick_sock.recv(16)
            if data == b"":
                hw_kicked_closed = True
        except (ConnectionResetError, BrokenPipeError, OSError):
            hw_kicked_closed = True
        finally:
            try:
                hw_kick_sock.close()
            except Exception:
                pass
        hw_kick_ms = round((time.monotonic() - t_hw_kick) * 1000, 1)
        assert hw_kicked_closed, "expected NanoMQ to disconnect Huawei-style client across replicas within 5s"

        re_hw_sock, re_hw_rc = mqtt_connect(nmq_host, nmq_port, hw_kick_cid, username=hw_kick_dev, password=hw_kick_pass)
        if re_hw_sock is not None:
            mqtt_disconnect(re_hw_sock)
        assert re_hw_rc is None or re_hw_rc != 0, f"expected NanoMQ to reject Huawei reconnect after cross-replica disable, got rc={re_hw_rc}"

        def hub1_rejects_disabled_hw():
            st, _, _ = api_req(hub1_http, "POST", "/api/v1/ingest", {
                "device_id": hw_kick_dev,
                "msg_id": f"post-hw-kick-{run_id}",
                "temp": 15.5,
            }, headers={"X-Device-Secret": hw_kick_sec}, expected_statuses=(200, 401, 403))
            return st in (401, 403)

        wait_until("hub-1 rejects disabled Huawei device", hub1_rejects_disabled_hw, timeout=10, interval=0.1)
        log(f"CL-4h PASS: cross-replica kick disconnected Huawei client {hw_kick_cid} in {hw_kick_ms}ms and rejected reconnect (rc={re_hw_rc})")

        report["cl_4_cloud_topics_and_shadow"] = {
            "partial_shadow_merged": {"temp": 26.5, "hum": 58},
            "huawei_oc_delivered": True,
            "onenet_sys_delivered": True,
            "huawei_cross_replica_kick": {
                "client_id": hw_kick_cid,
                "kick_ms": hw_kick_ms,
                "reconnect_rc": re_hw_rc,
            },
        }

        # 5. CL-5: External MQTT 4-Scenario msg_id-Reconciled Acceptance (Mode 3: PG Wide + sys_outbox)
        spool_tbl = f"cl_spool_{run_id}"
        spool_ext_tbl = f"cl_spool_ext_{run_id}"
        pg_exec(
            pg_container,
            pg_user,
            pg_pass,
            pg_db,
            f"""
            CREATE TABLE IF NOT EXISTS {spool_ext_tbl} (
                id BIGSERIAL PRIMARY KEY,
                device_id VARCHAR(64) NOT NULL,
                dedup_key VARCHAR(128) NOT NULL UNIQUE,
                temp DOUBLE PRECISION,
                big_int BIGINT
            );
            """,
        )
        _, sprod, _ = api_req(hub1_admin, "POST", "/api/v1/admin/products", {
            "name": f"Cluster Spool Product {run_id}",
            "default_codec": "mqtt_std",
            "table_name": spool_tbl,
            "local_pg_enabled": True,
            "properties": [
                {"identifier": "temp", "name": "Temperature", "data_type": "decimal", "unit": "C"},
                {"identifier": "seq", "name": "Sequence", "data_type": "int"},
                {"identifier": "big_int", "name": "High-Precision Integer", "data_type": "int"},
            ],
        }, headers=admin_hdr, expected_statuses=200)
        spool_prod_id = sprod["id"]

        spool_ext_sink_id = f"cl-spool-pgext-{run_id}"
        spool_ext_route_id = f"cl-spool-rt-{run_id}"
        api_req(hub1_admin, "POST", "/api/v1/admin/forwarding-rules", {
            "id": spool_ext_route_id,
            "name": f"CL-5 Mode3 Rule {run_id}",
            "product_id": spool_prod_id,
            "enabled": True,
            "new_sink": {
                "id": spool_ext_sink_id,
                "name": f"CL-5 PG Ext {run_id}",
                "type": "pg_external",
                "enabled": True,
                "max_backlog_count": 10000,
                "ttl_seconds": 3600,
                "overflow_policy": "dead_letter",
                "config": {
                    "host": "postgres",
                    "port": 5432,
                    "database": pg_db,
                    "user": pg_user,
                    "password": pg_pass,
                    "ssl_mode": "disable",
                    "schema": "public",
                    "table_name": spool_ext_tbl,
                    "conflict_column": "dedup_key",
                    "field_mappings": [
                        {"target_column": "device_id", "source": "$device_id"},
                        {"target_column": "dedup_key", "source": "$dedup_key"},
                        {"target_column": "temp", "source": "temp"},
                        {"target_column": "big_int", "source": "big_int"},
                    ],
                },
            },
        }, headers=admin_hdr, expected_statuses=200)

        spool_wh_sink_id = f"cl-spool-wh-{run_id}"
        spool_wh_route_id = f"cl-spool-wh-rt-{run_id}"
        api_req(hub1_admin, "POST", "/api/v1/admin/forwarding-rules", {
            "id": spool_wh_route_id,
            "name": f"CL-5 Webhook Rule {run_id}",
            "product_id": spool_prod_id,
            "enabled": True,
            "new_sink": {
                "id": spool_wh_sink_id,
                "name": f"CL-5 Local Webhook {run_id}",
                "type": "webhook",
                "enabled": True,
                "max_backlog_count": 10000,
                "ttl_seconds": 3600,
                "overflow_policy": "dead_letter",
                "config": {
                    "url": f"http://host.docker.internal:{wh_port}/webhook",
                    "ping_url": f"http://host.docker.internal:{wh_port}/healthz",
                    "timeout_seconds": 5,
                },
            },
        }, headers=admin_hdr, expected_statuses=200)

        spool_dev = f"cl-spool-dev-{run_id}"
        _, sd_res, _ = api_req(hub1_admin, "POST", "/api/v1/admin/devices", {
            "id": spool_dev,
            "product_id": spool_prod_id,
            "name": spool_dev,
            "protocol": "mqtt_std",
            "status": "active",
        }, headers=admin_hdr, expected_statuses=200)
        spool_sec = sd_res["device_secret"]
        time.sleep(1.5)  # allow cache_reload + sink_reload to propagate to hub-2 before PG pause

        base_ts_ms = int(time.time() * 1000)
        all_cl5_msgs = []

        def _publish_cl5_msgs(client_id, msgs, pkt_start=100, extra_fields=None, delay_each=0.0):
            sock, rc = mqtt_connect(nmq_host, nmq_port, client_id, spool_dev, spool_sec, keepalive=60, timeout=15)
            assert rc == 0 and sock is not None, f"CL-5 CONNACK failed for {client_id}: rc={rc}"
            try:
                for idx, (mid, ts_ms, temp_v, seq_v) in enumerate(msgs):
                    body = {"msg_id": mid, "msg_ref": mid, "ts": ts_ms, "temp": temp_v, "seq": seq_v}
                    if extra_fields:
                        body.update(extra_fields)
                    ack = mqtt_publish(sock, f"devices/{spool_dev}/telemetry", json.dumps(body), qos=1, packet_id=pkt_start + idx)
                    assert len(ack) == 4 and ack[0] == 0x40, f"CL-5 expected PUBACK for {mid}, got {ack!r}"
                    if delay_each > 0:
                        time.sleep(delay_each)
            finally:
                mqtt_disconnect(sock)

        # ---- CL-5a: PG Outage & Recovery (10 buffered + 2 live = 12/12 in PG + sys_outbox) ----
        cl5a_outage = [(f"cl5a-out-{run_id}-{i:02d}", base_ts_ms + i * 1000, round(21.0 + i * 0.1, 2), i) for i in range(10)]
        cl5a_live = [(f"cl5a-live-{run_id}-{i:02d}", base_ts_ms + (10 + i) * 1000, round(22.0 + i * 0.1, 2), 10 + i) for i in range(2)]
        pg_paused = False
        try:
            log("CL-5a START: pausing PG -> 10 QoS1 msgs -> verify pending_events=10 & oldest_pending_age_sec>0 -> unpause + 2 live...")
            run_cmd(["docker", "pause", pg_container], timeout=30)
            pg_paused = True

            _publish_cl5_msgs(f"{spool_dev}-5a", cl5a_outage, pkt_start=100)

            def _cl5a_buffered():
                sp_map = _fetch_cluster_spool(hub1_admin, hub2_admin, admin_hdr)
                return sum(int(s.get("pending_events", 0)) for s in sp_map.values()) == 10

            wait_until("CL-5a pending_events == 10 while PG paused", _cl5a_buffered, timeout=30, interval=0.5)
            sp_5a = _fetch_cluster_spool(hub1_admin, hub2_admin, admin_hdr)
            for h_name, sp in sp_5a.items():
                assert sp.get("enabled") is True and sp.get("durable") is True, f"CL-5a {h_name} durable spool required: {sp}"
                if int(sp.get("pending_events", 0)) > 0:
                    assert float(sp.get("oldest_pending_age_sec", 0)) > 0, f"CL-5a {h_name} expected oldest_pending_age_sec > 0: {sp}"
        finally:
            if pg_paused:
                run_cmd(["docker", "unpause", pg_container], check=False, timeout=30)
                pg_paused = False

        wait_until(
            "PG ready after CL-5a unpause",
            lambda: pg_exec(pg_container, pg_user, pg_pass, pg_db, "SELECT 1;", check=False)[0] == 0,
            timeout=15,
            interval=0.5,
        )
        _publish_cl5_msgs(f"{spool_dev}-5a-rec", cl5a_live, pkt_start=150)
        all_cl5_msgs.extend(cl5a_outage)
        all_cl5_msgs.extend(cl5a_live)

        wait_until(
            "CL-5a 12/12 msg_id reconciliation in PG wide table & sys_outbox + pending_events==0",
            lambda: (
                _reconcile_cl5_messages(pg_container, pg_user, pg_pass, pg_db, spool_tbl, spool_ext_sink_id, spool_dev, all_cl5_msgs, "CL-5a")[0]
                and sum(int(s.get("pending_events", 0)) for s in _fetch_cluster_spool(hub1_admin, hub2_admin, admin_hdr).values()) == 0
            ),
            timeout=30,
            interval=0.5,
        )
        ok_5a, msg_5a = _reconcile_cl5_messages(pg_container, pg_user, pg_pass, pg_db, spool_tbl, spool_ext_sink_id, spool_dev, all_cl5_msgs, "CL-5a")
        assert ok_5a, msg_5a
        sp_5a_post = _fetch_cluster_spool(hub1_admin, hub2_admin, admin_hdr)
        assert sum(int(s.get("replayed_total", 0)) for s in sp_5a_post.values()) >= 10
        assert sum(int(s.get("dropped_total", 0)) for s in sp_5a_post.values()) == 0
        log(f"CL-5a PASS: 12/12 msg_ids reconciled in PG & sys_outbox (0 dupes), paused_pending={ {k: v.get('pending_events') for k, v in sp_5a.items()} }")

        # ---- CL-5b: Hub Persists to WAL then Restarts (8 msgs + big_int > 2^53) ----
        cl5b_big_int = 9007199254740993
        cl5b_msgs = [(f"cl5b-{run_id}-{i:02d}", base_ts_ms + (20 + i) * 1000, round(25.0 + i * 0.1, 2), 20 + i) for i in range(8)]
        try:
            log("CL-5b START: pausing PG -> 8 QoS1 msgs (with int64 > 2^53) -> verify persistent WAL -> docker restart pending hub(s) -> unpause PG...")
            run_cmd(["docker", "pause", pg_container], timeout=30)
            pg_paused = True

            _publish_cl5_msgs(f"{spool_dev}-5b", cl5b_msgs, pkt_start=200, extra_fields={"big_int": cl5b_big_int})

            def _cl5b_buffered():
                sp_map = _fetch_cluster_spool(hub1_admin, hub2_admin, admin_hdr)
                return sum(int(s.get("pending_events", 0)) for s in sp_map.values()) == 8

            wait_until("CL-5b pending_events == 8 while PG paused", _cl5b_buffered, timeout=30, interval=0.5)
            sp_5b = _fetch_cluster_spool(hub1_admin, hub2_admin, admin_hdr)

            restarted_hubs = []
            for h_name, cname, sdir in (
                ("hub1", hub1_container, hub1_spool_dir),
                ("hub2", hub2_container, hub2_spool_dir),
            ):
                p_cnt = int((sp_5b.get(h_name) or {}).get("pending_events", 0))
                if p_cnt > 0:
                    wal_items = _parse_wal_entries(sdir)
                    assert len(wal_items) == p_cnt, f"CL-5b {h_name} expected {p_cnt} WAL entries on {sdir}, found {len(wal_items)}"
                    restarted_hubs.append((h_name, cname))

            assert restarted_hubs, f"CL-5b expected at least one hub holding pending WAL, got {sp_5b}"
            cl5b_restart_ts = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            for _, cname in restarted_hubs:
                run_cmd(["docker", "restart", cname], timeout=60)
        finally:
            if pg_paused:
                run_cmd(["docker", "unpause", pg_container], check=False, timeout=30)
                pg_paused = False

        wait_until(
            "PG ready after CL-5b unpause",
            lambda: pg_exec(pg_container, pg_user, pg_pass, pg_db, "SELECT 1;", check=False)[0] == 0,
            timeout=15,
            interval=0.5,
        )
        for h_name, cname in restarted_hubs:
            adm = hub1_admin if h_name == "hub1" else hub2_admin
            wait_until(
                f"{cname} healthz after CL-5b restart",
                lambda u=adm: api_req(u, "GET", "/api/v1/healthz", expected_statuses=(200, 503))[0] == 200,
                timeout=45,
                interval=0.5,
            )
            _wait_hub_subscribed(cname, since_ts=cl5b_restart_ts, timeout=30)

        all_cl5_msgs.extend(cl5b_msgs)
        wait_until(
            "CL-5b 8/8 startup WAL recovery in PG wide table & sys_outbox + pending_events==0",
            lambda: (
                _reconcile_cl5_messages(pg_container, pg_user, pg_pass, pg_db, spool_tbl, spool_ext_sink_id, spool_dev, all_cl5_msgs, "CL-5b")[0]
                and sum(int(s.get("pending_events", 0)) for s in _fetch_cluster_spool(hub1_admin, hub2_admin, admin_hdr).values()) == 0
            ),
            timeout=35,
            interval=0.5,
        )
        _, big_int_cnt, _ = pg_exec(
            pg_container, pg_user, pg_pass, pg_db,
            f"SELECT COUNT(*) FROM {spool_tbl} WHERE device_id='{spool_dev}' AND big_int = {cl5b_big_int};",
        )
        assert int(big_int_cnt) == 8, f"CL-5b expected 8 rows with exact int64 {cl5b_big_int}, got {big_int_cnt}"
        _, ext_big_cnt, _ = pg_exec(
            pg_container, pg_user, pg_pass, pg_db,
            f"SELECT COUNT(*) FROM {spool_ext_tbl} WHERE device_id='{spool_dev}' AND big_int = {cl5b_big_int};",
        )
        assert int(ext_big_cnt) == 8, (
            f"CL-5b expected 8 rows in external PG table with exact int64 {cl5b_big_int}, got {ext_big_cnt}"
        )
        cl5b_mids = {m[0] for m in cl5b_msgs}

        def _wh_cl5b_ready():
            with wh_lock:
                hits = [r for r in wh_records if str(cl5b_big_int) in r["raw"] and any(mid in r["raw"] for mid in cl5b_mids)]
            return len(hits) >= 8

        wait_until("CL-5b 8 local HTTP webhook deliveries with exact int64 JSON literal", _wh_cl5b_ready, timeout=30, interval=0.5)
        with wh_lock:
            wh_cl5b_hits = [r for r in wh_records if any(mid in r["raw"] for mid in cl5b_mids)]
        seen_wh_mids = set()
        for r in wh_cl5b_hits:
            assert str(cl5b_big_int) in r["raw"], f"CL-5b webhook raw JSON lost int64 precision: {r['raw']}"
            obj = json.loads(r["raw"])
            mid = obj.get("msg_id") or ""
            if mid in cl5b_mids:
                assert (obj.get("fields") or {}).get("big_int") == cl5b_big_int, (
                    f"CL-5b webhook parsed big_int mismatch: {obj}"
                )
                seen_wh_mids.add(mid)
        assert seen_wh_mids == cl5b_mids, f"CL-5b webhook missing msg_ids: {cl5b_mids - seen_wh_mids}"
        log(f"CL-5b PASS: restarted {[c for _, c in restarted_hubs]}; 8/8 WAL events replayed (20/20 total, int64={cl5b_big_int} exact in local PG, external PG, and local Webhook raw JSON)")

        # ---- CL-5c: PG/Outbox Committed, Hub Exits Before Marking WAL Complete (Idempotent Dedup + int64>2^53) ----
        log("CL-5c START: injecting 6 already-committed events (with int64 > 2^53) into hub-1 WAL & restarting hub-1...")
        _, ob_payloads_raw, _ = pg_exec(
            pg_container,
            pg_user,
            pg_pass,
            pg_db,
            f"SELECT payload::text FROM sys_outbox WHERE sink_id='{spool_ext_sink_id}' AND device_id='{spool_dev}' ORDER BY id ASC LIMIT 6;",
        )
        ob_payloads = [ln.strip() for ln in ob_payloads_raw.splitlines() if ln.strip()]
        assert len(ob_payloads) == 6, f"CL-5c expected 6 committed sys_outbox payloads, got {len(ob_payloads)}"
        injected_wal = _write_cl5c_wal_segment(hub1_spool_dir, ob_payloads, big_int_val=cl5b_big_int)

        cl5c_restart_ts = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        run_cmd(["docker", "restart", hub1_container], timeout=60)
        wait_until(
            "hub-1 healthz after CL-5c restart",
            lambda: api_req(hub1_admin, "GET", "/api/v1/healthz", expected_statuses=(200, 503))[0] == 200,
            timeout=45,
            interval=0.5,
        )
        _wait_hub_subscribed(hub1_container, since_ts=cl5c_restart_ts, timeout=30)

        wait_until(
            "CL-5c injected WAL replay completes (pending_events==0 & hub1 replayed_total>=6)",
            lambda: (
                int((_fetch_cluster_spool(hub1_admin, hub2_admin, admin_hdr, include_hub2=False)["hub1"]).get("pending_events", -1)) == 0
                and int((_fetch_cluster_spool(hub1_admin, hub2_admin, admin_hdr, include_hub2=False)["hub1"]).get("replayed_total", 0)) >= 6
                and not os.path.exists(injected_wal)
            ),
            timeout=30,
            interval=0.5,
        )
        ok_5c, msg_5c = _reconcile_cl5_messages(pg_container, pg_user, pg_pass, pg_db, spool_tbl, spool_ext_sink_id, spool_dev, all_cl5_msgs, "CL-5c")
        assert ok_5c, msg_5c
        log("CL-5c PASS: 6 already-committed WAL events replayed after restart with 0 duplicates in PG & sys_outbox (int64 > 2^53 safe)")

        # ---- CL-5d: Queue Full Stop-ACK + Alert + NanoMQ Unacked Retry + DLQ API ----
        log("CL-5d START: stopping hub-2 & recreating hub-1 (MAX_EVENTS=4, MODE=always) -> 8 QoS1 msgs while PG paused...")
        cl5d_msgs = [(f"cl5d-q{i + 1}-{run_id}", base_ts_ms + (40 + i) * 1000, round(30.0 + i * 0.1, 2), 40 + i) for i in range(8)]
        cl5d_first4 = cl5d_msgs[:4]
        cl5d_last4 = cl5d_msgs[4:]

        run_cmd(["docker", "compose", "-p", project, "-f", compose_path, "stop", "iot-hub-2"], timeout=60)
        try:
            run_cmd(
                ["docker", "compose", "-p", project, "-f", compose_path, "up", "-d", "--no-deps", "--force-recreate", "iot-hub"],
                timeout=90,
                env={"CL_HUB1_SPOOL_MAX_EVENTS": "4", "CL_HUB1_SPOOL_MODE": "always"},
            )
            wait_until(
                "hub-1 healthz (MAX_EVENTS=4, always)",
                lambda: api_req(hub1_admin, "GET", "/api/v1/healthz", expected_statuses=(200, 503))[0] == 200,
                timeout=45,
                interval=0.5,
            )
            _wait_hub_subscribed(hub1_container, timeout=30)
            sp_5d_init = _fetch_cluster_spool(hub1_admin, hub2_admin, admin_hdr, include_hub2=False)["hub1"]
            assert sp_5d_init.get("mode") == "always", f"CL-5d expected hub-1 spool mode='always', got {sp_5d_init}"

            try:
                run_cmd(["docker", "pause", pg_container], timeout=30)
                pg_paused = True

                # Publish q1..q4 first so they fill MAX_EVENTS=4 deterministically, then q5..q8 overflow
                _publish_cl5_msgs(f"{spool_dev}-5d-a", cl5d_first4, pkt_start=300)
                wait_until(
                    "CL-5d q1..q4 fill WAL pending_events == 4",
                    lambda: int(_fetch_cluster_spool(hub1_admin, hub2_admin, admin_hdr, include_hub2=False)["hub1"].get("pending_events", 0)) == 4,
                    timeout=20,
                    interval=0.4,
                )

                _publish_cl5_msgs(f"{spool_dev}-5d-b", cl5d_last4, pkt_start=310)
                wait_until(
                    "CL-5d q5..q8 trigger withheld_ack_total >= 4 & backpressure_alert == true",
                    lambda: (
                        int(_fetch_cluster_spool(hub1_admin, hub2_admin, admin_hdr, include_hub2=False)["hub1"].get("pending_events", 0)) == 4
                        and int(_fetch_cluster_spool(hub1_admin, hub2_admin, admin_hdr, include_hub2=False)["hub1"].get("withheld_ack_total", 0)) >= 4
                        and _fetch_cluster_spool(hub1_admin, hub2_admin, admin_hdr, include_hub2=False)["hub1"].get("backpressure_alert") is True
                    ),
                    timeout=20,
                    interval=0.4,
                )

                wal_5d_mids = [mid for _, mid, _, _ in _parse_wal_entries(hub1_spool_dir)]
                assert len(wal_5d_mids) == 4 and set(wal_5d_mids) == {m[0] for m in cl5d_first4}, (
                    f"CL-5d must preserve first 4 WAL events without overwriting; got {wal_5d_mids}, want {[m[0] for m in cl5d_first4]}"
                )
                sp_5d_full = _fetch_cluster_spool(hub1_admin, hub2_admin, admin_hdr, include_hub2=False)["hub1"]
            finally:
                if pg_paused:
                    run_cmd(["docker", "unpause", pg_container], check=False, timeout=30)
                    pg_paused = False

            wait_until(
                "PG ready after CL-5d unpause",
                lambda: pg_exec(pg_container, pg_user, pg_pass, pg_db, "SELECT 1;", check=False)[0] == 0,
                timeout=15,
                interval=0.5,
            )

            all_cl5_msgs.extend(cl5d_msgs)
            log("CL-5d waiting across NanoMQ retry_interval (10s, up to 90s) for unacked q5..q8 redelivery & full 8/8 recovery...")
            wait_until(
                "CL-5d NanoMQ unacked redelivery + all 28/28 msg_ids in PG & sys_outbox + alert cleared",
                lambda: (
                    _reconcile_cl5_messages(pg_container, pg_user, pg_pass, pg_db, spool_tbl, spool_ext_sink_id, spool_dev, all_cl5_msgs, "CL-5d")[0]
                    and _fetch_cluster_spool(hub1_admin, hub2_admin, admin_hdr, include_hub2=False)["hub1"].get("backpressure_alert") is False
                    and int(_fetch_cluster_spool(hub1_admin, hub2_admin, admin_hdr, include_hub2=False)["hub1"].get("pending_events", -1)) == 0
                ),
                timeout=90,
                interval=0.8,
            )

            _, dlq_resp, _ = api_req(hub1_admin, "GET", "/api/v1/admin/mqtt-spool/dlq", headers=admin_hdr, expected_statuses=200)
            assert isinstance(dlq_resp.get("items"), list) and "count" in dlq_resp, f"CL-5d unexpected DLQ response: {dlq_resp}"
            sp_5d_post = _fetch_cluster_spool(hub1_admin, hub2_admin, admin_hdr, include_hub2=False)["hub1"]

            # ---- CL-5e: Abrupt SIGKILL Crash WAL Recovery (5/5 Reconciled) ----
            log("CL-5e START: recreating hub-1 (always, MAX_EVENTS=100000) -> pause PG -> 5 QoS1 msgs -> SIGKILL -> unpause & recover...")
            cl5e_msgs = [(f"cl5e-kill-{run_id}-{i:02d}", base_ts_ms + (60 + i) * 1000, round(32.0 + i * 0.1, 2), 60 + i) for i in range(5)]
            run_cmd(
                ["docker", "compose", "-p", project, "-f", compose_path, "up", "-d", "--no-deps", "--force-recreate", "iot-hub"],
                timeout=90,
                env={"CL_HUB1_SPOOL_DIR": "/app/spool", "CL_HUB1_SPOOL_MODE": "always", "CL_HUB1_SPOOL_MAX_EVENTS": "100000"},
            )
            wait_until("hub-1 healthz (CL-5e always)", lambda: api_req(hub1_admin, "GET", "/api/v1/healthz", expected_statuses=(200, 503))[0] == 200, timeout=45, interval=0.5)
            _wait_hub_subscribed(hub1_container, timeout=30)

            try:
                run_cmd(["docker", "pause", pg_container], timeout=30)
                pg_paused = True
                _publish_cl5_msgs(f"{spool_dev}-5e", cl5e_msgs, pkt_start=400)
                wait_until(
                    "CL-5e pending_events == 5 while PG paused",
                    lambda: int(_fetch_cluster_spool(hub1_admin, hub2_admin, admin_hdr, include_hub2=False)["hub1"].get("pending_events", 0)) == 5,
                    timeout=20,
                    interval=0.4,
                )
                wal_5e_mids = [mid for _, mid, _, _ in _parse_wal_entries(hub1_spool_dir)]
                assert len(wal_5e_mids) == 5, f"CL-5e expected 5 WAL entries on disk before SIGKILL, got {len(wal_5e_mids)}"
                run_cmd(["docker", "kill", "-s", "SIGKILL", hub1_container], timeout=30)
            finally:
                if pg_paused:
                    run_cmd(["docker", "unpause", pg_container], check=False, timeout=30)
                    pg_paused = False

            wait_until(
                "PG ready after CL-5e unpause",
                lambda: pg_exec(pg_container, pg_user, pg_pass, pg_db, "SELECT 1;", check=False)[0] == 0,
                timeout=15,
                interval=0.5,
            )
            cl5e_start_ts = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            run_cmd(
                ["docker", "compose", "-p", project, "-f", compose_path, "up", "-d", "--no-deps", "iot-hub"],
                timeout=90,
                env={"CL_HUB1_SPOOL_DIR": "/app/spool", "CL_HUB1_SPOOL_MODE": "always", "CL_HUB1_SPOOL_MAX_EVENTS": "100000"},
            )
            wait_until("hub-1 healthz after CL-5e SIGKILL restart", lambda: api_req(hub1_admin, "GET", "/api/v1/healthz", expected_statuses=(200, 503))[0] == 200, timeout=45, interval=0.5)
            _wait_hub_subscribed(hub1_container, since_ts=cl5e_start_ts, timeout=30)

            all_cl5_msgs.extend(cl5e_msgs)
            wait_until(
                "CL-5e 5/5 SIGKILL WAL recovery in PG & sys_outbox + pending_events==0",
                lambda: (
                    _reconcile_cl5_messages(pg_container, pg_user, pg_pass, pg_db, spool_tbl, spool_ext_sink_id, spool_dev, all_cl5_msgs, "CL-5e")[0]
                    and int(_fetch_cluster_spool(hub1_admin, hub2_admin, admin_hdr, include_hub2=False)["hub1"].get("pending_events", -1)) == 0
                ),
                timeout=30,
                interval=0.5,
            )
            log(f"CL-5e PASS: abrupt SIGKILL WAL crash recovered 5/5 (total={len(all_cl5_msgs)}/{len(all_cl5_msgs)}, 0 dupes)")

            # ---- CL-5f: Poison-Pill Bisection -> DLQ GET / POST replay / DELETE ----
            log("CL-5f START: PG CHECK (temp < 500) -> 2 good + 2 poison-pill QoS1 msgs -> DLQ quarantine -> GET/replay/DELETE...")
            cl5f_good1 = (f"cl5f-good1-{run_id}", base_ts_ms + 70000, 24.5, 70)
            cl5f_poison1 = (f"cl5f-poison1-{run_id}", base_ts_ms + 71000, 999.5, 71)
            cl5f_good2 = (f"cl5f-good2-{run_id}", base_ts_ms + 72000, 25.5, 72)
            cl5f_poison2 = (f"cl5f-poison2-{run_id}", base_ts_ms + 73000, 888.5, 73)
            chk_name = f"chk_{run_id}_temp_limit"
            try:
                pg_exec(
                    pg_container, pg_user, pg_pass, pg_db,
                    f"ALTER TABLE {spool_tbl} ADD CONSTRAINT {chk_name} CHECK (temp IS NULL OR temp < 500.0);",
                )
                _publish_cl5_msgs(f"{spool_dev}-5f", [cl5f_good1, cl5f_poison1, cl5f_good2, cl5f_poison2], pkt_start=450)
                all_cl5_msgs.extend([cl5f_good1, cl5f_good2])

                def _cl5f_quarantined():
                    ok_g, _ = _reconcile_cl5_messages(pg_container, pg_user, pg_pass, pg_db, spool_tbl, spool_ext_sink_id, spool_dev, all_cl5_msgs, "CL-5f-good")
                    _, dlq_now, _ = api_req(hub1_admin, "GET", "/api/v1/admin/mqtt-spool/dlq?limit=50", headers=admin_hdr, expected_statuses=200)
                    items_now = dlq_now.get("items") or []
                    has_p1 = any(((it.get("event") or {}).get("msg_id") == cl5f_poison1[0] or cl5f_poison1[0] in json.dumps(it)) for it in items_now)
                    has_p2 = any(((it.get("event") or {}).get("msg_id") == cl5f_poison2[0] or cl5f_poison2[0] in json.dumps(it)) for it in items_now)
                    return ok_g and has_p1 and has_p2

                wait_until("CL-5f good1/good2 committed & poison1/poison2 quarantined to DLQ", _cl5f_quarantined, timeout=30, interval=0.5)
                _, dlq_5f, _ = api_req(hub1_admin, "GET", "/api/v1/admin/mqtt-spool/dlq?limit=50", headers=admin_hdr, expected_statuses=200)
                dlq_items = dlq_5f.get("items") or []
                p1_ids = [it["id"] for it in dlq_items if cl5f_poison1[0] in json.dumps(it)]
                p2_ids = [it["id"] for it in dlq_items if cl5f_poison2[0] in json.dumps(it)]
                assert len(p1_ids) == 1 and len(p2_ids) == 1, f"CL-5f expected 1 DLQ entry per poison pill, got p1={p1_ids}, p2={p2_ids}"
            finally:
                pg_exec(
                    pg_container, pg_user, pg_pass, pg_db,
                    f"ALTER TABLE {spool_tbl} DROP CONSTRAINT IF EXISTS {chk_name};",
                    check=False,
                )

            _, rep_5f, _ = api_req(
                hub1_admin,
                "POST",
                "/api/v1/admin/mqtt-spool/dlq/replay",
                {"ids": p1_ids},
                headers=admin_hdr,
                expected_statuses=200,
            )
            assert int(rep_5f.get("requeued", 0)) >= 1, f"CL-5f DLQ replay expected >=1, got {rep_5f}"
            all_cl5_msgs.append(cl5f_poison1)
            wait_until(
                "CL-5f replayed poison1 lands in PG & sys_outbox",
                lambda: _reconcile_cl5_messages(pg_container, pg_user, pg_pass, pg_db, spool_tbl, spool_ext_sink_id, spool_dev, all_cl5_msgs, "CL-5f-replay")[0],
                timeout=30,
                interval=0.5,
            )
            _, del_5f, _ = api_req(
                hub1_admin,
                "DELETE",
                "/api/v1/admin/mqtt-spool/dlq",
                {"ids": p2_ids},
                headers=admin_hdr,
                expected_statuses=200,
            )
            assert int(del_5f.get("deleted", 0)) >= 1, f"CL-5f DLQ delete expected >=1, got {del_5f}"
            _, dlq_after_5f, _ = api_req(hub1_admin, "GET", "/api/v1/admin/mqtt-spool/dlq?limit=50", headers=admin_hdr, expected_statuses=200)
            rem_ids = {it.get("id") for it in (dlq_after_5f.get("items") or [])}
            assert p1_ids[0] not in rem_ids and p2_ids[0] not in rem_ids, f"CL-5f DLQ items remained after replay/delete: {rem_ids}"
            log(f"CL-5f PASS: poison pills isolated to DLQ (good siblings committed), poison1 replayed ({len(all_cl5_msgs)}/{len(all_cl5_msgs)}), poison2 deleted")

            # ---- CL-5g: Read-Only Spool (:ro) in always mode & Non-Zero Disk Watermark ----
            cl5g_dev = f"cl-5g-dev-{run_id}"
            _, gd_res, _ = api_req(hub1_admin, "POST", "/api/v1/admin/devices", {
                "id": cl5g_dev,
                "product_id": spool_prod_id,
                "name": cl5g_dev,
                "protocol": "mqtt_std",
                "status": "active",
            }, headers=admin_hdr, expected_statuses=200)
            cl5g_sec = gd_res["device_secret"]

            log("CL-5g START: mounting :ro spool in always mode -> durable=false, backpressure_alert=true, 0 RAM-fallback ingest/ACK...")
            run_cmd(
                ["docker", "compose", "-p", project, "-f", compose_path, "up", "-d", "--no-deps", "--force-recreate", "iot-hub"],
                timeout=90,
                env={"CL_HUB1_SPOOL_DIR": "/app/spool_ro", "CL_HUB1_SPOOL_MODE": "always", "CL_HUB1_SPOOL_MAX_EVENTS": "100000", "CL_HUB1_MIN_FREE_BYTES": "0"},
            )
            wait_until("hub-1 healthz (CL-5g :ro)", lambda: api_req(hub1_admin, "GET", "/api/v1/healthz", expected_statuses=(200, 503))[0] == 200, timeout=45, interval=0.5)
            _wait_hub_subscribed(hub1_container, timeout=30)

            sp_ro_init = _fetch_cluster_spool(hub1_admin, hub2_admin, admin_hdr, include_hub2=False)["hub1"]
            assert sp_ro_init.get("mode") == "always", f"CL-5g expected mode='always', got {sp_ro_init}"
            assert sp_ro_init.get("durable") is False, f"CL-5g expected durable=false on :ro spool, got {sp_ro_init}"
            assert sp_ro_init.get("backpressure_alert") is True, f"CL-5g expected backpressure_alert=true on :ro spool, got {sp_ro_init}"

            ro_mid = f"cl5g-ro-{run_id}"
            s_ro, rc_ro = mqtt_connect(nmq_host, nmq_port, f"{cl5g_dev}-ro", cl5g_dev, cl5g_sec, keepalive=30, timeout=15)
            assert rc_ro == 0 and s_ro is not None, f"CL-5g :ro MQTT connect failed: rc={rc_ro}"
            try:
                ack_ro = mqtt_publish(s_ro, f"devices/{cl5g_dev}/telemetry", json.dumps({"msg_id": ro_mid, "msg_ref": ro_mid, "ts": base_ts_ms + 80000, "temp": 20.1, "seq": 80}), qos=1, packet_id=501)
                assert len(ack_ro) == 4 and ack_ro[0] == 0x40
            finally:
                mqtt_disconnect(s_ro)

            wait_until(
                "CL-5g :ro withheld_ack_total >= 1 & dropped_total >= 1",
                lambda: (
                    int(_fetch_cluster_spool(hub1_admin, hub2_admin, admin_hdr, include_hub2=False)["hub1"].get("withheld_ack_total", 0)) >= 1
                    and int(_fetch_cluster_spool(hub1_admin, hub2_admin, admin_hdr, include_hub2=False)["hub1"].get("dropped_total", 0)) >= 1
                ),
                timeout=15,
                interval=0.4,
            )
            time.sleep(0.8)
            _, ro_pg_cnt, _ = pg_exec(
                pg_container, pg_user, pg_pass, pg_db,
                f"SELECT COUNT(*) FROM {spool_tbl} WHERE device_id='{cl5g_dev}' AND extra->>'msg_ref' = '{ro_mid}';",
            )
            assert int(ro_pg_cnt) == 0, f"CL-5g :ro always mode must NOT ingest via RAM fallback, found {ro_pg_cnt} PG rows"
            sp_ro_post = _fetch_cluster_spool(hub1_admin, hub2_admin, admin_hdr, include_hub2=False)["hub1"]

            # Disk free-bytes watermark test on 4m tmpfs (/app/spool_tmpfs)
            log("CL-5g disk watermark: checking auto 10% headroom on 4m tmpfs, then triggering MIN_FREE_BYTES rejection...")
            run_cmd(
                ["docker", "compose", "-p", project, "-f", compose_path, "up", "-d", "--no-deps", "--force-recreate", "iot-hub"],
                timeout=90,
                env={"CL_HUB1_SPOOL_DIR": "/app/spool_tmpfs", "CL_HUB1_SPOOL_MODE": "always", "CL_HUB1_SPOOL_MAX_EVENTS": "100000", "CL_HUB1_MIN_FREE_BYTES": ""},
            )
            wait_until("hub-1 healthz (CL-5g tmpfs auto)", lambda: api_req(hub1_admin, "GET", "/api/v1/healthz", expected_statuses=(200, 503))[0] == 200, timeout=45, interval=0.5)
            sp_tmpfs_auto = _fetch_cluster_spool(hub1_admin, hub2_admin, admin_hdr, include_hub2=False)["hub1"]
            assert sp_tmpfs_auto.get("durable") is True and int(sp_tmpfs_auto.get("min_free_bytes", 0)) > 0, (
                f"CL-5g expected auto non-zero min_free_bytes on tmpfs, got {sp_tmpfs_auto}"
            )
            trigger_min_free = int(sp_tmpfs_auto.get("disk_free_bytes", 0)) + 1048576

            run_cmd(
                ["docker", "compose", "-p", project, "-f", compose_path, "up", "-d", "--no-deps", "--force-recreate", "iot-hub"],
                timeout=90,
                env={"CL_HUB1_SPOOL_DIR": "/app/spool_tmpfs", "CL_HUB1_SPOOL_MODE": "always", "CL_HUB1_SPOOL_MAX_EVENTS": "100000", "CL_HUB1_MIN_FREE_BYTES": str(trigger_min_free)},
            )
            wait_until("hub-1 healthz (CL-5g watermark)", lambda: api_req(hub1_admin, "GET", "/api/v1/healthz", expected_statuses=(200, 503))[0] == 200, timeout=45, interval=0.5)
            _wait_hub_subscribed(hub1_container, timeout=30)

            wm_mid = f"cl5g-wm-{run_id}"
            s_wm, rc_wm = mqtt_connect(nmq_host, nmq_port, f"{cl5g_dev}-wm", cl5g_dev, cl5g_sec, keepalive=30, timeout=15)
            assert rc_wm == 0 and s_wm is not None, f"CL-5g watermark MQTT connect failed: rc={rc_wm}"
            try:
                ack_wm = mqtt_publish(s_wm, f"devices/{cl5g_dev}/telemetry", json.dumps({"msg_id": wm_mid, "msg_ref": wm_mid, "ts": base_ts_ms + 81000, "temp": 20.2, "seq": 81}), qos=1, packet_id=502)
                assert len(ack_wm) == 4 and ack_wm[0] == 0x40
            finally:
                mqtt_disconnect(s_wm)

            wait_until(
                "CL-5g disk watermark withheld_ack_total >= 1 & backpressure_alert == true",
                lambda: (
                    int(_fetch_cluster_spool(hub1_admin, hub2_admin, admin_hdr, include_hub2=False)["hub1"].get("withheld_ack_total", 0)) >= 1
                    and _fetch_cluster_spool(hub1_admin, hub2_admin, admin_hdr, include_hub2=False)["hub1"].get("backpressure_alert") is True
                ),
                timeout=15,
                interval=0.4,
            )
            time.sleep(0.8)
            _, wm_pg_cnt, _ = pg_exec(
                pg_container, pg_user, pg_pass, pg_db,
                f"SELECT COUNT(*) FROM {spool_tbl} WHERE device_id='{cl5g_dev}' AND extra->>'msg_ref' = '{wm_mid}';",
            )
            assert int(wm_pg_cnt) == 0, f"CL-5g disk watermark exceeded must withhold ACK/ingest, found {wm_pg_cnt} PG rows"
            sp_wm_post = _fetch_cluster_spool(hub1_admin, hub2_admin, admin_hdr, include_hub2=False)["hub1"]
            log(f"CL-5g PASS: :ro spool in always mode blocked RAM fallback (withheld={sp_ro_post.get('withheld_ack_total')}); disk watermark ({trigger_min_free}B) enforced (withheld={sp_wm_post.get('withheld_ack_total')})")
        finally:
            log("CL-5d..5g CLEANUP: restoring hub-1 (failover, /app/spool, MAX_EVENTS=100000, MIN_FREE=0), hub-2, and pinning NanoMQ auth IP for CL-6...")
            run_cmd(
                ["docker", "compose", "-p", project, "-f", compose_path, "up", "-d", "--no-deps", "--force-recreate", "iot-hub"],
                timeout=90,
                env={"CL_HUB1_SPOOL_DIR": "/app/spool", "CL_HUB1_SPOOL_MAX_EVENTS": "100000", "CL_HUB1_SPOOL_MODE": "failover", "CL_HUB1_MIN_FREE_BYTES": "0"},
            )
            run_cmd(["docker", "compose", "-p", project, "-f", compose_path, "up", "-d", "--no-deps", "iot-hub-2"], timeout=90)
            wait_until("hub-1 healthz restored", lambda: api_req(hub1_admin, "GET", "/api/v1/healthz", expected_statuses=(200, 503))[0] == 200, timeout=45, interval=0.5)
            wait_until("hub-2 healthz restored", lambda: api_req(hub2_admin, "GET", "/api/v1/healthz", expected_statuses=(200, 503))[0] == 200, timeout=45, interval=0.5)
            nmq_refresh_ts = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            run_cmd(
                ["docker", "compose", "-p", project, "-f", compose_path, "up", "-d", "--no-deps", "--force-recreate", "nanomq"],
                timeout=90,
                env={"CL_NMQ_PIN_IP": "true"},
            )
            _wait_hub_subscribed(hub1_container, since_ts=nmq_refresh_ts, timeout=30)
            _wait_hub_subscribed(hub2_container, since_ts=nmq_refresh_ts, timeout=30)

        log(
            f"CL-5 PASS: 7-scenario msg_id reconciliation complete (total={len(all_cl5_msgs)}/{len(all_cl5_msgs)} in PG & sys_outbox, 0 dupes; "
            f"CL-5d withheld_ack={sp_5d_full.get('withheld_ack_total')}, post_alert={sp_5d_post.get('backpressure_alert')}; "
            f"CL-5e SIGKILL 5/5; CL-5f DLQ replay/delete ok; CL-5g ro/watermark ok)"
        )
        report["cl_5_fault_compensation"] = {
            "mode": "local_pg_and_external_plus_webhook",
            "total_reconciled_msg_ids": len(all_cl5_msgs),
            "cl_5a_outage_recovery": {
                "paused_pending": {k: int(v.get("pending_events", 0)) for k, v in sp_5a.items()},
                "reconciled": "12/12",
                "duplicates": 0,
            },
            "cl_5b_wal_restart_recovery": {
                "restarted_hubs": [c for _, c in restarted_hubs],
                "reconciled": "8/8",
                "int64_gt_2p53_exact": cl5b_big_int,
                "external_pg_int64_rows": int(ext_big_cnt),
                "webhook_int64_raw_verified": len(seen_wh_mids),
                "duplicates": 0,
            },
            "cl_5c_committed_wal_idempotency": {
                "injected_committed_events": 6,
                "duplicates_pg": 0,
                "duplicates_outbox": 0,
            },
            "cl_5d_backpressure_and_nanomq_retry": {
                "max_events_limit": 4,
                "first_4_preserved": True,
                "withheld_ack_total": int(sp_5d_full.get("withheld_ack_total", 0)),
                "backpressure_alert_triggered": bool(sp_5d_full.get("backpressure_alert")),
                "backpressure_alert_cleared": not bool(sp_5d_post.get("backpressure_alert")),
                "nanomq_redelivered_reconciled": "8/8",
                "dlq_api_status": 200,
                "dlq_count": int(dlq_resp.get("count", 0)),
            },
            "cl_5e_sigkill_wal_recovery": {"reconciled": "5/5", "duplicates": 0},
            "cl_5f_poison_pill_dlq": {"replayed": int(rep_5f.get("requeued", 0)), "deleted": int(del_5f.get("deleted", 0))},
            "cl_5g_ro_and_disk_watermark": {
                "ro_durable": bool(sp_ro_post.get("durable")),
                "ro_withheld_ack": int(sp_ro_post.get("withheld_ack_total", 0)),
                "tmpfs_auto_min_free_bytes": int(sp_tmpfs_auto.get("min_free_bytes", 0)),
                "watermark_threshold_bytes": trigger_min_free,
                "watermark_withheld_ack": int(sp_wm_post.get("withheld_ack_total", 0)),
            },
        }

        # 6. High-Concurrency Burst Stress: N concurrent MQTT devices x M QoS1 msgs + mid-burst cluster events
        cl6_start_ts = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        if burst_devices > 0 and burst_per_dev > 0:
            expected_burst = burst_devices * burst_per_dev
            log(
                f"CL-6 START: {burst_devices} concurrent MQTT devices x {burst_per_dev} QoS1 msgs = "
                f"{expected_burst} msgs via NanoMQ $share + mid-burst cache_reload/invalidate_table/kick_device..."
            )
            burst_tbl = f"cl_burst_{run_id}"
            _, bprod, _ = api_req(hub1_admin, "POST", "/api/v1/admin/products", {
                "name": f"Cluster Burst Product {run_id}",
                "default_codec": "mqtt_std",
                "table_name": burst_tbl,
                "local_pg_enabled": True,
                "properties": [
                    {"identifier": "temp", "name": "Temperature", "data_type": "decimal", "unit": "C"},
                    {"identifier": "seq", "name": "Sequence", "data_type": "int"},
                    {"identifier": "worker_id", "name": "Worker ID", "data_type": "int"},
                ],
            }, headers=admin_hdr, expected_statuses=200)
            burst_prod_id = bprod["id"]

            burst_devs = []
            for idx in range(burst_devices):
                did = f"cl-burst-dev-{idx:02d}-{run_id}"
                _, dresp, _ = api_req(hub1_admin, "POST", "/api/v1/admin/devices", {
                    "id": did,
                    "product_id": burst_prod_id,
                    "name": did,
                    "protocol": "mqtt_std",
                    "status": "active",
                }, headers=admin_hdr, expected_statuses=200)
                burst_devs.append((idx, did, dresp["device_secret"]))

            burst_kick_dev = f"cl-burst-kick-{run_id}"
            _, bkd_resp, _ = api_req(hub1_admin, "POST", "/api/v1/admin/devices", {
                "id": burst_kick_dev,
                "product_id": burst_prod_id,
                "name": burst_kick_dev,
                "protocol": "mqtt_std",
                "status": "active",
            }, headers=admin_hdr, expected_statuses=200)
            burst_kick_sec = bkd_resp["device_secret"]

            burst_http_dev = f"cl-burst-http-{run_id}"
            _, bhd_resp, _ = api_req(hub1_admin, "POST", "/api/v1/admin/devices", {
                "id": burst_http_dev,
                "product_id": burst_prod_id,
                "name": burst_http_dev,
                "protocol": "http",
                "status": "active",
            }, headers=admin_hdr, expected_statuses=200)
            burst_http_sec = bhd_resp["device_secret"]

            # Allow cache_reload to propagate new burst devices to hub-2 before starting the burst
            time.sleep(1.0)

            # Connect the kick victim before the burst begins
            bkick_sock, bkrc = mqtt_connect(nmq_host, nmq_port, burst_kick_dev, burst_kick_dev, burst_kick_sec, timeout=15)
            assert bkrc == 0 and bkick_sock is not None, f"burst kick victim CONNACK failed: rc={bkrc}"
            bkick_sock.settimeout(8.0)

            _, ov1_bpre, _ = api_req(hub1_admin, "GET", "/api/v1/admin/overview?fresh=1", headers=admin_hdr, expected_statuses=200)
            _, ov2_bpre, _ = api_req(hub2_admin, "GET", "/api/v1/admin/overview?fresh=1", headers=admin_hdr, expected_statuses=200)
            rx1_bpre = int((ov1_bpre.get("stats") or {}).get("gateway_received", 0))
            rx2_bpre = int((ov2_bpre.get("stats") or {}).get("gateway_received", 0))

            start_barrier = threading.Barrier(burst_devices + 1, timeout=30)

            def burst_pub_worker(idx, did, dsec):
                sock = None
                try:
                    sock, rc = mqtt_connect(nmq_host, nmq_port, did, did, dsec, keepalive=60, timeout=20)
                    if rc != 0 or sock is None:
                        raise AssertionError(f"burst client {did} CONNACK failed: rc={rc}")
                    start_barrier.wait()
                    topic = f"devices/{did}/telemetry"
                    for s_idx in range(burst_per_dev):
                        pkt_id = (s_idx % 60000) + 1
                        payload = json.dumps({
                            "msg_id": f"burst-{run_id}-{idx:02d}-{s_idx:04d}",
                            "temp": round(20.0 + (idx % 10) * 0.5 + (s_idx % 10) * 0.1, 2),
                            "seq": s_idx,
                            "worker_id": idx,
                        })
                        ack = mqtt_publish(sock, topic, payload, qos=1, packet_id=pkt_id)
                        if len(ack) != 4 or ack[0] != 0x40:
                            raise AssertionError(f"burst client {did} seq={s_idx} invalid PUBACK: {ack!r}")
                        ack_id = struct.unpack("!H", ack[2:4])[0]
                        if ack_id != pkt_id:
                            raise AssertionError(f"burst client {did} seq={s_idx} PUBACK id mismatch: got {ack_id}, want {pkt_id}")
                    return burst_per_dev
                finally:
                    if sock is not None:
                        mqtt_disconnect(sock)

            def mid_burst_control_worker():
                start_barrier.wait()
                # Let the 20 MQTT publishers flood NanoMQ + both hubs before firing mid-burst control events
                time.sleep(0.05)

                # (a) Mid-burst cache_reload: create device on hub-1 -> verify hub-2 accepts HTTP ingest
                mid_sync_dev = f"cl-burst-midsync-{run_id}"
                _, msd_resp, _ = api_req(hub1_admin, "POST", "/api/v1/admin/devices", {
                    "id": mid_sync_dev,
                    "product_id": prod_id,
                    "name": mid_sync_dev,
                    "protocol": "http",
                    "status": "active",
                }, headers=admin_hdr, expected_statuses=200)
                mid_sync_sec = msd_resp["device_secret"]

                def hub2_accepts_mid_sync():
                    st, body, _ = api_req(hub2_http, "POST", "/api/v1/ingest", {
                        "device_id": mid_sync_dev,
                        "msg_id": f"burst-midsync-{run_id}",
                        "temp": 41.2,
                        "seq": 9901,
                    }, headers={"X-Device-Secret": mid_sync_sec}, expected_statuses=(200, 401, 403))
                    return st == 200 and body.get("persisted") == 1

                t_sync = time.monotonic()
                wait_until("mid-burst cache_reload hub-1 -> hub-2", hub2_accepts_mid_sync, timeout=15, interval=0.1)
                mid_cache_ms = round((time.monotonic() - t_sync) * 1000, 1)

                # (b) Mid-burst invalidate_table: promote column on active burst table via hub-1
                t_prom = time.monotonic()
                api_req(hub1_admin, "POST", f"/api/v1/admin/products/{burst_prod_id}/promote-column", {
                    "column_name": "burst_diag",
                    "column_type": "DOUBLE PRECISION",
                    "unit": "g",
                }, headers=admin_hdr, expected_statuses=200)
                mid_promote_ms = round((time.monotonic() - t_prom) * 1000, 1)

                # (c) Mid-burst kick_device: disable live MQTT victim on hub-1 -> NanoMQ disconnects + rejects reconnect
                t_kick = time.monotonic()
                api_req(hub1_admin, "PUT", f"/api/v1/admin/devices/{burst_kick_dev}", {
                    "name": burst_kick_dev,
                    "product_id": burst_prod_id,
                    "protocol": "mqtt_std",
                    "status": "disabled",
                }, headers=admin_hdr, expected_statuses=200)

                victim_closed = False
                try:
                    data = bkick_sock.recv(16)
                    if data == b"":
                        victim_closed = True
                except (ConnectionResetError, BrokenPipeError, OSError):
                    victim_closed = True
                finally:
                    try:
                        bkick_sock.close()
                    except Exception:
                        pass
                mid_kick_ms = round((time.monotonic() - t_kick) * 1000, 1)
                assert victim_closed, "mid-burst kick_device failed to disconnect live NanoMQ victim socket"

                re_s, re_code = mqtt_connect(nmq_host, nmq_port, burst_kick_dev, burst_kick_dev, burst_kick_sec, timeout=10)
                if re_s is not None:
                    mqtt_disconnect(re_s)
                assert re_code is None or re_code != 0, f"expected mid-burst kicked victim reconnect rejected, got rc={re_code}"

                return {
                    "mid_cache_reload_ms": mid_cache_ms,
                    "mid_promote_column_ms": mid_promote_ms,
                    "mid_kick_device_ms": mid_kick_ms,
                    "mid_kick_reconnect_rc": re_code,
                    "mid_http_ingested_on_hub2": 1,
                }

            burst_t0 = time.monotonic()
            with concurrent.futures.ThreadPoolExecutor(max_workers=burst_devices + 1) as pool:
                pub_futs = [pool.submit(burst_pub_worker, idx, did, dsec) for idx, did, dsec in burst_devs]
                ctrl_fut = pool.submit(mid_burst_control_worker)
                published_total = sum(f.result() for f in pub_futs)
                mid_ctrl = ctrl_fut.result()
            burst_publish_s = round(time.monotonic() - burst_t0, 3)
            assert published_total == expected_burst, f"expected {expected_burst} published, got {published_total}"

            # Wait for all 2,000 burst MQTT rows to persist in PG with 0 drops and 0 duplicates
            wait_until(
                f"all {expected_burst} burst MQTT messages persisted in {burst_tbl}",
                lambda: int(pg_exec(pg_container, pg_user, pg_pass, pg_db,
                                    f"SELECT COUNT(*) FROM {burst_tbl} WHERE device_id LIKE 'cl-burst-dev-%';")[1]) == expected_burst,
                timeout=60,
                interval=0.5,
            )
            burst_total_s = round(time.monotonic() - burst_t0, 3)
            _, burst_uniq, _ = pg_exec(
                pg_container, pg_user, pg_pass, pg_db,
                f"SELECT COUNT(DISTINCT dedup_key) FROM {burst_tbl} WHERE device_id LIKE 'cl-burst-dev-%';",
            )
            assert int(burst_uniq) == expected_burst, (
                f"expected {expected_burst} unique dedup_keys in {burst_tbl}, got {burst_uniq}"
            )

            _, ov1_bpost, _ = api_req(hub1_admin, "GET", "/api/v1/admin/overview?fresh=1", headers=admin_hdr, expected_statuses=200)
            _, ov2_bpost, _ = api_req(hub2_admin, "GET", "/api/v1/admin/overview?fresh=1", headers=admin_hdr, expected_statuses=200)
            rx1_burst = int((ov1_bpost.get("stats") or {}).get("gateway_received", 0)) - rx1_bpre
            rx2_burst_raw = int((ov2_bpost.get("stats") or {}).get("gateway_received", 0)) - rx2_bpre
            rx2_burst_mqtt = rx2_burst_raw - int(mid_ctrl["mid_http_ingested_on_hub2"])
            assert rx1_burst > 0 and rx2_burst_mqtt > 0, (
                f"expected BOTH replicas to share burst load (>0 each), got hub1={rx1_burst}, hub2={rx2_burst_mqtt}"
            )
            assert rx1_burst + rx2_burst_mqtt == expected_burst, (
                f"expected burst MQTT received sum={expected_burst}, got hub1={rx1_burst} + hub2={rx2_burst_mqtt}"
            )

            # Verify mid-burst invalidate_table propagated burst_diag column to hub-2
            def hub2_writes_burst_promoted():
                api_req(hub2_http, "POST", "/api/v1/ingest", {
                    "device_id": burst_http_dev,
                    "msg_id": f"burst-prom-check-{run_id}-{int(time.time()*1000)}",
                    "temp": 36.6,
                    "seq": 9999,
                    "worker_id": 99,
                    "burst_diag": 88.8,
                }, headers={"X-Device-Secret": burst_http_sec}, expected_statuses=200)
                _, cnt, _ = pg_exec(
                    pg_container, pg_user, pg_pass, pg_db,
                    f"SELECT COUNT(*) FROM {burst_tbl} WHERE burst_diag = 88.8 AND NOT (extra ? 'burst_diag');",
                )
                return int(cnt) >= 1

            wait_until("hub-2 writes into mid-burst promoted column burst_diag", hub2_writes_burst_promoted, timeout=15, interval=0.2)

            # Verify zero NanoMQ 'no ctx found'/crashes, zero restarts, and zero Go panics/ERROR logs
            for cname in (nmq_container, hub1_container, hub2_container):
                _, restart_cnt, _ = run_cmd(["docker", "inspect", "-f", "{{.RestartCount}}", cname])
                assert int(restart_cnt.strip()) == 0, f"container {cname} restarted ({restart_cnt})"

            _, nmq_out, nmq_err = run_cmd(["docker", "logs", nmq_container], check=False)
            nmq_logs = (nmq_out + "\n" + nmq_err).lower()
            for bad_pat in ("no ctx found", "segmentation fault", "sigsegv", "core dumped"):
                assert bad_pat not in nmq_logs, f"NanoMQ log contained forbidden error {bad_pat!r}"

            for hname in (hub1_container, hub2_container):
                _, hout_all, herr_all = run_cmd(["docker", "logs", hname], check=False)
                hlogs_all = hout_all + "\n" + herr_all
                for bad_pat in ("panic:", "fatal error:", "runtime error:", "DATA RACE"):
                    assert bad_pat not in hlogs_all, f"{hname} log contained forbidden error {bad_pat!r}"
                _, hout_cl6, herr_cl6 = run_cmd(["docker", "logs", "--since", cl6_start_ts, hname], check=False)
                hlogs_cl6 = hout_cl6 + "\n" + herr_cl6
                for bad_pat in ("level=ERROR", '"level":"ERROR"'):
                    assert bad_pat not in hlogs_cl6, f"{hname} CL-6 log contained forbidden error {bad_pat!r}"

            log(
                f"CL-6 PASS: {expected_burst}/{expected_burst} burst MQTT QoS1 persisted in {burst_total_s}s "
                f"(publish={burst_publish_s}s, 0 drops, 0 dupes; hub-1={rx1_burst}, hub-2={rx2_burst_mqtt}; "
                f"mid-burst cache_reload={mid_ctrl['mid_cache_reload_ms']}ms, promote={mid_ctrl['mid_promote_column_ms']}ms, "
                f"kick={mid_ctrl['mid_kick_device_ms']}ms; 0 NanoMQ ctx errors, 0 Go panics/ERRORs)"
            )
            report["cl_6_concurrent_burst"] = {
                "devices": burst_devices,
                "msgs_per_device": burst_per_dev,
                "published": published_total,
                "persisted_rows": expected_burst,
                "unique_dedup_keys": int(burst_uniq),
                "drops": 0,
                "duplicates": 0,
                "publish_elapsed_s": burst_publish_s,
                "e2e_persist_elapsed_s": burst_total_s,
                "hub1_mqtt_received": rx1_burst,
                "hub2_mqtt_received": rx2_burst_mqtt,
                "mid_burst_cache_reload_ms": mid_ctrl["mid_cache_reload_ms"],
                "mid_burst_invalidate_table_ms": mid_ctrl["mid_promote_column_ms"],
                "mid_burst_kick_device_ms": mid_ctrl["mid_kick_device_ms"],
                "mid_burst_kick_reconnect_rc": mid_ctrl["mid_kick_reconnect_rc"],
                "nanomq_no_ctx_found": 0,
                "nanomq_restarts": 0,
                "hub_panics_or_errors": 0,
            }

        report["status"] = "ALL_PASS"
        return report
    except Exception:
        failed = True
        for cname in (nmq_container, hub1_container, hub2_container):
            log(f"--- Diagnostics: {cname} logs ---")
            _, out, err = run_cmd(["docker", "logs", "--tail", "60", cname], check=False)
            print(out, flush=True)
            if err:
                print(err, flush=True)
        raise
    finally:
        try:
            wh_server.shutdown()
            wh_server.server_close()
        except Exception:
            pass
        if not (failed and keep_on_fail):
            log(f"Cleaning up transient cluster stack ({project})...")
            run_cmd(["docker", "compose", "-p", project, "-f", compose_path, "down", "-v"], check=False, timeout=90)
            shutil.rmtree(tmp_dir, ignore_errors=True)
        else:
            log(f"Keeping failed stack {project} in {tmp_dir} (--keep-on-fail)")


def run_ha_failover_profile(
    app_image,
    pg_image,
    nanomq_image,
    nanomq_conf_template,
    nginx_image,
    nginx_conf_path,
    keep_on_fail=False,
):
    log("=== PROFILE 3: Shipped Compose Nginx HA + MIT NanoMQ 0.22.8 Failover Drills + Stage 2 Business ACK ===")
    run_uid = secrets.token_hex(3)
    project = f"iot-conduit-test-ha-{run_uid}"
    net_name = f"iot-conduit-test-ha-{run_uid}-net"
    db_net_name = f"iot-conduit-test-ha-{run_uid}-db-net"
    pg_container = f"iot-conduit-test-ha-{run_uid}-pg"
    nmq_container = f"iot-conduit-test-ha-{run_uid}-nanomq"
    hub1_container = f"iot-conduit-test-ha-{run_uid}-hub1"
    hub2_container = f"iot-conduit-test-ha-{run_uid}-hub2"
    nginx_container = f"iot-conduit-test-ha-{run_uid}-nginx"

    (
        pg_port,
        nginx_admin_port,
        nginx_http_port,
        nginx_https_port,
        nginx_tcp_port,
        nginx_udp_port,
        nginx_jt808_port,
        nginx_ntrip_port,
        hub1_admin_port,
        hub1_http_port,
        hub1_https_port,
        hub1_tcp_port,
        hub1_udp_port,
        hub1_jt808_port,
        hub1_ntrip_port,
        hub2_admin_port,
        hub2_http_port,
        hub2_https_port,
        hub2_tcp_port,
        hub2_udp_port,
        hub2_jt808_port,
        hub2_ntrip_port,
        nmq_port,
        nmq_ws_port,
        nmq_api_port,
    ) = alloc_free_ports(25)

    nginx_admin = f"http://127.0.0.1:{nginx_admin_port}"
    nginx_http = f"http://127.0.0.1:{nginx_http_port}"
    nginx_tcp_host = "127.0.0.1"
    hub1_admin = f"http://127.0.0.1:{hub1_admin_port}"
    hub2_admin = f"http://127.0.0.1:{hub2_admin_port}"
    nmq_host = "127.0.0.1"
    nmq_api_url = f"http://127.0.0.1:{nmq_api_port}"

    pg_user = "iothub"
    pg_db = "iot_hub"
    pg_pass = secrets.token_hex(16)
    master_key = secrets.token_hex(32)
    admin_pass = secrets.token_hex(16)
    admin_token = secrets.token_hex(24)
    readonly_token = secrets.token_hex(24)
    webhook_secret = secrets.token_hex(24)
    nmq_api_pass = secrets.token_hex(16)
    ingest_user = "iothub_ingest"
    ingest_pass = secrets.token_hex(20)

    tmp_dir = tempfile.mkdtemp(prefix="iot-conduit-test-ha-")
    hub1_spool_dir = os.path.join(tmp_dir, "hub1-spool")
    hub2_spool_dir = os.path.join(tmp_dir, "hub2-spool")
    certs_dir = os.path.join(tmp_dir, "certs")
    os.makedirs(hub1_spool_dir, exist_ok=True)
    os.makedirs(hub2_spool_dir, exist_ok=True)
    os.makedirs(certs_dir, exist_ok=True)
    os.chmod(hub1_spool_dir, 0o777)
    os.chmod(hub2_spool_dir, 0o777)

    deploy_dir = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "deploy"))
    shipped_base_yml = os.path.join(deploy_dir, "docker-compose.yml")
    shipped_cluster_yml = os.path.join(deploy_dir, "profiles", "multi-instance.yml")
    shipped_nginx_yml = os.path.join(deploy_dir, "profiles", "nginx-ha.yml")
    for p in (shipped_base_yml, shipped_cluster_yml, shipped_nginx_yml):
        assert os.path.isfile(p), f"missing shipped compose file: {p}"

    abs_nmq_conf = os.path.abspath(nanomq_conf_template)
    abs_nginx_conf = os.path.abspath(nginx_conf_path)
    assert os.path.isfile(abs_nmq_conf), f"missing nanomq.conf template: {abs_nmq_conf}"
    assert os.path.isfile(abs_nginx_conf), f"missing nginx-ha.conf.example: {abs_nginx_conf}"

    ha_env_path = os.path.join(tmp_dir, "ha.env")
    override_compose_path = os.path.join(tmp_dir, "ha-override.yml")

    ha_env_lines = [
        f"ENV_FILE={ha_env_path}",
        f"IOT_HUB_NET={net_name}",
        f"IOT_HUB_DB_NET={db_net_name}",
        f"PG_CONTAINER={pg_container}",
        f"PG_DB={pg_db}",
        f"PG_USER={pg_user}",
        f"PG_PASSWORD={pg_pass}",
        f"PG_BIND=127.0.0.1:{pg_port}",
        f"IOT_HUB_CONTAINER={hub1_container}",
        f"IOT_HUB_2_CONTAINER={hub2_container}",
        f"NGINX_HA_CONTAINER={nginx_container}",
        f"NANOMQ_CONTAINER={nmq_container}",
        f"IOT_HUB_1_ADMIN_BIND=127.0.0.1:{hub1_admin_port}",
        f"IOT_HUB_1_HTTP_BIND=127.0.0.1:{hub1_http_port}",
        f"IOT_HUB_1_HTTPS_BIND=127.0.0.1:{hub1_https_port}",
        f"IOT_HUB_1_TCP_BIND=127.0.0.1:{hub1_tcp_port}",
        f"IOT_HUB_1_UDP_BIND=127.0.0.1:{hub1_udp_port}",
        f"IOT_HUB_1_JT808_BIND=127.0.0.1:{hub1_jt808_port}",
        f"IOT_HUB_1_NTRIP_BIND=127.0.0.1:{hub1_ntrip_port}",
        f"IOT_HUB_2_ADMIN_BIND=127.0.0.1:{hub2_admin_port}",
        f"IOT_HUB_2_HTTP_BIND=127.0.0.1:{hub2_http_port}",
        f"IOT_HUB_2_HTTPS_BIND=127.0.0.1:{hub2_https_port}",
        f"IOT_HUB_2_TCP_BIND=127.0.0.1:{hub2_tcp_port}",
        f"IOT_HUB_2_UDP_BIND=127.0.0.1:{hub2_udp_port}",
        f"IOT_HUB_2_JT808_BIND=127.0.0.1:{hub2_jt808_port}",
        f"IOT_HUB_2_NTRIP_BIND=127.0.0.1:{hub2_ntrip_port}",
        f"NGINX_ADMIN_BIND=127.0.0.1:{nginx_admin_port}",
        f"NGINX_HTTP_BIND=127.0.0.1:{nginx_http_port}",
        f"NGINX_HTTPS_BIND=127.0.0.1:{nginx_https_port}",
        f"NGINX_TCP_BIND=127.0.0.1:{nginx_tcp_port}",
        f"NGINX_UDP_BIND=127.0.0.1:{nginx_udp_port}",
        f"NGINX_JT808_BIND=127.0.0.1:{nginx_jt808_port}",
        f"NGINX_NTRIP_BIND=127.0.0.1:{nginx_ntrip_port}",
        f"NANOMQ_MQTT_BIND=127.0.0.1:{nmq_port}",
        f"NANOMQ_WS_BIND=127.0.0.1:{nmq_ws_port}",
        f"NANOMQ_API_BIND=127.0.0.1:{nmq_api_port}",
        f"IOT_PG_DSN=postgres://{pg_user}:{pg_pass}@postgres:5432/{pg_db}?sslmode=disable",
        "IOT_CLUSTER_PG_MAX_CONNS=16",
        "IOT_STORAGE_MODE=decoupled",
        "IOT_TIMESCALE_ENABLED=auto",
        "IOT_CLUSTER_SYNC_ENABLED=true",
        "IOT_MQTT_MODE=external",
        "IOT_MQTT_EXTERNAL_BROKER=tcp://nanomq:1883",
        "IOT_MQTT_EXTERNAL_GROUP=iot-hub",
        f"IOT_MQTT_EXTERNAL_USER={ingest_user}",
        f"IOT_MQTT_EXTERNAL_PASSWORD={ingest_pass}",
        f"IOT_MQTT_BROKER_WEBHOOK_SECRET={webhook_secret}",
        "IOT_MQTT_EXTERNAL_API_URL=http://nanomq:8081",
        "IOT_MQTT_EXTERNAL_API_USER=admin",
        f"IOT_MQTT_EXTERNAL_API_PASSWORD={nmq_api_pass}",
        "IOT_MQTT_EXTERNAL_CLEAN_SESSION=true",
        "IOT_MQTT_EXTERNAL_SPOOL_DIR=/app/spool",
        "IOT_MQTT_EXTERNAL_SPOOL_MODE=failover",
        "IOT_MQTT_EXTERNAL_SPOOL_MAX_BYTES=67108864",
        "IOT_MQTT_EXTERNAL_SPOOL_MAX_EVENTS=100000",
        "IOT_MQTT_EXTERNAL_SPOOL_GROUP_MAX=64",
        "IOT_MQTT_EXTERNAL_SPOOL_MIN_FREE_BYTES=0",
        "IOT_BUSINESS_ACK_ENABLED=false",
        "IOT_BUSINESS_ACK_BATCH_WINDOW=50ms",
        "IOT_BUSINESS_ACK_MAX_BATCH=100",
        "IOT_BUSINESS_ACK_QOS=1",
        "IOT_NANOMQ_AUTH_URL=http://nginx-ha:8088",
        "IOT_NANOMQ_PIN_AUTH_IP=false",
        "IOT_TRUSTED_PROXIES=127.0.0.1/32,10.0.0.0/8,172.16.0.0/12,192.168.0.0/16",
        "IOT_KMS_PROVIDER=local",
        f"IOT_MASTER_KEY={master_key}",
        "IOT_STRICT_REGISTRATION=true",
        "IOT_DEV_MODE=false",
        "IOT_ADMIN_USER=admin",
        f"IOT_ADMIN_PASSWORD={admin_pass}",
        f"IOT_ADMIN_API_TOKEN={admin_token}",
        f"IOT_READONLY_API_TOKEN={readonly_token}",
        "IOT_LOG_LEVEL=info",
    ]
    with open(ha_env_path, "w", encoding="utf-8", newline="\n") as ef:
        ef.write("\n".join(ha_env_lines) + "\n")

    # Preserve shipped depends_on chains so HA-2 boot order & nginx-ha config are exercised verbatim.
    override_yaml = f"""
services:
  postgres:
    image: {pg_image}
    restart: "no"
    healthcheck:
      interval: 2s
      timeout: 3s
      retries: 20

  iot-hub:
    image: {app_image}
    restart: "no"
    volumes: !override
      - {certs_dir}:/app/certs:ro
      - {hub1_spool_dir}:/app/spool
    healthcheck:
      test: ["CMD", "/app/iot-hub", "--healthcheck"]
      interval: 2s
      timeout: 3s
      retries: 20

  iot-hub-2:
    image: {app_image}
    restart: "no"
    volumes: !override
      - {certs_dir}:/app/certs:ro
      - {hub2_spool_dir}:/app/spool
    healthcheck:
      test: ["CMD", "/app/iot-hub", "--healthcheck"]
      interval: 2s
      timeout: 3s
      retries: 20

  nginx-ha:
    image: {nginx_image}
    restart: "no"
    volumes: !override
      - {abs_nginx_conf}:/etc/nginx/nginx.conf:ro
    healthcheck:
      test: ["CMD-SHELL", "nginx -t >/dev/null 2>&1 && (grep -q ':1F98 ' /proc/net/tcp /proc/net/tcp6 2>/dev/null || nc -z 127.0.0.1 8088)"]
      interval: 2s
      timeout: 3s
      retries: 20

  nanomq:
    image: {nanomq_image}
    restart: "no"
    volumes: !override
      - {abs_nmq_conf}:/etc/nanomq.conf:ro
      - {certs_dir}:/etc/nanomq-certs:ro
    healthcheck:
      test: ["CMD-SHELL", "grep -q ':075B ' /proc/net/tcp /proc/net/tcp6 2>/dev/null || nc -z 127.0.0.1 1883"]
      interval: 2s
      timeout: 3s
      retries: 20
"""
    with open(override_compose_path, "w", encoding="utf-8", newline="\n") as f:
        f.write(override_yaml.strip() + "\n")

    def _ha_compose_cmd(args_list, check=True, timeout=150):
        cmd = [
            "docker", "compose",
            "-p", project,
            "--env-file", ha_env_path,
            "--profile", "ext-broker",
            "-f", shipped_base_yml,
            "-f", shipped_cluster_yml,
            "-f", shipped_nginx_yml,
            "-f", override_compose_path,
        ] + list(args_list)
        return run_cmd(cmd, check=check, timeout=timeout)

    failed = False
    report = {
        "status": "RUNNING",
        "project": project,
        "nginx_image": nginx_image,
        "nanomq_image": nanomq_image,
        "nginx_conf": abs_nginx_conf,
    }
    admin_hdr = {"Authorization": f"Bearer {admin_token}"}
    pg_paused = False

    def _fetch_ha_spool(include_hub1=True, include_hub2=True):
        out = {}
        targets = []
        if include_hub1:
            targets.append(("hub1", hub1_admin))
        if include_hub2:
            targets.append(("hub2", hub2_admin))
        for name, base_url in targets:
            st, ov, _ = api_req(
                base_url,
                "GET",
                "/api/v1/admin/overview?fresh=1",
                headers=admin_hdr,
                expected_statuses=(200, 502, 503),
                timeout=10,
            )
            if st == 200:
                out[name] = ((ov.get("cluster") or {}).get("spool") or {})
        return out

    def _tcp_ingest_line(dev_id, dev_sec, msg_id, temp_val):
        s = socket.create_connection((nginx_tcp_host, nginx_tcp_port), timeout=10)
        try:
            s.settimeout(5.0)
            s.sendall(f"REG:{dev_id}:{dev_sec}\n".encode("utf-8"))
            reg_ack = s.recv(64).decode("utf-8", errors="replace")
            if "REG_OK" not in reg_ack:
                raise AssertionError(f"TCP REG failed via nginx-ha:{nginx_tcp_port}: {reg_ack!r}")
            line = json.dumps({"device_id": dev_id, "msg_id": msg_id, "temp": temp_val}) + "\n"
            s.sendall(line.encode("utf-8"))
            _ = s.recv(64)
        finally:
            try:
                s.close()
            except Exception:
                pass

    try:
        _ha_compose_cmd(["down", "-v"], check=False, timeout=90)

        log("Starting isolated HA cluster via shipped compose overlays (postgres + hub-1 + hub-2 + nginx-ha + nanomq)...")
        _ha_compose_cmd(["up", "-d"], timeout=180)

        wait_until(
            f"nginx-ha :{nginx_admin_port} healthz",
            lambda: api_req(nginx_admin, "GET", "/api/v1/healthz", expected_statuses=(200, 502, 503))[0] == 200,
            timeout=60,
            interval=0.5,
        )
        wait_until(
            f"nginx-ha :{nginx_http_port} healthz",
            lambda: api_req(nginx_http, "GET", "/healthz", expected_statuses=(200, 502, 503))[0] == 200,
            timeout=30,
            interval=0.5,
        )
        _wait_hub_subscribed(hub1_container, timeout=45)
        _wait_hub_subscribed(hub2_container, timeout=45)

        run_id = str(int(time.time()))

        # =====================================================================
        # HA-1: Nginx L7/L4 Ingress + Cookie CSRF + NanoMQ Auth/ACL via nginx-ha:8088
        # =====================================================================
        log(f"=== HA-1: Nginx L7/L4 Ingress (:{nginx_admin_port}/:{nginx_http_port}/:{nginx_tcp_port}) & Browser Cookie CSRF ===")
        _, ov_nginx, _ = api_req(nginx_admin, "GET", "/api/v1/admin/overview?fresh=1", headers=admin_hdr, expected_statuses=200)
        assert ov_nginx.get("version") == "v2.2.1", f"HA-1 unexpected version via nginx-ha: {ov_nginx}"

        # Browser Cookie CSRF E2E test through Nginx HA:
        # 1) POST /api/v1/admin/login captures iot_hub_session cookie
        # 2) Mismatched Origin is rejected with 403 csrf_rejected
        # 3) Matching Origin (http://127.0.0.1:<nginx_admin_port>) succeeds with 200 OK
        _, login_res, login_hdrs = api_req(
            nginx_admin, "POST", "/api/v1/admin/login",
            {"username": "admin", "password": admin_pass},
            expected_statuses=200,
        )
        assert login_res.get("username") == "admin", f"HA-1 login unexpected: {login_res}"
        set_cookie_raw = login_hdrs.get("set-cookie", "")
        session_cookie = ""
        for part in set_cookie_raw.split(";"):
            part = part.strip()
            if part.startswith("iot_hub_session="):
                session_cookie = part
                break
        assert session_cookie, f"HA-1 expected iot_hub_session Set-Cookie, got {login_hdrs}"

        _, csrf_bad, _ = api_req(
            nginx_admin, "POST", "/api/v1/admin/groups",
            {"name": f"csrf-bad-{run_id}"},
            headers={"Cookie": session_cookie, "Origin": "http://evil.example"},
            expected_statuses=403,
        )
        assert csrf_bad.get("code") == "csrf_rejected", f"HA-1 expected csrf_rejected, got {csrf_bad}"

        _, grp_ok, _ = api_req(
            nginx_admin, "POST", "/api/v1/admin/groups",
            {"name": f"ha-csrf-grp-{run_id}", "description": "nginx browser cookie csrf check"},
            headers={"Cookie": session_cookie, "Origin": nginx_admin},
            expected_statuses=200,
        )
        grp_id = grp_ok.get("id")
        assert grp_id, f"HA-1 expected created group id via session cookie + matching Origin, got {grp_ok}"
        api_req(
            nginx_admin, "DELETE", f"/api/v1/admin/groups/{grp_id}",
            headers={"Cookie": session_cookie, "Origin": nginx_admin},
            expected_statuses=200,
        )

        api_req(nginx_admin, "POST", "/api/v1/broker/auth", {"clientid": "x", "username": "x", "password": "y"}, expected_statuses=401)
        api_req(
            nginx_admin, "POST", "/api/v1/broker/acl",
            {"clientid": "x", "username": "x", "access": "1", "topic": "$SYS/#"},
            headers={"X-Broker-Secret": "wrong-secret"}, expected_statuses=401,
        )
        nmq_auth_b64 = base64.b64encode(f"admin:{nmq_api_pass}".encode()).decode()
        api_req(nmq_api_url, "GET", "/api/v4/brokers", headers={"Authorization": f"Basic {nmq_auth_b64}"}, expected_statuses=200)

        ha1_tbl = f"ha_ingress_{run_id}"
        _, ha1_prod, _ = api_req(nginx_admin, "POST", "/api/v1/admin/products", {
            "name": f"HA Ingress Product {run_id}",
            "default_codec": "mqtt_std",
            "table_name": ha1_tbl,
            "local_pg_enabled": True,
            "properties": [{"identifier": "temp", "name": "Temperature", "data_type": "decimal", "unit": "C"}],
        }, headers=admin_hdr, expected_statuses=200)
        ha1_prod_id = ha1_prod["id"]

        ha1_mqtt_dev = f"ha1-mq-{run_id}"
        ha1_http_dev = f"ha1-http-{run_id}"
        ha1_tcp_dev = f"ha1-tcp-{run_id}"
        ha1_secrets = {}
        for did, proto in ((ha1_mqtt_dev, "mqtt_std"), (ha1_http_dev, "http"), (ha1_tcp_dev, "tcp")):
            _, dr, _ = api_req(nginx_admin, "POST", "/api/v1/admin/devices", {
                "id": did, "product_id": ha1_prod_id, "name": did, "protocol": proto, "status": "active",
            }, headers=admin_hdr, expected_statuses=200)
            ha1_secrets[did] = dr["device_secret"]
        time.sleep(1.0)

        _, http_res, _ = api_req(nginx_http, "POST", "/api/v1/ingest", {
            "device_id": ha1_http_dev,
            "msg_id": f"ha1-http-{run_id}",
            "temp": 21.1,
        }, headers={"X-Device-Secret": ha1_secrets[ha1_http_dev]}, expected_statuses=200)
        assert http_res.get("local_pg_persisted") is True, f"HA-1 HTTP ingest unexpected: {http_res}"

        _tcp_ingest_line(ha1_tcp_dev, ha1_secrets[ha1_tcp_dev], f"ha1-tcp-{run_id}", 22.2)

        s_ha1, rc_ha1 = mqtt_connect(nmq_host, nmq_port, ha1_mqtt_dev, ha1_mqtt_dev, ha1_secrets[ha1_mqtt_dev])
        assert rc_ha1 == 0 and s_ha1 is not None, f"HA-1 MQTT auth via nginx-ha failed rc={rc_ha1}"
        try:
            ack_ha1 = mqtt_publish(s_ha1, f"devices/{ha1_mqtt_dev}/telemetry", json.dumps({
                "msg_id": f"ha1-mq-{run_id}", "temp": 23.3,
            }), qos=1, packet_id=1)
            assert len(ack_ha1) == 4 and ack_ha1[0] == 0x40, f"HA-1 expected PUBACK, got {ack_ha1!r}"
        finally:
            mqtt_disconnect(s_ha1)

        wait_until(
            "HA-1 HTTP+TCP+MQTT rows persisted in PG",
            lambda: int(pg_exec(pg_container, pg_user, pg_pass, pg_db, f"SELECT COUNT(*) FROM {ha1_tbl};")[1]) == 3,
            timeout=15,
        )
        log(f"HA-1 PASS: Nginx L7/L4 (:{nginx_admin_port}/:{nginx_http_port}/:{nginx_tcp_port}), Browser Cookie CSRF & NanoMQ Auth/ACL via nginx-ha:8088 verified (3/3 rows)")
        report["ha_1_ingress_and_auth"] = {
            "admin_port": nginx_admin_port,
            "http_port": nginx_http_port,
            "tcp_port": nginx_tcp_port,
            "mqtt_port": nmq_port,
            "browser_cookie_csrf_enforced": True,
            "pg_rows": 3,
        }

        # =====================================================================
        # HA-2: Active Hub Kill Failover + Cluster Rejoin
        # =====================================================================
        log("=== HA-2: Active Hub (hub-1) docker kill Failover -> hub-2 & Rejoin ===")
        ha2_dev = f"ha2-mq-{run_id}"
        _, ha2_dr, _ = api_req(nginx_admin, "POST", "/api/v1/admin/devices", {
            "id": ha2_dev, "product_id": ha1_prod_id, "name": ha2_dev, "protocol": "mqtt_std", "status": "active",
        }, headers=admin_hdr, expected_statuses=200)
        ha2_sec = ha2_dr["device_secret"]
        time.sleep(0.8)

        t_kill = time.monotonic()
        run_cmd(["docker", "kill", hub1_container], timeout=30)

        api_req(nginx_admin, "GET", "/api/v1/healthz", expected_statuses=200)
        api_req(nginx_http, "GET", "/healthz", expected_statuses=200)

        s_ha2, rc_ha2 = mqtt_connect(nmq_host, nmq_port, ha2_dev, ha2_dev, ha2_sec, timeout=15)
        assert rc_ha2 == 0 and s_ha2 is not None, f"HA-2 expected NanoMQ->nginx-ha->hub-2 CONNACK rc=0 after hub-1 kill, got rc={rc_ha2}"
        try:
            ack_ha2 = mqtt_publish(s_ha2, f"devices/{ha2_dev}/telemetry", json.dumps({
                "msg_id": f"ha2-mq-{run_id}", "temp": 31.4,
            }), qos=1, packet_id=10)
            assert len(ack_ha2) == 4 and ack_ha2[0] == 0x40, f"HA-2 expected PUBACK via hub-2, got {ack_ha2!r}"
        finally:
            mqtt_disconnect(s_ha2)

        _, http_ha2, _ = api_req(nginx_http, "POST", "/api/v1/ingest", {
            "device_id": ha1_http_dev,
            "msg_id": f"ha2-http-{run_id}",
            "temp": 32.5,
        }, headers={"X-Device-Secret": ha1_secrets[ha1_http_dev]}, expected_statuses=200)
        assert http_ha2.get("local_pg_persisted") is True, f"HA-2 HTTP failover ingest unexpected: {http_ha2}"

        wait_until(
            "HA-2 failover MQTT+HTTP rows landed in PG via hub-2",
            lambda: int(pg_exec(pg_container, pg_user, pg_pass, pg_db, f"SELECT COUNT(*) FROM {ha1_tbl};")[1]) == 5,
            timeout=15,
        )
        ha2_failover_rto_s = round(time.monotonic() - t_kill, 3)

        rejoin_ts = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        run_cmd(["docker", "start", hub1_container], timeout=45)
        wait_until(
            "hub-1 healthz after docker start",
            lambda: api_req(hub1_admin, "GET", "/api/v1/healthz", expected_statuses=(200, 503))[0] == 200,
            timeout=45,
            interval=0.5,
        )
        _wait_hub_subscribed(hub1_container, since_ts=rejoin_ts, timeout=30)

        wait_until(
            "hub-1 cluster bus connected before rejoin cache_reload check",
            lambda: (
                (api_req(hub1_admin, "GET", "/api/v1/admin/overview?fresh=1", headers=admin_hdr, expected_statuses=200)[1].get("cluster") or {}).get("connected")
                is True
            ),
            timeout=15,
            interval=0.4,
        )

        rejoin_dev = f"ha2-rejoin-{run_id}"
        _, rejoin_dr, _ = api_req(hub2_admin, "POST", "/api/v1/admin/devices", {
            "id": rejoin_dev, "product_id": ha1_prod_id, "name": rejoin_dev, "protocol": "http", "status": "active",
        }, headers=admin_hdr, expected_statuses=200)
        rejoin_sec = rejoin_dr["device_secret"]

        def _hub1_rejoin_synced():
            _, ov, _ = api_req(hub1_admin, "GET", "/api/v1/admin/overview?fresh=1", headers=admin_hdr, expected_statuses=200)
            cl = ov.get("cluster") or {}
            if cl.get("connected") is not True or int(cl.get("events_received", 0)) < 1:
                return False
            st_sh, _, _ = api_req(
                hub1_admin,
                "GET",
                f"/api/v1/admin/devices/{rejoin_dev}/shadow",
                headers=admin_hdr,
                expected_statuses=(200, 404),
            )
            if st_sh != 200:
                return False
            st_auth, _, _ = api_req(
                hub1_admin,
                "POST",
                "/api/v1/broker/auth",
                {"clientid": rejoin_dev, "username": rejoin_dev, "password": rejoin_sec},
                headers={"X-Broker-Secret": webhook_secret},
                expected_statuses=(200, 401),
            )
            return st_auth == 200

        wait_until(
            "hub-1 overview cluster connected & receives cache_reload from hub-2",
            _hub1_rejoin_synced,
            timeout=15,
            interval=0.4,
        )
        time.sleep(5.5)
        log(f"HA-2 PASS: hub-1 kill failover succeeded in {ha2_failover_rto_s}s; hub-1 rejoined $share/iot-hub/# + LISTEN/NOTIFY")
        report["ha_2_hub_kill_failover"] = {
            "failover_rto_s": ha2_failover_rto_s,
            "mqtt_auth_via_nginx_ha": True,
            "http_status": 200,
            "hub1_rejoined_shared_sub": True,
            "hub1_rejoined_listen_notify": True,
        }

        # =====================================================================
        # HA-3: Stage 2 DTU Business ACK Full Closure + NanoMQ Broker Restart
        # =====================================================================
        log("=== HA-3: Stage 2 DTU Business ACK (Mode 3) + PG Pause WAL + Dedup + NanoMQ Restart ===")
        ha3_ack_tbl = f"ha3_ack_{run_id}"
        ha3_leg_tbl = f"ha3_leg_{run_id}"
        ha3_ext_tbl = f"ha3_ext_{run_id}"
        pg_exec(
            pg_container, pg_user, pg_pass, pg_db,
            f"""
            CREATE TABLE IF NOT EXISTS {ha3_ext_tbl} (
                id BIGSERIAL PRIMARY KEY,
                device_id VARCHAR(64) NOT NULL,
                dedup_key VARCHAR(128) NOT NULL UNIQUE,
                temp DOUBLE PRECISION
            );
            """,
        )

        _, ha3_ack_prod, _ = api_req(hub1_admin, "POST", "/api/v1/admin/products", {
            "name": f"HA3 Business ACK Product {run_id}",
            "default_codec": "mqtt_std",
            "table_name": ha3_ack_tbl,
            "local_pg_enabled": True,
            "business_ack_enabled": True,
            "properties": [{"identifier": "temp", "name": "Temperature", "data_type": "decimal", "unit": "C"}],
        }, headers=admin_hdr, expected_statuses=200)
        ha3_ack_prod_id = ha3_ack_prod["id"]
        assert ha3_ack_prod.get("business_ack_enabled") is True, ha3_ack_prod

        _, ha3_leg_prod, _ = api_req(hub1_admin, "POST", "/api/v1/admin/products", {
            "name": f"HA3 Legacy Opt-Out Product {run_id}",
            "default_codec": "mqtt_std",
            "table_name": ha3_leg_tbl,
            "local_pg_enabled": True,
            "business_ack_enabled": False,
            "properties": [{"identifier": "temp", "name": "Temperature", "data_type": "decimal", "unit": "C"}],
        }, headers=admin_hdr, expected_statuses=200)
        ha3_leg_prod_id = ha3_leg_prod["id"]
        assert ha3_leg_prod.get("business_ack_enabled") is False, ha3_leg_prod

        ha3_ack_sink_id = f"ha3-ack-pgext-{run_id}"
        ha3_leg_sink_id = f"ha3-leg-pgext-{run_id}"
        for p_id, sid, rid in (
            (ha3_ack_prod_id, ha3_ack_sink_id, f"ha3-ack-rt-{run_id}"),
            (ha3_leg_prod_id, ha3_leg_sink_id, f"ha3-leg-rt-{run_id}"),
        ):
            api_req(hub1_admin, "POST", "/api/v1/admin/forwarding-rules", {
                "id": rid,
                "name": f"HA3 Mode3 {rid}",
                "product_id": p_id,
                "enabled": True,
                "new_sink": {
                    "id": sid,
                    "name": f"HA3 PG Ext {sid}",
                    "type": "pg_external",
                    "enabled": True,
                    "max_backlog_count": 10000,
                    "ttl_seconds": 3600,
                    "overflow_policy": "dead_letter",
                    "config": {
                        "host": "postgres",
                        "port": 5432,
                        "database": pg_db,
                        "user": pg_user,
                        "password": pg_pass,
                        "ssl_mode": "disable",
                        "schema": "public",
                        "table_name": ha3_ext_tbl,
                        "conflict_column": "dedup_key",
                        "field_mappings": [
                            {"target_column": "device_id", "source": "$device_id"},
                            {"target_column": "dedup_key", "source": "$dedup_key"},
                            {"target_column": "temp", "source": "temp"},
                        ],
                    },
                },
            }, headers=admin_hdr, expected_statuses=200)

        ha3_ack_dev = f"ha3-ack-dev-{run_id}"
        ha3_leg_dev = f"ha3-leg-dev-{run_id}"
        _, d_ack_r, _ = api_req(hub1_admin, "POST", "/api/v1/admin/devices", {
            "id": ha3_ack_dev, "product_id": ha3_ack_prod_id, "name": ha3_ack_dev, "protocol": "mqtt_std", "status": "active",
        }, headers=admin_hdr, expected_statuses=200)
        ha3_ack_sec = d_ack_r["device_secret"]

        _, d_leg_r, _ = api_req(hub1_admin, "POST", "/api/v1/admin/devices", {
            "id": ha3_leg_dev, "product_id": ha3_leg_prod_id, "name": ha3_leg_dev, "protocol": "mqtt_std", "status": "active",
        }, headers=admin_hdr, expected_statuses=200)
        ha3_leg_sec = d_leg_r["device_secret"]
        time.sleep(1.5)

        ha3_ack_topic = f"devices/{ha3_ack_dev}/telemetry/ack"
        ha3_leg_topic = f"devices/{ha3_leg_dev}/telemetry/ack"
        base_ts_ms = int(time.time() * 1000)
        expected_ha3_msgs = []

        # ---- HA-3a: Single + 5-msg burst Business ACK, legacy 0 ACKs, zero Hub echo loop ----
        _, ov1_pre3a, _ = api_req(hub1_admin, "GET", "/api/v1/admin/overview?fresh=1", headers=admin_hdr, expected_statuses=200)
        _, ov2_pre3a, _ = api_req(hub2_admin, "GET", "/api/v1/admin/overview?fresh=1", headers=admin_hdr, expected_statuses=200)
        rx_pre_3a = int((ov1_pre3a.get("stats") or {}).get("gateway_received", 0)) + int((ov2_pre3a.get("stats") or {}).get("gateway_received", 0))

        s_3a, rc_3a = mqtt_connect(nmq_host, nmq_port, ha3_ack_dev, ha3_ack_dev, ha3_ack_sec, keepalive=60, timeout=15)
        assert rc_3a == 0 and s_3a is not None, f"HA-3a connect failed rc={rc_3a}"
        try:
            in_3a = []
            in_qos_3a = []
            sub_3a = mqtt_subscribe(s_3a, ha3_ack_topic, qos=1, packet_id=1, inbound=in_3a, inbound_qos=in_qos_3a)
            assert sub_3a is not None and sub_3a < 0x80, f"HA-3a subscribe {ha3_ack_topic} failed rc={sub_3a!r}"

            s1_mid = f"ha3a-s1-{run_id}"
            s1_ts = base_ts_ms + 1000
            ack_pub1 = mqtt_publish(s_3a, f"devices/{ha3_ack_dev}/telemetry", json.dumps({
                "msg_id": s1_mid, "msg_ref": s1_mid, "ts": s1_ts, "temp": 25.1,
            }), qos=1, packet_id=2, inbound=in_3a, inbound_qos=in_qos_3a)
            assert len(ack_pub1) == 4 and ack_pub1[0] == 0x40
            expected_ha3_msgs.append((s1_mid, s1_ts))

            msgs_qos_s1 = mqtt_recv_publishes_qos(
                s_3a, wait_sec=6.0,
                stop_when=lambda m: s1_mid in _extract_ack_events([(t, pl) for t, pl, _ in m], ha3_ack_topic)[1],
                existing=in_qos_3a,
            )
            assert any(t == ha3_ack_topic and q == 1 for t, _, q in msgs_qos_s1), (
                f"HA-3a expected QoS=1 Business ACK when IOT_BUSINESS_ACK_QOS=1, got {msgs_qos_s1}"
            )
            msgs_s1 = [(t, pl) for t, pl, _ in msgs_qos_s1]
            objs_s1, ids_s1 = _extract_ack_events(msgs_s1, ha3_ack_topic)
            assert s1_mid in ids_s1, f"HA-3a missing single ACK for {s1_mid}: {msgs_s1}"
            assert objs_s1[0].get("status") == "ok" and objs_s1[0].get("persisted") is True and objs_s1[0].get("outbox_queued") is True, objs_s1[0]
            assert objs_s1[0].get("dedup") is False, objs_s1[0]

            in_burst = []
            in_qos_burst = []
            burst_mids = []
            for idx in range(5):
                mid = f"ha3a-b{idx}-{run_id}"
                ts_v = base_ts_ms + (2 + idx) * 1000
                burst_mids.append(mid)
                expected_ha3_msgs.append((mid, ts_v))
                pa = mqtt_publish(s_3a, f"devices/{ha3_ack_dev}/telemetry", json.dumps({
                    "msg_id": mid, "msg_ref": mid, "ts": ts_v, "temp": round(26.0 + idx * 0.2, 2),
                }), qos=1, packet_id=10 + idx, inbound=in_burst, inbound_qos=in_qos_burst)
                assert len(pa) == 4 and pa[0] == 0x40

            msgs_qos_burst = mqtt_recv_publishes_qos(
                s_3a, wait_sec=8.0,
                stop_when=lambda m: set(burst_mids).issubset(set(_extract_ack_events([(t, pl) for t, pl, _ in m], ha3_ack_topic)[1])),
                existing=in_qos_burst,
            )
            assert all(q == 1 for t, _, q in msgs_qos_burst if t == ha3_ack_topic), (
                f"HA-3a burst expected QoS=1 Business ACKs, got {msgs_qos_burst}"
            )
            msgs_burst = [(t, pl) for t, pl, _ in msgs_qos_burst]
            objs_burst, ids_burst = _extract_ack_events(msgs_burst, ha3_ack_topic)
            assert set(burst_mids).issubset(set(ids_burst)), f"HA-3a burst missing ACKs: got {ids_burst}, want {burst_mids}"
            for ao in objs_burst:
                assert ao.get("status") == "ok" and ao.get("persisted") is True and ao.get("outbox_queued") is True, ao
        finally:
            mqtt_disconnect(s_3a)

        s_leg, rc_leg = mqtt_connect(nmq_host, nmq_port, ha3_leg_dev, ha3_leg_dev, ha3_leg_sec, timeout=15)
        assert rc_leg == 0 and s_leg is not None
        try:
            in_leg = []
            sub_leg = mqtt_subscribe(s_leg, ha3_leg_topic, qos=1, packet_id=20, inbound=in_leg)
            assert sub_leg is not None and sub_leg < 0x80
            pa_leg = mqtt_publish(s_leg, f"devices/{ha3_leg_dev}/telemetry", json.dumps({
                "msg_id": f"ha3a-leg-{run_id}", "ts": base_ts_ms + 9000, "temp": 20.5,
            }), qos=1, packet_id=21, inbound=in_leg)
            assert len(pa_leg) == 4 and pa_leg[0] == 0x40
            msgs_leg = mqtt_recv_publishes(s_leg, wait_sec=1.5, existing=in_leg)
            assert len(msgs_leg) == 0, f"HA-3a legacy product must receive 0 ACKs, got {msgs_leg}"
        finally:
            mqtt_disconnect(s_leg)

        wait_until(
            "HA-3a 6/6 ack_prod & 1/1 legacy_prod persisted in PG & sys_outbox",
            lambda: (
                int(pg_exec(pg_container, pg_user, pg_pass, pg_db, f"SELECT COUNT(*) FROM {ha3_ack_tbl} WHERE device_id='{ha3_ack_dev}';")[1]) == 6
                and int(pg_exec(pg_container, pg_user, pg_pass, pg_db, f"SELECT COUNT(*) FROM sys_outbox WHERE sink_id='{ha3_ack_sink_id}' AND device_id='{ha3_ack_dev}';")[1]) == 6
                and int(pg_exec(pg_container, pg_user, pg_pass, pg_db, f"SELECT COUNT(*) FROM {ha3_leg_tbl} WHERE device_id='{ha3_leg_dev}';")[1]) == 1
            ),
            timeout=15,
        )
        time.sleep(0.5)
        _, ov1_post3a, _ = api_req(hub1_admin, "GET", "/api/v1/admin/overview?fresh=1", headers=admin_hdr, expected_statuses=200)
        _, ov2_post3a, _ = api_req(hub2_admin, "GET", "/api/v1/admin/overview?fresh=1", headers=admin_hdr, expected_statuses=200)
        rx_delta_3a = (int((ov1_post3a.get("stats") or {}).get("gateway_received", 0)) + int((ov2_post3a.get("stats") or {}).get("gateway_received", 0))) - rx_pre_3a
        assert rx_delta_3a == 7, f"HA-3a echo-loop check: expected exactly 7 gateway_received (6+1), got {rx_delta_3a}"
        log(f"HA-3a PASS: 6/6 Mode 3 Business ACKs (single+burst, frames={len(objs_s1) + len(objs_burst)}), legacy=0 ACKs, echo_loop=0")

        # ---- HA-3b: PG pause -> 0 ACKs while paused -> PG unpause -> WAL replay 3/3 + 3 ACKs ----
        ha3b_msgs = [(f"ha3b-{i}-{run_id}", base_ts_ms + (20 + i) * 1000) for i in range(3)]
        s_3b, rc_3b = mqtt_connect(nmq_host, nmq_port, ha3_ack_dev, ha3_ack_dev, ha3_ack_sec, keepalive=60, timeout=15)
        assert rc_3b == 0 and s_3b is not None
        try:
            in_3b = []
            sub_3b = mqtt_subscribe(s_3b, ha3_ack_topic, qos=1, packet_id=30, inbound=in_3b)
            assert sub_3b is not None and sub_3b < 0x80

            try:
                log("HA-3b: pausing PG -> sending 3 QoS1 msgs -> asserting 0 Business ACKs while PG paused...")
                run_cmd(["docker", "pause", pg_container], timeout=30)
                pg_paused = True

                for idx, (mid, ts_v) in enumerate(ha3b_msgs):
                    pa = mqtt_publish(s_3b, f"devices/{ha3_ack_dev}/telemetry", json.dumps({
                        "msg_id": mid, "msg_ref": mid, "ts": ts_v, "temp": round(28.0 + idx * 0.3, 2),
                    }), qos=1, packet_id=31 + idx, inbound=in_3b)
                    assert len(pa) == 4 and pa[0] == 0x40

                wait_until(
                    "HA-3b WAL spool buffers all 3 msgs while PG paused",
                    lambda: sum(int(s.get("pending_events", 0)) for s in _fetch_ha_spool().values()) == 3,
                    timeout=25,
                    interval=0.5,
                )
                paused_acks = mqtt_recv_publishes(s_3b, wait_sec=1.5, existing=in_3b)
                assert len(paused_acks) == 0, f"HA-3b must receive 0 Business ACKs while PG is paused, got {paused_acks}"
            finally:
                if pg_paused:
                    run_cmd(["docker", "unpause", pg_container], check=False, timeout=30)
                    pg_paused = False

            wait_until(
                "PG ready after HA-3b unpause",
                lambda: pg_exec(pg_container, pg_user, pg_pass, pg_db, "SELECT 1;", check=False)[0] == 0,
                timeout=15,
                interval=0.5,
            )
            expected_ha3_msgs.extend(ha3b_msgs)

            msgs_3b_after = mqtt_recv_publishes(
                s_3b, wait_sec=25.0,
                stop_when=lambda m: {mid for mid, _ in ha3b_msgs}.issubset(set(_extract_ack_events(m, ha3_ack_topic)[1])),
            )
            objs_3b, ids_3b = _extract_ack_events(msgs_3b_after, ha3_ack_topic)
            assert {mid for mid, _ in ha3b_msgs}.issubset(set(ids_3b)), f"HA-3b missing WAL-replay Business ACKs: got {ids_3b}"
            for ao in objs_3b:
                assert ao.get("status") == "ok" and ao.get("persisted") is True and ao.get("outbox_queued") is True, ao
        finally:
            mqtt_disconnect(s_3b)

        ok_3b, msg_3b = _reconcile_cl5_messages(
            pg_container, pg_user, pg_pass, pg_db, ha3_ack_tbl, ha3_ack_sink_id, ha3_ack_dev,
            [(mid, ts_v, 0.0, 0) for mid, ts_v in expected_ha3_msgs], "HA-3b",
        )
        assert ok_3b, msg_3b
        log("HA-3b PASS: 0 ACKs while PG paused; PG unpaused -> WAL replayed 3/3 to PG & sys_outbox + 3/3 Business ACKs delivered")

        # ---- HA-3c: Re-publish already-committed msg_id+ts -> 0 dupes + dedup=True ACK ----
        dup_mid, dup_ts = ha3b_msgs[0]
        s_3c, rc_3c = mqtt_connect(nmq_host, nmq_port, ha3_ack_dev, ha3_ack_dev, ha3_ack_sec, timeout=15)
        assert rc_3c == 0 and s_3c is not None
        try:
            in_3c = []
            sub_3c = mqtt_subscribe(s_3c, ha3_ack_topic, qos=1, packet_id=40, inbound=in_3c)
            assert sub_3c is not None and sub_3c < 0x80
            pa_3c = mqtt_publish(s_3c, f"devices/{ha3_ack_dev}/telemetry", json.dumps({
                "msg_id": dup_mid, "msg_ref": dup_mid, "ts": dup_ts, "temp": 28.0,
            }), qos=1, packet_id=41, inbound=in_3c)
            assert len(pa_3c) == 4 and pa_3c[0] == 0x40
            msgs_3c = mqtt_recv_publishes(
                s_3c, wait_sec=6.0,
                stop_when=lambda m: dup_mid in _extract_ack_events(m, ha3_ack_topic)[1],
                existing=in_3c,
            )
            objs_3c, ids_3c = _extract_ack_events(msgs_3c, ha3_ack_topic)
            assert dup_mid in ids_3c, f"HA-3c expected dedup ACK for {dup_mid}, got {msgs_3c}"
            assert objs_3c[0].get("dedup") is True and objs_3c[0].get("status") == "ok", objs_3c[0]
        finally:
            mqtt_disconnect(s_3c)

        time.sleep(1.0)
        ok_3c, msg_3c = _reconcile_cl5_messages(
            pg_container, pg_user, pg_pass, pg_db, ha3_ack_tbl, ha3_ack_sink_id, ha3_ack_dev,
            [(mid, ts_v, 0.0, 0) for mid, ts_v in expected_ha3_msgs], "HA-3c",
        )
        assert ok_3c, msg_3c
        log("HA-3c PASS: duplicate msg_id+ts retry produced 0 PG/sys_outbox dupes and returned Business ACK dedup=True")

        # ---- HA-3d: NanoMQ Broker Restart + Both Hubs Auto-Reconnect + DTU Retry Closure ----
        log("HA-3d: docker restart nanomq mid-stream -> verify hub-1 & hub-2 Paho v1.5.1 reconnect -> DTU retry reconciliation...")
        pre_retry_mid = f"ha3d-pre-{run_id}"
        pre_retry_ts = base_ts_ms + 30000
        s_3d_pre, rc_3d_pre = mqtt_connect(nmq_host, nmq_port, ha3_ack_dev, ha3_ack_dev, ha3_ack_sec, timeout=15)
        assert rc_3d_pre == 0 and s_3d_pre is not None
        try:
            pa_pre = mqtt_publish(s_3d_pre, f"devices/{ha3_ack_dev}/telemetry", json.dumps({
                "msg_id": pre_retry_mid, "msg_ref": pre_retry_mid, "ts": pre_retry_ts, "temp": 29.0,
            }), qos=1, packet_id=50)
            assert len(pa_pre) == 4 and pa_pre[0] == 0x40
        finally:
            mqtt_disconnect(s_3d_pre)
        expected_ha3_msgs.append((pre_retry_mid, pre_retry_ts))

        wait_until(
            "HA-3d pre-restart msg committed before nanomq restart",
            lambda: int(pg_exec(pg_container, pg_user, pg_pass, pg_db,
                                f"SELECT COUNT(*) FROM {ha3_ack_tbl} WHERE device_id='{ha3_ack_dev}' AND extra->>'msg_ref'='{pre_retry_mid}';")[1]) == 1,
            timeout=15,
        )

        nmq_restart_ts = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        run_cmd(["docker", "restart", nmq_container], timeout=60)
        wait_until(
            f"nanomq MQTT :{nmq_port} reachable after restart",
            lambda: (lambda r: (mqtt_disconnect(r[0]) if r[0] else None) or r[1] == 0)(mqtt_connect(nmq_host, nmq_port, f"{ha3_ack_dev}-probe", ha3_ack_dev, ha3_ack_sec, timeout=5)),
            timeout=30,
            interval=0.5,
        )
        _wait_hub_subscribed(hub1_container, since_ts=nmq_restart_ts, timeout=30)
        _wait_hub_subscribed(hub2_container, since_ts=nmq_restart_ts, timeout=30)

        for hname in (hub1_container, hub2_container):
            _, hout, herr = run_cmd(["docker", "logs", hname], check=False)
            hlogs = hout + "\n" + herr
            for bad_pat in ("panic:", "fatal error:", "runtime error:", "DATA RACE"):
                assert bad_pat not in hlogs, f"HA-3d {hname} log contained {bad_pat!r} after nanomq restart"

        retry_queue = [
            (pre_retry_mid, pre_retry_ts, 29.0),
            (f"ha3d-new0-{run_id}", base_ts_ms + 31000, 29.5),
            (f"ha3d-new1-{run_id}", base_ts_ms + 32000, 29.9),
        ]
        expected_ha3_msgs.extend((m, t) for m, t, _ in retry_queue[1:])

        s_3d, rc_3d = mqtt_connect(nmq_host, nmq_port, ha3_ack_dev, ha3_ack_dev, ha3_ack_sec, keepalive=60, timeout=15)
        assert rc_3d == 0 and s_3d is not None
        try:
            in_3d = []
            sub_3d = mqtt_subscribe(s_3d, ha3_ack_topic, qos=1, packet_id=60, inbound=in_3d)
            assert sub_3d is not None and sub_3d < 0x80
            for idx, (mid, ts_v, temp_v) in enumerate(retry_queue):
                pa_r = mqtt_publish(s_3d, f"devices/{ha3_ack_dev}/telemetry", json.dumps({
                    "msg_id": mid, "msg_ref": mid, "ts": ts_v, "temp": temp_v,
                }), qos=1, packet_id=61 + idx, inbound=in_3d)
                assert len(pa_r) == 4 and pa_r[0] == 0x40
            msgs_3d = mqtt_recv_publishes(
                s_3d, wait_sec=10.0,
                stop_when=lambda m: {mid for mid, _, _ in retry_queue}.issubset(set(_extract_ack_events(m, ha3_ack_topic)[1])),
                existing=in_3d,
            )
            _, ids_3d = _extract_ack_events(msgs_3d, ha3_ack_topic)
            assert {mid for mid, _, _ in retry_queue}.issubset(set(ids_3d)), (
                f"HA-3d missing Business ACKs after nanomq restart: got {ids_3d}, want {[m for m, _, _ in retry_queue]}"
            )
        finally:
            mqtt_disconnect(s_3d)

        wait_until(
            "HA-3d 12/12 msg_id reconciliation in PG & sys_outbox (0 loss, 0 dupes)",
            lambda: _reconcile_cl5_messages(
                pg_container, pg_user, pg_pass, pg_db, ha3_ack_tbl, ha3_ack_sink_id, ha3_ack_dev,
                [(mid, ts_v, 0.0, 0) for mid, ts_v in expected_ha3_msgs], "HA-3d",
            )[0],
            timeout=20,
            interval=0.5,
        )
        log(f"HA-3d PASS: NanoMQ restarted, hub-1 & hub-2 auto-reconnected (0 panics), {len(expected_ha3_msgs)}/{len(expected_ha3_msgs)} reconciled & all Business ACKs closed")

        # ---- HA-3e: 201-point Shared msg_id Atomic Failure -> 0 Premature ACKs -> Recovery -> 1 Success ACK ----
        log("HA-3e: updating sink max_backlog_count=200 (reject) -> publishing 201-point shared msg_id packet...")
        sink_cfg_reject = {
            "id": ha3_ack_sink_id,
            "name": f"HA3 PG Ext {ha3_ack_sink_id}",
            "type": "pg_external",
            "enabled": True,
            "max_backlog_count": 200,
            "ttl_seconds": 3600,
            "overflow_policy": "reject",
            "config": {
                "host": "postgres",
                "port": 5432,
                "database": pg_db,
                "user": pg_user,
                "password": pg_pass,
                "ssl_mode": "disable",
                "schema": "public",
                "table_name": ha3_ext_tbl,
                "conflict_column": "dedup_key",
                "field_mappings": [
                    {"target_column": "device_id", "source": "$device_id"},
                    {"target_column": "dedup_key", "source": "$dedup_key"},
                    {"target_column": "temp", "source": "temp"},
                ],
            },
        }
        api_req(hub1_admin, "PUT", f"/api/v1/admin/sinks/{ha3_ack_sink_id}", sink_cfg_reject, headers=admin_hdr, expected_statuses=200)
        time.sleep(1.2)  # propagate sink_reload across replicas

        ha3e_mid = f"ha3e-201-{run_id}"
        ha3e_pts = [{"ts": base_ts_ms + (50 + i) * 1000, "temp": round(21.0 + i * 0.01, 2)} for i in range(201)]
        s_3e, rc_3e = mqtt_connect(nmq_host, nmq_port, ha3_ack_dev, ha3_ack_dev, ha3_ack_sec, keepalive=60, timeout=15)
        assert rc_3e == 0 and s_3e is not None, f"HA-3e connect failed rc={rc_3e}"
        try:
            in_3e = []
            in_qos_3e = []
            sub_3e = mqtt_subscribe(s_3e, ha3_ack_topic, qos=1, packet_id=75, inbound=in_3e, inbound_qos=in_qos_3e)
            assert sub_3e is not None and sub_3e < 0x80
            pa_3e = mqtt_publish(
                s_3e,
                f"devices/{ha3_ack_dev}/telemetry",
                json.dumps({"msg_id": ha3e_mid, "points": ha3e_pts}),
                qos=1,
                packet_id=76,
                inbound=in_3e,
                inbound_qos=in_qos_3e,
            )
            assert len(pa_3e) == 4 and pa_3e[0] == 0x40

            wait_until(
                "HA-3e 201-point packet held in WAL pending_events == 201 while max_backlog_count=200",
                lambda: sum(int(s.get("pending_events", 0)) for s in _fetch_ha_spool().values()) == 201,
                timeout=20,
                interval=0.4,
            )
            premature = mqtt_recv_publishes_qos(s_3e, wait_sec=2.5, existing=in_qos_3e)
            _, premature_ids = _extract_ack_events([(t, pl) for t, pl, _ in premature], ha3_ack_topic)
            assert ha3e_mid not in premature_ids, f"HA-3e must emit 0 premature Business ACKs before recovery, got {premature}"
            _, cnt_before_3e, _ = pg_exec(
                pg_container, pg_user, pg_pass, pg_db,
                f"SELECT COUNT(*) FROM {ha3_ack_tbl} WHERE device_id='{ha3_ack_dev}';",
            )
            assert int(cnt_before_3e) == len(expected_ha3_msgs), (
                f"HA-3e point 201 reject must roll back atomically (expected {len(expected_ha3_msgs)} rows, got {cnt_before_3e})"
            )

            sink_cfg_allow = dict(sink_cfg_reject)
            sink_cfg_allow["max_backlog_count"] = 500
            api_req(hub1_admin, "PUT", f"/api/v1/admin/sinks/{ha3_ack_sink_id}", sink_cfg_allow, headers=admin_hdr, expected_statuses=200)

            msgs_3e_after = mqtt_recv_publishes_qos(
                s_3e, wait_sec=20.0,
                stop_when=lambda m: ha3e_mid in _extract_ack_events([(t, pl) for t, pl, _ in m], ha3_ack_topic)[1],
                existing=premature,
            )
            # Listen briefly to assert no duplicate second ACK arrives for the shared msg_id
            msgs_3e_after = mqtt_recv_publishes_qos(s_3e, wait_sec=1.2, existing=msgs_3e_after)
            objs_3e, ids_3e = _extract_ack_events([(t, pl) for t, pl, _ in msgs_3e_after], ha3_ack_topic)
            ha3e_hits = [o for o in objs_3e if o.get("msg_id") == ha3e_mid or ha3e_mid in (o.get("acked") or [])]
            assert len(ha3e_hits) == 1, f"HA-3e expected exactly 1 Business ACK after 201-point recovery, got {ha3e_hits}"
            assert ha3e_hits[0].get("status") == "ok" and ha3e_hits[0].get("persisted") is True, ha3e_hits[0]
            assert any(t == ha3_ack_topic and q == 1 for t, _, q in msgs_3e_after), msgs_3e_after
        finally:
            mqtt_disconnect(s_3e)

        want_201_total = len(expected_ha3_msgs) + 201
        wait_until(
            f"HA-3e all 201 points committed (total={want_201_total} in PG & sys_outbox)",
            lambda: (
                int(pg_exec(pg_container, pg_user, pg_pass, pg_db, f"SELECT COUNT(*) FROM {ha3_ack_tbl} WHERE device_id='{ha3_ack_dev}';")[1]) == want_201_total
                and int(pg_exec(pg_container, pg_user, pg_pass, pg_db, f"SELECT COUNT(*) FROM sys_outbox WHERE sink_id='{ha3_ack_sink_id}' AND device_id='{ha3_ack_dev}';")[1]) == want_201_total
                and sum(int(s.get("pending_events", 0)) for s in _fetch_ha_spool().values()) == 0
            ),
            timeout=25,
            interval=0.5,
        )
        log(f"HA-3e PASS: 201-point shared msg_id rejected atomically at limit=200 (0 premature ACKs), then committed 201/201 with exactly 1 success ACK")

        # ---- HA-3f: Multiple Cloud Reply Topics (/sys/, $oc/, $thing/down/) with QoS=1 Business ACKs ----
        log("HA-3f: verifying QoS=1 Business ACKs on Aliyun /sys/, Huawei $oc/, and TxIOT $thing/down/ reply topics...")
        ha3f_tbl = f"ha3f_cloud_{run_id}"
        _, ha3f_prod, _ = api_req(hub1_admin, "POST", "/api/v1/admin/products", {
            "name": f"HA3f Cloud Reply Product {run_id}",
            "default_codec": "mqtt_std",
            "table_name": ha3f_tbl,
            "local_pg_enabled": True,
            "business_ack_enabled": True,
            "properties": [{"identifier": "temp", "name": "Temperature", "data_type": "decimal", "unit": "C"}],
        }, headers=admin_hdr, expected_statuses=200)
        ha3f_prod_id = ha3f_prod["id"]

        ha3f_ali_dev = f"ha3f-ali-{run_id}"
        ha3f_hw_dev = f"ha3f-hw-{run_id}"
        ha3f_tx_dev = f"ha3f-tx-{run_id}"
        ha3f_secs = {}
        for did, proto in ((ha3f_ali_dev, "aliyun"), (ha3f_hw_dev, "huaweicloud"), (ha3f_tx_dev, "txiot")):
            _, dr, _ = api_req(hub1_admin, "POST", "/api/v1/admin/devices", {
                "id": did, "product_id": ha3f_prod_id, "name": did, "protocol": proto, "status": "active",
            }, headers=admin_hdr, expected_statuses=200)
            ha3f_secs[did] = dr["device_secret"]
        time.sleep(1.2)

        cloud_ack_results = {}
        cloud_cases = [
            (
                "aliyun",
                ha3f_ali_dev,
                ha3f_ali_dev,
                ha3f_ali_dev,
                ha3f_secs[ha3f_ali_dev],
                f"/sys/{ha3f_prod_id}/{ha3f_ali_dev}/thing/event/property/post_reply",
                f"/sys/{ha3f_prod_id}/{ha3f_ali_dev}/thing/event/property/post",
                f"ha3f-ali-mid-{run_id}",
                {"id": f"ha3f-ali-mid-{run_id}", "version": "1.0", "params": {"temp": 24.1}, "method": "thing.event.property.post"},
            ),
            (
                "huaweicloud",
                ha3f_hw_dev,
                ha3f_hw_dev,
                ha3f_hw_dev,
                ha3f_secs[ha3f_hw_dev],
                f"$oc/devices/{ha3f_hw_dev}/sys/properties/report/response/#",
                f"$oc/devices/{ha3f_hw_dev}/sys/properties/report",
                f"ha3f-hw-mid-{run_id}",
                {"msg_id": f"ha3f-hw-mid-{run_id}", "services": [{"service_id": "env", "properties": {"temp": 24.2}}]},
            ),
            (
                "txiot",
                ha3f_tx_dev,
                ha3f_tx_dev,
                ha3f_tx_dev,
                ha3f_secs[ha3f_tx_dev],
                f"$thing/down/property/{ha3f_prod_id}/{ha3f_tx_dev}",
                f"$thing/up/property/{ha3f_prod_id}/{ha3f_tx_dev}",
                f"ha3f-tx-mid-{run_id}",
                {"method": "report", "clientToken": f"ha3f-tx-mid-{run_id}", "params": {"temp": 24.3}},
            ),
        ]
        for cname_proto, dev_id, cid, uname, pwd, sub_topic, pub_topic, mid, body_obj in cloud_cases:
            s_c, rc_c = mqtt_connect(nmq_host, nmq_port, cid, uname, pwd, keepalive=30, timeout=15)
            assert rc_c == 0 and s_c is not None, f"HA-3f {cname_proto} connect failed rc={rc_c}"
            try:
                in_c = []
                in_qc = []
                sub_rc = mqtt_subscribe(s_c, sub_topic, qos=1, packet_id=80, inbound=in_c, inbound_qos=in_qc)
                assert sub_rc is not None and sub_rc < 0x80, f"HA-3f {cname_proto} subscribe {sub_topic} failed rc={sub_rc!r}"
                pa_c = mqtt_publish(s_c, pub_topic, json.dumps(body_obj), qos=1, packet_id=81, inbound=in_c, inbound_qos=in_qc)
                assert len(pa_c) == 4 and pa_c[0] == 0x40
                got_c = mqtt_recv_publishes_qos(
                    s_c, wait_sec=8.0,
                    stop_when=lambda m, exp_mid=mid: any(exp_mid in pl or exp_mid in t for t, pl, _ in m),
                    existing=in_qc,
                )
                assert got_c, f"HA-3f {cname_proto} expected Business ACK on {sub_topic}, got none"
                ack_topic, ack_pl, ack_qos = got_c[0]
                assert ack_qos == 1, f"HA-3f {cname_proto} expected QoS=1 Business ACK, got qos={ack_qos}"
                if cname_proto == "huaweicloud":
                    assert f"request_id={mid}" in ack_topic, f"HA-3f expected Huawei request_id in topic: {ack_topic}"
                ack_json = json.loads(ack_pl)
                assert (
                    ack_json.get("id") == mid
                    or ack_json.get("msg_id") == mid
                    or ack_json.get("clientToken") == mid
                    or mid in (ack_json.get("acked") or [])
                ), f"HA-3f {cname_proto} unexpected ACK payload on {ack_topic}: {ack_json}"
                cloud_ack_results[cname_proto] = {"reply_topic": ack_topic, "qos": ack_qos}
            finally:
                mqtt_disconnect(s_c)
        log(f"HA-3f PASS: QoS=1 Business ACKs verified across Aliyun (/sys/), Huawei ($oc/), and TxIOT ($thing/down/): {cloud_ack_results}")

        report["ha_3_business_ack_and_nanomq_restart"] = {
            "ha_3a_single_and_burst_6_acked": True,
            "ha_3a_ack_qos": 1,
            "ha_3a_legacy_opt_out_acks": 0,
            "ha_3a_echo_loop_events": 0,
            "ha_3b_pg_paused_acks": 0,
            "ha_3b_wal_replayed_acked": 3,
            "ha_3c_dedup_retry_acked": True,
            "ha_3c_duplicate_rows": 0,
            "ha_3d_nanomq_restart_reconciled": f"{len(expected_ha3_msgs)}/{len(expected_ha3_msgs)}",
            "ha_3d_hub_panics": 0,
            "ha_3e_201_point_atomic_reject_then_single_ack": True,
            "ha_3f_cloud_reply_topics_qos1": cloud_ack_results,
        }

        # =====================================================================
        # HA-4: Nginx HA Restart & Recreated Container IP Dynamic Routing (Resolver)
        # =====================================================================
        log("=== HA-4: docker restart nginx-ha + force-recreate iot-hub IP routing ===")
        t_nginx = time.monotonic()
        run_cmd(["docker", "restart", nginx_container], timeout=60)
        wait_until(
            f"nginx-ha :{nginx_admin_port} healthz after restart",
            lambda: api_req(nginx_admin, "GET", "/api/v1/healthz", expected_statuses=(200, 502, 503))[0] == 200,
            timeout=30,
            interval=0.3,
        )
        wait_until(
            f"nginx-ha :{nginx_http_port} healthz after restart",
            lambda: api_req(nginx_http, "GET", "/healthz", expected_statuses=(200, 502, 503))[0] == 200,
            timeout=15,
            interval=0.3,
        )
        ha4_rto_s = round(time.monotonic() - t_nginx, 3)

        # Force-recreate iot-hub while iot-hub-2 is stopped so Nginx DNS resolver must re-resolve new iot-hub IP
        _, old_hub1_ip, _ = run_cmd(["docker", "inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}", hub1_container])
        _ha_compose_cmd(["stop", "iot-hub-2"], timeout=60)
        try:
            recreate_ts = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            _ha_compose_cmd(["up", "-d", "--no-deps", "--force-recreate", "iot-hub"], timeout=120)
            wait_until(
                "recreated iot-hub healthz directly",
                lambda: api_req(hub1_admin, "GET", "/api/v1/healthz", expected_statuses=(200, 503))[0] == 200,
                timeout=45,
                interval=0.4,
            )
            _wait_hub_subscribed(hub1_container, since_ts=recreate_ts, timeout=30)
            _, new_hub1_ip, _ = run_cmd(["docker", "inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}", hub1_container])

            wait_until(
                "nginx-ha resolves recreated iot-hub IP (Admin :8088 + HTTP :8090)",
                lambda: (
                    api_req(nginx_admin, "GET", "/api/v1/admin/overview?fresh=1", headers=admin_hdr, expected_statuses=(200, 502, 503))[0] == 200
                    and api_req(nginx_http, "GET", "/healthz", expected_statuses=(200, 502, 503))[0] == 200
                ),
                timeout=30,
                interval=0.5,
            )
            _, http_ha4, _ = api_req(nginx_http, "POST", "/api/v1/ingest", {
                "device_id": ha1_http_dev,
                "msg_id": f"ha4-http-{run_id}",
                "temp": 33.3,
            }, headers={"X-Device-Secret": ha1_secrets[ha1_http_dev]}, expected_statuses=200)
            assert http_ha4.get("local_pg_persisted") is True, http_ha4

            ha4_mq_dev = f"ha4-mq-{run_id}"
            _, ha4_dr, _ = api_req(nginx_admin, "POST", "/api/v1/admin/devices", {
                "id": ha4_mq_dev, "product_id": ha1_prod_id, "name": ha4_mq_dev, "protocol": "mqtt_std", "status": "active",
            }, headers=admin_hdr, expected_statuses=200)
            ha4_sec = ha4_dr["device_secret"]
            time.sleep(0.8)

            s_ha4, rc_ha4 = mqtt_connect(nmq_host, nmq_port, ha4_mq_dev, ha4_mq_dev, ha4_sec, timeout=15)
            assert rc_ha4 == 0 and s_ha4 is not None, f"HA-4 fresh MQTT auth via nginx-ha failed rc={rc_ha4}"
            try:
                pa_ha4 = mqtt_publish(s_ha4, f"devices/{ha4_mq_dev}/telemetry", json.dumps({
                    "msg_id": f"ha4-mq-{run_id}", "temp": 34.4,
                }), qos=1, packet_id=70)
                assert len(pa_ha4) == 4 and pa_ha4[0] == 0x40
            finally:
                mqtt_disconnect(s_ha4)

            wait_until(
                "HA-4 HTTP+MQTT rows persisted in PG via recreated iot-hub",
                lambda: int(pg_exec(pg_container, pg_user, pg_pass, pg_db, f"SELECT COUNT(*) FROM {ha1_tbl} WHERE device_id='{ha4_mq_dev}';")[1]) == 1,
                timeout=15,
            )
        finally:
            hub2_re_ts = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            _ha_compose_cmd(["up", "-d", "--no-deps", "iot-hub-2"], timeout=90)
            wait_until("hub-2 healthz restored after HA-4", lambda: api_req(hub2_admin, "GET", "/api/v1/healthz", expected_statuses=(200, 503))[0] == 200, timeout=45, interval=0.5)
            _wait_hub_subscribed(hub2_container, since_ts=hub2_re_ts, timeout=30)

        log(f"HA-4 PASS: nginx-ha recovered in {ha4_rto_s}s; recreated iot-hub ({old_hub1_ip.strip()} -> {new_hub1_ip.strip()}) routing, Admin, HTTP & fresh MQTT Auth/ACL verified")
        report["ha_4_nginx_restart"] = {
            "recovery_rto_s": ha4_rto_s,
            "admin_port": nginx_admin_port,
            "http_port": nginx_http_port,
            "force_recreated_iot_hub": True,
            "old_hub1_ip": old_hub1_ip.strip(),
            "new_hub1_ip": new_hub1_ip.strip(),
            "fresh_mqtt_auth_via_nginx_ha": True,
        }

        report["status"] = "ALL_PASS"
        return report
    except Exception:
        failed = True
        for cname in (nginx_container, nmq_container, hub1_container, hub2_container):
            log(f"--- Diagnostics: {cname} logs ---")
            _, out, err = run_cmd(["docker", "logs", "--tail", "60", cname], check=False)
            print(out, flush=True)
            if err:
                print(err, flush=True)
        raise
    finally:
        if pg_paused:
            run_cmd(["docker", "unpause", pg_container], check=False, timeout=30)
        if not (failed and keep_on_fail):
            log(f"Cleaning up transient HA failover stack ({project})...")
            _ha_compose_cmd(["down", "-v"], check=False, timeout=90)
            shutil.rmtree(tmp_dir, ignore_errors=True)
        else:
            log(f"Keeping failed stack {project} in {tmp_dir} (--keep-on-fail)")


def main():
    parser = argparse.ArgumentParser(description="IoT-Hub v2.2.1 Phase 2 Profiles Live Verification Suite")
    parser.add_argument("--profile", default="all", choices=["all", "timescaledb", "cluster", "ha-failover"])
    parser.add_argument("--image", default="iot-hub:v2.2.1")
    parser.add_argument("--tsdb-image", default="timescale/timescaledb:2.18.2-pg16")
    parser.add_argument("--pg-image", default="postgres:16.8-alpine")
    parser.add_argument("--nanomq-image", default="emqx/nanomq:0.22.8")
    parser.add_argument(
        "--nanomq-conf",
        default=os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "deploy", "profiles", "nanomq.conf")),
    )
    parser.add_argument("--nginx-image", default="nginx:1.27.5-alpine")
    parser.add_argument(
        "--nginx-conf",
        default=os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "deploy", "profiles", "nginx-ha.conf.example")),
    )
    parser.add_argument("--cluster-burst-devices", type=int, default=20, help="Concurrent MQTT devices for cluster burst test (0 to disable)")
    parser.add_argument("--cluster-burst-per-dev", type=int, default=100, help="QoS1 messages per device for cluster burst test")
    parser.add_argument("--keep-on-fail", action="store_true")
    args = parser.parse_args()

    full_report = {"status": "RUNNING", "version": "v2.2.1", "profile": args.profile}
    try:
        if args.profile in ("all", "timescaledb"):
            full_report["timescaledb"] = run_timescaledb_profile(args.image, args.tsdb_image, keep_on_fail=args.keep_on_fail)
        if args.profile in ("all", "cluster"):
            full_report["cluster"] = run_cluster_profile(
                args.image,
                args.pg_image,
                args.nanomq_image,
                args.nanomq_conf,
                keep_on_fail=args.keep_on_fail,
                burst_devices=args.cluster_burst_devices,
                burst_per_dev=args.cluster_burst_per_dev,
            )
        if args.profile in ("all", "ha-failover"):
            full_report["ha_failover"] = run_ha_failover_profile(
                args.image,
                args.pg_image,
                args.nanomq_image,
                args.nanomq_conf,
                args.nginx_image,
                args.nginx_conf,
                keep_on_fail=args.keep_on_fail,
            )
        full_report["status"] = "ALL_PASS"
        print("\n=== V2.2.1 PHASE 2 PROFILES VERIFICATION REPORT JSON ===")
        print(json.dumps(full_report, indent=2, ensure_ascii=False))
    except Exception as e:
        full_report["status"] = "FAILED"
        full_report["error"] = str(e)
        print("\n=== V2.2.1 PHASE 2 PROFILES VERIFICATION REPORT JSON (FAILED) ===")
        print(json.dumps(full_report, indent=2, ensure_ascii=False))
        raise


if __name__ == "__main__":
    main()
