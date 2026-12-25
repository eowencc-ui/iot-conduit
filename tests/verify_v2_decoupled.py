#!/usr/bin/env python3
"""
IoT-Hub v2.2.0 Product-Level Local PG Storage & 3-Mode Decoupled Architecture E2E Acceptance Suite

Covers:
  - V2-1: Zero-storage default path (Mode 0) + Device Shadow & Recent 20 Traces + Readonly 404 guard
  - V2-2: Mode 1 Product Checkbox Direct Local PG Storage (zero outbox), 7 pg_local_wide 400 guards,
          Thing Model sync_warnings, PromoteColumn, duplicate intent preservation, true->false archive read-only & resume
  - V2-3: Mode 2 & Mode 3 External PG Sink, Mixed 0/1/2/3 Concurrent Batch, Reject Backpressure Isolation,
          and Outbox Delivered Auto-Cleanup
  - V2-4: Security & Reliability Regression (Auth, MQTT ACL, Kick <2s, Readonly 405, PQC TLS 1.3)

Dynamically reads deploy/.env from the repository (or IOT_ENV_FILE); never hardcodes or prints secrets.
"""

import argparse
import base64
import concurrent.futures
import datetime
import json
import os
import socket
import ssl
import struct
import subprocess
import time
import urllib.error
import urllib.request


DEFAULT_ENV_FILE = os.environ.get(
    "IOT_ENV_FILE",
    os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "deploy", ".env")),
)


def log(msg):
    ts = datetime.datetime.now().strftime("%H:%M:%S")
    print(f"[{ts}] {msg}", flush=True)


def load_env(path):
    env = {}
    with open(path, "r", encoding="utf-8") as f:
        for raw in f:
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            v = v.strip()
            if len(v) >= 2 and ((v[0] == '"' and v[-1] == '"') or (v[0] == "'" and v[-1] == "'")):
                v = v[1:-1]
            env[k.strip()] = v
    return env


def run_cmd(cmd, check=True, timeout=60):
    proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=timeout)
    if check and proc.returncode != 0:
        raise RuntimeError(f"command failed ({proc.returncode}): {' '.join(cmd)}\nstdout: {proc.stdout}\nstderr: {proc.stderr}")
    return proc.returncode, proc.stdout.strip(), proc.stderr.strip()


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
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            try:
                parsed = json.loads(raw) if raw else {}
            except Exception:
                parsed = {"raw": raw}
            status = resp.status
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", errors="replace")
        try:
            parsed = json.loads(raw) if raw else {}
        except Exception:
            parsed = {"raw": raw}
        status = e.code
    if expected_statuses is not None:
        if isinstance(expected_statuses, int):
            expected_statuses = (expected_statuses,)
        if status not in expected_statuses:
            raise AssertionError(f"{method} {path} expected status {expected_statuses}, got {status}: {parsed}")
    return status, parsed


def pg_exec(env, sql, user=None, password=None, db=None, check=True):
    pg_user = user or env.get("PG_USER", "iothub")
    pg_pass = password if password is not None else env.get("PG_PASSWORD", "")
    pg_db = db or env.get("PG_DB", "iot_hub")
    cmd = [
        "docker", "exec", "-i",
        "-e", f"PGPASSWORD={pg_pass}",
        "iot-hub-postgres",
        "psql", "-U", pg_user, "-d", pg_db, "-t", "-A", "-v", "ON_ERROR_STOP=1",
        "-c", sql,
    ]
    return run_cmd(cmd, check=check, timeout=30)


def wait_until(desc, fn, timeout=20, interval=0.4):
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


# ---------- Minimal MQTT v3.1.1 Client ----------

def _mqtt_enc_str(s):
    b = s.encode("utf-8")
    return struct.pack("!H", len(b)) + b


def _mqtt_rem_len(x):
    out = bytearray()
    while True:
        b = x % 128
        x //= 128
        if x > 0:
            b |= 0x80
        out.append(b)
        if x == 0:
            break
    return bytes(out)


def mqtt_connect(host, port, client_id, username=None, password=None, timeout=10):
    flags = 0x02
    payload = _mqtt_enc_str(client_id)
    if username:
        flags |= 0x80
        payload += _mqtt_enc_str(username)
    if password:
        flags |= 0x40
        payload += _mqtt_enc_str(password)
    vh = _mqtt_enc_str("MQTT") + bytes([0x04, flags]) + struct.pack("!H", 60)
    pkt = b"\x10" + _mqtt_rem_len(len(vh) + len(payload)) + vh + payload

    sock = socket.create_connection((host, port), timeout=timeout)
    sock.settimeout(timeout)
    sock.sendall(pkt)

    connack = b""
    while len(connack) < 4:
        chunk = sock.recv(4 - len(connack))
        if not chunk:
            sock.close()
            return None, None
        connack += chunk
    if connack[0] != 0x20:
        sock.close()
        raise AssertionError(f"unexpected MQTT packet instead of CONNACK: {connack!r}")
    return sock, connack[3]


def mqtt_publish(sock, topic, payload_bytes, qos=1, packet_id=1):
    if isinstance(payload_bytes, str):
        payload_bytes = payload_bytes.encode("utf-8")
    vh = _mqtt_enc_str(topic)
    hdr = 0x30
    if qos == 1:
        hdr = 0x32
        vh += struct.pack("!H", packet_id)
    pkt = bytes([hdr]) + _mqtt_rem_len(len(vh) + len(payload_bytes)) + vh + payload_bytes
    sock.sendall(pkt)
    if qos == 1:
        try:
            return sock.recv(4)
        except Exception:
            return b""
    return b""


def mqtt_disconnect(sock):
    try:
        sock.sendall(b"\xe0\x00")
    except Exception:
        pass
    try:
        sock.close()
    except Exception:
        pass


def test_pqc_tls13(host, port):
    rc, img_id, _ = run_cmd(["docker", "images", "-q", "golang:1.24.2-alpine3.21"], check=False)
    if rc == 0 and img_id:
        go_prog = (
            'package main\n'
            'import ("crypto/tls";"fmt";"os")\n'
            'func main(){\n'
            '  c,err:=tls.Dial("tcp",os.Args[1],&tls.Config{InsecureSkipVerify:true,MinVersion:tls.VersionTLS13,CurvePreferences:[]tls.CurveID{tls.X25519MLKEM768}})\n'
            '  if err!=nil{fmt.Fprintln(os.Stderr,err);os.Exit(2)}\n'
            '  defer c.Close()\n'
            '  st:=c.ConnectionState()\n'
            '  fmt.Printf("ver=%x cipher=%s\\n",st.Version,tls.CipherSuiteName(st.CipherSuite))\n'
            '}\n'
        )
        b64 = base64.b64encode(go_prog.encode("utf-8")).decode("ascii")
        rc2, out2, err2 = run_cmd([
            "docker", "run", "--rm", "--network", "host",
            "golang:1.24.2-alpine3.21", "sh", "-c",
            f"echo {b64} | base64 -d > /tmp/pqc.go && go run /tmp/pqc.go 127.0.0.1:{port}",
        ], check=False, timeout=45)
        if rc2 == 0 and "ver=304" in out2:
            return f"TLSv1.3+X25519MLKEM768({out2.strip()})"
        raise AssertionError(f"Go 1.24 PQC TLS dial to :{port} failed (rc={rc2}): {err2}")
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    ctx.minimum_version = ssl.TLSVersion.TLSv1_3
    with socket.create_connection((host, port), timeout=10) as raw:
        with ctx.wrap_socket(raw, server_hostname=host) as ts:
            assert ts.version() == "TLSv1.3"
            return f"{ts.version()} {ts.cipher()}"


def verify_two_healthy_containers():
    _, out, _ = run_cmd(["docker", "ps", "--filter", "name=^iot-hub", "--format", "{{.Names}}|{{.Image}}|{{.Status}}"])
    lines = [ln.strip() for ln in out.splitlines() if ln.strip()]
    names = sorted(ln.split("|", 1)[0] for ln in lines)
    assert names == ["iot-hub", "iot-hub-postgres"], f"expected ONLY 2 containers, got: {lines}"
    for ln in lines:
        assert "(healthy)" in ln, f"container not healthy: {ln}"
    return lines


def main():
    parser = argparse.ArgumentParser(description="IoT-Hub v2.2.0 Product-Level Local PG & 3-Mode Acceptance Test")
    parser.add_argument("--env-file", default=DEFAULT_ENV_FILE)
    parser.add_argument("--host", default="127.0.0.1")
    args = parser.parse_args()

    env = load_env(args.env_file)
    host = args.host
    admin_url = f"http://{host}:8088"
    http_url = f"http://{host}:8090"
    admin_hdr = {"Authorization": f"Bearer {env['IOT_ADMIN_API_TOKEN']}"}
    ro_hdr = {"X-Readonly-Token": env["IOT_READONLY_API_TOKEN"]}
    run_id = str(int(time.time()))

    created_products = []  # list of (prod_id, table_name, view_name)
    created_devices = []
    created_routes = []
    created_sinks = []
    ext_pg_table = f"v2_ext_sink_{run_id}"
    legacy_sink_id = f"v2-legacy-pg-{run_id}"
    legacy_route_id = f"v2-legacy-rt-{run_id}"

    dev_m1 = f"v2-m1-{run_id}"
    dev_m0 = f"v2-m0-{run_id}"
    dev_m2 = f"v2-m2-{run_id}"
    dev_m3 = f"v2-m3-{run_id}"
    dev_rej = f"v2-rej-{run_id}"
    dev_other = f"v2-other-{run_id}"
    ext_sink_id = f"v2-pgext-{run_id}"
    ext_rule_m2 = f"v2-rt-m2-{run_id}"
    ext_rule_m3 = f"v2-rt-m3-{run_id}"
    rej_sink_id = f"v2-rej-wh-{run_id}"
    rej_rule_id = f"v2-rt-rej-{run_id}"
    verify_compose = os.path.join(os.path.dirname(os.path.abspath(args.env_file)), "docker-compose.verify.yml")
    started_verify_webhook = False

    report = {"status": "RUNNING", "version": "v2.2.0", "host": host}

    try:
        containers_start = verify_two_healthy_containers()
        log(f"Initial containers: {containers_start}")

        # =====================================================================
        # V2-1: Zero-storage default path (Mode 0) + Device Shadow & Traces
        # =====================================================================
        log("=== V2-1: Zero-storage default path (Mode 0) + Device Shadow & Traces ===")
        _, prod = api_req(admin_url, "POST", "/api/v1/admin/products", {
            "name": f"v2 Tri-Mode Primary Test Product-{run_id}",
            "default_codec": "mqtt_std",
        }, headers=admin_hdr, expected_statuses=200)
        prod_id = prod["id"]
        table_name = prod["table_name"]
        view_name = prod["view_name"]
        created_products.append((prod_id, table_name, view_name))
        assert prod_id.startswith("prod_") and len(prod_id) == 13, f"unexpected auto product id: {prod_id}"
        assert prod.get("local_pg_enabled") is False and prod.get("has_local_table") is False
        assert len(prod.get("fixed_columns") or []) == 0

        _, reg_before, _ = pg_exec(env, f"SELECT to_regclass('{table_name}') IS NULL;")
        assert reg_before == "t", f"expected no physical table {table_name} on minimal product creation, got {reg_before!r}"

        # Readonly query must return 404 when local_pg_enabled=false and no physical table exists
        api_req(admin_url, "GET", f"/api/v1/readonly/query?table={view_name}&limit=5", headers=ro_hdr, expected_statuses=404)

        _, dev_resp = api_req(admin_url, "POST", "/api/v1/admin/devices", {
            "id": dev_m1,
            "product_id": prod_id,
            "name": dev_m1,
            "protocol": "mqtt_std",
            "status": "active",
        }, headers=admin_hdr, expected_statuses=200)
        created_devices.append(dev_m1)
        dev_secret = dev_resp["device_secret"]

        # Send telemetry via HTTP (Mode 0)
        _, http_res = api_req(http_url, "POST", "/api/v1/ingest", {
            "device_id": dev_m1,
            "msg_id": f"v2-http-{run_id}",
            "temp": 23.4,
            "humidity": 48.5,
        }, headers={"X-Device-Secret": dev_secret}, expected_statuses=200)
        assert http_res["status"] == "shadow_only", f"expected shadow_only, got {http_res}"
        assert http_res["outbox_queued"] == 0 and http_res["unrouted"] == 1 and http_res.get("routed", 0) == 0

        # Send telemetry via MQTT :1883 (Mode 0)
        sock_mq, rc_mq = mqtt_connect(host, 1883, dev_m1, username=dev_m1, password=dev_secret)
        assert rc_mq == 0, f"MQTT connect failed rc={rc_mq}"
        puback = mqtt_publish(sock_mq, f"devices/{dev_m1}/telemetry", json.dumps({
            "msg_id": f"v2-mq-{run_id}",
            "pressure": 1012.8,
            "battery": 96.0,
        }), qos=1, packet_id=1)
        assert len(puback) == 4 and puback[0] == 0x40, f"expected PUBACK, got {puback!r}"
        mqtt_disconnect(sock_mq)

        _, ob_zero, _ = pg_exec(env, f"SELECT count(*) FROM sys_outbox WHERE device_id='{dev_m1}';")
        assert int(ob_zero) == 0, f"expected 0 outbox rows for Mode 0 device, got {ob_zero}"
        _, reg_still_null, _ = pg_exec(env, f"SELECT to_regclass('{table_name}') IS NULL;")
        assert reg_still_null == "t", f"expected {table_name} still NULL in Mode 0"

        _, shadow_res = api_req(admin_url, "GET", f"/api/v1/admin/devices/{dev_m1}/shadow", headers=admin_hdr, expected_statuses=200)
        rep = shadow_res.get("shadow_reported") or {}
        assert rep.get("temp") == 23.4 and rep.get("pressure") == 1012.8
        assert shadow_res.get("effective_mode") == "shadow_only" and shadow_res.get("has_local_table") is False
        traces = shadow_res.get("traces") or []
        assert len(traces) >= 2 and traces[0]["route_status"] == "unrouted_shadow_only" and traces[0].get("local_pg_persisted") is False

        _, ov1 = api_req(admin_url, "GET", "/api/v1/admin/overview", headers=admin_hdr, expected_statuses=200)
        assert ov1["version"] == "v2.2.0"
        assert ov1["storage_mode"] == "decoupled"
        assert ov1["stats"]["unrouted_events"] >= 2
        for k in ("queue_wait_latency_p95_ms", "e2e_latency_p95_ms", "oldest_pending_age_sec"):
            assert k in ov1["stats"] and isinstance(ov1["stats"][k], (int, float)), f"missing/invalid {k} in overview stats: {ov1['stats']}"
        assert ov1["unrouted_devices_count"] >= 1 and dev_m1 in (ov1.get("unrouted_devices") or [])

        log(f"V2-1 PASS: Mode 0 zero-storage shadow merged ({sorted(rep.keys())}), readonly=404, unrouted={ov1['unrouted_devices_count']}")
        report["v2_1_mode0_shadow_trace"] = {
            "product_id": prod_id,
            "table_null_in_mode0": True,
            "readonly_404_when_disabled": True,
            "http_status": http_res["status"],
        }

        # =====================================================================
        # V2-2: 7 pg_local_wide 400 Guards + Mode 1 Product Checkbox Direct PG + Archive Read-Only
        # =====================================================================
        log("=== V2-2: 7 pg_local_wide 400 Guards + Mode 1 Direct PG + Thing Model Sync + Archive Read-Only ===")
        # 1) Verify all 7 pg_local_wide write endpoints reject creation / re-enable with 400 deprecated_local_pg_sink
        _, g1 = api_req(admin_url, "POST", "/api/v1/admin/sinks", {
            "id": f"bad-sink-{run_id}", "name": "Bad Local PG", "type": "pg_local_wide", "enabled": True, "config": {},
        }, headers=admin_hdr, expected_statuses=400)
        assert g1.get("code") == "deprecated_local_pg_sink", f"guard 1 failed: {g1}"

        _, g2 = api_req(admin_url, "POST", "/api/v1/admin/forwarding-rules", {
            "name": "Bad Local PG Rule", "product_id": prod_id, "enabled": True,
            "new_sink": {"name": "Bad", "type": "local_pg", "enabled": True, "config": {}},
        }, headers=admin_hdr, expected_statuses=400)
        assert g2.get("code") == "deprecated_local_pg_sink", f"guard 2 failed: {g2}"

        # Seed a disabled legacy pg_local_wide sink + disabled route in PG to verify PUT/POST/toggle guards 3..7
        pg_exec(env, f"""
            INSERT INTO sys_sinks (id, name, type, enabled, config_enc)
            VALUES ('{legacy_sink_id}', 'Legacy PG', 'pg_local_wide', FALSE, '{{}}');
            INSERT INTO sys_routes (id, name, product_id, sink_id, enabled, priority)
            VALUES ('{legacy_route_id}', 'Legacy Route', '{prod_id}', '{legacy_sink_id}', FALSE, 100);
        """)
        _, g3 = api_req(admin_url, "PUT", f"/api/v1/admin/sinks/{legacy_sink_id}", {
            "name": "Legacy PG", "type": "pg_local_wide", "enabled": True, "config": {},
        }, headers=admin_hdr, expected_statuses=400)
        assert g3.get("code") == "deprecated_local_pg_sink", f"guard 3 failed: {g3}"

        _, g4 = api_req(admin_url, "POST", "/api/v1/admin/routes", {
            "id": f"bad-rt-{run_id}", "name": "Bad Direct Route", "product_id": prod_id, "sink_id": legacy_sink_id, "enabled": True,
        }, headers=admin_hdr, expected_statuses=400)
        assert g4.get("code") == "deprecated_local_pg_sink", f"guard 4 failed: {g4}"

        _, g5 = api_req(admin_url, "PUT", f"/api/v1/admin/routes/{legacy_route_id}", {
            "name": "Legacy Route", "product_id": prod_id, "sink_id": legacy_sink_id, "enabled": True,
        }, headers=admin_hdr, expected_statuses=400)
        assert g5.get("code") == "deprecated_local_pg_sink", f"guard 5 failed: {g5}"

        _, g6 = api_req(admin_url, "POST", f"/api/v1/admin/routes/{legacy_route_id}/toggle", {
            "enabled": True,
        }, headers=admin_hdr, expected_statuses=400)
        assert g6.get("code") == "deprecated_local_pg_sink", f"guard 6 failed: {g6}"

        _, g7 = api_req(admin_url, "PUT", f"/api/v1/admin/forwarding-rules/{legacy_route_id}", {
            "name": "Legacy Rule", "product_id": prod_id, "enabled": True, "existing_sink_id": legacy_sink_id,
        }, headers=admin_hdr, expected_statuses=400)
        assert g7.get("code") == "deprecated_local_pg_sink", f"guard 7 failed: {g7}"

        # Disabling & deleting legacy records must still be allowed (orphan sink auto-cleaned on route delete)
        api_req(admin_url, "POST", f"/api/v1/admin/routes/{legacy_route_id}/toggle", {"enabled": False}, headers=admin_hdr, expected_statuses=200)
        _, del_leg = api_req(admin_url, "DELETE", f"/api/v1/admin/routes/{legacy_route_id}", headers=admin_hdr, expected_statuses=200)
        assert legacy_sink_id in (del_leg.get("cleaned_sinks") or []), f"expected {legacy_sink_id} auto-cleaned on route delete, got {del_leg}"
        api_req(admin_url, "DELETE", f"/api/v1/admin/sinks/{legacy_sink_id}", headers=admin_hdr, expected_statuses=(200, 404))

        # 2) Define Thing Model properties (one lowercase, one mixed-case) then enable local_pg_enabled=true
        api_req(admin_url, "PUT", f"/api/v1/admin/products/{prod_id}/properties", {
            "properties": [
                {"identifier": "humidity", "name": "Humidity", "data_type": "decimal", "unit": "%RH"},
                {"identifier": "Dev_Upper", "name": "Uppercase Test Property", "data_type": "decimal", "unit": "C"},
            ],
        }, headers=admin_hdr, expected_statuses=200)
        # PromoteColumn must be rejected (400) while local_pg_enabled=false
        api_req(admin_url, "POST", f"/api/v1/admin/products/{prod_id}/promote-column", {
            "column_name": "vibration", "column_type": "DOUBLE PRECISION",
        }, headers=admin_hdr, expected_statuses=400)

        _, prod_on = api_req(admin_url, "PUT", f"/api/v1/admin/products/{prod_id}", {
            "name": f"v2 Tri-Mode Primary Test Product-{run_id}",
            "default_codec": "mqtt_std",
            "local_pg_enabled": True,
        }, headers=admin_hdr, expected_statuses=200)
        assert prod_on.get("local_pg_enabled") is True and prod_on.get("has_local_table") is True, f"unexpected enable resp: {prod_on}"
        assert any("Dev_Upper" in w for w in (prod_on.get("sync_warnings") or [])), f"expected sync_warnings for Dev_Upper: {prod_on}"

        _, reg_after, _ = pg_exec(env, f"SELECT to_regclass('{table_name}') IS NOT NULL AND to_regclass('{view_name}') IS NOT NULL;")
        assert reg_after == "t", f"expected {table_name} and {view_name} created synchronously on checkbox enable"

        # Overview immediately clears dev_m1 from unrouted_devices without needing new packets
        _, ov2 = api_req(admin_url, "GET", "/api/v1/admin/overview", headers=admin_hdr, expected_statuses=200)
        assert ov2["local_pg_wide_enabled"] is True and ov2.get("local_pg_products_count", 0) >= 1
        assert dev_m1 not in (ov2.get("unrouted_devices") or []), f"device {dev_m1} should clear from unrouted_devices once local_pg_enabled=true"

        # Mode 1 direct sync ingest (zero outbox rows!)
        dup_ts = "2026-12-08T08:00:00.123456Z"
        dup_msg_id = f"v2-m1-direct-{run_id}"
        _, m1_res = api_req(http_url, "POST", "/api/v1/ingest", {
            "device_id": dev_m1,
            "msg_id": dup_msg_id,
            "ts": dup_ts,
            "humidity": 52.5,
            "Dev_Upper": 19.9,
            "vibration": 0.42,
            "units": {"vibration": "mm/s"},
        }, headers={"X-Device-Secret": dev_secret}, expected_statuses=200)
        assert m1_res["status"] == "persisted" and m1_res["persisted"] == 1 and m1_res["outbox_queued"] == 0 and m1_res.get("local_pg_persisted") is True, f"unexpected Mode 1 resp: {m1_res}"

        _, ob_still_zero, _ = pg_exec(env, f"SELECT count(*) FROM sys_outbox WHERE device_id='{dev_m1}';")
        assert int(ob_still_zero) == 0, f"Mode 1 must NOT write sys_outbox, got {ob_still_zero}"

        # Duplicate packet in Mode 1 must preserve status="persisted" & dedup_skipped=1 (never shadow_only!)
        _, m1_dup = api_req(http_url, "POST", "/api/v1/ingest", {
            "device_id": dev_m1,
            "msg_id": dup_msg_id,
            "ts": dup_ts,
            "humidity": 52.5,
            "Dev_Upper": 19.9,
            "vibration": 0.42,
        }, headers={"X-Device-Secret": dev_secret}, expected_statuses=200)
        assert m1_dup["status"] == "persisted" and m1_dup["persisted"] == 0 and m1_dup["dedup_skipped"] == 1 and m1_dup.get("unrouted", 0) == 0, f"unexpected Mode 1 dup resp: {m1_dup}"

        # Verify HTTP readonly API & PG iot_reader read typed humidity + extra Dev_Upper/vibration
        _, ro_res = api_req(admin_url, "GET", f"/api/v1/readonly/query?table={view_name}&device_id={dev_m1}&limit=10", headers=ro_hdr, expected_statuses=200)
        assert ro_res["count"] == 1 and ro_res["local_pg_enabled"] is True and ro_res["has_local_table"] is True
        assert ro_res["items"][0]["humidity"] == 52.5 and ro_res["items"][0]["extra"]["vibration"] == 0.42

        r_user = env.get("IOT_READONLY_PG_USER", "iot_reader")
        r_pass = env.get("IOT_READONLY_PG_PASSWORD", "")
        rc_r, reader_out, err_r = pg_exec(env, f"SELECT device_id, humidity, extra->>'vibration' FROM {view_name} WHERE device_id='{dev_m1}';", user=r_user, password=r_pass, check=False)
        assert rc_r == 0 and reader_out == f"{dev_m1}|52.5|0.42", f"iot_reader query failed: rc={rc_r}, out={reader_out!r}, err={err_r}"

        # Wait for candidate field vibration -> PromoteColumn -> verify typed column
        wait_until("candidate field vibration", lambda: any(
            cf.get("name") == "vibration"
            for p in api_req(admin_url, "GET", "/api/v1/admin/products", headers=admin_hdr, expected_statuses=200)[1]["items"]
            if p["id"] == prod_id
            for cf in (p.get("candidate_fields") or [])
        ), timeout=10)

        api_req(admin_url, "POST", f"/api/v1/admin/products/{prod_id}/promote-column", {
            "column_name": "vibration", "column_type": "DOUBLE PRECISION", "unit": "mm/s",
        }, headers=admin_hdr, expected_statuses=200)

        api_req(http_url, "POST", "/api/v1/ingest", {
            "device_id": dev_m1, "msg_id": f"v2-prom-{run_id}", "vibration": 0.88,
        }, headers={"X-Device-Secret": dev_secret}, expected_statuses=200)
        _, prom_row, _ = pg_exec(env, f"SELECT vibration, extra::text FROM {view_name} WHERE device_id='{dev_m1}' AND vibration IS NOT NULL ORDER BY id DESC LIMIT 1;", user=r_user, password=r_pass)
        assert prom_row == "0.88|{}", f"expected promoted col=0.88 and extra={{}}, got {prom_row!r}"

        # Test true -> false archive read-only & re-enable resume
        _, prod_off = api_req(admin_url, "PUT", f"/api/v1/admin/products/{prod_id}", {
            "name": f"v2 Tri-Mode Primary Test Product-{run_id}", "default_codec": "mqtt_std", "local_pg_enabled": False,
        }, headers=admin_hdr, expected_statuses=200)
        assert prod_off["local_pg_enabled"] is False and prod_off["has_local_table"] is True
        # Archive read-only table rejects promote-column (400) but allows readonly query (200)
        api_req(admin_url, "POST", f"/api/v1/admin/products/{prod_id}/promote-column", {
            "column_name": "extra_col", "column_type": "TEXT",
        }, headers=admin_hdr, expected_statuses=400)
        _, ro_arch = api_req(admin_url, "GET", f"/api/v1/readonly/query?table={view_name}&device_id={dev_m1}&limit=10", headers=ro_hdr, expected_statuses=200)
        assert ro_arch["count"] == 2 and ro_arch["local_pg_enabled"] is False and ro_arch["has_local_table"] is True

        # Ingest while disabled -> shadow_only, count stays 2
        _, off_ing = api_req(http_url, "POST", "/api/v1/ingest", {
            "device_id": dev_m1, "msg_id": f"v2-off-{run_id}", "vibration": 9.99,
        }, headers={"X-Device-Secret": dev_secret}, expected_statuses=200)
        assert off_ing["status"] == "shadow_only" and off_ing["persisted"] == 0
        _, cnt_off, _ = pg_exec(env, f"SELECT count(*) FROM {table_name} WHERE device_id='{dev_m1}';")
        assert int(cnt_off) == 2

        # Re-enable true -> writes resume cleanly
        api_req(admin_url, "PUT", f"/api/v1/admin/products/{prod_id}", {
            "name": f"v2 Tri-Mode Primary Test Product-{run_id}", "default_codec": "mqtt_std", "local_pg_enabled": True,
        }, headers=admin_hdr, expected_statuses=200)
        _, resume_ing = api_req(http_url, "POST", "/api/v1/ingest", {
            "device_id": dev_m1, "msg_id": f"v2-resume-{run_id}", "vibration": 1.23,
        }, headers={"X-Device-Secret": dev_secret}, expected_statuses=200)
        assert resume_ing["status"] == "persisted" and resume_ing["persisted"] == 1
        _, cnt_resumed, _ = pg_exec(env, f"SELECT count(*) FROM {table_name} WHERE device_id='{dev_m1}';")
        assert int(cnt_resumed) == 3

        log("V2-2 PASS: 7 pg_local_wide 400 guards, Mode 1 direct PG (0 outbox), sync_warnings, PromoteColumn, archive read-only & resume verified")
        report["v2_2_mode1_direct_pg"] = {
            "deprecated_guards_7_of_7": True,
            "sync_warnings_verified": True,
            "mode1_zero_outbox": True,
            "mode1_dup_intent_preserved": True,
            "archive_readonly_and_resume": True,
        }

        # =====================================================================
        # V2-3: Mode 2, Mode 3, Mixed 0/1/2/3 Batch, Reject Isolation & Outbox Cleanup
        # =====================================================================
        log("=== V2-3: Mode 2 & Mode 3 External PG Sink, Mixed 0/1/2/3 Batch, Reject Isolation & Outbox Cleanup ===")
        pg_exec(env, f"""
            CREATE TABLE IF NOT EXISTS {ext_pg_table} (
                id BIGSERIAL PRIMARY KEY,
                device_id VARCHAR(64) NOT NULL,
                dedup_key VARCHAR(128) NOT NULL UNIQUE,
                temp DOUBLE PRECISION
            );
        """)

        # Create 3 additional products: p_m0 (Mode 0), p_m2 (Mode 2), p_m3 (Mode 3)
        _, p_m0 = api_req(admin_url, "POST", "/api/v1/admin/products", {"name": f"v2-p-m0-{run_id}", "local_pg_enabled": False}, headers=admin_hdr, expected_statuses=200)
        _, p_m2 = api_req(admin_url, "POST", "/api/v1/admin/products", {"name": f"v2-p-m2-{run_id}", "local_pg_enabled": False}, headers=admin_hdr, expected_statuses=200)
        _, p_m3 = api_req(admin_url, "POST", "/api/v1/admin/products", {"name": f"v2-p-m3-{run_id}", "local_pg_enabled": True}, headers=admin_hdr, expected_statuses=200)
        for p_obj in (p_m0, p_m2, p_m3):
            created_products.append((p_obj["id"], p_obj["table_name"], p_obj["view_name"]))

        def make_dev(did, pid):
            _, dr = api_req(admin_url, "POST", "/api/v1/admin/devices", {
                "id": did, "product_id": pid, "name": did, "protocol": "http", "status": "active",
            }, headers=admin_hdr, expected_statuses=200)
            created_devices.append(did)
            return dr["device_secret"]

        sec_m0 = make_dev(dev_m0, p_m0["id"])
        sec_m2 = make_dev(dev_m2, p_m2["id"])
        sec_m3 = make_dev(dev_m3, p_m3["id"])
        sec_rej = make_dev(dev_rej, p_m2["id"])

        # External pg_external sink writing to ext_pg_table on postgres:5432
        pg_ext_cfg = {
            "host": "postgres",
            "port": 5432,
            "database": env.get("PG_DB", "iot_hub"),
            "user": env.get("PG_USER", "iothub"),
            "password": env.get("PG_PASSWORD", ""),
            "ssl_mode": "disable",
            "schema": "public",
            "table_name": ext_pg_table,
            "conflict_column": "dedup_key",
            "field_mappings": [
                {"target_column": "device_id", "source": "$device_id"},
                {"target_column": "dedup_key", "source": "$dedup_key"},
                {"target_column": "temp", "source": "temp"},
            ],
        }
        api_req(admin_url, "POST", "/api/v1/admin/forwarding-rules", {
            "id": ext_rule_m2, "name": "V2 Mode2 Rule", "product_id": p_m2["id"], "device_id": dev_m2, "enabled": True,
            "new_sink": {
                "id": ext_sink_id, "name": f"V2 PG Ext {run_id}", "type": "pg_external", "enabled": True,
                "max_backlog_count": 1000, "ttl_seconds": 3600, "overflow_policy": "dead_letter", "config": pg_ext_cfg,
            },
        }, headers=admin_hdr, expected_statuses=200)
        created_sinks.append(ext_sink_id)
        created_routes.append(ext_rule_m2)

        api_req(admin_url, "POST", "/api/v1/admin/routes", {
            "id": ext_rule_m3, "name": "V2 Mode3 Rule", "product_id": p_m3["id"], "sink_id": ext_sink_id, "enabled": True,
        }, headers=admin_hdr, expected_statuses=200)
        created_routes.append(ext_rule_m3)

        # Verify product list reports has_scoped_only_routes for p_m2 (device-scoped) vs full coverage for p_m3
        _, plist = api_req(admin_url, "GET", "/api/v1/admin/products", headers=admin_hdr, expected_statuses=200)
        pmap = {it["id"]: it for it in plist["items"]}
        assert pmap[p_m2["id"]]["storage_mode"] == "external_only" and pmap[p_m2["id"]]["has_scoped_only_routes"] is True and pmap[p_m2["id"]]["has_full_external_coverage"] is False
        assert pmap[p_m3["id"]]["storage_mode"] == "local_pg_and_external" and pmap[p_m3["id"]]["has_full_external_coverage"] is True

        # Reject-policy sink (max_backlog_count=1, unreachable webhook) bound ONLY to dev_rej
        api_req(admin_url, "POST", "/api/v1/admin/forwarding-rules", {
            "id": rej_rule_id, "name": "V2 Reject Rule", "device_id": dev_rej, "enabled": True,
            "new_sink": {
                "id": rej_sink_id, "name": f"V2 Reject WH {run_id}", "type": "webhook", "enabled": True,
                "max_backlog_count": 1, "ttl_seconds": 3600, "overflow_policy": "reject",
                "config": {"url": "http://10.255.255.1:1/unreachable", "timeout_seconds": 1},
            },
        }, headers=admin_hdr, expected_statuses=200)
        created_sinks.append(rej_sink_id)
        created_routes.append(rej_rule_id)

        # Fill rej_sink_id backlog to its cap=1 with deterministic ts/msg_id for dedup-before-backpressure test
        rej_fill_ts = "2026-12-08T10:00:00Z"
        rej_fill_msg = f"rej-fill-{run_id}"
        api_req(http_url, "POST", "/api/v1/ingest", {
            "device_id": dev_rej, "msg_id": rej_fill_msg, "ts": rej_fill_ts, "temp": 11.1,
        }, headers={"X-Device-Secret": sec_rej}, expected_statuses=200)

        # Fire concurrent mixed batch (Mode 0 + Mode 1 + Mode 2 + Mode 3 + overflowing reject device)
        m3_ts = "2026-12-08T09:00:00.654321Z"
        m3_msg = f"v2-m3-mix-{run_id}"
        with concurrent.futures.ThreadPoolExecutor(max_workers=5) as ex:
            f_m0 = ex.submit(api_req, http_url, "POST", "/api/v1/ingest", {"device_id": dev_m0, "msg_id": f"mix-m0-{run_id}", "temp": 10.0}, {"X-Device-Secret": sec_m0})
            f_m1 = ex.submit(api_req, http_url, "POST", "/api/v1/ingest", {"device_id": dev_m1, "msg_id": f"mix-m1-{run_id}", "humidity": 61.0}, {"X-Device-Secret": dev_secret})
            f_m2 = ex.submit(api_req, http_url, "POST", "/api/v1/ingest", {"device_id": dev_m2, "msg_id": f"mix-m2-{run_id}", "temp": 22.2}, {"X-Device-Secret": sec_m2})
            f_m3 = ex.submit(api_req, http_url, "POST", "/api/v1/ingest", {"device_id": dev_m3, "msg_id": m3_msg, "ts": m3_ts, "temp": 33.3}, {"X-Device-Secret": sec_m3})
            f_rej = ex.submit(api_req, http_url, "POST", "/api/v1/ingest", {"device_id": dev_rej, "msg_id": f"mix-rej-{run_id}", "temp": 44.4}, {"X-Device-Secret": sec_rej})

            st0, r0 = f_m0.result()
            st1, r1 = f_m1.result()
            st2, r2 = f_m2.result()
            st3, r3 = f_m3.result()
            st_rej, r_rej = f_rej.result()

        assert st0 == 200 and r0["status"] == "shadow_only", f"mixed Mode 0 failed: {st0} {r0}"
        assert st1 == 200 and r1["status"] == "persisted" and r1["persisted"] == 1 and r1["outbox_queued"] == 0, f"mixed Mode 1 failed: {st1} {r1}"
        assert st2 == 200 and r2["status"] == "routed" and r2["persisted"] == 0 and r2["outbox_queued"] == 1, f"mixed Mode 2 failed: {st2} {r2}"
        assert st3 == 200 and r3["status"] == "persisted_and_routed" and r3["persisted"] == 1 and r3["outbox_queued"] == 1, f"mixed Mode 3 failed: {st3} {r3}"
        assert st_rej == 503, f"expected 503 backlog rejection for dev_rej without hurting sibling modes, got {st_rej} {r_rej}"

        # Mode 3 duplicate packet must NOT re-enqueue sys_outbox and must preserve status="persisted_and_routed"
        _, r3_dup = api_req(http_url, "POST", "/api/v1/ingest", {
            "device_id": dev_m3, "msg_id": m3_msg, "ts": m3_ts, "temp": 33.3,
        }, headers={"X-Device-Secret": sec_m3}, expected_statuses=200)
        assert r3_dup["status"] == "persisted_and_routed" and r3_dup["persisted"] == 0 and r3_dup["dedup_skipped"] == 1 and r3_dup["outbox_queued"] == 0, f"unexpected Mode 3 dup: {r3_dup}"

        # Wait for Mode 2 & Mode 3 rows to deliver to ext_pg_table
        wait_until("Mode 2 & Mode 3 outbox delivered", lambda: (
            int(pg_exec(env, f"SELECT count(*) FROM sys_outbox WHERE sink_id='{ext_sink_id}' AND status='delivered';")[1]) == 2
        ), timeout=15, interval=0.3)
        _, ext_cnt, _ = pg_exec(env, f"SELECT count(*) FROM {ext_pg_table};")
        assert int(ext_cnt) == 2, f"expected 2 rows in {ext_pg_table}, got {ext_cnt}"
        _, m2_tbl_null, _ = pg_exec(env, f"SELECT to_regclass('{p_m2['table_name']}') IS NULL;")
        assert m2_tbl_null == "t", "Mode 2 must not create local PG wide table"

        # Delivered outbox auto-cleanup verification (age 1 delivered row >48h, keep 1 recent & 1 dead_letter)
        pg_exec(env, f"""
            UPDATE sys_outbox
            SET updated_at = NOW() - INTERVAL '48 hours'
            WHERE id = (SELECT id FROM sys_outbox WHERE sink_id='{ext_sink_id}' AND status='delivered' ORDER BY id ASC LIMIT 1);
        """)
        dl_dedup = f"v2-dl-keep-{run_id}"
        pg_exec(env, f"""
            INSERT INTO sys_outbox (sink_id, dedup_key, device_id, product_id, payload, status, expire_at, last_error, created_at, updated_at)
            VALUES ('{ext_sink_id}', '{dl_dedup}', '{dev_m2}', '{p_m2['id']}', '{{}}'::jsonb, 'dead_letter', NOW() + INTERVAL '24 hours', 'test_keep', NOW() - INTERVAL '48 hours', NOW() - INTERVAL '48 hours');
        """)
        _, clean_resp = api_req(admin_url, "POST", "/api/v1/admin/outbox/cleanup", {}, headers=admin_hdr, expected_statuses=200)
        assert clean_resp.get("deleted", 0) >= 1, f"expected >=1 deleted delivered row, got {clean_resp}"
        _, rem_deliv, _ = pg_exec(env, f"SELECT count(*) FROM sys_outbox WHERE sink_id='{ext_sink_id}' AND status='delivered';")
        _, rem_dl, _ = pg_exec(env, f"SELECT count(*) FROM sys_outbox WHERE sink_id='{ext_sink_id}' AND dedup_key='{dl_dedup}' AND status='dead_letter';")
        assert int(rem_deliv) == 1 and int(rem_dl) == 1

        log("V2-3 PASS: Mode 2/Mode 3, mixed 0/1/2/3 batch + reject isolation, Mode 3 dedup, and outbox cleanup verified")
        report["v2_3_mixed_modes_and_cleanup"] = {
            "mixed_batch_0_1_2_3": True,
            "reject_isolation_503": True,
            "mode3_dup_suppressed_outbox": True,
            "outbox_cleaned": clean_resp["deleted"],
            "dead_letter_preserved": True,
        }

        # =====================================================================
        # V2-5: Milestone 1A Hardening (Orphan Sinks, Dedup-Before-Reject, Idempotency, Probe & Mixed-Case Secrets)
        # =====================================================================
        log("=== V2-5: Milestone 1A Hardening (Orphan Sinks, Dedup-Before-Reject, Webhook Idempotency, Probe Guard) ===")

        # (b) Dedup-before-backpressure:
        # 1) rej_sink_id is full (1/1); resending rej_fill_msg (netNew == 0) MUST succeed (200 dedup_skipped=1), NOT 503.
        _, rej_dup_res = api_req(http_url, "POST", "/api/v1/ingest", {
            "device_id": dev_rej, "msg_id": rej_fill_msg, "ts": rej_fill_ts, "temp": 11.1,
        }, headers={"X-Device-Secret": sec_rej}, expected_statuses=200)
        assert rej_dup_res.get("dedup_skipped") == 1 and rej_dup_res.get("outbox_queued") == 0, f"expected dedup_skipped=1 on full reject sink, got {rej_dup_res}"

        # 2) Mode 3 atomic SAVEPOINT rollback: bind a Mode 3 product/device to full rej_sink_id -> new event returns 503 AND 0 rows in local PG wide table!
        _, p_m3_rej = api_req(admin_url, "POST", "/api/v1/admin/products", {
            "name": f"v2-p-m3-rej-{run_id}", "local_pg_enabled": True,
        }, headers=admin_hdr, expected_statuses=200)
        created_products.append((p_m3_rej["id"], p_m3_rej["table_name"], p_m3_rej["view_name"]))
        dev_m3_rej = f"v2-m3-rej-{run_id}"
        sec_m3_rej = make_dev(dev_m3_rej, p_m3_rej["id"])
        rt_m3_rej = f"v2-rt-m3-rej-{run_id}"
        api_req(admin_url, "POST", "/api/v1/admin/routes", {
            "id": rt_m3_rej, "name": "Mode3 Reject Route", "device_id": dev_m3_rej, "sink_id": rej_sink_id, "enabled": True,
        }, headers=admin_hdr, expected_statuses=200)
        created_routes.append(rt_m3_rej)

        st_m3_rej, _ = api_req(http_url, "POST", "/api/v1/ingest", {
            "device_id": dev_m3_rej, "msg_id": f"m3-rej-new-{run_id}", "temp": 55.5,
        }, headers={"X-Device-Secret": sec_m3_rej}, expected_statuses=503)
        assert st_m3_rej == 503
        _, m3_rej_rows, _ = pg_exec(env, f"SELECT count(*) FROM {p_m3_rej['table_name']} WHERE device_id='{dev_m3_rej}';")
        assert int(m3_rej_rows) == 0, f"expected atomic SAVEPOINT rollback of local PG wide table on 503, got {m3_rej_rows} rows"
        api_req(admin_url, "DELETE", f"/api/v1/admin/routes/{rt_m3_rej}", headers=admin_hdr, expected_statuses=200)

        # (a) Orphan sink protection on route delete:
        # 1) rej_sink_id still has 1 active pending/retrying row -> DELETE /sinks without ?force returns 409 sink_in_use while route exists
        _, in_use_resp = api_req(admin_url, "DELETE", f"/api/v1/admin/sinks/{rej_sink_id}", headers=admin_hdr, expected_statuses=409)
        assert in_use_resp.get("code") == "sink_in_use", f"expected sink_in_use, got {in_use_resp}"

        # Deleting rej_rule_id transitions rej_sink_id -> draining WITHOUT deleting outbox rows
        _, del_rej_rt = api_req(admin_url, "DELETE", f"/api/v1/admin/routes/{rej_rule_id}", headers=admin_hdr, expected_statuses=200)
        assert rej_sink_id in (del_rej_rt.get("draining_sinks") or []), f"expected {rej_sink_id} in draining_sinks, got {del_rej_rt}"
        _, rej_ls, _ = pg_exec(env, f"SELECT lifecycle_status FROM sys_sinks WHERE id='{rej_sink_id}';")
        _, rej_ob_cnt, _ = pg_exec(env, f"SELECT count(*) FROM sys_outbox WHERE sink_id='{rej_sink_id}' AND status IN ('pending','processing','retrying');")
        assert rej_ls == "draining" and int(rej_ob_cnt) >= 1, f"expected draining with preserved outbox, got status={rej_ls} rows={rej_ob_cnt}"

        _, has_bl_resp = api_req(admin_url, "DELETE", f"/api/v1/admin/sinks/{rej_sink_id}", headers=admin_hdr, expected_statuses=409)
        assert has_bl_resp.get("code") == "sink_has_backlog", f"expected sink_has_backlog, got {has_bl_resp}"
        api_req(admin_url, "DELETE", f"/api/v1/admin/sinks/{rej_sink_id}?force=true", headers=admin_hdr, expected_statuses=200)

        # 2) Dead-letter-only orphan -> archived (enabled=false) & preserved until ?force=true
        arch_sink_id = f"v2-arch-wh-{run_id}"
        arch_rule_id = f"v2-rt-arch-{run_id}"
        created_sinks.append(arch_sink_id)
        created_routes.append(arch_rule_id)
        api_req(admin_url, "POST", "/api/v1/admin/forwarding-rules", {
            "id": arch_rule_id, "name": "V2 Archive Rule", "device_id": dev_m2, "enabled": True,
            "new_sink": {
                "id": arch_sink_id, "name": f"V2 Arch WH {run_id}", "type": "webhook", "enabled": True,
                "config": {"url": "http://10.255.255.1:1/arch", "timeout_seconds": 1},
            },
        }, headers=admin_hdr, expected_statuses=200)
        pg_exec(env, f"""
            INSERT INTO sys_outbox (sink_id, dedup_key, device_id, product_id, payload, status, expire_at, last_error)
            VALUES ('{arch_sink_id}', 'v2-arch-dl-{run_id}', '{dev_m2}', '{p_m2["id"]}', '{{}}'::jsonb, 'dead_letter', NOW() + INTERVAL '24 hours', 'dead_letter_test');
        """)
        _, del_arch_rt = api_req(admin_url, "DELETE", f"/api/v1/admin/routes/{arch_rule_id}", headers=admin_hdr, expected_statuses=200)
        assert arch_sink_id in (del_arch_rt.get("archived_sinks") or []), f"expected {arch_sink_id} in archived_sinks, got {del_arch_rt}"
        _, arch_row, _ = pg_exec(env, f"SELECT lifecycle_status || '|' || enabled::text FROM sys_sinks WHERE id='{arch_sink_id}';")
        assert arch_row in ("archived|false", "archived|f"), f"expected archived|false, got {arch_row!r}"
        _, arch_409 = api_req(admin_url, "DELETE", f"/api/v1/admin/sinks/{arch_sink_id}", headers=admin_hdr, expected_statuses=409)
        assert arch_409.get("code") == "sink_has_backlog"
        api_req(admin_url, "DELETE", f"/api/v1/admin/sinks/{arch_sink_id}?force=true", headers=admin_hdr, expected_statuses=200)

        # 3) Clean orphan -> auto-deleted immediately
        clean_sink_id = f"v2-clean-wh-{run_id}"
        clean_rule_id = f"v2-rt-clean-{run_id}"
        created_sinks.append(clean_sink_id)
        created_routes.append(clean_rule_id)
        api_req(admin_url, "POST", "/api/v1/admin/forwarding-rules", {
            "id": clean_rule_id, "name": "V2 Clean Rule", "device_id": dev_m2, "enabled": True,
            "new_sink": {
                "id": clean_sink_id, "name": f"V2 Clean WH {run_id}", "type": "webhook", "enabled": True,
                "config": {"url": "http://10.255.255.1:1/clean", "timeout_seconds": 1},
            },
        }, headers=admin_hdr, expected_statuses=200)
        _, del_clean_rt = api_req(admin_url, "DELETE", f"/api/v1/admin/routes/{clean_rule_id}", headers=admin_hdr, expected_statuses=200)
        assert clean_sink_id in (del_clean_rt.get("cleaned_sinks") or []), f"expected {clean_sink_id} in cleaned_sinks, got {del_clean_rt}"
        api_req(admin_url, "DELETE", f"/api/v1/admin/sinks/{clean_sink_id}", headers=admin_hdr, expected_statuses=404)

        # (c) Webhook At-Least-Once redelivery idempotency (transient webhook-echo)
        run_cmd(["docker", "compose", "-p", "iothub-verify", "-f", verify_compose, "--env-file", args.env_file, "up", "-d", "webhook-echo"], timeout=60)
        started_verify_webhook = True
        wait_until("webhook-echo ready", lambda: api_req("http://127.0.0.1:8099", "GET", "/healthz", expected_statuses=(200, 500))[0] == 200, timeout=30)
        api_req("http://127.0.0.1:8099", "DELETE", "/stats", expected_statuses=200)

        wh_idem_sink = f"v2-wh-idem-{run_id}"
        wh_idem_rule = f"v2-rt-idem-{run_id}"
        dev_wh_idem = f"v2-wh-dev-{run_id}"
        created_sinks.append(wh_idem_sink)
        created_routes.append(wh_idem_rule)
        sec_wh_idem = make_dev(dev_wh_idem, p_m2["id"])
        api_req(admin_url, "POST", "/api/v1/admin/forwarding-rules", {
            "id": wh_idem_rule, "name": "V2 Webhook Idem Rule", "device_id": dev_wh_idem, "enabled": True,
            "new_sink": {
                "id": wh_idem_sink, "name": f"V2 WH Idem {run_id}", "type": "webhook", "enabled": True,
                "config": {
                    "url": "http://webhook-echo:8099/webhook",
                    "ping_url": "http://webhook-echo:8099/healthz",
                    "secret": "wh-idem-secret",
                },
            },
        }, headers=admin_hdr, expected_statuses=200)
        api_req(http_url, "POST", "/api/v1/ingest", {
            "device_id": dev_wh_idem, "msg_id": f"wh-idem-{run_id}", "temp": 29.9,
        }, headers={"X-Device-Secret": sec_wh_idem}, expected_statuses=200)
        wait_until("webhook initial delivery", lambda: (
            int(pg_exec(env, f"SELECT count(*) FROM sys_outbox WHERE sink_id='{wh_idem_sink}' AND status='delivered';")[1]) == 1
        ), timeout=15, interval=0.3)
        _, wh_st1 = api_req("http://127.0.0.1:8099", "GET", "/stats", expected_statuses=200)
        assert wh_st1["count"] == 1 and wh_st1["unique_keys"] == 1, f"unexpected initial webhook stats: {wh_st1}"

        # Force row back to retrying to simulate At-Least-Once redelivery after downstream 200
        pg_exec(env, f"UPDATE sys_outbox SET status='retrying', next_retry_at=NOW() WHERE sink_id='{wh_idem_sink}' AND status='delivered';")
        wait_until("webhook redelivery complete", lambda: (
            int(pg_exec(env, f"SELECT count(*) FROM sys_outbox WHERE sink_id='{wh_idem_sink}' AND status='delivered';")[1]) == 1
            and api_req("http://127.0.0.1:8099", "GET", "/stats", expected_statuses=200)[1]["count"] == 2
        ), timeout=15, interval=0.3)
        _, wh_st2 = api_req("http://127.0.0.1:8099", "GET", "/stats", expected_statuses=200)
        assert wh_st2["count"] == 2 and wh_st2["unique_keys"] == 1, f"redelivery must keep unique_keys==1, got {wh_st2}"

        # (d) prepareProbeSink cross-host secret exfiltration guard & mixed-case secret preservation on PUT
        # Same host/port -> inherits stored secret and passes (200)
        same_probe_cfg = dict(pg_ext_cfg)
        same_probe_cfg["password"] = "***"
        api_req(admin_url, "POST", "/api/v1/admin/sinks/test-raw", {
            "sink_id": ext_sink_id, "type": "pg_external", "config": same_probe_cfg,
        }, headers=admin_hdr, expected_statuses=200)
        # Changed host ("iot-hub-postgres" resolves to same PG container on iot-hub-net) -> MUST NOT inherit stored password -> auth fails (400/502)
        exfil_probe_cfg = dict(same_probe_cfg)
        exfil_probe_cfg["host"] = "iot-hub-postgres"
        st_exfil, _ = api_req(admin_url, "POST", "/api/v1/admin/sinks/test-raw", {
            "sink_id": ext_sink_id, "type": "pg_external", "config": exfil_probe_cfg,
        }, headers=admin_hdr, expected_statuses=(400, 502))
        assert st_exfil in (400, 502)

        # Mixed-case secret preservation on PUT ("Password" capital P)
        mc_sink_id = f"v2-mc-pg-{run_id}"
        created_sinks.append(mc_sink_id)
        mc_cfg = {
            "host": "postgres",
            "port": 5432,
            "database": env.get("PG_DB", "iot_hub"),
            "user": env.get("PG_USER", "iothub"),
            "Password": env.get("PG_PASSWORD", ""),
            "ssl_mode": "disable",
            "schema": "public",
            "table_name": ext_pg_table,
        }
        _, mc_created = api_req(admin_url, "POST", "/api/v1/admin/sinks", {
            "id": mc_sink_id, "name": f"V2 MixedCase PG {run_id}", "type": "pg_external", "enabled": True, "config": mc_cfg,
        }, headers=admin_hdr, expected_statuses=200)
        assert mc_created["config"].get("Password") == "***", f"expected masked Password on POST, got {mc_created['config']}"
        mc_put_cfg = dict(mc_cfg)
        mc_put_cfg["Password"] = "***"
        _, mc_upd = api_req(admin_url, "PUT", f"/api/v1/admin/sinks/{mc_sink_id}", {
            "name": f"V2 MixedCase PG Updated {run_id}", "type": "pg_external", "enabled": True, "config": mc_put_cfg,
        }, headers=admin_hdr, expected_statuses=200)
        assert mc_upd["config"].get("Password") == "***"
        api_req(admin_url, "POST", f"/api/v1/admin/sinks/{mc_sink_id}/test", {}, headers=admin_hdr, expected_statuses=200)
        api_req(admin_url, "DELETE", f"/api/v1/admin/sinks/{mc_sink_id}?force=true", headers=admin_hdr, expected_statuses=200)

        log("V2-5 PASS: Orphan sink lifecycle (draining/archived/cleaned), dedup-before-reject + Mode 3 SAVEPOINT rollback, webhook idempotency, and probe/mixed-case secret guards verified")
        report["v2_5_milestone_1a"] = {
            "dedup_before_backpressure": True,
            "mode3_savepoint_rollback": True,
            "orphan_draining_archived_cleaned": True,
            "webhook_redelivery_unique_keys": wh_st2["unique_keys"],
            "probe_cross_host_blocked_status": st_exfil,
            "mixed_case_secret_preserved": True,
        }

        # =====================================================================
        # V2-4: Security & Reliability Regression
        # =====================================================================
        log("=== V2-4: Security & Reliability Regression ===")
        st_bad, _ = api_req(http_url, "POST", "/api/v1/ingest", {
            "device_id": dev_m1, "temp": 10.0,
        }, headers={"X-Device-Secret": "wrong-secret"}, expected_statuses=(401, 403))
        s_bad, rc_bad = mqtt_connect(host, 1883, dev_m1, username=dev_m1, password="wrong-secret")
        assert rc_bad != 0 or s_bad is None
        if s_bad:
            s_bad.close()

        _, ov_acl1 = api_req(admin_url, "GET", "/api/v1/admin/overview", headers=admin_hdr, expected_statuses=200)
        acl_before = ov_acl1["stats"]["acl_denied"]
        s_acl, rc_acl = mqtt_connect(host, 1883, dev_m1, username=dev_m1, password=dev_secret)
        assert rc_acl == 0
        mqtt_publish(s_acl, f"devices/{dev_other}/telemetry", json.dumps({"temp": 999.0}), qos=1, packet_id=9)
        time.sleep(0.2)
        _, ov_acl2 = api_req(admin_url, "GET", "/api/v1/admin/overview", headers=admin_hdr, expected_statuses=200)
        assert ov_acl2["stats"]["acl_denied"] > acl_before, "cross-device MQTT publish ACL not rejected"
        mqtt_disconnect(s_acl)

        s_ok, rc_ok = mqtt_connect(host, 1883, dev_m1, username=dev_m1, password=dev_secret)
        assert rc_ok == 0
        s_ok.settimeout(2.5)
        t0 = time.time()
        _, kick_res = api_req(admin_url, "POST", f"/api/v1/admin/devices/{dev_m1}/status", {"status": "disabled"}, headers=admin_hdr, expected_statuses=200)
        assert kick_res["kicked"] >= 1, f"expected >=1 kicked, got {kick_res}"
        try:
            rem = s_ok.recv(1024)
            if rem != b"":
                s_ok.recv(1024)
        except Exception:
            pass
        kick_s = time.time() - t0
        assert kick_s < 2.0, f"MQTT kick took {kick_s:.3f}s"
        mqtt_disconnect(s_ok)

        s_dis, rc_dis = mqtt_connect(host, 1883, dev_m1, username=dev_m1, password=dev_secret)
        assert rc_dis != 0 or s_dis is None, "disabled device MQTT reconnect succeeded"
        if s_dis:
            s_dis.close()

        api_req(admin_url, "POST", "/api/v1/readonly/query?table=v_dtu_temperature", {}, headers=ro_hdr, expected_statuses=405)

        tls8883 = test_pqc_tls13(host, 8883)
        tls8443 = test_pqc_tls13(host, 8443)

        log(f"V2-4 PASS: bad_http={st_bad}, acl_denied={acl_before}->{ov_acl2['stats']['acl_denied']}, kick={kick_s:.3f}s, readonly_post=405, {tls8443}")
        report["v2_4_security_regression"] = {
            "bad_secret_http": st_bad,
            "acl_denied": f"{acl_before}->{ov_acl2['stats']['acl_denied']}",
            "disable_kick_s": round(kick_s, 3),
            "readonly_post_status": 405,
            "tls_8883": tls8883,
            "tls_8443": tls8443,
        }

    finally:
        log("Cleaning up temporary v2 test artifacts...")
        for rid in created_routes + [legacy_route_id]:
            try:
                api_req(admin_url, "DELETE", f"/api/v1/admin/routes/{rid}", headers=admin_hdr, expected_statuses=(200, 404))
            except Exception as e:
                log(f"warn cleanup route {rid}: {e}")
        for sid in created_sinks + [legacy_sink_id]:
            try:
                api_req(admin_url, "DELETE", f"/api/v1/admin/sinks/{sid}?force=true", headers=admin_hdr, expected_statuses=(200, 404))
            except Exception as e:
                log(f"warn cleanup sink {sid}: {e}")
        if started_verify_webhook:
            run_cmd(["docker", "compose", "-p", "iothub-verify", "-f", verify_compose, "--env-file", args.env_file, "down"], check=False, timeout=60)

        for did in created_devices:
            pg_exec(env, f"DELETE FROM sys_outbox WHERE device_id='{did}';", check=False)
            pg_exec(env, f"DELETE FROM sys_devices WHERE id='{did}';", check=False)
        for sid in created_sinks + [legacy_sink_id]:
            pg_exec(env, f"DELETE FROM sys_outbox WHERE sink_id='{sid}';", check=False)
        pg_exec(env, f"DROP TABLE IF EXISTS {ext_pg_table};", check=False)
        for pid, tbl, vw in created_products:
            if vw:
                pg_exec(env, f"DROP VIEW IF EXISTS {vw};", check=False)
            if tbl:
                pg_exec(env, f"DROP TABLE IF EXISTS {tbl};", check=False)
            if pid:
                pg_exec(env, f"DELETE FROM sys_products WHERE id='{pid}';", check=False)

        run_cmd(["docker", "kill", "-s", "HUP", "iot-hub"], check=False)
        time.sleep(1.0)
        wait_until("iot-hub healthy after cleanup SIGHUP", lambda: api_req(admin_url, "GET", "/api/v1/healthz", expected_statuses=(200, 503))[0] == 200, timeout=20)

    containers_end = verify_two_healthy_containers()
    report["containers"] = containers_end
    report["status"] = "ALL_PASS"
    print("\n=== V2 DECOUPLED ACCEPTANCE REPORT JSON ===")
    print(json.dumps(report, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
