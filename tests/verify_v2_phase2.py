#!/usr/bin/env python3
"""
IoT-Hub v2.2.1 Phase 2 E2E Verification Suite

Covers:
  - P2-1: Modular offline JS assets (/js/core.js..ops.js, /app.js), gzip + ETag 304,
          path traversal (/js/../app.js, encoded variants) 404 rejection, and zero external CDNs in index.html.
  - P2-2: GET /api/v1/admin/overview returns version == "v2.2.1", timescale status (with license_notice),
          and cluster sync bus status (enabled, instance_id, connected).
  - P2-3: Custom product table_name creation & sys_* prefix defense-in-depth 400 guard (table_name / id / view_name).
  - P2-4: Mixed-case Thing Model property mapping (Dev_Temperature -> column_name "temperature", MotorRPM -> "motor_rpm"):
          creates lowercase PG columns, ingests HTTP + MQTT telemetry directly into dedicated columns
          WITHOUT duplicating mapped keys into extra JSONB, and serves via Read-Only API.
  - P2-5: SQL reserved-keyword column mapping (OrderNo -> "order", GroupTag -> "group") with zero 42601 errors.
  - P2-6: Cross-collision guard (new product table_name colliding with existing view_name returns HTTP 409).
  - P2-7: Deferred custom table_name (PUT while has_local_table=False, then enable local_pg_enabled=True).
  - P2-8: Embedded MQTT Business ACK (business_ack_enabled=true -> ACK persisted=True, dedup=False;
          duplicate msg_id+ts retry -> ACK dedup=True & 1 PG row; legacy business_ack_enabled=false -> 0 ACKs & PG row persisted).

Dynamically reads deploy/.env from the repository (or IOT_ENV_FILE); never hardcodes or prints secrets.
"""

import argparse
import datetime
import gzip
import http.client
import json
import os
import re
import socket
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
        raise RuntimeError(
            f"command failed ({proc.returncode}): {' '.join(cmd)}\nstdout: {proc.stdout}\nstderr: {proc.stderr}"
        )
    return proc.returncode, proc.stdout.strip(), proc.stderr.strip()


def raw_http_get(host, port, path, headers=None, timeout=10):
    """Perform a raw HTTP/1.1 GET without client-side path normalization or redirect following."""
    conn = http.client.HTTPConnection(host, port, timeout=timeout)
    try:
        conn.request("GET", path, headers=headers or {})
        resp = conn.getresponse()
        body = resp.read()
        resp_headers = {k.lower(): v for k, v in resp.getheaders()}
        return resp.status, resp_headers, body
    finally:
        conn.close()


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


_PG_CONTAINER_CACHE = None


def resolve_pg_container(env, explicit=None):
    global _PG_CONTAINER_CACHE
    if explicit:
        return explicit
    for cand in (
        os.environ.get("PG_CONTAINER"),
        env.get("PG_CONTAINER"),
    ):
        if cand and cand.strip():
            return cand.strip()
    if _PG_CONTAINER_CACHE:
        return _PG_CONTAINER_CACHE

    want_tsdb = "@timescaledb:" in str(env.get("IOT_PG_DSN", ""))
    if want_tsdb:
        for cand in (os.environ.get("TSDB_CONTAINER"), env.get("TSDB_CONTAINER")):
            if cand and cand.strip():
                _PG_CONTAINER_CACHE = cand.strip()
                return _PG_CONTAINER_CACHE

    compose_proj = (os.environ.get("IOT_COMPOSE_PROJECT") or os.environ.get("COMPOSE_PROJECT_NAME") or "").strip()
    rc, out, _ = run_cmd([
        "docker", "ps", "--filter", "status=running",
        "--format", '{{.Names}}\t{{.Label "com.docker.compose.project"}}\t{{.Label "com.docker.compose.service"}}',
    ], check=False, timeout=15)
    if rc == 0 and out:
        rows = []
        for ln in out.splitlines():
            parts = ln.split("\t")
            if len(parts) >= 3:
                rows.append((parts[0].strip(), parts[1].strip(), parts[2].strip()))
        target_svcs = ("timescaledb", "postgres") if want_tsdb else ("postgres", "timescaledb")
        if compose_proj:
            for name, proj, svc in rows:
                if proj == compose_proj and svc in target_svcs:
                    _PG_CONTAINER_CACHE = name
                    return name
        for preferred in (("iot-hub-timescaledb", "iot-hub-postgres") if want_tsdb else ("iot-hub-postgres", "iot-hub-timescaledb")):
            if any(name == preferred for name, _, _ in rows):
                _PG_CONTAINER_CACHE = preferred
                return preferred
        for name, proj, svc in rows:
            if svc in target_svcs and not proj.startswith("iot-conduit-test-"):
                _PG_CONTAINER_CACHE = name
                return name
    _PG_CONTAINER_CACHE = "iot-hub-timescaledb" if want_tsdb else "iot-hub-postgres"
    return _PG_CONTAINER_CACHE


def pg_exec(env, sql, check=True, pg_container=None):
    container = resolve_pg_container(env, pg_container)
    cmd = [
        "docker", "exec", "-i",
        "-e", f"PGPASSWORD={env.get('PG_PASSWORD', '')}",
        container,
        "psql", "-U", env.get("PG_USER", "iothub"), "-d", env.get("PG_DB", "iot_hub"),
        "-t", "-A", "-v", "ON_ERROR_STOP=1", "-c", sql,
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


# ---------- Minimal MQTT 3.1.1 Client Helpers (stdlib only) ----------

def _mqtt_encode_str(s):
    b = s.encode("utf-8")
    return struct.pack("!H", len(b)) + b


def _mqtt_encode_len(n):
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


def mqtt_connect(host, port, client_id, username="", password="", timeout=10):
    sock = socket.create_connection((host, port), timeout=timeout)
    sock.settimeout(timeout)
    flags = 0x02  # clean session
    payload = _mqtt_encode_str(client_id)
    if username:
        flags |= 0x80
        payload += _mqtt_encode_str(username)
    if password:
        flags |= 0x40
        payload += _mqtt_encode_str(password)
    var_hdr = _mqtt_encode_str("MQTT") + bytes([0x04, flags, 0x00, 30])
    pkt = bytes([0x10]) + _mqtt_encode_len(len(var_hdr) + len(payload)) + var_hdr + payload
    sock.sendall(pkt)
    resp = _recv_exact(sock, 4)
    if len(resp) < 4 or resp[0] != 0x20:
        sock.close()
        raise RuntimeError(f"unexpected MQTT CONNACK: {resp!r}")
    return sock, resp[3]


def mqtt_subscribe(sock, topic, qos=1, packet_id=1, inbound=None, timeout=10.0):
    payload = _mqtt_encode_str(topic) + bytes([qos])
    var_hdr = struct.pack("!H", packet_id)
    pkt = bytes([0x82]) + _mqtt_encode_len(len(var_hdr) + len(payload)) + var_hdr + payload
    sock.sendall(pkt)
    deadline = time.time() + timeout
    while time.time() < deadline:
        rem = max(0.2, deadline - time.time())
        ptype, flags, body = _mqtt_read_packet(sock, timeout=rem)
        if ptype is None:
            return None
        if ptype == 9 and len(body) >= 3:
            return body[2]
        if ptype == 3:
            t, pl, in_qos, pid = _parse_mqtt_publish(flags, body)
            if in_qos == 1 and pid is not None:
                sock.sendall(bytes([0x40, 0x02]) + struct.pack("!H", pid))
            if inbound is not None and t is not None:
                inbound.append((t, pl))
    return None


def mqtt_publish(sock, topic, payload_str, qos=1, packet_id=1, inbound=None, timeout=10.0):
    payload = payload_str.encode("utf-8")
    var_hdr = _mqtt_encode_str(topic)
    hdr_byte = 0x30
    if qos == 1:
        hdr_byte = 0x32
        var_hdr += struct.pack("!H", packet_id)
    pkt = bytes([hdr_byte]) + _mqtt_encode_len(len(var_hdr) + len(payload)) + var_hdr + payload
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
                if inbound is not None and t is not None:
                    inbound.append((t, pl))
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
        ptype, flags, body = _mqtt_read_packet(sock, timeout=min(rem, 0.5))
        if ptype is None:
            continue
        if ptype == 3:
            t, pl, in_qos, pid = _parse_mqtt_publish(flags, body)
            if in_qos == 1 and pid is not None:
                sock.sendall(bytes([0x40, 0x02]) + struct.pack("!H", pid))
            if t is not None:
                msgs.append((t, pl))
    return msgs


def mqtt_disconnect(sock):
    try:
        sock.sendall(b"\xe0\x00")
    except Exception:
        pass
    try:
        sock.close()
    except Exception:
        pass


def main():
    parser = argparse.ArgumentParser(description="IoT-Hub v2.2.1 Phase 2 E2E Verification Suite")
    parser.add_argument("--env-file", default=DEFAULT_ENV_FILE)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--admin-port", type=int, default=8088)
    parser.add_argument("--http-port", type=int, default=8090)
    parser.add_argument("--mqtt-port", type=int, default=1883)
    parser.add_argument("--pg-container", default="", help="Override PostgreSQL container name (auto-detected by default)")
    args = parser.parse_args()

    env = load_env(args.env_file)
    if args.pg_container:
        env["PG_CONTAINER"] = args.pg_container
    host = args.host
    admin_url = f"http://{host}:{args.admin_port}"
    http_url = f"http://{host}:{args.http_port}"
    admin_hdr = {"Authorization": f"Bearer {env['IOT_ADMIN_API_TOKEN']}"}
    ro_hdr = {"X-Readonly-Token": env["IOT_READONLY_API_TOKEN"]}
    run_id = str(int(time.time()))

    custom_tbl = f"p2_custom_tbl_{run_id}"
    custom_view = f"v_{custom_tbl}"
    prod_id = None
    dev_id = f"p2-dev-{run_id}"

    kw_tbl = f"p2_kw_tbl_{run_id}"
    kw_view = f"v_{kw_tbl}"
    kw_prod_id = None
    kw_dev = f"p2-kw-dev-{run_id}"

    deferred_tbl_v1 = f"p2_def_v1_{run_id}"
    deferred_tbl_v2 = f"p2_def_v2_{run_id}"
    deferred_view_v2 = f"v_{deferred_tbl_v2}"
    def_prod_id = None
    collision_prod_id = None
    ack_tbl = f"p2_ack_tbl_{run_id}"
    ack_view = f"v_{ack_tbl}"
    ack_prod_id = None
    ack_dev = f"p2-ack-dev-{run_id}"
    legacy_ack_tbl = f"p2_ack_leg_{run_id}"
    legacy_ack_view = f"v_{legacy_ack_tbl}"
    legacy_ack_prod_id = None
    legacy_ack_dev = f"p2-ack-leg-{run_id}"
    report = {"status": "RUNNING", "version": "v2.2.1", "host": host, "run_id": run_id}

    try:
        # =====================================================================
        # P2-1: Modular Static Assets, Gzip, ETag 304, Traversal 404, Zero CDNs
        # =====================================================================
        log("=== P2-1: Modular Static Assets, Gzip, Traversal Guard & Zero External CDNs ===")
        asset_paths = [
            "/",
            "/app.css",
            "/app.js",
            "/js/core.js",
            "/js/overview.js",
            "/js/products.js",
            "/js/devices.js",
            "/js/forwarding.js",
            "/js/ops.js",
        ]
        index_html = ""
        asset_summary = {}
        for path in asset_paths:
            st_plain, hdr_plain, body_plain = raw_http_get(host, args.admin_port, path)
            assert st_plain == 200, f"GET {path} plain expected 200, got {st_plain}"
            assert len(body_plain) > 0, f"GET {path} returned empty body"
            assert hdr_plain.get("x-content-type-options") == "nosniff", f"{path} missing nosniff header"
            assert hdr_plain.get("cache-control") == "no-cache", f"{path} unexpected cache-control: {hdr_plain}"
            etag = hdr_plain.get("etag", "")
            assert etag, f"{path} missing ETag"

            st_gz, hdr_gz, body_gz = raw_http_get(host, args.admin_port, path, headers={"Accept-Encoding": "gzip"})
            assert st_gz == 200, f"GET {path} gzip expected 200, got {st_gz}"
            assert hdr_gz.get("content-encoding") == "gzip", f"GET {path} expected gzip, got {hdr_gz}"
            decompressed = gzip.decompress(body_gz)
            assert decompressed == body_plain, f"GET {path} gzip decompressed content mismatch"

            st_304, _, body_304 = raw_http_get(host, args.admin_port, path, headers={"If-None-Match": etag})
            assert st_304 == 304 and len(body_304) == 0, f"GET {path} If-None-Match expected 304 empty, got {st_304}"

            asset_summary[path] = {"raw_bytes": len(body_plain), "gzip_bytes": len(body_gz)}
            if path == "/":
                index_html = body_plain.decode("utf-8", errors="strict")

        # Traversal attempts MUST return 404 (raw HTTP without client normalization)
        traversal_paths = [
            "/js/../app.js",
            "/js/..%2Fapp.js",
            "/js/%2e%2e%2findex.html",
            "/js/nonexistent.js",
        ]
        for bad_path in traversal_paths:
            st_bad, _, _ = raw_http_get(host, args.admin_port, bad_path)
            assert st_bad == 404, f"GET {bad_path} expected 404, got {st_bad}"

        # Zero external CDN links in index.html + modular script references present
        ext_refs = re.findall(r'''(?:src|href)\s*=\s*["']\s*(https?://[^"']+)["']''', index_html, flags=re.IGNORECASE)
        assert not ext_refs, f"index.html contains external URL references: {ext_refs}"
        lower_html = index_html.lower()
        for cdn in ("cdn.", "unpkg.com", "jsdelivr", "cdnjs", "fonts.googleapis", "cloudflare"):
            assert cdn not in lower_html, f"index.html references external CDN substring {cdn!r}"
        for mod in ("/js/core.js", "/js/overview.js", "/js/products.js", "/js/devices.js", "/js/forwarding.js", "/js/ops.js", "/app.js"):
            assert mod in index_html, f"index.html missing script reference {mod}"

        log(f"P2-1 PASS: {len(asset_paths)} static assets verified (gzip+ETag304), {len(traversal_paths)} traversal probes=404, 0 external CDNs")
        report["p2_1_static_assets"] = {
            "assets_checked": len(asset_paths),
            "traversal_404_paths": traversal_paths,
            "external_cdns": 0,
            "sizes": asset_summary,
        }

        # =====================================================================
        # P2-2: Overview v2.2.1 + TimescaleDB & Cluster Runtime Status
        # =====================================================================
        log("=== P2-2: Overview API v2.2.1, TimescaleDB & Cluster Status ===")

        def _fetch_connected_overview():
            _, ov_data = api_req(admin_url, "GET", "/api/v1/admin/overview?fresh=1", headers=admin_hdr, expected_statuses=200)
            cl_obj = ov_data.get("cluster")
            if isinstance(cl_obj, dict) and cl_obj.get("enabled") and not cl_obj.get("connected"):
                return None
            return ov_data

        ov = wait_until("cluster bus connected in overview", _fetch_connected_overview, timeout=15, interval=0.5)
        assert ov.get("version") == "v2.2.1", f"expected version v2.2.1, got {ov.get('version')!r}"

        ts = ov.get("timescale")
        assert isinstance(ts, dict), f"overview missing timescale object: {ov}"
        assert ts.get("mode") in ("auto", "true", "false"), f"unexpected timescale.mode: {ts}"
        assert isinstance(ts.get("available"), bool) and isinstance(ts.get("enabled"), bool), f"unexpected timescale flags: {ts}"
        assert isinstance(ts.get("chunk_interval"), str) and ts["chunk_interval"], f"missing chunk_interval: {ts}"
        assert isinstance(ts.get("compress_after"), str) and ts["compress_after"], f"missing compress_after: {ts}"
        assert isinstance(ts.get("retention_days"), int) and ts["retention_days"] >= 0, f"invalid retention_days: {ts}"
        assert isinstance(ts.get("hypertables_count"), int) and isinstance(ts.get("compressed_chunks_count"), int)
        notice = str(ts.get("license_notice") or "")
        assert "TSL" in notice or "Timescale License" in notice, f"timescale.license_notice missing TSL notice: {ts}"

        cl = ov.get("cluster")
        assert isinstance(cl, dict), f"overview missing cluster object: {ov}"
        assert isinstance(cl.get("enabled"), bool), f"missing cluster.enabled: {cl}"
        assert isinstance(cl.get("instance_id"), str) and cl["instance_id"].strip(), f"missing cluster.instance_id: {cl}"
        assert isinstance(cl.get("connected"), bool), f"missing cluster.connected: {cl}"
        if cl["enabled"]:
            assert cl["connected"] is True, f"expected cluster.connected=True when enabled: {cl}"
        events_sent_before = int(cl.get("events_sent", 0))

        log(
            f"P2-2 PASS: version={ov['version']}, timescale(mode={ts['mode']}, avail={ts['available']}, enabled={ts['enabled']}), "
            f"cluster(enabled={cl['enabled']}, id={cl['instance_id']}, connected={cl['connected']}, sent={events_sent_before})"
        )
        report["p2_2_overview"] = {
            "version": ov["version"],
            "timescale": {
                "mode": ts["mode"],
                "available": ts["available"],
                "enabled": ts["enabled"],
                "has_license_notice": True,
            },
            "cluster": {
                "enabled": cl["enabled"],
                "instance_id": cl["instance_id"],
                "connected": cl["connected"],
                "mqtt_mode": cl.get("mqtt_mode"),
            },
        }

        # =====================================================================
        # P2-3: Custom table_name Product & sys_* Prefix Guard (400)
        # =====================================================================
        log("=== P2-3: Custom Product table_name & sys_* Prefix 400 Guard ===")
        api_req(admin_url, "POST", "/api/v1/admin/products", {
            "name": f"Invalid sys table name-{run_id}",
            "default_codec": "mqtt_std",
            "table_name": f"sys_evil_{run_id}",
        }, headers=admin_hdr, expected_statuses=400)

        api_req(admin_url, "POST", "/api/v1/admin/products", {
            "id": f"sys_evil_id_{run_id}",
            "name": f"Invalid sys product ID-{run_id}",
            "default_codec": "mqtt_std",
        }, headers=admin_hdr, expected_statuses=400)

        api_req(admin_url, "POST", "/api/v1/admin/products", {
            "name": f"Invalid sys view name-{run_id}",
            "default_codec": "mqtt_std",
            "table_name": f"ok_tbl_{run_id}",
            "view_name": f"sys_evil_view_{run_id}",
        }, headers=admin_hdr, expected_statuses=400)

        _, prod = api_req(admin_url, "POST", "/api/v1/admin/products", {
            "name": f"Phase2 Custom Wide Table Product-{run_id}",
            "default_codec": "mqtt_std",
            "table_name": custom_tbl,
            "local_pg_enabled": True,
        }, headers=admin_hdr, expected_statuses=200)
        prod_id = prod["id"]
        assert prod["table_name"] == custom_tbl, f"expected table_name={custom_tbl}, got {prod['table_name']}"
        assert prod["view_name"] == custom_view, f"expected view_name={custom_view}, got {prod['view_name']}"
        assert prod.get("local_pg_enabled") is True and prod.get("has_local_table") is True

        _, tbl_exists, _ = pg_exec(env, f"SELECT to_regclass('{custom_tbl}') IS NOT NULL;")
        assert tbl_exists == "t", f"expected PG physical table {custom_tbl} to exist"

        if cl["enabled"]:
            _, ov_after = api_req(admin_url, "GET", "/api/v1/admin/overview?fresh=1", headers=admin_hdr, expected_statuses=200)
            events_sent_after = int((ov_after.get("cluster") or {}).get("events_sent", 0))
            assert events_sent_after > events_sent_before, (
                f"expected cluster.events_sent to increment after product mutation ({events_sent_before} -> {events_sent_after})"
            )

        log(f"P2-3 PASS: sys_* table/id/view rejected with 400; custom table {custom_tbl} & view {custom_view} created")
        report["p2_3_custom_table_and_sys_guard"] = {
            "sys_table_400": True,
            "sys_id_400": True,
            "sys_view_400": True,
            "product_id": prod_id,
            "table_name": custom_tbl,
            "view_name": custom_view,
        }

        # =====================================================================
        # P2-4: Mixed-Case Thing Model column_name Mapping (HTTP + MQTT Ingest)
        # =====================================================================
        log("=== P2-4: Mixed-Case Thing Model column_name Mapping (HTTP + MQTT -> PG Column, zero extra duplication) ===")
        _, prop_resp = api_req(admin_url, "PUT", f"/api/v1/admin/products/{prod_id}/properties", {
            "properties": [
                {
                    "identifier": "Dev_Temperature",
                    "name": "Device Temperature",
                    "data_type": "decimal",
                    "column_name": "temperature",
                    "unit": "°C",
                    "access_mode": "r",
                    "description": "Primary sensor temperature",
                },
                {
                    "identifier": "MotorRPM",
                    "name": "Motor RPM",
                    "data_type": "int",
                    "column_name": "motor_rpm",
                    "unit": "rpm",
                    "access_mode": "r",
                },
                {
                    "identifier": "humidity",
                    "name": "Ambient Humidity",
                    "data_type": "decimal",
                    "unit": "%RH",
                    "access_mode": "r",
                },
            ],
        }, headers=admin_hdr, expected_statuses=200)

        sync_warnings = prop_resp.get("sync_warnings") or []
        assert not sync_warnings, f"expected zero sync_warnings for mapped mixed-case properties, got {sync_warnings}"
        fixed_by_name = {c["name"]: c for c in (prop_resp.get("fixed_columns") or [])}
        assert "temperature" in fixed_by_name and fixed_by_name["temperature"].get("source_field") == "Dev_Temperature", fixed_by_name
        assert "motor_rpm" in fixed_by_name and fixed_by_name["motor_rpm"].get("source_field") == "MotorRPM", fixed_by_name
        assert "humidity" in fixed_by_name, fixed_by_name

        _, col_rows, _ = pg_exec(
            env,
            f"SELECT column_name || ':' || data_type FROM information_schema.columns "
            f"WHERE table_schema = current_schema() AND table_name = '{custom_tbl}' ORDER BY ordinal_position;",
        )
        pg_cols = dict(line.split(":", 1) for line in col_rows.splitlines() if ":" in line)
        assert pg_cols.get("temperature") == "double precision", f"missing lowercase temperature column: {pg_cols}"
        assert pg_cols.get("motor_rpm") == "bigint", f"missing lowercase motor_rpm column: {pg_cols}"
        assert pg_cols.get("humidity") == "double precision", f"missing humidity column: {pg_cols}"
        assert "Dev_Temperature" not in pg_cols and "MotorRPM" not in pg_cols, f"unexpected mixed-case PG column: {pg_cols}"

        _, dev_resp = api_req(admin_url, "POST", "/api/v1/admin/devices", {
            "id": dev_id,
            "product_id": prod_id,
            "name": dev_id,
            "protocol": "mqtt_std",
            "status": "active",
        }, headers=admin_hdr, expected_statuses=200)
        dev_secret = dev_resp["device_secret"]

        # 1) HTTP ingest with mixed-case keys + unmodeled extra field
        _, http_res = api_req(http_url, "POST", "/api/v1/ingest", {
            "device_id": dev_id,
            "msg_id": f"p2-http-{run_id}",
            "Dev_Temperature": 42.75,
            "MotorRPM": 1850,
            "humidity": 55.2,
            "unmodeled_note": "http_extra",
        }, headers={"X-Device-Secret": dev_secret}, expected_statuses=200)
        assert http_res.get("local_pg_persisted") is True, f"expected HTTP local_pg_persisted=True, got {http_res}"

        # 2) MQTT ingest (:1883 QoS 1) with mixed-case keys + unmodeled extra field
        sock_mq, rc_mq = mqtt_connect(host, args.mqtt_port, dev_id, username=dev_id, password=dev_secret)
        assert rc_mq == 0, f"MQTT connect failed rc={rc_mq}"
        puback = mqtt_publish(sock_mq, f"devices/{dev_id}/telemetry", json.dumps({
            "msg_id": f"p2-mqtt-{run_id}",
            "Dev_Temperature": 48.25,
            "MotorRPM": 2100,
            "humidity": 61.5,
            "unmodeled_note": "mqtt_extra",
        }), qos=1, packet_id=1)
        assert len(puback) == 4 and puback[0] == 0x40, f"expected MQTT PUBACK, got {puback!r}"
        mqtt_disconnect(sock_mq)

        # Verify both rows landed in PG dedicated lowercase columns with ZERO extra duplication
        def _query_two_rows():
            _, out, _ = pg_exec(
                env,
                f"SELECT json_agg(json_build_object("
                f"'note', extra->>'unmodeled_note', "
                f"'temperature', temperature, "
                f"'motor_rpm', motor_rpm, "
                f"'humidity', humidity, "
                f"'extra_has_dev_temp', (extra ? 'Dev_Temperature'), "
                f"'extra_has_rpm', (extra ? 'MotorRPM'), "
                f"'extra_has_temp', (extra ? 'temperature'), "
                f"'extra_has_humidity', (extra ? 'humidity')"
                f")) FROM {custom_tbl} WHERE device_id = '{dev_id}';",
            )
            if not out:
                return None
            rows = json.loads(out)
            return rows if isinstance(rows, list) and len(rows) == 2 else None

        pg_rows = wait_until("2 persisted rows (HTTP + MQTT) in PG custom table", _query_two_rows, timeout=15, interval=0.4)
        by_note = {r["note"]: r for r in pg_rows}
        assert "http_extra" in by_note and "mqtt_extra" in by_note, f"unexpected PG rows: {pg_rows}"

        r_http = by_note["http_extra"]
        assert abs(float(r_http["temperature"]) - 42.75) < 1e-6, f"HTTP temperature mismatch: {r_http}"
        assert int(r_http["motor_rpm"]) == 1850, f"HTTP motor_rpm mismatch: {r_http}"
        assert abs(float(r_http["humidity"]) - 55.2) < 1e-6, f"HTTP humidity mismatch: {r_http}"
        assert r_http["extra_has_dev_temp"] is False, f"HTTP Dev_Temperature duplicated into extra JSONB: {r_http}"
        assert r_http["extra_has_rpm"] is False, f"HTTP MotorRPM duplicated into extra JSONB: {r_http}"
        assert r_http["extra_has_temp"] is False and r_http["extra_has_humidity"] is False, r_http

        r_mqtt = by_note["mqtt_extra"]
        assert abs(float(r_mqtt["temperature"]) - 48.25) < 1e-6, f"MQTT temperature mismatch: {r_mqtt}"
        assert int(r_mqtt["motor_rpm"]) == 2100, f"MQTT motor_rpm mismatch: {r_mqtt}"
        assert abs(float(r_mqtt["humidity"]) - 61.5) < 1e-6, f"MQTT humidity mismatch: {r_mqtt}"
        assert r_mqtt["extra_has_dev_temp"] is False, f"MQTT Dev_Temperature duplicated into extra JSONB: {r_mqtt}"
        assert r_mqtt["extra_has_rpm"] is False, f"MQTT MotorRPM duplicated into extra JSONB: {r_mqtt}"
        assert r_mqtt["extra_has_temp"] is False and r_mqtt["extra_has_humidity"] is False, r_mqtt

        # Verify Read-Only API serves the mapped view cleanly
        _, ro_res = api_req(admin_url, "GET", f"/api/v1/readonly/query?table={custom_view}&limit=10", headers=ro_hdr, expected_statuses=200)
        ro_items = ro_res.get("items") or []
        assert len(ro_items) == 2, f"expected 2 readonly rows from {custom_view}, got {len(ro_items)}"
        ro_temps = sorted(float(it["temperature"]) for it in ro_items)
        assert abs(ro_temps[0] - 42.75) < 1e-6 and abs(ro_temps[1] - 48.25) < 1e-6, f"unexpected readonly temperatures: {ro_temps}"

        log(f"P2-4 PASS: HTTP (42.75/1850) + MQTT (48.25/2100) mapped to lowercase PG columns with zero extra JSONB duplication")
        report["p2_4_column_mapping"] = {
            "columns_verified": ["temperature", "motor_rpm", "humidity"],
            "http_row": r_http,
            "mqtt_row": r_mqtt,
            "readonly_rows": len(ro_items),
        }

        # =====================================================================
        # P2-5: SQL Reserved-Keyword Column Mapping ("order", "group")
        # =====================================================================
        log("=== P2-5: SQL Reserved-Keyword Column Mapping (OrderNo -> order, GroupTag -> group) ===")
        _, kw_prod = api_req(admin_url, "POST", "/api/v1/admin/products", {
            "name": f"Phase2 Keyword Column Product-{run_id}",
            "default_codec": "http",
            "table_name": kw_tbl,
            "local_pg_enabled": True,
        }, headers=admin_hdr, expected_statuses=200)
        kw_prod_id = kw_prod["id"]

        _, kw_prop_resp = api_req(admin_url, "PUT", f"/api/v1/admin/products/{kw_prod_id}/properties", {
            "properties": [
                {
                    "identifier": "OrderNo",
                    "name": "Work Order No",
                    "data_type": "string",
                    "column_name": "order",
                    "access_mode": "r",
                },
                {
                    "identifier": "GroupTag",
                    "name": "Group Tag",
                    "data_type": "string",
                    "column_name": "group",
                    "access_mode": "r",
                },
            ],
        }, headers=admin_hdr, expected_statuses=200)
        kw_warnings = kw_prop_resp.get("sync_warnings") or []
        assert not kw_warnings, f"expected zero sync_warnings for SQL keyword column mapping, got {kw_warnings}"
        kw_fixed = {c["name"]: c for c in (kw_prop_resp.get("fixed_columns") or [])}
        assert "order" in kw_fixed and kw_fixed["order"].get("source_field") == "OrderNo", kw_fixed
        assert "group" in kw_fixed and kw_fixed["group"].get("source_field") == "GroupTag", kw_fixed

        _, kw_col_rows, _ = pg_exec(
            env,
            f"SELECT column_name || ':' || data_type FROM information_schema.columns "
            f"WHERE table_schema = current_schema() AND table_name = '{kw_tbl}' ORDER BY ordinal_position;",
        )
        kw_pg_cols = dict(line.split(":", 1) for line in kw_col_rows.splitlines() if ":" in line)
        assert kw_pg_cols.get("order") == "text", f"missing quoted 'order' PG column: {kw_pg_cols}"
        assert kw_pg_cols.get("group") == "text", f"missing quoted 'group' PG column: {kw_pg_cols}"

        _, kw_dev_resp = api_req(admin_url, "POST", "/api/v1/admin/devices", {
            "id": kw_dev,
            "product_id": kw_prod_id,
            "name": kw_dev,
            "protocol": "http",
            "status": "active",
        }, headers=admin_hdr, expected_statuses=200)
        kw_secret = kw_dev_resp["device_secret"]

        _, kw_http_res = api_req(http_url, "POST", "/api/v1/ingest", {
            "device_id": kw_dev,
            "msg_id": f"p2-kw-http-{run_id}",
            "OrderNo": "ORD-2026-001",
            "GroupTag": "line-alpha",
            "kw_extra": "ok",
        }, headers={"X-Device-Secret": kw_secret}, expected_statuses=200)
        assert kw_http_res.get("local_pg_persisted") is True, f"expected kw HTTP local_pg_persisted=True, got {kw_http_res}"

        def _query_kw_row():
            _, out, _ = pg_exec(
                env,
                f'SELECT json_agg(json_build_object('
                f'\'order\', "order", '
                f'\'group\', "group", '
                f'\'extra_has_order_no\', (extra ? \'OrderNo\'), '
                f'\'extra_has_group_tag\', (extra ? \'GroupTag\')'
                f')) FROM "{kw_tbl}" WHERE device_id = \'{kw_dev}\';',
            )
            if not out:
                return None
            rows = json.loads(out)
            return rows if isinstance(rows, list) and len(rows) == 1 else None

        kw_pg_rows = wait_until("reserved-keyword row persisted in PG", _query_kw_row, timeout=15, interval=0.4)
        kw_row = kw_pg_rows[0]
        assert kw_row["order"] == "ORD-2026-001", f"unexpected PG 'order' value: {kw_row}"
        assert kw_row["group"] == "line-alpha", f"unexpected PG 'group' value: {kw_row}"
        assert kw_row["extra_has_order_no"] is False and kw_row["extra_has_group_tag"] is False, kw_row

        _, kw_ro = api_req(admin_url, "GET", f"/api/v1/readonly/query?table={kw_view}&limit=10", headers=ro_hdr, expected_statuses=200)
        kw_ro_items = kw_ro.get("items") or []
        assert len(kw_ro_items) == 1, f"expected 1 readonly row from {kw_view}, got {kw_ro}"
        assert kw_ro_items[0].get("order") == "ORD-2026-001", f"readonly 'order' mismatch: {kw_ro_items[0]}"
        assert kw_ro_items[0].get("group") == "line-alpha", f"readonly 'group' mismatch: {kw_ro_items[0]}"

        log("P2-5 PASS: SQL reserved keywords ('order', 'group') created, ingested, and queried via Readonly API with zero 42601 errors")
        report["p2_5_sql_keyword_columns"] = {
            "columns_verified": ["order", "group"],
            "pg_row": kw_row,
            "readonly_rows": len(kw_ro_items),
        }

        # =====================================================================
        # P2-6: Cross-Collision Guard (table_name collides with existing view_name -> 409)
        # =====================================================================
        log("=== P2-6: Cross-Collision Guard (table_name vs existing view_name -> 409) ===")
        st_col, col_resp = api_req(admin_url, "POST", "/api/v1/admin/products", {
            "name": f"Phase2 Cross Table-View Collision-{run_id}",
            "default_codec": "mqtt_std",
            "table_name": custom_view,
            "local_pg_enabled": False,
        }, headers=admin_hdr)
        if st_col == 200 and isinstance(col_resp, dict) and col_resp.get("id"):
            collision_prod_id = col_resp["id"]
        assert st_col == 409, f"expected 409 when table_name={custom_view} collides with existing view_name, got {st_col}: {col_resp}"

        log(f"P2-6 PASS: POST product with table_name={custom_view} (colliding with existing view_name) rejected with 409")
        report["p2_6_cross_collision_409"] = {
            "colliding_table_name": custom_view,
            "status": st_col,
        }

        # =====================================================================
        # P2-7: Deferred Custom table_name (PUT while has_local_table=False, then enable)
        # =====================================================================
        log("=== P2-7: Deferred Custom table_name (update before materialization, then enable local_pg_enabled) ===")
        _, def_prod = api_req(admin_url, "POST", "/api/v1/admin/products", {
            "name": f"Phase2 Deferred Table Rename-{run_id}",
            "default_codec": "http",
            "table_name": deferred_tbl_v1,
            "local_pg_enabled": False,
        }, headers=admin_hdr, expected_statuses=200)
        def_prod_id = def_prod["id"]
        assert def_prod.get("local_pg_enabled") is False and def_prod.get("has_local_table") is False, def_prod
        assert def_prod.get("table_name") == deferred_tbl_v1, def_prod

        _, def_upd1 = api_req(admin_url, "PUT", f"/api/v1/admin/products/{def_prod_id}", {
            "name": f"Phase2 Deferred Table Rename-{run_id}",
            "default_codec": "http",
            "table_name": deferred_tbl_v2,
            "local_pg_enabled": False,
        }, headers=admin_hdr, expected_statuses=200)
        assert def_upd1.get("table_name") == deferred_tbl_v2, f"expected updated table_name={deferred_tbl_v2}, got {def_upd1}"
        assert def_upd1.get("view_name") == deferred_view_v2, f"expected updated view_name={deferred_view_v2}, got {def_upd1}"
        assert def_upd1.get("has_local_table") is False, f"expected has_local_table=False before enabling local PG: {def_upd1}"

        _, def_upd2 = api_req(admin_url, "PUT", f"/api/v1/admin/products/{def_prod_id}", {
            "name": f"Phase2 Deferred Table Rename-{run_id}",
            "default_codec": "http",
            "local_pg_enabled": True,
        }, headers=admin_hdr, expected_statuses=200)
        assert def_upd2.get("local_pg_enabled") is True and def_upd2.get("has_local_table") is True, def_upd2
        assert def_upd2.get("table_name") == deferred_tbl_v2 and def_upd2.get("view_name") == deferred_view_v2, def_upd2

        _, v1_exists, _ = pg_exec(env, f"SELECT to_regclass('{deferred_tbl_v1}') IS NOT NULL;")
        _, v2_exists, _ = pg_exec(env, f"SELECT to_regclass('{deferred_tbl_v2}') IS NOT NULL;")
        _, v2_view_exists, _ = pg_exec(env, f"SELECT to_regclass('{deferred_view_v2}') IS NOT NULL;")
        assert v1_exists == "f", f"old unmaterialized table {deferred_tbl_v1} must NOT exist in PG"
        assert v2_exists == "t" and v2_view_exists == "t", f"updated custom table {deferred_tbl_v2} and view {deferred_view_v2} must exist in PG"

        log(f"P2-7 PASS: deferred table_name updated {deferred_tbl_v1} -> {deferred_tbl_v2} and materialized on local_pg_enabled=True")
        report["p2_7_deferred_custom_table_name"] = {
            "product_id": def_prod_id,
            "initial_table_name": deferred_tbl_v1,
            "updated_table_name": deferred_tbl_v2,
            "updated_view_name": deferred_view_v2,
            "old_table_exists": False,
            "updated_table_exists": True,
        }

        # =====================================================================
        # P2-8: Embedded MQTT Business ACK + Legacy Opt-Out + Dedup Retry
        # =====================================================================
        log("=== P2-8: Embedded MQTT Business ACK + Legacy Opt-Out + Dedup Retry ===")
        _, ack_prod = api_req(admin_url, "POST", "/api/v1/admin/products", {
            "name": f"Phase2 Business ACK Product-{run_id}",
            "default_codec": "mqtt_std",
            "table_name": ack_tbl,
            "local_pg_enabled": True,
            "business_ack_enabled": True,
            "properties": [
                {"identifier": "temp", "name": "Temperature", "data_type": "decimal", "unit": "C"},
            ],
        }, headers=admin_hdr, expected_statuses=200)
        ack_prod_id = ack_prod["id"]
        assert ack_prod.get("business_ack_enabled") is True, f"expected business_ack_enabled=True: {ack_prod}"

        _, ack_dev_resp = api_req(admin_url, "POST", "/api/v1/admin/devices", {
            "id": ack_dev,
            "product_id": ack_prod_id,
            "name": ack_dev,
            "protocol": "mqtt_std",
            "status": "active",
        }, headers=admin_hdr, expected_statuses=200)
        ack_secret = ack_dev_resp["device_secret"]

        ack_topic = f"devices/{ack_dev}/telemetry/ack"
        ack_msg_id = f"p2-ack-{run_id}-1"
        ack_ts_ms = int(time.time() * 1000)

        sock_ack, rc_ack = mqtt_connect(host, args.mqtt_port, ack_dev, username=ack_dev, password=ack_secret)
        assert rc_ack == 0, f"P2-8 MQTT connect failed rc={rc_ack}"
        try:
            inbound_ack = []
            sub_ack_rc = mqtt_subscribe(sock_ack, ack_topic, qos=1, packet_id=1, inbound=inbound_ack)
            assert sub_ack_rc is not None and sub_ack_rc < 0x80, f"P2-8 subscribe {ack_topic} failed rc={sub_ack_rc!r}"

            puback1 = mqtt_publish(sock_ack, f"devices/{ack_dev}/telemetry", json.dumps({
                "msg_id": ack_msg_id,
                "ts": ack_ts_ms,
                "temp": 25.5,
            }), qos=1, packet_id=2, inbound=inbound_ack)
            assert len(puback1) == 4 and puback1[0] == 0x40, f"P2-8 expected PUBACK, got {puback1!r}"

            msgs1 = mqtt_recv_publishes(
                sock_ack,
                wait_sec=5.0,
                stop_when=lambda m: len(m) >= 1,
                existing=inbound_ack,
            )
            assert len(msgs1) >= 1, f"P2-8 expected Business ACK on {ack_topic}, got 0"
            rx_topic1, rx_payload1 = msgs1[0]
            assert rx_topic1 == ack_topic, f"P2-8 unexpected ACK topic {rx_topic1!r} != {ack_topic!r}"
            ack1 = json.loads(rx_payload1)
            assert ack1.get("msg_id") == ack_msg_id, f"P2-8 ACK msg_id mismatch: {ack1}"
            assert ack1.get("status") == "ok", f"P2-8 ACK status != ok: {ack1}"
            assert ack1.get("persisted") is True, f"P2-8 ACK persisted != True: {ack1}"
            assert ack1.get("dedup") is False, f"P2-8 ACK dedup != False: {ack1}"

            # Verify PG wide table has 1 row before dedup retry
            wait_until(
                "P2-8 first row persisted in PG",
                lambda: int(pg_exec(env, f"SELECT COUNT(*) FROM {ack_tbl} WHERE device_id = '{ack_dev}';")[1]) == 1,
                timeout=10,
            )

            # Re-publish identical msg_id + ts -> expect dedup=True and still 1 PG row
            inbound_dedup = []
            puback2 = mqtt_publish(sock_ack, f"devices/{ack_dev}/telemetry", json.dumps({
                "msg_id": ack_msg_id,
                "ts": ack_ts_ms,
                "temp": 25.5,
            }), qos=1, packet_id=3, inbound=inbound_dedup)
            assert len(puback2) == 4 and puback2[0] == 0x40, f"P2-8 dedup expected PUBACK, got {puback2!r}"

            msgs2 = mqtt_recv_publishes(
                sock_ack,
                wait_sec=5.0,
                stop_when=lambda m: len(m) >= 1,
                existing=inbound_dedup,
            )
            assert len(msgs2) >= 1, f"P2-8 expected dedup Business ACK on {ack_topic}, got 0"
            rx_topic2, rx_payload2 = msgs2[0]
            assert rx_topic2 == ack_topic, f"P2-8 unexpected dedup ACK topic {rx_topic2!r}"
            ack2 = json.loads(rx_payload2)
            assert ack2.get("msg_id") == ack_msg_id, f"P2-8 dedup ACK msg_id mismatch: {ack2}"
            assert ack2.get("status") == "ok", f"P2-8 dedup ACK status != ok: {ack2}"
            assert ack2.get("dedup") is True, f"P2-8 dedup ACK expected dedup=True: {ack2}"

            _, row_cnt_after_dedup, _ = pg_exec(env, f"SELECT COUNT(*) FROM {ack_tbl} WHERE device_id = '{ack_dev}';")
            assert int(row_cnt_after_dedup) == 1, f"P2-8 expected 1 PG row after dedup retry, got {row_cnt_after_dedup}"
        finally:
            mqtt_disconnect(sock_ack)

        # Legacy opt-out product (business_ack_enabled=false): 0 ACKs within 1.5s while PG persists row
        _, leg_prod = api_req(admin_url, "POST", "/api/v1/admin/products", {
            "name": f"Phase2 Legacy No-ACK Product-{run_id}",
            "default_codec": "mqtt_std",
            "table_name": legacy_ack_tbl,
            "local_pg_enabled": True,
            "business_ack_enabled": False,
            "properties": [
                {"identifier": "temp", "name": "Temperature", "data_type": "decimal", "unit": "C"},
            ],
        }, headers=admin_hdr, expected_statuses=200)
        legacy_ack_prod_id = leg_prod["id"]
        assert leg_prod.get("business_ack_enabled") is False, f"expected business_ack_enabled=False: {leg_prod}"

        _, leg_dev_resp = api_req(admin_url, "POST", "/api/v1/admin/devices", {
            "id": legacy_ack_dev,
            "product_id": legacy_ack_prod_id,
            "name": legacy_ack_dev,
            "protocol": "mqtt_std",
            "status": "active",
        }, headers=admin_hdr, expected_statuses=200)
        leg_secret = leg_dev_resp["device_secret"]

        leg_ack_topic = f"devices/{legacy_ack_dev}/telemetry/ack"
        sock_leg, rc_leg = mqtt_connect(host, args.mqtt_port, legacy_ack_dev, username=legacy_ack_dev, password=leg_secret)
        assert rc_leg == 0, f"P2-8 legacy MQTT connect failed rc={rc_leg}"
        try:
            inbound_leg = []
            sub_leg_rc = mqtt_subscribe(sock_leg, leg_ack_topic, qos=1, packet_id=10, inbound=inbound_leg)
            assert sub_leg_rc is not None and sub_leg_rc < 0x80, f"P2-8 legacy subscribe failed rc={sub_leg_rc!r}"

            puback_leg = mqtt_publish(sock_leg, f"devices/{legacy_ack_dev}/telemetry", json.dumps({
                "msg_id": f"p2-leg-{run_id}-1",
                "ts": int(time.time() * 1000),
                "temp": 22.2,
            }), qos=1, packet_id=11, inbound=inbound_leg)
            assert len(puback_leg) == 4 and puback_leg[0] == 0x40, f"P2-8 legacy expected PUBACK, got {puback_leg!r}"

            msgs_leg = mqtt_recv_publishes(sock_leg, wait_sec=1.5, existing=inbound_leg)
            assert len(msgs_leg) == 0, f"P2-8 legacy product (business_ack_enabled=false) must receive 0 ACKs, got {msgs_leg}"
        finally:
            mqtt_disconnect(sock_leg)

        wait_until(
            "P2-8 legacy row persisted in PG",
            lambda: int(pg_exec(env, f"SELECT COUNT(*) FROM {legacy_ack_tbl} WHERE device_id = '{legacy_ack_dev}';")[1]) == 1,
            timeout=10,
        )

        log("P2-8 PASS: Embedded MQTT Business ACK (persisted=True/dedup=False -> dedup=True/1 row) & legacy opt-out (0 ACKs, PG persisted)")
        report["p2_8_embedded_business_ack"] = {
            "ack_product_id": ack_prod_id,
            "ack_topic": ack_topic,
            "first_ack": {"status": ack1.get("status"), "persisted": ack1.get("persisted"), "dedup": ack1.get("dedup")},
            "dedup_ack": {"status": ack2.get("status"), "dedup": ack2.get("dedup"), "pg_rows": int(row_cnt_after_dedup)},
            "legacy_opt_out": {"product_id": legacy_ack_prod_id, "acks_received_1_5s": 0, "pg_rows": 1},
        }

        report["status"] = "ALL_PASS"
    finally:
        log("Cleaning up Phase 2 test artifacts...")
        for d_id in (dev_id, kw_dev, ack_dev, legacy_ack_dev):
            try:
                api_req(admin_url, "DELETE", f"/api/v1/admin/devices/{d_id}", headers=admin_hdr, expected_statuses=(200, 404))
            except Exception as e:
                log(f"warn cleanup device {d_id}: {e}")
        for p_id in (prod_id, kw_prod_id, def_prod_id, collision_prod_id, ack_prod_id, legacy_ack_prod_id):
            if p_id:
                try:
                    api_req(admin_url, "DELETE", f"/api/v1/admin/products/{p_id}", headers=admin_hdr, expected_statuses=(200, 404))
                except Exception as e:
                    log(f"warn cleanup product {p_id}: {e}")
        pg_exec(
            env,
            f'DROP VIEW IF EXISTS "{custom_view}", "{kw_view}", "v_{deferred_tbl_v1}", "{deferred_view_v2}", "{ack_view}", "{legacy_ack_view}"; '
            f'DROP TABLE IF EXISTS "{custom_tbl}", "{kw_tbl}", "{deferred_tbl_v1}", "{deferred_tbl_v2}", "{ack_tbl}", "{legacy_ack_tbl}";',
            check=False,
        )

    print("\n=== V2.2.1 PHASE 2 E2E VERIFICATION REPORT JSON ===")
    print(json.dumps(report, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
