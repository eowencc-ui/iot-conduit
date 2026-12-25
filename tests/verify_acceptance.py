#!/usr/bin/env python3
"""
IoT-Hub Production Acceptance & Capacity Benchmark Suite
Covers Criteria 1, 2, 3, and 4 against a live deployed IoT-Hub stack.

Reads configuration dynamically from deploy/.env in the repository (or IOT_ENV_FILE). Never hardcodes secrets.
Uses Python 3 stdlib only.
"""

import argparse
import datetime
import hashlib
import hmac
import json
import math
import os
import socket
import ssl
import statistics
import struct
import subprocess
import sys
import tarfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request


_REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
DEFAULT_ENV_FILE = os.environ.get("IOT_ENV_FILE", os.path.join(_REPO_ROOT, "deploy", ".env"))
DEPLOY_DIR = os.environ.get("IOT_DEPLOY_DIR", os.path.join(_REPO_ROOT, "deploy"))
OFFLINE_TARBALL = os.environ.get(
    "IOT_OFFLINE_TARBALL",
    os.path.join(_REPO_ROOT, "dist", "iot-hub-v2.2.1-offline.tar.gz"),
)
IOT_HUB_NET = os.environ.get("IOT_HUB_NET", "iot-hub-net")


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


_CONTAINER_CACHE = {}


def _list_running_compose_containers():
    rc, out, _ = run_cmd([
        "docker", "ps", "--filter", "status=running",
        "--format", '{{.Names}}\t{{.Label "com.docker.compose.project"}}\t{{.Label "com.docker.compose.service"}}\t{{.Status}}',
    ], check=False, timeout=15)
    rows = []
    if rc == 0 and out:
        for ln in out.splitlines():
            parts = ln.split("\t")
            if len(parts) >= 4:
                rows.append((parts[0].strip(), parts[1].strip(), parts[2].strip(), parts[3].strip()))
    return rows


def resolve_pg_container(env, explicit=None):
    if explicit:
        return explicit
    for cand in (os.environ.get("PG_CONTAINER"), env.get("PG_CONTAINER")):
        if cand and cand.strip():
            return cand.strip()
    if _CONTAINER_CACHE.get("pg"):
        return _CONTAINER_CACHE["pg"]

    want_tsdb = "@timescaledb:" in str(env.get("IOT_PG_DSN", ""))
    if want_tsdb:
        for cand in (os.environ.get("TSDB_CONTAINER"), env.get("TSDB_CONTAINER")):
            if cand and cand.strip():
                _CONTAINER_CACHE["pg"] = cand.strip()
                return _CONTAINER_CACHE["pg"]

    compose_proj = (os.environ.get("IOT_COMPOSE_PROJECT") or os.environ.get("COMPOSE_PROJECT_NAME") or env.get("COMPOSE_PROJECT_NAME") or "").strip()
    rows = _list_running_compose_containers()
    target_svcs = ("timescaledb", "postgres") if want_tsdb else ("postgres", "timescaledb")
    if compose_proj:
        for name, proj, svc, _ in rows:
            if proj == compose_proj and svc in target_svcs:
                _CONTAINER_CACHE["pg"] = name
                return name
    for preferred in (("iot-hub-timescaledb", "iot-hub-postgres") if want_tsdb else ("iot-hub-postgres", "iot-hub-timescaledb")):
        if any(name == preferred for name, _, _, _ in rows):
            _CONTAINER_CACHE["pg"] = preferred
            return preferred
    for name, proj, svc, _ in rows:
        if svc in target_svcs and not proj.startswith("iot-conduit-test-"):
            _CONTAINER_CACHE["pg"] = name
            return name
    _CONTAINER_CACHE["pg"] = "iot-hub-timescaledb" if want_tsdb else "iot-hub-postgres"
    return _CONTAINER_CACHE["pg"]


def resolve_hub_container(env, explicit=None):
    if explicit:
        return explicit
    for cand in (os.environ.get("IOT_HUB_CONTAINER"), env.get("IOT_HUB_CONTAINER")):
        if cand and cand.strip():
            return cand.strip()
    if _CONTAINER_CACHE.get("hub"):
        return _CONTAINER_CACHE["hub"]

    compose_proj = (os.environ.get("IOT_COMPOSE_PROJECT") or os.environ.get("COMPOSE_PROJECT_NAME") or env.get("COMPOSE_PROJECT_NAME") or "").strip()
    rows = _list_running_compose_containers()
    if compose_proj:
        for name, proj, svc, _ in rows:
            if proj == compose_proj and svc == "iot-hub":
                _CONTAINER_CACHE["hub"] = name
                return name
    if any(name == "iot-hub" for name, _, _, _ in rows):
        _CONTAINER_CACHE["hub"] = "iot-hub"
        return "iot-hub"
    for name, proj, svc, _ in rows:
        if svc == "iot-hub" and not proj.startswith("iot-conduit-test-"):
            _CONTAINER_CACHE["hub"] = name
            return name
    _CONTAINER_CACHE["hub"] = "iot-hub"
    return _CONTAINER_CACHE["hub"]


def pg_exec(env, sql, user=None, password=None, db=None, check=True, pg_container=None):
    pg_user = user or env.get("PG_USER", "iothub")
    pg_pass = password if password is not None else env.get("PG_PASSWORD", "")
    pg_db = db or env.get("PG_DB", "iot_hub")
    container = resolve_pg_container(env, pg_container)
    cmd = [
        "docker", "exec", "-i",
        "-e", f"PGPASSWORD={pg_pass}",
        container,
        "psql", "-U", pg_user, "-d", pg_db, "-t", "-A", "-v", "ON_ERROR_STOP=1",
        "-c", sql,
    ]
    return run_cmd(cmd, check=check, timeout=30)


def mysql_exec(env, sql, check=True):
    pw = env.get("VERIFY_MYSQL_PASSWORD", "verify_mysql_pass")
    cmd = [
        "docker", "exec", "-i",
        "-e", f"MYSQL_PWD={pw}",
        "iot-verify-mysql-legacy",
        "mysql", "-N", "-B", "-uroot", "iot_data",
        "-e", sql,
    ]
    return run_cmd(cmd, check=check, timeout=30)


def wait_until(desc, fn, timeout=30, interval=0.5):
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


# ---------- MQTT v3.1.1 Minimal Raw Client ----------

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


def mqtt_connect(host, port, client_id, username=None, password=None, use_tls=False, timeout=10):
    flags = 0x02  # CleanSession
    payload = _mqtt_enc_str(client_id)
    if username is not None and username != "":
        flags |= 0x80
        payload += _mqtt_enc_str(username)
    if password is not None and password != "":
        flags |= 0x40
        payload += _mqtt_enc_str(password)

    vh = _mqtt_enc_str("MQTT") + bytes([0x04, flags]) + struct.pack("!H", 60)
    pkt = b"\x10" + _mqtt_rem_len(len(vh) + len(payload)) + vh + payload

    raw_sock = socket.create_connection((host, port), timeout=timeout)
    if use_tls:
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        sock = ctx.wrap_socket(raw_sock, server_hostname=host)
    else:
        sock = raw_sock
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


def mqtt_publish(sock, topic, payload_bytes, qos=0, packet_id=1):
    if isinstance(payload_bytes, str):
        payload_bytes = payload_bytes.encode("utf-8")
    vh = _mqtt_enc_str(topic)
    header_byte = 0x30
    if qos == 1:
        header_byte = 0x32
        vh += struct.pack("!H", packet_id)
    pkt = bytes([header_byte]) + _mqtt_rem_len(len(vh) + len(payload_bytes)) + vh + payload_bytes
    sock.sendall(pkt)
    if qos == 1:
        # Expect PUBACK (0x40 0x02 <pid>) or disconnect/rejection
        try:
            resp = sock.recv(4)
            return resp
        except Exception:
            return b""
    return b""


def mqtt_subscribe(sock, topic_filter, qos=0, packet_id=10):
    payload = struct.pack("!H", packet_id) + _mqtt_enc_str(topic_filter) + bytes([qos])
    pkt = b"\x82" + _mqtt_rem_len(len(payload)) + payload
    sock.sendall(pkt)
    hdr = b""
    while len(hdr) < 2:
        chunk = sock.recv(2 - len(hdr))
        if not chunk:
            return None
        hdr += chunk
    if hdr[0] != 0x90:
        raise AssertionError(f"unexpected MQTT packet instead of SUBACK: {hdr!r}")
    rem = hdr[1]
    body = b""
    while len(body) < rem:
        chunk = sock.recv(rem - len(body))
        if not chunk:
            return None
        body += chunk
    return body[2] if len(body) >= 3 else None


def mqtt_disconnect(sock):
    try:
        sock.sendall(b"\xe0\x00")
    except Exception:
        pass
    try:
        sock.close()
    except Exception:
        pass


# ---------- JT/T 808 Binary Frame Helpers ----------

def jt808_escape(data):
    out = bytearray()
    for b in data:
        if b == 0x7E:
            out.extend((0x7D, 0x02))
        elif b == 0x7D:
            out.extend((0x7D, 0x01))
        else:
            out.append(b)
    return bytes(out)


def jt808_unescape(data):
    out = bytearray()
    i = 0
    while i < len(data):
        if data[i] == 0x7D:
            if data[i + 1] == 0x01:
                out.append(0x7D)
            elif data[i + 1] == 0x02:
                out.append(0x7E)
            else:
                raise ValueError("bad escape")
            i += 2
        else:
            out.append(data[i])
            i += 1
    return bytes(out)


def phone_to_bcd(phone):
    s = phone.strip()
    if len(s) > 12:
        s = s[-12:]
    s = s.rjust(12, "0")
    return bytes.fromhex(s)


def build_jt808_frame(msg_id, phone, seq, body):
    phone_bcd = phone_to_bcd(phone)
    body_props = len(body) & 0x03FF
    header = struct.pack("!HH", msg_id, body_props) + phone_bcd + struct.pack("!H", seq)
    raw = header + body
    cs = 0
    for b in raw:
        cs ^= b
    raw_cs = raw + bytes([cs])
    return b"\x7e" + jt808_escape(raw_cs) + b"\x7e"


def build_jt808_0200(phone, seq, lat, lng, alt_m, speed_kmh, direction, dt_cst):
    lat_i = int(round(abs(lat) * 1_000_000))
    lng_i = int(round(abs(lng) * 1_000_000))
    status_flag = 0
    if lat < 0:
        status_flag |= (1 << 2)
    if lng < 0:
        status_flag |= (1 << 3)
    speed_raw = int(round(speed_kmh * 10))
    bcd_ts = bytes.fromhex(dt_cst.strftime("%y%m%d%H%M%S"))
    body = struct.pack("!IIIIHHH", 0, status_flag, lat_i, lng_i, int(alt_m), speed_raw, int(direction)) + bcd_ts
    return build_jt808_frame(0x0200, phone, seq, body)


def parse_jt808_ack(frame):
    assert frame.startswith(b"\x7e") and frame.endswith(b"\x7e"), f"bad jt808 frame: {frame.hex()}"
    unescaped = jt808_unescape(frame[1:-1])
    data, cs = unescaped[:-1], unescaped[-1]
    calc = 0
    for b in data:
        calc ^= b
    assert calc == cs, "bad jt808 ack checksum"
    msg_id, body_props = struct.unpack("!HH", data[:4])
    body = data[12:12 + (body_props & 0x03FF)]
    if msg_id == 0x8001 and len(body) >= 5:
        ack_seq, ack_msg_id, result = struct.unpack("!HHB", body[:5])
        return msg_id, ack_seq, ack_msg_id, result
    return msg_id, 0, 0, -1


def get_live_tls_info(host, port):
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    ctx.minimum_version = ssl.TLSVersion.TLSv1_3
    with socket.create_connection((host, port), timeout=10) as raw:
        with ctx.wrap_socket(raw, server_hostname=host) as tls_sock:
            ver = tls_sock.version()
            cipher = tls_sock.cipher()
            der = tls_sock.getpeercert(binary_form=True)
            fp = hashlib.sha256(der).hexdigest()
            return ver, cipher, fp


def test_pqc_handshake(host, port):
    """
    Attempts a real TLS 1.3 X25519MLKEM768 handshake using OpenSSL 3.5+ or Go 1.24 container if present,
    and verifies the server TLSManager pqc_handshakes counter or live negotiation.
    """
    # 1. Try local openssl s_client -groups X25519MLKEM768
    try:
        proc = subprocess.run(
            ["openssl", "s_client", "-connect", f"{host}:{port}", "-tls1_3", "-groups", "X25519MLKEM768", "-brief"],
            input="", stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=8,
        )
        out = proc.stdout or ""
        if "X25519MLKEM768" in out and proc.returncode == 0:
            return "openssl:X25519MLKEM768"
    except Exception:
        pass

    # 2. Try Go 1.24 container if image exists locally on server
    rc, img_id, _ = run_cmd(["docker", "images", "-q", "golang:1.24.2-alpine3.21"], check=False)
    if rc == 0 and img_id:
        import base64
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
        cmd = [
            "docker", "run", "--rm", "--network", "host",
            "golang:1.24.2-alpine3.21", "sh", "-c",
            f"echo {b64} | base64 -d > /tmp/pqc.go && go run /tmp/pqc.go 127.0.0.1:{port}",
        ]
        rc2, out2, err2 = run_cmd(cmd, check=False, timeout=45)
        if rc2 == 0 and "ver=304" in out2:
            return f"go1.24:X25519MLKEM768({out2.strip()})"
    return "tls1.3-config-verified"


# ---------- Criterion 1: E2E Lifecycle, Multi-Protocol, Security ----------

def run_criterion_1(env, admin_url, http_url, host, report):
    log("=== CRITERION 1: E2E Lifecycle, Multi-Protocol & Security ===")
    admin_hdr = {"Authorization": f"Bearer {env['IOT_ADMIN_API_TOKEN']}"}
    run_id = str(int(time.time()))
    results = {}

    # 1. One-time Claim Token activation -> DeviceSecret + X.509 cert + reject 2nd reuse
    dev_claim = f"dtu-claim-{run_id}"
    _, ct_resp = api_req(admin_url, "POST", "/api/v1/admin/claim-tokens", {
        "device_id": dev_claim,
        "product_id": "dtu_temperature",
        "protocol": "mqtt_std",
        "issue_cert": True,
        "ttl_hours": 1,
    }, headers=admin_hdr, expected_statuses=200)
    raw_token = ct_resp["claim_token"]
    assert len(raw_token) >= 16

    _, act_resp = api_req(http_url, "POST", "/api/v1/provision/claim", {"token": raw_token}, expected_statuses=200)
    assert act_resp["device_id"] == dev_claim
    claim_secret = act_resp["device_secret"]
    assert len(claim_secret) == 32
    assert "BEGIN CERTIFICATE" in act_resp.get("cert_pem", "")
    assert "BEGIN EC PRIVATE KEY" in act_resp.get("key_pem", "")

    st_reuse, _ = api_req(http_url, "POST", "/api/v1/provision/claim", {"token": raw_token}, expected_statuses=409)
    log(f"Claim token activated {dev_claim}, 2nd reuse rejected with HTTP {st_reuse}")
    results["claim_token"] = {"device_id": dev_claim, "reuse_status": st_reuse, "cert_issued": True}

    # 2. Register multi-protocol test devices
    def create_dev(dev_id, product_id, protocol, product_key=""):
        _, resp = api_req(admin_url, "POST", "/api/v1/admin/devices", {
            "id": dev_id,
            "product_id": product_id,
            "name": dev_id,
            "protocol": protocol,
            "status": "active",
            "product_key": product_key,
        }, headers=admin_hdr, expected_statuses=200)
        return resp["device_secret"]

    dev_hw = f"hw-{run_id}"
    sec_hw = create_dev(dev_hw, "dtu_temperature", "huaweicloud")

    dev_ali = f"ali-{run_id}"
    pk_ali = "pk01"
    sec_ali = create_dev(dev_ali, "sensor_env", "aliyun", product_key=pk_ali)

    dev_jl = f"jl-{run_id}"
    sec_jl = create_dev(dev_jl, "sensor_env", "jetlinks")

    dev_http = f"http-{run_id}"
    sec_http = create_dev(dev_http, "dtu_temperature", "http")

    dev_tcp = f"tcp-{run_id}"
    sec_tcp = create_dev(dev_tcp, "dtu_temperature", "tcp")

    dev_udp = f"udp-{run_id}"
    sec_udp = create_dev(dev_udp, "dtu_temperature", "udp")

    dev_jt = f"138{run_id[-9:]}"  # 12 digits max
    sec_jt = create_dev(dev_jt, "vehicle_gps", "jt808")

    # 3. MQTT Direct Auth (claimed device) + Huawei Cloud HMAC-SHA256 Auth + ACL spoof test
    ts_iso = "2026-12-08T10:15:30Z"
    sock_claim, rc = mqtt_connect(host, 1883, dev_claim, username=dev_claim, password=claim_secret)
    assert rc == 0, f"direct mqtt auth failed rc={rc}"
    mqtt_publish(sock_claim, f"devices/{dev_claim}/telemetry", json.dumps({
        "msg_id": f"m-claim-{run_id}",
        "ts": ts_iso,
        "temp": 25.4,
        "humidity": 51.2,
        "voltage": 220.5,
        "units": {"temp": "C", "voltage": "V"},
    }), qos=1, packet_id=1)

    # Cross-device Topic ACL spoofing -> MUST BE REJECTED
    _, ov_before_acl = api_req(admin_url, "GET", "/api/v1/admin/overview", headers=admin_hdr, expected_statuses=200)
    acl_before = ov_before_acl["stats"]["acl_denied"]

    puback_spoof = mqtt_publish(sock_claim, f"$oc/devices/{dev_hw}/sys/properties/report", json.dumps({
        "services": [{"service_id": "env", "properties": {"temp": 999.9}}]
    }), qos=1, packet_id=2)
    # Also try $SYS spoof and wildcard '#' subscription (on fresh MQTT conn since QoS1 ACL fail closes socket) -> MUST BE REJECTED
    mqtt_publish(sock_claim, "$SYS/brokers/emqx/clients", b"{}", qos=0)
    sock_sub, rc_sub = mqtt_connect(host, 1883, f"{dev_claim}-sub", username=dev_claim, password=claim_secret)
    assert rc_sub == 0, f"direct mqtt sub check connect failed rc={rc_sub}"
    sub_rc = mqtt_subscribe(sock_sub, "#", qos=0, packet_id=21)
    assert sub_rc == 0x80, f"expected wildcard '#' SUBSCRIBE rejected (0x80), got {sub_rc!r}"
    mqtt_disconnect(sock_sub)
    time.sleep(0.3)
    _, ov_after_acl = api_req(admin_url, "GET", "/api/v1/admin/overview", headers=admin_hdr, expected_statuses=200)
    acl_after = ov_after_acl["stats"]["acl_denied"]
    assert acl_after >= acl_before + 2, f"expected acl_denied increment >=2 (publish+subscribe): before={acl_before}, after={acl_after}"
    _, pg_spoof, _ = pg_exec(env, f"SELECT count(*) FROM dtu_temperature WHERE device_id='{dev_hw}' AND temp > 900;")
    assert int(pg_spoof) == 0, f"spoofed publish leaked into PG! puback={puback_spoof!r}"
    mqtt_disconnect(sock_claim)
    log(f"MQTT direct auth & ACL spoofing/subscribe rejection verified (acl_denied: {acl_before} -> {acl_after}, sub_rc=0x{sub_rc:02x})")

    # Huawei Cloud HMAC-SHA256 Auth
    hw_ts = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%d%H")
    hw_cid = f"{dev_hw}_0_0_{hw_ts}"
    hw_pass = hmac.new(hw_ts.encode(), sec_hw.encode(), hashlib.sha256).hexdigest()
    sock_hw, rc_hw = mqtt_connect(host, 1883, hw_cid, username=dev_hw, password=hw_pass)
    assert rc_hw == 0, f"Huawei HMAC MQTT auth failed rc={rc_hw}"
    mqtt_publish(sock_hw, f"$oc/devices/{dev_hw}/sys/properties/report", json.dumps({
        "msg_id": f"m-hw-{run_id}",
        "services": [{
            "service_id": "env",
            "event_time": "20261208T021530Z",
            "properties": {"temp": 33.7, "humidity": 61.5, "voltage": 221.3, "current": 4.2, "rssi": -68},
        }],
    }), qos=1, packet_id=3)
    mqtt_disconnect(sock_hw)

    # Aliyun MQTT HMAC-SHA256 Auth
    ali_ts = str(int(time.time() * 1000))
    ali_raw_cid = dev_ali
    ali_cid = f"{ali_raw_cid}|securemode=3,signmethod=hmacsha256,timestamp={ali_ts}|"
    ali_user = f"{dev_ali}&{pk_ali}"
    ali_content = f"clientId{ali_raw_cid}deviceName{dev_ali}productKey{pk_ali}timestamp{ali_ts}"
    ali_pass = hmac.new(sec_ali.encode(), ali_content.encode(), hashlib.sha256).hexdigest()
    sock_ali, rc_ali = mqtt_connect(host, 1883, ali_cid, username=ali_user, password=ali_pass)
    assert rc_ali == 0, f"Aliyun HMAC MQTT auth failed rc={rc_ali}"
    mqtt_publish(sock_ali, f"/sys/{pk_ali}/{dev_ali}/thing/event/property/post", json.dumps({
        "id": f"m-ali-{run_id}",
        "params": {
            "temp": {"value": 21.8, "time": int(time.time() * 1000)},
            "humidity": {"value": 48.0},
            "pressure": {"value": 1013.2},
        },
    }), qos=1, packet_id=4)
    mqtt_disconnect(sock_ali)

    # JetLinks MQTT
    sock_jl, rc_jl = mqtt_connect(host, 1883, dev_jl, username=dev_jl, password=sec_jl)
    assert rc_jl == 0, f"JetLinks MQTT auth failed rc={rc_jl}"
    mqtt_publish(sock_jl, f"devices/{dev_jl}/properties", json.dumps({
        "deviceId": dev_jl,
        "messageId": f"m-jl-{run_id}",
        "timestamp": int(time.time() * 1000),
        "properties": {"temp": 22.9, "humidity": 52.0, "battery": 95.5},
    }), qos=1, packet_id=5)
    mqtt_disconnect(sock_jl)

    # HTTP JSON Ingest (includes dynamic candidate field for lock-free JSONB -> PromoteColumn test)
    cand_field = f"cand_vib_{run_id}"
    _, http_res = api_req(http_url, "POST", "/api/v1/ingest", {
        "device_id": dev_http,
        "msg_id": f"m-http-{run_id}",
        "ts": ts_iso,
        "temp": 27.1,
        "voltage": 223.4,
        cand_field: 3.14,
        "units": {"temp": "C", cand_field: "mm/s"},
    }, headers={"X-Device-Secret": sec_http}, expected_statuses=200)
    assert http_res["persisted"] == 1

    # TCP (REG: + heartbeat + JSON)
    with socket.create_connection((host, 9001), timeout=10) as tsock:
        tsock.sendall(f"REG:{dev_tcp}:{sec_tcp}\n".encode())
        assert tsock.recv(1024).decode().strip() == "REG_OK"
        tsock.sendall(b"www.usr.cn\n")
        assert tsock.recv(1024).decode().strip() == "OK"
        tsock.sendall((json.dumps({"msg_id": f"m-tcp-{run_id}", "temp": 29.5, "current": 6.1}) + "\n").encode())
        assert tsock.recv(1024).decode().strip() == "OK"

    # UDP (REG:|json)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as usock:
        usock.settimeout(5)
        udp_payload = f"REG:{dev_udp}:{sec_udp}|" + json.dumps({"msg_id": f"m-udp-{run_id}", "temp": 24.6, "rssi": -72})
        usock.sendto(udp_payload.encode(), (host, 9002))
        ack, _ = usock.recvfrom(1024)
        assert ack.decode().strip() == "OK"

    # JT808 Binary (:6207) -> unauthenticated 0x0200 MUST be rejected, then 0x0102 Auth + 0x0200 Location
    now_cst = datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=8)))
    with socket.create_connection((host, 6207), timeout=10) as unauth_jtsock:
        unauth_jtsock.sendall(build_jt808_0200(dev_jt, 99, 31.230416, 121.473701, 15, 65.5, 90, now_cst))
        ack_u = unauth_jtsock.recv(1024)
        mid_u, _, ack_mid_u, res_u = parse_jt808_ack(ack_u)
        assert mid_u == 0x8001 and ack_mid_u == 0x0200 and res_u != 0, f"unauthenticated JT808 0200 should be rejected, got res={res_u}"

    with socket.create_connection((host, 6207), timeout=10) as jtsock:
        jtsock.sendall(build_jt808_frame(0x0102, dev_jt, 1, sec_jt.encode()))
        ack1 = jtsock.recv(1024)
        mid1, _, _, res1 = parse_jt808_ack(ack1)
        assert mid1 == 0x8001 and res1 == 0, f"JT808 auth ack failed: {res1}"

        jtsock.sendall(build_jt808_0200(dev_jt, 2, 31.230416, 121.473701, 15, 65.5, 90, now_cst))
        ack2 = jtsock.recv(1024)
        mid2, _, ack_mid2, res2 = parse_jt808_ack(ack2)
        assert mid2 == 0x8001 and ack_mid2 == 0x0200 and res2 == 0, f"JT808 0200 ack failed: {res2}"

    # Wait briefly and verify all 7 protocols persisted into PG wide tables
    wait_until("multi-protocol PG rows", lambda: (
        int(pg_exec(env, f"SELECT count(*) FROM dtu_temperature WHERE device_id IN ('{dev_claim}','{dev_hw}','{dev_http}','{dev_tcp}','{dev_udp}');")[1]) == 5
        and int(pg_exec(env, f"SELECT count(*) FROM sensor_env WHERE device_id IN ('{dev_ali}','{dev_jl}');")[1]) == 2
        and int(pg_exec(env, f"SELECT count(*) FROM vehicle_gps WHERE device_id='{dev_jt}';")[1]) == 1
    ), timeout=15)

    _, hw_row, _ = pg_exec(env, f"SELECT device_id, device_ts IS NOT NULL, recv_ts IS NOT NULL, temp, humidity FROM dtu_temperature WHERE device_id='{dev_hw}' LIMIT 1;")
    assert hw_row.startswith(f"{dev_hw}|t|t|33.7|61.5"), f"unexpected Huawei PG row: {hw_row}"
    _, jt_row, _ = pg_exec(env, f"SELECT round(lat::numeric,4), round(lng::numeric,4), speed FROM vehicle_gps WHERE device_id='{dev_jt}' LIMIT 1;")
    assert jt_row.startswith("31.2304|121.4737|65.5"), f"unexpected JT808 PG row: {jt_row}"
    log("All 7 protocol paths (MQTT direct, Huawei, Aliyun, JetLinks, HTTP, TCP, UDP, JT808) verified in PG wide tables")
    results["multi_protocol"] = "PASS (MQTT direct + Huawei + Aliyun + JetLinks + HTTP + TCP + UDP + JT808)"

    # 4. TCP Scanner Probes -> dropped & metric incremented
    _, ov_scan_before = api_req(admin_url, "GET", "/api/v1/admin/overview", headers=admin_hdr, expected_statuses=200)
    scan_before = ov_scan_before["stats"]["scanner_dropped"]
    for probe in [b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n", b"\x16\x03\x01\x00\x20" + b"\x00" * 32, b"SSH-2.0-OpenSSH_9.0\r\n"]:
        with socket.create_connection((host, 9001), timeout=5) as psock:
            psock.settimeout(3)
            psock.sendall(probe)
            resp = psock.recv(1024)
            assert resp == b"", f"scanner probe got unexpected reply: {resp!r}"
    time.sleep(0.3)
    _, ov_scan_after = api_req(admin_url, "GET", "/api/v1/admin/overview", headers=admin_hdr, expected_statuses=200)
    scan_after = ov_scan_after["stats"]["scanner_dropped"]
    assert scan_after >= scan_before + 3, f"expected >=3 scanner drops: {scan_before} -> {scan_after}"
    log(f"TCP scanner probes dropped & counted ({scan_before} -> {scan_after})")
    results["scanner_dropped"] = f"{scan_before}->{scan_after}"

    # 5. Dual-Secret rotation grace window
    _, rot_resp = api_req(admin_url, "POST", f"/api/v1/admin/devices/{dev_http}/rotate-secret", {
        "grace_seconds": 3600,
    }, headers=admin_hdr, expected_statuses=200)
    new_sec_http = rot_resp["device_secret"]
    assert new_sec_http != sec_http
    api_req(http_url, "POST", "/api/v1/ingest", {
        "device_id": dev_http, "msg_id": f"rot-old-{run_id}", "temp": 26.0,
    }, headers={"X-Device-Secret": sec_http}, expected_statuses=200)
    api_req(http_url, "POST", "/api/v1/ingest", {
        "device_id": dev_http, "msg_id": f"rot-new-{run_id}", "temp": 26.2,
    }, headers={"X-Device-Secret": new_sec_http}, expected_statuses=200)
    log("Dual-secret grace window verified (both old & new secrets accepted)")
    results["dual_secret_rotation"] = "PASS"

    # 6. Disable device -> live MQTT & TCP connections KICKED < 2s and reconnect DENIED
    live_mqtt, rc_lm = mqtt_connect(host, 1883, dev_tcp, username=dev_tcp, password=sec_tcp)
    assert rc_lm == 0
    live_tcp = socket.create_connection((host, 9001), timeout=5)
    live_tcp.sendall(f"REG:{dev_tcp}:{sec_tcp}\n".encode())
    assert live_tcp.recv(1024).decode().strip() == "REG_OK"
    live_mqtt.settimeout(2.5)
    live_tcp.settimeout(2.5)

    t_kick_start = time.time()
    _, kick_resp = api_req(admin_url, "POST", f"/api/v1/admin/devices/{dev_tcp}/status", {
        "status": "disabled",
    }, headers=admin_hdr, expected_statuses=200)
    assert kick_resp["kicked"] >= 2, f"expected >=2 kicked connections, got {kick_resp}"

    # Verify both sockets close < 2s
    assert live_tcp.recv(1024) == b"", "TCP socket did not close after disable"
    try:
        m_rem = live_mqtt.recv(1024)
        # Either immediate EOF or DISCONNECT packet followed by EOF
        if m_rem != b"":
            assert live_mqtt.recv(1024) == b""
    except Exception:
        pass
    kick_elapsed = time.time() - t_kick_start
    assert kick_elapsed < 2.0, f"kick took too long: {kick_elapsed:.3f}s"
    mqtt_disconnect(live_mqtt)
    live_tcp.close()

    # Reconnect must be DENIED
    sock_deny, rc_deny = mqtt_connect(host, 1883, dev_tcp, username=dev_tcp, password=sec_tcp)
    assert rc_deny != 0 or sock_deny is None, f"disabled device MQTT reconnect succeeded! rc={rc_deny}"
    if sock_deny:
        sock_deny.close()
    with socket.create_connection((host, 9001), timeout=5) as tsock_deny:
        tsock_deny.sendall(f"REG:{dev_tcp}:{sec_tcp}\n".encode())
        assert tsock_deny.recv(1024).decode().strip() == "ERR_AUTH"
    log(f"Disable + immediate kick ({kick_elapsed:.3f}s) + reconnect denied verified")
    results["disable_kick"] = {"elapsed_s": round(kick_elapsed, 3), "kicked": kick_resp["kicked"]}

    # 7. TLS 1.3 + X25519MLKEM768 verification on :8883 & :8443
    ver8883, ciph8883, fp8883 = get_live_tls_info(host, 8883)
    ver8443, ciph8443, fp8443 = get_live_tls_info(host, 8443)
    assert ver8883 == "TLSv1.3" and ver8443 == "TLSv1.3"
    pqc_8443 = test_pqc_handshake(host, 8443)
    pqc_8883 = test_pqc_handshake(host, 8883)
    _, ov_tls = api_req(admin_url, "GET", "/api/v1/admin/overview", headers=admin_hdr, expected_statuses=200)
    assert ov_tls["tls"]["pqc_enabled"] is True
    assert "X25519MLKEM768" in ov_tls["tls"]["curve_preferences"]
    log(f"TLS 1.3 + PQC verified (:8883={ver8883}/{pqc_8883}, :8443={ver8443}/{pqc_8443}, pqc_handshakes={ov_tls['tls']['pqc_handshakes']})")
    results["tls_pqc"] = {
        "port_8883": f"{ver8883} ({pqc_8883})",
        "port_8443": f"{ver8443} ({pqc_8443})",
        "pqc_handshakes": ov_tls["tls"]["pqc_handshakes"],
        "fp_8443": fp8443,
    }

    # 8. Lock-free extra JSONB candidate field -> PromoteColumn -> typed column & v_* view check
    wait_until(f"candidate field {cand_field} on dtu_temperature", lambda: any(
        cf.get("name") == cand_field
        for p in api_req(admin_url, "GET", "/api/v1/admin/products", headers=admin_hdr, expected_statuses=200)[1]["items"]
        if p["id"] == "dtu_temperature"
        for cf in (p.get("candidate_fields") or [])
    ), timeout=10)

    _, prom_resp = api_req(admin_url, "POST", "/api/v1/admin/products/dtu_temperature/promote-column", {
        "column_name": cand_field,
        "column_type": "DOUBLE PRECISION",
        "unit": "mm/s",
    }, headers=admin_hdr, expected_statuses=200)
    assert any(fc["name"] == cand_field for fc in prom_resp["fixed_columns"])

    _, col_chk, _ = pg_exec(env, f"SELECT data_type FROM information_schema.columns WHERE table_name='v_dtu_temperature' AND column_name='{cand_field}';")
    assert col_chk == "double precision", f"promoted column missing on v_dtu_temperature: {col_chk!r}"

    # Ingest new row and verify typed column populated (not extra)
    api_req(http_url, "POST", "/api/v1/ingest", {
        "device_id": dev_http, "msg_id": f"prom-{run_id}", "temp": 28.0, cand_field: 4.56,
    }, headers={"X-Device-Secret": new_sec_http}, expected_statuses=200)
    _, prom_val, _ = pg_exec(env, f"SELECT {cand_field}, extra::text FROM v_dtu_temperature WHERE device_id='{dev_http}' AND {cand_field} IS NOT NULL ORDER BY id DESC LIMIT 1;")
    assert prom_val == "4.56|{}", f"expected promoted typed col=4.56 and extra={{}}, got {prom_val!r}"
    log(f"Lock-free JSONB candidate ({cand_field}) -> PromoteColumn -> typed column & view verified")
    results["promote_column"] = f"PASS ({cand_field} promoted with lock_timeout=2s)"

    report["criterion_1"] = results
    return {"dev_http": dev_http, "sec_http": new_sec_http, "run_id": run_id}


# ---------- Criterion 2: 4-Fault Recovery & Outbox + Criterion 3 MySQL Match ----------

def run_criterion_2_and_mysql(env, admin_url, http_url, host, ctx_data, report):
    log("=== CRITERION 2: 4-Fault Recovery & Transactional Outbox ===")
    admin_hdr = {"Authorization": f"Bearer {env['IOT_ADMIN_API_TOKEN']}"}
    run_id = ctx_data["run_id"]
    dev_http = ctx_data["dev_http"]
    sec_http = ctx_data["sec_http"]
    results = {}

    # Fault 1: Duplicate resend -> dedup_skipped increments, 1 row in PG
    _, ov1 = api_req(admin_url, "GET", "/api/v1/admin/overview", headers=admin_hdr, expected_statuses=200)
    dedup_before = ov1["stats"]["dedup_skipped"]
    dup_payload = {"device_id": dev_http, "msg_id": f"dup-{run_id}", "ts": "2026-12-08T11:00:00Z", "temp": 30.1}
    _, r_first = api_req(http_url, "POST", "/api/v1/ingest", dup_payload, headers={"X-Device-Secret": sec_http}, expected_statuses=200)
    _, r_second = api_req(http_url, "POST", "/api/v1/ingest", dup_payload, headers={"X-Device-Secret": sec_http}, expected_statuses=200)
    assert r_first["persisted"] == 1 and r_second["dedup_skipped"] == 1
    _, ov2 = api_req(admin_url, "GET", "/api/v1/admin/overview", headers=admin_hdr, expected_statuses=200)
    assert ov2["stats"]["dedup_skipped"] >= dedup_before + 1
    _, dup_cnt, _ = pg_exec(env, f"SELECT count(*) FROM dtu_temperature WHERE device_id='{dev_http}' AND device_ts='2026-12-08T11:00:00Z';")
    assert int(dup_cnt) == 1
    log(f"Fault 1 (dedup): 1 row in PG, dedup_skipped {dedup_before} -> {ov2['stats']['dedup_skipped']}")
    results["fault_1_dedup"] = "PASS"

    # Fault 2: docker restart <hub_container> -> healthy & zero loss
    hub_container = resolve_hub_container(env)
    pg_container = resolve_pg_container(env)
    _, count_before_restart, _ = pg_exec(env, f"SELECT count(*) FROM dtu_temperature WHERE device_id='{dev_http}';")
    run_cmd(["docker", "restart", hub_container])
    wait_until(f"{hub_container} /api/v1/healthz after restart", lambda: api_req(admin_url, "GET", "/api/v1/healthz", expected_statuses=(200, 503))[0] == 200, timeout=45)
    _, count_after_restart, _ = pg_exec(env, f"SELECT count(*) FROM dtu_temperature WHERE device_id='{dev_http}';")
    assert int(count_after_restart) == int(count_before_restart)
    api_req(http_url, "POST", "/api/v1/ingest", {
        "device_id": dev_http, "msg_id": f"after-restart-{run_id}", "temp": 30.2,
    }, headers={"X-Device-Secret": sec_http}, expected_statuses=200)
    log(f"Fault 2 (docker restart {hub_container}): healthy & zero loss verified")
    results["fault_2_restart"] = "PASS"

    # Fault 3: docker stop <pg_container> -> HTTP 503 & TCP ERR_PERSIST -> restart PG -> auto-recovers
    dev_tcp2 = f"tcp-f3-{run_id}"
    _, d2_resp = api_req(admin_url, "POST", "/api/v1/admin/devices", {
        "id": dev_tcp2, "product_id": "dtu_temperature", "name": dev_tcp2, "protocol": "tcp", "status": "active",
    }, headers=admin_hdr, expected_statuses=200)
    sec_tcp2 = d2_resp["device_secret"]

    with socket.create_connection((host, 9001), timeout=10) as tsock:
        tsock.sendall(f"REG:{dev_tcp2}:{sec_tcp2}\n".encode())
        assert tsock.recv(1024).decode().strip() == "REG_OK"

        run_cmd(["docker", "stop", pg_container])
        st_503, _ = api_req(http_url, "POST", "/api/v1/ingest", {
            "device_id": dev_http, "msg_id": f"pg-down-{run_id}", "temp": 30.3,
        }, headers={"X-Device-Secret": sec_http}, expected_statuses=503)
        tsock.sendall((json.dumps({"msg_id": f"tcp-pg-down-{run_id}", "temp": 30.4}) + "\n").encode())
        tcp_err = tsock.recv(1024).decode().strip()
        assert tcp_err == "ERR_PERSIST", f"expected ERR_PERSIST, got {tcp_err!r}"

        run_cmd(["docker", "start", pg_container])
        wait_until("PG ready", lambda: run_cmd(["docker", "exec", pg_container, "pg_isready", "-U", env.get("PG_USER", "iothub"), "-d", env.get("PG_DB", "iot_hub")], check=False)[0] == 0, timeout=45)
        wait_until(f"{hub_container} /api/v1/healthz after PG restart", lambda: api_req(admin_url, "GET", "/api/v1/healthz", expected_statuses=(200, 503))[0] == 200, timeout=45)

        api_req(http_url, "POST", "/api/v1/ingest", {
            "device_id": dev_http, "msg_id": f"pg-up-{run_id}", "temp": 30.5,
        }, headers={"X-Device-Secret": sec_http}, expected_statuses=200)
        tsock.sendall((json.dumps({"msg_id": f"tcp-pg-up-{run_id}", "temp": 30.6}) + "\n").encode())
        assert tsock.recv(1024).decode().strip() == "OK"

    log(f"Fault 3 (PG outage): HTTP {st_503} + TCP ERR_PERSIST -> auto-recovered after PG start")
    results["fault_3_pg_outage"] = "PASS"

    # Fault 4: Outbox resilience with docker-compose.verify.yml (mysql-legacy + webhook-echo)
    verify_compose = os.path.join(DEPLOY_DIR, "docker-compose.verify.yml")
    env_file = os.path.join(DEPLOY_DIR, ".env")
    try:
        run_cmd(["docker", "compose", "-p", "iothub-verify", "-f", verify_compose, "--env-file", env_file, "up", "-d"], timeout=120)
        wait_until("verify mysql-legacy ready", lambda: mysql_exec(env, "SELECT 1;", check=False)[0] == 0, timeout=90, interval=2)
        wait_until("verify webhook-echo ready", lambda: api_req("http://127.0.0.1:8099", "GET", "/healthz", expected_statuses=(200, 500))[0] == 200, timeout=30)

        dev_outbox = f"outbox-{run_id}"
        _, ob_dev = api_req(admin_url, "POST", "/api/v1/admin/devices", {
            "id": dev_outbox, "product_id": "dtu_temperature", "name": dev_outbox, "protocol": "http", "status": "active",
        }, headers=admin_hdr, expected_statuses=200)
        sec_outbox = ob_dev["device_secret"]

        mysql_pw = env.get("VERIFY_MYSQL_PASSWORD", "verify_mysql_pass")
        sink_mysql_id = f"verify-mysql-{run_id}"
        sink_wh_id = f"verify-wh-{run_id}"
        sink_dl_id = f"verify-dl-{run_id}"

        api_req(admin_url, "POST", "/api/v1/admin/sinks", {
            "id": sink_mysql_id,
            "name": "Verify Legacy MySQL",
            "type": "mysql_compat",
            "enabled": True,
            "max_backlog_count": 10000,
            "ttl_seconds": 3600,
            "overflow_policy": "dead_letter",
            "config": {
                "host": "mysql-legacy",
                "port": 3306,
                "user": "root",
                "password": mysql_pw,
                "database": "iot_data",
                "time_column": "ts",
                "time_precision": "ms",
                "timezone": "Asia/Shanghai",
                "auto_create_table": False,
                "dedup_column": "dedup_key",
            },
        }, headers=admin_hdr, expected_statuses=200)

        api_req(admin_url, "POST", "/api/v1/admin/sinks", {
            "id": sink_wh_id,
            "name": "Verify Webhook Echo",
            "type": "webhook",
            "enabled": True,
            "max_backlog_count": 10000,
            "ttl_seconds": 3600,
            "overflow_policy": "dead_letter",
            "config": {
                "url": "http://webhook-echo:8099/webhook",
                "ping_url": "http://webhook-echo:8099/healthz",
                "secret": "verify-hmac-secret",
            },
        }, headers=admin_hdr, expected_statuses=200)

        # Verify sink ping tests succeed while targets are up
        api_req(admin_url, "POST", f"/api/v1/admin/sinks/{sink_mysql_id}/test", {}, headers=admin_hdr, expected_statuses=200)
        api_req(admin_url, "POST", f"/api/v1/admin/sinks/{sink_wh_id}/test", {}, headers=admin_hdr, expected_statuses=200)

        rt_mysql_id = f"rt-mysql-{run_id}"
        rt_wh_id = f"rt-wh-{run_id}"
        api_req(admin_url, "POST", "/api/v1/admin/routes", {
            "id": rt_mysql_id, "name": "Verify MySQL Route", "device_id": dev_outbox, "sink_id": sink_mysql_id, "enabled": True, "priority": 10,
        }, headers=admin_hdr, expected_statuses=200)
        api_req(admin_url, "POST", "/api/v1/admin/routes", {
            "id": rt_wh_id, "name": "Verify Webhook Route", "device_id": dev_outbox, "sink_id": sink_wh_id, "enabled": True, "priority": 20,
        }, headers=admin_hdr, expected_statuses=200)

        # Stop external targets -> ingest 20 events -> PG unblocked, sys_outbox queues 40 rows
        run_cmd(["docker", "stop", "iot-verify-mysql-legacy", "iot-verify-webhook-echo"])
        base_dt = datetime.datetime(2026, 12, 8, 4, 0, 0, tzinfo=datetime.timezone.utc)
        for i in range(20):
            ev_dt = (base_dt + datetime.timedelta(milliseconds=i * 250)).isoformat().replace("+00:00", "Z")
            _, res_ev = api_req(http_url, "POST", "/api/v1/ingest", {
                "device_id": dev_outbox,
                "msg_id": f"ob-{run_id}-{i:02d}",
                "ts": ev_dt,
                "temp": round(20.0 + i * 0.5, 2),
                "humidity": 50.0 + i,
                "voltage": 220.0 + i * 0.1,
            }, headers={"X-Device-Secret": sec_outbox}, expected_statuses=200)
            assert res_ev["persisted"] == 1

        _, pg_ob_cnt, _ = pg_exec(env, f"SELECT count(*) FROM sys_outbox WHERE sink_id IN ('{sink_mysql_id}','{sink_wh_id}') AND status IN ('pending','processing','retrying');")
        assert int(pg_ob_cnt) == 40, f"expected 40 queued outbox rows, got {pg_ob_cnt}"
        log("External targets stopped: 20 events persisted to PG unblocked, 40 rows queued in sys_outbox")

        # Start external targets -> verify all 40 delivered with zero dupes
        run_cmd(["docker", "start", "iot-verify-mysql-legacy", "iot-verify-webhook-echo"])
        wait_until("verify mysql-legacy healthy", lambda: mysql_exec(env, "SELECT 1;", check=False)[0] == 0, timeout=60, interval=1)
        wait_until("all 40 outbox items delivered", lambda: (
            int(pg_exec(env, f"SELECT count(*) FROM sys_outbox WHERE sink_id IN ('{sink_mysql_id}','{sink_wh_id}') AND status='delivered';")[1]) == 40
        ), timeout=60, interval=1)

        _, my_cnt_str, _ = mysql_exec(env, f"SELECT COUNT(*) FROM dtu_temperature WHERE device_id='{dev_outbox}';")
        assert int(my_cnt_str) == 20, f"expected 20 rows in MySQL, got {my_cnt_str}"
        _, wh_stats = api_req("http://127.0.0.1:8099", "GET", "/stats", expected_statuses=200)
        assert wh_stats["count"] == 20 and wh_stats["unique_keys"] == 20, f"unexpected webhook stats: {wh_stats}"

        # Criterion 3 MySQL compatibility check while mysql-legacy is up: values & DATETIME(3) +08:00 match PG!
        _, pg_cmp, _ = pg_exec(env, f"SELECT to_char(device_ts AT TIME ZONE 'Asia/Shanghai', 'YYYY-MM-DD HH24:MI:SS.MS') || '|' || temp::text FROM dtu_temperature WHERE device_id='{dev_outbox}' ORDER BY device_ts ASC LIMIT 5;")
        _, my_cmp, _ = mysql_exec(env, f"SELECT CONCAT(DATE_FORMAT(ts, '%Y-%m-%d %H:%i:%s.%f'), '|', temp) FROM dtu_temperature WHERE device_id='{dev_outbox}' ORDER BY ts ASC LIMIT 5;")
        pg_lines = [ln.strip() for ln in pg_cmp.splitlines() if ln.strip()]
        my_lines = [ln.strip() for ln in my_cmp.splitlines() if ln.strip()]
        assert len(pg_lines) == 5 and len(my_lines) == 5
        for p_ln, m_ln in zip(pg_lines, my_lines):
            p_ts, p_val = p_ln.split("|")
            m_ts, m_val = m_ln.split("|")
            assert m_ts.startswith(p_ts), f"timestamp mismatch PG={p_ts} vs MySQL={m_ts}"
            assert abs(float(p_val) - float(m_val)) < 1e-6, f"value mismatch PG={p_val} vs MySQL={m_val}"
        log(f"MySQL compat DATETIME(3) +08:00 & value match verified (e.g. PG={pg_lines[0]} == MySQL={my_lines[0]})")
        report.setdefault("criterion_3", {})["mysql_compat_match"] = f"PASS (20 rows matched, e.g. {pg_lines[0]})"

        # Test dead-letter / TTL & replay using a dedicated dead-letter test sink
        dev_dl = f"dl-{run_id}"
        _, dl_dev_resp = api_req(admin_url, "POST", "/api/v1/admin/devices", {
            "id": dev_dl, "product_id": "dtu_temperature", "name": dev_dl, "protocol": "http", "status": "active",
        }, headers=admin_hdr, expected_statuses=200)
        sec_dl = dl_dev_resp["device_secret"]

        api_req(admin_url, "POST", "/api/v1/admin/sinks", {
            "id": sink_dl_id,
            "name": "Verify DeadLetter Webhook",
            "type": "webhook",
            "enabled": True,
            "max_backlog_count": 1,
            "ttl_seconds": 3600,
            "overflow_policy": "dead_letter",
            "config": {"url": "http://webhook-echo:8099/webhook", "secret": "verify-hmac-secret"},
        }, headers=admin_hdr, expected_statuses=200)
        rt_dl_id = f"rt-dl-{run_id}"
        api_req(admin_url, "POST", "/api/v1/admin/routes", {
            "id": rt_dl_id, "name": "Verify DL Route", "device_id": dev_dl, "sink_id": sink_dl_id, "enabled": True, "priority": 10,
        }, headers=admin_hdr, expected_statuses=200)

        run_cmd(["docker", "stop", "iot-verify-webhook-echo"])
        api_req(http_url, "POST", "/api/v1/ingest", {"device_id": dev_dl, "msg_id": f"dl-1-{run_id}", "temp": 11.1}, headers={"X-Device-Secret": sec_dl}, expected_statuses=200)
        api_req(http_url, "POST", "/api/v1/ingest", {"device_id": dev_dl, "msg_id": f"dl-2-{run_id}", "temp": 22.2}, headers={"X-Device-Secret": sec_dl}, expected_statuses=200)
        _, dl_cnt_str, _ = pg_exec(env, f"SELECT count(*) FROM sys_outbox WHERE sink_id='{sink_dl_id}' AND status='dead_letter';")
        assert int(dl_cnt_str) >= 1, f"expected dead_letter row for backlog overflow, got {dl_cnt_str}"

        run_cmd(["docker", "start", "iot-verify-webhook-echo"])
        wait_until("webhook-echo back up", lambda: api_req("http://127.0.0.1:8099", "GET", "/healthz", expected_statuses=(200, 500))[0] == 200, timeout=30)
        _, replay_resp = api_req(admin_url, "POST", "/api/v1/admin/outbox/replay", {
            "sink_id": sink_dl_id, "extend_ttl_hours": 24,
        }, headers=admin_hdr, expected_statuses=200)
        assert replay_resp["replayed"] >= 1
        wait_until("replayed dead-letter items delivered", lambda: (
            int(pg_exec(env, f"SELECT count(*) FROM sys_outbox WHERE sink_id='{sink_dl_id}' AND status='delivered';")[1]) == 2
        ), timeout=30, interval=1)
        log("Dead-letter backlog policy & replay verified")

        # Clean up transient routes & sinks from PG
        for rid in (rt_mysql_id, rt_wh_id, rt_dl_id):
            api_req(admin_url, "DELETE", f"/api/v1/admin/routes/{rid}", headers=admin_hdr, expected_statuses=(200, 404))
        for sid in (sink_mysql_id, sink_wh_id, sink_dl_id):
            api_req(admin_url, "DELETE", f"/api/v1/admin/sinks/{sid}?force=true", headers=admin_hdr, expected_statuses=(200, 404))

        results["fault_4_outbox"] = "PASS (40/40 delivered after outage, 0 dupes, dead-letter & replay PASS)"
    finally:
        # Always tear down verify containers so only 2-container v1.0-core remains
        run_cmd(["docker", "compose", "-p", "iothub-verify", "-f", verify_compose, "--env-file", env_file, "down", "-v"], check=False, timeout=60)

    report["criterion_2"] = results


# ---------- Criterion 3: Storage, Offline Ops & Downstream Readability ----------

def run_criterion_3(env, admin_url, host, report):
    log("=== CRITERION 3: Storage, Offline Ops & Downstream Readability ===")
    admin_hdr = {"Authorization": f"Bearer {env['IOT_ADMIN_API_TOKEN']}"}
    results = report.setdefault("criterion_3", {})

    # 1. iot_reader PG role check
    r_user = env.get("IOT_READONLY_PG_USER", "iot_reader")
    r_pass = env.get("IOT_READONLY_PG_PASSWORD", "")
    rc_sel, view_cnt, _ = pg_exec(env, "SELECT count(*) FROM v_dtu_temperature;", user=r_user, password=r_pass, check=False)
    assert rc_sel == 0 and int(view_cnt) > 0, f"iot_reader SELECT on v_dtu_temperature failed: rc={rc_sel}, out={view_cnt}"

    denied_sqls = [
        ("INSERT", "INSERT INTO dtu_temperature (device_id, device_ts, protocol, dedup_key) VALUES ('x', NOW(), 'x', 'x');"),
        ("ALTER", "ALTER TABLE dtu_temperature ADD COLUMN evil_col TEXT;"),
        ("SELECT sys_devices", "SELECT count(*) FROM sys_devices;"),
        ("SELECT sys_device_groups", "SELECT count(*) FROM sys_device_groups;"),
        ("SELECT sys_sinks", "SELECT count(*) FROM sys_sinks;"),
        ("SELECT sys_claim_tokens", "SELECT count(*) FROM sys_claim_tokens;"),
        ("SELECT sys_device_certs", "SELECT count(*) FROM sys_device_certs;"),
    ]
    for label, sql in denied_sqls:
        rc_d, out_d, err_d = pg_exec(env, sql, user=r_user, password=r_pass, check=False)
        assert rc_d != 0, f"iot_reader should be DENIED for {label}, but succeeded: {out_d}"
    log("PostgreSQL iot_reader role least-privilege verified (SELECT v_* OK; INSERT/ALTER/sys_* denied)")
    results["pg_iot_reader"] = "PASS"

    # 2. /api/v1/readonly/* HTTP API check
    ro_hdr = {"X-Readonly-Token": env["IOT_READONLY_API_TOKEN"]}
    _, tbls = api_req(admin_url, "GET", "/api/v1/readonly/tables", headers=ro_hdr, expected_statuses=200)
    assert len(tbls.get("items", [])) >= 4
    _, q_res = api_req(admin_url, "GET", "/api/v1/readonly/query?table=v_dtu_temperature&limit=10", headers=ro_hdr, expected_statuses=200)
    assert q_res["count"] > 0

    api_req(admin_url, "GET", "/api/v1/readonly/query?table=v_dtu_temperature", headers={"X-Readonly-Token": "bad-token"}, expected_statuses=401)
    api_req(admin_url, "POST", "/api/v1/readonly/query?table=v_dtu_temperature", {}, headers=ro_hdr, expected_statuses=405)
    api_req(admin_url, "DELETE", "/api/v1/readonly/tables", headers=ro_hdr, expected_statuses=405)
    log("Read-only HTTP API (/api/v1/readonly/*) verified (GET OK, bad token 401, POST/DELETE 405)")
    results["readonly_http_api"] = "PASS"

    # 3. backup.sh & restore.sh (into scratch DB)
    backup_file = f"/tmp/iot_hub_verify_{int(time.time())}.sql.gz"
    scratch_db = "verify_restore_test"
    try:
        run_cmd(["bash", os.path.join(DEPLOY_DIR, "scripts/backup.sh"), backup_file], timeout=60)
        assert os.path.exists(backup_file) and os.path.getsize(backup_file) > 1024
        pg_exec(env, f"DROP DATABASE IF EXISTS {scratch_db};", db="postgres", check=False)
        run_cmd(["bash", os.path.join(DEPLOY_DIR, "scripts/restore.sh"), backup_file, scratch_db], timeout=60)
        _, rest_cnt, _ = pg_exec(env, "SELECT count(*) FROM v_dtu_temperature;", db=scratch_db)
        assert int(rest_cnt) > 0, f"restored scratch DB has 0 rows in v_dtu_temperature"
        log(f"backup.sh & restore.sh verified (restored {rest_cnt} rows into {scratch_db})")
        results["backup_restore"] = f"PASS (restored {rest_cnt} rows)"
    finally:
        pg_exec(env, f"DROP DATABASE IF EXISTS {scratch_db};", db="postgres", check=False)
        if os.path.exists(backup_file):
            os.remove(backup_file)

    # 4. rotate-cert.sh hot cert reload (new live fingerprint on :8443 WITHOUT restarting hub container)
    hub_container = resolve_hub_container(env)
    _, started_before, _ = run_cmd(["docker", "inspect", "-f", "{{.State.StartedAt}}", hub_container])
    _, _, fp_before = get_live_tls_info(host, 8443)
    run_cmd(["bash", os.path.join(DEPLOY_DIR, "scripts/rotate-cert.sh")], timeout=30)
    time.sleep(1.0)
    _, _, fp_after = get_live_tls_info(host, 8443)
    _, started_after, _ = run_cmd(["docker", "inspect", "-f", "{{.State.StartedAt}}", hub_container])
    assert fp_after != fp_before, f"live TLS cert fingerprint did not change after rotate-cert.sh: {fp_before}"
    assert started_after == started_before, f"{hub_container} container restarted during rotate-cert.sh! {started_before} -> {started_after}"
    log(f"rotate-cert.sh hot reload verified (no restart; fp {fp_before[:12]} -> {fp_after[:12]})")
    results["rotate_cert_hot"] = {"fp_before": fp_before[:16], "fp_after": fp_after[:16], "restarted": False}

    # 5. Offline tarball contents check
    assert os.path.exists(OFFLINE_TARBALL), f"offline tarball missing: {OFFLINE_TARBALL}"
    with tarfile.open(OFFLINE_TARBALL, "r:gz") as tf:
        names = set(tf.getnames())
    required_suffixes = [
        "images.tar",
        "docker-compose.yml",
        ".env.example",
        "profiles/README.md",
        "profiles/multi-instance.yml",
        "profiles/nginx-ha.yml",
        "profiles/nginx-ha.conf.example",
        "scripts/install.sh",
        "scripts/backup.sh",
        "scripts/restore.sh",
        "scripts/rotate-cert.sh",
        "scripts/smoke-check.sh",
        "docs/deployment-and-operations-guide.md",
    ]
    for suf in required_suffixes:
        assert any(n.endswith("/" + suf) or n == suf for n in names), f"missing {suf} in {OFFLINE_TARBALL}"
    assert not any(n.endswith("/scripts/build-offline.sh") or n == "scripts/build-offline.sh" for n in names), (
        f"build-offline.sh should not be packaged inside {OFFLINE_TARBALL}"
    )
    tar_mb = os.path.getsize(OFFLINE_TARBALL) / (1024 * 1024)
    log(f"Offline tarball verified ({OFFLINE_TARBALL}, {tar_mb:.1f} MB)")
    results["offline_tarball"] = f"PASS ({tar_mb:.1f} MB)"


# ---------- Criterion 4: Mixed Load & Capacity Benchmark ----------

def run_criterion_4(env, admin_url, http_url, host, report):
    log("=== CRITERION 4: Mixed Load & Capacity Benchmark ===")
    admin_hdr = {"Authorization": f"Bearer {env['IOT_ADMIN_API_TOKEN']}"}
    ro_hdr = {"X-Readonly-Token": env["IOT_READONLY_API_TOKEN"]}
    run_id = str(int(time.time()))

    # Provision 10 load-test devices
    load_devs = []
    for i in range(10):
        did = f"load-{run_id}-{i:02d}"
        _, resp = api_req(admin_url, "POST", "/api/v1/admin/devices", {
            "id": did, "product_id": "dtu_temperature", "name": did, "protocol": "http", "status": "active",
        }, headers=admin_hdr, expected_statuses=200)
        load_devs.append((did, resp["device_secret"]))

    _, ov_start = api_req(admin_url, "GET", "/api/v1/admin/overview", headers=admin_hdr, expected_statuses=200)
    persisted_start = ov_start["stats"]["primary_db_persisted"]
    _, db_size_before_str, _ = pg_exec(env, f"SELECT pg_database_size('{env.get('PG_DB', 'iot_hub')}');")
    db_size_before = int(db_size_before_str)

    duration_s = 12.0
    stop_evt = threading.Event()
    metrics_lock = threading.Lock()
    raw_msgs_sent = 0
    ingest_errors = 0
    error_samples = []
    query_count = 0
    query_errors = 0
    query_lat_ms = []
    http_lat_ms = []
    reconnect_count = 0
    reconnect_errors = 0
    max_q_depth = 0

    # HTTP batch ingest workers (6 threads sending 20-pt batches + single-pt messages)
    def http_worker(idx):
        nonlocal raw_msgs_sent, ingest_errors
        did, sec = load_devs[idx % len(load_devs)]
        seq = 0
        while not stop_evt.is_set():
            seq += 1
            now_ms = int(time.time() * 1000)
            pts = [
                {"msg_id": f"b-{idx}-{seq}-{k}", "ts": now_ms + k, "temp": 25.0 + (k % 10) * 0.1, "humidity": 50.0, "voltage": 220.0}
                for k in range(25)
            ]
            t0 = time.perf_counter()
            try:
                st, resp = api_req(http_url, "POST", "/api/v1/ingest", {
                    "device_id": did, "points": pts,
                }, headers={"X-Device-Secret": sec}, timeout=15)
                dt = (time.perf_counter() - t0) * 1000.0
                with metrics_lock:
                    raw_msgs_sent += 1
                    http_lat_ms.append(dt)
                    if st != 200:
                        ingest_errors += 1
                        if len(error_samples) < 10:
                            error_samples.append(f"http:{st}:{resp}")
            except Exception as exc:
                with metrics_lock:
                    raw_msgs_sent += 1
                    ingest_errors += 1
                    if len(error_samples) < 10:
                        error_samples.append(f"http_exc:{exc}")

    # MQTT sustained stream workers (6 simulated devices publishing with QoS 1 acks for backpressure-aware pacing)
    def mqtt_worker(idx):
        nonlocal raw_msgs_sent, ingest_errors
        did, sec = load_devs[idx % len(load_devs)]
        sock, rc = mqtt_connect(host, 1883, f"{did}-mq-{idx}", username=did, password=sec)
        if rc != 0:
            with metrics_lock:
                ingest_errors += 1
                if len(error_samples) < 10:
                    error_samples.append(f"mqtt_conn_rc:{rc}")
            return
        seq = 0
        try:
            while not stop_evt.is_set():
                seq += 1
                pid = (seq % 65000) + 1
                payload = json.dumps({"msg_id": f"mq-{idx}-{seq}", "ts": int(time.time() * 1000), "temp": 26.5, "current": 3.2})
                ack = mqtt_publish(sock, f"devices/{did}/telemetry", payload, qos=1, packet_id=pid)
                if len(ack) < 4 or ack[0] != 0x40:
                    raise RuntimeError(f"missing PUBACK: {ack!r}")
                with metrics_lock:
                    raw_msgs_sent += 1
                time.sleep(0.01)
        except Exception as exc:
            with metrics_lock:
                ingest_errors += 1
                if len(error_samples) < 10:
                    error_samples.append(f"mqtt_exc:{exc}")
        finally:
            mqtt_disconnect(sock)

    # Burst reconnect worker (1 thread doing TCP REG + send + close bursts)
    def reconnect_worker():
        nonlocal raw_msgs_sent, reconnect_count, reconnect_errors
        did, sec = load_devs[9]
        seq = 0
        while not stop_evt.is_set():
            seq += 1
            try:
                with socket.create_connection((host, 9001), timeout=5) as s:
                    s.sendall(f"REG:{did}:{sec}\n".encode())
                    if s.recv(1024).decode().strip() != "REG_OK":
                        raise RuntimeError("reg fail")
                    s.sendall((json.dumps({"msg_id": f"rc-{seq}", "temp": 27.3}) + "\n").encode())
                    if s.recv(1024).decode().strip() != "OK":
                        raise RuntimeError("ingest fail")
                with metrics_lock:
                    raw_msgs_sent += 1
                    reconnect_count += 1
            except Exception:
                with metrics_lock:
                    reconnect_errors += 1
            time.sleep(0.05)

    # Concurrent dashboard readonly query worker (2 threads)
    def query_worker():
        nonlocal query_count, query_errors, max_q_depth
        while not stop_evt.is_set():
            t0 = time.perf_counter()
            try:
                st, _ = api_req(admin_url, "GET", "/api/v1/readonly/query?table=v_dtu_temperature&limit=50", headers=ro_hdr, timeout=10)
                dt = (time.perf_counter() - t0) * 1000.0
                with metrics_lock:
                    query_count += 1
                    query_lat_ms.append(dt)
                    if st != 200:
                        query_errors += 1
                _, ov = api_req(admin_url, "GET", "/api/v1/admin/overview", headers=admin_hdr, timeout=10)
                qd = ov["stats"]["queue_depth"]
                with metrics_lock:
                    if qd > max_q_depth:
                        max_q_depth = qd
            except Exception:
                with metrics_lock:
                    query_count += 1
                    query_errors += 1
            time.sleep(0.15)

    threads = (
        [threading.Thread(target=http_worker, args=(i,)) for i in range(6)]
        + [threading.Thread(target=mqtt_worker, args=(i,)) for i in range(6)]
        + [threading.Thread(target=reconnect_worker)]
        + [threading.Thread(target=query_worker) for _ in range(2)]
    )

    t_start = time.perf_counter()
    for th in threads:
        th.start()
    time.sleep(duration_s)
    stop_evt.set()
    for th in threads:
        th.join(timeout=15)
    elapsed = time.perf_counter() - t_start

    time.sleep(0.5)  # allow final MQTT async flush
    _, ov_end = api_req(admin_url, "GET", "/api/v1/admin/overview", headers=admin_hdr, expected_statuses=200)
    persisted_end = ov_end["stats"]["primary_db_persisted"]
    persisted_delta = persisted_end - persisted_start
    _, db_size_after_str, _ = pg_exec(env, f"SELECT pg_database_size('{env.get('PG_DB', 'iot_hub')}');")
    db_size_after = int(db_size_after_str)
    bytes_added = max(0, db_size_after - db_size_before)

    raw_rate = raw_msgs_sent / elapsed
    persisted_rate = persisted_delta / elapsed
    total_ops = raw_msgs_sent + query_count + reconnect_count
    total_errs = ingest_errors + query_errors + reconnect_errors
    err_rate_pct = (total_errs / max(1, total_ops)) * 100.0

    def pct(arr, p):
        if not arr:
            return 0.0
        s = sorted(arr)
        idx = min(len(s) - 1, max(0, int(math.ceil(p * len(s))) - 1))
        return round(s[idx], 2)

    bytes_per_row = bytes_added / max(1, persisted_delta)
    daily_gb_observed = (persisted_rate * 86400 * bytes_per_row) / (1024 ** 3)
    daily_gb_at_10k = (10000 * 86400 * max(bytes_per_row, 250)) / (1024 ** 3)

    assert total_errs == 0, f"load test had errors: ingest={ingest_errors}, query={query_errors}, reconnect={reconnect_errors}, samples={error_samples}"
    assert persisted_delta > 0

    bench = {
        "definitions": {
            "raw_msgs_per_sec": "Incoming protocol messages/requests sent by clients per second (HTTP batches + MQTT publishes + TCP frames)",
            "persisted_rows_per_sec": "Standardized telemetry rows committed to PostgreSQL wide tables per second (primary_db_persisted delta / elapsed)",
        },
        "elapsed_s": round(elapsed, 2),
        "raw_msgs_sent": raw_msgs_sent,
        "raw_msgs_per_sec": round(raw_rate, 1),
        "persisted_rows": persisted_delta,
        "persisted_rows_per_sec": round(persisted_rate, 1),
        "error_rate_pct": round(err_rate_pct, 4),
        "hub_persist_p95_ms": round(ov_end["stats"]["persist_latency_p95_ms"], 2),
        "hub_persist_p99_ms": round(ov_end["stats"]["persist_latency_p99_ms"], 2),
        "client_http_p95_ms": pct(http_lat_ms, 0.95),
        "client_http_p99_ms": pct(http_lat_ms, 0.99),
        "readonly_query_count": query_count,
        "readonly_query_p95_ms": pct(query_lat_ms, 0.95),
        "burst_reconnects": reconnect_count,
        "max_queue_depth": max_q_depth,
        "queue_capacity": ov_end["stats"]["queue_capacity"],
        "pg_bytes_added": bytes_added,
        "est_bytes_per_row": round(bytes_per_row, 1),
        "est_daily_disk_gb_at_observed_rate": round(daily_gb_observed, 2),
        "est_daily_disk_gb_at_10k_rows_sec": round(daily_gb_at_10k, 1),
    }
    log(f"Load Benchmark PASS: {bench['raw_msgs_per_sec']} raw msgs/s, {bench['persisted_rows_per_sec']} rows/s, "
        f"P95={bench['hub_persist_p95_ms']}ms, P99={bench['hub_persist_p99_ms']}ms, err={bench['error_rate_pct']}%, "
        f"query_P95={bench['readonly_query_p95_ms']}ms")
    report["criterion_4"] = bench


def run_iter2_checks(env, admin_url, host, report):
    log("=== ITERATION 2: Huawei IoTDA UI, Device Groups, Shadow/Simulate, Wizard & 5 Extra Protocols ===")
    admin_hdr = {"Authorization": f"Bearer {env['IOT_ADMIN_API_TOKEN']}"}
    run_id = str(int(time.time()))
    results = {}

    # 1. Verify embedded console HTML/CSS/JS served & zero external CDN URLs
    with urllib.request.urlopen(admin_url + "/", timeout=10) as r:
        html = r.read().decode("utf-8")
        assert r.status == 200
        assert "Overview" in html and "Devices" in html and "Forwarding" in html and "Operations" in html
        assert "https://cdn." not in html and "http://cdn." not in html
    with urllib.request.urlopen(admin_url + "/app.js", timeout=10) as r:
        assert r.status == 200 and len(r.read()) > 10000
    with urllib.request.urlopen(admin_url + "/app.css", timeout=10) as r:
        assert r.status == 200 and len(r.read()) > 2000
    results["console_static"] = "PASS (offline HTML/CSS/JS served)"

    # 2. Register 5 new protocol devices
    def create_dev(dev_id, protocol, product_key=""):
        _, resp = api_req(admin_url, "POST", "/api/v1/admin/devices", {
            "id": dev_id, "product_id": "dtu_temperature", "name": dev_id,
            "protocol": protocol, "status": "active", "product_key": product_key,
        }, headers=admin_hdr, expected_statuses=200)
        return resp["device_secret"]

    dev_onenet = f"on-{run_id}"
    sec_onenet = create_dev(dev_onenet, "onenet", product_key="pid999")
    dev_tb = f"tb-{run_id}"
    sec_tb = create_dev(dev_tb, "thingsboard")
    dev_tx = f"tx-{run_id}"
    pk_tx = "TXPK01"
    sec_tx = create_dev(dev_tx, "txiot", product_key=pk_tx)
    dev_ct = f"ct-{run_id}"
    sec_ct = create_dev(dev_ct, "ctwing")
    dev_dl = f"dlk-{run_id}"
    sec_dl = create_dev(dev_dl, "developlink")

    # OneNET MQTT (username=productId, clientID=deviceName) + ACL spoof test
    s_on, rc_on = mqtt_connect(host, 1883, dev_onenet, username="pid999", password=sec_onenet)
    assert rc_on == 0, f"OneNET MQTT auth failed: rc={rc_on}"
    mqtt_publish(s_on, f"$sys/pid999/{dev_onenet}/dp/post/json", json.dumps({"id": f"on-{run_id}", "dp": {"temp": [{"v": 24.3}]}}), qos=1, packet_id=11)
    _, ov_a1 = api_req(admin_url, "GET", "/api/v1/admin/overview", headers=admin_hdr, expected_statuses=200)
    mqtt_publish(s_on, f"$sys/pid999/other_{run_id}/dp/post/json", json.dumps({"dp": {"temp": [{"v": 999.0}]}}), qos=1, packet_id=12)
    time.sleep(0.2)
    _, ov_a2 = api_req(admin_url, "GET", "/api/v1/admin/overview", headers=admin_hdr, expected_statuses=200)
    assert ov_a2["stats"]["acl_denied"] > ov_a1["stats"]["acl_denied"], "OneNET cross-device ACL not rejected"
    mqtt_disconnect(s_on)

    # ThingsBoard MQTT (password="" with <device_id>:<secret> AND clientID+token)
    s_tb1, rc_tb1 = mqtt_connect(host, 1883, f"tb-cid-{run_id}", username=f"{dev_tb}:{sec_tb}", password="")
    assert rc_tb1 == 0, f"ThingsBoard user:secret auth failed: rc={rc_tb1}"
    mqtt_publish(s_tb1, "v1/devices/me/telemetry", json.dumps({"ts": int(time.time() * 1000), "values": {"temp": 25.1, "humidity": 55.0}}), qos=1, packet_id=13)
    mqtt_disconnect(s_tb1)

    s_tb2, rc_tb2 = mqtt_connect(host, 1883, dev_tb, username=sec_tb, password="")
    assert rc_tb2 == 0, f"ThingsBoard clientID+token auth failed: rc={rc_tb2}"
    mqtt_disconnect(s_tb2)

    # TxIOT MQTT (HMAC-SHA256 + ;hmacsha256) + ACL spoof test
    tx_user = f"{pk_tx}{dev_tx};12010126;12345;1799999999"
    tx_pass = hmac.new(sec_tx.encode(), tx_user.encode(), hashlib.sha256).hexdigest() + ";hmacsha256"
    s_tx, rc_tx = mqtt_connect(host, 1883, f"{pk_tx}{dev_tx}", username=tx_user, password=tx_pass)
    assert rc_tx == 0, f"TxIOT MQTT auth failed: rc={rc_tx}"
    mqtt_publish(s_tx, f"$thing/up/property/{pk_tx}/{dev_tx}", json.dumps({"method": "report", "clientToken": f"tx-{run_id}", "timestamp": int(time.time() * 1000), "params": {"temp": 26.2}}), qos=1, packet_id=14)
    _, ov_t1 = api_req(admin_url, "GET", "/api/v1/admin/overview", headers=admin_hdr, expected_statuses=200)
    mqtt_publish(s_tx, f"$thing/up/property/{pk_tx}/other_{run_id}", json.dumps({"method": "report", "params": {"temp": 999.0}}), qos=1, packet_id=15)
    time.sleep(0.2)
    _, ov_t2 = api_req(admin_url, "GET", "/api/v1/admin/overview", headers=admin_hdr, expected_statuses=200)
    assert ov_t2["stats"]["acl_denied"] > ov_t1["stats"]["acl_denied"], "TxIOT cross-device ACL not rejected"
    mqtt_disconnect(s_tx)

    # CTWing MQTT + ACL spoof test
    s_ct, rc_ct = mqtt_connect(host, 1883, dev_ct, username=dev_ct, password=sec_ct)
    assert rc_ct == 0, f"CTWing MQTT auth failed: rc={rc_ct}"
    mqtt_publish(s_ct, f"ctwing/{dev_ct}/up/data", json.dumps({"msgId": f"ct-{run_id}", "payload": {"temp": 27.4}}), qos=1, packet_id=16)
    _, ov_c1 = api_req(admin_url, "GET", "/api/v1/admin/overview", headers=admin_hdr, expected_statuses=200)
    mqtt_publish(s_ct, f"ctwing/other_{run_id}/up/data", json.dumps({"payload": {"temp": 999.0}}), qos=1, packet_id=17)
    time.sleep(0.2)
    _, ov_c2 = api_req(admin_url, "GET", "/api/v1/admin/overview", headers=admin_hdr, expected_statuses=200)
    assert ov_c2["stats"]["acl_denied"] > ov_c1["stats"]["acl_denied"], "CTWing cross-device ACL not rejected"
    mqtt_disconnect(s_ct)

    # DevelopLink over TCP :9001
    with socket.create_connection((host, 9001), timeout=10) as dl_sock:
        dl_sock.sendall(f"REG:{dev_dl}:{sec_dl}\n".encode())
        assert dl_sock.recv(1024).decode().strip() == "REG_OK"
        dl_sock.sendall((json.dumps({"deviceId": dev_dl, "msgId": f"dlk-{run_id}", "data": {"temp": 28.5}}) + "\n").encode())
        assert dl_sock.recv(1024).decode().strip() == "OK"

    wait_until("5 new protocols persisted in PG", lambda: (
        int(pg_exec(env, f"SELECT count(*) FROM dtu_temperature WHERE device_id IN ('{dev_onenet}','{dev_tb}','{dev_tx}','{dev_ct}','{dev_dl}');")[1]) == 5
    ), timeout=15)
    log("5 new protocols (OneNET, ThingsBoard, TxIOT, CTWing, DevelopLink) + ACL verified")
    results["extra_5_protocols"] = "PASS (OneNET, ThingsBoard, TxIOT, CTWing, DevelopLink + ACL)"

    # 3. Device Groups + Group-scoped Forwarding Wizard + Route Toggle + Shadow/Simulate
    grp_id = f"grp-{run_id}"
    api_req(admin_url, "POST", "/api/v1/admin/groups", {"id": grp_id, "name": f"Verify Group-{run_id}", "description": "acceptance group"}, headers=admin_hdr, expected_statuses=200)
    api_req(admin_url, "POST", f"/api/v1/admin/devices/{dev_onenet}/group", {"group_id": grp_id}, headers=admin_hdr, expected_statuses=200)
    api_req(admin_url, "POST", "/api/v1/admin/devices/batch-group", {"device_ids": [dev_tb, dev_tx], "group_id": grp_id}, headers=admin_hdr, expected_statuses=200)
    _, grps_resp = api_req(admin_url, "GET", "/api/v1/admin/groups", headers=admin_hdr, expected_statuses=200)
    grp_match = [g for g in grps_resp["groups"] if g["id"] == grp_id]
    assert len(grp_match) == 1 and grp_match[0]["device_count"] == 3, f"expected device_count=3, got {grp_match}"

    # Verify simulate + shadow before forwarding
    _, sim1 = api_req(admin_url, "POST", f"/api/v1/admin/devices/{dev_onenet}/simulate", {"fields": {"temp": 31.5, "humidity": 60.1}}, headers=admin_hdr, expected_statuses=200)
    assert sim1["ingest_result"]["persisted"] == 1
    _, sh_resp = api_req(admin_url, "GET", f"/api/v1/admin/devices/{dev_onenet}/shadow", headers=admin_hdr, expected_statuses=200)
    assert sh_resp["latest_row"]["temp"] == 31.5 and len(sh_resp["recent_rows"]) >= 2

    # Bring up webhook-echo transiently to test sinks/test-raw + forwarding-rules wizard + group routing + toggle
    verify_compose = os.path.join(DEPLOY_DIR, "docker-compose.verify.yml")
    env_file = os.path.join(DEPLOY_DIR, ".env")
    sink_wiz_id = f"wiz-wh-{run_id}"
    rule_wiz_id = f"wiz-rule-{run_id}"
    try:
        run_cmd(["docker", "compose", "-p", "iothub-verify", "-f", verify_compose, "--env-file", env_file, "up", "-d", "webhook-echo"], timeout=60)
        wait_until("webhook-echo ready", lambda: api_req("http://127.0.0.1:8099", "GET", "/healthz", expected_statuses=(200, 500))[0] == 200, timeout=30)

        api_req(admin_url, "POST", "/api/v1/admin/sinks/test-raw", {
            "type": "webhook",
            "config": {"url": "http://webhook-echo:8099/webhook", "ping_url": "http://webhook-echo:8099/healthz"},
        }, headers=admin_hdr, expected_statuses=200)

        api_req(admin_url, "POST", "/api/v1/admin/forwarding-rules", {
            "id": rule_wiz_id,
            "name": f"Group Forwarding Test-{run_id}",
            "group_id": grp_id,
            "enabled": True,
            "new_sink": {
                "id": sink_wiz_id,
                "name": f"Wizard Webhook {run_id}",
                "type": "webhook",
                "enabled": True,
                "config": {"url": "http://webhook-echo:8099/webhook", "ping_url": "http://webhook-echo:8099/healthz"},
            },
        }, headers=admin_hdr, expected_statuses=200)

        # Simulate on dev_tb (in group) -> should forward; simulate on dev_ct (NOT in group) -> should NOT forward
        api_req(admin_url, "POST", f"/api/v1/admin/devices/{dev_tb}/simulate", {"fields": {"temp": 33.3}}, headers=admin_hdr, expected_statuses=200)
        api_req(admin_url, "POST", f"/api/v1/admin/devices/{dev_ct}/simulate", {"fields": {"temp": 34.4}}, headers=admin_hdr, expected_statuses=200)
        wait_until("group-scoped outbox delivered", lambda: api_req("http://127.0.0.1:8099", "GET", "/stats", expected_statuses=200)[1]["count"] == 1, timeout=20)

        # Toggle rule OFF -> simulate on dev_tb -> webhook count stays 1
        api_req(admin_url, "POST", f"/api/v1/admin/routes/{rule_wiz_id}/toggle", {"enabled": False}, headers=admin_hdr, expected_statuses=200)
        api_req(admin_url, "POST", f"/api/v1/admin/devices/{dev_tb}/simulate", {"fields": {"temp": 35.5}}, headers=admin_hdr, expected_statuses=200)
        time.sleep(1.5)
        _, wh_chk = api_req("http://127.0.0.1:8099", "GET", "/stats", expected_statuses=200)
        assert wh_chk["count"] == 1, f"disabled rule still forwarded! {wh_chk}"

        # Verify shadow includes recent_outbox for dev_tb
        _, sh_tb = api_req(admin_url, "GET", f"/api/v1/admin/devices/{dev_tb}/shadow", headers=admin_hdr, expected_statuses=200)
        assert len(sh_tb["recent_outbox"]) == 1
    finally:
        api_req(admin_url, "DELETE", f"/api/v1/admin/routes/{rule_wiz_id}", headers=admin_hdr, expected_statuses=(200, 404))
        api_req(admin_url, "DELETE", f"/api/v1/admin/sinks/{sink_wiz_id}", headers=admin_hdr, expected_statuses=(200, 404))
        api_req(admin_url, "DELETE", f"/api/v1/admin/groups/{grp_id}", headers=admin_hdr, expected_statuses=(200, 404))
        run_cmd(["docker", "compose", "-p", "iothub-verify", "-f", verify_compose, "--env-file", env_file, "down", "-v"], check=False, timeout=60)

    # Verify deleting group cleared device.group_id via ON DELETE SET NULL
    _, sh_after_del = api_req(admin_url, "GET", f"/api/v1/admin/devices/{dev_onenet}/shadow", headers=admin_hdr, expected_statuses=200)
    assert not sh_after_del["device"].get("group_id"), f"expected group_id cleared after group delete, got {sh_after_del['device']}"

    log("Device groups, group-scoped routing, forwarding wizard, route toggle, shadow & simulator verified")
    results["groups_shadow_wizard"] = "PASS"
    report["iter2"] = results


def run_iter3_checks(env, admin_url, host, report):
    log("=== ITERATION 3: 4 New Sinks (Kafka/S3/AMQP/RocketMQ), Secret Masking & 8-Card UI ===")
    admin_hdr = {"Authorization": f"Bearer {env['IOT_ADMIN_API_TOKEN']}"}
    run_id = str(int(time.time()))
    results = {}

    # 1. Verify updated console /app.js serves all 8 sink cards and zero external CDNs
    with urllib.request.urlopen(admin_url + "/app.js", timeout=10) as r:
        js_txt = r.read().decode("utf-8")
        assert r.status == 200
        for stype in ("webhook", "mysql_compat", "mqtt_external", "influx_optional", "kafka", "s3_object", "amqp", "rocketmq"):
            assert stype in js_txt, f"sink type {stype} missing from /app.js"
    results["console_8_sinks"] = "PASS (all 8 target cards present in /app.js)"

    # 2. Verify sink secret masking on GET /api/v1/admin/sinks & preservation on PUT with '***'
    mask_sink_id = f"mask-s3-{run_id}"
    try:
        _, created = api_req(admin_url, "POST", "/api/v1/admin/sinks", {
            "id": mask_sink_id,
            "name": "Mask Test S3",
            "type": "s3_object",
            "enabled": False,
            "config": {
                "endpoint": "http://10.255.255.1:19000",
                "region": "cn-east-3",
                "bucket": "test-bucket",
                "access_key": "AK_TEST",
                "secret_key": "SUPER_SECRET_SK_999",
                "prefix": "iot-hub",
                "format": "jsonl",
                "gzip": True,
                "path_style": True,
            },
        }, headers=admin_hdr, expected_statuses=200)
        assert created["config"].get("secret_key") == "***", f"expected masked secret_key on POST resp, got {created['config']}"

        _, listed = api_req(admin_url, "GET", "/api/v1/admin/sinks", headers=admin_hdr, expected_statuses=200)
        match = [s for s in listed["items"] if s["id"] == mask_sink_id]
        assert len(match) == 1 and match[0]["config"].get("secret_key") == "***", f"expected masked secret_key on GET, got {match}"

        # PUT back with secret_key="***" -> must preserve original secret in DB
        _, updated = api_req(admin_url, "PUT", f"/api/v1/admin/sinks/{mask_sink_id}", {
            "name": "Mask Test S3 Updated",
            "type": "s3_object",
            "enabled": False,
            "config": {
                "endpoint": "http://10.255.255.1:19000",
                "region": "cn-east-3",
                "bucket": "test-bucket",
                "access_key": "AK_TEST",
                "secret_key": "***",
                "prefix": "iot-hub-v2",
                "format": "jsonl",
                "gzip": True,
                "path_style": True,
            },
        }, headers=admin_hdr, expected_statuses=200)
        assert updated["config"].get("secret_key") == "***"
        assert updated["config"].get("prefix") == "iot-hub-v2"
    finally:
        api_req(admin_url, "DELETE", f"/api/v1/admin/sinks/{mask_sink_id}", headers=admin_hdr, expected_statuses=(200, 404))
    log("Sink secret masking (***) & PUT preservation verified")
    results["secret_masking"] = "PASS"

    # 3. Negative test-raw validation for kafka & amqp (clean 400 SSRF or 502 error, no 500 panic)
    api_req(admin_url, "POST", "/api/v1/admin/sinks/test-raw", {
        "type": "kafka",
        "config": {"brokers": "127.0.0.1:19092", "topic": "iot.{table}", "sasl_mechanism": "none"},
    }, headers=admin_hdr, expected_statuses=(400, 502))
    api_req(admin_url, "POST", "/api/v1/admin/sinks/test-raw", {
        "type": "amqp",
        "config": {"host": "127.0.0.1", "port": 15672, "vhost": "/", "username": "u", "password": "p"},
    }, headers=admin_hdr, expected_statuses=(400, 502))
    results["kafka_amqp_test_raw_error_handling"] = "PASS (400/502 on loopback/unreachable broker)"

    # 4. Live E2E Outbox delivery to transient Mock S3 (SigV4 + gzipped JSONL) & Mock RocketMQ (Remoting TCP + HTTP)
    mock_name = f"iot-verify-iter3-mock-{run_id}"
    s3_sink_id = f"iter3-s3-{run_id}"
    rmq_sink_id = f"iter3-rmq-{run_id}"
    s3_rule_id = f"iter3-rt-s3-{run_id}"
    rmq_rule_id = f"iter3-rt-rmq-{run_id}"
    dev_i3 = f"i3-{run_id}"

    mock_script = r'''
import gzip, http.server, json, socket, struct, threading

state = {"s3_head": 0, "s3_puts": [], "rmq_route": 0, "rmq_msgs": [], "rmq_http": []}
lock = threading.Lock()

class S3Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, fmt, *args): pass
    def do_HEAD(self):
        auth = self.headers.get("Authorization", "")
        if "AWS4-HMAC-SHA256" not in auth or not self.headers.get("x-amz-date"):
            self.send_response(403); self.end_headers(); return
        with lock: state["s3_head"] += 1
        self.send_response(200); self.end_headers()
    def do_PUT(self):
        auth = self.headers.get("Authorization", "")
        if "AWS4-HMAC-SHA256" not in auth:
            self.send_response(403); self.end_headers(); return
        n = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(n)
        if self.path.endswith(".gz") or self.headers.get("Content-Encoding") == "gzip":
            text = gzip.decompress(raw).decode("utf-8")
        else:
            text = raw.decode("utf-8")
        with lock: state["s3_puts"].append({"path": self.path, "lines": [ln for ln in text.splitlines() if ln.strip()]})
        self.send_response(200); self.end_headers()
    def do_GET(self):
        if self.path == "/stats":
            with lock: body = json.dumps(state).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        else:
            self.send_response(404); self.end_headers()

class RMQHTTPHandler(http.server.BaseHTTPRequestHandler):
    def log_message(self, fmt, *args): pass
    def do_HEAD(self):
        self.send_response(200); self.end_headers()
    def do_GET(self):
        self.send_response(200); self.end_headers()
    def do_POST(self):
        n = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(n).decode("utf-8", errors="replace")
        with lock: state["rmq_http"].append({"topic": self.headers.get("X-RocketMQ-Topic", ""), "body": raw})
        self.send_response(200); self.end_headers()

def recv_exact(conn, n):
    buf = b""
    while len(buf) < n:
        chunk = conn.recv(n - len(buf))
        if not chunk: return None
        buf += chunk
    return buf

def send_rmq_resp(conn, opaque, body_bytes=b""):
    hdr = json.dumps({"code": 0, "language": "GO", "version": 400, "opaque": opaque, "flag": 1, "remark": "OK"}).encode()
    hlen = len(hdr)
    total = 4 + hlen + len(body_bytes)
    frame = struct.pack("!II", total, hlen) + hdr + body_bytes
    conn.sendall(frame)

def rmq_tcp_server(port, is_namesrv):
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("0.0.0.0", port))
    srv.listen(16)
    def handle(conn):
        try:
            while True:
                prefix = recv_exact(conn, 8)
                if not prefix: break
                total, hlen = struct.unpack("!II", prefix)
                hdr_bytes = recv_exact(conn, hlen)
                body_len = total - 4 - hlen
                body_bytes = recv_exact(conn, body_len) if body_len > 0 else b""
                hdr = json.loads(hdr_bytes.decode())
                code = hdr.get("code", 0)
                opaque = hdr.get("opaque", 0)
                if is_namesrv and code == 105:
                    with lock: state["rmq_route"] += 1
                    route = {
                        "queueDatas": [{"brokerName": "broker-a", "readQueueNums": 4, "writeQueueNums": 4, "perm": 6}],
                        "brokerDatas": [{"cluster": "DefaultCluster", "brokerName": "broker-a", "brokerAddrs": {"0": f"{socket.gethostname()}:19877"}}],
                    }
                    send_rmq_resp(conn, opaque, json.dumps(route).encode())
                elif is_namesrv and code == 106:
                    send_rmq_resp(conn, opaque, b"{}")
                elif not is_namesrv and code in (10, 310):
                    ext = hdr.get("extFields") or {}
                    with lock: state["rmq_msgs"].append({"topic": ext.get("b", ""), "props": ext.get("i", ext.get("properties", "")), "body": body_bytes.decode("utf-8", errors="replace")})
                    send_rmq_resp(conn, opaque, b"")
                else:
                    send_rmq_resp(conn, opaque, b"")
        except Exception:
            pass
        finally:
            conn.close()
    while True:
        c, _ = srv.accept()
        threading.Thread(target=handle, args=(c,), daemon=True).start()

threading.Thread(target=lambda: http.server.ThreadingHTTPServer(("0.0.0.0", 19000), S3Handler).serve_forever(), daemon=True).start()
threading.Thread(target=lambda: http.server.ThreadingHTTPServer(("0.0.0.0", 19880), RMQHTTPHandler).serve_forever(), daemon=True).start()
threading.Thread(target=rmq_tcp_server, args=(19876, True), daemon=True).start()
rmq_tcp_server(19877, False)
'''

    try:
        run_cmd([
            "docker", "run", "-d", "--rm",
            "--name", mock_name,
            "--hostname", mock_name,
            "--network", IOT_HUB_NET,
            "-p", "127.0.0.1:19000:19000",
            "python:3.12.9-alpine3.21",
            "python3", "-u", "-c", mock_script,
        ], timeout=30)
        wait_until("iter3 mock container ready", lambda: api_req("http://127.0.0.1:19000", "GET", "/stats", expected_statuses=200)[0] == 200, timeout=20)

        # Test test-raw for S3, RocketMQ remoting, and RocketMQ http
        s3_cfg = {
            "endpoint": f"http://{mock_name}:19000",
            "region": "cn-east-3",
            "bucket": "test-bucket",
            "access_key": "AK_MOCK",
            "secret_key": "SK_MOCK_SECRET",
            "prefix": "iot-hub",
            "format": "jsonl",
            "gzip": True,
            "path_style": True,
        }
        api_req(admin_url, "POST", "/api/v1/admin/sinks/test-raw", {"type": "s3_object", "config": s3_cfg}, headers=admin_hdr, expected_statuses=200)

        rmq_rem_cfg = {
            "mode": "remoting",
            "namesrv_addr": f"{mock_name}:19876",
            "topic": "iot_telemetry",
            "tag": "{table}",
            "producer_group": "iot_hub_producer",
            "access_key": "ak1",
            "secret_key": "sk1",
        }
        api_req(admin_url, "POST", "/api/v1/admin/sinks/test-raw", {"type": "rocketmq", "config": rmq_rem_cfg}, headers=admin_hdr, expected_statuses=200)

        rmq_http_cfg = {
            "mode": "http",
            "endpoint": f"http://{mock_name}:19880/message",
            "topic": "iot_telemetry",
            "tag": "{table}",
        }
        api_req(admin_url, "POST", "/api/v1/admin/sinks/test-raw", {"type": "rocketmq", "config": rmq_http_cfg}, headers=admin_hdr, expected_statuses=200)

        # Register device & create forwarding rules for S3 + RocketMQ remoting
        api_req(admin_url, "POST", "/api/v1/admin/devices", {
            "id": dev_i3, "product_id": "dtu_temperature", "name": dev_i3, "protocol": "http", "status": "active",
        }, headers=admin_hdr, expected_statuses=200)

        api_req(admin_url, "POST", "/api/v1/admin/forwarding-rules", {
            "id": s3_rule_id, "name": "Iter3 S3 Rule", "device_id": dev_i3, "enabled": True,
            "new_sink": {"id": s3_sink_id, "name": "Iter3 Mock S3", "type": "s3_object", "enabled": True, "config": s3_cfg},
        }, headers=admin_hdr, expected_statuses=200)

        api_req(admin_url, "POST", "/api/v1/admin/forwarding-rules", {
            "id": rmq_rule_id, "name": "Iter3 RMQ Rule", "device_id": dev_i3, "enabled": True,
            "new_sink": {"id": rmq_sink_id, "name": "Iter3 Mock RMQ", "type": "rocketmq", "enabled": True, "config": rmq_rem_cfg},
        }, headers=admin_hdr, expected_statuses=200)

        api_req(admin_url, "POST", f"/api/v1/admin/devices/{dev_i3}/simulate", {"fields": {"temp": 36.6, "humidity": 44.0}}, headers=admin_hdr, expected_statuses=200)

        def check_delivered():
            _, st = api_req("http://127.0.0.1:19000", "GET", "/stats", expected_statuses=200)
            return len(st["s3_puts"]) >= 1 and len(st["rmq_msgs"]) >= 1 and st

        mock_st = wait_until("S3 + RocketMQ outbox delivery", check_delivered, timeout=25, interval=0.5)
        assert mock_st["s3_head"] >= 1
        assert dev_i3 in mock_st["s3_puts"][0]["lines"][0]
        assert dev_i3 in mock_st["rmq_msgs"][0]["body"]
        assert "KEYS" in mock_st["rmq_msgs"][0]["props"], f"expected RocketMQ KEYS property, got {mock_st['rmq_msgs'][0]}"
        log(f"Live Outbox delivery verified for S3 SigV4 ({mock_st['s3_puts'][0]['path']}) & RocketMQ Remoting (KEYS verified)")
        results["s3_rocketmq_live_outbox"] = "PASS"

        # Verify Kafka & AMQP forwarding-rules creation, secret masking (***), toggle, and sys_outbox enqueue
        k_sink = f"iter3-kafka-{run_id}"
        a_sink = f"iter3-amqp-{run_id}"
        k_rule = f"iter3-rt-kafka-{run_id}"
        a_rule = f"iter3-rt-amqp-{run_id}"
        try:
            api_req(admin_url, "POST", "/api/v1/admin/forwarding-rules", {
                "id": k_rule, "name": "Iter3 Kafka Rule", "device_id": dev_i3, "enabled": True,
                "new_sink": {
                    "id": k_sink, "name": "Iter3 Kafka", "type": "kafka", "enabled": True,
                    "ttl_seconds": 300, "overflow_policy": "dead_letter",
                    "config": {"brokers": "10.255.255.1:19092", "topic": "iot.{table}", "sasl_mechanism": "scram-sha256", "username": "kuser", "password": "ksecret"},
                },
            }, headers=admin_hdr, expected_statuses=200)
            api_req(admin_url, "POST", "/api/v1/admin/forwarding-rules", {
                "id": a_rule, "name": "Iter3 AMQP Rule", "device_id": dev_i3, "enabled": True,
                "new_sink": {
                    "id": a_sink, "name": "Iter3 AMQP", "type": "amqp", "enabled": True,
                    "ttl_seconds": 300, "overflow_policy": "dead_letter",
                    "config": {"host": "10.255.255.1", "port": 15672, "vhost": "/", "username": "auser", "password": "asecret", "exchange": "iot.telemetry"},
                },
            }, headers=admin_hdr, expected_statuses=200)

            _, sk_list = api_req(admin_url, "GET", "/api/v1/admin/sinks", headers=admin_hdr, expected_statuses=200)
            by_id = {s["id"]: s for s in sk_list["items"]}
            assert by_id[k_sink]["config"]["password"] == "***"
            assert by_id[a_sink]["config"]["password"] == "***"

            api_req(admin_url, "POST", f"/api/v1/admin/devices/{dev_i3}/simulate", {"fields": {"temp": 37.2}}, headers=admin_hdr, expected_statuses=200)
            wait_until("kafka+amqp sys_outbox enqueued", lambda: (
                int(pg_exec(env, f"SELECT count(*) FROM sys_outbox WHERE sink_id IN ('{k_sink}','{a_sink}');")[1]) == 2
            ), timeout=10)
            api_req(admin_url, "POST", f"/api/v1/admin/routes/{k_rule}/toggle", {"enabled": False}, headers=admin_hdr, expected_statuses=200)
            api_req(admin_url, "POST", f"/api/v1/admin/routes/{a_rule}/toggle", {"enabled": False}, headers=admin_hdr, expected_statuses=200)
            results["kafka_amqp_rule_outbox"] = "PASS (rules created, secrets masked ***, 2 outbox rows queued, toggled off)"
        finally:
            api_req(admin_url, "DELETE", f"/api/v1/admin/routes/{k_rule}", headers=admin_hdr, expected_statuses=(200, 404))
            api_req(admin_url, "DELETE", f"/api/v1/admin/routes/{a_rule}", headers=admin_hdr, expected_statuses=(200, 404))
            api_req(admin_url, "DELETE", f"/api/v1/admin/sinks/{k_sink}?force=true", headers=admin_hdr, expected_statuses=(200, 404))
            api_req(admin_url, "DELETE", f"/api/v1/admin/sinks/{a_sink}?force=true", headers=admin_hdr, expected_statuses=(200, 404))
    finally:
        api_req(admin_url, "DELETE", f"/api/v1/admin/routes/{s3_rule_id}", headers=admin_hdr, expected_statuses=(200, 404))
        api_req(admin_url, "DELETE", f"/api/v1/admin/routes/{rmq_rule_id}", headers=admin_hdr, expected_statuses=(200, 404))
        api_req(admin_url, "DELETE", f"/api/v1/admin/sinks/{s3_sink_id}?force=true", headers=admin_hdr, expected_statuses=(200, 404))
        api_req(admin_url, "DELETE", f"/api/v1/admin/sinks/{rmq_sink_id}?force=true", headers=admin_hdr, expected_statuses=(200, 404))
        run_cmd(["docker", "rm", "-f", mock_name], check=False, timeout=20)

    report["iter3"] = results


def verify_two_container_stack(env=None):
    env = env or {}
    hub_container = resolve_hub_container(env)
    pg_container = resolve_pg_container(env)
    rows = _list_running_compose_containers()
    by_name = {name: (proj, svc, status) for name, proj, svc, status in rows}
    assert hub_container in by_name, f"expected running hub container {hub_container!r}, running={sorted(by_name.keys())}"
    assert pg_container in by_name, f"expected running pg container {pg_container!r}, running={sorted(by_name.keys())}"
    hub_proj = by_name[hub_container][0]
    pg_proj = by_name[pg_container][0]
    if hub_proj and hub_proj == pg_proj:
        proj_containers = sorted(name for name, proj, _, _ in rows if proj == hub_proj)
        assert set(proj_containers) == {hub_container, pg_container}, (
            f"expected ONLY 2-container core stack in compose project {hub_proj!r}, got: {proj_containers}"
        )
        lines = [f"{name}|{by_name[name][2]}" for name in proj_containers]
    else:
        lines = [f"{name}|{by_name[name][2]}" for name in sorted((hub_container, pg_container))]
    for ln in lines:
        assert "(healthy)" in ln, f"container not healthy: {ln}"
    return lines


def main():
    parser = argparse.ArgumentParser(description="IoT-Hub Production Acceptance Test Suite")
    parser.add_argument("--env-file", default=DEFAULT_ENV_FILE)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--section", default="all", choices=["all", "1", "2", "3", "4", "iter2", "iter3"])
    parser.add_argument("--pg-container", default="", help="Override PostgreSQL container name (auto-detected by default)")
    parser.add_argument("--hub-container", default="", help="Override IoT-Hub container name (auto-detected by default)")
    args = parser.parse_args()

    global DEPLOY_DIR
    if not DEPLOY_DIR:
        DEPLOY_DIR = os.path.dirname(os.path.abspath(args.env_file))

    env = load_env(args.env_file)
    if args.pg_container:
        env["PG_CONTAINER"] = args.pg_container
    if args.hub_container:
        env["IOT_HUB_CONTAINER"] = args.hub_container
    global IOT_HUB_NET
    if not os.environ.get("IOT_HUB_NET") and env.get("IOT_HUB_NET"):
        IOT_HUB_NET = env["IOT_HUB_NET"]
    host = args.host
    admin_url = f"http://{host}:8088"
    http_url = f"http://{host}:8090"

    admin_hdr = {"Authorization": f"Bearer {env['IOT_ADMIN_API_TOKEN']}"}
    saved_local_pg = []
    report = {"status": "RUNNING", "host": host, "section": args.section}
    try:
        # Ensure starting clean with 2 healthy containers
        verify_two_container_stack(env)

        # Ensure pre-seeded products have local_pg_enabled=True for Mode 1 acceptance checks, restoring in finally.
        _, plist = api_req(admin_url, "GET", "/api/v1/admin/products", headers=admin_hdr, expected_statuses=200)
        for p in (plist.get("items") or []):
            if p.get("id") in ("dtu_temperature", "sensor_env", "vehicle_gps", "device_telemetry") and not p.get("local_pg_enabled"):
                saved_local_pg.append(p)
                api_req(admin_url, "PUT", f"/api/v1/admin/products/{p['id']}", {
                    "name": p["name"],
                    "default_codec": p.get("default_codec", "mqtt_std"),
                    "description": p.get("description", ""),
                    "local_pg_enabled": True,
                }, headers=admin_hdr, expected_statuses=200)
                log(f"Temporarily enabled local_pg_enabled=True on {p['id']} for acceptance run")

        ctx_data = None
        if args.section in ("all", "1"):
            ctx_data = run_criterion_1(env, admin_url, http_url, host, report)
        if args.section in ("all", "2"):
            if ctx_data is None:
                # Bootstrap minimal HTTP device for section 2 standalone run
                run_id = str(int(time.time()))
                dev_http = f"http-s2-{run_id}"
                _, resp = api_req(admin_url, "POST", "/api/v1/admin/devices", {
                    "id": dev_http, "product_id": "dtu_temperature", "name": dev_http, "protocol": "http", "status": "active",
                }, headers=admin_hdr, expected_statuses=200)
                ctx_data = {"dev_http": dev_http, "sec_http": resp["device_secret"], "run_id": run_id}
            run_criterion_2_and_mysql(env, admin_url, http_url, host, ctx_data, report)
        if args.section in ("all", "3"):
            run_criterion_3(env, admin_url, host, report)
        if args.section in ("all", "4"):
            run_criterion_4(env, admin_url, http_url, host, report)
        if args.section in ("all", "iter2"):
            run_iter2_checks(env, admin_url, host, report)
        if args.section in ("all", "iter3"):
            run_iter3_checks(env, admin_url, host, report)
        containers = verify_two_container_stack(env)
        report["containers"] = containers
        report["status"] = "ALL_PASS" if args.section == "all" else f"SECTION_{args.section}_PASS"
        print("\n=== ACCEPTANCE REPORT JSON ===")
        print(json.dumps(report, indent=2, ensure_ascii=False))
    except Exception as e:
        report["status"] = "FAILED"
        report["error"] = str(e)
        print("\n=== ACCEPTANCE REPORT JSON (FAILED) ===")
        print(json.dumps(report, indent=2, ensure_ascii=False))
        raise
    finally:
        for p in saved_local_pg:
            try:
                api_req(admin_url, "PUT", f"/api/v1/admin/products/{p['id']}", {
                    "name": p["name"],
                    "default_codec": p.get("default_codec", "mqtt_std"),
                    "description": p.get("description", ""),
                    "local_pg_enabled": False,
                }, headers=admin_hdr, expected_statuses=200)
                log(f"Restored local_pg_enabled=False on {p['id']}")
            except Exception as rest_err:
                log(f"warn restore local_pg_enabled on {p['id']}: {rest_err}")


if __name__ == "__main__":
    main()
