#!/usr/bin/env python3
"""
IoT-Hub v2.2.0 Admin CRUD, Safe Delete, Batch Delete & Masked Secret Preservation E2E Test

Covers:
  - CRUD-1: Product edit (preserving Thing Model & unit_dict), protected delete (409),
            bound-device delete guard (409), batch delete (409 all-fail & 200 partial/full).
  - CRUD-2: Device edit (preserving live online/runtime fields, disable kick), single delete
            (cascade routes & cache/shadow eviction), batch delete (200 partial & 404 all-missing).
  - CRUD-3: Sink edit & test-raw with sink_id preserving masked "***" secrets, forwarding-rule
            edit (update_sink), direct route edit, and routes batch delete.

Dynamically reads deploy/.env from the repository (or IOT_ENV_FILE); never hardcodes or prints secrets/tokens.
"""

import argparse
import datetime
import json
import os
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


def run_cmd(cmd, check=True, timeout=90):
    proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=timeout)
    if check and proc.returncode != 0:
        raise RuntimeError(
            f"command failed ({proc.returncode}): {' '.join(cmd)}\nstdout: {proc.stdout}\nstderr: {proc.stderr}"
        )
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


def pg_exec(env, sql, check=True):
    cmd = [
        "docker", "exec", "-i",
        "-e", f"PGPASSWORD={env.get('PG_PASSWORD', '')}",
        "iot-hub-postgres",
        "psql", "-U", env.get("PG_USER", "iothub"), "-d", env.get("PG_DB", "iot_hub"),
        "-t", "-A", "-v", "ON_ERROR_STOP=1", "-c", sql,
    ]
    return run_cmd(cmd, check=check, timeout=30)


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


def verify_two_healthy_containers(strict=False):
    _, out, _ = run_cmd(["docker", "ps", "--format", "{{.Names}}|{{.Image}}|{{.Status}}"])
    lines = [ln.strip() for ln in out.splitlines() if ln.strip()]
    by_name = {ln.split("|", 1)[0]: ln for ln in lines}
    for req in ("iot-hub", "iot-hub-postgres"):
        assert req in by_name, f"missing required container {req}, got: {lines}"
        assert "(healthy)" in by_name[req], f"container {req} not healthy: {by_name[req]}"
    if strict:
        names = sorted(by_name.keys())
        assert names == ["iot-hub", "iot-hub-postgres"], f"expected ONLY 2 containers, got: {lines}"
    return [by_name["iot-hub"], by_name["iot-hub-postgres"]]


def main():
    parser = argparse.ArgumentParser(description="IoT-Hub v2.2.0 Admin CRUD & Safe Delete E2E Test")
    parser.add_argument("--env-file", default=DEFAULT_ENV_FILE)
    parser.add_argument("--host", default="127.0.0.1")
    args = parser.parse_args()

    env = load_env(args.env_file)
    host = args.host
    admin_url = f"http://{host}:8088"
    http_url = f"http://{host}:8090"
    admin_hdr = {"Authorization": f"Bearer {env['IOT_ADMIN_API_TOKEN']}"}
    run_id = str(int(time.time()))

    p1_id = f"crud_p1_{run_id}"
    p2_id = f"crud_p2_{run_id}"
    p3_id = f"crud_p3_{run_id}"
    p4_tcp_id = f"crud_p4_tcp_{run_id}"
    p4_mqtt_id = f"crud_p4_mqtt_{run_id}"
    grp_id = f"crud-grp-{run_id}"
    d1_id = f"crud-dev1-{run_id}"
    d2_id = f"crud-dev2-{run_id}"
    d3_id = f"crud-dev3-{run_id}"
    d4_id = f"crud-dev4-{run_id}"
    dev_sink_id = f"crud-dev-sink-{run_id}"
    dev_route_id = f"crud-dev-route-{run_id}"
    pg_sink_id = f"crud-pg-sink-{run_id}"
    rule1_id = f"crud-rule1-{run_id}"
    rule2_id = f"crud-rule2-{run_id}"

    report = {"status": "RUNNING", "version": "v2.2.0", "host": host, "run_id": run_id}

    try:
        # =====================================================================
        # CRUD-1: Product Edit, Protected Delete (409), Bound Device Guard & Batch Delete
        # =====================================================================
        log("=== CRUD-1: Product Edit, Protected Delete (409) & Batch Delete ===")
        for pid, pname in ((p1_id, f"CRUD Product 1-{run_id}"), (p2_id, f"CRUD Product 2-{run_id}"), (p3_id, f"CRUD Product 3-{run_id}")):
            api_req(admin_url, "POST", "/api/v1/admin/products", {
                "id": pid,
                "name": pname,
                "default_codec": "mqtt_std",
                "description": "initial product desc",
            }, headers=admin_hdr, expected_statuses=200)

        api_req(admin_url, "PUT", f"/api/v1/admin/products/{p1_id}/properties", {
            "properties": [
                {"identifier": "Temp_C", "name": "Temperature", "data_type": "decimal", "unit": "°C", "access_mode": "rw"},
            ],
        }, headers=admin_hdr, expected_statuses=200)

        _, prod_upd = api_req(admin_url, "PUT", f"/api/v1/admin/products/{p1_id}", {
            "name": f"CRUD Product 1-Updated-{run_id}",
            "default_codec": "jt808",
            "description": "updated product desc",
        }, headers=admin_hdr, expected_statuses=200)
        assert prod_upd["name"] == f"CRUD Product 1-Updated-{run_id}"
        assert prod_upd["default_codec"] == "jt808"
        assert prod_upd["description"] == "updated product desc"
        assert [p["identifier"] for p in (prod_upd.get("properties") or [])] == ["Temp_C"], f"properties lost: {prod_upd}"
        assert (prod_upd.get("unit_dict") or {}).get("Temp_C") == "°C", f"unit_dict lost: {prod_upd}"

        # Validation & 404 checks
        api_req(admin_url, "PUT", f"/api/v1/admin/products/{p1_id}", {
            "name": "   ",
            "default_codec": "mqtt_std",
        }, headers=admin_hdr, expected_statuses=400)
        api_req(admin_url, "PUT", f"/api/v1/admin/products/nonexistent_{run_id}", {
            "name": "Missing",
        }, headers=admin_hdr, expected_statuses=404)

        # Protected built-in product delete -> 409
        api_req(admin_url, "DELETE", "/api/v1/admin/products/device_telemetry", headers=admin_hdr, expected_statuses=409)

        # Create group & 3 devices bound to p1
        api_req(admin_url, "POST", "/api/v1/admin/groups", {
            "id": grp_id,
            "name": f"CRUD Group-{run_id}",
            "description": "crud test group",
        }, headers=admin_hdr, expected_statuses=200)

        dev_secrets = {}
        for did in (d1_id, d2_id, d3_id):
            _, dr = api_req(admin_url, "POST", "/api/v1/admin/devices", {
                "id": did,
                "product_id": p1_id,
                "name": did,
                "protocol": "mqtt_std",
                "status": "active",
            }, headers=admin_hdr, expected_statuses=200)
            dev_secrets[did] = dr["device_secret"]

        # Product with bound devices -> 409
        api_req(admin_url, "DELETE", f"/api/v1/admin/products/{p1_id}", headers=admin_hdr, expected_statuses=409)

        # Batch delete all-failing -> 409
        _, bd_fail = api_req(admin_url, "POST", "/api/v1/admin/products/batch-delete", {
            "ids": ["device_telemetry", p1_id],
        }, headers=admin_hdr, expected_statuses=409)
        assert bd_fail["deleted_count"] == 0 and len(bd_fail["failed"]) == 2 and bd_fail.get("error")

        # Batch delete mixed (p2 succeeds, p1 & missing fail) -> 200
        _, bd_mix = api_req(admin_url, "POST", "/api/v1/admin/products/batch-delete", {
            "product_ids": [p2_id, p1_id, f"missing_prod_{run_id}"],
        }, headers=admin_hdr, expected_statuses=200)
        assert bd_mix["deleted"] == [p2_id] and bd_mix["deleted_count"] == 1 and len(bd_mix["failed"]) == 2
        log(f"CRUD-1 PASS: product edit/409 protection/mixed batch-delete verified ({p1_id}, {p2_id})")
        report["crud_1_products"] = {"edited": p1_id, "protected_409": True, "batch_deleted": bd_mix["deleted"]}

        # =====================================================================
        # CRUD-2: Device Edit, Live Runtime Preservation, Single & Batch Delete
        # =====================================================================
        log("=== CRUD-2: Device Edit, Cache/Shadow Eviction & Batch Delete ===")
        # Bring d1 online with reported shadow
        _, ing = api_req(http_url, "POST", "/api/v1/ingest", {
            "device_id": d1_id,
            "msg_id": f"crud-ing-{run_id}",
            "Temp_C": 26.8,
        }, headers={"X-Device-Secret": dev_secrets[d1_id]}, expected_statuses=200)
        assert ing["status"] in ("shadow_only", "routed", "legacy_persisted")

        # Edit d1 metadata/product/group/protocol while keeping online=true
        _, d1_upd = api_req(admin_url, "PUT", f"/api/v1/admin/devices/{d1_id}", {
            "name": f"Device 1-Edited-{run_id}",
            "product_id": p3_id,
            "group_id": grp_id,
            "protocol": "mqtt_std",
            "product_key": "pk-crud-v2",
            "status": "active",
        }, headers=admin_hdr, expected_statuses=200)
        d1_obj = d1_upd["device"]
        assert d1_obj["name"] == f"Device 1-Edited-{run_id}"
        assert d1_obj["product_id"] == p3_id
        assert d1_obj["group_id"] == grp_id
        assert d1_obj["product_key"] == "pk-crud-v2"

        _, dev_list = api_req(admin_url, "GET", f"/api/v1/admin/devices?product_id={p3_id}", headers=admin_hdr, expected_statuses=200)
        listed_d1 = next((d for d in (dev_list.get("items") or []) if d["id"] == d1_id), None)
        assert listed_d1 is not None and listed_d1["online"] is True, f"expected d1 online preserved after edit: {listed_d1}"

        # Disable d1 via edit -> online becomes False
        _, d1_dis = api_req(admin_url, "PUT", f"/api/v1/admin/devices/{d1_id}", {
            "status": "disabled",
        }, headers=admin_hdr, expected_statuses=200)
        assert d1_dis["device"]["status"] == "disabled" and d1_dis["device"]["online"] is False

        # Validation & 404 checks on device edit
        api_req(admin_url, "PUT", f"/api/v1/admin/devices/{d1_id}", {
            "product_id": f"missing_prod_{run_id}",
        }, headers=admin_hdr, expected_statuses=400)
        api_req(admin_url, "PUT", f"/api/v1/admin/devices/missing-dev-{run_id}", {
            "name": "none",
        }, headers=admin_hdr, expected_statuses=404)

        # Bind a sink & device-scoped route to d1 to verify cascade route deletion
        api_req(admin_url, "POST", "/api/v1/admin/sinks", {
            "id": dev_sink_id,
            "name": f"CRUD-Dev-Sink-{run_id}",
            "type": "webhook",
            "enabled": True,
            "config": {"url": "http://10.255.255.1:1/noop"},
        }, headers=admin_hdr, expected_statuses=200)
        api_req(admin_url, "POST", "/api/v1/admin/routes", {
            "id": dev_route_id,
            "name": f"CRUD-Dev-Route-{run_id}",
            "device_id": d1_id,
            "sink_id": dev_sink_id,
            "enabled": True,
            "priority": 50,
        }, headers=admin_hdr, expected_statuses=200)

        # Delete single device d1 -> removes route & evicts shadow/cache
        _, d1_del = api_req(admin_url, "DELETE", f"/api/v1/admin/devices/{d1_id}", headers=admin_hdr, expected_statuses=200)
        assert d1_del["deleted"] == d1_id and d1_del["deleted_routes"] == 1
        api_req(admin_url, "GET", f"/api/v1/admin/devices/{d1_id}/shadow", headers=admin_hdr, expected_statuses=404)
        api_req(admin_url, "DELETE", f"/api/v1/admin/devices/{d1_id}", headers=admin_hdr, expected_statuses=404)

        # Batch delete d2, d3 + non-existent device
        _, dev_bd = api_req(admin_url, "POST", "/api/v1/admin/devices/batch-delete", {
            "device_ids": [d2_id, d3_id, f"missing-dev-{run_id}"],
        }, headers=admin_hdr, expected_statuses=200)
        assert dev_bd["deleted_count"] == 2 and sorted(dev_bd["deleted"]) == sorted([d2_id, d3_id])
        assert len(dev_bd["failed"]) == 1

        # All-missing batch delete -> 404
        api_req(admin_url, "POST", "/api/v1/admin/devices/batch-delete", {
            "ids": [f"missing-dev-{run_id}"],
        }, headers=admin_hdr, expected_statuses=404)

        # Now p1 and p3 have 0 devices -> single delete succeeds
        api_req(admin_url, "DELETE", f"/api/v1/admin/products/{p1_id}", headers=admin_hdr, expected_statuses=200)
        api_req(admin_url, "DELETE", f"/api/v1/admin/products/{p3_id}", headers=admin_hdr, expected_statuses=200)
        log("CRUD-2 PASS: device edit/online preservation/eviction/batch-delete & post-unbind product delete verified")
        report["crud_2_devices"] = {
            "edited": d1_id,
            "single_deleted_routes": d1_del["deleted_routes"],
            "batch_deleted": dev_bd["deleted"],
        }

        # =====================================================================
        # CRUD-3: Sink Edit, Masked Secret test-raw, Forwarding Rule Edit & Batch Delete
        # =====================================================================
        log("=== CRUD-3: Sink Edit, Masked Secret Preservation & Forwarding Rule Edit/Batch Delete ===")
        pg_cfg = {
            "host": "postgres",
            "port": 5432,
            "database": env.get("PG_DB", "iot_hub"),
            "user": env.get("PG_USER", "iothub"),
            "password": env.get("PG_PASSWORD", ""),
            "sslmode": "disable",
            "schema": "public",
            "field_mappings": [
                {"target_column": "device_id", "source": "$device_id"},
            ],
        }
        _, fr_created = api_req(admin_url, "POST", "/api/v1/admin/forwarding-rules", {
            "id": rule1_id,
            "name": f"CRUD Forwarding Rule 1-{run_id}",
            "product_id": "*",
            "enabled": True,
            "priority": 100,
            "new_sink": {
                "id": pg_sink_id,
                "name": f"CRUD-PG-Sink-{run_id}",
                "type": "pg_external",
                "enabled": True,
                "max_backlog_count": 10000,
                "ttl_seconds": 3600,
                "overflow_policy": "dead_letter",
                "config": pg_cfg,
            },
        }, headers=admin_hdr, expected_statuses=200)
        assert fr_created["sink"]["config"].get("password") == "***", f"expected masked password in response: {fr_created}"

        # test-raw with sink_id & masked "***" password must preserve real secret and pass Ping
        masked_cfg = dict(pg_cfg)
        masked_cfg["password"] = "***"
        _, tr_resp = api_req(admin_url, "POST", "/api/v1/admin/sinks/test-raw", {
            "sink_id": pg_sink_id,
            "type": "pg_external",
            "config": masked_cfg,
        }, headers=admin_hdr, expected_statuses=200)
        assert tr_resp.get("ok") is True

        # Edit sink directly via PUT /api/v1/admin/sinks/{id} with masked "***" password
        _, sk_upd = api_req(admin_url, "PUT", f"/api/v1/admin/sinks/{pg_sink_id}", {
            "name": f"CRUD-PG-Sink-Updated-{run_id}",
            "type": "pg_external",
            "enabled": True,
            "max_backlog_count": 20000,
            "ttl_seconds": 7200,
            "overflow_policy": "dead_letter",
            "config": masked_cfg,
        }, headers=admin_hdr, expected_statuses=200)
        assert sk_upd["name"] == f"CRUD-PG-Sink-Updated-{run_id}"
        assert sk_upd["config"].get("password") == "***"
        api_req(admin_url, "POST", f"/api/v1/admin/sinks/{pg_sink_id}/test", headers=admin_hdr, expected_statuses=200)

        # Edit forwarding rule via PUT /api/v1/admin/forwarding-rules/{id} with update_sink + masked secret
        _, fr_upd = api_req(admin_url, "PUT", f"/api/v1/admin/forwarding-rules/{rule1_id}", {
            "name": f"CRUD Forwarding Rule 1-Edited-{run_id}",
            "product_id": "device_telemetry",
            "group_id": "",
            "device_id": "",
            "protocol": "mqtt_std",
            "enabled": False,
            "priority": 55,
            "update_sink": {
                "id": pg_sink_id,
                "name": f"CRUD-PG-Sink-RuleEdit-{run_id}",
                "type": "pg_external",
                "config": masked_cfg,
            },
        }, headers=admin_hdr, expected_statuses=200)
        assert fr_upd["rule"]["name"] == f"CRUD Forwarding Rule 1-Edited-{run_id}"
        assert fr_upd["rule"]["enabled"] is False
        assert fr_upd["rule"]["priority"] == 55
        assert fr_upd["sink"]["name"] == f"CRUD-PG-Sink-RuleEdit-{run_id}"
        assert fr_upd["sink"]["config"].get("password") == "***"
        api_req(admin_url, "POST", f"/api/v1/admin/sinks/{pg_sink_id}/test", headers=admin_hdr, expected_statuses=200)

        # Edit route directly via PUT /api/v1/admin/routes/{id} (keeping sink_id when omitted)
        _, rt_upd = api_req(admin_url, "PUT", f"/api/v1/admin/routes/{rule1_id}", {
            "name": f"CRUD Direct Edit Route-{run_id}",
            "product_id": "*",
            "enabled": True,
        }, headers=admin_hdr, expected_statuses=200)
        assert rt_upd["name"] == f"CRUD Direct Edit Route-{run_id}"
        assert rt_upd["sink_id"] == pg_sink_id
        assert rt_upd["priority"] == 55

        # Create second route & batch delete both + missing
        api_req(admin_url, "POST", "/api/v1/admin/routes", {
            "id": rule2_id,
            "name": f"CRUD Forwarding Rule 2-{run_id}",
            "product_id": "device_telemetry",
            "sink_id": pg_sink_id,
            "enabled": True,
            "priority": 90,
        }, headers=admin_hdr, expected_statuses=200)

        _, rt_bd = api_req(admin_url, "POST", "/api/v1/admin/routes/batch-delete", {
            "ids": [rule1_id, rule2_id, f"missing-rule-{run_id}"],
        }, headers=admin_hdr, expected_statuses=200)
        assert rt_bd["deleted_count"] == 2 and sorted(rt_bd["deleted"]) == sorted([rule1_id, rule2_id])
        assert len(rt_bd["failed"]) == 1
        assert pg_sink_id in (rt_bd.get("cleaned_sinks") or []), f"expected orphan {pg_sink_id} auto-cleaned in BatchDeleteRoutes, got {rt_bd}"

        api_req(admin_url, "POST", "/api/v1/admin/routes/batch-delete", {
            "route_ids": [f"missing-rule-{run_id}"],
        }, headers=admin_hdr, expected_statuses=404)

        log("CRUD-3 PASS: masked secret test-raw/edit, forwarding-rule edit, route edit & batch-delete verified")
        report["crud_3_forwarding"] = {
            "sink_id": pg_sink_id,
            "masked_test_raw_ok": True,
            "routes_batch_deleted": rt_bd["deleted"],
        }

        # =====================================================================
        # CRUD-4: Protocol Auto-Follow Product & Repeatable Onboarding Guide
        # =====================================================================
        log("=== CRUD-4: Protocol Auto-Follow Product & Repeatable Onboarding Guide ===")
        api_req(admin_url, "POST", "/api/v1/admin/products", {
            "id": p4_tcp_id,
            "name": f"CRUD-TCP Product-{run_id}",
            "default_codec": "tcp_client",
            "description": "tcp protocol follow test",
        }, headers=admin_hdr, expected_statuses=200)
        api_req(admin_url, "PUT", f"/api/v1/admin/products/{p4_tcp_id}/properties", {
            "properties": [
                {"identifier": "voltage", "name": "Voltage", "data_type": "decimal", "unit": "V", "access_mode": "r"},
                {"identifier": "alarm_flag", "name": "Alarm", "data_type": "bool", "access_mode": "r"},
            ],
        }, headers=admin_hdr, expected_statuses=200)
        api_req(admin_url, "POST", "/api/v1/admin/products", {
            "id": p4_mqtt_id,
            "name": f"CRUD-MQTT Product-{run_id}",
            "default_codec": "mqtt_std",
            "description": "mqtt protocol follow test",
        }, headers=admin_hdr, expected_statuses=200)

        # Register device without passing protocol -> inherits product default_codec (tcp_client)
        _, d4_create = api_req(admin_url, "POST", "/api/v1/admin/devices", {
            "id": d4_id,
            "product_id": p4_tcp_id,
            "name": f"Protocol Follow Device-{run_id}",
            "status": "active",
        }, headers=admin_hdr, expected_statuses=200)
        assert d4_create["device"]["protocol"] == "tcp_client", f"expected tcp_client, got: {d4_create}"
        d4_secret = d4_create["device_secret"]
        assert d4_secret, "expected device_secret on creation"

        expected_reg_hex = f"REG:{d4_id}:{d4_secret}".encode("utf-8").hex().upper()
        for attempt in range(2):
            _, guide = api_req(admin_url, "GET", f"/api/v1/admin/devices/{d4_id}/onboarding-guide", headers=admin_hdr, expected_statuses=200)
            assert guide["device_secret"] == d4_secret, f"attempt {attempt} secret mismatch"
            assert guide["protocol"] == "tcp_client", f"attempt {attempt} protocol mismatch: {guide}"
            assert guide["device"]["protocol"] == "tcp_client"
            assert guide["derived"]["tcp_reg_hex"] == expected_reg_hex, f"unexpected tcp_reg_hex: {guide['derived']}"
            assert guide["sample_fields"] == {"voltage": 25.6, "alarm_flag": True}, f"unexpected sample_fields: {guide['sample_fields']}"

        # Update product default_codec to huaweicloud -> child device syncs automatically
        api_req(admin_url, "PUT", f"/api/v1/admin/products/{p4_tcp_id}", {
            "name": f"CRUD-TCP Product-HuaweiCloud-{run_id}",
            "default_codec": "huaweicloud",
            "description": "synced to huaweicloud",
        }, headers=admin_hdr, expected_statuses=200)
        _, d4_list = api_req(admin_url, "GET", f"/api/v1/admin/devices?product_id={p4_tcp_id}", headers=admin_hdr, expected_statuses=200)
        d4_listed = next((d for d in (d4_list.get("items") or []) if d["id"] == d4_id), None)
        assert d4_listed is not None and d4_listed["protocol"] == "huaweicloud", f"child device protocol not synced: {d4_listed}"

        _, guide_hw = api_req(admin_url, "GET", f"/api/v1/admin/devices/{d4_id}/onboarding-guide", headers=admin_hdr, expected_statuses=200)
        assert guide_hw["protocol"] == "huaweicloud" and guide_hw["device_secret"] == d4_secret

        # Update device product_id only (omit protocol) -> syncs to new product default_codec (mqtt_std)
        _, d4_moved = api_req(admin_url, "PUT", f"/api/v1/admin/devices/{d4_id}", {
            "product_id": p4_mqtt_id,
        }, headers=admin_hdr, expected_statuses=200)
        assert d4_moved["device"]["product_id"] == p4_mqtt_id
        assert d4_moved["device"]["protocol"] == "mqtt_std", f"expected mqtt_std after move: {d4_moved}"

        _, guide_mqtt = api_req(admin_url, "GET", f"/api/v1/admin/devices/{d4_id}/onboarding-guide", headers=admin_hdr, expected_statuses=200)
        assert guide_mqtt["protocol"] == "mqtt_std" and guide_mqtt["device_secret"] == d4_secret

        log("CRUD-4 PASS: protocol auto-follow product/device & repeatable onboarding-guide verified")
        report["crud_4_protocol_sync"] = {
            "device_id": d4_id,
            "initial_protocol": "tcp_client",
            "product_synced_protocol": "huaweicloud",
            "rebound_protocol": "mqtt_std",
            "onboarding_guide_repeatable": True,
        }

    finally:
        log("Cleaning up CRUD test data...")
        for rid in (dev_route_id, rule1_id, rule2_id):
            try:
                api_req(admin_url, "DELETE", f"/api/v1/admin/routes/{rid}", headers=admin_hdr, expected_statuses=(200, 404))
            except Exception as e:
                log(f"warn cleanup route {rid}: {e}")
        for sid in (dev_sink_id, pg_sink_id):
            try:
                api_req(admin_url, "DELETE", f"/api/v1/admin/sinks/{sid}?force=true", headers=admin_hdr, expected_statuses=(200, 404))
            except Exception as e:
                log(f"warn cleanup sink {sid}: {e}")
        for did in (d1_id, d2_id, d3_id, d4_id):
            try:
                api_req(admin_url, "DELETE", f"/api/v1/admin/devices/{did}", headers=admin_hdr, expected_statuses=(200, 404))
            except Exception as e:
                log(f"warn cleanup device {did}: {e}")
        try:
            api_req(admin_url, "DELETE", f"/api/v1/admin/groups/{grp_id}", headers=admin_hdr, expected_statuses=(200, 404))
        except Exception as e:
            log(f"warn cleanup group {grp_id}: {e}")
        for pid in (p1_id, p2_id, p3_id, p4_tcp_id, p4_mqtt_id):
            try:
                api_req(admin_url, "DELETE", f"/api/v1/admin/products/{pid}", headers=admin_hdr, expected_statuses=(200, 404, 409))
            except Exception as e:
                log(f"warn cleanup product {pid}: {e}")

        pg_exec(env, f"DELETE FROM sys_outbox WHERE device_id IN ('{d1_id}','{d2_id}','{d3_id}','{d4_id}') OR sink_id IN ('{dev_sink_id}','{pg_sink_id}');", check=False)
        pg_exec(env, f"DELETE FROM sys_devices WHERE id IN ('{d1_id}','{d2_id}','{d3_id}','{d4_id}');", check=False)
        pg_exec(env, f"DELETE FROM sys_products WHERE id IN ('{p1_id}','{p2_id}','{p3_id}','{p4_tcp_id}','{p4_mqtt_id}');", check=False)
        run_cmd(["docker", "kill", "-s", "HUP", "iot-hub"], check=False)
        time.sleep(0.8)
        wait_until(
            "iot-hub healthy after cleanup",
            lambda: api_req(admin_url, "GET", "/api/v1/healthz", expected_statuses=(200, 503))[0] == 200,
            timeout=20,
        )

    containers_end = verify_two_healthy_containers()
    report["containers"] = containers_end
    report["status"] = "ALL_PASS"
    print("\n=== V2 CRUD ACCEPTANCE REPORT JSON ===")
    print(json.dumps(report, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
