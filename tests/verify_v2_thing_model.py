#!/usr/bin/env python3
"""
IoT-Hub v2.2.0 Product Thing Model, Auto-Extraction & 1-to-1 Relational DB Mapping E2E Test

Covers TM-1, TM-2, TM-3, and TM-4 against live iot-hub:v2.2.0.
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
DEPLOY_DIR = os.environ.get(
    "IOT_DEPLOY_DIR",
    os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "deploy")),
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


def pg_exec(env, sql, check=True):
    cmd = [
        "docker", "exec", "-i",
        "-e", f"PGPASSWORD={env.get('PG_PASSWORD', '')}",
        "iot-hub-postgres",
        "psql", "-U", env.get("PG_USER", "iothub"), "-d", env.get("PG_DB", "iot_hub"),
        "-t", "-A", "-v", "ON_ERROR_STOP=1", "-c", sql,
    ]
    return run_cmd(cmd, check=check, timeout=30)


def mysql_exec(env, sql, check=True):
    pw = env.get("VERIFY_MYSQL_PASSWORD", "verify_mysql_pass")
    cmd = [
        "docker", "exec", "-i",
        "-e", f"MYSQL_PWD={pw}",
        "iot-verify-mysql-legacy",
        "mysql", "-h", "127.0.0.1", "-N", "-B", "-uroot", "iot_data", "-e", sql,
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


def verify_two_healthy_containers():
    _, out, _ = run_cmd(["docker", "ps", "--filter", "name=^iot-hub", "--format", "{{.Names}}|{{.Image}}|{{.Status}}"])
    lines = [ln.strip() for ln in out.splitlines() if ln.strip()]
    names = sorted(ln.split("|", 1)[0] for ln in lines)
    assert names == ["iot-hub", "iot-hub-postgres"], f"expected ONLY 2 containers, got: {lines}"
    for ln in lines:
        assert "(healthy)" in ln, f"container not healthy: {ln}"
    return lines


def main():
    parser = argparse.ArgumentParser(description="IoT-Hub v2.2.0 Thing Model & Relational Field Mapping E2E Test")
    parser.add_argument("--env-file", default=DEFAULT_ENV_FILE)
    parser.add_argument("--host", default="127.0.0.1")
    args = parser.parse_args()

    env = load_env(args.env_file)
    host = args.host
    admin_url = f"http://{host}:8088"
    http_url = f"http://{host}:8090"
    admin_hdr = {"Authorization": f"Bearer {env['IOT_ADMIN_API_TOKEN']}"}
    verify_compose = os.path.join(os.path.dirname(os.path.abspath(args.env_file)), "docker-compose.verify.yml")
    run_id = str(int(time.time()))

    prod_id = None
    table_name = None
    dev_id = f"tm-dev-{run_id}"
    sink_id = f"tm-mysql-{run_id}"
    rule_id = f"tm-rule-{run_id}"
    report = {"status": "RUNNING", "version": "v2.2.0", "host": host}

    try:
        # 1. Start transient mysql-legacy from docker-compose.verify.yml
        log("Starting transient mysql-legacy container...")
        run_cmd(["docker", "compose", "-p", "iothub-verify", "-f", verify_compose, "--env-file", args.env_file, "up", "-d", "mysql-legacy"], timeout=120)
        wait_until("mysql-legacy TCP + schema ready", lambda: mysql_exec(env, "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='iot_data' AND table_name='dtu_temperature';", check=False)[1] == "1", timeout=90, interval=1.5)
        log("mysql-legacy ready.")

        # =====================================================================
        # TM-1: Pure Business Thing Model Management & Zero DDL
        # =====================================================================
        log("=== TM-1: Pure Business Thing Model Management & Zero DDL ===")
        _, prod = api_req(admin_url, "POST", "/api/v1/admin/products", {
            "name": f"Thing Model Test Collector-{run_id}",
            "default_codec": "mqtt_std",
        }, headers=admin_hdr, expected_statuses=200)
        prod_id = prod["id"]
        table_name = prod["table_name"]

        _, tbl_null_1, _ = pg_exec(env, f"SELECT to_regclass('{table_name}') IS NULL;")
        assert tbl_null_1 == "t", f"expected no PG table {table_name} on product creation"

        props_payload = [
            {"identifier": "Dev_Temperature", "name": "Device Temperature", "data_type": "decimal", "unit": "°C", "access_mode": "rw"},
            {"identifier": "A_current", "name": "Phase A Current", "data_type": "decimal", "unit": "A", "access_mode": "rw"},
            {"identifier": "A_Voltage", "name": "Phase A Voltage", "data_type": "decimal", "unit": "V", "access_mode": "rw"},
            {"identifier": "Power", "name": "Active Power", "data_type": "decimal", "unit": "W", "access_mode": "rw"},
        ]
        _, prod_upd = api_req(admin_url, "PUT", f"/api/v1/admin/products/{prod_id}/properties", {
            "properties": props_payload,
        }, headers=admin_hdr, expected_statuses=200)
        saved_ids = [p["identifier"] for p in (prod_upd.get("properties") or [])]
        assert saved_ids == ["Dev_Temperature", "A_current", "A_Voltage", "Power"], f"unexpected saved properties: {saved_ids}"

        _, tbl_null_2, _ = pg_exec(env, f"SELECT to_regclass('{table_name}') IS NULL;")
        assert tbl_null_2 == "t", f"expected PG table {table_name} still NULL after saving Thing Model properties"
        log(f"TM-1 PASS: product={prod_id}, properties={saved_ids}, zero DDL verified")
        report["tm_1_thing_model_zero_ddl"] = {"product_id": prod_id, "properties": saved_ids, "table_null": True}

        # =====================================================================
        # TM-2: Device Telemetry Report + Auto-Extraction of Unmodeled Fields
        # =====================================================================
        log("=== TM-2: Device Report + Observed Unmodeled Property Auto-Extraction ===")
        _, dev_resp = api_req(admin_url, "POST", "/api/v1/admin/devices", {
            "id": dev_id,
            "product_id": prod_id,
            "name": dev_id,
            "protocol": "mqtt_std",
            "status": "active",
        }, headers=admin_hdr, expected_statuses=200)
        dev_secret = dev_resp["device_secret"]

        _, ing1 = api_req(http_url, "POST", "/api/v1/ingest", {
            "device_id": dev_id,
            "msg_id": f"tm-obs-{run_id}",
            "Dev_Temperature": 28.5,
            "A_current": 3.2,
            "Extra_RPM": 1450,
        }, headers={"X-Device-Secret": dev_secret}, expected_statuses=200)
        assert ing1["status"] == "shadow_only"

        _, sh_resp = api_req(admin_url, "GET", f"/api/v1/admin/devices/{dev_id}/shadow", headers=admin_hdr, expected_statuses=200)
        rep = sh_resp.get("shadow_reported") or {}
        assert rep.get("Dev_Temperature") == 28.5 and rep.get("A_current") == 3.2 and float(rep.get("Extra_RPM")) == 1450, f"unexpected shadow_reported: {rep}"

        _, obs_resp = api_req(admin_url, "GET", f"/api/v1/admin/products/{prod_id}/observed-properties", headers=admin_hdr, expected_statuses=200)
        obs_items = obs_resp.get("items") or []
        obs_map = {it["identifier"]: it for it in obs_items}
        assert "Extra_RPM" in obs_map, f"expected Extra_RPM in observed-properties, got {obs_items}"
        assert obs_map["Extra_RPM"]["inferred_type"] == "int", f"expected Extra_RPM inferred as int, got {obs_map['Extra_RPM']}"
        assert "Dev_Temperature" not in obs_map and "A_current" not in obs_map, f"modeled properties should not appear in observed-properties: {obs_items}"
        log(f"TM-2 PASS: shadow_reported={sorted(rep.keys())}, observed-properties={[it['identifier'] + ':' + it['inferred_type'] for it in obs_items]}")
        report["tm_2_auto_extract"] = {"shadow_keys": sorted(rep.keys()), "observed": obs_items}

        # =====================================================================
        # TM-3: MySQL Schema Inspection + 1-to-1 Field Mapping Persistence
        # =====================================================================
        log("=== TM-3: MySQL Schema Inspection + 1-to-1 Field Mapping ===")
        mysql_pw = env.get("VERIFY_MYSQL_PASSWORD", "verify_mysql_pass")
        mysql_base_cfg = {
            "host": "iot-verify-mysql-legacy",
            "port": 3306,
            "user": "root",
            "password": mysql_pw,
            "database": "iot_data",
            "time_column": "ts",
            "time_precision": "ms",
            "timezone": "Asia/Shanghai",
            "auto_create_table": False,
        }

        _, tbls_resp = api_req(admin_url, "POST", "/api/v1/admin/sinks/inspect-schema", {
            "type": "mysql_compat",
            "config": mysql_base_cfg,
            "table": "",
        }, headers=admin_hdr, expected_statuses=200)
        tables = tbls_resp.get("tables") or []
        assert "dtu_temperature" in tables and "sensor_env" in tables, f"unexpected mysql tables: {tables}"

        _, cols_resp = api_req(admin_url, "POST", "/api/v1/admin/sinks/inspect-schema", {
            "type": "mysql_compat",
            "config": mysql_base_cfg,
            "table": "dtu_temperature",
        }, headers=admin_hdr, expected_statuses=200)
        cols = cols_resp.get("columns") or []
        col_by_name = {c["name"]: c for c in cols}
        for req_col in ("id", "ts", "device_id", "temp", "current", "voltage"):
            assert req_col in col_by_name, f"missing column {req_col} in inspect-schema result: {cols}"
        assert col_by_name["id"]["auto_increment"] is True

        field_mappings = [
            {"target_column": "device_id", "source": "$device_id"},
            {"target_column": "ts", "source": "$device_ts"},
            {"target_column": "protocol", "source": "$protocol"},
            {"target_column": "dedup_key", "source": "$dedup_key"},
            {"target_column": "temp", "source": "Dev_Temperature"},
            {"target_column": "current", "source": "A_current"},
            {"target_column": "voltage", "source": "A_Voltage"},
        ]
        mysql_sink_cfg = dict(mysql_base_cfg)
        mysql_sink_cfg["table_mapping"] = {prod_id: "dtu_temperature", "*": "dtu_temperature"}
        mysql_sink_cfg["dedup_column"] = "dedup_key"
        mysql_sink_cfg["field_mappings"] = field_mappings

        api_req(admin_url, "POST", "/api/v1/admin/forwarding-rules", {
            "id": rule_id,
            "name": f"TM MySQL 1-to-1 Rule {run_id}",
            "product_id": prod_id,
            "enabled": True,
            "new_sink": {
                "id": sink_id,
                "name": f"TM MySQL {run_id}",
                "type": "mysql_compat",
                "enabled": True,
                "max_backlog_count": 10000,
                "ttl_seconds": 3600,
                "overflow_policy": "dead_letter",
                "config": mysql_sink_cfg,
            },
        }, headers=admin_hdr, expected_statuses=200)

        ev_ts_utc = "2026-12-08T06:30:00.250Z"  # +08:00 -> 2026-12-08 14:30:00.250
        _, ing2 = api_req(http_url, "POST", "/api/v1/ingest", {
            "device_id": dev_id,
            "msg_id": f"tm-map-{run_id}",
            "ts": ev_ts_utc,
            "Dev_Temperature": 31.4,
            "A_current": 4.5,
            "A_Voltage": 221.0,
        }, headers={"X-Device-Secret": dev_secret}, expected_statuses=200)
        assert ing2["status"] == "routed" and ing2["outbox_queued"] == 1

        wait_until("MySQL 1-to-1 mapped outbox delivered", lambda: (
            int(pg_exec(env, f"SELECT count(*) FROM sys_outbox WHERE sink_id='{sink_id}' AND status='delivered';")[1]) == 1
        ), timeout=20, interval=0.3)

        _, my_row, _ = mysql_exec(env, f"SELECT device_id, DATE_FORMAT(ts, '%Y-%m-%d %H:%i:%s.%f'), temp, current, voltage FROM dtu_temperature WHERE device_id='{dev_id}';")
        parts = my_row.split("\t")
        assert len(parts) == 5, f"unexpected MySQL row: {my_row!r}"
        assert parts[0] == dev_id
        assert parts[1].startswith("2026-12-08 14:30:00.250"), f"unexpected +08:00 ts: {parts[1]}"
        assert abs(float(parts[2]) - 31.4) < 1e-6 and abs(float(parts[3]) - 4.5) < 1e-6 and abs(float(parts[4]) - 221.0) < 1e-6, f"mapped values mismatch: {parts}"
        log(f"TM-3 PASS: MySQL inspected ({len(tables)} tables, {len(cols)} cols) & mapped row verified: {my_row}")
        report["tm_3_mysql_mapping"] = {
            "inspected_tables_count": len(tables),
            "dtu_temperature_cols": [c["name"] for c in cols],
            "mysql_row": {"device_id": parts[0], "ts": parts[1], "temp": float(parts[2]), "current": float(parts[3]), "voltage": float(parts[4])},
        }

        # =====================================================================
        # TM-4: External PostgreSQL (pg_external) Schema Inspection
        # =====================================================================
        log("=== TM-4: External PostgreSQL (pg_external) Schema Inspection ===")
        pg_ext_cfg = {
            "host": "postgres",
            "port": 5432,
            "database": env.get("PG_DB", "iot_hub"),
            "user": env.get("PG_USER", "iothub"),
            "password": env.get("PG_PASSWORD", ""),
            "sslmode": "disable",
            "schema": "public",
        }
        _, pg_tbls = api_req(admin_url, "POST", "/api/v1/admin/sinks/inspect-schema", {
            "type": "pg_external",
            "config": pg_ext_cfg,
            "table": "",
        }, headers=admin_hdr, expected_statuses=200)
        assert "sys_products" in (pg_tbls.get("tables") or []), f"sys_products missing from pg_external tables: {pg_tbls}"

        _, pg_cols = api_req(admin_url, "POST", "/api/v1/admin/sinks/inspect-schema", {
            "type": "pg_external",
            "config": pg_ext_cfg,
            "table": "sys_products",
        }, headers=admin_hdr, expected_statuses=200)
        pg_col_names = [c["name"] for c in (pg_cols.get("columns") or [])]
        assert "id" in pg_col_names and "name" in pg_col_names and "properties" in pg_col_names, f"missing sys_products cols: {pg_col_names}"
        log(f"TM-4 PASS: pg_external inspected {len(pg_tbls['tables'])} tables and sys_products ({len(pg_col_names)} cols)")
        report["tm_4_pg_external_inspect"] = {"tables_count": len(pg_tbls["tables"]), "sys_products_cols": pg_col_names}

    finally:
        log("Cleaning up Thing Model test data and transient containers...")
        try:
            api_req(admin_url, "DELETE", f"/api/v1/admin/routes/{rule_id}", headers=admin_hdr, expected_statuses=(200, 404))
            api_req(admin_url, "DELETE", f"/api/v1/admin/sinks/{sink_id}", headers=admin_hdr, expected_statuses=(200, 404))
        except Exception as e:
            log(f"warn cleanup route/sink: {e}")

        pg_exec(env, f"DELETE FROM sys_outbox WHERE device_id='{dev_id}' OR sink_id='{sink_id}';", check=False)
        pg_exec(env, f"DELETE FROM sys_devices WHERE id='{dev_id}';", check=False)
        if prod_id:
            pg_exec(env, f"DELETE FROM sys_products WHERE id='{prod_id}';", check=False)
        run_cmd(["docker", "kill", "-s", "HUP", "iot-hub"], check=False)
        run_cmd(["docker", "compose", "-p", "iothub-verify", "-f", verify_compose, "--env-file", args.env_file, "down"], check=False, timeout=60)
        time.sleep(1.0)
        wait_until("iot-hub healthy after cleanup", lambda: api_req(admin_url, "GET", "/api/v1/healthz", expected_statuses=(200, 503))[0] == 200, timeout=20)

    containers_end = verify_two_healthy_containers()
    report["containers"] = containers_end
    report["status"] = "ALL_PASS"
    print("\n=== V2 THING MODEL ACCEPTANCE REPORT JSON ===")
    print(json.dumps(report, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
