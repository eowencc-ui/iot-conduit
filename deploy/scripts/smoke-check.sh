#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEPLOY_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
ENV_FILE="${ENV_FILE:-${DEPLOY_DIR}/.env}"
PG_CONTAINER_SET="${PG_CONTAINER+true}"
PG_CONTAINER="${PG_CONTAINER:-iot-hub-postgres}"
HUB_CONTAINER="${IOT_HUB_CONTAINER:-iot-hub}"
ADMIN_PORT_PRESET="${ADMIN_PORT:-}"

if [[ -f "${ENV_FILE}" ]]; then
  if grep -q $'\r' "${ENV_FILE}" 2>/dev/null; then
    echo "[smoke-check] ERROR: ${ENV_FILE} contains CRLF line endings; run sed -i 's/\\r\$//' ${ENV_FILE}" >&2
    exit 1
  fi
  set -a
  # shellcheck disable=SC1090
  source "${ENV_FILE}"
  set +a
  HUB_CONTAINER="${IOT_HUB_CONTAINER:-${HUB_CONTAINER}}"
fi

PG_USER="${PG_USER:-iothub}"
PG_DB="${PG_DB:-iot_hub}"
READER_USER="${IOT_READONLY_PG_USER:-iot_reader}"
READER_PASS="${IOT_READONLY_PG_PASSWORD:-}"

if [[ -z "${PG_CONTAINER_SET}" ]]; then
  if [[ "${IOT_PG_DSN:-}" == *"@timescaledb:"* ]]; then
    PG_CONTAINER="${TSDB_CONTAINER:-iot-hub-timescaledb}"
  elif ! docker inspect -f '{{.State.Running}}' "${PG_CONTAINER}" 2>/dev/null | grep -qx 'true'; then
    if docker inspect -f '{{.State.Running}}' "iot-hub-timescaledb" 2>/dev/null | grep -qx 'true'; then
      PG_CONTAINER="iot-hub-timescaledb"
    fi
  fi
fi

resolve_admin_port() {
  if [[ -n "${ADMIN_PORT_PRESET}" ]]; then
    printf '%s' "${ADMIN_PORT_PRESET}"
    return 0
  fi
  local dport
  dport="$(docker port "${HUB_CONTAINER}" 8088/tcp 2>/dev/null | head -n 1 || true)"
  if [[ -n "${dport}" ]]; then
    printf '%s' "${dport##*:}"
    return 0
  fi
  if [[ -n "${NGINX_ADMIN_BIND:-}" ]]; then
    printf '%s' "${NGINX_ADMIN_BIND##*:}"
    return 0
  fi
  if [[ -n "${IOT_HUB_1_ADMIN_BIND:-}" ]]; then
    printf '%s' "${IOT_HUB_1_ADMIN_BIND##*:}"
    return 0
  fi
  if [[ -n "${ADMIN_PORT_BIND:-}" ]]; then
    printf '%s' "${ADMIN_PORT_BIND##*:}"
    return 0
  fi
  printf '8088'
}

echo "[smoke-check] 1. Checking running containers (${HUB_CONTAINER}, ${PG_CONTAINER})..."
for c in "${HUB_CONTAINER}" "${PG_CONTAINER}"; do
  running="$(docker inspect -f '{{.State.Running}}' "${c}" 2>/dev/null || true)"
  if [[ "${running}" != "true" ]]; then
    echo "[smoke-check] ERROR: Container '${c}' is not running." >&2
    exit 1
  fi
  health="$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' "${c}" 2>/dev/null || true)"
  if [[ "${health}" != "healthy" && "${health}" != "none" ]]; then
    echo "[smoke-check] ERROR: Container '${c}' health status is '${health}'." >&2
    exit 1
  fi
done

echo "[smoke-check] 2. Checking /app/iot-hub --healthcheck..."
docker exec "${HUB_CONTAINER}" /app/iot-hub --healthcheck >/dev/null

ADMIN_PORT="$(resolve_admin_port)"
echo "[smoke-check] 3. Checking HTTP /api/v1/healthz on 127.0.0.1:${ADMIN_PORT}..."
if command -v curl >/dev/null 2>&1; then
  HEALTH_BODY="$(curl -fsS "http://127.0.0.1:${ADMIN_PORT}/api/v1/healthz")"
  echo "[smoke-check]    /api/v1/healthz -> ${HEALTH_BODY}"
  if [[ -n "${IOT_ADMIN_API_TOKEN:-}" ]]; then
    OV_BODY="$(curl -fsS -H "Authorization: Bearer ${IOT_ADMIN_API_TOKEN}" "http://127.0.0.1:${ADMIN_PORT}/api/v1/admin/overview")"
    if ! printf '%s' "${OV_BODY}" | grep -q '"db_ok":true'; then
      echo "[smoke-check] ERROR: /api/v1/admin/overview did not report db_ok=true." >&2
      exit 1
    fi
    echo "[smoke-check]    /api/v1/admin/overview -> db_ok=true"
  fi
elif command -v wget >/dev/null 2>&1; then
  HEALTH_BODY="$(wget -qO- "http://127.0.0.1:${ADMIN_PORT}/api/v1/healthz")"
  echo "[smoke-check]    /api/v1/healthz -> ${HEALTH_BODY}"
else
  echo "[smoke-check]    (curl/wget not found on host; relying on in-container --healthcheck)"
fi

echo "[smoke-check] 4. Checking PostgreSQL migrations & least-privilege '${READER_USER}'..."
docker exec -e "PGPASSWORD=${PG_PASSWORD:-}" "${PG_CONTAINER}" \
  pg_isready -U "${PG_USER}" -d "${PG_DB}" >/dev/null

MIG_COUNT="$(docker exec -e "PGPASSWORD=${PG_PASSWORD:-}" "${PG_CONTAINER}" \
  psql -U "${PG_USER}" -d "${PG_DB}" -tAc "SELECT count(*) FROM sys_schema_migrations;" | tr -d '[:space:]')"
if [[ -z "${MIG_COUNT}" || "${MIG_COUNT}" -lt 13 ]]; then
  echo "[smoke-check] ERROR: Expected >= 13 migrations in sys_schema_migrations, got '${MIG_COUNT}'." >&2
  exit 1
fi

for sys_tbl in sys_devices sys_runtime_meta; do
  priv="$(docker exec -e "PGPASSWORD=${PG_PASSWORD:-}" "${PG_CONTAINER}" \
    psql -U "${PG_USER}" -d "${PG_DB}" -tAc "SELECT has_table_privilege('${READER_USER}', '${sys_tbl}', 'SELECT');" | tr -d '[:space:]')"
  if [[ "${priv}" != "f" ]]; then
    echo "[smoke-check] ERROR: Expected '${READER_USER}' to be denied SELECT on ${sys_tbl}, got '${priv}'." >&2
    exit 1
  fi
done

if [[ -n "${READER_PASS}" ]]; then
  if docker exec -e "PGPASSWORD=${READER_PASS}" "${PG_CONTAINER}" \
    psql -U "${READER_USER}" -d "${PG_DB}" -tAc "SELECT count(*) FROM sys_devices;" >/dev/null 2>&1; then
    echo "[smoke-check] ERROR: ${READER_USER} unexpectedly succeeded reading sys_devices!" >&2
    exit 1
  fi
fi
echo "[smoke-check]    PG verified (${MIG_COUNT} migrations; ${READER_USER} denied on sys_* tables)"

echo "[smoke-check] 5. Checking TLS certificate files in ${DEPLOY_DIR}/certs..."
for f in ca.crt server.crt server.key; do
  if [[ ! -s "${DEPLOY_DIR}/certs/${f}" ]]; then
    echo "[smoke-check] ERROR: Missing or empty TLS file: ${DEPLOY_DIR}/certs/${f}" >&2
    exit 1
  fi
done
if command -v openssl >/dev/null 2>&1; then
  openssl x509 -in "${DEPLOY_DIR}/certs/server.crt" -noout -checkend 86400 >/dev/null
fi

echo "[smoke-check] ALL CHECKS PASSED."
