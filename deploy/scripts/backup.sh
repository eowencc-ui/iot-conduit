#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEPLOY_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
ENV_FILE="${ENV_FILE:-${DEPLOY_DIR}/.env}"
BACKUP_DIR="${BACKUP_DIR:-${DEPLOY_DIR}/backups}"
PG_CONTAINER_SET="${PG_CONTAINER+true}"
PG_CONTAINER="${PG_CONTAINER:-iot-hub-postgres}"

if [[ -f "${ENV_FILE}" ]]; then
  set -a
  # shellcheck disable=SC1090
  source "${ENV_FILE}"
  set +a
fi

PG_USER="${PG_USER:-iothub}"
PG_DB="${PG_DB:-iot_hub}"

# Auto-detect iot-hub-timescaledb if PG_CONTAINER was not explicitly set and iot-hub-postgres is not running
if [[ -z "${PG_CONTAINER_SET}" ]]; then
  if ! docker inspect -f '{{.State.Running}}' "${PG_CONTAINER}" 2>/dev/null | grep -qx 'true'; then
    if docker inspect -f '{{.State.Running}}' "iot-hub-timescaledb" 2>/dev/null | grep -qx 'true'; then
      PG_CONTAINER="iot-hub-timescaledb"
    fi
  fi
fi

mkdir -p "${BACKUP_DIR}"
TS="$(date +%Y%m%d_%H%M%S)"
OUT_FILE="${1:-${BACKUP_DIR}/iothub_${PG_DB}_${TS}.sql.gz}"
TMP_FILE="${OUT_FILE}.tmp.$$"

cleanup() {
  rm -f "${TMP_FILE}"
}
trap cleanup EXIT

HAS_TSDB="$(docker exec -e "PGPASSWORD=${PG_PASSWORD:-}" "${PG_CONTAINER}" \
  psql -U "${PG_USER}" -d "${PG_DB}" -tAc "SELECT 1 FROM pg_extension WHERE extname='timescaledb';" 2>/dev/null | tr -d '[:space:]' || true)"

if [[ "${HAS_TSDB}" == "1" ]]; then
  echo "[backup] Dumping TimescaleDB database '${PG_DB}' from container '${PG_CONTAINER}'..."
  {
    printf '%s\n' "-- # IOT_HUB_TIMESCALE=1"
    docker exec -e "PGPASSWORD=${PG_PASSWORD:-}" "${PG_CONTAINER}" \
      pg_dump -U "${PG_USER}" -d "${PG_DB}" --format=plain --no-owner --no-privileges
  } | gzip -c > "${TMP_FILE}"
else
  echo "[backup] Dumping PostgreSQL database '${PG_DB}' from container '${PG_CONTAINER}'..."
  docker exec -e "PGPASSWORD=${PG_PASSWORD:-}" "${PG_CONTAINER}" \
    pg_dump -U "${PG_USER}" -d "${PG_DB}" --clean --if-exists --no-owner --no-privileges \
    | gzip -c > "${TMP_FILE}"
fi

chmod 600 "${TMP_FILE}"
mv -f "${TMP_FILE}" "${OUT_FILE}"
trap - EXIT
SIZE_BYTES="$(wc -c < "${OUT_FILE}" | tr -d ' ')"
echo "[backup] Backup complete: ${OUT_FILE} (${SIZE_BYTES} bytes)"
