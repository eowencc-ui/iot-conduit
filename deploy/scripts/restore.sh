#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEPLOY_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
ENV_FILE="${ENV_FILE:-${DEPLOY_DIR}/.env}"
PG_CONTAINER_SET="${PG_CONTAINER+true}"
PG_CONTAINER="${PG_CONTAINER:-iot-hub-postgres}"

FORCE="false"
CLEAN_DB="false"
POSITIONAL=()

usage() {
  echo "Usage: $0 [--force] [--clean] <backup.sql.gz|backup.sql> [target_db]" >&2
  echo "  --force   Allow restoring even when running iot-hub containers target target_db" >&2
  echo "  --clean   Drop and recreate target_db in vanilla PostgreSQL mode before restoring" >&2
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --force)
      FORCE="true"
      shift
      ;;
    --clean)
      CLEAN_DB="true"
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    --)
      shift
      while [[ $# -gt 0 ]]; do
        POSITIONAL+=("$1")
        shift
      done
      ;;
    -*)
      echo "[restore] ERROR: Unknown option: $1" >&2
      usage
      exit 1
      ;;
    *)
      POSITIONAL+=("$1")
      shift
      ;;
  esac
done

if [[ ${#POSITIONAL[@]} -lt 1 ]]; then
  usage
  exit 1
fi

BACKUP_FILE="${POSITIONAL[0]}"
if [[ ! -f "${BACKUP_FILE}" ]]; then
  echo "[restore] ERROR: Backup file not found: ${BACKUP_FILE}" >&2
  exit 1
fi

if [[ -f "${ENV_FILE}" ]]; then
  set -a
  # shellcheck disable=SC1090
  source "${ENV_FILE}"
  set +a
fi

PG_USER="${PG_USER:-iothub}"
PG_DB="${PG_DB:-iot_hub}"
TARGET_DB="${POSITIONAL[1]:-${PG_DB}}"
READER_USER="${IOT_READONLY_PG_USER:-iot_reader}"
READER_PASS="${IOT_READONLY_PG_PASSWORD:-}"

# Auto-detect iot-hub-timescaledb if PG_CONTAINER was not explicitly set and iot-hub-postgres is not running
if [[ -z "${PG_CONTAINER_SET}" ]]; then
  if ! docker inspect -f '{{.State.Running}}' "${PG_CONTAINER}" 2>/dev/null | grep -qx 'true'; then
    if docker inspect -f '{{.State.Running}}' "iot-hub-timescaledb" 2>/dev/null | grep -qx 'true'; then
      PG_CONTAINER="iot-hub-timescaledb"
    fi
  fi
fi

if [[ ! "${TARGET_DB}" =~ ^[a-zA-Z0-9_]+$ ]]; then
  echo "[restore] ERROR: Invalid target database name: ${TARGET_DB}" >&2
  exit 1
fi

if [[ ! "${READER_USER}" =~ ^[a-z_][a-z0-9_]*$ ]]; then
  echo "[restore] ERROR: Invalid IOT_READONLY_PG_USER '${READER_USER}'" >&2
  exit 1
fi

read_backup_stream() {
  if [[ "${BACKUP_FILE}" == *.gz ]]; then
    gzip -dc "${BACKUP_FILE}"
  else
    cat "${BACKUP_FILE}"
  fi
}

# Detect TimescaleDB availability in target container & TimescaleDB signature in dump header
TSDB_AVAILABLE="$(docker exec -e "PGPASSWORD=${PG_PASSWORD:-}" "${PG_CONTAINER}" \
  psql -U "${PG_USER}" -d postgres -tAc "SELECT 1 FROM pg_available_extensions WHERE name='timescaledb';" 2>/dev/null | tr -d '[:space:]' || true)"

DUMP_IS_TSDB="0"
if (read_backup_stream | head -n 200 || true) | grep -Eq '(# IOT_HUB_TIMESCALE=1|CREATE EXTENSION.*timescaledb)'; then
  DUMP_IS_TSDB="1"
fi

if [[ "${DUMP_IS_TSDB}" == "1" && "${TSDB_AVAILABLE}" != "1" ]]; then
  echo "[restore] ERROR: Backup '${BACKUP_FILE}' requires TimescaleDB extension, which is not available on '${PG_CONTAINER}'." >&2
  exit 1
fi

# Collect running iot-hub / iot-hub-2 containers and fail closed if any target TARGET_DB on this PG instance
HUB_CANDIDATES=()
add_hub_candidate() {
  local c="$1"
  [[ -z "${c}" ]] && return 0
  local existing
  for existing in "${HUB_CANDIDATES[@]:-}"; do
    [[ "${existing}" == "${c}" ]] && return 0
  done
  HUB_CANDIDATES+=("${c}")
}

add_hub_candidate "iot-hub"
add_hub_candidate "iot-hub-2"
add_hub_candidate "${IOT_HUB_CONTAINER:-}"
add_hub_candidate "${IOT_HUB_2_CONTAINER:-}"
if [[ -n "${COMPOSE_PROJECT_NAME:-}" ]]; then
  while IFS= read -r cname; do
    [[ -z "${cname}" ]] && continue
    svc="$(docker inspect -f '{{index .Config.Labels "com.docker.compose.service"}}' "${cname}" 2>/dev/null || true)"
    if [[ "${svc}" == "iot-hub" || "${svc}" == "iot-hub-2" ]]; then
      add_hub_candidate "${cname}"
    fi
  done < <(docker ps --filter "label=com.docker.compose.project=${COMPOSE_PROJECT_NAME}" --format '{{.Names}}' 2>/dev/null || true)
fi

ACTIVE_HUBS_ON_TARGET=()
for hub_c in "${HUB_CANDIDATES[@]}"; do
  if ! docker inspect -f '{{.State.Running}}' "${hub_c}" 2>/dev/null | grep -qx 'true'; then
    continue
  fi
  c_dsn="$(docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' "${hub_c}" 2>/dev/null | sed -n 's/^IOT_PG_DSN=//p' | head -n 1 || true)"
  c_db="${PG_DB}"
  c_host=""
  if [[ -n "${c_dsn}" ]]; then
    dsn_no_query="${c_dsn%%\?*}"
    if [[ "${dsn_no_query}" == */* ]]; then
      parsed_db="${dsn_no_query##*/}"
      [[ -n "${parsed_db}" ]] && c_db="${parsed_db}"
    fi
    if [[ "${dsn_no_query}" == *@* ]]; then
      host_port="${dsn_no_query#*@}"
      host_port="${host_port%%/*}"
      c_host="${host_port%%:*}"
    fi
  fi
  if [[ "${c_db}" != "${TARGET_DB}" ]]; then
    continue
  fi
  # Skip cross-engine false positives (e.g., iot-hub on vanilla postgres while restoring to timescaledb)
  if [[ "${TSDB_AVAILABLE}" == "1" && "${c_host}" == "postgres" ]]; then
    continue
  fi
  if [[ "${TSDB_AVAILABLE}" != "1" && "${c_host}" == "timescaledb" ]]; then
    continue
  fi
  ACTIVE_HUBS_ON_TARGET+=("${hub_c}")
done

if [[ ${#ACTIVE_HUBS_ON_TARGET[@]} -gt 0 ]]; then
  if [[ "${FORCE}" != "true" ]]; then
    echo "[restore] ERROR: Running container(s) (${ACTIVE_HUBS_ON_TARGET[*]}) target active database '${TARGET_DB}' on '${PG_CONTAINER}'." >&2
    echo "[restore] ERROR: Stop iot-hub/iot-hub-2 before restoring, or pass --force to override." >&2
    exit 1
  fi
  echo "[restore] WARNING: --force passed while running container(s) (${ACTIVE_HUBS_ON_TARGET[*]}) target '${TARGET_DB}'; restart them after restore to refresh DB pools and caches." >&2
fi

echo "[restore] Checking target database '${TARGET_DB}' on '${PG_CONTAINER}'..."
DB_EXISTS="$(docker exec -e "PGPASSWORD=${PG_PASSWORD:-}" "${PG_CONTAINER}" psql -U "${PG_USER}" -d postgres -tAc "SELECT 1 FROM pg_database WHERE datname='${TARGET_DB}';" | tr -d '[:space:]')"

if [[ "${DUMP_IS_TSDB}" == "1" || "${TSDB_AVAILABLE}" == "1" ]]; then
  echo "[restore] Preparing clean TimescaleDB target database '${TARGET_DB}'..."
  if [[ "${DB_EXISTS}" == "1" ]]; then
    docker exec -e "PGPASSWORD=${PG_PASSWORD:-}" "${PG_CONTAINER}" psql -U "${PG_USER}" -d postgres -v ON_ERROR_STOP=1 \
      -c "DROP DATABASE IF EXISTS \"${TARGET_DB}\" WITH (FORCE);"
  fi
  docker exec -e "PGPASSWORD=${PG_PASSWORD:-}" "${PG_CONTAINER}" psql -U "${PG_USER}" -d postgres -v ON_ERROR_STOP=1 \
    -c "CREATE DATABASE \"${TARGET_DB}\";"

  echo "[restore] Enabling TimescaleDB extension and running timescaledb_pre_restore()..."
  docker exec -e "PGPASSWORD=${PG_PASSWORD:-}" "${PG_CONTAINER}" psql -U "${PG_USER}" -d "${TARGET_DB}" -v ON_ERROR_STOP=1 \
    -c "CREATE EXTENSION IF NOT EXISTS timescaledb; SELECT timescaledb_pre_restore();" >/dev/null

  echo "[restore] Restoring '${BACKUP_FILE}' into TimescaleDB '${TARGET_DB}'..."
  read_backup_stream | sed '/^-- # IOT_HUB_TIMESCALE=/d; /^# IOT_HUB_TIMESCALE=/d' | docker exec -i -e "PGPASSWORD=${PG_PASSWORD:-}" "${PG_CONTAINER}" psql -U "${PG_USER}" -d "${TARGET_DB}" -v ON_ERROR_STOP=1 >/dev/null

  echo "[restore] Finalizing TimescaleDB restore via timescaledb_post_restore()..."
  docker exec -e "PGPASSWORD=${PG_PASSWORD:-}" "${PG_CONTAINER}" psql -U "${PG_USER}" -d "${TARGET_DB}" -v ON_ERROR_STOP=1 \
    -c "SELECT timescaledb_post_restore();" >/dev/null
else
  if [[ "${CLEAN_DB}" == "true" && "${DB_EXISTS}" == "1" ]]; then
    echo "[restore] Dropping and recreating database '${TARGET_DB}' (--clean)..."
    docker exec -e "PGPASSWORD=${PG_PASSWORD:-}" "${PG_CONTAINER}" psql -U "${PG_USER}" -d postgres -v ON_ERROR_STOP=1 \
      -c "DROP DATABASE IF EXISTS \"${TARGET_DB}\" WITH (FORCE);"
    docker exec -e "PGPASSWORD=${PG_PASSWORD:-}" "${PG_CONTAINER}" psql -U "${PG_USER}" -d postgres -v ON_ERROR_STOP=1 \
      -c "CREATE DATABASE \"${TARGET_DB}\";"
  elif [[ "${DB_EXISTS}" != "1" ]]; then
    echo "[restore] Creating database '${TARGET_DB}'..."
    docker exec -e "PGPASSWORD=${PG_PASSWORD:-}" "${PG_CONTAINER}" psql -U "${PG_USER}" -d postgres -v ON_ERROR_STOP=1 -c "CREATE DATABASE \"${TARGET_DB}\";"
  fi

  echo "[restore] Restoring '${BACKUP_FILE}' into '${TARGET_DB}'..."
  read_backup_stream | sed '/^-- # IOT_HUB_TIMESCALE=/d; /^# IOT_HUB_TIMESCALE=/d' | docker exec -i -e "PGPASSWORD=${PG_PASSWORD:-}" "${PG_CONTAINER}" psql -U "${PG_USER}" -d "${TARGET_DB}" -v ON_ERROR_STOP=1 >/dev/null
fi

echo "[restore] Re-applying restricted read-only role '${READER_USER}' grants in '${TARGET_DB}'..."
docker exec -i -e "PGPASSWORD=${PG_PASSWORD:-}" "${PG_CONTAINER}" psql -U "${PG_USER}" -d "${TARGET_DB}" -v ON_ERROR_STOP=1 \
  -v reader_user="${READER_USER}" -v reader_pass="${READER_PASS}" <<'SQL'
SELECT set_config('iothub.reader_user', :'reader_user', false);
SELECT set_config('iothub.reader_pass', :'reader_pass', false);

DO $$
DECLARE
  u TEXT := current_setting('iothub.reader_user');
  p TEXT := current_setting('iothub.reader_pass');
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = u) THEN
    IF p = '' THEN
      RAISE EXCEPTION 'IOT_READONLY_PG_PASSWORD is required when creating role %', u;
    END IF;
    EXECUTE format('CREATE ROLE %I WITH LOGIN PASSWORD %L NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT', u, p);
  ELSIF p <> '' THEN
    EXECUTE format('ALTER ROLE %I WITH LOGIN PASSWORD %L NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT', u, p);
  END IF;
END
$$;

REVOKE ALL ON SCHEMA public FROM :"reader_user";
GRANT USAGE ON SCHEMA public TO :"reader_user";
REVOKE ALL ON ALL TABLES IN SCHEMA public FROM :"reader_user";
REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM :"reader_user";

DO $$
DECLARE
  u TEXT := current_setting('iothub.reader_user');
  r RECORD;
BEGIN
  FOR r IN
    SELECT table_name, table_type
    FROM information_schema.tables
    WHERE table_schema = 'public'
      AND (
        (table_type = 'VIEW' AND table_name LIKE 'v\_%' ESCAPE '\')
        OR (table_type = 'BASE TABLE' AND table_name NOT LIKE 'sys\_%' ESCAPE '\')
      )
  LOOP
    EXECUTE format('GRANT SELECT ON TABLE %I TO %I', r.table_name, u);
  END LOOP;

  IF to_regclass('public.sys_products') IS NOT NULL THEN
    FOR r IN EXECUTE $q$
      SELECT t.table_name
      FROM information_schema.tables t
      JOIN public.sys_products p ON p.view_name = t.table_name
      WHERE t.table_schema = 'public'
        AND t.table_type = 'VIEW'
        AND t.table_name NOT LIKE 'sys\_%' ESCAPE '\'
    $q$
    LOOP
      EXECUTE format('GRANT SELECT ON TABLE %I TO %I', r.table_name, u);
    END LOOP;
  END IF;

  FOR r IN
    SELECT table_name
    FROM information_schema.tables
    WHERE table_schema = 'public'
      AND table_name LIKE 'sys\_%' ESCAPE '\'
  LOOP
    EXECUTE format('REVOKE ALL ON TABLE %I FROM %I', r.table_name, u);
  END LOOP;
END
$$;
SQL

MIG_COUNT="$(docker exec -e "PGPASSWORD=${PG_PASSWORD:-}" "${PG_CONTAINER}" psql -U "${PG_USER}" -d "${TARGET_DB}" -tAc "SELECT count(*) FROM sys_schema_migrations;" | tr -d '[:space:]')"
TABLE_COUNT="$(docker exec -e "PGPASSWORD=${PG_PASSWORD:-}" "${PG_CONTAINER}" psql -U "${PG_USER}" -d "${TARGET_DB}" -tAc "SELECT count(*) FROM information_schema.tables WHERE table_schema='public';" | tr -d '[:space:]')"
READER_SYS_PRIV="$(docker exec -e "PGPASSWORD=${PG_PASSWORD:-}" "${PG_CONTAINER}" psql -U "${PG_USER}" -d "${TARGET_DB}" -tAc "SELECT has_table_privilege('${READER_USER}', 'sys_devices', 'SELECT');" | tr -d '[:space:]')"
if [[ "${READER_SYS_PRIV}" != "f" ]]; then
  echo "[restore] ERROR: Expected '${READER_USER}' to have NO access on sys_devices, got '${READER_SYS_PRIV}'" >&2
  exit 1
fi
HAS_RUNTIME_META="$(docker exec -e "PGPASSWORD=${PG_PASSWORD:-}" "${PG_CONTAINER}" psql -U "${PG_USER}" -d "${TARGET_DB}" -tAc "SELECT 1 FROM information_schema.tables WHERE table_schema='public' AND table_name='sys_runtime_meta';" | tr -d '[:space:]')"
if [[ "${HAS_RUNTIME_META}" == "1" ]]; then
  READER_META_PRIV="$(docker exec -e "PGPASSWORD=${PG_PASSWORD:-}" "${PG_CONTAINER}" psql -U "${PG_USER}" -d "${TARGET_DB}" -tAc "SELECT has_table_privilege('${READER_USER}', 'sys_runtime_meta', 'SELECT');" | tr -d '[:space:]')"
  if [[ "${READER_META_PRIV}" != "f" ]]; then
    echo "[restore] ERROR: Expected '${READER_USER}' to have NO access on sys_runtime_meta, got '${READER_META_PRIV}'" >&2
    exit 1
  fi
fi
echo "[restore] Restore verified in '${TARGET_DB}': ${TABLE_COUNT} tables/views, ${MIG_COUNT} migrations, '${READER_USER}' privileges restored."
