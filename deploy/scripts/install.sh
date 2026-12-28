#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEPLOY_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
ENV_FILE="${ENV_FILE:-${DEPLOY_DIR}/.env}"
export ENV_FILE
ENV_EXAMPLE="${ENV_EXAMPLE:-${DEPLOY_DIR}/.env.example}"
if [[ "${ENV_EXAMPLE}" != /* && ! -f "${ENV_EXAMPLE}" && -f "${DEPLOY_DIR}/${ENV_EXAMPLE}" ]]; then
  ENV_EXAMPLE="${DEPLOY_DIR}/${ENV_EXAMPLE}"
fi
COMPOSE_FILE="${DEPLOY_DIR}/docker-compose.yml"
PG_CONTAINER_SET="${PG_CONTAINER+true}"
PG_CONTAINER="${PG_CONTAINER:-iot-hub-postgres}"
HUB_CONTAINER_SET="${IOT_HUB_CONTAINER+true}"
HUB_CONTAINER="${IOT_HUB_CONTAINER:-iot-hub}"

IMAGES_TAR=""
COMPOSE_ARGS=()

while [[ $# -gt 0 ]]; do
  case "$1" in
    --images)
      IMAGES_TAR="$2"
      shift 2
      ;;
    *)
      COMPOSE_ARGS+=("$1")
      shift
      ;;
  esac
done

# Auto-detect iot-hub-timescaledb when --profile timescaledb is used and PG_CONTAINER was not overridden
USE_TIMESCALEDB="false"
for i in "${!COMPOSE_ARGS[@]}"; do
  arg="${COMPOSE_ARGS[$i]}"
  if [[ "${arg}" == "--profile=timescaledb" ]]; then
    USE_TIMESCALEDB="true"
  elif [[ "${arg}" == "--profile" ]] && [[ $((i + 1)) -lt ${#COMPOSE_ARGS[@]} ]] && [[ "${COMPOSE_ARGS[$((i + 1))]}" == "timescaledb" ]]; then
    USE_TIMESCALEDB="true"
  fi
done
if [[ "${USE_TIMESCALEDB}" == "true" && -z "${PG_CONTAINER_SET}" ]]; then
  PG_CONTAINER="iot-hub-timescaledb"
fi

# 1. Offline image loading if images.tar is present
if [[ -z "${IMAGES_TAR}" ]]; then
  if [[ -f "${DEPLOY_DIR}/images.tar" ]]; then
    IMAGES_TAR="${DEPLOY_DIR}/images.tar"
  elif [[ -f "${DEPLOY_DIR}/../images.tar" ]]; then
    IMAGES_TAR="${DEPLOY_DIR}/../images.tar"
  fi
fi

IMAGES_LOADED="false"
if [[ -n "${IMAGES_TAR}" && -f "${IMAGES_TAR}" ]]; then
  echo "[install] Loading offline Docker images from ${IMAGES_TAR}..."
  docker load -i "${IMAGES_TAR}"
  IMAGES_LOADED="true"
fi

# 2. Generate .env with strong random secrets if absent
ENV_EXISTED="false"
if [[ -f "${ENV_FILE}" ]]; then
  ENV_EXISTED="true"
else
  if [[ ! -f "${ENV_EXAMPLE}" ]]; then
    echo "[install] ERROR: Missing ${ENV_EXAMPLE}" >&2
    exit 1
  fi
  echo "[install] Generating ${ENV_FILE} with random secrets..."
  cp "${ENV_EXAMPLE}" "${ENV_FILE}"
  sed -i 's/\r$//' "${ENV_FILE}"

  RAND_PG_PASS="$(openssl rand -hex 16)"
  RAND_READER_PASS="$(openssl rand -hex 16)"
  RAND_MASTER_KEY="$(openssl rand -hex 32)"
  RAND_ADMIN_PASS="$(openssl rand -hex 12)"
  RAND_ADMIN_TOKEN="$(openssl rand -hex 24)"
  RAND_READONLY_TOKEN="$(openssl rand -hex 24)"

  PG_HOST_TARGET="postgres"
  if [[ "${USE_TIMESCALEDB}" == "true" ]]; then
    PG_HOST_TARGET="timescaledb"
  fi

  SED_ARGS=(
    -e "s|^PG_PASSWORD=.*|PG_PASSWORD=${RAND_PG_PASS}|"
    -e "s|^IOT_PG_DSN=.*|IOT_PG_DSN=postgres://iothub:${RAND_PG_PASS}@${PG_HOST_TARGET}:5432/iot_hub?sslmode=disable|"
    -e "s|^IOT_READONLY_PG_PASSWORD=.*|IOT_READONLY_PG_PASSWORD=${RAND_READER_PASS}|"
    -e "s|^IOT_MASTER_KEY=.*|IOT_MASTER_KEY=${RAND_MASTER_KEY}|"
    -e "s|^IOT_ADMIN_PASSWORD=.*|IOT_ADMIN_PASSWORD=${RAND_ADMIN_PASS}|"
    -e "s|^IOT_ADMIN_API_TOKEN=.*|IOT_ADMIN_API_TOKEN=${RAND_ADMIN_TOKEN}|"
    -e "s|^IOT_READONLY_API_TOKEN=.*|IOT_READONLY_API_TOKEN=${RAND_READONLY_TOKEN}|"
  )
  if [[ "${USE_TIMESCALEDB}" == "true" ]]; then
    SED_ARGS+=(-e "s|^IOT_TIMESCALE_ENABLED=.*|IOT_TIMESCALE_ENABLED=true|")
  fi
  sed -i "${SED_ARGS[@]}" "${ENV_FILE}"
  chmod 600 "${ENV_FILE}"
fi

if grep -q $'\r' "${ENV_FILE}" 2>/dev/null; then
  sed -i 's/\r$//' "${ENV_FILE}"
fi

set -a
# shellcheck disable=SC1090
source "${ENV_FILE}"
set +a

if [[ "${USE_TIMESCALEDB}" == "true" && "${ENV_EXISTED}" == "true" && "${IOT_PG_DSN:-}" == *"@postgres:"* ]]; then
  echo "[install] ERROR: ${ENV_FILE} already exists and IOT_PG_DSN still points to '@postgres:' while '--profile timescaledb' is active!" >&2
  echo "[install] ERROR: Update IOT_PG_DSN to '@timescaledb:5432' and IOT_TIMESCALE_ENABLED=true in ${ENV_FILE} before retrying." >&2
  exit 1
fi

if [[ -z "${PG_CONTAINER_SET}" ]]; then
  if [[ "${IOT_PG_DSN:-}" == *"@timescaledb:"* || "${USE_TIMESCALEDB}" == "true" ]]; then
    PG_CONTAINER="${TSDB_CONTAINER:-iot-hub-timescaledb}"
  else
    PG_CONTAINER="${PG_CONTAINER:-iot-hub-postgres}"
  fi
fi
if [[ -z "${HUB_CONTAINER_SET}" ]]; then
  HUB_CONTAINER="${IOT_HUB_CONTAINER:-iot-hub}"
fi

PG_USER="${PG_USER:-iothub}"
PG_DB="${PG_DB:-iot_hub}"
READER_USER="${IOT_READONLY_PG_USER:-iot_reader}"
READER_PASS="${IOT_READONLY_PG_PASSWORD:-}"

# 3. Generate initial TLS CA + server cert if absent
if [[ ! -f "${DEPLOY_DIR}/certs/server.crt" || ! -f "${DEPLOY_DIR}/certs/server.key" ]]; then
  echo "[install] Generating initial TLS CA and server certificates..."
  bash "${SCRIPT_DIR}/rotate-cert.sh" --no-reload
fi

resolve_service_container() {
  local svc="$1"
  local fallback="$2"
  local cid=""
  if [[ ${#COMPOSE_ARGS[@]} -gt 0 ]]; then
    cid="$(docker compose -f "${COMPOSE_FILE}" --env-file "${ENV_FILE}" "${COMPOSE_ARGS[@]}" ps -q "${svc}" 2>/dev/null | head -n 1 || true)"
  else
    cid="$(docker compose -f "${COMPOSE_FILE}" --env-file "${ENV_FILE}" ps -q "${svc}" 2>/dev/null | head -n 1 || true)"
  fi
  if [[ -n "${cid}" ]]; then
    printf '%s' "${cid}"
  else
    printf '%s' "${fallback}"
  fi
}

# 4. Start Docker Compose stack (default 2 containers unless extra args/profiles given)
echo "[install] Starting IoT-Hub stack..."
UP_FLAGS=(-d)
if [[ "${IMAGES_LOADED}" == "true" ]]; then
  UP_FLAGS+=(--no-build)
fi
EXTRA_TSDB_SERVICES=()
if [[ "${USE_TIMESCALEDB}" == "true" ]]; then
  echo "[install] Starting TimescaleDB service first (skipping vanilla postgres)..."
  docker compose -f "${COMPOSE_FILE}" --env-file "${ENV_FILE}" "${COMPOSE_ARGS[@]}" up "${UP_FLAGS[@]}" timescaledb
  TSDB_TARGET="$(resolve_service_container timescaledb "${PG_CONTAINER}")"
  echo "[install] Waiting for ${TSDB_TARGET} to become healthy..."
  TSDB_OK=0
  for i in $(seq 1 45); do
    if docker exec "${TSDB_TARGET}" pg_isready -U "${PG_USER}" -d "${PG_DB}" >/dev/null 2>&1; then
      TSDB_OK=1
      break
    fi
    sleep 1
  done
  if [[ "${TSDB_OK}" != "1" ]]; then
    echo "[install] ERROR: ${TSDB_TARGET} did not become ready in time." >&2
    docker logs --tail 50 "${TSDB_TARGET}" >&2 || true
    exit 1
  fi
  while IFS= read -r svc; do
    if [[ -n "${svc}" && "${svc}" != "postgres" && "${svc}" != "timescaledb" && "${svc}" != "iot-hub" ]]; then
      EXTRA_TSDB_SERVICES+=("${svc}")
    fi
  done < <(docker compose -f "${COMPOSE_FILE}" --env-file "${ENV_FILE}" "${COMPOSE_ARGS[@]}" config --services 2>/dev/null || true)
  docker compose -f "${COMPOSE_FILE}" --env-file "${ENV_FILE}" "${COMPOSE_ARGS[@]}" up "${UP_FLAGS[@]}" --no-deps iot-hub
elif [[ ${#COMPOSE_ARGS[@]} -gt 0 ]]; then
  docker compose -f "${COMPOSE_FILE}" --env-file "${ENV_FILE}" "${COMPOSE_ARGS[@]}" up "${UP_FLAGS[@]}"
else
  docker compose -f "${COMPOSE_FILE}" --env-file "${ENV_FILE}" up "${UP_FLAGS[@]}"
fi

# 5. Wait for PostgreSQL (matching IOT_PG_DSN) and IoT-Hub health
PG_SVC="postgres"
if [[ "${USE_TIMESCALEDB}" == "true" || "${IOT_PG_DSN:-}" == *"@timescaledb:"* ]]; then
  PG_SVC="timescaledb"
fi
PG_TARGET="$(resolve_service_container "${PG_SVC}" "${PG_CONTAINER}")"
HUB_TARGET="$(resolve_service_container iot-hub "${HUB_CONTAINER}")"

echo "[install] Waiting for ${PG_TARGET} to become healthy..."
PG_OK=0
for i in $(seq 1 45); do
  if docker exec "${PG_TARGET}" pg_isready -U "${PG_USER}" -d "${PG_DB}" >/dev/null 2>&1; then
    PG_OK=1
    break
  fi
  sleep 1
done

if [[ "${PG_OK}" != "1" ]]; then
  echo "[install] ERROR: ${PG_TARGET} did not become ready in time." >&2
  docker logs --tail 50 "${PG_TARGET}" >&2 || true
  exit 1
fi

echo "[install] Waiting for ${HUB_TARGET} /api/v1/healthz..."
HEALTH_OK=0
for i in $(seq 1 60); do
  if docker exec "${HUB_TARGET}" /app/iot-hub --healthcheck >/dev/null 2>&1; then
    HEALTH_OK=1
    break
  fi
  sleep 1
done

if [[ "${HEALTH_OK}" != "1" ]]; then
  echo "[install] ERROR: ${HUB_TARGET} did not become healthy in time." >&2
  docker logs --tail 50 "${HUB_TARGET}" >&2 || true
  exit 1
fi

if [[ "${USE_TIMESCALEDB}" == "true" && ${#EXTRA_TSDB_SERVICES[@]} -gt 0 ]]; then
  echo "[install] Starting remaining profile services (${EXTRA_TSDB_SERVICES[*]}) without vanilla postgres..."
  docker compose -f "${COMPOSE_FILE}" --env-file "${ENV_FILE}" "${COMPOSE_ARGS[@]}" up "${UP_FLAGS[@]}" --no-deps "${EXTRA_TSDB_SERVICES[@]}"
fi

# 6. Provision restricted PostgreSQL read-only role (iot_reader)
if [[ ! "${READER_USER}" =~ ^[a-z_][a-z0-9_]*$ ]]; then
  echo "[install] ERROR: Invalid IOT_READONLY_PG_USER '${READER_USER}'" >&2
  exit 1
fi
if [[ -z "${READER_PASS}" ]]; then
  READER_PASS="$(openssl rand -hex 16)"
  if grep -qE '^IOT_READONLY_PG_PASSWORD=' "${ENV_FILE}"; then
    sed -i "s|^IOT_READONLY_PG_PASSWORD=.*|IOT_READONLY_PG_PASSWORD=${READER_PASS}|" "${ENV_FILE}"
  else
    printf '\nIOT_READONLY_PG_PASSWORD=%s\n' "${READER_PASS}" >> "${ENV_FILE}"
  fi
  chmod 600 "${ENV_FILE}"
  echo "[install] Generated and persisted IOT_READONLY_PG_PASSWORD in ${ENV_FILE}."
fi

echo "[install] Provisioning restricted PostgreSQL role '${READER_USER}'..."
docker exec -i -e "PGPASSWORD=${PG_PASSWORD:-}" "${PG_TARGET}" psql -U "${PG_USER}" -d "${PG_DB}" -v ON_ERROR_STOP=1 \
  -v reader_user="${READER_USER}" -v reader_pass="${READER_PASS}" <<'SQL'
SELECT set_config('iothub.reader_user', :'reader_user', false);
SELECT set_config('iothub.reader_pass', :'reader_pass', false);

DO $$
DECLARE
  u TEXT := current_setting('iothub.reader_user');
  p TEXT := current_setting('iothub.reader_pass');
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = u) THEN
    EXECUTE format('CREATE ROLE %I WITH LOGIN PASSWORD %L NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT', u, p);
  ELSE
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
  -- Grant SELECT only on telemetry tables (non-sys_*), v_* read-only views, and custom sys_products.view_name views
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

  -- Explicitly revoke all privileges on sensitive sys_* system tables (including sys_runtime_meta)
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

echo "[install] IoT Conduit v2.2.1 installation complete!"
if [[ "${USE_TIMESCALEDB}" == "true" ]]; then
  echo "[install] Deployment Mode        : TimescaleDB opt-in (iot-hub + timescale/timescaledb:2.18.2-pg16)"
else
  echo "[install] Deployment Mode        : Minimal Standalone (iot-hub + postgres:16.8-alpine)"
fi
echo "[install] Storage Mode           : ${IOT_STORAGE_MODE:-decoupled} (Mode 0 shadow-only / Mode 1 local PG / Mode 2 external Outbox / Mode 3 atomic dual)"
echo "[install] Outbox Retention       : ${IOT_OUTBOX_DELIVERED_RETENTION:-24h} (cleanup interval: ${IOT_OUTBOX_CLEANUP_INTERVAL:-5m})"
echo "[install] Local PG Storage       : per-product checkbox (local_pg_enabled) + 9 external forwarding targets"
echo "[install] Web Console            : http://<HOST>:${NGINX_ADMIN_BIND:-${ADMIN_PORT_BIND:-${IOT_ADMIN_PORT:-8088}}}"
if [[ ${#COMPOSE_ARGS[@]} -gt 0 ]]; then
  docker compose -f "${COMPOSE_FILE}" --env-file "${ENV_FILE}" "${COMPOSE_ARGS[@]}" ps
else
  docker compose -f "${COMPOSE_FILE}" --env-file "${ENV_FILE}" ps
fi
