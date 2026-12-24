#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEPLOY_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
CERT_DIR="${CERT_DIR:-${DEPLOY_DIR}/certs}"
ENV_FILE="${ENV_FILE:-${DEPLOY_DIR}/.env}"
CONTAINER_NAME="${IOT_HUB_CONTAINER:-iot-hub}"
RENEW_CA="${RENEW_CA:-false}"
NO_RELOAD="${ROTATE_CERT_NO_RELOAD:-false}"
ADMIN_PORT_PRESET="${ADMIN_PORT:-}"
DAYS_CA="${DAYS_CA:-3650}"
DAYS_SERVER="${DAYS_SERVER:-825}"

if [[ -f "${ENV_FILE}" ]]; then
  set -a
  # shellcheck disable=SC1090
  source "${ENV_FILE}"
  set +a
  CONTAINER_NAME="${IOT_HUB_CONTAINER:-${CONTAINER_NAME}}"
  NO_RELOAD="${ROTATE_CERT_NO_RELOAD:-${NO_RELOAD}}"
fi

for arg in "$@"; do
  case "${arg}" in
    --renew-ca) RENEW_CA="true" ;;
    --no-reload) NO_RELOAD="true" ;;
    *) ;;
  esac
done

mkdir -p "${CERT_DIR}"
chmod 755 "${CERT_DIR}"

CA_KEY="${CERT_DIR}/ca.key"
CA_CRT="${CERT_DIR}/ca.crt"
SRV_KEY="${CERT_DIR}/server.key"
SRV_CRT="${CERT_DIR}/server.crt"

TMP_CA_KEY="${CA_KEY}.tmp.$$"
TMP_CA_CRT="${CA_CRT}.tmp.$$"
TMP_KEY="${SRV_KEY}.tmp.$$"
TMP_CRT="${SRV_CRT}.tmp.$$"
TMP_CSR="${CERT_DIR}/server.csr.tmp.$$"
TMP_EXT="${CERT_DIR}/server.ext.tmp.$$"
TMP_SRL="${CERT_DIR}/ca.srl.tmp.$$"

cleanup() {
  rm -f "${TMP_CA_KEY}" "${TMP_CA_CRT}" "${TMP_KEY}" "${TMP_CRT}" "${TMP_CSR}" "${TMP_EXT}" "${TMP_SRL}"
}
trap cleanup EXIT

set_key_perms() {
  local key_file="$1"
  if chown 10001:10001 "${key_file}" 2>/dev/null; then
    chmod 600 "${key_file}"
  elif command -v setfacl >/dev/null 2>&1 && setfacl -m u:10001:r "${key_file}" 2>/dev/null; then
    chmod 600 "${key_file}"
  else
    chmod 640 "${key_file}"
    echo "[rotate-cert] WARNING: chown 10001:10001 failed on ${key_file}; ensure container UID 10001 can read it." >&2
  fi
}

SIGN_CA_CRT="${CA_CRT}"
SIGN_CA_KEY="${CA_KEY}"
CA_RENEWED="false"

if [[ "${RENEW_CA}" == "true" || ! -f "${CA_KEY}" || ! -f "${CA_CRT}" ]]; then
  echo "[rotate-cert] Generating internal CA..."
  openssl ecparam -name prime256v1 -genkey -noout -out "${TMP_CA_KEY}"
  openssl req -x509 -new -nodes -key "${TMP_CA_KEY}" -sha256 -days "${DAYS_CA}" \
    -subj "/CN=IoT-Hub-Internal-CA/O=IoT-Hub" \
    -out "${TMP_CA_CRT}"
  set_key_perms "${TMP_CA_KEY}"
  chmod 644 "${TMP_CA_CRT}"
  SIGN_CA_CRT="${TMP_CA_CRT}"
  SIGN_CA_KEY="${TMP_CA_KEY}"
  CA_RENEWED="true"
fi

# Build SAN list from defaults + env + host primary IP
SAN_ENTRIES=("DNS:localhost" "DNS:iot-hub" "DNS:${CONTAINER_NAME}" "IP:127.0.0.1")
if [[ -n "${TLS_SAN_DNS:-}" ]]; then
  IFS=',' read -ra EXTRA_DNS <<< "${TLS_SAN_DNS}"
  for d in "${EXTRA_DNS[@]}"; do
    d="$(echo "${d}" | xargs)"
    [[ -n "${d}" ]] && SAN_ENTRIES+=("DNS:${d}")
  done
fi
if [[ -n "${TLS_SAN_IPS:-}" ]]; then
  IFS=',' read -ra EXTRA_IPS <<< "${TLS_SAN_IPS}"
  for ip in "${EXTRA_IPS[@]}"; do
    ip="$(echo "${ip}" | xargs)"
    [[ -n "${ip}" ]] && SAN_ENTRIES+=("IP:${ip}")
  done
else
  HOST_IP="$(hostname -I 2>/dev/null | awk '{print $1}' || true)"
  if [[ -n "${HOST_IP}" ]]; then
    SAN_ENTRIES+=("IP:${HOST_IP}")
  fi
fi

SAN_JOINED="$(IFS=,; echo "${SAN_ENTRIES[*]}")"

cat > "${TMP_EXT}" <<EOF
basicConstraints=CA:FALSE
keyUsage=digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth
subjectAltName=${SAN_JOINED}
EOF

echo "[rotate-cert] Issuing new ECDSA P-256 server certificate (SAN: ${SAN_JOINED})..."
openssl ecparam -name prime256v1 -genkey -noout -out "${TMP_KEY}"
openssl req -new -key "${TMP_KEY}" -subj "/CN=iot-hub/O=IoT-Hub" -out "${TMP_CSR}"
openssl x509 -req -in "${TMP_CSR}" -CA "${SIGN_CA_CRT}" -CAkey "${SIGN_CA_KEY}" -CAserial "${TMP_SRL}" -CAcreateserial \
  -out "${TMP_CRT}" -days "${DAYS_SERVER}" -sha256 -extfile "${TMP_EXT}"

chmod 644 "${TMP_CRT}"
# Ensure non-root container user (uid 10001) can read server.key via :ro mount
set_key_perms "${TMP_KEY}"

# Atomic same-filesystem replacement so containers never observe half-written certs/keys
if [[ "${CA_RENEWED}" == "true" ]]; then
  mv -f "${TMP_CA_KEY}" "${CA_KEY}"
  mv -f "${TMP_CA_CRT}" "${CA_CRT}"
fi
mv -f "${TMP_KEY}" "${SRV_KEY}"
mv -f "${TMP_CRT}" "${SRV_CRT}"

NEW_FP="$(openssl x509 -in "${SRV_CRT}" -noout -fingerprint -sha256 | sed 's/.*=//; s/://g' | tr '[:upper:]' '[:lower:]')"
echo "[rotate-cert] New server cert SHA256 fingerprint: ${NEW_FP}"

if [[ "${NO_RELOAD}" == "true" ]]; then
  echo "[rotate-cert] Skipping container reload (--no-reload / ROTATE_CERT_NO_RELOAD=true); certs written to ${CERT_DIR}."
  exit 0
fi

ADMIN_TOKEN="${IOT_ADMIN_API_TOKEN:-${ADMIN_API_TOKEN:-}}"

canonical_path() {
  local p="$1"
  if [[ -z "${p}" ]]; then
    return 0
  fi
  if command -v realpath >/dev/null 2>&1; then
    realpath -m "${p}" 2>/dev/null && return 0
    realpath "${p}" 2>/dev/null && return 0
  fi
  if command -v readlink >/dev/null 2>&1; then
    readlink -f "${p}" 2>/dev/null && return 0
  fi
  if [[ -d "${p}" ]]; then
    (cd "${p}" 2>/dev/null && pwd -P) && return 0
  fi
  printf '%s' "${p}"
}

resolve_admin_port() {
  local hub_c="${1:-}"
  if [[ -n "${ADMIN_PORT_PRESET}" ]]; then
    printf '%s' "${ADMIN_PORT_PRESET}"
    return 0
  fi
  if [[ -n "${hub_c}" ]]; then
    local dport
    dport="$(docker port "${hub_c}" 8088/tcp 2>/dev/null | head -n 1 || true)"
    if [[ -n "${dport}" ]]; then
      printf '%s' "${dport##*:}"
      return 0
    fi
  fi
  if [[ -n "${IOT_HUB_1_ADMIN_BIND:-}" ]]; then
    printf '%s' "${IOT_HUB_1_ADMIN_BIND##*:}"
    return 0
  fi
  if [[ -n "${NGINX_ADMIN_BIND:-}" ]]; then
    printf '%s' "${NGINX_ADMIN_BIND##*:}"
    return 0
  fi
  if [[ -n "${ADMIN_PORT_BIND:-}" ]]; then
    printf '%s' "${ADMIN_PORT_BIND##*:}"
    return 0
  fi
  if [[ -n "${IOT_ADMIN_ADDR:-}" ]]; then
    printf '%s' "${IOT_ADMIN_ADDR##*:}"
    return 0
  fi
  printf '8088'
}

CANONICAL_CERT_DIR="$(canonical_path "${CERT_DIR}")"

# Hot-reload running iot-hub containers without restarting them
if command -v docker >/dev/null 2>&1; then
  RUNNING_ALL="$(docker ps --format '{{.Names}}' 2>/dev/null || true)"
  HUB_CANDIDATES=()
  if [[ -n "${IOT_HUB_CONTAINERS:-}" ]]; then
    # Support comma- or whitespace-separated container names
    IFS=', ' read -ra RAW_HUBS <<< "${IOT_HUB_CONTAINERS}"
    for h in "${RAW_HUBS[@]}"; do
      [[ -n "${h}" ]] && HUB_CANDIDATES+=("${h}")
    done
  elif [[ -n "${COMPOSE_PROJECT_NAME:-}" ]]; then
    while IFS= read -r cname; do
      [[ -z "${cname}" ]] && continue
      svc="$(docker inspect -f '{{index .Config.Labels "com.docker.compose.service"}}' "${cname}" 2>/dev/null || true)"
      if [[ "${svc}" == "iot-hub" || "${svc}" == "iot-hub-2" || "${cname}" == "${CONTAINER_NAME}" ]]; then
        HUB_CANDIDATES+=("${cname}")
      fi
    done < <(docker ps --filter "label=com.docker.compose.project=${COMPOSE_PROJECT_NAME}" --format '{{.Names}}' 2>/dev/null || true)
  else
    HUB_CANDIDATES=("${CONTAINER_NAME}")
    for h in iot-hub iot-hub-2; do
      if [[ "${h}" != "${CONTAINER_NAME}" ]]; then
        HUB_CANDIDATES+=("${h}")
      fi
    done
  fi

  RUNNING_HUBS=()
  for h in "${HUB_CANDIDATES[@]}"; do
    if ! printf '%s\n' "${RUNNING_ALL}" | grep -qx "${h}"; then
      continue
    fi
    if [[ -n "${COMPOSE_PROJECT_NAME:-}" ]]; then
      c_proj="$(docker inspect -f '{{index .Config.Labels "com.docker.compose.project"}}' "${h}" 2>/dev/null || true)"
      if [[ "${c_proj}" != "${COMPOSE_PROJECT_NAME}" ]]; then
        echo "[rotate-cert] Skipping ${h}: compose project '${c_proj}' != '${COMPOSE_PROJECT_NAME}'."
        continue
      fi
    fi
    MOUNT_SRC="$(docker inspect -f '{{range .Mounts}}{{if eq .Destination "/app/certs"}}{{.Source}}{{end}}{{end}}' "${h}" 2>/dev/null || true)"
    CANONICAL_MOUNT_SRC="$(canonical_path "${MOUNT_SRC}")"
    if [[ -z "${MOUNT_SRC}" || "${CANONICAL_MOUNT_SRC}" != "${CANONICAL_CERT_DIR}" ]]; then
      echo "[rotate-cert] Skipping ${h}: /app/certs mount '${MOUNT_SRC}' != '${CANONICAL_CERT_DIR}'."
      continue
    fi
    RUNNING_HUBS+=("${h}")
  done

  if [[ ${#RUNNING_HUBS[@]} -gt 0 ]]; then
    for h in "${RUNNING_HUBS[@]}"; do
      echo "[rotate-cert] Sending SIGHUP to ${h} for hot TLS reload..."
      docker kill -s HUP "${h}" >/dev/null
    done
    sleep 1
    ADMIN_PORT="$(resolve_admin_port "${RUNNING_HUBS[0]}")"
    if [[ -n "${ADMIN_TOKEN}" ]]; then
      RELOAD_URL="http://127.0.0.1:${ADMIN_PORT}/api/v1/admin/tls/reload"
      if command -v curl >/dev/null 2>&1; then
        HTTP_CODE="$(curl -sS -o /dev/null -w '%{http_code}' -X POST \
          -H "Authorization: Bearer ${ADMIN_TOKEN}" "${RELOAD_URL}")"
        if [[ "${HTTP_CODE}" != "200" ]]; then
          echo "[rotate-cert] ERROR: ${RELOAD_URL} returned HTTP ${HTTP_CODE}" >&2
          exit 1
        fi
      elif command -v wget >/dev/null 2>&1; then
        WGET_OUT="$(wget -S -O /dev/null --header="Authorization: Bearer ${ADMIN_TOKEN}" \
          --post-data="" "${RELOAD_URL}" 2>&1)" || {
          echo "[rotate-cert] ERROR: TLS reload request failed: ${WGET_OUT}" >&2
          exit 1
        }
        if ! printf '%s\n' "${WGET_OUT}" | grep -Eq 'HTTP/[0-9.]+ 200'; then
          echo "[rotate-cert] ERROR: Unexpected TLS reload response: ${WGET_OUT}" >&2
          exit 1
        fi
      else
        echo "[rotate-cert] WARNING: Neither curl nor wget found; verified SIGHUP only." >&2
      fi
    fi
    echo "[rotate-cert] Hot reload triggered successfully on: ${RUNNING_HUBS[*]} (zero restart)."
  else
    echo "[rotate-cert] No matching running iot-hub containers found for ${CANONICAL_CERT_DIR}; certs written to ${CERT_DIR}."
  fi
else
  echo "[rotate-cert] Docker CLI not available; certs written to ${CERT_DIR}."
fi
