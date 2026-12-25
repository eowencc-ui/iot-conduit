#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEPLOY_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
ROOT_DIR="$(cd "${DEPLOY_DIR}/.." && pwd)"

VERSION="${IOT_HUB_VERSION:-v2.2.1}"
TARGET_ARCH="${TARGET_ARCH:-}"
INCLUDE_PROFILES="${INCLUDE_PROFILES:-false}"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --arch)
      if [[ $# -lt 2 ]]; then
        echo "[build-offline] ERROR: --arch requires an argument (e.g. amd64, arm64)" >&2
        exit 1
      fi
      TARGET_ARCH="$2"
      shift 2
      ;;
    --arch=*)
      TARGET_ARCH="${1#*=}"
      shift
      ;;
    --include-profiles)
      INCLUDE_PROFILES="true"
      shift
      ;;
    *)
      echo "[build-offline] ERROR: Unknown argument: $1" >&2
      exit 1
      ;;
  esac
done

APP_IMAGE="iot-hub:${VERSION}"
PG_IMAGE="postgres:16.8-alpine"
TSDB_IMAGE="timescale/timescaledb:2.18.2-pg16"
NGINX_IMAGE="nginx:1.27.5-alpine"
DIST_DIR="${DIST_DIR:-${ROOT_DIR}/dist}"
STAGE_DIR="$(mktemp -d)"
OUT_TAR="${OUT_TAR:-${DIST_DIR}/iot-hub-${VERSION}-offline.tar.gz}"

cleanup() {
  rm -rf "${STAGE_DIR}"
}
trap cleanup EXIT

mkdir -p "${DIST_DIR}"

ensure_image() {
  local img="$1"
  local allow_pull="${2:-true}"
  local need_pull="false"
  if ! docker image inspect "${img}" >/dev/null 2>&1; then
    need_pull="true"
  elif [[ -n "${TARGET_ARCH}" ]]; then
    local cached_arch
    cached_arch="$(docker image inspect --format '{{.Architecture}}' "${img}" 2>/dev/null || true)"
    if [[ "${cached_arch}" != "${TARGET_ARCH}" ]]; then
      if [[ "${allow_pull}" != "true" ]]; then
        echo "[build-offline] ERROR: Local image ${img} has architecture '${cached_arch}', expected '${TARGET_ARCH}'; rebuild it for linux/${TARGET_ARCH} first." >&2
        exit 1
      fi
      echo "[build-offline] Local cached image ${img} has architecture '${cached_arch}' != '${TARGET_ARCH}'; pulling linux/${TARGET_ARCH}..."
      need_pull="true"
    fi
  fi

  if [[ "${need_pull}" == "true" ]]; then
    if [[ "${allow_pull}" != "true" ]]; then
      echo "[build-offline] ERROR: Image ${img} not found locally; build it first." >&2
      exit 1
    fi
    if [[ -n "${TARGET_ARCH}" ]]; then
      echo "[build-offline] Pulling ${img} (linux/${TARGET_ARCH})..."
      docker pull --platform "linux/${TARGET_ARCH}" "${img}"
    else
      echo "[build-offline] Pulling ${img}..."
      docker pull "${img}"
    fi
  fi
}

ensure_image "${APP_IMAGE}" "false"
ensure_image "${PG_IMAGE}" "true"

SAVE_IMAGES=("${APP_IMAGE}" "${PG_IMAGE}")
if [[ "${INCLUDE_PROFILES}" == "true" ]]; then
  ensure_image "${TSDB_IMAGE}" "true"
  ensure_image "${NGINX_IMAGE}" "true"
  SAVE_IMAGES+=("${TSDB_IMAGE}" "${NGINX_IMAGE}")
fi

APP_ARCH="$(docker image inspect --format '{{.Architecture}}' "${APP_IMAGE}")"
for img in "${SAVE_IMAGES[@]}"; do
  IMG_ARCH="$(docker image inspect --format '{{.Architecture}}' "${img}")"
  if [[ -n "${TARGET_ARCH}" && "${IMG_ARCH}" != "${TARGET_ARCH}" ]]; then
    echo "[build-offline] ERROR: Architecture mismatch for --arch ${TARGET_ARCH}: ${img}=${IMG_ARCH}" >&2
    exit 1
  elif [[ "${IMG_ARCH}" != "${APP_ARCH}" ]]; then
    echo "[build-offline] ERROR: Mixed-arch images detected: ${APP_IMAGE}=${APP_ARCH}, ${img}=${IMG_ARCH}" >&2
    exit 1
  fi
done
APP_ID="$(docker image inspect --format '{{.Id}}' "${APP_IMAGE}" 2>/dev/null || true)"
APP_DIGEST="$(docker image inspect --format '{{if .RepoDigests}}{{index .RepoDigests 0}}{{end}}' "${APP_IMAGE}" 2>/dev/null || true)"
APP_OCI_VER="$(docker image inspect --format '{{index .Config.Labels "org.opencontainers.image.version"}}' "${APP_IMAGE}" 2>/dev/null || true)"
echo "[build-offline] Verified image architecture: ${APP_ARCH} (image=${APP_IMAGE}, oci_version=${APP_OCI_VER:-unknown}, id=${APP_ID:-unknown}${APP_DIGEST:+, digest=${APP_DIGEST}})"

PKG_ROOT="${STAGE_DIR}/iot-hub-offline"
mkdir -p "${PKG_ROOT}/scripts" "${PKG_ROOT}/profiles" "${PKG_ROOT}/docs"

echo "[build-offline] Saving Docker images (${SAVE_IMAGES[*]}) to images.tar..."
docker save -o "${PKG_ROOT}/images.tar" "${SAVE_IMAGES[@]}"

cp "${DEPLOY_DIR}/docker-compose.yml" "${PKG_ROOT}/docker-compose.yml"
cp "${DEPLOY_DIR}/.env.example" "${PKG_ROOT}/.env.example"
sed -i 's/\r$//' "${PKG_ROOT}/.env.example"
if [[ -f "${ROOT_DIR}/README.md" ]]; then
  cp "${ROOT_DIR}/README.md" "${PKG_ROOT}/README.md"
fi
if [[ -f "${ROOT_DIR}/docs/deployment-and-operations-guide.md" ]]; then
  cp "${ROOT_DIR}/docs/deployment-and-operations-guide.md" "${PKG_ROOT}/docs/deployment-and-operations-guide.md"
fi
if [[ -f "${ROOT_DIR}/docs/USAGE.md" ]]; then
  cp "${ROOT_DIR}/docs/USAGE.md" "${PKG_ROOT}/docs/USAGE.md"
fi
if [[ -f "${ROOT_DIR}/docs/stress-test-and-capacity-report.md" ]]; then
  cp "${ROOT_DIR}/docs/stress-test-and-capacity-report.md" "${PKG_ROOT}/docs/stress-test-and-capacity-report.md"
fi

for pf in README.md low-spec-1c2g.env.example high-capacity-4c8g.env.example multi-instance.yml nginx-ha.yml nginx-ha.conf.example; do
  if [[ -f "${DEPLOY_DIR}/profiles/${pf}" ]]; then
    cp "${DEPLOY_DIR}/profiles/${pf}" "${PKG_ROOT}/profiles/${pf}"
    case "${pf}" in
      *.conf|*.conf.example|*.env.example|*.yml)
        sed -i 's/\r$//' "${PKG_ROOT}/profiles/${pf}"
        ;;
    esac
  fi
done
if [[ -f "${DEPLOY_DIR}/profiles/edge-neuronex.yml" ]]; then
  cp "${DEPLOY_DIR}/profiles/edge-neuronex.yml" "${PKG_ROOT}/profiles/edge-neuronex.yml"
  sed -i 's/\r$//' "${PKG_ROOT}/profiles/edge-neuronex.yml"
  echo "[build-offline] NOTICE: profiles/edge-neuronex.yml uses emqx/neuronex:3.5.1 (EMQ commercial license / 30-tag free tier limit; optional L3 companion only)."
fi

for sf in install.sh backup.sh restore.sh rotate-cert.sh smoke-check.sh; do
  cp "${DEPLOY_DIR}/scripts/${sf}" "${PKG_ROOT}/scripts/${sf}"
done

chmod +x "${PKG_ROOT}/scripts/"*.sh
sed -i 's/\r$//' "${PKG_ROOT}/scripts/"*.sh

BUILD_INFO_FILE="${PKG_ROOT}/BUILD_INFO.txt"
{
  echo "version=${VERSION}"
  echo "include_profiles=${INCLUDE_PROFILES}"
  echo "arch=${APP_ARCH}"
  echo "packaged_at_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  for img in "${SAVE_IMAGES[@]}"; do
    img_id="$(docker image inspect --format '{{.Id}}' "${img}" 2>/dev/null || true)"
    img_digest="$(docker image inspect --format '{{if .RepoDigests}}{{index .RepoDigests 0}}{{end}}' "${img}" 2>/dev/null || true)"
    img_oci_ver="$(docker image inspect --format '{{index .Config.Labels "org.opencontainers.image.version"}}' "${img}" 2>/dev/null || true)"
    echo "image=${img} id=${img_id:-unknown} digest=${img_digest:-none} oci_version=${img_oci_ver:-unknown}"
  done
} > "${BUILD_INFO_FILE}"
sed -i 's/\r$//' "${BUILD_INFO_FILE}"

echo "[build-offline] Packing ${OUT_TAR}..."
TAR_FLAGS=(--owner=0 --group=0 --numeric-owner)
if tar --help 2>/dev/null | grep -q -- '--sort'; then
  TAR_FLAGS=(--sort=name "${TAR_FLAGS[@]}")
fi
tar "${TAR_FLAGS[@]}" -cf - -C "${STAGE_DIR}" iot-hub-offline | gzip -n > "${OUT_TAR}"
(cd "${DIST_DIR}" && sha256sum "$(basename "${OUT_TAR}")" > "$(basename "${OUT_TAR}").sha256")

ls -lh "${OUT_TAR}" "${OUT_TAR}.sha256"
cat "${OUT_TAR}.sha256"
echo "[build-offline] Offline bundle created successfully: ${OUT_TAR}"
