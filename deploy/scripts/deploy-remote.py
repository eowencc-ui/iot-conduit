#!/usr/bin/env python3
"""
IoT-Hub v2.2.1 Cross-Platform Remote Build, Test, Deploy & E2E Pipeline.

Reads SSH and target stack settings strictly from a Git-ignored .env.deploy file
(default: deploy/.env.deploy, copied from deploy/.env.deploy.example).
Never prints passwords, tokens, or secret keys to stdout/stderr.
"""

import argparse
import base64
import datetime
import hashlib
import io
import os
import pathlib
import shlex
import subprocess
import sys
import tarfile

try:
    import paramiko
except ImportError:
    print(
        "[deploy-remote] ERROR: Missing dependency 'paramiko'. Install with: pip install paramiko",
        file=sys.stderr,
    )
    sys.exit(2)


INCLUDE_ROOTS = [
    "cmd",
    "internal",
    "tests",
    "docs",
    "Dockerfile",
    "go.mod",
    "go.sum",
    "README.md",
    "deploy/docker-compose.yml",
    "deploy/.env.example",
    "deploy/.env.deploy.example",
    "deploy/profiles",
    "deploy/scripts",
]

MANAGED_SOURCE_DIRS = ("cmd", "internal", "tests", "docs")

TEXT_EXTS = {
    ".go",
    ".mod",
    ".sum",
    ".sql",
    ".sh",
    ".py",
    ".yml",
    ".yaml",
    ".conf",
    ".example",
    ".md",
    ".js",
    ".css",
    ".html",
    ".json",
    ".txt",
}


class _WarnOnceAcceptPolicy(paramiko.MissingHostKeyPolicy):
    """Accept unknown host keys with a one-time fingerprint warning (known mismatches still fail)."""

    def __init__(self) -> None:
        self._warned: set[tuple[str, str]] = set()

    def missing_host_key(self, client: paramiko.SSHClient, hostname: str, key: paramiko.PKey) -> None:
        key_type = key.get_name()
        fp_sha256 = base64.b64encode(hashlib.sha256(key.asbytes()).digest()).decode("ascii").rstrip("=")
        token = (hostname, fp_sha256)
        if token not in self._warned:
            self._warned.add(token)
            print(
                f"[deploy-remote] WARNING: Unknown SSH host key for '{hostname}' "
                f"({key_type} SHA256:{fp_sha256}); proceeding because DEPLOY_SSH_STRICT_HOST_KEY=false. "
                f"Add the host to ~/.ssh/known_hosts or set DEPLOY_SSH_STRICT_HOST_KEY=true to enforce strict verification.",
                file=sys.stderr,
            )


def load_deploy_env(path: pathlib.Path) -> dict[str, str]:
    if not path.is_file():
        raise FileNotFoundError(
            f"Deploy config not found: {path}\n"
            f"Copy deploy/.env.deploy.example to deploy/.env.deploy (Git-ignored) and fill target credentials."
        )
    env: dict[str, str] = {}
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        v = v.strip()
        if len(v) >= 2 and ((v[0] == '"' and v[-1] == '"') or (v[0] == "'" and v[-1] == "'")):
            v = v[1:-1]
        env[k.strip()] = v
    return env


def connect_ssh(env: dict[str, str]) -> paramiko.SSHClient:
    host = env.get("DEPLOY_HOST", "").strip()
    port = int(env.get("DEPLOY_PORT", "22") or "22")
    user = env.get("DEPLOY_USER", "root").strip() or "root"
    password = env.get("DEPLOY_PASSWORD", "")
    key_raw = env.get("DEPLOY_SSH_KEY", "").strip()
    strict_raw = env.get("DEPLOY_SSH_STRICT_HOST_KEY", os.environ.get("DEPLOY_SSH_STRICT_HOST_KEY", "false")).strip().lower()
    strict_host_key = strict_raw in ("1", "true", "yes", "on")

    if not host or host.startswith("<"):
        raise ValueError("DEPLOY_HOST in .env.deploy must be configured with the target host IP/domain.")

    key_path = os.path.expanduser(key_raw) if key_raw else ""
    key_exists = bool(key_path and os.path.isfile(key_path))

    client = paramiko.SSHClient()
    client.load_system_host_keys()
    if strict_host_key:
        client.set_missing_host_key_policy(paramiko.RejectPolicy())
    else:
        client.set_missing_host_key_policy(_WarnOnceAcceptPolicy())

    connect_kwargs: dict[str, object] = {
        "hostname": host,
        "port": port,
        "username": user,
        "timeout": 20,
    }
    if key_exists:
        connect_kwargs["key_filename"] = key_path
    if password and not password.startswith("change_me_"):
        connect_kwargs["password"] = password
    elif not key_exists:
        raise ValueError("Either a valid DEPLOY_SSH_KEY file or DEPLOY_PASSWORD is required in .env.deploy.")

    client.connect(**connect_kwargs)
    return client


def run_remote(client: paramiko.SSHClient, cmd: str, label: str, timeout: int = 300) -> int:
    print(f"[deploy-remote] >>> {label}", flush=True)
    _, stdout, stderr = client.exec_command(cmd, timeout=timeout)
    out = stdout.read().decode("utf-8", "replace")
    err = stderr.read().decode("utf-8", "replace")
    rc = stdout.channel.recv_exit_status()
    if out:
        print(out.rstrip(), flush=True)
    if err:
        print(err.rstrip(), file=sys.stderr, flush=True)
    if rc != 0:
        print(f"[deploy-remote] FAILED: {label} (exit={rc})", file=sys.stderr, flush=True)
    return rc


def build_clean_tarball(hub_root: pathlib.Path) -> tuple[bytes, int]:
    buf = io.BytesIO()
    count = 0
    with tarfile.open(fileobj=buf, mode="w:gz") as tf:
        for rel in INCLUDE_ROOTS:
            p = hub_root / rel
            if not p.exists():
                continue
            files = [p] if p.is_file() else sorted(x for x in p.rglob("*") if x.is_file())
            for fp in files:
                rel_posix = fp.relative_to(hub_root).as_posix()
                if "__pycache__" in fp.parts or rel_posix.endswith(".pyc"):
                    continue
                if rel_posix in ("deploy/.env", "deploy/.env.deploy"):
                    continue
                data = fp.read_bytes()
                if fp.suffix.lower() in TEXT_EXTS or fp.name in (
                    "Dockerfile",
                    ".env.example",
                    ".env.deploy.example",
                ):
                    data = data.replace(b"\r\n", b"\n")
                ti = tarfile.TarInfo(name=rel_posix)
                ti.size = len(data)
                is_exec = rel_posix.endswith(".sh") or (
                    rel_posix.startswith("tests/") and rel_posix.endswith(".py")
                )
                ti.mode = 0o755 if is_exec else 0o644
                tf.addfile(ti, io.BytesIO(data))
                count += 1
    return buf.getvalue(), count


def step_sync(client: paramiko.SSHClient, hub_root: pathlib.Path, remote_dir: str) -> int:
    tar_bytes, count = build_clean_tarball(hub_root)
    print(f"[deploy-remote] >>> Packing {count} files ({len(tar_bytes)} bytes) -> {remote_dir}", flush=True)
    sftp = client.open_sftp()
    tmp_tar = f"/tmp/iot-hub-sync-{os.getpid()}.tar.gz"
    try:
        with sftp.file(tmp_tar, "wb") as rf:
            rf.write(tar_bytes)
    finally:
        sftp.close()

    q_dir = shlex.quote(remote_dir)
    q_tar = shlex.quote(tmp_tar)
    clean_dirs = " ".join(shlex.quote(f"{remote_dir.rstrip('/')}/{d}") for d in MANAGED_SOURCE_DIRS)
    cmd = (
        f"set -euo pipefail; "
        f"trap 'rm -f {q_tar}' EXIT; "
        f"mkdir -p {q_dir}; "
        f"rm -rf {clean_dirs}; "
        f"tar -xzf {q_tar} -C {q_dir}; "
        f"chmod +x {q_dir}/deploy/scripts/*.sh"
    )
    return run_remote(client, cmd, f"Extract code into {remote_dir}", timeout=60)


def step_test(client: paramiko.SSHClient, remote_dir: str) -> int:
    q_mount = shlex.quote(f"{remote_dir}:/src")
    cmd = (
        f"docker run --rm "
        f"-v {q_mount} "
        f"-v iothub-gomodcache:/go/pkg/mod "
        f"-w /src "
        f"-e GOPROXY=https://proxy.golang.org,direct "
        f"-e GOSUMDB=sum.golang.org "
        f"golang:1.24.2-bookworm "
        f"sh -c 'go vet ./... && go test -race -count=1 ./...'"
    )
    return run_remote(client, cmd, "Remote go vet & go test -race", timeout=300)


def get_local_build_metadata(hub_root: pathlib.Path | None = None) -> tuple[str, str]:
    git_commit = "dev"
    cwd = str(hub_root) if hub_root is not None else str(pathlib.Path(__file__).resolve().parents[2])
    try:
        out = subprocess.check_output(
            ["git", "rev-parse", "--short", "HEAD"],
            cwd=cwd,
            stderr=subprocess.DEVNULL,
            text=True,
            timeout=5,
        ).strip()
        if out:
            git_commit = out
    except Exception:
        pass
    build_time = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return git_commit, build_time


def step_deploy(client: paramiko.SSHClient, env: dict[str, str], hub_root: pathlib.Path | None = None) -> int:
    remote_dir = env.get("DEPLOY_REMOTE_DIR", "/opt/iot-conduit").strip()
    proj = env.get("DEPLOY_COMPOSE_PROJECT", "iot-conduit").strip() or "iot-conduit"
    remote_env = env.get("DEPLOY_ENV_FILE", f"{remote_dir}/deploy/.env").strip()
    switch_sh = env.get("DEPLOY_SWITCH_SCRIPT", "").strip()

    git_commit, build_time = get_local_build_metadata(hub_root)
    q_app_ver = shlex.quote("APP_VERSION=v2.2.1")
    q_git_commit = shlex.quote(f"GIT_COMMIT={git_commit}")
    q_build_time = shlex.quote(f"BUILD_TIME={build_time}")

    q_deploy_dir = shlex.quote(f"{remote_dir}/deploy")
    q_proj = shlex.quote(proj)
    q_env = shlex.quote(remote_env)
    q_switch = shlex.quote(switch_sh) if switch_sh else ""

    rollout = (
        f"{q_switch} phase2"
        if switch_sh
        else f"docker compose -p {q_proj} -f docker-compose.yml --env-file {q_env} up -d --no-build"
    )
    cmd = (
        f"set -euo pipefail\n"
        f"cd {q_deploy_dir}\n"
        f"docker compose -p {q_proj} -f docker-compose.yml --env-file {q_env} build "
        f"--build-arg {q_app_ver} --build-arg {q_git_commit} --build-arg {q_build_time} iot-hub\n"
        f"{rollout}\n"
        f"set -a; source {q_env}; set +a\n"
        f"PG_SVC=postgres\n"
        f"PG_FALLBACK=\"${{PG_CONTAINER:-iot-hub-postgres}}\"\n"
        f"if [[ \"${{IOT_PG_DSN:-}}\" == *\"@timescaledb:\"* ]]; then\n"
        f"  PG_SVC=timescaledb\n"
        f"  PG_FALLBACK=\"${{TSDB_CONTAINER:-iot-hub-timescaledb}}\"\n"
        f"fi\n"
        f"PG_TARGET=\"$(docker compose -p {q_proj} -f docker-compose.yml --env-file {q_env} ps -q \"$PG_SVC\" 2>/dev/null | head -n 1 || true)\"\n"
        f"if [[ -z \"$PG_TARGET\" ]]; then PG_TARGET=\"$PG_FALLBACK\"; fi\n"
        f"docker exec -e \"PGPASSWORD=${{PG_PASSWORD:-}}\" \"$PG_TARGET\" "
        f"psql -U \"${{PG_USER:-iothub}}\" -d \"${{PG_DB:-iot_hub}}\" -t -A "
        f"-c \"SELECT version || '|' || name FROM sys_schema_migrations ORDER BY version;\"\n"
    )
    return run_remote(client, cmd, f"Build iot-hub:v2.2.1 (commit={git_commit}, built={build_time}) & deploy {proj}", timeout=420)


def step_verify(client: paramiko.SSHClient, env: dict[str, str]) -> int:
    remote_dir = env.get("DEPLOY_REMOTE_DIR", "/opt/iot-conduit").strip()
    remote_env = env.get("DEPLOY_ENV_FILE", f"{remote_dir}/deploy/.env").strip()
    q_script = shlex.quote(f"{remote_dir}/tests/verify_v2_phase2.py")
    q_env = shlex.quote(remote_env)
    cmd = f"python3 {q_script} --env-file {q_env}"
    return run_remote(client, cmd, "Core Phase 2 E2E (verify_v2_phase2.py)", timeout=180)


def step_verify_profiles(client: paramiko.SSHClient, env: dict[str, str]) -> int:
    remote_dir = env.get("DEPLOY_REMOTE_DIR", "/opt/iot-conduit").strip()
    q_script = shlex.quote(f"{remote_dir}/tests/verify_v2_phase2_profiles.py")
    cmd = f"python3 {q_script} --profile all"
    return run_remote(client, cmd, "Isolated Profiles E2E (TimescaleDB + NanoMQ Cluster)", timeout=420)


def step_status(client: paramiko.SSHClient, env: dict[str, str]) -> int:
    remote_dir = env.get("DEPLOY_REMOTE_DIR", "/opt/iot-conduit").strip()
    proj = env.get("DEPLOY_COMPOSE_PROJECT", "iot-conduit").strip() or "iot-conduit"
    remote_env = env.get("DEPLOY_ENV_FILE", f"{remote_dir}/deploy/.env").strip()
    switch_sh = env.get("DEPLOY_SWITCH_SCRIPT", "").strip()

    q_deploy_dir = shlex.quote(f"{remote_dir}/deploy")
    q_proj = shlex.quote(proj)
    q_env = shlex.quote(remote_env)

    if switch_sh:
        q_switch = shlex.quote(switch_sh)
        cmd = (
            f"set -euo pipefail\n"
            f"cd {q_deploy_dir}\n"
            f"if [[ -f {q_env} ]]; then set -a; source {q_env}; set +a; fi\n"
            f"HUB_TARGET=\"$(docker compose -p {q_proj} -f docker-compose.yml --env-file {q_env} ps -q iot-hub 2>/dev/null | head -n 1 || true)\"\n"
            f"if [[ -z \"$HUB_TARGET\" ]]; then HUB_TARGET=\"${{IOT_HUB_CONTAINER:-iot-hub}}\"; fi\n"
            f"for _ in $(seq 1 15); do "
            f"  docker inspect \"$HUB_TARGET\" --format '{{{{.State.Health.Status}}}}' 2>/dev/null | grep -qx 'healthy' && break; "
            f"  sleep 1; "
            f"done; "
            f"{q_switch} status"
        )
    else:
        cmd = (
            f"set -euo pipefail\n"
            f"cd {q_deploy_dir}\n"
            f"if [[ -f {q_env} ]]; then set -a; source {q_env}; set +a; fi\n"
            f"docker compose -p {q_proj} -f docker-compose.yml --env-file {q_env} ps\n"
            f"HUB_TARGET=\"$(docker compose -p {q_proj} -f docker-compose.yml --env-file {q_env} ps -q iot-hub 2>/dev/null | head -n 1 || true)\"\n"
            f"if [[ -z \"$HUB_TARGET\" ]]; then HUB_TARGET=\"${{IOT_HUB_CONTAINER:-iot-hub}}\"; fi\n"
            f"DPORT=\"$(docker port \"$HUB_TARGET\" 8088/tcp 2>/dev/null | head -n 1 || true)\"\n"
            f"if [[ -n \"$DPORT\" ]]; then\n"
            f"  ADMIN_PORT=\"${{DPORT##*:}}\"\n"
            f"else\n"
            f"  BIND_VAL=\"${{NGINX_ADMIN_BIND:-${{IOT_HUB_1_ADMIN_BIND:-${{ADMIN_PORT_BIND:-8088}}}}}}\"\n"
            f"  ADMIN_PORT=\"${{BIND_VAL##*:}}\"\n"
            f"fi\n"
            f"curl -fsS \"http://127.0.0.1:${{ADMIN_PORT}}/api/v1/healthz\"\n"
        )
    return run_remote(client, cmd, "Check remote stack status", timeout=60)


def main() -> int:
    script_path = pathlib.Path(__file__).resolve()
    hub_root = script_path.parents[2]
    default_env = hub_root / "deploy" / ".env.deploy"

    parser = argparse.ArgumentParser(description="IoT-Hub v2.2.1 Remote Deployment & Verification Runner")
    parser.add_argument("--env-file", default=str(default_env), help="Path to Git-ignored .env.deploy file")
    parser.add_argument("--sync", action="store_true", help="Sync source, deploy configs, scripts, docs to remote")
    parser.add_argument("--test", action="store_true", help="Run go vet & go test -race remotely in Docker")
    parser.add_argument("--deploy", action="store_true", help="Build iot-hub:v2.2.1 and roll out target stack")
    parser.add_argument("--verify", action="store_true", help="Run verify_v2_phase2.py against active stack")
    parser.add_argument("--verify-profiles", action="store_true", help="Run verify_v2_phase2_profiles.py --profile all")
    parser.add_argument("--status", action="store_true", help="Show active remote stack status and /healthz")
    parser.add_argument("--all", action="store_true", help="Run --sync --test --deploy --verify --verify-profiles --status")
    args = parser.parse_args()

    if not any([args.sync, args.test, args.deploy, args.verify, args.verify_profiles, args.status, args.all]):
        parser.print_help()
        return 1

    if args.all:
        args.sync = args.test = args.deploy = args.verify = args.verify_profiles = args.status = True

    env = load_deploy_env(pathlib.Path(args.env_file))
    remote_dir = env.get("DEPLOY_REMOTE_DIR", "/opt/iot-conduit").strip()

    client = connect_ssh(env)
    try:
        if args.sync and step_sync(client, hub_root, remote_dir) != 0:
            return 1
        if args.test and step_test(client, remote_dir) != 0:
            return 1
        if args.deploy and step_deploy(client, env, hub_root) != 0:
            return 1
        if args.verify and step_verify(client, env) != 0:
            return 1
        if args.verify_profiles and step_verify_profiles(client, env) != 0:
            return 1
        if args.status and step_status(client, env) != 0:
            return 1
    finally:
        client.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
