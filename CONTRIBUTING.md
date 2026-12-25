# Contributing to IoT Conduit

Thank you for your interest in contributing to **IoT Conduit** (core binary/service: `iot-hub`).

Start with the [Usage Guide](docs/USAGE.md). The default local stack is Minimal Standalone: `iot-hub` plus plain PostgreSQL 16. TimescaleDB and HA overlays are opt-in.

## Development Environment

- **Go** `1.24.0+` (core service and benchmark CLI)
- **Python** `3.10+` (optional, for end-to-end verification suites in `tests/`)
- **Docker** & **Docker Compose v2** (optional, for full-stack and profile testing)
- **Node.js** `18+` (optional, for Web Console JS syntax checks)

## Local Checks Before Opening a PR

Run the standard Go static analysis and race-detector test suite:

```bash
go vet ./...
go test -race -count=1 ./...
```

For changes touching Web Admin Console assets (`internal/admin/static/`):

```bash
node --check internal/admin/static/app.js
for f in internal/admin/static/js/*.js; do node --check "$f"; done
```

For changes touching Python verification suites (`tests/`) or `deploy/scripts/deploy-remote.py`:

```bash
python -m py_compile deploy/scripts/deploy-remote.py tests/*.py
```

## Coding Conventions

- Keep changes minimal, focused, and well-tested.
- Keep all code, comments, UI copy, documentation, and commit messages in **English**.
- Preserve existing compatibility contracts (env var names `IOT_*`, HTTP API paths `/api/v1/...`, database schema `sys_*`, and `iot_reader` least-privilege boundaries).
- Never commit secrets, `.env` files, `.env.deploy` files, private TLS keys, or real production host credentials.
- For database schema changes, add a new numbered migration under `internal/migrations/sql/` rather than modifying an already-released migration file.

## Submitting Changes

1. Fork the repository and create a topic branch from `main`.
2. Make your changes and add or update unit tests (and E2E checks if applicable).
3. Run the relevant checks above and summarize the results in your pull request description.
4. Keep pull requests under the project's [MIT License](LICENSE).
