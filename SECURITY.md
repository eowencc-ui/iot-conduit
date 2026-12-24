# Security Policy

## Reporting a Vulnerability

If you discover a security vulnerability in **IoT Conduit**, please **do not** open a public issue with exploit details.

Instead, report it privately via GitHub Security Advisories on this repository, or contact the maintainer listed in the repository profile. Include:

- A description of the vulnerability and affected version/component
- Steps to reproduce or a minimal proof of concept
- Any potential impact and suggested mitigation (if known)

## Production Hardening Checklist

When deploying IoT Conduit (`iot-hub`) in production:

- **Disable Dev Mode**: Keep `IOT_DEV_MODE=false` (default). Production startup fails closed if `IOT_MASTER_KEY` is missing or if `admin123` / `change_me_*` placeholder credentials remain.
- **Unique Secrets**: Generate high-entropy random values for `PG_PASSWORD`, `IOT_READER_PASSWORD`, `IOT_MASTER_KEY`, `IOT_ADMIN_PASSWORD`, and `IOT_ADMIN_API_TOKEN`. Keep `deploy/.env` at mode `0600` and never commit it.
- **TLS & PQC**: Enable TLS for MQTTS (`:8883`), HTTPS (`:8443`), and optional TCP TLS (`IOT_TCP_TLS_ADDR`). Go 1.24 hybrid post-quantum key exchange (`X25519MLKEM768`) is enabled by default (`IOT_TLS_PQC_ENABLED=true`). Rotate certificates without downtime via `bash deploy/scripts/rotate-cert.sh`.
- **Container Hardening**: Default Compose stacks run `iot-hub` (and `nginx-ha`) as non-root with `read_only: true`, `cap_drop: [ALL]`, and PostgreSQL isolated on `backend-db-net`.
- **SSRF Protection**: Keep `IOT_ALLOW_LOOPBACK_SINKS=false` in production so outbound sinks cannot probe loopback or cloud metadata endpoints.
- **Trusted Proxies**: When running behind Nginx HA or a load balancer, set `IOT_TRUSTED_PROXIES` explicitly to your proxy CIDRs so rate limiting and audit logs record accurate client IPs.
- **Least-Privilege Read Access**: Grant external BI/dashboard readers access through the read-only `iot_reader` role (views `v_*`), never the primary database owner account.
- **Third-Party Profile Licenses**: Core `iot-hub` + `postgres:16.8-alpine` + `mochi-mqtt` are open source. Optional `timescaledb` compression/retention policies use TSL (private self-hosted only), and optional `edge-neuronex.yml` uses EMQ commercial licensing (30-tag free tier).
