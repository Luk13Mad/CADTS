# CADTS Hosted Deployment & Configuration Reference

This directory packages Kubernetes manifests, configuration references, and an application-level smoke fixture for independently runnable CADTS hosted workloads: `migrate`, `api`, `worker`, and the optional `reference-provider`.

## 1. Container Build

`Dockerfile` compiles the Angular workbench from `web/src/` (`node:22.12`) and the Go workloads (`golang:1.27.4`, pinned to [go.mod](../go.mod)) into a non-root distroless image (`UID 65532`) compatible with `readOnlyRootFilesystem: true` plus an ephemeral `/tmp` mount:

```sh
docker build -t cadts:v1 .
```

All durable metadata, payloads, and provider artifacts live in PostgreSQL (`CADTS_DB_DSN_FILE`), S3-compatible object storage (`CADTS_STORAGE_*`), and external model providers — never local container disk.

## 2. Configuration Reference

| Variable | Workload | Description |
| --- | --- | --- |
| `CADTS_PROFILE` | All | `hosted` for multi-instance PostgreSQL/S3/OIDC, or `local` |
| `CADTS_LISTEN` | `api`, `reference-provider` | Bind address (`:8080`) |
| `CADTS_ALLOW_NON_LOOPBACK` | All | `true` inside containers/pods |
| `CADTS_READINESS_TIMEOUT_SEC` | `api`, `worker`, `reference-provider` | Bounded dependency check timeout for `/readyz` (default `2`) |
| `CADTS_DRAIN_TIMEOUT_SEC` | `worker` | Grace period for in-flight jobs to finish cleanly after `SIGTERM` while maintaining leases (default `30` hosted) |
| `CADTS_WORKER_HEALTH_ADDRESS` | `worker` | Internal bind address (e.g. `:9091`) exposing worker `/healthz`, `/readyz`, `/metrics` |
| `CADTS_DB_DRIVER` / `CADTS_DB_DSN_FILE` | `migrate`, `api`, `worker` | `postgres` + secret file containing Postgres DSN |
| `CADTS_STORAGE_DRIVER` / `CADTS_STORAGE_ENDPOINT` / `CADTS_STORAGE_BUCKET` / `CADTS_STORAGE_PREFIX` / `CADTS_STORAGE_FORCE_PATH_STYLE` / `CADTS_STORAGE_CREDENTIALS_FILE` | `api`, `worker`, `reference-provider` | S3-compatible store for payloads and shared `reference-provider` artifacts |
| `CADTS_IDENTITY_MODE` / `CADTS_OIDC_*` | `api`, `worker`, `reference-provider` | OIDC issuer, client ID/secret, redirect URL, audience, token endpoint, encrypted `SessionSecretFile`/`GrantSecretFile` |
| `CADTS_PUBLIC_ORIGIN` / `CADTS_TRUSTED_PROXIES` | `api` | Public HTTPS origin and ingress CIDR trust list for `X-Forwarded-*` |
| `CADTS_BASE_URL` / `CADTS_TOKEN` | `cadts client` | CLI / scientist-agent base URL and user OIDC bearer token |

## 3. Probes, Draining & Rolling Order

- **Liveness (`/healthz`)**: returns `200 OK` independently of transient database/S3 outages so pods are not crash-looped during short dependency blips.
- **Readiness (`/readyz`)**:
  - `api`: verifies PostgreSQL schema version (`postgres.CheckSchema`) + S3 reachability (`S3Store.Ping`), and returns `503` immediately once shutdown draining starts.
  - `worker` (on `CADTS_WORKER_HEALTH_ADDRESS`): verifies PostgreSQL + S3 + admission state; flips to `503` on `SIGTERM`, stops claiming new jobs immediately, and lets active jobs finish and checkpoint within `CADTS_DRAIN_TIMEOUT_SEC` (`terminationGracePeriodSeconds` is sized >= `CADTS_DRAIN_TIMEOUT_SEC + 15s`).
  - `reference-provider`: verifies S3 `S3ArtifactStore.Ping` so multiple stateless replicas share fitted handles via conditional `If-None-Match: *` writes.
- **Rolling order:** Run `deploy/k8s/migrate-job.yaml` first (`cadts migrate`), wait for completion, then roll `reference-provider` (if used), `api`, and `worker` independently.

## 4. Application Smoke Fixture

Once the hosted ingress/service endpoints are reachable with a valid OIDC bearer token:

```sh
python3 deploy/smoke/hosted_smoke.py \
  --base-url https://cadts.example.com \
  --token "$CADTS_TOKEN" \
  --provider-health-urls http://reference-a:8080,http://reference-b:8080
```
