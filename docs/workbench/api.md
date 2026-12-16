# Workbench HTTP API (`internal/workbench/api.go`)

Mirrors [internal/workbench/api.go](../../internal/workbench/api.go) and [internal/workbench/origin.go](../../internal/workbench/origin.go).

## Routes

All routes under `P = /api/v1/projects/{project}` pass through `withUser`, which sets `Cache-Control: no-store`, validates non-`GET`/`HEAD` `Origin` headers via `API.Origin.Allows(r)` (supporting an explicit `PublicOrigin` or `TrustedProxyCIDRs` `X-Forwarded-Proto`/`X-Forwarded-Host` headers in addition to direct loopback/TLS matching), and calls `API.Identify(r)`. All persistence and membership-checked transactions go through `API.Repo` (`APIRepository`). Decoded JSON request bodies are capped at `16 MiB` with `DisallowUnknownFields()`.

| Method & Path | Required Policy (`internal/application`) | Behavior |
| --- | --- | --- |
| `GET /api/v1/session` | Authenticated user | Returns `User`, visible `Projects`, and sorted `Connections` |
| `GET /api/v1/catalog` | Authenticated user | Returns the server's active `CatalogSnapshot` (`models` and `operations` descriptors with versions, ordered `arguments`, and `results`) |
| `POST /api/v1/projects` | Authenticated user | Creates a new project (`201`) and grants the caller `RoleOwner` |
| `GET P` | `ActionPredict` | Returns bounded/paginated `ProjectView` (supports optional `jobsLimit`, `jobsCursor`, `versionsLimit`, `versionsCursor`; lightweight dataset summaries without numeric `Tables`; omits datasets and draft `Spec`/`Revision` for `Consumer`; filters `Jobs` via `CanViewJob`) |
| `POST P/compile` | `CompileTwin` (`ActionTrain`) | Compiles authored DAG against catalog and returns `CompiledPlan` |
| `POST P/twins`, `PUT P/twins/{twin}` | `ActionTrain` | Validates non-blank name and `DAGSpec`; `PUT` requires matching `Revision` (`409` on conflict) |
| `DELETE P/twins/{twin}` | `ActionTrain` | Deletes a saved twin along with its versions, job history, and checkpoint files (`204`); returns `409` if any job for the twin is `queued` or `running` |
| `POST P/datasets` | `ActionTrain` | Validates non-blank names and tables via `Batch.Validate()` and stores immutable snapshot (`201`) |
| `GET P/datasets/{dataset}` | `ActionTrain` | Returns full `Dataset` tables on demand (`404` if missing, `403` for `Consumer`) |
| `DELETE P/datasets/{dataset}` | `ActionTrain` | Deletes an unused dataset snapshot (`204`); returns `409` if referenced by any trained version or active (`queued`/`running`/`awaiting_authorization`) training job |
| `POST P/twins/{twin}/training-preview` | `ActionTrain` | Compiles spec, checks `0..10000` replicates & connections, returns `[]EdgeAlignment` |
| `POST P/twins/{twin}/train` | `ActionTrain` | Runs `checkTraining`, queues `train` job (`Total = len(Mappings)*(Replicates+1)`), returns `202`; honors optional `Idempotency-Key` header scoped to `(project, user, train)` (`409` on digest mismatch, `400` if > 256 chars) |
| `POST P/twins/{twin}/predict` | `ActionPredict` | Pins `VersionID`, synchronously validates targets, external inputs, level & replicates via `Manifest.ValidatePrediction`, sets `Total = ReplicateCount` (or `1`), returns `202`; honors optional `Idempotency-Key` header scoped to `(project, user, predict)` (`409` on digest mismatch) |
| `GET P/jobs/{job}` | `CanViewJob` | Returns `jobView` including `Result` (`IntervalPrediction`) when present (`404` if unauthorized) |
| `POST P/jobs/{job}/cancel` | `CanViewJob` | Marks `queued`, `running`, or `awaiting_authorization` job as `cancelled` (`409` if finished) and cleans up checkpoint file |
| `POST P/jobs/{job}/reauthorize` | `CanViewJob` + initiator | Requeues `awaiting_authorization` job (`409` otherwise) |
| `POST P/jobs/{job}/retry` | `CanViewJob` + initiator | Requeues `failed` job (`409` otherwise, or if a training job's dataset was deleted) |
| `GET P/members` | `ActionManageMembers` (`RoleOwner`) | Lists current project members and roles sorted by user ID |
| `PUT P/members/{member}` | `ValidateMembershipChange` (`RoleOwner`) | Updates or removes member role while preserving at least one `Owner` |

## Request & Authorization Flow

```mermaid
flowchart TD
    Req["HTTP Request"] --> Origin{"Non-GET with\nOrigin header?"}
    Origin -->|"scheme/host mismatch"| F403["403 Forbidden"]
    Origin -->|"ok"| Auth["Identify(r)"]
    Auth -->|"error / empty"| U401["401 Unauthorized"]
    Auth -->|"userID"| Role["internal/application\nAuthorize / CanViewJob"]
    Role -->|"denied"| Deny["403 Forbidden or\n404 Not Found (job)"]
    Role -->|"permitted"| Mutate["Validate & update Store"]
    Mutate -->|"revision/state conflict"| C409["409 Conflict"]
    Mutate -->|"ok"| Resp["200 / 201 / 202 / 204"]
```
