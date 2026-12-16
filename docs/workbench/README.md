# `internal/workbench`

Mirrors [internal/workbench/](../../internal/workbench) (`repository.go`, `payload.go`, `store.go`, `store_repo.go`, `origin.go`, `api.go`, `jobs.go`). This package defines the repository and immutable payload-store contracts (`APIRepository`, `WorkerRepository`, `PayloadStore`), the local `Store` adapter with append-only fit checkpointing, proxy-aware `OriginPolicy`, the `/api/v1` HTTP API, and the leased background job `Runner`.

## Files in This Package

| Doc | Source File | Responsibility |
| --- | --- | --- |
| *(this file)* | [repository.go](../../internal/workbench/repository.go), [payload.go](../../internal/workbench/payload.go), [store.go](../../internal/workbench/store.go), [store_repo.go](../../internal/workbench/store_repo.go) | `APIRepository` & `WorkerRepository` contracts, `PayloadStore` (`LocalPayloadStore` & `MemoryPayloadStore`), exclusive `.lock`, atomic JSON snapshot (`state.json`), append-only `checkpoints/<jobID>.jsonl`, crash recovery |
| [api.md](api.md) | [api.go](../../internal/workbench/api.go), [origin.go](../../internal/workbench/origin.go) | `/api/v1` routes, `OriginPolicy` / identity middleware, `application` RBAC checks, validation, job enqueue/control via `APIRepository` |
| [jobs.md](jobs.md) | [jobs.go](../../internal/workbench/jobs.go) | Event-driven worker pool, leased `ClaimJob` / `RenewJob`, `jobTransport` checkpoints & scale cache, `CompleteJob` via `WorkerRepository` |

## Local Snapshot Store & Append-Only Checkpoints (`store.go`)

`Store` owns an in-memory `state` struct protected by a `sync.Mutex`, fenced across processes by `syscall.Flock` on `<dir>/.lock`, and notifies workers on a buffered channel whenever work enters `queued`:

* **Crash recovery on `OpenStore`:** Loads `state.json`, initializes any `null` maps, replays any `checkpoints/<jobID>.jsonl` files into active jobs, and resets any `running` jobs to `queued` (`Phase = "recovering"`). If no jobs need recovery, `state.json` is not rewritten.
* **O(1) fit checkpoints (`recordFit`):** Appends one JSON line to `checkpoints/<jobID>.jsonl` and syncs it without rewriting `state.json`. Checkpoint files are removed once a job succeeds or is cancelled.
* **Atomic `update(change)`:** Used for transactional state changes (twins, datasets, enqueue, claim, publish, cancel, retry, membership). Clones `s.data` via JSON round-trip, applies `change(&next)`, writes temp file + `Sync()` + `os.Rename`, updates `s.data`, and signals workers if any job is `queued`.

```mermaid
flowchart TD
    Open["OpenStore(directory)"] --> Lock["flock(LOCK_EX | LOCK_NB) on .lock"]
    Lock -->|"locked by another process"| Fail["Fail fast"]
    Lock -->|"acquired"| Read["Read state.json & replay checkpoints/*.jsonl"]
    Read --> Recover{"Any 'running' jobs?"}
    Recover -->|"yes"| Reset["Reset to 'queued' (phase: recovering) & write state.json"]
    Recover -->|"no"| Ready["Store ready (signal workers if queued)"]
    Reset --> Ready

    Fit["Store.recordFit()"] --> Append["Append 1 JSON line to checkpoints/<jobID>.jsonl + Sync"]
    Mutate["Store.update(change)"] --> Clone["Clone s.data -> apply change"]
    Clone --> Atomic["Write temp .state-* -> Sync -> os.Rename to state.json"]
```
