# Background Job Runner (`internal/workbench/jobs.go`)

Mirrors [internal/workbench/jobs.go](../../internal/workbench/jobs.go).

## Lifecycle & Concurrency

`Runner` runs `max(Workers, 1)` worker goroutines woken immediately by `Repo.WaitForJob(ctx)` whenever work is available (falling back to `PollInterval`):

1. **`ClaimJob`:** Atomically claims the lowest-sequence eligible `queued` (or expired-lease `running`) job for `WorkerID` with `LeaseTTL`, incrementing `Attempt`.
2. **Heartbeat, lease & revocation guard (`run`):** While a job is active, a `HeartbeatInterval` ticker calls `Repo.RenewJob`, cancelling `jobCtx` immediately if the lease was lost, ownership moved, `Attempt` changed, or `application.Authorize` fails.
3. **Checkpoint- and cache-aware `jobTransport`:** Wraps `Runner.Transport` per job (scoped to a single caller):
   * `Fit`: Calls `Repo.GetFitCheckpoint` first. On a cache hit, verifies `ConnectionID` and returns the saved `FitHandle`. On a miss, calls `Runner.Transport.Fit`, checks `ctx.Err()`, and records via `Repo.RecordFitCheckpoint`.
   * `ResidualScales`: Calls `Repo.RenewJob` and caches scales per `FitHandle` within the job (safe for OBO caller authorization since each job belongs to one caller).
   * `Mean`, `SampleObserved`: Call `Repo.RenewJob` before forwarding to `Runner.Transport`.
4. **Pluggable engine & parallel interval progress:** `r.train` and `r.predict` delegate to `Runner.Engine` (defaulting to `execution.DefaultEngine()`), load immutable inputs via `Repo.LoadDataset` / `Repo.LoadVersion`, pass `ReplicateWorkers`, and report progress via `Repo.RecordProgress`.
5. **Fenced publication (`CompleteJob`):** Persists immutable `Version.Manifest` / `Job.Result` blobs into `PayloadStore` and commits metadata atomically only if `Attempt`, `WorkerID`, and project authorization still match:
   * `remote.ErrReauthorization` -> `awaiting_authorization`
   * any other error -> `failed`
   * success -> `succeeded`, publishing `s.Versions[version.ID]` (clearing `current.Fits = nil`) or attaching `current.Result`, then removing `checkpoints/<jobID>.jsonl`.

## Job State Machine

```mermaid
flowchart LR
    Q["queued"] -->|"Runner.claim()\nAttempt++"| R["running"]
    R -->|"Replicate/Fit succeeds"| S["succeeded\n(Version or Result published;\ncheckpoint cleaned)"]
    R -->|"ErrReauthorization"| W["awaiting_authorization\n(Checkpoints preserved)"]
    R -->|"Error or role revoked"| F["failed\n(Checkpoints preserved)"]
    Q -->|"POST /cancel"| C["cancelled"]
    R -->|"POST /cancel"| C
    W -->|"POST /cancel"| C
    W -->|"POST /reauthorize"| Q
    F -->|"POST /retry"| Q
    R -.->|"Process restart:\nOpenStore()" .-> Q
```
