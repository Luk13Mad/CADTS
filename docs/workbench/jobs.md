# Background Job Runner (`internal/workbench/jobs.go`)

Mirrors [internal/workbench/jobs.go](../../internal/workbench/jobs.go).

## Lifecycle & Concurrency

`Runner` runs `max(Workers, 1)` worker goroutines woken immediately by `Repo.WaitForJob(ctx)` whenever work is available (falling back to `PollInterval`):

1. **`ClaimJob`:** Atomically claims the lowest-sequence eligible `queued` job (`NextEligibleAt` unset or elapsed) or expired-lease `running` job for `WorkerID` with `LeaseTTL`, incrementing `Attempt`.
2. **Heartbeat, lease & revocation guard (`run`):** While a job is active, a `HeartbeatInterval` ticker calls `Repo.RenewJob`, cancelling `jobCtx` immediately if the lease was lost, ownership moved, `Attempt` changed, or `application.Authorize` fails.
3. **Per-connection concurrency & checkpoint-aware `jobTransport`:** Wraps `Runner.Transport` per job (scoped to a single caller) and enforces `PerConnectionLimit` (default `4`) via a worker-wide semaphore per `ConnectionID`:
   * `Fit`: Calls `Repo.GetFitCheckpoint` first. On a cache hit, verifies `ConnectionID` and returns the saved `FitHandle`. On a miss, acquires a per-connection slot, calls `Runner.Transport.Fit`, checks `ctx.Err()`, and records via `Repo.RecordFitCheckpoint`.
   * `Mean`, `SampleObserved`, `ResidualScales`: Rate-limit lease checks to `HeartbeatInterval` (`check`), acquire a per-connection slot, and cache `ResidualScales` per `FitHandle` within the job.
4. **Pluggable engine & throttled interval progress:** `r.train` and `r.predict` delegate to `Runner.Engine` (defaulting to `execution.DefaultEngine()`), load immutable inputs via `Repo.LoadDataset` / `Repo.LoadVersion`, pass `ReplicateWorkers`, and report progress via `Repo.RecordProgress` (throttled when `HeartbeatInterval >= 1s` so large interval runs do not flood PostgreSQL).
5. **Transient error classification & fenced publication (`CompleteJob`):**
   * `classifyRetryable` retries only `remote.IsRetryable` (`408`, `429`, `5xx`, transport errors) and `context.DeadlineExceeded`, never retrying `remote.ErrReauthorization`, `application.ErrForbidden`, `model.ErrInvalidInput`/`ErrNotFound`/`ErrConflict`, `ErrStaleJob`, or `context.Canceled`.
   * Up to `MaxRetries` (default `3`), transient failures compute exponential backoff (`RetryBaseDelay`, `RetryMaxDelay`, honoring `ProviderError.RetryAfter`) and transition the job back to `queued` (`Phase: "retrying"`, `RetryCount++`, `NextEligibleAt`) while preserving fit checkpoints.
   * `CompleteJob` persists immutable `Version.Manifest` / `Job.Result` blobs into `PayloadStore` and commits metadata atomically only if `Attempt`, `WorkerID`, unexpired lease, and project authorization still match.

## Job State Machine

```mermaid
flowchart LR
    Q["queued\n(NextEligibleAt elapsed)"] -->|"Runner.claim()\nAttempt++"| R["running"]
    R -->|"Replicate/Fit succeeds"| S["succeeded\n(Version or Result published;\ncheckpoint cleaned)"]
    R -->|"ErrReauthorization"| W["awaiting_authorization\n(Checkpoints preserved)"]
    R -->|"Retryable error &&\nRetryCount < MaxRetries"| Q
    R -->|"Permanent error,\nretries exhausted, or revoked"| F["failed\n(Checkpoints preserved)"]
    Q -->|"POST /cancel"| C["cancelled"]
    R -->|"POST /cancel"| C
    W -->|"POST /cancel"| C
    W -->|"POST /reauthorize"| Q
    F -->|"POST /retry"| Q
    R -.->|"Lease expiry or\nOpenStore() restart" .-> Q
```
