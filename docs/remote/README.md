# `internal/remote`

Mirrors:
* [transport.go](../../internal/remote/transport.go) — `Transport`, `Connection`, `Credentials`, `Backend`, `Handler`, `ProviderError`, `IsRetryable`, `ErrReauthorization`
* [exchange.go](../../internal/remote/exchange.go) — `TokenExchange`, `SubjectGrant`

See [provider-contract.md](provider-contract.md) for the standalone wire specification, JSON payload examples, idempotency rules, and `Caller` vs. OIDC bearer precedence.

## Provider HTTP Protocol & Credential Flow

`Transport` implements `remote.Backend` (`model.TrainingTransport` + `model.IntervalTransport`) over batched JSON `POST` endpoints with dedicated per-operation request payloads:

| Operation | Path | Request Body | Response |
| --- | --- | --- | --- |
| `Fit` | `POST /v1/fit` | `fitRequest` (`Caller`, `Fit`) | `model.FitHandle` |
| `Mean` | `POST /v1/mean` | `meanRequest` (`Caller`, `Handle`, `Inputs`) | `data.Batch` |
| `SampleObserved` | `POST /v1/sample` | `sampleRequest` (`Caller`, `Handle`, `Inputs`, `Seed`) | `data.Batch` |
| `ResidualScales` | `POST /v1/scale` | `scaleRequest` (`Caller`, `Handle`) | `map[string]float64` |

### Transport Security & Status Mapping

* Endpoints must use `https` (or explicit `AllowLoopbackHTTP` on a loopback IP) with no userinfo, query, or fragment.
* HTTP clients disable redirects (`http.ErrUseLastResponse`) and default to a `20s` timeout.
* Both `Handler` request decoding (`DisallowUnknownFields` + trailing-data check) and `Transport` response decoding cap payloads at `32 MiB`.
* `Handler` maps backend errors to HTTP statuses: `404` (`model.ErrNotFound`), `409` (`model.ErrConflict`), `422` (`model.ErrInvalidInput`), `504` (`context.DeadlineExceeded`), and `500` otherwise.
* On the client, HTTP `401` (or empty token / `invalid_grant` / `interaction_required` in `TokenExchange`) maps to `ErrReauthorization`. Other failures return `*ProviderError` with `StatusCode`, `Retryable` (`true` for `408`/`429`/`5xx` and transport errors while caller context is live), `RetryAfter`, and wrapped sentinel errors (`ErrNotFound`, `ErrConflict`, `ErrInvalidInput`). Error responses fall back to trimmed plain text when not JSON.

## `Transport` & `TokenExchange` Flow

```mermaid
flowchart TD
    Call["Transport.send(ctx, connID, op, payload)"] --> ValidConn{"Connection known &\nendpoint valid?"}
    ValidConn -->|"no"| Err["Return error"]
    ValidConn -->|"yes"| Creds["Credentials.Token(ctx, caller, connID, conn, scope)"]
    Creds --> Empty{"Token == '' or\nErrReauthorization?"}
    Empty -->|"yes"| Reauth["Return ErrReauthorization"]
    Empty -->|"no"| Post["POST /v1/{op}\nAuthorization: Bearer token"]
    Post --> Status{"HTTP Status"}
    Status -->|"200 OK"| Decode["Decode JSON (max 32 MiB)"]
    Status -->|"401 Unauthorized"| Reauth
    Status -->|"403 Forbidden"| Denied["Error: provider denied access"]
    Status -->|"other"| ErrBody["Error: HTTP status + JSON/text message"]
```
