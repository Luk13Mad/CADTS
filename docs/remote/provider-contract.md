# CADTS Model Provider HTTP Contract (`v1`)

This document specifies the HTTP/JSON protocol implemented by [internal/remote/transport.go](../../internal/remote/transport.go) so external teams can build compatible model providers in any language (Python, R, Go, etc.).

## 1. Transport & Security Requirements

- **Base URL**: HTTPS is required (plain HTTP is allowed only for numeric loopback addresses when explicitly opted in for local development). No userinfo, query string, or fragment on the base URL.
- **Redirects**: CADTS disables HTTP redirects (`http.ErrUseLastResponse`); providers must respond directly.
- **Content type & limits**: All requests and responses use `application/json`. Request and response bodies are capped at **32 MiB**. Unknown top-level JSON fields are rejected (`400 Bad Request`).
- **Authentication & Caller Identity**:
  - Every request carries `Authorization: Bearer <token>` and a `Caller` object (`ProjectID`, `UserID`) in the JSON body.
  - **Precedence under OIDC / OBO**: When authenticating with delegated OAuth/OIDC bearer tokens, the provider **must** treat the validated token claims (`sub`, `aud`, `scope`) as the authoritative user identity and check them against the requested `Caller.ProjectID` and artifact namespace. `Caller.UserID` is informational / audit metadata in delegated mode (and trusted only in loopback single-user mode).
  - Cross-user reuse: A Consumer may call `mean`, `sample`, or `scale` on a `FitHandle` created earlier by a Creator in the same project. The provider owns the policy deciding whether the bearer subject may access that project's fitted artifact.

## 2. Shared Data Types

### `Caller`
```json
{
  "ProjectID": "local",
  "UserID": "alice"
}
```

### `FitHandle`
```json
{
  "ConnectionID": "reference",
  "ID": "opaque-provider-fit-id"
}
```

### `Batch`
Ordered vector of unique, non-blank batch IDs and named numeric columns of identical length. All values must be finite JSON numbers (no `NaN` or `Infinity`). `Unit` is optional.
```json
{
  "IDs": ["b1", "b2"],
  "Columns": [
    { "Name": "mass_in", "Unit": "g", "Values": [50.0, 62.5] },
    { "Name": "pressure", "Unit": "bar", "Values": [1.5, 2.0] }
  ]
}
```

## 3. Endpoints

### `POST /v1/fit`
Fit a recipe on the supplied predictor (`Inputs`) and observed-response (`Observations`) batches, persist the fitted artifact under the provider's namespace, and return an opaque `FitHandle`.

**Request**
```json
{
  "Caller": { "ProjectID": "local", "UserID": "alice" },
  "Fit": {
    "Recipe": {
      "ConnectionID": "reference",
      "Reference": "membrane-performance/v1",
      "Version": "1.0.0"
    },
    "Inputs": {
      "IDs": ["b1", "b2", "b3", "b4"],
      "Columns": [
        { "Name": "mass_in", "Unit": "g", "Values": [40, 50, 60, 70] },
        { "Name": "pressure", "Unit": "bar", "Values": [1.2, 1.8, 1.5, 2.2] }
      ]
    },
    "Observations": {
      "IDs": ["b1", "b2", "b3", "b4"],
      "Columns": [
        { "Name": "product_mass_out", "Unit": "g", "Values": [34.1, 43.2, 51.0, 60.4] },
        { "Name": "volume", "Unit": "L", "Values": [3.5, 4.7, 4.8, 6.0] }
      ]
    },
    "Seed": 123456789,
    "RequestID": "stable-idempotency-key"
  }
}
```

**Response (`200 OK`)**
```json
{
  "ConnectionID": "reference",
  "ID": "opaque-provider-fit-id"
}
```

**Idempotency contract (`RequestID`)**:
- Providers **must** treat `(ProjectID, ConnectionID, RequestID)` as an idempotency key.
- Re-submitting the exact same `RequestID` and request payload **must** return the original `FitHandle` (`200 OK`) without refitting.
- Re-submitting the same `RequestID` with a different payload **must** fail with `409 Conflict`.
- Returned `FitHandle.ConnectionID` must match `Fit.Recipe.ConnectionID`.

---

### `POST /v1/mean`
Evaluate the fitted model's conditional mean for every batch in `Inputs`.

**Request**
```json
{
  "Caller": { "ProjectID": "local", "UserID": "bob" },
  "Handle": { "ConnectionID": "reference", "ID": "opaque-provider-fit-id" },
  "Inputs": {
    "IDs": ["s1", "s2"],
    "Columns": [
      { "Name": "mass_in", "Unit": "g", "Values": [55.0, 75.0] },
      { "Name": "pressure", "Unit": "bar", "Values": [1.6, 2.2] }
    ]
  }
}
```

**Response (`200 OK`)** — `Batch` containing every result column declared in the recipe descriptor for every requested batch ID:
```json
{
  "IDs": ["s1", "s2"],
  "Columns": [
    { "Name": "product_mass_out", "Unit": "g", "Values": [47.2, 64.1] },
    { "Name": "volume", "Unit": "L", "Values": [4.6, 6.2] }
  ]
}
```

---

### `POST /v1/sample`
Draw one synthetic **observed** response vector (mean plus fitted observation-noise draw) per batch in `Inputs`, deterministically keyed by `Seed`.

**Request**
```json
{
  "Caller": { "ProjectID": "local", "UserID": "bob" },
  "Handle": { "ConnectionID": "reference", "ID": "opaque-provider-fit-id" },
  "Inputs": {
    "IDs": ["s1", "s2"],
    "Columns": [
      { "Name": "mass_in", "Unit": "g", "Values": [55.0, 75.0] },
      { "Name": "pressure", "Unit": "bar", "Values": [1.6, 2.2] }
    ]
  },
  "Seed": 987654321
}
```

**Response (`200 OK`)** — `Batch` with the same shape and result columns as `/v1/mean`.

**Determinism contract**:
- Repeated calls with the same `(Handle, Inputs, Seed)` **must** produce identical draws.
- Ideally, draws should depend on `(Seed, batchID, resultName)` rather than row position so reordering rows in `Inputs` does not change individual batch draws.

---

### `POST /v1/scale`
Return the fitted homoscedastic residual scale (strictly positive finite `float64`) for every result column of the fitted model.

**Request**
```json
{
  "Caller": { "ProjectID": "local", "UserID": "bob" },
  "Handle": { "ConnectionID": "reference", "ID": "opaque-provider-fit-id" }
}
```

**Response (`200 OK`)**
```json
{
  "product_mass_out": 0.42,
  "volume": 0.11
}
```

## 4. Error Format, Status Codes & Retryability

Error responses should return JSON `{"error": "human-readable message"}` (CADTS falls back to trimmed plain text up to 4 KiB if the body is not JSON).

| HTTP Status | Meaning | CADTS Client Classification | Retryable? |
| --- | --- | --- | --- |
| `200 OK` | Success | Decoded response | — |
| `400 Bad Request` | Malformed JSON or unknown fields | `ProviderError` wrapping `model.ErrInvalidInput` | No |
| `401 Unauthorized` | Missing, expired, or rejected bearer token | `remote.ErrReauthorization` (pauses job in `awaiting_authorization`) | After re-auth |
| `403 Forbidden` | Authenticated caller lacks access to recipe or artifact | `ProviderError` (`StatusCode: 403`) | No |
| `404 Not Found` | Unknown `FitHandle` (or not visible in caller's project) | `ProviderError` wrapping `model.ErrNotFound` | No |
| `409 Conflict` | `RequestID` reused with different fit payload | `ProviderError` wrapping `model.ErrConflict` | No |
| `422 Unprocessable Entity` | Unknown recipe/version, column mismatch, rank deficiency, insufficient dof | `ProviderError` wrapping `model.ErrInvalidInput` | No |
| `408` / `429` | Request timeout or rate limit (optional `Retry-After` seconds or HTTP-date) | `ProviderError` (`Retryable: true`, `RetryAfter` parsed) | Yes |
| `500`–`599` | Provider internal error or upstream gateway failure | `ProviderError` (`Retryable: true`, `RetryAfter` parsed if present) | Yes |
| Network / client timeout | Transport failure while caller context is still active | `ProviderError` (`StatusCode: 0`, `Retryable: true`) | Yes |
| Caller context canceled | Job cancelled / membership revoked locally | `ProviderError` (`StatusCode: 0`, `Retryable: false`) | No |
