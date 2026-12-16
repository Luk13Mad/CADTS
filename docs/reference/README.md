# `internal/reference`

Mirrors:
* [provider.go](../../internal/reference/provider.go) — `Catalog`, `Provider`, `Fit`, `Mean`, `SampleObserved`, `ResidualScales`
* [ols.go](../../internal/reference/ols.go) — `design`, `fitOLS`, `fitted`, `artifact`, `response`

## Built-in Reference Catalog (`Catalog()`)

All bundled descriptors are pinned at `Version: "1.0.0"`:

| Kind | Reference | Arguments | Results |
| --- | --- | --- | --- |
| Model | `linear/v1` | `["x"]` | `["y"]` |
| Model | `quadratic/v1` | `["x"]` | `["y"]` |
| Model | `linear-2/v1` | `["x1", "x2"]` | `["y"]` |
| Model | `linear-3/v1` | `["x1", "x2", "x3"]` | `["y"]` |
| Model | `linear-2x2/v1` | `["x1", "x2"]` | `["y1", "y2"]` |
| Model | `linear-3x2/v1` | `["x1", "x2", "x3"]` | `["y1", "y2"]` |
| Model | `membrane-performance/v1` | `["mass_in", "pressure"]` | `["product_mass_out", "volume"]` |
| Model | `polishing-performance/v1` | `["concentration", "ph"]` | `["mass_out"]` |
| Operation | `identity/v1` | `["v"]` | `["v"]` |
| Operation | `mass_over_volume/v1` | `["mass", "volume"]` | `["concentration"]` |
| Operation | `sum/v1` | `["a", "b"]` | `["total"]` |

## Idempotent Fit Storage & Gaussian OLS (`provider.go`, `ols.go`)

* **Namespaced artifact key:** `FitHandle.ID` is `sha256([caller.ProjectID, req.Recipe.ConnectionID, req.RequestID])`. The file path in `Directory` hashes `[caller.ProjectID, handle.ConnectionID, handle.ID]`.
* **Create-if-absent idempotency:** Before fitting, `Fit` checks if an artifact already exists for that key. If it exists, it compares `existing.RequestDigest` (`sha256(json(req))`): identical retries return the existing `FitHandle`, while reusing a `RequestID` with different inputs returns an error. On disk, `write` creates a temp file, syncs it, and installs it with `os.Link` (re-checking `RequestDigest` on `fs.ErrExist`).
* **OLS fitting (`fitOLS`):** Standardizes predictor columns ($u = (x - \mu) / \sigma_x$, storing `Center`/`Scale` on the fit artifact), constructs design columns `[1, u_1, ..., u_k]` (appending `u_1^2` for `quadratic/v1`), verifies `n > p` for positive residual degrees of freedom, decomposes $X = QR$ via two-pass reorthogonalized Modified Gram-Schmidt (`r[j][j] > 1e-12 * norm`), solves `beta` by back-substitution, and estimates homoscedastic scale $\hat{\sigma} = \sqrt{\text{RSS} / (n - p)}$ independently per response column.
* **Sampling (`SampleObserved`):** Evaluates the fitted mean and adds $\hat{\sigma} \cdot Z$ where $Z \sim \mathcal{N}(0, 1)$ is drawn from a PCG generator seeded per `(seed, batchID, response.Name)`.

## `Provider.Fit` & `fitOLS` Flow

```mermaid
flowchart TD
    FitReq["Fit(caller, req)"] --> CheckCat{"Recipe in catalog\nand version == 1.0.0?"}
    CheckCat -->|"no"| Err["Return error"]
    CheckCat -->|"yes"| Lookup["Read existing artifact by\n(ProjectID, ConnectionID, RequestID)"]
    Lookup -->|"found"| MatchDig{"RequestDigest matches?"}
    MatchDig -->|"yes"| ReturnOld["Return existing FitHandle"]
    MatchDig -->|"no"| Err
    Lookup -->|"not found"| Align["Match Inputs & Observations\nto descriptor columns"]
    Align --> QR["fitOLS(): n > p, 2-pass MGS QR,\nback-substitute beta, compute scale"]
    QR --> Persist["Atomic write (temp + Sync + os.Link)\nor memory LoadOrStore"]
    Persist --> ReturnNew["Return FitHandle"]
```
