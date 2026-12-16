# CADTS local MVP reference

This document describes the current local CADTS MVP baseline on `master`. It is a baseline for the next implementation plan, which will make the components suitable for hosting on a Kubernetes cluster. The baseline follows the code and records the contracts, state ownership and process assumptions that a hosted version will inherit.

## 1. What the MVP delivers

The Calibrated Adaptive Digital Twin System (CADTS) composes separately owned statistical models into a process twin. A scientist authors a process graph, maps observations and external settings by batch ID, fits the graph and its bootstrap replicates, then predicts from a saved trained version. The Angular workbench supports graph preview, CSV import, training alignment preview, background jobs, version selection, point estimates, pointwise prediction intervals and CSV export.

CADTS is the orchestration layer. It compiles the graph, routes data, builds the initial and bootstrap designs, coordinates provider calls and stores run provenance. The model provider owns the fit, the fitted parameters, mean evaluation, observed-response sampling and residual scales. The bundled reference provider fits Gaussian ordinary least squares (OLS) models. A compatible HTTP provider can supply other models through the same contract.

The shipped profile is a single-user loopback workbench. It contains project membership checks and a provider adapter for delegated access. The shipped command identifies the local Owner automatically. The delegated adapter has been exercised with a test issuer, and a live company identity provider and grant store remain integration points. [README](README.md) · [Implementation history](IMPLEMENTATION_PLAN.md)

## 2. Runtime topology and startup

```mermaid
flowchart LR
    Browser["Browser · Angular workbench"] -->|"same-origin HTTP"| API["Go API + static files"]
    subgraph App["One cmd/cadts process in the default profile"]
        API -->|"enqueue, read, cancel"| Store["Workbench Store"]
        Runner["Background runner"] -->|"claim, checkpoint, publish"| Store
        Runner --> Execution["Compiler inputs + training and prediction"]
        Execution --> Transport["Caller-aware model transport"]
        Transport -->|"JSON over loopback HTTP"| Reference["Reference model provider"]
    end
    Store --> State["state/state.json"]
    Reference --> Fits["fits/*.json"]
    Transport -. "External-provider profile" .-> External["Compatible HTTP model provider"]
```

Run from the repository root with Go `1.27.4` as declared in the module. The frontend uses Angular 21.2, pinned to `21.2.26` in the current npm lockfile. The documented Node 22 baseline is `22.12` or later in that series. [Go module](go.mod) · [Frontend package lock](web/package-lock.json)

```sh
npm --prefix web ci
npm --prefix web run build
go run ./cmd/cadts
```

The Go API listener defaults to `127.0.0.1:8080`. It serves the Angular production build and handles SPA routes such as `/projects/local`. The default profile starts the reference HTTP handler in the same process on a second, ephemeral loopback port. The workbench calls that handler through actual HTTP. It uses a random bearer token generated at startup and a stable default connection ID of `reference`. The port and token can change on restart while the connection and artifact namespace stay the same.

| Setting | Current behavior |
| --- | --- |
| `-listen` | Defaults to `127.0.0.1:8080`. The public listener accepts numeric loopback addresses and checks that the HTTP Host matches its bound address. |
| `-web` | Defaults to `web/dist/workbench/browser`. Go serves built files and returns HTTP 503 for SPA navigation if the index has yet to be built. |
| `-data` | Defaults to `.cadts-local`. The workbench uses a `state/` subdirectory and the built-in provider uses a `fits/` subdirectory. Relative paths depend on the launch directory. |
| `-workers` and `-replicate-workers` | Default to 2 job workers and 2 bootstrap workers per training job. Each setting accepts 1–16. |
| `-provider-url` | Replaces the built-in provider listener with one external connection. The command requires a distinct `-connection-id` and a server-side `CADTS_PROVIDER_TOKEN`. Use a new connection ID for a different provider or artifact namespace. |
| `-catalog` | Loads a JSON catalog at startup. Its model descriptors replace the built-in model set and its operation descriptors merge into the catalog. An operation also needs a matching implementation in the Go transform registry. |
| `-reference-only` | Runs the reference HTTP provider as its own loopback process. Set `CADTS_PROVIDER_TOKEN`, choose a separate `-listen`, and use `-data` for the provider’s artifact directory. |

`cmd/cadts` exposes explicit subcommands (`local`, `api`, `worker`, `reference-provider`, `migrate`, and `import`, defaulting to `local`) backed by versioned `v1` startup configuration in `internal/config` (JSON config file, environment overrides, mounted secret files, and role validation). The `local` profile bootstraps project `local` with `local-owner`. In Milestone 2, the `hosted` profile connects `migrate`, `worker`, and `import` to versioned PostgreSQL schemas (`internal/postgres`) and S3-compatible immutable payload storage (`internal/storage`), while `api` checks schema compatibility and awaits Milestone 4 OIDC session authentication. [Command and startup configuration](cmd/cadts/main.go) · [Config schema](internal/config/config.go) · [PostgreSQL repository](internal/postgres/repo.go) · [S3 storage](internal/storage/s3.go)

## 3. Components and ownership

| Component | Owns |
| --- | --- |
| Angular in `web/` | Same-origin API calls, project and twin selection, editable JSON, browser-side CSV parsing, polling for job progress, displaying predictions and producing downloadable CSVs. [Client](web/src/main.ts) · [Client types](web/src/types.ts) |
| `internal/application` | Project roles, membership policy, job visibility, membership-change validation, and authorized twin compilation. [Application boundary](internal/application/twin.go) |
| `internal/process` | DAG types, structural validation, descriptor resolution, topological schedule and a digest of the compiled plan. [Schema](internal/process/spec.go) · [Compiler](internal/process/compile.go) |
| `internal/data` | Numeric batches, column selection, alignment by batch ID and checks on result shape and optional units. [Batch](internal/data/batch.go) · [Dataset](internal/data/dataset.go) |
| `internal/execution` | Pluggable `Engine` boundary (`ReviewTraining`, `Train`, `PredictInterval`), conformance tests, deterministic transforms, mean execution, and trained manifests. This layer takes providers through Go interfaces; the reference training/interval implementation is licensed separately. [Engine interface](internal/execution/engine.go) · [Engine contract](docs/execution/engine-contract.md) · [Mean executor](internal/execution/mean.go) |
| `internal/model` | Caller, recipe, fitted-handle and provider contracts. Caller-bound adapters let the execution layer call models without dealing with HTTP or credentials. [Mean port](internal/model/mean.go) · [Training port](internal/model/training.go) · [Interval port](internal/model/interval.go) |
| `internal/remote` | HTTP client and handler for model calls, connection lookup, per-operation credential acquisition and an optional OAuth token-exchange adapter. [Transport](internal/remote/transport.go) · [Token exchange](internal/remote/exchange.go) |
| `internal/reference` | Reference model descriptors, Gaussian OLS fitting, fitted-artifact storage, mean and sampling behavior. An in-memory variant supports tests and calibration. [Provider](internal/reference/provider.go) · [OLS implementation](internal/reference/ols.go) |
| `internal/config` | Versioned (`v1`) startup configuration, JSON/env/secret-file loading, provider alias resolution, and role validation (`local`, `api`, `worker`, `reference-provider`, `migrate`, `import`). [Config schema](internal/config/config.go) |
| `internal/postgres` | Versioned PostgreSQL migrations (`migrations/0001_initial.sql`, `migrations/0002_job_leasing_and_idempotency.sql`), schema compatibility checks (`RequiredSchemaVersion = 2`), normalized `job_fit_checkpoints`, idempotent job submission, lease-fenced `SKIP LOCKED` claims with `next_eligible_at` backoff, and transactional `APIRepository` / `WorkerRepository` / `ImportRepository` implementations. [PostgreSQL store](internal/postgres/repo.go) |
| `internal/storage` | Pure stdlib AWS SigV4 S3-compatible immutable `PayloadStore` / `ListablePayloadStore` with conditional create and SHA-256 verification. [S3 store](internal/storage/s3.go) |
| `internal/workbench` | `APIRepository` / `WorkerRepository` / `ImportRepository` / `PayloadStore` contracts, local `Store`, offline workspace importer (`cadts import`), proxy-aware `OriginPolicy`, `/api/v1` handlers (including bounded project pagination, `POST /api/v1/projects`, `GET /members`, and `Idempotency-Key` job submissions), and leased `Runner` with transient retries and per-connection concurrency budgeting. [API](internal/workbench/api.go) · [Runner](internal/workbench/jobs.go) · [Store](internal/workbench/store.go) · [Contracts](internal/workbench/repository.go) · [Importer](internal/workbench/importer.go) |

### Process definitions and compiled plans

A `DAGSpec` contains stages, model bindings, transforms and explicit external inputs. A stage declares named input and output ports. A model binding maps provider argument and result names to those ports. A transform reads named stage outputs and distributes each named result to the declared stage inputs. Exactly one source supplies each stage input, exactly one model result writes each declared stage output, and the stage/transform dependency graph must be acyclic.

Compilation checks wiring and matches argument and result names to an offline catalog snapshot. It pins recipe and operation versions, produces a stable order over stages and transforms, and records each model argument’s resolved source. It keeps the descriptor’s column order and normalizes declaration and fan-out order where those orders carry no meaning. The compiled format is `v1`. Its SHA-256 digest is over the normalized JSON with the digest field omitted. It identifies the graph and resolved signatures. The enclosing dataset, user, connection and fits have different identities.

The built-in operations are `identity/v1`, `mass_over_volume/v1`, and `sum/v1`, all resolved to `1.0.0`. The ratio expects grams and litres when units are declared, rejects non-positive volume, and returns grams per litre; `sum/v1` requires matching units when declared and adds two columns element-wise. The compiler and executor use the same operation version keys. [Validation rules](internal/process/validate.go) · [Transforms](internal/execution/transforms.go) · [Filtration specification](internal/process/testdata/filtration.json)

### Batch and dataset contracts

A batch is an ordered vector of unique, nonblank batch IDs with named columns of finite `float64` values. Each column has the same number of values as the ID vector. A column may declare a unit. A dataset is a named collection of these tables. Different tables can cover different batches. A training mapping specifies a table and column for each needed external input, and a cohort plus observed-response column mapping for each model binding. The observed response keys are stage output port names. Providers receive the resolved argument and result names.

At a provider boundary CADTS sends all arguments for a binding in one batch and expects all descriptor results, including both results from a multi-output model. The result can reorder rows or columns. CADTS aligns on batch ID and column name and rejects missing, extra or duplicate rows or results, malformed shapes and non-finite values. During prediction, the executor prunes execution to the ancestor stages and transforms needed by the requested output ports, and requires only the external inputs consumed by that subgraph. [Engine contract](docs/execution/engine-contract.md) · [Execution tests](internal/execution/mean_test.go)

## 4. Training and prediction

### Historical alignment and source selection

Before fitting, the planner resolves each model's selected training rows and each needed upstream input. It prefers a fitted mean for the same batch. If a batch is outside an upstream fit cohort and its predictors are available, CADTS plans an evaluation of that fitted model for the batch. If the upstream mean cannot be evaluated because input data are missing, an explicitly mapped observation for the same output port and batch may supply the value. A join can choose a fitted mean for one input and a measurement for another. If neither source exists, training reports the affected batch and port before dispatch.

The planner freezes this choice before any provider call. A measurement-sourced predictor uses the same value in the initial graph and each replicate. Only missing input data qualify a row for this fallback. A provider or numerical failure after planning fails the work with the selected source in place. The per-edge report contains batch IDs grouped as forwarded from the fit cohort, evaluated outside the cohort, or measurement-sourced. [Training specification](docs/execution/training.md)

### Model-based bootstrap

1. For each binding in dependency order, build its initial design `X0` from external inputs, initial fitted upstream means and any recorded measurement fallbacks. Fit on the observed responses for its ordered cohort.
2. In replicate `b`, build the refit design `Xb` with means from the same replicate on every upstream branch, plus the same external settings and frozen fallbacks. Use the initial fit on `Xb` to draw the synthetic observed responses.
3. Refit the recipe on `Xb` and the synthetic responses matched by batch ID. Forward the refit's fitted means. Store each resulting handle under the binding and replicate.

The initializer and each replicate fit each model once. With `K` bindings and `B` replicates, that gives `(B + 1) × K` fits, plus mean evaluations, transforms and synthetic-response draws. Bootstraps can run in parallel after the initial graph finishes. The `sha256/v1` seed convention derives distinct seeds by root seed, stage, binding, replicate and purpose. Fit requests have a separate stable ID derived from the job run ID, binding and replicate. The initial fit uses replicate index zero. Reference-provider noise is further keyed by batch ID and response name. [Engine contract](docs/execution/engine-contract.md) · [Training specification](docs/execution/training.md)

### Prediction and uncertainty

Mean prediction evaluates the initial fitted graph. A trained version can return intermediate and terminal outputs in one request. With a positive interval level and at least two saved bootstrap graphs, the interval executor also evaluates the replicate means. It calculates the interval for **one future measured observation at each requested output and batch setting**. It forwards means along the graph and uses future observation draws at the requested output.

The implemented method is `studentized-bootstrap/v1`. For an initial mean and scale `m0` and `s0`, draw a future observation `y*` from the initial fit for each replicate. If `mb` and `sb` are the replicate mean and scale, the root is `(y* − mb) / sb`. The interval is `m0 + s0 × q`, with `q` the lower and upper empirical tail quantiles of the roots. Quantiles use linear interpolation and the required scales must be finite and positive. `IntervalPredictor` runs replicates with bounded concurrency (`ReplicateWorkers`), per-job `ResidualScales` caching, and per-replicate progress reporting.

The calibration study (distributed with the separately licensed reference engine) covers four- and eight-stage chains, training sizes 7, 15 and 30, and 500 datasets with 500 bootstrap replicates per condition. It reports pointwise bias, coverage, Monte Carlo standard error and interval widths. The sparse fallback scenario can produce extreme widths. The UI surfaces when fitted versions used measured inputs, and the bounds should be read alongside that provenance. [Prediction specification](docs/execution/prediction.md) · [Engine conformance suite](internal/execution/conformance.go)

## 5. Project API and authorization

The web workbench and the smoke script use the same versioned JSON API. The browser fetches through the page’s origin. API responses declare `Cache-Control: no-store`. For writes carrying an Origin, the server validates it against the request host and scheme. The `Identify` function maps a request to a user ID before the handler resolves the project's stored membership. The local executable injects `local-owner` for every accepted request, so loopback access is its trust boundary.

| Role | Implemented access in a project |
| --- | --- |
| Owner | Creator privileges, membership changes and access to all project jobs and their results. The membership route preserves at least one Owner. |
| Creator | Author and compile twins, import datasets, preview alignment, train and predict. Creators can inspect and manage their own jobs. Successful training publishes a version automatically. |
| Consumer | See twins with trained versions and run predictions against those versions. Consumer access to jobs, cancellation and prediction results is restricted to their own prediction runs. The aggregate project response omits datasets and draft specifications for Consumers. |

The API scopes twins, datasets, versions and jobs through their stored project IDs. A prediction request must refer to a trained version of the specified project and twin. The job response applies its ownership rule whether the caller found the job in a list or asks for it directly. The browser's role-aware controls are for navigation and usability. Go enforces access on the server.

### Routes

`P` denotes `/api/v1/projects/{project}`. Path IDs are issued by the server except for the bootstrapped local project and user.

| Method and path | Behavior |
| --- | --- |
| `GET /healthz`, `GET /readyz`, `GET /metrics` | Process liveness, dependency-checked readiness (returns `503` on failure or drain), and Prometheus metrics (also exposed on worker `CADTS_WORKER_HEALTH_ADDRESS`). |
| `GET /openapi.json`, `GET /llms.txt` | Unauthenticated read-only OpenAPI 3.1.0 schema and concise agent discovery index. |
| `GET /api/v1/session` | Returns the current user, visible project IDs and roles, and the server-configured connection IDs. |
| `GET /api/v1/catalog` | Returns the active model and operation descriptor catalog (`models`, `operations`) for DAG authoring and runtime discovery. |
| `GET P` | Returns a project view with permitted twins, lightweight dataset summaries (`ID`, `Name`, `TableNames`), published version summaries and job summaries. |
| `POST P/compile` | Accepts an authored DAG and returns the offline compiled plan or a diagnostic. |
| `POST P/twins`, `PUT P/twins/{twin}`, `DELETE P/twins/{twin}` | Creates, updates, or deletes a definition. Updates require the current revision (`409` on conflict). Deletes remove the twin, its versions, and its job history (`204`), rejecting `409` while active jobs exist. |
| `POST P/datasets`, `GET P/datasets/{dataset}`, `DELETE P/datasets/{dataset}` | Validates and saves a new immutable named snapshot of numeric tables (`201`), retrieves full dataset tables on demand (`200`), or deletes an unreferenced dataset (`204`; returns `409` if referenced by any trained version or active training job). |
| `POST P/twins/{twin}/training-preview` | Compiles the definition and returns per-edge batch source choices. It performs local data checks without fitting. |
| `POST P/twins/{twin}/train` | Checks the dataset, connection mappings and training layout, then stores a queued training job. Retraining uses this same route. |
| `POST P/twins/{twin}/predict` | Validates the request envelope, pins the referenced trained version and stores a queued prediction job. |
| `GET P/jobs/{job}` | Returns job status, progress, any error, version ID and prediction result when present. |
| `POST P/jobs/{job}/cancel` | Cancels a queued, running or waiting job if the caller may manage it. |
| `POST P/jobs/{job}/retry`, `POST P/jobs/{job}/reauthorize` | Requeues an existing failed or authorization-waiting job for its initiator. The reauthorization route resumes work after the grant becomes available. |
| `PUT P/members/{member}` | Changes or removes a stored membership. The caller must be an Owner of that project. |

Training and prediction submissions return HTTP 202 with a job ID. The API limits decoded request bodies to 16 MiB. Training accepts 0–10,000 replicates. Prediction level zero returns means. Interval requests use a level strictly between zero and one and need at least two saved replicates. The UI polls for progress and constructs CSV exports from the same authorized job detail. The local bootstrap creates the default project. The project view includes trained version summaries.

All persisted and wire structs carry explicit `json:"..."` tags: the authored DAG, compiled plan, and nested port references use lower-camel-case tags, while workbench and execution DTOs preserve PascalCase tags such as `DatasetID`, `ExternalInputs`, `Mappings`, `VersionID` and `Targets`. For an executable example of the precise wire shapes, see the example asset and smoke script. [API handlers](internal/workbench/api.go) · [Example payloads](web/public/example.json) · [Smoke script](scripts/workbench_smoke.py)

## 6. Job lifecycle and persistence

### Identity and state ownership

| Record | Identity and contents |
| --- | --- |
| Project | Project ID, display name and a map from user ID to project role. |
| Twin definition | Twin ID, project ID, name, current authored DAG and revision counter. An edit replaces the current authored definition. Previous trained versions retain their own compiled plans. |
| Dataset snapshot | Dataset ID, project ID, name and table values. Import issues a new ID. Training pins that ID. |
| Trained version | Version ID equal to its successful training job ID, project and twin IDs, definition revision and the trained manifest. |
| Job | Job ID, project, initiator, twin, submitted parameters, status, sequence, attempt, phase, progress and error. Training jobs pin a compiled plan and record fit checkpoints during work. Prediction jobs pin a version, scenario inputs, targets, level and seed, then store the result. |
| Trained manifest | Format version `v1`, run and dataset IDs, compiled plan and digest, root seed and seed version, ordered cohorts, per-edge batch provenance, initial fits and numbered bootstrap fits with the expected replicate count. Fit handles are provider references and the fitted parameters live with the provider. |

The manifest reader checks format versions and the plan digest, verifies that the initial and replica binding sets are complete, and checks connection consistency across fits. Prediction can reload a manifest and use its pinned fits after the current catalog or definition has changed. Replay also requires the same scenario, settings and prediction seed for interval draws, and access to the original provider artifact namespace. [Manifest](internal/execution/manifest.go)

### Transitions and recovery

- A new job is `queued`. A worker wakes on store notification, claims the job in submission order, increments the attempt and changes it to `running`. The configured worker count bounds concurrent jobs.
- While training, the runner appends each completed fit checkpoint under its stable fit request ID to `state/checkpoints/<jobID>.jsonl` without rewriting `state.json`. The job's training progress counts stored fits out of `(B + 1) × K`. Interval prediction jobs report progress out of `B` replicates (`1` for mean-only predictions).
- A successful training commit adds the trained version and changes the job to `succeeded` in the same workspace update. Prediction success attaches its result in that update. An error changes a running job to `failed`. Earlier published versions remain independently addressable.
- A credential request or provider response may require user action. The runner records `awaiting_authorization`. Once the grant is available, the submitting user can requeue it. A failed job can also be explicitly retried by its initiator with the original inputs and ID.
- Cancelling changes the state to `cancelled`. During execution the runner checks the active attempt and current membership before provider calls and before publication. It also polls for cancellation or revocation and cancels its job context. The attempt check fences late fit writes and publication. Provider artifacts already produced can remain in the provider store.
- At process restart, the workspace requeues entries that were running. It reuses completed fit checkpoints. If the provider committed a fit before CADTS saved the checkpoint, CADTS issues the same request ID and the provider returns the original handle. Recovery replays computation as needed with the original inputs, seeds and handles.

The checkout includes tests for the window between provider success and local checkpointing, replay across replicate worker counts, revoked access, resumption after authorization is required and same-project Consumer isolation. [Job runner](internal/workbench/jobs.go) · [Runner tests](internal/workbench/jobs_test.go)

### Files and operational constraints

```text
.cadts-local/
├── state/
│   ├── .lock
│   ├── state.json
│   ├── payloads/
│   │   └── <project>/<kind>/<id>.json
│   └── checkpoints/
│       └── <job-id>.jsonl
└── fits/
    └── <hashed-artifact-key>.json
```

The local store adapter (`*workbench.Store`) implements `APIRepository` and `WorkerRepository` for a single process per state directory, taking an exclusive OS file lock on `.lock` and offloading immutable dataset tables, trained manifests, and prediction results into `LocalPayloadStore` (`state/payloads/`) with SHA-256 verification. An update clones the compact metadata snapshot by JSON round trip, applies the change and writes `state.json` via temporary file, sync and rename. The reference provider writes its fit artifacts separately under `fits/` and installs them atomically. Its files contain the request digest and fitted recipe details such as coefficient vectors, result names, units and residual scales.

This supports recovery after a local process restart. Queue claims and state transitions depend on the one store owner, with no distributed lease or external queue. State copy and write cost grow with the workspace, and the current project API can return all visible dataset tables at once. Backup of the bundled profile is a stopped-workspace copy of both `state/` and `fits/`. For an external provider, preserving the artifact namespace is a separate provider responsibility. [Local store implementation](internal/workbench/store.go) · [Provider artifacts](internal/reference/provider.go)

## 7. Model providers, connections and delegated access

### Provider protocol

The process compiler consumes the catalog from configuration or the bundled reference catalog. The current model transport has four batched JSON operations below the configured base URL. Payloads have a `Caller` with `ProjectID` and `UserID` plus the operation-specific fields. The HTTP handler takes a caller-authorization callback. A hosted model provider owns the decision that a caller may use a recipe or access a fitted handle.

| HTTP operation | Request fields besides `Caller` | Successful response |
| --- | --- | --- |
| `POST /v1/fit` | `Fit` containing the connection, recipe reference and version, named input and observation batches, seed and stable request ID | `FitHandle` with `ConnectionID` and opaque `ID` |
| `POST /v1/mean` | `Handle` and `Inputs` | Named mean columns on the input batch IDs |
| `POST /v1/sample` | `Handle`, `Inputs` and `Seed` | Named observed-response draws on the input batch IDs from the fitted error model |
| `POST /v1/scale` | `Handle` | Homoscedastic residual scales by model result name |

The transport takes a registry of connections keyed by stable IDs. On a fit it routes by the recipe's connection. On mean, sample and scale it routes by the fitted handle’s connection. Each connection has an endpoint, a token audience and a scope for each operation. The runtime command populates one connection at a time, even though the transport can address several. An endpoint uses HTTPS or explicit numeric loopback HTTP. The transport uses request contexts, defaults to a 20-second HTTP client timeout and disables redirects. The reference handler caps request bodies at 32 MiB, and the client caps successful response decoding at 32 MiB.

The reference catalog implements `linear/v1`, `quadratic/v1`, `linear-2/v1`, `linear-3/v1`, `linear-2x2/v1`, `linear-3x2/v1`, `membrane-performance/v1` and `polishing-performance/v1`. The first two use univariate OLS, and the multi-input recipes support up to three predictors and two responses. The reference provider fits each response with the same design and samples independent Gaussian measurement errors by result given its predictors. It computes a residual scale from each fit and checks for sufficient residual degrees of freedom and a usable design rank. It namespaces fit identity and artifact lookup by project and connection. The same fit request ID and payload returns the same handle. Reusing an ID with a different payload returns an error (`409 Conflict`). That contract lets recovery cross the provider/CADTS checkpoint boundary. [Provider HTTP contract](docs/remote/provider-contract.md) · [Provider transport](internal/remote/transport.go) · [Reference catalog and artifact implementation](internal/reference/provider.go)

### Credential paths

**Local profile.** The command supplies its reference service token through the `Credentials` interface. The reference server validates that token and trusts the caller supplied by the local workbench. The external-provider command profile uses the configured server-side bearer token. The browser calls the project API and does its work through the Go service.

**Delegation adapter.** `TokenExchange` implements `Credentials` against a supplied OAuth token endpoint. A server-side `SubjectGrant` callback retrieves a current exchangeable grant for the verified caller and provider connection. The adapter authenticates as CADTS and requests a token for that provider’s audience and the operation’s scope. The transport acquires a token for each dispatch and sends it as a bearer token. The adapter translates a missing grant, `invalid_grant` or `interaction_required` into a reauthorization signal. The transport also translates provider HTTP 401 into that signal and treats HTTP 403 as a denied operation.

The caller is the job initiator. When a Consumer predicts from a version trained by a Creator, the provider request carries the Consumer and the fit’s pinned connection. The provider would have to authorize that Consumer to use the project’s fitted artifact. The tested adapter surfaces the issuer, audience, scope and caller flow. The command’s local identity, fixed credential path and in-code configuration are the running baseline. A hosted configuration needs a real request identity, a protected grant store and a model provider whose access rules support project-scoped fit reuse. Job records contain caller and connection identity. The grant and bearer values belong to credential handling outside the persisted job. [Caller contracts](internal/model/mean.go) · [Token exchange](internal/remote/exchange.go) · [Transport tests](internal/remote/transport_test.go)

## 8. Boundaries for the hosted implementation plan

The MVP exposes logical boundaries even where the local command runs them in one process. These are the seams to account for when planning deployment and scaling.

| Boundary | Existing separation and local coupling |
| --- | --- |
| Browser and API | The Angular build is a static artifact and uses relative API URLs. Go serves it alongside the API. `workbench.OriginPolicy` supports an explicit `PublicOrigin` or `TrustedProxyCIDRs` forwarded headers (`X-Forwarded-Proto`/`X-Forwarded-Host`) behind TLS-terminating ingress in addition to loopback host/TLS checks. |
| API and worker | `API` depends only on `APIRepository`, and `Runner` depends only on `WorkerRepository`. Both are runnable via separate `cmd/cadts` subcommands (`api`, `worker`, `reference-provider`, `migrate`, `local`). |
| Job and metadata persistence | `*Store` implements both repository interfaces behind one mutex and OS file lock while offloading immutable datasets, manifests, and results to `PayloadStore` (`LocalPayloadStore` / `MemoryPayloadStore`). Milestone 2 replaces `*Store` with PostgreSQL + S3 adapters against the same interfaces. |
| Dataset and result payloads | Immutable dataset tables, trained manifests, and interval results are stored via `PayloadStore` (`PayloadRef` with SHA-256 and size). `GET /api/v1/projects/{project}` returns lightweight dataset summaries and `GET P/datasets/{dataset}` fetches tables on demand. |
| Computation and providers | The compiler and executor are independent of the workbench store. The provider calls are already behind Go interfaces and an HTTP contract. Each handle depends on a stable connection identity and the provider’s artifact namespace. |
| User sessions and delegation | The API injects identity, applies project policy in Go and saves the initiating user on jobs. The transport injects credentials per call. Local wiring supplies a built-in user and a static provider token. A shared deployment needs trusted identity and a grant lifecycle for jobs that outlive a session. |
| Configuration and operations | Flags, a catalog file and environment configuration feed one composition root. Readiness, observability and lifecycle can be designed per component. The current job inspector, stored provenance and server logs are the main operational views. |

The hosted plan can use the existing fixtures as contract checks. Compilation should keep equivalent schedules and pinned descriptor versions. Mean prediction should keep exact row and port alignment. Training must preserve the initial and replicate designs and the chosen measurement fallbacks. Restart and retry should preserve fit request IDs, reject stale publication and leave older versions usable. Project and run ownership must hold when requests reach any API instance, and provider access must use the current job's authorized caller.

## 9. Reproducing the baseline

```sh
go test -race ./...
go vet ./...
```

With the workbench running, the smoke script uses the bundled filtration example to compile, preview batch alignment, train and predict. Stop and restart the same workbench against the same state and provider storage between the two phases. The verification phase runs a second scenario, retrains on revised data and compares a new run of the first scenario against the original saved result.

```sh
python3 scripts/workbench_smoke.py train --state /tmp/cadts-smoke.json
# Restart CADTS with the same workspace and provider storage.
python3 scripts/workbench_smoke.py verify --state /tmp/cadts-smoke.json
```

For hosted deployment, operations, rolling migrations, and backup/restore drills, see [docs/operations/README.md](docs/operations/README.md) and [deploy/README.md](deploy/README.md).

The clean-workspace smoke test and browser inspection were part of the MVP delivery (when built with a registered `execution.Engine`). The test reference points are the compiled graph preview, the measured fallback count, published initial and retrained versions, pointwise predictions at intermediate and final ports, and replay after restart. [Setup and example walkthrough](README.md) · [Engine contract](docs/execution/engine-contract.md) · [Smoke test](scripts/workbench_smoke.py)
