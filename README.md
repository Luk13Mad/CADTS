# CADTS Workbench

[![CI](https://github.com/Luk13Mad/CADTS/actions/workflows/ci.yml/badge.svg)](https://github.com/Luk13Mad/CADTS/actions/workflows/ci.yml)

CADTS composes independently fitted statistical models into process twins. The local Angular workbench covers graph authoring, cohort mapping, training, versioned prediction and CSV export.

## Start the workbench

Install Go as specified in [go.mod](go.mod), and Node.js 22.12 or later in the Node 22 series.

```sh
npm --prefix web ci
npm --prefix web run build
go run ./cmd/cadts
```

Open [the workbench](http://127.0.0.1:8080). The command starts the API and a loopback Gaussian OLS reference provider. The workspace and fitted artifacts are stored under `.cadts-local/` by default. Set `-data` to use a different workspace. Stop the process before copying a workspace and keep its `state/` and `fits/` directories together.

## Enterprise Walkthrough

The recording below walks through the full **CADTS Enterprise** workflow running locally with an `execution.Engine` active:

![CADTS Enterprise Walkthrough](docs/assets/cadts-walkthrough.gif)

1. **Load example:** Pick the 2-stage **Filtration and polishing** starter in the Twin sidebar and click **Load example**.
2. **Save & compile:** Save the twin (`Revision 1`) and click **Compile and preview** to inspect the interactive process DAG and deterministic SHA-256 digest.
3. **Dataset & provenance check:** Switch to **Training**, save the dataset snapshot, set bootstrap replicates (`100`), and click **Preview batch alignment** to review forwarded means vs. same-batch measurement fallbacks (`prepare_load.mass`, `prepare_load.volume`).
4. **Train:** Click **Train new version** to run the initial fit and 100 bootstrap replicates in the background worker.
5. **Configure scenario:** Click **Predict with this version**, load `scenario 1` (`standard` and `lower-pressure`), choose stage outputs, and set interval level `0.9`.
6. **Inspect uncertainty:** Run the prediction to view `studentized-bootstrap/v1` pointwise intervals and right-side half-violins across stages (`g` and `L`).
7. **Export & replay:** Review exact lower/mean/upper bounds in the table or click **Export CSV**.

## Execution engine

CADTS separates the open orchestration platform (DAG compiler, deterministic transforms, manifest persistence, pruned mean execution, authorization, HTTP API/UI, and remote provider transport) from the statistical training and uncertainty engine behind the [`execution.Engine`](internal/execution/engine.go) interface.

- **Public repository**: compiles and runs the workbench, DAG compilation/preview, dataset management, and mean evaluation on saved manifests. Training preview, training, and interval prediction return HTTP `501` until an `execution.Engine` is registered.
- **Licensed / custom engine**: the reference implementation of the published model-based bootstrap and `studentized-bootstrap/v1` interval algorithm is licensed separately and excluded from the public repository. To slot in the licensed engine or your own implementation, register it at startup and verify it against the conformance suite:

```go
func init() {
    execution.RegisterDefaultEngine(myEngine)
}
```

See the [execution engine contract](docs/execution/engine-contract.md) (including `execution.VerifyEngineContract`), [training specification](docs/execution/training.md), and [prediction specification](docs/execution/prediction.md).

## Train and run the examples

With an execution engine registered:

1. In **Twin**, choose a bundled industry example in the sidebar (**Filtration**, **Biologics mAb**, **EV Assembly**, or **Support Hotline**), click **Load example**, then **Compile and preview** and **Save twin**.
2. In **Training**, save the supplied dataset. Select **Preview batch alignment** to inspect forwarded means, outside-cohort evaluations, and same-batch measurement fallbacks.
3. Select **Train new version**. After the job finishes, select **Predict with this version**. Load an example scenario (or import a scenario CSV), choose outputs, and run it.
4. Inspect the interactive half-violin prediction chart, initial means, and pointwise intervals. Export results as CSV from the prediction or job view.
5. Save a revised dataset snapshot and train again. Choose an earlier trained version when you need to replay its prediction. To reproduce the intervals, keep the scenario, interval level and prediction seed the same.

CSV import expects one header row, a batch ID column and finite numeric values. Use a separate table for each set of observed rows. When the same column name occurs in several tables, review the draft mapping and select the intended table explicitly.

## Model services and identity

The built-in provider supports linear, quadratic, and multi-input/multi-output OLS with Gaussian residual draws. An external provider can implement the same batched HTTP contract with `POST /v1/fit`, `/v1/mean`, `/v1/sample` and `/v1/scale`. Fit retries must return the same artifact for the same request ID. See the [provider HTTP contract](docs/remote/provider-contract.md), [transport types](internal/remote/transport.go) and [reference provider](internal/reference/provider.go).

Use `-provider-url`, a distinct stable `-connection-id`, and the server environment variable `CADTS_PROVIDER_TOKEN` to point the local workbench at a compatible provider. Supply `-catalog path/to/catalog.json` to describe recipes and their ordered signatures. Registered transform implementations remain in Go. The reference provider can also run independently with `-reference-only -listen 127.0.0.1:8090` and the same environment variable. Keep the connection identity tied to the provider's artifact namespace.

The local server listens on a numeric loopback address and signs in a built-in owner. The API supports project-scoped roles through an identity adapter. Company sign-in and persistent user grants require integration with the company’s identity provider. The [delegated transport](internal/remote/exchange.go) provides the token exchange path for that integration.

## Verification

Run `go test -race ./...` and `go vet ./...`. With an execution engine registered, the API smoke script verifies training and prediction across a real process restart:

```sh
python3 scripts/workbench_smoke.py train --state /tmp/cadts-smoke.json
# Restart CADTS with the same data directory.
python3 scripts/workbench_smoke.py verify --state /tmp/cadts-smoke.json
```

## Further reading

- [Internal architecture & package map](docs/README.md) · [Architecture & contracts baseline](MVP_REFERENCE.md)
- [External model provider HTTP contract](docs/remote/provider-contract.md) (bring your own Python/R/Go model server)
- [Kubernetes deployment & config reference](deploy/README.md) · [Operations & runbook](docs/operations/README.md)
- [AI agent experiment skill](skills/cadts-experiments/SKILL.md) (alongside runtime `GET /openapi.json` and `GET /llms.txt`)
- [License](LICENSE)
