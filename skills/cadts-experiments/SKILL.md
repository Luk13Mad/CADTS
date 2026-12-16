---
name: cadts-experiments
description: Run statistical digital twin experiments against a CADTS server over its /api/v1 HTTP API — discovering available models and operations, compiling process DAGs, uploading datasets, checking batch alignment fallbacks, training bootstrap versions, and running scenario predictions with uncertainty intervals.
---

# Running Digital Twin Experiments on CADTS

Use this skill when acting on behalf of a scientist to author, validate, train, or query statistical digital twins through a running CADTS workbench HTTP API (`BASE`, e.g. `http://127.0.0.1:8080`).

## 1. Discover API Schema, Session, Projects, and Catalog First

Never guess model names, port signatures, project IDs, or connection IDs. Inspect them live:

- Machine-readable discovery (unauthenticated read-only):
  - `GET $BASE/openapi.json` → OpenAPI 3.1.0 specification covering `/api/v1/*`, `/auth/*`, `/healthz`, `/readyz`, `/metrics`, and `/llms.txt`.
  - `GET $BASE/llms.txt` → concise entrypoint summary for agents.
- Authentication:
  - In hosted deployments, pass an OIDC Bearer token (`Authorization: Bearer $CADTS_TOKEN`) obtained for the scientist's user identity — never a shared service account.
  - The bundled CLI wrapper `cadts client` sends `Authorization: Bearer $CADTS_TOKEN` against `$CADTS_BASE_URL` for `session`, `catalog`, `openapi`, `llms`, `projects`, `project`, `compile`, `train`, `predict`, `job`, and `wait` (supporting `-idempotency-key`).
- Live inspection:

1. `GET $BASE/api/v1/session` → returns `User`, visible `Projects` (`ID`, `Name`, `Role`), and configured provider `Connections`.
2. `GET $BASE/api/v1/catalog` → returns `models` and `operations`, each with `version`, ordered `arguments`, and ordered `results`.
3. `GET $BASE/api/v1/projects/{project}` → returns `Twins`, lightweight `Datasets` (`ID`, `Name`, `TableNames`), `Versions` (`ID`, `TwinID`, `Revision`, `Replicates`, `MeasuredInputs`, `Targets`, `Plan`), and `Jobs`.
   - To inspect a dataset's full tables/columns/batch IDs (e.g. to build a training mapping), call `GET $BASE/api/v1/projects/{project}/datasets/{dataset}`.

Respect the user's role: `consumer` can only inspect published twins and run predictions on their own jobs; `creator` and `owner` can also author twins, upload/delete datasets, preview alignment, and train versions.

## 2. Standard Experiment Workflow

Let `P = $BASE/api/v1/projects/{project}`.

1. **Author & compile the process DAG (dry-run before saving)**
   - `POST $P/compile` with a `DAGSpec` (uses **lower-camel-case** keys: `version: "v1"`, `stages`, `transforms`, `externalInputs`).
   - Every stage input must be used by at least one model and supplied by exactly one source (either an `externalInputs` entry or a transform target). Every stage output must be written by exactly one model.
   - If compilation returns `400`, read `{"error": "..."}` and fix the specific stage/port wiring before proceeding.
   - Save with `POST $P/twins` (`{"Name": "...", "Spec": ...}`) or update with `PUT $P/twins/{twin}` including the current `Revision`.

2. **Upload dataset snapshot (if training new data)**
   - `POST $P/datasets` with `{"Name": "...", "Tables": { "<tableName>": { "IDs": [...], "Columns": [{"Name": "...", "Unit": "...", "Values": [...]}] } }}`.
   - All values must be finite numbers, all `IDs` unique and non-blank, and column lengths must match `IDs`.

3. **Always preview batch alignment before training**
   - `POST $P/twins/{twin}/training-preview` with `TrainInput` (**PascalCase** keys: `DatasetID`, `ExternalInputs`, `Mappings`, `Replicates`, `RootSeed`).
   - Inspect the returned `[]EdgeAlignment` (`Transform`, `Argument`, `Forwarded`, `Evaluated`, `Measured`).
   - **Important**: If any edge has non-empty `Measured` (same-batch measurement fallbacks), explicitly report the count and affected batches/edges to the scientist before or alongside training, as fallbacks can affect interval calibration.

4. **Train a version & poll the job directly**
   - `POST $P/twins/{twin}/train` (pass `Idempotency-Key` header on retries) → returns `202 Accepted` with a job `ID`.
   - Poll `GET $P/jobs/{job}` (or `cadts client -project $PROJ -job $JOB wait`) until `Status` leaves `queued` / `running`.
   - Do **not** spam `GET $P` in a tight loop while polling.
   - On `succeeded`, use `job.VersionID` for predictions.
   - On `awaiting_authorization`, **stop and ask the scientist to renew provider authorization**, then call `POST $P/jobs/{job}/reauthorize`.
   - On `failed`, report `job.Error`; only call `POST $P/jobs/{job}/retry` if the failure was transient.

5. **Run scenario predictions**
   - `POST $P/twins/{twin}/predict` with:
     ```json
     {
       "VersionID": "<version-id>",
       "Inputs": { "IDs": ["scenario-1"], "Columns": [{"Name": "...", "Unit": "...", "Values": [...]}] },
       "Targets": [{"stage": "<stage-id>", "port": "<port-name>"}],
       "Level": 0.9,
       "Seed": 42
     }
     ```
   - Use `Level: 0` for mean-only predictions; use `0 < Level < 1` (requires `Replicates >= 2`) for uncertainty intervals.
   - You may request intermediate and terminal ports in the same call; CADTS automatically prunes execution to ancestor stages of `Targets` and only requires external inputs consumed by that subgraph.
   - Poll `GET $P/jobs/{job}` to retrieve `Result` (`Outputs`, `Bounds`, `Method`, `Level`, `Replicates`).

6. **Cleanup (only when requested)**
   - `DELETE $P/datasets/{dataset}` deletes an unreferenced dataset (`409` if used by a trained version or active training job).
   - `DELETE $P/twins/{twin}` deletes a twin along with its versions and job history (`409` if active jobs exist). Ask the scientist before deleting saved twins or datasets.

## 3. Statistical Reporting Guardrails

When presenting prediction results back to the scientist:
- State the **point prediction** (`Outputs[].Values`), **interval bounds** (`Bounds[].Lower` / `Upper`), **nominal level**, and **replicate count**.
- Describe `studentized-bootstrap/v1` intervals accurately: they are **pointwise prediction intervals for one future measured observation** at each `(batch, output)` setting — **not** confidence intervals for the conditional mean and **not** simultaneous intervals across multiple outputs or scenarios.
- If the selected version has `MeasuredInputs > 0`, note that training used same-batch measurement fallbacks and intervals should be interpreted with that provenance caveat.
- Never fabricate or extrapolate uncertainty bounds beyond what the API returned; if a scenario needs different settings or higher replicates, run a new prediction or training job.
