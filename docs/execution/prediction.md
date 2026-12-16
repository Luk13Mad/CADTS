# Mean & Interval Prediction (`internal/execution`)

Mirrors & specification:
* [mean.go](../../internal/execution/mean.go) — `Executor.Mean`, `MeanWithObserver`, `checkPlan`, `resolveActiveGraph`, `runModel`, `runTransform`
* [engine.go](../../internal/execution/engine.go) / [engine-contract.md](engine-contract.md) — `Engine.PredictInterval`, `IntervalPrediction`, `Bounds`, `Distribution`, `IntervalOptions`

*Note: Section 2 specifies the published `studentized-bootstrap/v1` interval algorithm behind `execution.Engine.PredictInterval`. The reference implementation is licensed separately and excluded from the public repository.*

## 1. Pruned Mean Graph Execution (`mean.go`)

`Executor.Mean` executes only the ancestor subgraph required by `targets` (supporting intermediate and terminal stage ports):

1. `resolveActiveGraph` validates `targets` (non-empty, unique, produced by the plan) and walks `plan.Steps` backward to compute the minimal set of needed models, transforms, and external inputs.
2. `checkPlan` verifies valid `FitHandle`s and registered `Operations` for that active subgraph.
3. `inputs.Align(inputs.IDs, active.external)` validates and extracts only the required external inputs in caller row order.
4. Walks `plan.Steps` forward, executing only active models and transforms.

## 2. Parallel Studentized Prediction Intervals (`Engine.PredictInterval`)

`IntervalPredictor.Predict` (wrapped serially by `Manifest.PredictInterval`) computes pointwise prediction intervals for **one future measured observation** at each `(target, batch)` under `IntervalMethod = "studentized-bootstrap/v1"` (requires `0 < level < 1` and `len(m.Bootstrap) >= 2`):

1. **Initial center (`m0`, `s0`, `designs`):** Runs `executor.mean` on `m.Initial` while recording each active binding's evaluation design `designs[key]` via `observeDesign`, and fetches `initialScales` ($s_0$) via `Provider.ResidualScales`.
2. **Parallel bootstrap replicates (`mb`, `sb`, `y*`):** Runs up to `ReplicateWorkers` goroutines across replicates $b \in \{1 \dots B\}$, reporting progress via `OnReplicate` and writing each replicate's root directly into its own index slot:
   * Evaluates replicate means $m_b$ via `executor.Mean` on `replicate.Fits` and fetches replicate scales $s_b$ via `targetScales`.
   * Draws a future observation $y^*$ from the **initial** fit handle `initial[target.binding]` on `designs[target.binding]` using `trainingSeed(seed, target.binding, replicate.Replicate, "future-observation")` (cached per binding within the replicate).
   * Computes the studentized root:
     $$r_b = \frac{y^* - m_b}{s_b}$$
3. **Quantile inversion:** Sorts each `(target, batch)` root vector, takes linearly interpolated empirical quantiles at $\alpha = (1 - \text{level}) / 2$ and $1 - \alpha$, and returns:
   $$\text{Lower} = m_0 + s_0 \cdot q_{\alpha}, \qquad \text{Upper} = m_0 + s_0 \cdot q_{1 - \alpha}$$

```mermaid
flowchart TD
    In["IntervalPredictor.Predict(inputs, targets, level, seed)"] --> Center["Evaluate initial active subgraph: m0, s0,\nand capture model designs"]
    Center --> Loop["Parallel workers across b = 1..B\n(bounded by ReplicateWorkers)"]
    Loop --> RepMean["Evaluate replicate active subgraph: mb, sb"]
    Loop --> Draw["Sample y* from initial[binding]\non captured initial design"]
    RepMean --> Root["roots[j][i][b] = (y* - mb) / sb"]
    Draw --> Root
    Root --> Sort["Sort roots per target & batch"]
    Sort --> Invert["Lower = m0 + s0 * q((1-level)/2)\nUpper = m0 + s0 * q((1+level)/2)"]
```
