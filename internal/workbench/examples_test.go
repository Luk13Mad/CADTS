package workbench

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/Luk13Mad/cadts/internal/data"
	"github.com/Luk13Mad/cadts/internal/execution"
	"github.com/Luk13Mad/cadts/internal/model"
	"github.com/Luk13Mad/cadts/internal/process"
	"github.com/Luk13Mad/cadts/internal/reference"
)

type exampleEntry struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	Industry string `json:"industry"`
	Summary  string `json:"summary"`
	Path     string `json:"path"`
}

type exampleFixture struct {
	Spec      process.DAGSpec `json:"Spec"`
	Dataset   Dataset         `json:"Dataset"`
	Training  TrainInput      `json:"Training"`
	Scenarios []data.Batch    `json:"Scenarios"`
}

func TestBundledExamplesCompileTrainAndPredict(t *testing.T) {
	publicDir := filepath.Join("..", "..", "web", "public")
	rawIndex, err := os.ReadFile(filepath.Join(publicDir, "examples", "index.json"))
	if err != nil {
		t.Fatal(err)
	}
	var entries []exampleEntry
	if err := json.Unmarshal(rawIndex, &entries); err != nil {
		t.Fatal(err)
	}
	if len(entries) < 4 {
		t.Fatalf("expected at least 4 bundled examples, got %d", len(entries))
	}

	catalog := reference.Catalog()
	ops := execution.DefaultOperations()

	for _, entry := range entries {
		t.Run(entry.ID, func(t *testing.T) {
			raw, err := os.ReadFile(filepath.Join(publicDir, filepath.FromSlash(entry.Path)))
			if err != nil {
				t.Fatal(err)
			}
			var ex exampleFixture
			if err := json.Unmarshal(raw, &ex); err != nil {
				t.Fatalf("unmarshal %s: %v", entry.Path, err)
			}
			if err := ex.Spec.Validate(); err != nil {
				t.Fatalf("spec invalid: %v", err)
			}
			plan, err := process.Compile(ex.Spec, catalog)
			if err != nil {
				t.Fatalf("compile failed: %v", err)
			}
			for name, tbl := range ex.Dataset.Tables {
				if err := tbl.Validate(); err != nil {
					t.Fatalf("dataset table %q invalid: %v", name, err)
				}
			}

			if !execution.HasDefaultEngine() {
				t.Skip("execution engine not installed; skipping training and interval checks")
			}

			ex.Dataset.ID = "ds-" + entry.ID
			ex.Training.DatasetID = ex.Dataset.ID
			ex.Training.Replicates = 50
			req := trainingRequest("run-"+entry.ID, ex.Dataset, ex.Training)

			engine := execution.DefaultEngine()
			alignment, err := engine.ReviewTraining(t.Context(), plan, req, ops)
			if err != nil {
				t.Fatalf("review training failed: %v", err)
			}
			var measured int
			for _, edge := range alignment {
				measured += len(edge.Measured)
			}
			if measured == 0 {
				t.Fatalf("expected %s to exercise measured fallbacks on partial cohorts", entry.ID)
			}

			backend := reference.NewMemoryProvider()
			caller := model.Caller{ProjectID: "examples", UserID: "tester"}
			trainProvider, err := model.TrainingForCaller(caller, backend)
			if err != nil {
				t.Fatal(err)
			}
			manifest, err := engine.Train(t.Context(), plan, req, execution.TrainOptions{
				Provider:         trainProvider,
				Operations:       ops,
				ReplicateWorkers: 4,
			})
			if err != nil {
				t.Fatalf("train failed: %v", err)
			}

			var targets []process.PortRef
			for _, step := range plan.Steps {
				if step.Stage != nil {
					for _, binding := range step.Stage.Models {
						for _, out := range binding.Results {
							targets = append(targets, out.Port)
						}
					}
				}
			}
			if len(targets) == 0 || len(ex.Scenarios) == 0 {
				t.Fatalf("missing targets or scenarios")
			}

			intervalProvider, err := model.IntervalsForCaller(caller, backend)
			if err != nil {
				t.Fatal(err)
			}
			for i, scenario := range ex.Scenarios {
				pred, err := engine.PredictInterval(t.Context(), manifest, scenario, targets, execution.IntervalOptions{
					Provider:         intervalProvider,
					Operations:       ops,
					ReplicateWorkers: 4,
					Level:            0.9,
					Seed:             uint64(100 + i),
				})
				if err != nil {
					t.Fatalf("scenario %d predict failed: %v", i+1, err)
				}
				if len(pred.Outputs) != len(targets) || len(pred.Bounds) != len(targets) {
					t.Fatalf("scenario %d output/bounds count mismatch", i+1)
				}
				for j, out := range pred.Outputs {
					b := pred.Bounds[j]
					if len(b.Distributions) != len(scenario.IDs) {
						t.Fatalf("scenario %d output %v missing distributions", i+1, out.Port)
					}
					for row := range scenario.IDs {
						if math.IsNaN(out.Values[row]) || math.IsInf(out.Values[row], 0) ||
							!(b.Lower[row] <= b.Upper[row]) || len(b.Distributions[row].Densities) == 0 {
							t.Fatalf("scenario %d output %v row %d invalid: mean=%g [%g, %g]",
								i+1, out.Port, row, out.Values[row], b.Lower[row], b.Upper[row])
						}
					}
				}
			}
		})
	}
}
