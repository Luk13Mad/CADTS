package workbench

import (
	"context"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/Luk13Mad/cadts/internal/data"
	"github.com/Luk13Mad/cadts/internal/execution"
	"github.com/Luk13Mad/cadts/internal/model"
	"github.com/Luk13Mad/cadts/internal/process"
	"github.com/Luk13Mad/cadts/internal/reference"
)

type countingBackend struct {
	reference.Provider
	fits   atomic.Int64
	means  atomic.Int64
	sample atomic.Int64
	scales atomic.Int64
}

func (c *countingBackend) Fit(ctx context.Context, caller model.Caller, req model.FitRequest) (model.FitHandle, error) {
	c.fits.Add(1)
	return c.Provider.Fit(ctx, caller, req)
}

func (c *countingBackend) Mean(ctx context.Context, caller model.Caller, h model.FitHandle, x data.Batch) (data.Batch, error) {
	c.means.Add(1)
	return c.Provider.Mean(ctx, caller, h, x)
}

func (c *countingBackend) SampleObserved(ctx context.Context, caller model.Caller, h model.FitHandle, x data.Batch, seed uint64) (data.Batch, error) {
	c.sample.Add(1)
	return c.Provider.SampleObserved(ctx, caller, h, x, seed)
}

func (c *countingBackend) ResidualScales(ctx context.Context, caller model.Caller, h model.FitHandle) (map[string]float64, error) {
	c.scales.Add(1)
	return c.Provider.ResidualScales(ctx, caller, h)
}

func TestWorkloadRPCCountAndScaleCaching(t *testing.T) {
	dir := t.TempDir()
	store := openTestStore(t, filepath.Join(dir, "state"))
	defer store.Close()

	const replicates = 6
	jobFixture(t, store, replicates)
	backend := &countingBackend{Provider: reference.NewMemoryProvider()}
	runner := Runner{Repo: store, Transport: backend, Engine: testEngine(), WorkerID: "bench-worker"}

	// Train K=1 binding with B=6 replicates -> exact (B+1)*K = 7 fit RPCs.
	nextJob(t, runner, t.Context())
	if got := backend.fits.Load(); got != replicates+1 {
		t.Fatalf("training fit RPC count = %d, want (B+1)*K = %d", got, replicates+1)
	}

	// Queue an interval prediction and verify per-job ResidualScales caching caps
	// scale calls to at most the number of unique handles evaluated (never repeated).
	predJob := Job{
		ID: "pred-count", ProjectID: projectID, UserID: creator, TwinID: "twin", Revision: 1,
		Kind: "predict", Status: queued, Total: replicates + 1,
		Predict: &PredictInput{
			VersionID: "train",
			Inputs:    data.Batch{IDs: []string{"s1", "s2"}, Columns: []data.Column{{Name: "x", Values: []float64{1.5, 2.5}}}},
			Targets:   []process.PortRef{{Stage: "stage", Port: "y"}},
			Level:     0.9,
			Seed:      11,
		},
	}
	if err := store.update(func(s *state) error {
		s.Jobs[predJob.ID] = predJob
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	nextJob(t, runner, t.Context())

	if execution.HasDefaultEngine() {
		// Initial fit + B replicate fits = B+1 unique handles; cached scale calls <= B+1.
		if got := backend.scales.Load(); got < 1 || got > replicates+1 {
			t.Fatalf("unexpected cached scale RPC count: got %d (want 1..%d)", got, replicates+1)
		}
	}

	// When the full proprietary engine is active, verify (B+1)*K fit count on the
	// multi-stage (K=2) filtration example as well.
	if execution.HasDefaultEngine() {
		ex := loadFiltrationExample(t)
		plan, err := process.Compile(ex.Spec, reference.Catalog())
		if err != nil {
			t.Fatal(err)
		}
		ex.Dataset.ID = "ds-count"
		ex.Training.DatasetID = "ds-count"
		ex.Training.Replicates = 8
		req := trainingRequest("run-count", ex.Dataset, ex.Training)

		counting := &countingBackend{Provider: reference.NewMemoryProvider()}
		caller := model.Caller{ProjectID: "count", UserID: "bench"}
		tp, err := model.TrainingForCaller(caller, counting)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := execution.DefaultEngine().Train(t.Context(), plan, req, execution.TrainOptions{
			Provider:   tp,
			Operations: execution.DefaultOperations(),
		}); err != nil {
			t.Fatal(err)
		}
		const k = 2
		wantFits := int64((ex.Training.Replicates + 1) * k)
		if got := counting.fits.Load(); got != wantFits {
			t.Fatalf("filtration fit RPC count = %d, want (B+1)*K = %d", got, wantFits)
		}
	}
}

func BenchmarkFiltrationTrainPredict(b *testing.B) {
	catalog := reference.Catalog()
	spec := process.DAGSpec{
		Version: "v1",
		Stages: []process.DAGStage{{ID: "stage", Inputs: []string{"x"}, Outputs: []string{"y"},
			Models: []process.StageModel{{ID: "fit", ModelRef: "linear/v1", Inputs: map[string]string{"x": "x"}, Outputs: map[string]string{"y": "y"}}}}},
		ExternalInputs: map[string][]process.PortRef{"x": {{Stage: "stage", Port: "x"}}},
	}
	plan, err := process.Compile(spec, catalog)
	if err != nil {
		b.Fatal(err)
	}
	ids := []string{"1", "2", "3", "4", "5", "6"}
	ds := data.Dataset{
		"obs": {
			IDs: ids,
			Columns: []data.Column{
				{Name: "x", Unit: "bar", Values: []float64{1, 2, 3, 4, 5, 6}},
				{Name: "y", Unit: "L", Values: []float64{2.1, 4.0, 6.2, 8.1, 10.0, 12.1}},
			},
		},
	}
	req := execution.TrainingRequest{
		RunID:          "bench-run",
		DatasetID:      "bench-ds",
		Dataset:        ds,
		ExternalInputs: map[string]data.ColumnRef{"x": {Table: "obs", Column: "x"}},
		RootSeed:       7,
		Replicates:     10,
		Bindings: map[model.Binding]execution.TrainingBinding{
			{Stage: "stage", Model: "fit"}: {BatchIDs: ids, Responses: map[string]data.ColumnRef{"y": {Table: "obs", Column: "y"}}},
		},
		Connections: map[model.Binding]string{{Stage: "stage", Model: "fit"}: "reference"},
	}
	engine := testEngine()
	if engine == nil {
		engine = execution.DefaultEngine()
	}
	ops := execution.DefaultOperations()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		backend := reference.NewMemoryProvider()
		caller := model.Caller{ProjectID: "bench", UserID: "bench"}
		tp, err := model.TrainingForCaller(caller, backend)
		if err != nil {
			b.Fatal(err)
		}
		manifest, err := engine.Train(b.Context(), plan, req, execution.TrainOptions{
			Provider:   tp,
			Operations: ops,
		})
		if err != nil {
			b.Fatal(err)
		}
		ip, err := model.IntervalsForCaller(caller, backend)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := engine.PredictInterval(b.Context(), manifest, data.Batch{
			IDs:     []string{"sc-1"},
			Columns: []data.Column{{Name: "x", Unit: "bar", Values: []float64{3.5}}},
		}, []process.PortRef{{Stage: "stage", Port: "y"}}, execution.IntervalOptions{
			Provider:   ip,
			Operations: ops,
			Level:      0.9,
			Seed:       42,
		}); err != nil {
			b.Fatal(err)
		}
	}
}
