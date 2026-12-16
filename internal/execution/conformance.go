package execution

import (
	"context"
	"fmt"
	"math"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/Luk13Mad/cadts/internal/data"
	"github.com/Luk13Mad/cadts/internal/model"
	"github.com/Luk13Mad/cadts/internal/process"
)

// VerifyEngineContract runs a black-box conformance test suite verifying that
// eng satisfies the CADTS platform contract for ReviewTraining, Train, and
// PredictInterval (manifest validity, idempotent FitRequest.RequestIDs across
// retries, unit validation, context cancellation, ordered finite bounds, and
// normalized density profiles). Call this helper from any custom or licensed
// Engine's test suite.
func VerifyEngineContract(t *testing.T, eng Engine) {
	t.Helper()
	if eng == nil {
		t.Fatal("VerifyEngineContract requires a non-nil Engine")
	}

	plan := conformancePlan(t)
	ops := DefaultOperations()

	t.Run("ReviewTraining/valid_and_fallback_provenance", func(t *testing.T) {
		req := conformanceRequest(2)
		edges, err := eng.ReviewTraining(t.Context(), plan, req, ops)
		if err != nil {
			t.Fatalf("ReviewTraining failed on valid request: %v", err)
		}
		if len(edges) == 0 {
			t.Fatal("expected non-empty EdgeAlignment for two-stage graph")
		}
		var hasMeasured bool
		for _, edge := range edges {
			if slices.Contains(edge.Measured, "b3") {
				hasMeasured = true
			}
		}
		if !hasMeasured {
			t.Fatalf("expected batch b3 (missing upstream external input) to be reported as Measured: %+v", edges)
		}
	})

	t.Run("ReviewTraining/rejects_unit_mismatch_and_tampered_digest", func(t *testing.T) {
		req := conformanceRequest(2)
		req.ExternalInputs["feed"] = data.ColumnRef{Table: "feed", Column: "x", Unit: "kg"}
		if _, err := eng.ReviewTraining(t.Context(), plan, req, ops); err == nil {
			t.Fatal("expected ReviewTraining to reject incompatible unit")
		}

		badPlan := plan
		badPlan.Digest = "tampered"
		if _, err := eng.ReviewTraining(t.Context(), badPlan, conformanceRequest(2), ops); err == nil {
			t.Fatal("expected ReviewTraining to reject tampered plan digest")
		}
	})

	t.Run("Train/manifest_validity_and_idempotent_request_ids", func(t *testing.T) {
		req := conformanceRequest(4)
		firstProv := &conformanceProvider{}
		manifestA, err := eng.Train(t.Context(), plan, req, TrainOptions{
			Provider: firstProv, Operations: ops, ReplicateWorkers: 2,
		})
		if err != nil {
			t.Fatalf("Train failed: %v", err)
		}
		if err := manifestA.Validate(); err != nil {
			t.Fatalf("returned manifest failed Manifest.Validate(): %v", err)
		}
		if manifestA.RunID != req.RunID || manifestA.DatasetID != req.DatasetID || manifestA.RootSeed != req.RootSeed {
			t.Fatalf("manifest provenance mismatch: %+v", manifestA)
		}
		if len(manifestA.Bootstrap) != req.Replicates {
			t.Fatalf("expected %d bootstrap replicates, got %d", req.Replicates, len(manifestA.Bootstrap))
		}

		// Re-running with the same RunID must produce the exact same set of
		// FitRequest.RequestIDs so checkpoint recovery is idempotent.
		secondProv := &conformanceProvider{}
		if _, err := eng.Train(t.Context(), plan, req, TrainOptions{
			Provider: secondProv, Operations: ops, ReplicateWorkers: 1,
		}); err != nil {
			t.Fatalf("second Train failed: %v", err)
		}
		idsA := firstProv.sortedRequestIDs()
		idsB := secondProv.sortedRequestIDs()
		if len(idsA) == 0 || !reflect.DeepEqual(idsA, idsB) {
			t.Fatalf("FitRequest.RequestIDs not deterministic across retries:\nrun1=%v\nrun2=%v", idsA, idsB)
		}
		for i := 1; i < len(idsA); i++ {
			if idsA[i] == idsA[i-1] {
				t.Fatalf("duplicate FitRequest.RequestID %q within one training run", idsA[i])
			}
		}

		// Zero replicates must produce a valid mean-only manifest.
		zeroReq := conformanceRequest(0)
		zeroProv := &conformanceProvider{}
		zeroManifest, err := eng.Train(t.Context(), plan, zeroReq, TrainOptions{
			Provider: zeroProv, Operations: ops,
		})
		if err != nil {
			t.Fatalf("Train(Replicates=0) failed: %v", err)
		}
		if err := zeroManifest.Validate(); err != nil {
			t.Fatalf("zero-replicate manifest invalid: %v", err)
		}
		if len(zeroManifest.Bootstrap) != 0 {
			t.Fatalf("expected 0 bootstrap replicates, got %d", len(zeroManifest.Bootstrap))
		}
	})

	t.Run("Train/respects_cancelled_context", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		prov := &conformanceProvider{}
		if _, err := eng.Train(ctx, plan, conformanceRequest(2), TrainOptions{Provider: prov, Operations: ops}); err == nil {
			t.Fatal("expected cancelled Train to return an error")
		}
		if len(prov.sortedRequestIDs()) != 0 {
			t.Fatal("Train dispatched provider fits despite pre-cancelled context")
		}
	})

	t.Run("PredictInterval/bounds_progress_and_validation", func(t *testing.T) {
		req := conformanceRequest(6)
		prov := &conformanceProvider{}
		manifest, err := eng.Train(t.Context(), plan, req, TrainOptions{
			Provider: prov, Operations: ops, ReplicateWorkers: 2,
		})
		if err != nil {
			t.Fatalf("Train failed: %v", err)
		}

		inputs := data.Batch{
			IDs: []string{"sc-1", "sc-2"},
			Columns: []data.Column{
				{Name: "feed", Unit: "g", Values: []float64{10, 20}},
			},
		}
		targets := []process.PortRef{
			{Stage: "s1", Port: "mid"},
			{Stage: "s2", Port: "out"},
		}
		var maxProgress atomic.Int64
		pred, err := eng.PredictInterval(t.Context(), manifest, inputs, targets, IntervalOptions{
			Provider:         prov,
			Operations:       ops,
			ReplicateWorkers: 2,
			Level:            0.9,
			Seed:             17,
			OnReplicate: func(done int) {
				if done < 1 || done > req.Replicates {
					t.Errorf("OnReplicate out of range: %d (replicates=%d)", done, req.Replicates)
				}
				for cur := maxProgress.Load(); int64(done) > cur; cur = maxProgress.Load() {
					if maxProgress.CompareAndSwap(cur, int64(done)) {
						break
					}
				}
			},
		})
		if err != nil {
			t.Fatalf("PredictInterval failed: %v", err)
		}
		if pred.Method == "" || pred.Level != 0.9 || pred.Replicates != req.Replicates {
			t.Fatalf("unexpected prediction metadata: method=%q level=%g reps=%d", pred.Method, pred.Level, pred.Replicates)
		}
		if !slices.Equal(pred.IDs, inputs.IDs) || len(pred.Outputs) != len(targets) || len(pred.Bounds) != len(targets) {
			t.Fatalf("unexpected output/bounds shape: %+v", pred)
		}
		for j, out := range pred.Outputs {
			if out.Port != targets[j] {
				t.Fatalf("output %d port=%v, want %v", j, out.Port, targets[j])
			}
			b := pred.Bounds[j]
			if len(b.Lower) != len(inputs.IDs) || len(b.Upper) != len(inputs.IDs) {
				t.Fatalf("bounds %d length mismatch", j)
			}
			for i := range inputs.IDs {
				if math.IsNaN(out.Values[i]) || math.IsInf(out.Values[i], 0) ||
					math.IsNaN(b.Lower[i]) || math.IsInf(b.Lower[i], 0) ||
					math.IsNaN(b.Upper[i]) || math.IsInf(b.Upper[i], 0) ||
					!(b.Lower[i] <= b.Upper[i]) {
					t.Fatalf("invalid prediction at target %d row %d: mean=%g [%g, %g]",
						j, i, out.Values[i], b.Lower[i], b.Upper[i])
				}
				if len(b.Distributions) > 0 {
					d := b.Distributions[i]
					if len(d.Densities) == 0 || !(d.Min <= b.Lower[i]) || !(d.Max >= b.Upper[i]) {
						t.Fatalf("invalid distribution grid at target %d row %d: %+v vs [%g, %g]",
							j, i, d, b.Lower[i], b.Upper[i])
					}
					for _, y := range d.Densities {
						if math.IsNaN(y) || y < 0 || y > 1 {
							t.Fatalf("distribution density out of [0,1]: %g", y)
						}
					}
				}
			}
		}

		// Invalid level and cancelled context must be rejected.
		if _, err := eng.PredictInterval(t.Context(), manifest, inputs, targets, IntervalOptions{
			Provider: prov, Operations: ops, Level: 1.0, Seed: 1,
		}); err == nil {
			t.Fatal("expected PredictInterval to reject Level == 1.0")
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := eng.PredictInterval(ctx, manifest, inputs, targets, IntervalOptions{
			Provider: prov, Operations: ops, Level: 0.9, Seed: 1,
		}); err == nil {
			t.Fatal("expected PredictInterval to reject cancelled context")
		}
	})
}

func conformancePlan(t *testing.T) process.CompiledPlan {
	t.Helper()
	spec := process.DAGSpec{
		Version: "v1",
		Stages: []process.DAGStage{
			{
				ID: "s1", Inputs: []string{"x"}, Outputs: []string{"mid"},
				Models: []process.StageModel{{
					ID: "m1", ModelRef: "linear/v1",
					Inputs: map[string]string{"x": "x"}, Outputs: map[string]string{"y": "mid"},
				}},
			},
			{
				ID: "s2", Inputs: []string{"x"}, Outputs: []string{"out"},
				Models: []process.StageModel{{
					ID: "m2", ModelRef: "linear/v1",
					Inputs: map[string]string{"x": "x"}, Outputs: map[string]string{"y": "out"},
				}},
			},
		},
		Transforms: []process.Transform{{
			ID: "link", Operation: "identity/v1",
			Sources: map[string]process.PortRef{"v": {Stage: "s1", Port: "mid"}},
			Targets: map[string][]process.PortRef{"v": {{Stage: "s2", Port: "x"}}},
		}},
		ExternalInputs: map[string][]process.PortRef{
			"feed": {{Stage: "s1", Port: "x"}},
		},
	}
	catalog := process.CatalogSnapshot{
		Models: map[string]process.Descriptor{
			"linear/v1": {Version: "1.0.0", Arguments: []string{"x"}, Results: []string{"y"}},
		},
		Operations: map[string]process.Descriptor{
			"identity/v1": {Version: "1.0.0", Arguments: []string{"v"}, Results: []string{"v"}},
		},
	}
	plan, err := process.Compile(spec, catalog)
	if err != nil {
		t.Fatal(err)
	}
	return plan
}

func conformanceRequest(replicates int) TrainingRequest {
	return TrainingRequest{
		RunID:     "conformance-run",
		DatasetID: "conformance-ds",
		Dataset: data.Dataset{
			"feed": {
				IDs:     []string{"b1", "b2", "b4", "b5"},
				Columns: []data.Column{{Name: "x", Unit: "g", Values: []float64{2, 4, 6, 8}}},
			},
			"s1": {
				IDs:     []string{"b1", "b2", "b3", "b4", "b5"},
				Columns: []data.Column{{Name: "mid", Unit: "g", Values: []float64{4.1, 7.9, 10.2, 12.1, 15.8}}},
			},
			"s2": {
				IDs:     []string{"b1", "b2", "b3", "b4", "b5"},
				Columns: []data.Column{{Name: "out", Unit: "g", Values: []float64{5.2, 8.9, 11.1, 13.0, 17.2}}},
			},
		},
		ExternalInputs: map[string]data.ColumnRef{
			"feed": {Table: "feed", Column: "x", Unit: "g"},
		},
		Bindings: map[model.Binding]TrainingBinding{
			{Stage: "s1", Model: "m1"}: {
				BatchIDs:  []string{"b1", "b2", "b4", "b5"},
				Responses: map[string]data.ColumnRef{"mid": {Table: "s1", Column: "mid", Unit: "g"}},
			},
			{Stage: "s2", Model: "m2"}: {
				BatchIDs:  []string{"b1", "b2", "b3", "b4", "b5"},
				Responses: map[string]data.ColumnRef{"out": {Table: "s2", Column: "out", Unit: "g"}},
			},
		},
		Connections: map[model.Binding]string{
			{Stage: "s1", Model: "m1"}: "test-conn",
			{Stage: "s2", Model: "m2"}: "test-conn",
		},
		RootSeed:   42,
		Replicates: replicates,
	}
}

type conformanceProvider struct {
	mu         sync.Mutex
	requestIDs []string
}

func (p *conformanceProvider) sortedRequestIDs() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := slices.Clone(p.requestIDs)
	slices.Sort(out)
	return out
}

func (p *conformanceProvider) Fit(_ context.Context, req model.FitRequest) (model.FitHandle, error) {
	p.mu.Lock()
	p.requestIDs = append(p.requestIDs, req.RequestID)
	p.mu.Unlock()
	return model.FitHandle{ConnectionID: req.Recipe.ConnectionID, ID: fmt.Sprintf("fit-%s", req.RequestID)}, nil
}

func (p *conformanceProvider) Mean(_ context.Context, _ model.FitHandle, inputs data.Batch) (data.Batch, error) {
	vals := make([]float64, len(inputs.IDs))
	for i, x := range inputs.Columns[0].Values {
		vals[i] = 1.5*x + 0.5
	}
	return data.Batch{
		IDs:     slices.Clone(inputs.IDs),
		Columns: []data.Column{{Name: "y", Unit: inputs.Columns[0].Unit, Values: vals}},
	}, nil
}

func (p *conformanceProvider) SampleObserved(_ context.Context, _ model.FitHandle, inputs data.Batch, seed uint64) (data.Batch, error) {
	vals := make([]float64, len(inputs.IDs))
	for i, x := range inputs.Columns[0].Values {
		offset := float64((seed+uint64(i))%5) - 2.0
		vals[i] = 1.5*x + 0.5 + 0.25*offset
	}
	return data.Batch{
		IDs:     slices.Clone(inputs.IDs),
		Columns: []data.Column{{Name: "y", Unit: inputs.Columns[0].Unit, Values: vals}},
	}, nil
}

func (p *conformanceProvider) ResidualScales(_ context.Context, _ model.FitHandle) (map[string]float64, error) {
	return map[string]float64{"y": 0.5}, nil
}
