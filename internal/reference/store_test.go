package reference_test

import (
	"context"
	"errors"
	"math"
	"testing"

	"github.com/Luk13Mad/cadts/internal/data"
	"github.com/Luk13Mad/cadts/internal/model"
	"github.com/Luk13Mad/cadts/internal/reference"
)

func TestSharedArtifactStoreReplaysAcrossReplicas(t *testing.T) {
	ctx := context.Background()
	shared := reference.NewMemoryArtifactStore()
	replicaA := reference.Provider{Store: shared}
	replicaB := reference.Provider{Store: shared}

	caller := model.Caller{ProjectID: "proj-1", UserID: "alice"}
	req := model.FitRequest{
		RequestID: "fit-1",
		Recipe: model.Recipe{
			ConnectionID: "ref",
			Reference:    "linear/v1",
			Version:      "1.0.0",
		},
		Inputs: data.Batch{
			IDs:     []string{"b1", "b2", "b3", "b4"},
			Columns: []data.Column{{Name: "x", Unit: "bar", Values: []float64{1, 2, 3, 4}}},
		},
		Observations: data.Batch{
			IDs:     []string{"b1", "b2", "b3", "b4"},
			Columns: []data.Column{{Name: "y", Unit: "L", Values: []float64{3.1, 4.9, 7.2, 8.9}}},
		},
	}

	handle, err := replicaA.Fit(ctx, caller, req)
	if err != nil {
		t.Fatalf("replicaA.Fit: %v", err)
	}

	// Identical Fit on replicaB hits the shared artifact idempotently.
	replayHandle, err := replicaB.Fit(ctx, caller, req)
	if err != nil {
		t.Fatalf("replicaB.Fit idempotent replay: %v", err)
	}
	if replayHandle != handle {
		t.Fatalf("replay handle = %#v, want %#v", replayHandle, handle)
	}

	// Mutated request with same RequestID on replicaB conflicts cleanly.
	conflictReq := req
	conflictReq.Observations = data.Batch{
		IDs:     []string{"b1", "b2", "b3", "b4"},
		Columns: []data.Column{{Name: "y", Unit: "L", Values: []float64{10, 20, 30, 40}}},
	}
	if _, err := replicaB.Fit(ctx, caller, conflictReq); !errors.Is(err, model.ErrConflict) {
		t.Fatalf("replicaB.Fit conflict err = %v, want model.ErrConflict", err)
	}

	// Mean, SampleObserved, and ResidualScales on replicaB match replicaA bit-for-bit.
	evalBatch := data.Batch{
		IDs:     []string{"new-1", "new-2"},
		Columns: []data.Column{{Name: "x", Unit: "bar", Values: []float64{2.5, 5.0}}},
	}
	meanA, err := replicaA.Mean(ctx, caller, handle, evalBatch)
	if err != nil {
		t.Fatalf("replicaA.Mean: %v", err)
	}
	meanB, err := replicaB.Mean(ctx, caller, handle, evalBatch)
	if err != nil {
		t.Fatalf("replicaB.Mean: %v", err)
	}
	for i := range meanA.Columns[0].Values {
		if math.Abs(meanA.Columns[0].Values[i]-meanB.Columns[0].Values[i]) > 1e-12 {
			t.Fatalf("mean mismatch at %d: %v vs %v", i, meanA.Columns[0].Values[i], meanB.Columns[0].Values[i])
		}
	}

	sampleA, err := replicaA.SampleObserved(ctx, caller, handle, evalBatch, 42)
	if err != nil {
		t.Fatalf("replicaA.SampleObserved: %v", err)
	}
	sampleB, err := replicaB.SampleObserved(ctx, caller, handle, evalBatch, 42)
	if err != nil {
		t.Fatalf("replicaB.SampleObserved: %v", err)
	}
	for i := range sampleA.Columns[0].Values {
		if sampleA.Columns[0].Values[i] != sampleB.Columns[0].Values[i] {
			t.Fatalf("sample mismatch at %d: %v vs %v", i, sampleA.Columns[0].Values[i], sampleB.Columns[0].Values[i])
		}
	}

	scalesA, err := replicaA.ResidualScales(ctx, caller, handle)
	if err != nil {
		t.Fatalf("replicaA.ResidualScales: %v", err)
	}
	scalesB, err := replicaB.ResidualScales(ctx, caller, handle)
	if err != nil {
		t.Fatalf("replicaB.ResidualScales: %v", err)
	}
	if scalesA["y"] != scalesB["y"] || scalesB["y"] <= 0 {
		t.Fatalf("scales mismatch: A=%v B=%v", scalesA, scalesB)
	}
}
