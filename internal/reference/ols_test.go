package reference

import (
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/Luk13Mad/cadts/internal/data"
	"github.com/Luk13Mad/cadts/internal/model"
)

func TestQuadraticOLSNarrowPredictorCluster(t *testing.T) {
	provider := NewMemoryProvider()
	caller := model.Caller{ProjectID: "p", UserID: "u"}
	ids := []string{"b0", "b1", "b2", "b3", "b4", "b5"}
	// Narrow spread (~1e-5) around a non-zero offset (~4.66), which failed raw Vandermonde QR.
	xs := []float64{4.662590, 4.662593, 4.662596, 4.662599, 4.662602, 4.662605}
	ys := make([]float64, len(xs))
	for i, x := range xs {
		d := (x - 4.6625975) * 1e5
		ys[i] = 2.0 + 0.5*d + 0.3*d*d + float64(i%2)*1e-3
	}
	inputs := data.Batch{IDs: ids, Columns: []data.Column{{Name: "x", Values: xs}}}
	obs := data.Batch{IDs: ids, Columns: []data.Column{{Name: "y", Values: ys}}}

	handle, err := provider.Fit(t.Context(), caller, model.FitRequest{
		Recipe:       model.Recipe{ConnectionID: "ref", Reference: "quadratic/v1", Version: Version},
		Inputs:       inputs,
		Observations: obs,
		RequestID:    "narrow-quad",
	})
	if err != nil {
		t.Fatalf("narrow quadratic fit failed: %v", err)
	}
	pred, err := provider.Mean(t.Context(), caller, handle, inputs)
	if err != nil {
		t.Fatalf("mean prediction failed: %v", err)
	}
	for i, got := range pred.Columns[0].Values {
		if math.Abs(got-ys[i]) > 2e-3 {
			t.Fatalf("row %d: got %g, want near %g", i, got, ys[i])
		}
	}

	// Truly constant predictor must still be rejected as rank deficient.
	constant := data.Batch{IDs: ids, Columns: []data.Column{{Name: "x", Values: []float64{5, 5, 5, 5, 5, 5}}}}
	if _, err := provider.Fit(t.Context(), caller, model.FitRequest{
		Recipe:       model.Recipe{ConnectionID: "ref", Reference: "quadratic/v1", Version: Version},
		Inputs:       constant,
		Observations: obs,
		RequestID:    "const-quad",
	}); err == nil {
		t.Fatal("expected constant predictor to fail as rank deficient")
	}
}

func TestProviderIdempotencyDiskPersistenceAndMultiOutput(t *testing.T) {
	dir := t.TempDir()
	provider := Provider{Directory: dir}
	caller := model.Caller{ProjectID: "proj", UserID: "alice"}

	ids := []string{"b1", "b2", "b3", "b4", "b5", "b6"}
	massIn := []float64{40, 50, 60, 70, 80, 90}
	pressure := []float64{1.2, 2.0, 1.5, 2.4, 1.8, 2.6}
	massOut := make([]float64, len(ids))
	volume := make([]float64, len(ids))
	// Add tiny non-collinear residual so residual scales are strictly positive.
	noise := []float64{0.1, -0.1, 0.2, -0.2, 0.1, -0.1}
	for i := range ids {
		massOut[i] = 2 + 0.8*massIn[i] + 1.5*pressure[i] + noise[i]
		volume[i] = 0.5 + 0.04*massIn[i] + 1.2*pressure[i] + 0.5*noise[i]
	}

	req := model.FitRequest{
		Recipe: model.Recipe{ConnectionID: "ref", Reference: "membrane-performance/v1", Version: Version},
		Inputs: data.Batch{
			IDs: ids,
			Columns: []data.Column{
				{Name: "mass_in", Unit: "g", Values: massIn},
				{Name: "pressure", Unit: "bar", Values: pressure},
			},
		},
		Observations: data.Batch{
			IDs: ids,
			Columns: []data.Column{
				{Name: "product_mass_out", Unit: "g", Values: massOut},
				{Name: "volume", Unit: "L", Values: volume},
			},
		},
		RequestID: "fit-req-1",
	}

	handle, err := provider.Fit(t.Context(), caller, req)
	if err != nil {
		t.Fatalf("disk Fit failed: %v", err)
	}
	// Identical retry returns the exact same handle.
	again, err := provider.Fit(t.Context(), caller, req)
	if err != nil || again != handle {
		t.Fatalf("idempotent retry mismatch: %+v vs %+v, err=%v", again, handle, err)
	}
	// Reusing the same RequestID with different inputs must fail.
	mutated := req
	mutated.Seed = 999
	if _, err := provider.Fit(t.Context(), caller, mutated); err == nil || !strings.Contains(err.Error(), "different inputs") {
		t.Fatalf("expected conflict on reused RequestID, got %v", err)
	}

	// Reload through a fresh Provider pointing at the same directory.
	reloaded := Provider{Directory: dir}
	scales, err := reloaded.ResidualScales(t.Context(), caller, handle)
	if err != nil || !(scales["product_mass_out"] > 0) || !(scales["volume"] > 0) {
		t.Fatalf("unexpected scales after reload: %+v, %v", scales, err)
	}

	// SampleObserved is deterministic by (seed, batchID, response) regardless of row order.
	eval := data.Batch{
		IDs: []string{"s1", "s2"},
		Columns: []data.Column{
			{Name: "mass_in", Unit: "g", Values: []float64{55, 75}},
			{Name: "pressure", Unit: "bar", Values: []float64{1.6, 2.2}},
		},
	}
	drawA, err := reloaded.SampleObserved(t.Context(), caller, handle, eval, 42)
	if err != nil {
		t.Fatal(err)
	}
	drawB, err := reloaded.SampleObserved(t.Context(), caller, handle, eval, 42)
	if err != nil || !reflect.DeepEqual(drawA, drawB) {
		t.Fatalf("SampleObserved not deterministic: %+v vs %+v, err=%v", drawA, drawB, err)
	}
	reversed := data.Batch{
		IDs: []string{"s2", "s1"},
		Columns: []data.Column{
			{Name: "mass_in", Unit: "g", Values: []float64{75, 55}},
			{Name: "pressure", Unit: "bar", Values: []float64{2.2, 1.6}},
		},
	}
	drawRev, err := reloaded.SampleObserved(t.Context(), caller, handle, reversed, 42)
	if err != nil {
		t.Fatal(err)
	}
	for c := range drawA.Columns {
		if drawA.Columns[c].Values[0] != drawRev.Columns[c].Values[1] || drawA.Columns[c].Values[1] != drawRev.Columns[c].Values[0] {
			t.Fatalf("SampleObserved depended on row order for column %q", drawA.Columns[c].Name)
		}
	}

	// Insufficient degrees of freedom (n <= p) must be rejected.
	tooSmall := model.FitRequest{
		Recipe:       model.Recipe{ConnectionID: "ref", Reference: "linear/v1", Version: Version},
		Inputs:       data.Batch{IDs: []string{"a", "b"}, Columns: []data.Column{{Name: "x", Values: []float64{1, 2}}}},
		Observations: data.Batch{IDs: []string{"a", "b"}, Columns: []data.Column{{Name: "y", Values: []float64{2, 4}}}},
		RequestID:    "too-small",
	}
	if _, err := provider.Fit(t.Context(), caller, tooSmall); err == nil || !strings.Contains(err.Error(), "degrees of freedom") {
		t.Fatalf("expected dof error, got %v", err)
	}
}
