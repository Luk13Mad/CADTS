package execution

import (
	"context"
	"encoding/json"
	"math"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/Luk13Mad/cadts/internal/data"
	"github.com/Luk13Mad/cadts/internal/model"
	"github.com/Luk13Mad/cadts/internal/process"
)

func readFixture[T any](t *testing.T, name string) T {
	t.Helper()
	encoded, err := os.ReadFile("../process/testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	var value T
	if err := json.Unmarshal(encoded, &value); err != nil {
		t.Fatal(err)
	}
	return value
}

func filtrationPlan(t *testing.T) process.CompiledPlan {
	t.Helper()
	spec := readFixture[process.DAGSpec](t, "filtration.json")
	catalog := readFixture[process.CatalogSnapshot](t, "filtration_catalog.json")
	plan, err := process.Compile(spec, catalog)
	if err != nil {
		t.Fatal(err)
	}
	return plan
}

var membrane = model.Binding{Stage: "filtration", Model: "membrane"}
var polish = model.Binding{Stage: "polishing", Model: "polish"}
var finalMass = process.PortRef{Stage: "polishing", Port: "polished_product_mass"}

type meanCall struct {
	caller model.Caller
	fit    model.FitHandle
	inputs data.Batch
}

type recordingProvider struct {
	calls []meanCall
	amend func(data.Batch) data.Batch
}

func (p *recordingProvider) Mean(_ context.Context, caller model.Caller, fit model.FitHandle, inputs data.Batch) (data.Batch, error) {
	p.calls = append(p.calls, meanCall{caller: caller, fit: fit, inputs: inputs})
	if fit.ID == "membrane-fit" {
		// Return both results in reverse column and row order.
		result := data.Batch{
			IDs: []string{inputs.IDs[1], inputs.IDs[0]},
			Columns: []data.Column{
				{Name: "volume", Unit: "L", Values: []float64{inputs.Columns[1].Values[1], inputs.Columns[1].Values[0]}},
				{Name: "product_mass_out", Unit: "g", Values: []float64{inputs.Columns[0].Values[1] / 2, inputs.Columns[0].Values[0] / 2}},
			},
		}
		if p.amend != nil {
			result = p.amend(result)
		}
		return result, nil
	}
	concentration, ph := inputs.Columns[0].Values, inputs.Columns[1].Values
	return data.Batch{
		IDs: inputs.IDs,
		Columns: []data.Column{
			{Name: "mass_out", Unit: "g", Values: []float64{concentration[0] + ph[0], concentration[1] + ph[1]}},
		},
	}, nil
}

func newFiltrationRun(t *testing.T, transport *recordingProvider) (Executor, map[model.Binding]model.FitHandle, data.Batch) {
	t.Helper()
	caller := model.Caller{ProjectID: "project-1", UserID: "consumer-1"}
	provider, err := model.ForCaller(caller, transport)
	if err != nil {
		t.Fatal(err)
	}
	fits := map[model.Binding]model.FitHandle{
		membrane: {ConnectionID: "provider-1", ID: "membrane-fit"},
		polish:   {ConnectionID: "provider-2", ID: "polish-fit"},
	}
	inputs := data.Batch{
		IDs: []string{"batch-b", "batch-a"},
		Columns: []data.Column{
			{Name: "wash_ph", Values: []float64{7, 6}},
			{Name: "pressure", Values: []float64{4, 2}},
			{Name: "batch_feed_mass", Unit: "g", Values: []float64{40, 12}},
		},
	}
	return Executor{Provider: provider, Operations: DefaultOperations()}, fits, inputs
}

func TestMeanFiltration(t *testing.T) {
	transport := &recordingProvider{}
	executor, fits, inputs := newFiltrationRun(t, transport)
	volume := process.PortRef{Stage: "filtration", Port: "filtrate_volume"}
	prediction, err := executor.Mean(t.Context(), filtrationPlan(t), fits, inputs, []process.PortRef{finalMass, volume})
	if err != nil {
		t.Fatal(err)
	}
	want := Prediction{
		IDs: inputs.IDs,
		Outputs: []Output{
			{Port: finalMass, Unit: "g", Values: []float64{12, 9}},
			{Port: volume, Unit: "L", Values: []float64{4, 2}},
		},
	}
	if !reflect.DeepEqual(prediction, want) {
		t.Fatalf("prediction = %+v, want %+v", prediction, want)
	}
	if len(transport.calls) != 2 || transport.calls[0].fit != fits[membrane] || transport.calls[1].fit != fits[polish] {
		t.Fatalf("expected one invocation per model with its pinned handle, got %+v", transport.calls)
	}
	for _, call := range transport.calls {
		if call.caller != (model.Caller{ProjectID: "project-1", UserID: "consumer-1"}) || !slices.Equal(call.inputs.IDs, inputs.IDs) {
			t.Fatalf("unexpected caller or rows in %+v", call)
		}
	}
	wantMembrane := []data.Column{
		{Name: "mass_in", Unit: "g", Values: []float64{40, 12}},
		{Name: "pressure", Values: []float64{4, 2}},
	}
	wantPolish := []data.Column{
		{Name: "concentration", Unit: "g/L", Values: []float64{5, 3}},
		{Name: "ph", Values: []float64{7, 6}},
	}
	if !reflect.DeepEqual(transport.calls[0].inputs.Columns, wantMembrane) || !reflect.DeepEqual(transport.calls[1].inputs.Columns, wantPolish) {
		t.Fatalf("unexpected ordered provider inputs %+v", transport.calls)
	}
}

func TestMeanDiagnostics(t *testing.T) {
	tests := []struct {
		name  string
		amend func(data.Batch) data.Batch
		want  string
	}{
		{"wrong batch", func(b data.Batch) data.Batch {
			b.IDs[0] = "unknown"
			return b
		}, `stage "filtration" model "membrane": provider response: missing batch "batch-a"`},
		{"duplicate batch", func(b data.Batch) data.Batch {
			b.IDs[0] = b.IDs[1]
			return b
		}, `duplicate batch ID "batch-b"`},
		{"unknown result", func(b data.Batch) data.Batch {
			b.Columns[0].Name = "other"
			return b
		}, `missing column "volume"`},
		{"wrong shape", func(b data.Batch) data.Batch {
			b.Columns[0].Values = nil
			return b
		}, `column "volume" has 0 values for 2 batches`},
		{"non-finite value", func(b data.Batch) data.Batch {
			b.Columns[0].Values[0] = math.NaN()
			return b
		}, `column "volume" batch "batch-a" has a non-finite value`},
		{"zero volume", func(b data.Batch) data.Batch {
			b.Columns[0].Values[0] = 0
			return b
		}, `transform "prepare_load": batch "batch-a": volume must be positive`},
		{"incompatible units", func(b data.Batch) data.Batch {
			b.Columns[0].Unit = "mL"
			return b
		}, `transform "prepare_load": argument "volume" requires unit "L", got "mL"`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			transport := &recordingProvider{amend: test.amend}
			executor, fits, inputs := newFiltrationRun(t, transport)
			_, err := executor.Mean(t.Context(), filtrationPlan(t), fits, inputs, []process.PortRef{finalMass})
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("got %v, want %q", err, test.want)
			}
			if len(transport.calls) != 1 {
				t.Fatalf("downstream model ran after upstream failure: %+v", transport.calls)
			}
		})
	}
}

func TestMeanRejectsMissingInputsBeforeDispatch(t *testing.T) {
	transport := &recordingProvider{}
	executor, fits, inputs := newFiltrationRun(t, transport)
	inputs.Columns = inputs.Columns[1:]
	_, err := executor.Mean(t.Context(), filtrationPlan(t), fits, inputs, []process.PortRef{finalMass})
	if err == nil || !strings.Contains(err.Error(), `external inputs: missing column "wash_ph"`) {
		t.Fatalf("unexpected error %v", err)
	}
	if len(transport.calls) != 0 {
		t.Fatalf("dispatched with missing input: %+v", transport.calls)
	}
}

func TestMeanPrunesDownstreamStagesForIntermediateTarget(t *testing.T) {
	transport := &recordingProvider{}
	executor, fits, inputs := newFiltrationRun(t, transport)
	// Drop wash_ph (only used by polishing) and request only filtration.filtrate_volume.
	inputs.Columns = inputs.Columns[1:]
	volume := process.PortRef{Stage: "filtration", Port: "filtrate_volume"}
	prediction, err := executor.Mean(t.Context(), filtrationPlan(t), fits, inputs, []process.PortRef{volume})
	if err != nil {
		t.Fatal(err)
	}
	if len(transport.calls) != 1 || transport.calls[0].fit != fits[membrane] {
		t.Fatalf("expected only membrane to run, got %+v", transport.calls)
	}
	if !slices.Equal(prediction.Outputs[0].Values, []float64{4, 2}) {
		t.Fatalf("unexpected intermediate prediction %+v", prediction)
	}
}

func TestIdentityPreservesValuesAndUnits(t *testing.T) {
	inputs := data.Batch{
		IDs: []string{"batch-a"}, Columns: []data.Column{{Name: "from", Unit: "L", Values: []float64{2}}},
	}
	operation := DefaultOperations()[OperationVersion{"identity/v1", "1.0.0"}]
	result, err := operation(t.Context(), inputs, []string{"to"})
	want := data.Batch{
		IDs: []string{"batch-a"}, Columns: []data.Column{{Name: "to", Unit: "L", Values: []float64{2}}},
	}
	if err != nil || !reflect.DeepEqual(result, want) {
		t.Fatalf("got %+v, %v, want %+v", result, err, want)
	}
}

func TestSumPreservesUnitsAndRejectsMismatch(t *testing.T) {
	operation := DefaultOperations()[OperationVersion{"sum/v1", "1.0.0"}]
	inputs := data.Batch{
		IDs: []string{"b1", "b2"},
		Columns: []data.Column{
			{Name: "a", Unit: "min", Values: []float64{2.5, 4}},
			{Name: "b", Unit: "min", Values: []float64{1.5, 3}},
		},
	}
	got, err := operation(t.Context(), inputs, []string{"total"})
	want := data.Batch{
		IDs:     []string{"b1", "b2"},
		Columns: []data.Column{{Name: "total", Unit: "min", Values: []float64{4, 7}}},
	}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, %v, want %+v", got, err, want)
	}

	mismatch := data.Batch{
		IDs: []string{"b1"},
		Columns: []data.Column{
			{Name: "a", Unit: "kg", Values: []float64{2}},
			{Name: "b", Unit: "mm", Values: []float64{1}},
		},
	}
	if _, err := operation(t.Context(), mismatch, []string{"total"}); err == nil || !strings.Contains(err.Error(), "matching units") {
		t.Fatalf("expected matching-units error, got %v", err)
	}
}
