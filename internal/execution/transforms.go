package execution

import (
	"context"
	"fmt"
	"math"
	"slices"

	"github.com/Luk13Mad/cadts/internal/data"
)

type OperationVersion struct {
	Reference string
	Version   string
}

// Operation receives arguments in descriptor order and the expected result names.
type Operation func(ctx context.Context, inputs data.Batch, results []string) (data.Batch, error)

type Operations map[OperationVersion]Operation

func DefaultOperations() Operations {
	return Operations{
		{"identity/v1", "1.0.0"}:         identity,
		{"mass_over_volume/v1", "1.0.0"}: massOverVolume,
		{"sum/v1", "1.0.0"}:              sum,
	}
}

func sum(ctx context.Context, inputs data.Batch, results []string) (data.Batch, error) {
	if len(inputs.Columns) != 2 || !slices.Equal(results, []string{"total"}) {
		return data.Batch{}, fmt.Errorf("sum requires a and b arguments and a total result")
	}
	columns := make(map[string]data.Column, len(inputs.Columns))
	for _, column := range inputs.Columns {
		columns[column.Name] = column
	}
	a, b := columns["a"], columns["b"]
	if a.Name == "" || b.Name == "" {
		return data.Batch{}, fmt.Errorf("sum requires named a and b arguments")
	}
	if a.Unit != "" && b.Unit != "" && a.Unit != b.Unit {
		return data.Batch{}, fmt.Errorf("sum requires matching units, got %q and %q", a.Unit, b.Unit)
	}
	unit := a.Unit
	if unit == "" {
		unit = b.Unit
	}
	values := make([]float64, len(inputs.IDs))
	for row, id := range inputs.IDs {
		if err := ctx.Err(); err != nil {
			return data.Batch{}, err
		}
		v := a.Values[row] + b.Values[row]
		if math.IsInf(v, 0) || math.IsNaN(v) {
			return data.Batch{}, fmt.Errorf("batch %q: sum is not finite", id)
		}
		values[row] = v
	}
	return data.Batch{
		IDs: inputs.IDs, Columns: []data.Column{{Name: "total", Unit: unit, Values: values}},
	}, nil
}

func identity(_ context.Context, inputs data.Batch, results []string) (data.Batch, error) {
	if len(inputs.Columns) != 1 || len(results) != 1 {
		return data.Batch{}, fmt.Errorf("identity requires one argument and one result")
	}
	column := inputs.Columns[0]
	column.Name = results[0]
	return data.Batch{IDs: inputs.IDs, Columns: []data.Column{column}}, nil
}

func massOverVolume(ctx context.Context, inputs data.Batch, results []string) (data.Batch, error) {
	if len(inputs.Columns) != 2 || !slices.Equal(results, []string{"concentration"}) {
		return data.Batch{}, fmt.Errorf("mass_over_volume requires mass and volume arguments and a concentration result")
	}
	columns := make(map[string]data.Column, len(inputs.Columns))
	for _, column := range inputs.Columns {
		columns[column.Name] = column
	}
	mass, volume := columns["mass"], columns["volume"]
	if mass.Name == "" || volume.Name == "" {
		return data.Batch{}, fmt.Errorf("mass_over_volume requires named mass and volume arguments")
	}
	// A blank unit means the values are already in the operation's expected unit.
	for _, arg := range []struct {
		column data.Column
		unit   string
	}{{mass, "g"}, {volume, "L"}} {
		if arg.column.Unit != "" && arg.column.Unit != arg.unit {
			return data.Batch{}, fmt.Errorf("argument %q requires unit %q, got %q", arg.column.Name, arg.unit, arg.column.Unit)
		}
	}
	values := make([]float64, len(inputs.IDs))
	for row, id := range inputs.IDs {
		if err := ctx.Err(); err != nil {
			return data.Batch{}, err
		}
		if volume.Values[row] <= 0 {
			return data.Batch{}, fmt.Errorf("batch %q: volume must be positive", id)
		}
		value := mass.Values[row] / volume.Values[row]
		if math.IsInf(value, 0) {
			return data.Batch{}, fmt.Errorf("batch %q: concentration is not finite", id)
		}
		values[row] = value
	}
	return data.Batch{
		IDs: inputs.IDs, Columns: []data.Column{{Name: "concentration", Unit: "g/L", Values: values}},
	}, nil
}
