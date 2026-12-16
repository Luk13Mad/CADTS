package data

import (
	"math"
	"reflect"
	"strings"
	"testing"
)

func TestBatchValidateAndClone(t *testing.T) {
	valid := Batch{
		IDs: []string{"b1", "b2"},
		Columns: []Column{
			{Name: "mass", Unit: "g", Values: []float64{10, 20}},
			{Name: "vol", Unit: "L", Values: []float64{1, 2}},
		},
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid batch rejected: %v", err)
	}
	if err := (Batch{IDs: []string{"b1"}}).Validate(); err != nil {
		t.Fatalf("0-column batch rejected: %v", err)
	}

	cloned := valid.Clone()
	cloned.IDs[0] = "mutated"
	cloned.Columns[0].Values[0] = 999
	if valid.IDs[0] != "b1" || valid.Columns[0].Values[0] != 10 {
		t.Fatal("Clone shared backing slice with original")
	}

	cases := []struct {
		name  string
		batch Batch
		want  string
	}{
		{"empty IDs", Batch{}, "at least one batch ID"},
		{"blank ID", Batch{IDs: []string{" "}}, "blank or duplicate batch ID"},
		{"duplicate ID", Batch{IDs: []string{"a", "a"}}, "blank or duplicate batch ID"},
		{"blank column", Batch{IDs: []string{"a"}, Columns: []Column{{Name: " ", Values: []float64{1}}}}, "blank or duplicate column"},
		{"duplicate column", Batch{IDs: []string{"a"}, Columns: []Column{{Name: "x", Values: []float64{1}}, {Name: "x", Values: []float64{2}}}}, "blank or duplicate column"},
		{"length mismatch", Batch{IDs: []string{"a", "b"}, Columns: []Column{{Name: "x", Values: []float64{1}}}}, "has 1 values for 2 batches"},
		{"NaN value", Batch{IDs: []string{"a"}, Columns: []Column{{Name: "x", Values: []float64{math.NaN()}}}}, "non-finite"},
		{"Inf value", Batch{IDs: []string{"a"}, Columns: []Column{{Name: "x", Values: []float64{math.Inf(1)}}}}, "non-finite"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.batch.Validate()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want %q", err, tc.want)
			}
		})
	}
}

func TestBatchAlignMatchAndDatasetSelect(t *testing.T) {
	table := Batch{
		IDs: []string{"b", "a", "c"},
		Columns: []Column{
			{Name: "mass", Unit: "g", Values: []float64{20, 10, 30}},
			{Name: "unused_nan", Values: []float64{math.NaN(), 1, 2}},
		},
	}

	// Align selects and reorders only requested columns without failing on unselected NaN.
	aligned, err := table.Align([]string{"a", "b"}, []string{"mass"})
	if err != nil {
		t.Fatalf("Align failed: %v", err)
	}
	want := Batch{
		IDs:     []string{"a", "b"},
		Columns: []Column{{Name: "mass", Unit: "g", Values: []float64{10, 20}}},
	}
	if !reflect.DeepEqual(aligned, want) {
		t.Fatalf("Align = %+v, want %+v", aligned, want)
	}

	// Align still rejects NaN in a requested row of a requested column.
	if _, err := table.Align([]string{"b"}, []string{"unused_nan"}); err == nil || !strings.Contains(err.Error(), "non-finite") {
		t.Fatalf("expected non-finite error, got %v", err)
	}

	// Match rejects extra rows or extra columns.
	if _, err := table.Match([]string{"a", "b"}, []string{"mass"}); err == nil || !strings.Contains(err.Error(), "expected 2 batches and 1 result columns") {
		t.Fatalf("Match should reject shape mismatch, got %v", err)
	}

	ds := Dataset{"t": table}
	col, err := ds.Select(ColumnRef{Table: "t", Column: "mass", Unit: "g"}, []string{"c", "a"})
	if err != nil || !reflect.DeepEqual(col, Column{Name: "mass", Unit: "g", Values: []float64{30, 10}}) {
		t.Fatalf("Select = %+v, %v", col, err)
	}
	if _, err := ds.Select(ColumnRef{Table: "t", Column: "mass", Unit: "kg"}, []string{"a"}); err == nil || !strings.Contains(err.Error(), `requires unit "kg", got "g"`) {
		t.Fatalf("expected unit mismatch, got %v", err)
	}
	if _, err := ds.Select(ColumnRef{Table: "missing", Column: "mass"}, []string{"a"}); err == nil || !strings.Contains(err.Error(), "unknown dataset table") {
		t.Fatalf("expected unknown table error, got %v", err)
	}
}
