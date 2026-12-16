package data

import "fmt"

// A Dataset snapshot can contain tables with different batch cohorts.
type Dataset map[string]Batch

type ColumnRef struct {
	Table  string `json:"Table"`
	Column string `json:"Column"`
	Unit   string `json:"Unit"` // required unit, when declared by the binding
}

func (d Dataset) Select(ref ColumnRef, ids []string) (Column, error) {
	table, ok := d[ref.Table]
	if !ok {
		return Column{}, fmt.Errorf("unknown dataset table %q", ref.Table)
	}
	selected, err := table.Align(ids, []string{ref.Column})
	if err != nil {
		return Column{}, fmt.Errorf("table %q column %q: %w", ref.Table, ref.Column, err)
	}
	column := selected.Columns[0]
	if ref.Unit != "" && ref.Unit != column.Unit {
		return Column{}, fmt.Errorf("table %q column %q requires unit %q, got %q", ref.Table, ref.Column, ref.Unit, column.Unit)
	}
	return column, nil
}
