package data

import (
	"fmt"
	"math"
	"slices"
	"strings"
)

// Batch contains ordered numeric columns on a common set of batch IDs.
type Batch struct {
	IDs     []string `json:"IDs"`
	Columns []Column `json:"Columns"`
}

type Column struct {
	Name   string    `json:"Name"`
	Unit   string    `json:"Unit"`
	Values []float64 `json:"Values"`
}

func (b Batch) Clone() Batch {
	copy := Batch{IDs: slices.Clone(b.IDs), Columns: slices.Clone(b.Columns)}
	for i := range copy.Columns {
		copy.Columns[i].Values = slices.Clone(copy.Columns[i].Values)
	}
	return copy
}

func (b Batch) Validate() error {
	if err := ValidateIDs(b.IDs); err != nil {
		return err
	}
	seen := make(map[string]bool, len(b.Columns))
	for _, column := range b.Columns {
		if strings.TrimSpace(column.Name) == "" || seen[column.Name] {
			return fmt.Errorf("blank or duplicate column name %q", column.Name)
		}
		seen[column.Name] = true
		if len(column.Values) != len(b.IDs) {
			return fmt.Errorf("column %q has %d values for %d batches", column.Name, len(column.Values), len(b.IDs))
		}
		for row, value := range column.Values {
			if math.IsNaN(value) || math.IsInf(value, 0) {
				return fmt.Errorf("column %q batch %q has a non-finite value", column.Name, b.IDs[row])
			}
		}
	}
	return nil
}

func ValidateIDs(ids []string) error {
	if len(ids) == 0 {
		return fmt.Errorf("at least one batch ID is required")
	}
	seen := make(map[string]bool, len(ids))
	for _, id := range ids {
		if strings.TrimSpace(id) == "" || seen[id] {
			return fmt.Errorf("blank or duplicate batch ID %q", id)
		}
		seen[id] = true
	}
	return nil
}

// Align selects columns and rows in the requested order by name and batch ID.
// Only the requested columns are checked for length and finite values, avoiding
// full-table rescans when selecting a single column from a wide table.
func (b Batch) Align(ids, names []string) (Batch, error) {
	if err := ValidateIDs(b.IDs); err != nil {
		return Batch{}, err
	}
	if err := ValidateIDs(ids); err != nil {
		return Batch{}, err
	}
	rows := make(map[string]int, len(b.IDs))
	for i, id := range b.IDs {
		rows[id] = i
	}
	positions := make([]int, len(ids))
	for i, id := range ids {
		position, ok := rows[id]
		if !ok {
			return Batch{}, fmt.Errorf("missing batch %q", id)
		}
		positions[i] = position
	}
	columns := make(map[string]Column, len(b.Columns))
	for _, column := range b.Columns {
		if strings.TrimSpace(column.Name) == "" {
			return Batch{}, fmt.Errorf("blank or duplicate column name %q", column.Name)
		}
		if _, exists := columns[column.Name]; exists {
			return Batch{}, fmt.Errorf("blank or duplicate column name %q", column.Name)
		}
		columns[column.Name] = column
	}
	result := Batch{IDs: slices.Clone(ids), Columns: make([]Column, 0, len(names))}
	seen := make(map[string]bool, len(names))
	for _, name := range names {
		if seen[name] {
			return Batch{}, fmt.Errorf("duplicate requested column %q", name)
		}
		seen[name] = true
		column, ok := columns[name]
		if !ok {
			return Batch{}, fmt.Errorf("missing column %q", name)
		}
		if len(column.Values) != len(b.IDs) {
			return Batch{}, fmt.Errorf("column %q has %d values for %d batches", column.Name, len(column.Values), len(b.IDs))
		}
		values := make([]float64, len(ids))
		for i, position := range positions {
			value := column.Values[position]
			if math.IsNaN(value) || math.IsInf(value, 0) {
				return Batch{}, fmt.Errorf("column %q batch %q has a non-finite value", column.Name, b.IDs[position])
			}
			values[i] = value
		}
		result.Columns = append(result.Columns, Column{Name: name, Unit: column.Unit, Values: values})
	}
	return result, nil
}

// Match aligns a provider response and requires exactly the requested rows and columns.
func (b Batch) Match(ids, names []string) (Batch, error) {
	if len(b.IDs) != len(ids) || len(b.Columns) != len(names) {
		return Batch{}, fmt.Errorf("expected %d batches and %d result columns, got %d batches and %d columns",
			len(ids), len(names), len(b.IDs), len(b.Columns))
	}
	return b.Align(ids, names)
}
