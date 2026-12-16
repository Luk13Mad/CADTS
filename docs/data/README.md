# `internal/data`

Mirrors:
* [batch.go](../../internal/data/batch.go) — `Batch`, `Column`, `Clone`, `Validate`, `ValidateIDs`, `Align`, `Match`
* [dataset.go](../../internal/data/dataset.go) — `Dataset` (`map[string]Batch`), `ColumnRef`, `Select`

## Data Model and Contracts

* **`Batch`:** Holds an ordered slice of unique, non-blank `IDs` and named `Columns` (`Name`, optional `Unit`, `Values []float64`).
* **`Validate()` / `ValidateIDs()`:** Rejects empty ID lists, blank or duplicate batch IDs, blank or duplicate column names, column length mismatches against `len(IDs)`, and any `NaN` or `Inf` values.
* **`Align(ids, names)`:** Validates `b.IDs`, requested `ids`, unique non-blank column names, and length/finiteness on the **requested** columns (avoiding full-table rescans when selecting one column from a wide table), then reorders rows and columns to match the requested order.
* **`Match(ids, names)`:** Stricter wrapper around `Align` used at provider and transform boundaries—requires `len(b.IDs) == len(ids)` and `len(b.Columns) == len(names)` so extra rows or extra columns cannot slip through.
* **`Dataset.Select(ref, ids)`:** Looks up `ref.Table`, aligns the column `ref.Column` onto `ids`, and enforces `ref.Unit` equality when the binding declares a non-empty required unit.

## `Batch.Match` & `Dataset.Select` Flow

```mermaid
flowchart TD
    In["Provider / Table Batch"] --> CheckCount{"Match: len(IDs) == len(wantIDs)\nAND len(Cols) == len(wantCols)?"}
    CheckCount -->|"no"| ErrShape["Error: unexpected batch or column count"]
    CheckCount -->|"yes"| Validate["Validate IDs, unique column names,\nand requested column length/finiteness"]
    Validate -->|"invalid"| ErrVal["Error: blank/duplicate/non-finite"]
    Validate -->|"valid"| Reorder["Emit rows in wantIDs order\nand columns in wantCols order"]
    Reorder --> UnitCheck{"Dataset.Select: ref.Unit != ''?"}
    UnitCheck -->|"mismatch"| ErrUnit["Error: unit mismatch"]
    UnitCheck -->|"ok / blank"| Out["Aligned Batch / Column"]
```
