package execution

import (
	"context"
	"encoding/json"
	"fmt"
	"io"

	"github.com/Luk13Mad/cadts/internal/data"
	"github.com/Luk13Mad/cadts/internal/model"
	"github.com/Luk13Mad/cadts/internal/process"
)

// Manifest is the serializable record of one trained twin. The caller owns
// storage. Fit artifacts remain available through their pinned connections.
type Manifest struct {
	Version        string               `json:"version"`
	RunID          string               `json:"runId"`
	DatasetID      string               `json:"datasetId"`
	Plan           process.CompiledPlan `json:"plan"`
	RootSeed       uint64               `json:"rootSeed"`
	SeedVersion    string               `json:"seedVersion"`
	Cohorts        []BindingCohort      `json:"cohorts"`
	Alignment      []EdgeAlignment      `json:"alignment"`
	Initial        []BindingFit         `json:"initial"`
	ReplicateCount int                  `json:"replicateCount"`
	Bootstrap      []BootstrapFit       `json:"bootstrap"`
	Namespaces     map[string]string    `json:"namespaces,omitempty"`
}

type BindingCohort struct {
	Binding  model.Binding `json:"Binding"`
	BatchIDs []string      `json:"BatchIDs"`
}

type BindingFit struct {
	Binding model.Binding   `json:"Binding"`
	Handle  model.FitHandle `json:"Handle"`
}

type BootstrapFit struct {
	Replicate int          `json:"Replicate"`
	Fits      []BindingFit `json:"Fits"`
}

func ReadManifest(reader io.Reader) (Manifest, error) {
	var manifest Manifest
	decoder := json.NewDecoder(reader)
	if err := decoder.Decode(&manifest); err != nil {
		return Manifest{}, fmt.Errorf("read trained manifest: %w", err)
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return Manifest{}, fmt.Errorf("unexpected data after trained manifest")
	}
	if err := manifest.Validate(); err != nil {
		return Manifest{}, err
	}
	return manifest, nil
}

// Predict uses the initial mean graph from the saved manifest.
func (m Manifest) Predict(ctx context.Context, executor Executor, inputs data.Batch, targets []process.PortRef) (Prediction, error) {
	if m.Version != "v1" {
		return Prediction{}, fmt.Errorf("unsupported trained manifest version %q", m.Version)
	}
	if err := m.Plan.VerifyDigest(); err != nil {
		return Prediction{}, err
	}
	fits, err := FitIndex(m.Initial)
	if err != nil {
		return Prediction{}, err
	}
	return executor.Mean(ctx, m.Plan, fits, inputs, targets)
}

// ValidatePrediction checks that requested output targets exist without
// duplicates and that the input batch supplies the external inputs needed by
// those targets.
func (m Manifest) ValidatePrediction(inputs data.Batch, targets []process.PortRef) error {
	if m.Version != "v1" {
		return fmt.Errorf("unsupported trained manifest version %q", m.Version)
	}
	active, err := resolveActiveGraph(m.Plan, targets)
	if err != nil {
		return err
	}
	if _, err := inputs.Align(inputs.IDs, active.external); err != nil {
		return fmt.Errorf("external inputs: %w", err)
	}
	return nil
}

// Validate verifies manifest version, plan digest, initial fits, cohorts, and
// bootstrap replicate structure.
func (m Manifest) Validate() error {
	if m.Version != "v1" || m.RunID == "" || m.DatasetID == "" || m.SeedVersion != "sha256/v1" {
		return fmt.Errorf("invalid manifest version or training provenance")
	}
	if m.Plan.FormatVersion != "v1" || len(m.Plan.Steps) == 0 {
		return fmt.Errorf("manifest requires a compiled v1 plan with execution steps")
	}
	if err := m.Plan.VerifyDigest(); err != nil {
		return err
	}
	initial, err := FitIndex(m.Initial)
	if err != nil {
		return fmt.Errorf("initial fits: %w", err)
	}
	expected := make(map[model.Binding]bool)
	for _, step := range m.Plan.Steps {
		if step.Stage == nil {
			continue
		}
		for _, invocation := range step.Stage.Models {
			key := model.Binding{Stage: step.Stage.ID, Model: invocation.ID}
			expected[key] = true
			if _, found := initial[key]; !found {
				return fmt.Errorf("initial fit missing for stage %q model %q", key.Stage, key.Model)
			}
		}
	}
	if len(initial) != len(expected) {
		return fmt.Errorf("initial fits include a model outside the compiled plan")
	}
	seen := make(map[model.Binding]bool, len(m.Cohorts))
	for _, cohort := range m.Cohorts {
		if !expected[cohort.Binding] || seen[cohort.Binding] {
			return fmt.Errorf("unknown or duplicate cohort for stage %q model %q", cohort.Binding.Stage, cohort.Binding.Model)
		}
		if err := data.ValidateIDs(cohort.BatchIDs); err != nil {
			return fmt.Errorf("cohort for stage %q model %q: %w", cohort.Binding.Stage, cohort.Binding.Model, err)
		}
		seen[cohort.Binding] = true
	}
	if len(seen) != len(expected) {
		return fmt.Errorf("manifest requires a cohort for every compiled model")
	}
	if len(m.Bootstrap) != m.ReplicateCount {
		return fmt.Errorf("manifest has %d of %d bootstrap replicates", len(m.Bootstrap), m.ReplicateCount)
	}
	for i, replicate := range m.Bootstrap {
		if replicate.Replicate != i+1 {
			return fmt.Errorf("expected bootstrap replicate %d, got %d", i+1, replicate.Replicate)
		}
		fits, err := FitIndex(replicate.Fits)
		if err != nil {
			return fmt.Errorf("bootstrap replicate %d: %w", replicate.Replicate, err)
		}
		if len(fits) != len(initial) {
			return fmt.Errorf("bootstrap replicate %d has an incomplete set of fits", replicate.Replicate)
		}
		for _, entry := range replicate.Fits {
			connection := initial[entry.Binding].ConnectionID
			if connection != entry.Handle.ConnectionID {
				return fmt.Errorf("bootstrap replicate %d has an incompatible fit for stage %q model %q",
					replicate.Replicate, entry.Binding.Stage, entry.Binding.Model)
			}
		}
	}
	return nil
}

// FitIndex indexes binding fits while rejecting duplicate bindings or invalid handles.
func FitIndex(entries []BindingFit) (map[model.Binding]model.FitHandle, error) {
	fits := make(map[model.Binding]model.FitHandle, len(entries))
	for _, entry := range entries {
		key := entry.Binding
		if _, exists := fits[key]; exists {
			return nil, fmt.Errorf("duplicate fit for stage %q model %q", key.Stage, key.Model)
		}
		if err := entry.Handle.Validate(); err != nil {
			return nil, fmt.Errorf("stage %q model %q: %w", key.Stage, key.Model, err)
		}
		fits[key] = entry.Handle
	}
	return fits, nil
}
