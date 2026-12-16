package process

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
)

// CatalogSnapshot contains descriptors only. Its caller chooses the project
// catalog and can supply it offline without connecting to a model provider.
type CatalogSnapshot struct {
	Models     map[string]Descriptor `json:"models"`
	Operations map[string]Descriptor `json:"operations"`
}

// Descriptor identifies an immutable version and its ordered signature.
// The catalog key is the reference used by an authored DAG.
type Descriptor struct {
	Version   string   `json:"version"`
	Arguments []string `json:"arguments"`
	Results   []string `json:"results"`
}

type CompiledPlan struct {
	FormatVersion  string          `json:"formatVersion"`
	SpecVersion    string          `json:"specVersion"`
	Steps          []ExecutionStep `json:"steps"`
	ExternalInputs []PortFanout    `json:"externalInputs"`
	Digest         string          `json:"digest,omitempty"`
}

// ExecutionStep has exactly one of Stage or Transform set.
type ExecutionStep struct {
	Stage     *CompiledStage     `json:"stage,omitempty"`
	Transform *CompiledTransform `json:"transform,omitempty"`
}

type CompiledStage struct {
	ID     string          `json:"id"`
	Models []CompiledModel `json:"models"`
}

type CompiledModel struct {
	ID        string          `json:"id"`
	Reference string          `json:"reference"`
	Version   string          `json:"version"`
	Arguments []ModelArgument `json:"arguments"`
	Results   []PortBinding   `json:"results"`
}

type CompiledTransform struct {
	ID        string        `json:"id"`
	Operation string        `json:"operation"`
	Version   string        `json:"version"`
	Arguments []PortBinding `json:"arguments"`
	Results   []PortFanout  `json:"results"`
}

type ModelArgument struct {
	Name   string      `json:"name"`
	Port   string      `json:"port"`
	Source InputSource `json:"source"`
}

// InputSource identifies either a named caller input or a transform result.
type InputSource struct {
	ExternalInput string `json:"externalInput,omitempty"`
	Transform     string `json:"transform,omitempty"`
	Result        string `json:"result,omitempty"`
}

type PortBinding struct {
	Name string  `json:"name"`
	Port PortRef `json:"port"`
}

type PortFanout struct {
	Name    string    `json:"name"`
	Targets []PortRef `json:"targets"`
}

// Compile checks structural wiring and resolves the plan against one catalog.
// Digest is the SHA-256 of the normalized JSON plan with Digest omitted.
func Compile(spec DAGSpec, catalog CatalogSnapshot) (CompiledPlan, error) {
	order, err := spec.validateAndOrder()
	if err != nil {
		return CompiledPlan{}, err
	}

	plan := CompiledPlan{
		FormatVersion:  "v1",
		SpecVersion:    spec.Version,
		Steps:          make([]ExecutionStep, 0, len(order)),
		ExternalInputs: make([]PortFanout, 0, len(spec.ExternalInputs)),
	}
	sources := make(map[PortRef]InputSource)
	for _, name := range keys(spec.ExternalInputs) {
		targets := spec.ExternalInputs[name]
		plan.ExternalInputs = append(plan.ExternalInputs, PortFanout{name, sortedPorts(targets)})
		for _, target := range targets {
			sources[target] = InputSource{ExternalInput: name}
		}
	}
	stages := make(map[string]DAGStage, len(spec.Stages))
	for _, stage := range spec.Stages {
		stages[stage.ID] = stage
	}
	transforms := make(map[string]Transform, len(spec.Transforms))
	for _, transform := range spec.Transforms {
		transforms[transform.ID] = transform
	}

	for _, node := range order {
		if id, ok := strings.CutPrefix(node, "stage "); ok {
			stage, err := compileStage(stages[id], catalog.Models, sources)
			if err != nil {
				return CompiledPlan{}, err
			}
			plan.Steps = append(plan.Steps, ExecutionStep{Stage: &stage})
			continue
		}
		id := strings.TrimPrefix(node, "transform ")
		transform, err := compileTransform(transforms[id], catalog.Operations)
		if err != nil {
			return CompiledPlan{}, err
		}
		for _, result := range transform.Results {
			for _, target := range result.Targets {
				sources[target] = InputSource{Transform: id, Result: result.Name}
			}
		}
		plan.Steps = append(plan.Steps, ExecutionStep{Transform: &transform})
	}

	plan.Digest, err = plan.digest()
	if err != nil {
		return CompiledPlan{}, err
	}
	return plan, nil
}

func (plan CompiledPlan) VerifyDigest() error {
	digest, err := plan.digest()
	if err != nil {
		return err
	}
	if plan.Digest != digest {
		return fmt.Errorf("compiled plan digest does not match its contents")
	}
	return nil
}

func (plan CompiledPlan) digest() (string, error) {
	plan.Digest = ""
	encoded, err := json.Marshal(plan)
	if err != nil {
		return "", fmt.Errorf("encode compiled plan: %w", err)
	}
	digest := sha256.Sum256(encoded)
	return hex.EncodeToString(digest[:]), nil
}

func compileStage(stage DAGStage, catalog map[string]Descriptor, sources map[PortRef]InputSource) (CompiledStage, error) {
	bindings := slices.Clone(stage.Models)
	slices.SortFunc(bindings, func(a, b StageModel) int { return cmp.Compare(a.ID, b.ID) })
	compiled := CompiledStage{ID: stage.ID, Models: make([]CompiledModel, 0, len(bindings))}
	for _, binding := range bindings {
		descriptor := catalog[binding.ModelRef]
		if blank(descriptor.Version) {
			return CompiledStage{}, fmt.Errorf("stage %q model %q: unresolved recipe version for %q", stage.ID, binding.ID, binding.ModelRef)
		}
		if err := checkSignature(descriptor, binding.Inputs, binding.Outputs); err != nil {
			return CompiledStage{}, fmt.Errorf("stage %q model %q (%s): %w", stage.ID, binding.ID, binding.ModelRef, err)
		}
		model := CompiledModel{
			ID: binding.ID, Reference: binding.ModelRef, Version: descriptor.Version,
			Arguments: make([]ModelArgument, 0, len(descriptor.Arguments)),
			Results:   make([]PortBinding, 0, len(descriptor.Results)),
		}
		for _, name := range descriptor.Arguments {
			port := binding.Inputs[name]
			model.Arguments = append(model.Arguments, ModelArgument{name, port, sources[PortRef{stage.ID, port}]})
		}
		for _, name := range descriptor.Results {
			model.Results = append(model.Results, PortBinding{name, PortRef{stage.ID, binding.Outputs[name]}})
		}
		compiled.Models = append(compiled.Models, model)
	}
	return compiled, nil
}

func compileTransform(transform Transform, catalog map[string]Descriptor) (CompiledTransform, error) {
	descriptor := catalog[transform.Operation]
	if blank(descriptor.Version) {
		return CompiledTransform{}, fmt.Errorf("transform %q: unresolved operation version for %q", transform.ID, transform.Operation)
	}
	if err := checkSignature(descriptor, transform.Sources, transform.Targets); err != nil {
		return CompiledTransform{}, fmt.Errorf("transform %q (%s): %w", transform.ID, transform.Operation, err)
	}
	compiled := CompiledTransform{
		ID: transform.ID, Operation: transform.Operation, Version: descriptor.Version,
		Arguments: make([]PortBinding, 0, len(descriptor.Arguments)),
		Results:   make([]PortFanout, 0, len(descriptor.Results)),
	}
	for _, name := range descriptor.Arguments {
		compiled.Arguments = append(compiled.Arguments, PortBinding{name, transform.Sources[name]})
	}
	for _, name := range descriptor.Results {
		compiled.Results = append(compiled.Results, PortFanout{name, sortedPorts(transform.Targets[name])})
	}
	return compiled, nil
}

func checkSignature[A, R any](descriptor Descriptor, arguments map[string]A, results map[string]R) error {
	if err := checkBindings("argument", descriptor.Arguments, arguments); err != nil {
		return err
	}
	return checkBindings("result", descriptor.Results, results)
}

func checkBindings[V any](kind string, expected []string, bindings map[string]V) error {
	seen := make(map[string]bool, len(expected))
	for _, name := range expected {
		if blank(name) || seen[name] {
			return fmt.Errorf("invalid descriptor %s %q", kind, name)
		}
		seen[name] = true
		if _, ok := bindings[name]; !ok {
			return fmt.Errorf("missing %s binding %q", kind, name)
		}
	}
	for _, name := range keys(bindings) {
		if !seen[name] {
			return fmt.Errorf("unknown %s binding %q", kind, name)
		}
	}
	return nil
}

func sortedPorts(ports []PortRef) []PortRef {
	sorted := slices.Clone(ports)
	slices.SortFunc(sorted, func(a, b PortRef) int {
		if order := cmp.Compare(a.Stage, b.Stage); order != 0 {
			return order
		}
		return cmp.Compare(a.Port, b.Port)
	})
	return sorted
}
