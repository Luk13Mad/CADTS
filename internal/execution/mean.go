package execution

import (
	"context"
	"fmt"
	"slices"

	"github.com/Luk13Mad/cadts/internal/data"
	"github.com/Luk13Mad/cadts/internal/model"
	"github.com/Luk13Mad/cadts/internal/process"
)

type Executor struct {
	Provider   model.MeanProvider
	Operations Operations
}

type Prediction struct {
	IDs     []string `json:"IDs"`
	Outputs []Output `json:"Outputs"`
}

type Output struct {
	Port   process.PortRef `json:"Port"`
	Unit   string          `json:"Unit"`
	Values []float64       `json:"Values"`
}

// Mean executes the compiled graph against pinned fit handles and returns
// selected stage outputs in request order, including intermediate outputs.
func (e Executor) Mean(ctx context.Context, plan process.CompiledPlan, fits map[model.Binding]model.FitHandle, inputs data.Batch, targets []process.PortRef) (Prediction, error) {
	return e.mean(ctx, plan, fits, inputs, targets, nil)
}

// MeanWithObserver behaves like Mean and invokes observe with a clone of each
// executed model's assembled design matrix before calling the provider.
func (e Executor) MeanWithObserver(ctx context.Context, plan process.CompiledPlan, fits map[model.Binding]model.FitHandle, inputs data.Batch, targets []process.PortRef, observe func(model.Binding, data.Batch)) (Prediction, error) {
	return e.mean(ctx, plan, fits, inputs, targets, observe)
}

type observeDesign func(model.Binding, data.Batch)

func (e Executor) mean(ctx context.Context, plan process.CompiledPlan, fits map[model.Binding]model.FitHandle, inputs data.Batch, targets []process.PortRef, observe observeDesign) (Prediction, error) {
	if err := ctx.Err(); err != nil {
		return Prediction{}, err
	}
	active, err := e.checkPlan(plan, fits, targets)
	if err != nil {
		return Prediction{}, err
	}
	external, err := inputs.Align(inputs.IDs, active.external)
	if err != nil {
		return Prediction{}, fmt.Errorf("external inputs: %w", err)
	}
	sources := make(map[process.InputSource]data.Column, len(external.Columns))
	for _, column := range external.Columns {
		sources[process.InputSource{ExternalInput: column.Name}] = column
	}
	outputs := make(map[process.PortRef]data.Column)

	for _, step := range plan.Steps {
		if err := ctx.Err(); err != nil {
			return Prediction{}, err
		}
		if stage := step.Stage; stage != nil {
			for _, binding := range stage.Models {
				key := model.Binding{Stage: stage.ID, Model: binding.ID}
				if !active.models[key] {
					continue
				}
				fit := fits[key]
				if err := e.runModel(ctx, stage.ID, binding, fit, external.IDs, sources, outputs, observe); err != nil {
					return Prediction{}, fmt.Errorf("stage %q model %q: %w", stage.ID, binding.ID, err)
				}
			}
			continue
		}
		if !active.transforms[step.Transform.ID] {
			continue
		}
		if err := e.runTransform(ctx, *step.Transform, external.IDs, sources, outputs); err != nil {
			return Prediction{}, fmt.Errorf("transform %q: %w", step.Transform.ID, err)
		}
	}
	if err := ctx.Err(); err != nil {
		return Prediction{}, err
	}

	prediction := Prediction{IDs: external.IDs, Outputs: make([]Output, 0, len(targets))}
	for _, port := range targets {
		column := outputs[port]
		prediction.Outputs = append(prediction.Outputs, Output{Port: port, Unit: column.Unit, Values: column.Values})
	}
	return prediction, nil
}

type activeGraph struct {
	models     map[model.Binding]bool
	transforms map[string]bool
	external   []string
}

func (e Executor) checkPlan(plan process.CompiledPlan, fits map[model.Binding]model.FitHandle, targets []process.PortRef) (activeGraph, error) {
	active, err := resolveActiveGraph(plan, targets)
	if err != nil {
		return activeGraph{}, err
	}
	for _, step := range plan.Steps {
		if step.Stage != nil {
			for _, binding := range step.Stage.Models {
				key := model.Binding{Stage: step.Stage.ID, Model: binding.ID}
				if !active.models[key] {
					continue
				}
				if e.Provider == nil {
					return activeGraph{}, fmt.Errorf("a mean provider is required")
				}
				fit := fits[key]
				if err := fit.Validate(); err != nil {
					return activeGraph{}, fmt.Errorf("stage %q model %q: %w", step.Stage.ID, binding.ID, err)
				}
			}
			continue
		}
		transform := step.Transform
		if !active.transforms[transform.ID] {
			continue
		}
		if e.Operations[OperationVersion{transform.Operation, transform.Version}] == nil {
			return activeGraph{}, fmt.Errorf("transform %q: operation %q version %q is not registered",
				transform.ID, transform.Operation, transform.Version)
		}
	}
	return active, nil
}

func resolveActiveGraph(plan process.CompiledPlan, targets []process.PortRef) (activeGraph, error) {
	if plan.FormatVersion != "v1" || len(plan.Steps) == 0 {
		return activeGraph{}, fmt.Errorf("expected a compiled v1 plan with execution steps")
	}
	if len(targets) == 0 {
		return activeGraph{}, fmt.Errorf("at least one output port is required")
	}
	available := make(map[process.PortRef]bool)
	for _, step := range plan.Steps {
		switch {
		case step.Stage != nil && step.Transform == nil:
			for _, binding := range step.Stage.Models {
				for _, result := range binding.Results {
					available[result.Port] = true
				}
			}
		case step.Transform != nil && step.Stage == nil:
		default:
			return activeGraph{}, fmt.Errorf("execution step must contain one stage or transform")
		}
	}
	neededPorts := make(map[process.PortRef]bool, len(targets))
	for _, port := range targets {
		if !available[port] || neededPorts[port] {
			return activeGraph{}, fmt.Errorf("unknown or duplicate requested output %s.%s", port.Stage, port.Port)
		}
		neededPorts[port] = true
	}
	active := activeGraph{
		models:     make(map[model.Binding]bool),
		transforms: make(map[string]bool),
	}
	neededExternal := make(map[string]bool)
	for i := len(plan.Steps) - 1; i >= 0; i-- {
		step := plan.Steps[i]
		if step.Stage != nil {
			for _, binding := range step.Stage.Models {
				needed := false
				for _, result := range binding.Results {
					if neededPorts[result.Port] {
						needed = true
						break
					}
				}
				if !needed {
					continue
				}
				active.models[model.Binding{Stage: step.Stage.ID, Model: binding.ID}] = true
				for _, arg := range binding.Arguments {
					if arg.Source.ExternalInput != "" {
						neededExternal[arg.Source.ExternalInput] = true
					} else {
						active.transforms[arg.Source.Transform] = true
					}
				}
			}
			continue
		}
		if !active.transforms[step.Transform.ID] {
			continue
		}
		for _, arg := range step.Transform.Arguments {
			neededPorts[arg.Port] = true
		}
	}
	active.external = make([]string, 0, len(neededExternal))
	for _, input := range plan.ExternalInputs {
		if neededExternal[input.Name] {
			active.external = append(active.external, input.Name)
		}
	}
	return active, nil
}

func (e Executor) runModel(ctx context.Context, stage string, binding process.CompiledModel, fit model.FitHandle, ids []string, sources map[process.InputSource]data.Column, outputs map[process.PortRef]data.Column, observe observeDesign) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	inputs := data.Batch{IDs: ids, Columns: make([]data.Column, 0, len(binding.Arguments))}
	for _, argument := range binding.Arguments {
		column, ok := sources[argument.Source]
		if !ok {
			return fmt.Errorf("argument %q on %s.%s has an unavailable source", argument.Name, stage, argument.Port)
		}
		column.Name = argument.Name
		inputs.Columns = append(inputs.Columns, column)
	}
	if observe != nil {
		observe(model.Binding{Stage: stage, Model: binding.ID}, inputs.Clone())
	}
	aligned, err := EvaluateModel(ctx, e.Provider, fit, binding, inputs)
	if err != nil {
		return err
	}
	for i, result := range binding.Results {
		outputs[result.Port] = aligned.Columns[i]
	}
	return nil
}

// EvaluateModel calls the provider's Mean method and aligns the returned columns
// to the compiled model's declared result names and input batch order.
func EvaluateModel(ctx context.Context, provider model.MeanProvider, fit model.FitHandle, binding process.CompiledModel, inputs data.Batch) (data.Batch, error) {
	result, err := provider.Mean(ctx, fit, inputs.Clone())
	if err != nil {
		return data.Batch{}, err
	}
	aligned, err := result.Match(inputs.IDs, ResultNames(binding.Results))
	if err != nil {
		return data.Batch{}, fmt.Errorf("provider response: %w", err)
	}
	return aligned, nil
}

// ResultNames extracts the ordered model-side result names from port bindings.
func ResultNames(bindings []process.PortBinding) []string {
	names := make([]string, 0, len(bindings))
	for _, binding := range bindings {
		names = append(names, binding.Name)
	}
	return names
}

func (e Executor) runTransform(ctx context.Context, transform process.CompiledTransform, ids []string, sources map[process.InputSource]data.Column, outputs map[process.PortRef]data.Column) error {
	inputs := data.Batch{IDs: ids, Columns: make([]data.Column, 0, len(transform.Arguments))}
	for _, argument := range transform.Arguments {
		column, ok := outputs[argument.Port]
		if !ok {
			return fmt.Errorf("argument %q has unavailable output %s.%s", argument.Name, argument.Port.Stage, argument.Port.Port)
		}
		column.Name = argument.Name
		inputs.Columns = append(inputs.Columns, column)
	}
	operation := e.Operations[OperationVersion{transform.Operation, transform.Version}]
	aligned, err := EvaluateTransform(ctx, operation, transform, inputs)
	if err != nil {
		return err
	}
	for i, result := range transform.Results {
		sources[process.InputSource{Transform: transform.ID, Result: result.Name}] = aligned.Columns[i]
	}
	return nil
}

// EvaluateTransform invokes a deterministic operation and aligns its returned
// columns to the compiled transform's declared result names and batch order.
func EvaluateTransform(ctx context.Context, operation Operation, transform process.CompiledTransform, inputs data.Batch) (data.Batch, error) {
	names := make([]string, 0, len(transform.Results))
	for _, result := range transform.Results {
		names = append(names, result.Name)
	}
	result, err := operation(ctx, inputs.Clone(), slices.Clone(names))
	if err != nil {
		return data.Batch{}, err
	}
	aligned, err := result.Match(inputs.IDs, names)
	if err != nil {
		return data.Batch{}, fmt.Errorf("operation response: %w", err)
	}
	return aligned, nil
}
