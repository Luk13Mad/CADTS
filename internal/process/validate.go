package process

import (
	"fmt"
	"slices"
	"sort"
	"strings"
)

// Validate checks structural wiring; model and operation references are opaque.
// Input and output ports are scoped to their stage and direction.
func (spec DAGSpec) Validate() error {
	_, err := spec.validateAndOrder()
	return err
}

func (spec DAGSpec) validateAndOrder() ([]string, error) {
	if err := spec.validateWiring(); err != nil {
		return nil, err
	}
	return dependencyOrder(spec)
}

func (spec DAGSpec) validateWiring() error {
	if blank(spec.Version) || len(spec.Stages) == 0 {
		return fmt.Errorf("a version and at least one stage are required")
	}
	stages := make(map[string]bool)
	inputs := make(map[PortRef]bool)
	outputs := make(map[PortRef]bool)
	for _, stage := range spec.Stages {
		if blank(stage.ID) || stages[stage.ID] {
			return fmt.Errorf("empty or duplicate stage ID %q", stage.ID)
		}
		stages[stage.ID] = true
		if err := indexPorts(inputs, stage.ID, stage.Inputs); err != nil {
			return err
		}
		if err := indexPorts(outputs, stage.ID, stage.Outputs); err != nil {
			return err
		}
		if err := validateModels(stage, inputs, outputs); err != nil {
			return err
		}
	}

	producers := make(map[PortRef]string)
	bind := func(ref PortRef, producer string) error {
		if !inputs[ref] {
			return fmt.Errorf("%s targets unknown input %s.%s", producer, ref.Stage, ref.Port)
		}
		if first, exists := producers[ref]; exists {
			return fmt.Errorf("input %s.%s has multiple bindings: %s and %s", ref.Stage, ref.Port, first, producer)
		}
		producers[ref] = producer
		return nil
	}
	for _, name := range keys(spec.ExternalInputs) {
		targets := spec.ExternalInputs[name]
		if blank(name) || len(targets) == 0 {
			return fmt.Errorf("external input %q needs a name and targets", name)
		}
		for _, target := range targets {
			if err := bind(target, "external input "+name); err != nil {
				return err
			}
		}
	}

	seenTransform := make(map[string]bool)
	for _, t := range spec.Transforms {
		if blank(t.ID) || seenTransform[t.ID] {
			return fmt.Errorf("empty or duplicate transform ID %q", t.ID)
		}
		seenTransform[t.ID] = true
		if blank(t.Operation) || len(t.Sources) == 0 || len(t.Targets) == 0 {
			return fmt.Errorf("transform %q needs an operation, sources and targets", t.ID)
		}
		node := "transform " + t.ID
		for _, arg := range keys(t.Sources) {
			ref := t.Sources[arg]
			if blank(arg) || !outputs[ref] {
				return fmt.Errorf("%s argument %q references invalid output %s.%s", node, arg, ref.Stage, ref.Port)
			}
		}
		for _, result := range keys(t.Targets) {
			targets := t.Targets[result]
			if blank(result) || len(targets) == 0 {
				return fmt.Errorf("%s result %q needs a name and targets", node, result)
			}
			for _, ref := range targets {
				if err := bind(ref, node+" result "+result); err != nil {
					return err
				}
			}
		}
	}
	for _, stage := range spec.Stages {
		for _, port := range stage.Inputs {
			if _, ok := producers[PortRef{stage.ID, port}]; !ok {
				return fmt.Errorf("input %s.%s has no source", stage.ID, port)
			}
		}
	}
	return nil
}

func blank(s string) bool { return strings.TrimSpace(s) == "" }

func keys[V any](m map[string]V) []string {
	names := make([]string, 0, len(m))
	for k := range m {
		names = append(names, k)
	}
	sort.Strings(names)
	return names
}

func indexPorts(index map[PortRef]bool, stage string, ports []string) error {
	for _, port := range ports {
		ref := PortRef{stage, port}
		if blank(port) || index[ref] {
			return fmt.Errorf("stage %q has empty or duplicate port %q", stage, port)
		}
		index[ref] = true
	}
	return nil
}

func validateModels(stage DAGStage, inputs, outputs map[PortRef]bool) error {
	ids := make(map[string]bool)
	writer := make(map[string]string)
	usedInputs := make(map[string]bool, len(stage.Inputs))
	for _, model := range stage.Models {
		if blank(model.ID) || ids[model.ID] || blank(model.ModelRef) {
			return fmt.Errorf("stage %q has invalid model ID or reference for %q", stage.ID, model.ID)
		}
		ids[model.ID] = true
		if len(model.Inputs) == 0 || len(model.Outputs) == 0 {
			return fmt.Errorf("stage %q model %q requires input and output bindings", stage.ID, model.ID)
		}
		for _, arg := range keys(model.Inputs) {
			port := model.Inputs[arg]
			if blank(arg) || !inputs[PortRef{stage.ID, port}] {
				return fmt.Errorf("stage %q model %q has invalid input binding %q to %q", stage.ID, model.ID, arg, port)
			}
			usedInputs[port] = true
		}
		for _, result := range keys(model.Outputs) {
			port := model.Outputs[result]
			if blank(result) || !outputs[PortRef{stage.ID, port}] {
				return fmt.Errorf("stage %q model %q has invalid output binding %q to %q", stage.ID, model.ID, result, port)
			}
			if first, ok := writer[port]; ok {
				return fmt.Errorf("output %s.%s has multiple bindings: %s and %s", stage.ID, port, first, model.ID)
			}
			writer[port] = model.ID
		}
	}
	for _, port := range stage.Inputs {
		if !usedInputs[port] {
			return fmt.Errorf("input %s.%s is not used by any model", stage.ID, port)
		}
	}
	for _, port := range stage.Outputs {
		if _, ok := writer[port]; !ok {
			return fmt.Errorf("output %s.%s has no model result", stage.ID, port)
		}
	}
	return nil
}

// dependencyOrder returns stages and transforms in a stable topological order.
// Keeping transforms as nodes avoids expanding their sources and targets into all pairs.
func dependencyOrder(spec DAGSpec) ([]string, error) {
	next := make(map[string][]string, len(spec.Stages)+len(spec.Transforms))
	for _, stage := range spec.Stages {
		next["stage "+stage.ID] = nil
	}
	for _, transform := range spec.Transforms {
		node := "transform " + transform.ID
		for _, source := range transform.Sources {
			from := "stage " + source.Stage
			next[from] = append(next[from], node)
		}
		for _, targets := range transform.Targets {
			for _, target := range targets {
				next[node] = append(next[node], "stage "+target.Stage)
			}
		}
	}
	for _, children := range next {
		sort.Strings(children)
	}

	done := make(map[string]bool)
	active := make(map[string]int)
	var path []string
	order := make([]string, 0, len(next))
	var visit func(string) error
	visit = func(node string) error {
		if start, ok := active[node]; ok {
			return fmt.Errorf("dependency cycle: %s -> %s", strings.Join(path[start:], " -> "), node)
		}
		if done[node] {
			return nil
		}
		active[node] = len(path)
		path = append(path, node)
		for _, child := range next[node] {
			if err := visit(child); err != nil {
				return err
			}
		}
		path = path[:len(path)-1]
		delete(active, node)
		done[node] = true
		order = append(order, node)
		return nil
	}
	for _, node := range keys(next) {
		if err := visit(node); err != nil {
			return nil, err
		}
	}
	slices.Reverse(order)
	return order, nil
}
