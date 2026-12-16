package process

import (
	"encoding/json"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
)

func readFixture[T any](t *testing.T, name string) T {
	t.Helper()
	data, err := os.ReadFile("testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	var fixture T
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	return fixture
}

func TestCompileFiltration(t *testing.T) {
	spec := readFixture[DAGSpec](t, "filtration.json")
	catalog := readFixture[CatalogSnapshot](t, "filtration_catalog.json")
	plan, err := Compile(spec, catalog)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Steps) != 3 || plan.Steps[0].Stage == nil ||
		plan.Steps[1].Transform == nil || plan.Steps[2].Stage == nil {
		t.Fatalf("want stage, transform, stage, got %+v", plan.Steps)
	}

	filtration := plan.Steps[0].Stage
	if filtration.ID != "filtration" || len(filtration.Models) != 1 {
		t.Fatalf("want one filtration model invocation, got %+v", filtration)
	}
	membrane := filtration.Models[0]
	wantResults := []PortBinding{
		{"product_mass_out", PortRef{"filtration", "filtrate_product_mass"}},
		{"volume", PortRef{"filtration", "filtrate_volume"}},
	}
	if membrane.Version != "1.0.0" || !slices.Equal(membrane.Results, wantResults) {
		t.Fatalf("unexpected membrane binding %+v", membrane)
	}

	transform := plan.Steps[1].Transform
	wantArguments := []PortBinding{
		{"mass", wantResults[0].Port},
		{"volume", wantResults[1].Port},
	}
	wantFanout := []PortFanout{{"concentration", []PortRef{{"polishing", "load_concentration"}}}}
	if transform.ID != "prepare_load" || transform.Version != "1.0.0" ||
		!slices.Equal(transform.Arguments, wantArguments) || !reflect.DeepEqual(transform.Results, wantFanout) {
		t.Fatalf("unexpected load transform %+v", transform)
	}

	polishing := plan.Steps[2].Stage
	wantGather := []ModelArgument{
		{"concentration", "load_concentration", InputSource{Transform: "prepare_load", Result: "concentration"}},
		{"ph", "wash_ph", InputSource{ExternalInput: "wash_ph"}},
	}
	if polishing.ID != "polishing" || len(polishing.Models) != 1 || !slices.Equal(polishing.Models[0].Arguments, wantGather) {
		t.Fatalf("unexpected polishing inputs %+v", polishing)
	}
}

func exampleCatalog() CatalogSnapshot {
	return CatalogSnapshot{
		Models: map[string]Descriptor{
			"model/v1": {Version: "1.0.0", Arguments: []string{"left", "right"}, Results: []string{"first", "second"}},
		},
		Operations: map[string]Descriptor{
			"identity/v1": {Version: "1.0.0", Arguments: []string{"v"}, Results: []string{"v"}},
			"combine/v1":  {Version: "1.0.0", Arguments: []string{"left", "right"}, Results: []string{"v"}},
		},
	}
}

func TestCompileStablePlan(t *testing.T) {
	spec := example()
	spec.Stages = append(spec.Stages, DAGStage{
		ID: "independent", Inputs: []string{"x"}, Outputs: []string{"y", "z"},
		Models: []StageModel{
			{ID: "two", ModelRef: "solo/v1", Inputs: map[string]string{"x": "x"}, Outputs: map[string]string{"y": "z"}},
			{ID: "one", ModelRef: "solo/v1", Inputs: map[string]string{"x": "x"}, Outputs: map[string]string{"y": "y"}},
		},
	})
	spec.ExternalInputs["feed"] = append(spec.ExternalInputs["feed"], PortRef{"independent", "x"})
	catalog := exampleCatalog()
	catalog.Models["solo/v1"] = Descriptor{Version: "1.0.0", Arguments: []string{"x"}, Results: []string{"y"}}
	plan, err := Compile(spec, catalog)
	if err != nil {
		t.Fatal(err)
	}
	var dependentSteps []string
	for _, step := range plan.Steps {
		if step.Stage != nil {
			if step.Stage.ID != "independent" {
				dependentSteps = append(dependentSteps, step.Stage.ID)
			}
		} else {
			dependentSteps = append(dependentSteps, step.Transform.ID)
		}
	}
	if len(plan.Steps) != 6 || !slices.Equal(dependentSteps, []string{"A", "forward", "B", "combine", "C"}) {
		t.Fatalf("unexpected schedule %+v", dependentSteps)
	}

	slices.Reverse(spec.Stages)
	for _, stage := range spec.Stages {
		slices.Reverse(stage.Inputs)
		slices.Reverse(stage.Outputs)
		slices.Reverse(stage.Models)
	}
	slices.Reverse(spec.Transforms)
	slices.Reverse(spec.Transforms[1].Targets["v"])
	slices.Reverse(spec.ExternalInputs["feed"])
	reordered, err := Compile(spec, catalog)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Digest == "" || !reflect.DeepEqual(plan, reordered) {
		t.Fatalf("declaration order changed the plan, digests %q and %q", plan.Digest, reordered.Digest)
	}
	for _, step := range reordered.Steps {
		switch {
		case step.Transform != nil && step.Transform.ID == "forward":
			want := []PortRef{{"B", "x"}, {"C", "x"}}
			if !slices.Equal(step.Transform.Results[0].Targets, want) {
				t.Fatalf("unexpected identity fan-out %+v", step.Transform.Results)
			}
		case step.Stage != nil && step.Stage.ID == "C":
			want := []ModelArgument{
				{"left", "x", InputSource{Transform: "forward", Result: "v"}},
				{"right", "y", InputSource{Transform: "combine", Result: "v"}},
			}
			if !slices.Equal(step.Stage.Models[0].Arguments, want) {
				t.Fatalf("unexpected join gather %+v", step.Stage.Models[0].Arguments)
			}
		}
	}

	descriptor := catalog.Models["model/v1"]
	descriptor.Version = "1.1.0"
	catalog.Models["model/v1"] = descriptor
	upgraded, err := Compile(spec, catalog)
	if err != nil {
		t.Fatal(err)
	}
	if upgraded.Digest == plan.Digest {
		t.Fatal("resolved model version did not change the plan digest")
	}
}

func TestCompileDiagnostics(t *testing.T) {
	tests := []struct {
		name string
		edit func(*DAGSpec, CatalogSnapshot)
		want string
	}{
		{"structural validation", func(spec *DAGSpec, _ CatalogSnapshot) {
			delete(spec.ExternalInputs, "feed")
		}, "has no source"},
		{"unknown recipe", func(_ *DAGSpec, catalog CatalogSnapshot) {
			delete(catalog.Models, "model/v1")
		}, `stage "A" model "fit": unresolved recipe version for "model/v1"`},
		{"unknown operation", func(_ *DAGSpec, catalog CatalogSnapshot) {
			delete(catalog.Operations, "identity/v1")
		}, `transform "forward": unresolved operation version for "identity/v1"`},
		{"missing model argument", func(_ *DAGSpec, catalog CatalogSnapshot) {
			descriptor := catalog.Models["model/v1"]
			descriptor.Arguments = append(slices.Clone(descriptor.Arguments), "extra")
			catalog.Models["model/v1"] = descriptor
		}, `stage "A" model "fit" (model/v1): missing argument binding "extra"`},
		{"unknown model result", func(_ *DAGSpec, catalog CatalogSnapshot) {
			descriptor := catalog.Models["model/v1"]
			descriptor.Results = []string{"first"}
			catalog.Models["model/v1"] = descriptor
		}, `stage "A" model "fit" (model/v1): unknown result binding "second"`},
		{"wrong transform arguments", func(_ *DAGSpec, catalog CatalogSnapshot) {
			descriptor := catalog.Operations["combine/v1"]
			descriptor.Arguments = []string{"x", "y"}
			catalog.Operations["combine/v1"] = descriptor
		}, `transform "combine" (combine/v1): missing argument binding "x"`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			spec, catalog := example(), exampleCatalog()
			test.edit(&spec, catalog)
			plan, err := Compile(spec, catalog)
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("got %v, want %q", err, test.want)
			}
			if plan.Digest != "" || len(plan.Steps) != 0 {
				t.Fatal("compile returned a partial plan")
			}
		})
	}
}
