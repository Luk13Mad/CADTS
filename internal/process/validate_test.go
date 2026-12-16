package process

import (
	"strings"
	"testing"
)

func example() DAGSpec {
	stages := make([]DAGStage, 0, 3)
	for _, id := range []string{"C", "B", "A"} {
		stages = append(stages, DAGStage{ID: id, Inputs: []string{"x", "y"}, Outputs: []string{"p", "q"}, Models: []StageModel{
			{ID: "fit", ModelRef: "model/v1", Inputs: map[string]string{"left": "x", "right": "y"}, Outputs: map[string]string{"first": "p", "second": "q"}},
		}})
	}
	return DAGSpec{Version: "v1", Stages: stages, ExternalInputs: map[string][]PortRef{"feed": {{"A", "x"}, {"A", "y"}, {"B", "y"}}}, Transforms: []Transform{
		{ID: "forward", Operation: "identity/v1", Sources: map[string]PortRef{"v": {"A", "p"}}, Targets: map[string][]PortRef{"v": {{"B", "x"}, {"C", "x"}}}},
		{ID: "combine", Operation: "combine/v1", Sources: map[string]PortRef{"left": {"A", "q"}, "right": {"B", "p"}}, Targets: map[string][]PortRef{"v": {{"C", "y"}}}},
	}}
}

func TestValidate(t *testing.T) {
	tests := []struct {
		name, want string
		edit       func(*DAGSpec)
	}{
		{"fanout, stage skip, reversed declaration order", "", func(*DAGSpec) {}},
		{"multiple models share input", "", func(s *DAGSpec) {
			st := &s.Stages[0]
			delete(st.Models[0].Outputs, "second")
			st.Models = append(st.Models, StageModel{ID: "another", ModelRef: "other/v1", Inputs: map[string]string{"arg": "x"}, Outputs: map[string]string{"result": "q"}})
		}},
		{"missing source", "no source", func(s *DAGSpec) { delete(s.ExternalInputs, "feed") }},
		{"external and transform conflict", "multiple bindings", func(s *DAGSpec) { s.ExternalInputs["other"] = []PortRef{{"C", "x"}} }},
		{"wrong direction", "invalid output", func(s *DAGSpec) { s.Transforms[0].Sources["v"] = PortRef{"A", "x"} }},
		{"unknown stage", "unknown input", func(s *DAGSpec) { s.Transforms[0].Targets["v"] = []PortRef{{"Z", "x"}} }},
		{"empty fanout", "needs a name and targets", func(s *DAGSpec) { s.Transforms[0].Targets["v"] = nil }},
		{"unbound output", "no model result", func(s *DAGSpec) { delete(s.Stages[0].Models[0].Outputs, "first") }},
		{"duplicate writer", "multiple bindings", func(s *DAGSpec) { s.Stages[0].Models[0].Outputs["extra"] = "p" }},
		{"bad argument", "invalid input binding", func(s *DAGSpec) { s.Stages[0].Models[0].Inputs["left"] = "unknown" }},
		{"unused stage input", "is not used by any model", func(s *DAGSpec) {
			s.Stages[0].Inputs = append(s.Stages[0].Inputs, "unused")
			s.ExternalInputs["unused"] = []PortRef{{"C", "unused"}}
		}},
		{"cycle", "dependency cycle", func(s *DAGSpec) {
			s.ExternalInputs["feed"] = s.ExternalInputs["feed"][1:]
			s.Transforms[1].Targets["extra"] = []PortRef{{"A", "x"}}
		}},
		{"multiple result ports", "", func(s *DAGSpec) {
			s.Stages[0].Inputs = append(s.Stages[0].Inputs, "extra")
			s.Stages[0].Models[0].Inputs["extra"] = "extra"
			s.Transforms[1].Targets["second"] = []PortRef{{"C", "extra"}}
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := example()
			tc.edit(&s)
			err := s.Validate()
			if tc.want == "" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want %q", err, tc.want)
			}
		})
	}
}
