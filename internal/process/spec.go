package process

type DAGSpec struct {
	Version        string               `json:"version"`
	Stages         []DAGStage           `json:"stages"`
	Transforms     []Transform          `json:"transforms"`
	ExternalInputs map[string][]PortRef `json:"externalInputs"` // caller input → consuming stage ports
}

type DAGStage struct {
	ID      string       `json:"id"`
	Inputs  []string     `json:"inputs"`
	Outputs []string     `json:"outputs"`
	Models  []StageModel `json:"models"`
}

type StageModel struct {
	ID       string            `json:"id"`
	ModelRef string            `json:"modelRef"`
	Inputs   map[string]string `json:"inputs"`  // model argument → stage input
	Outputs  map[string]string `json:"outputs"` // model result → stage output
}

type PortRef struct {
	Stage string `json:"stage"`
	Port  string `json:"port"`
}

type Transform struct {
	ID        string               `json:"id"`
	Operation string               `json:"operation"`
	Sources   map[string]PortRef   `json:"sources"`
	Targets   map[string][]PortRef `json:"targets"`
}
