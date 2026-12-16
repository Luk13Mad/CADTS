package workbench

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Luk13Mad/cadts/internal/application"
	"github.com/Luk13Mad/cadts/internal/data"
	"github.com/Luk13Mad/cadts/internal/execution"
	"github.com/Luk13Mad/cadts/internal/model"
	"github.com/Luk13Mad/cadts/internal/process"
	"github.com/Luk13Mad/cadts/internal/reference"
)

// Golden digest for web/public/example.json compiled against reference.Catalog().
const filtrationGoldenDigest = "75b271d9103236f89f5b6428e85d1786eecd234aa2e0d52999bfe3c807d921b3"

func loadFiltrationExample(t testing.TB) exampleFixture {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "web", "public", "example.json"))
	if err != nil {
		t.Fatalf("read example.json: %v", err)
	}
	var ex exampleFixture
	if err := json.Unmarshal(raw, &ex); err != nil {
		t.Fatalf("decode example.json: %v", err)
	}
	return ex
}

func apiDoJSON(t *testing.T, handler http.Handler, method, path string, body any) (int, []byte) {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&buf).Encode(body); err != nil {
			t.Fatal(err)
		}
	}
	req := httptest.NewRequest(method, path, &buf)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec.Code, rec.Body.Bytes()
}

func TestFiltrationCompileDigestAndEndToEndWorkflow(t *testing.T) {
	ex := loadFiltrationExample(t)
	catalog := reference.Catalog()

	compiled1, err := process.Compile(ex.Spec, catalog)
	if err != nil {
		t.Fatalf("compile filtration example: %v", err)
	}
	compiled2, err := process.Compile(ex.Spec, catalog)
	if err != nil {
		t.Fatalf("second compile filtration example: %v", err)
	}
	if compiled1.Digest != compiled2.Digest {
		t.Fatalf("non-deterministic compile digest: %q vs %q", compiled1.Digest, compiled2.Digest)
	}
	if compiled1.Digest != filtrationGoldenDigest {
		t.Fatalf("filtration compile digest drifted: got %q, want %q", compiled1.Digest, filtrationGoldenDigest)
	}

	// Single-stage API + Runner lifecycle always runs (uses testEngine so both
	// public and proprietary builds verify end-to-end API/checkpoint/replay).
	store := openTestStore(t, filepath.Join(t.TempDir(), "state"))
	defer store.Close()
	if err := store.Bootstrap("local", "local-owner"); err != nil {
		t.Fatal(err)
	}
	backend := reference.NewMemoryProvider()
	h := API{
		Repo:        store,
		Catalog:     catalog,
		Connections: map[string]bool{"reference": true},
		Engine:      testEngine(),
		Identify:    func(*http.Request) (string, error) { return "local-owner", nil },
	}.Handler()
	runner := Runner{Repo: store, Transport: backend, Engine: testEngine(), WorkerID: "e2e-worker", HeartbeatInterval: 10 * time.Millisecond}

	basicSpec := process.DAGSpec{
		Version: "v1",
		Stages: []process.DAGStage{{ID: "s", Inputs: []string{"x"}, Outputs: []string{"y"},
			Models: []process.StageModel{{ID: "m", ModelRef: "linear/v1", Inputs: map[string]string{"x": "x"}, Outputs: map[string]string{"y": "y"}}}}},
		ExternalInputs: map[string][]process.PortRef{"x": {{Stage: "s", Port: "x"}}},
	}
	if code, out := apiDoJSON(t, h, http.MethodPost, "/api/v1/projects/local/compile", basicSpec); code != http.StatusOK || !strings.Contains(string(out), `"digest"`) {
		t.Fatalf("compile status=%d body=%s", code, out)
	}
	code, twinRaw := apiDoJSON(t, h, http.MethodPost, "/api/v1/projects/local/twins", map[string]any{"Name": "Basic Twin", "Spec": basicSpec})
	if code != http.StatusCreated && code != http.StatusOK {
		t.Fatalf("save twin status=%d body=%s", code, twinRaw)
	}
	var savedTwin Twin
	_ = json.Unmarshal(twinRaw, &savedTwin)

	code, dsRaw := apiDoJSON(t, h, http.MethodPost, "/api/v1/projects/local/datasets", map[string]any{
		"Name": "Basic DS",
		"Tables": data.Dataset{"obs": {
			IDs: []string{"b1", "b2", "b3", "b4"},
			Columns: []data.Column{
				{Name: "x", Unit: "bar", Values: []float64{1, 2, 3, 4}},
				{Name: "y", Unit: "L", Values: []float64{2.1, 4.0, 5.9, 8.1}},
			},
		}},
	})
	if code != http.StatusCreated {
		t.Fatalf("save dataset status=%d body=%s", code, dsRaw)
	}
	var savedDS DatasetSummary
	_ = json.Unmarshal(dsRaw, &savedDS)

	trainInput := TrainInput{
		DatasetID:      savedDS.ID,
		ExternalInputs: map[string]data.ColumnRef{"x": {Table: "obs", Column: "x"}},
		Mappings: []Mapping{{
			Binding:    model.Binding{Stage: "s", Model: "m"},
			BatchIDs:   []string{"b1", "b2", "b3", "b4"},
			Responses:  map[string]data.ColumnRef{"y": {Table: "obs", Column: "y"}},
			Connection: "reference",
		}},
		RootSeed:   42,
		Replicates: 4,
	}
	if code, prevRaw := apiDoJSON(t, h, http.MethodPost, "/api/v1/projects/local/twins/"+savedTwin.ID+"/training-preview", trainInput); code != http.StatusOK {
		t.Fatalf("training-preview status=%d body=%s", code, prevRaw)
	}
	code, trainJobRaw := apiDoJSON(t, h, http.MethodPost, "/api/v1/projects/local/twins/"+savedTwin.ID+"/train", trainInput)
	if code != http.StatusAccepted {
		t.Fatalf("queue train status=%d body=%s", code, trainJobRaw)
	}
	var trainJob JobView
	_ = json.Unmarshal(trainJobRaw, &trainJob)
	nextJob(t, runner, t.Context())

	_, jobDetailRaw := apiDoJSON(t, h, http.MethodGet, "/api/v1/projects/local/jobs/"+trainJob.ID, nil)
	_ = json.Unmarshal(jobDetailRaw, &trainJob)
	if trainJob.Status != StatusSuccess || trainJob.VersionID == "" {
		t.Fatalf("expected succeeded train job, got %+v", trainJob)
	}

	predInput := PredictInput{
		VersionID: trainJob.VersionID,
		Inputs: data.Batch{
			IDs:     []string{"sc-1"},
			Columns: []data.Column{{Name: "x", Unit: "bar", Values: []float64{2.5}}},
		},
		Targets: []process.PortRef{{Stage: "s", Port: "y"}},
		Level:   0.9,
		Seed:    7,
	}
	code, predJobRaw := apiDoJSON(t, h, http.MethodPost, "/api/v1/projects/local/twins/"+savedTwin.ID+"/predict", predInput)
	if code != http.StatusAccepted {
		t.Fatalf("queue predict status=%d body=%s", code, predJobRaw)
	}
	var predJob JobView
	_ = json.Unmarshal(predJobRaw, &predJob)
	nextJob(t, runner, t.Context())
	_, predDoneRaw := apiDoJSON(t, h, http.MethodGet, "/api/v1/projects/local/jobs/"+predJob.ID, nil)
	_ = json.Unmarshal(predDoneRaw, &predJob)
	if predJob.Status != StatusSuccess || predJob.Result == nil || len(predJob.Result.Outputs) != 1 {
		t.Fatalf("expected succeeded prediction job, got %+v", predJob)
	}
	firstPoint := predJob.Result.Outputs[0].Values[0]

	// Retrain twin with new version, then replay prediction against original VersionID.
	trainInput.RootSeed = 99
	code, retrainRaw := apiDoJSON(t, h, http.MethodPost, "/api/v1/projects/local/twins/"+savedTwin.ID+"/train", trainInput)
	if code != http.StatusAccepted {
		t.Fatalf("retrain status=%d body=%s", code, retrainRaw)
	}
	nextJob(t, runner, t.Context())

	code, replayRaw := apiDoJSON(t, h, http.MethodPost, "/api/v1/projects/local/twins/"+savedTwin.ID+"/predict", predInput)
	if code != http.StatusAccepted {
		t.Fatalf("replay predict status=%d body=%s", code, replayRaw)
	}
	var replayJob JobView
	_ = json.Unmarshal(replayRaw, &replayJob)
	nextJob(t, runner, t.Context())
	_, replayDoneRaw := apiDoJSON(t, h, http.MethodGet, "/api/v1/projects/local/jobs/"+replayJob.ID, nil)
	_ = json.Unmarshal(replayDoneRaw, &replayJob)
	if replayJob.Status != StatusSuccess || replayJob.Result.Outputs[0].Values[0] != firstPoint {
		t.Fatalf("replay point mismatch: got %v, want %v", replayJob.Result, firstPoint)
	}

	// If proprietary execution engine is compiled in, also verify full filtration
	// measured-fallback provenance and multi-stage intermediate+terminal predictions.
	if execution.HasDefaultEngine() {
		engine := execution.DefaultEngine()
		code, fTwinRaw := apiDoJSON(t, h, http.MethodPost, "/api/v1/projects/local/twins", map[string]any{"Name": "Filtration Twin", "Spec": ex.Spec})
		if code != http.StatusCreated && code != http.StatusOK {
			t.Fatalf("save filtration twin status=%d body=%s", code, fTwinRaw)
		}
		var fTwin Twin
		_ = json.Unmarshal(fTwinRaw, &fTwin)

		code, fDSRaw := apiDoJSON(t, h, http.MethodPost, "/api/v1/projects/local/datasets", map[string]any{"Name": ex.Dataset.Name, "Tables": ex.Dataset.Tables})
		if code != http.StatusCreated {
			t.Fatalf("save filtration dataset status=%d body=%s", code, fDSRaw)
		}
		var fDS DatasetSummary
		_ = json.Unmarshal(fDSRaw, &fDS)

		fTrain := ex.Training
		fTrain.DatasetID = fDS.ID
		fTrain.Replicates = 25
		code, fPrevRaw := apiDoJSON(t, h, http.MethodPost, "/api/v1/projects/local/twins/"+fTwin.ID+"/training-preview", fTrain)
		if code != http.StatusOK {
			t.Fatalf("filtration preview status=%d body=%s", code, fPrevRaw)
		}
		var alignments []execution.EdgeAlignment
		if err := json.Unmarshal(fPrevRaw, &alignments); err != nil {
			t.Fatal(err)
		}
		var measuredTotal int
		for _, a := range alignments {
			measuredTotal += len(a.Measured)
		}
		if measuredTotal == 0 {
			t.Fatalf("expected filtration preview to report measured-fallback provenance: %+v", alignments)
		}

		fRunner := Runner{Repo: store, Transport: backend, Engine: engine, WorkerID: "filtration-worker", HeartbeatInterval: 10 * time.Millisecond}
		code, ftJobRaw := apiDoJSON(t, h, http.MethodPost, "/api/v1/projects/local/twins/"+fTwin.ID+"/train", fTrain)
		if code != http.StatusAccepted {
			t.Fatalf("filtration train status=%d body=%s", code, ftJobRaw)
		}
		var ftJob JobView
		_ = json.Unmarshal(ftJobRaw, &ftJob)
		nextJob(t, fRunner, t.Context())
		_, ftDoneRaw := apiDoJSON(t, h, http.MethodGet, "/api/v1/projects/local/jobs/"+ftJob.ID, nil)
		_ = json.Unmarshal(ftDoneRaw, &ftJob)
		if ftJob.Status != StatusSuccess || ftJob.VersionID == "" {
			t.Fatalf("filtration train failed: %+v", ftJob)
		}

		fPred := PredictInput{
			VersionID: ftJob.VersionID,
			Inputs:    ex.Scenarios[0],
			Targets: []process.PortRef{
				{Stage: "filtration", Port: "filtrate_product_mass"},
				{Stage: "polishing", Port: "polished_product_mass"},
			},
			Level: 0.9,
			Seed:  42,
		}
		runPred := func() execution.IntervalPrediction {
			c, raw := apiDoJSON(t, h, http.MethodPost, "/api/v1/projects/local/twins/"+fTwin.ID+"/predict", fPred)
			if c != http.StatusAccepted {
				t.Fatalf("filtration predict status=%d body=%s", c, raw)
			}
			var j JobView
			_ = json.Unmarshal(raw, &j)
			nextJob(t, fRunner, t.Context())
			_, done := apiDoJSON(t, h, http.MethodGet, "/api/v1/projects/local/jobs/"+j.ID, nil)
			_ = json.Unmarshal(done, &j)
			if j.Status != StatusSuccess || j.Result == nil || len(j.Result.Outputs) != 2 || len(j.Result.Bounds) != 2 {
				t.Fatalf("unexpected filtration prediction: %+v", j)
			}
			return *j.Result
		}
		res1 := runPred()
		res2 := runPred()
		if res1.Method != "studentized-bootstrap/v1" {
			t.Fatalf("unexpected interval method %q", res1.Method)
		}
		for i := range res1.Outputs {
			for k := range res1.Outputs[i].Values {
				if res1.Outputs[i].Values[k] != res2.Outputs[i].Values[k] ||
					res1.Bounds[i].Lower[k] != res2.Bounds[i].Lower[k] ||
					res1.Bounds[i].Upper[k] != res2.Bounds[i].Upper[k] {
					t.Fatalf("non-deterministic filtration interval replay at output %d row %d", i, k)
				}
			}
		}
	}
}

func TestLegacyV1JSONRollingCompatibility(t *testing.T) {
	// Legacy Milestone 1 manifest and queued job JSON omit optional Milestone 2-4
	// fields (Namespaces, WaitingSince, IdempotencyKey, LeaseUntil, WorkerID).
	legacyPlanJSON := `{"formatVersion":"v1","specVersion":"v1","steps":[{"stage":{"id":"s","models":[{"id":"m","reference":"linear/v1","version":"1.0.0","arguments":[{"name":"x","port":"x","source":{"externalInput":"x"}}],"results":[{"name":"y","port":{"stage":"s","port":"y"}}]}]}}],"externalInputs":[{"name":"x","targets":[{"stage":"s","port":"x"}]}],"digest":"ce9cdfdd8140bde6fa6c5f13f7c5b381c0a72d9f9f3277f249ebc9cd6c0806d8"}`
	legacyManifestJSON := `{
		"Version":"v1",
		"RunID":"legacy-run",
		"DatasetID":"legacy-ds",
		"Plan":` + legacyPlanJSON + `,
		"RootSeed":7,
		"SeedVersion":"sha256/v1",
		"Cohorts":[{"Binding":{"Stage":"s","Model":"m"},"BatchIDs":["a","b","c"]}],
		"Initial":[{"Binding":{"Stage":"s","Model":"m"},"Handle":{"ConnectionID":"reference","ID":"legacy-fit-0"}}],
		"Bootstrap":[],
		"ReplicateCount":0
	}`
	var manifest execution.Manifest
	if err := json.Unmarshal([]byte(legacyManifestJSON), &manifest); err != nil {
		t.Fatalf("decode legacy manifest: %v", err)
	}
	if err := manifest.Validate(); err != nil {
		t.Fatalf("legacy manifest validation failed: %v", err)
	}
	if err := verifyManifestNamespaces(manifest, map[string]string{"reference": "ns-v1"}); err != nil {
		t.Fatalf("expected legacy manifest without Namespaces to stay compatible during rollout: %v", err)
	}

	legacyJobJSON := `{
		"ID":"legacy-job-1",
		"ProjectID":"local",
		"UserID":"local-owner",
		"TwinID":"twin-1",
		"Revision":1,
		"Kind":"predict",
		"Status":"queued",
		"Sequence":1,
		"Attempt":0,
		"Plan":` + legacyPlanJSON + `,
		"Fits":{},
		"Error":"",
		"Completed":0,
		"Total":1,
		"Phase":"queued",
		"VersionID":"legacy-run"
	}`
	var job Job
	if err := json.Unmarshal([]byte(legacyJobJSON), &job); err != nil {
		t.Fatalf("decode legacy queued job: %v", err)
	}
	if job.Status != StatusQueued || job.VersionID != "legacy-run" || !job.WaitingSince.IsZero() {
		t.Fatalf("unexpected decoded legacy job: %+v", job)
	}
	_ = application.RoleOwner
}
