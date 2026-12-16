package workbench

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/Luk13Mad/cadts/internal/application"
	"github.com/Luk13Mad/cadts/internal/data"
	"github.com/Luk13Mad/cadts/internal/execution"
	"github.com/Luk13Mad/cadts/internal/model"
	"github.com/Luk13Mad/cadts/internal/process"
	"github.com/Luk13Mad/cadts/internal/reference"
	"github.com/Luk13Mad/cadts/internal/remote"
)

const projectID = "project"
const creator = "creator"

func jobFixture(t *testing.T, store *Store, replicates int) {
	t.Helper()
	spec := process.DAGSpec{
		Version: "v1",
		Stages: []process.DAGStage{{ID: "stage", Inputs: []string{"x"}, Outputs: []string{"y"},
			Models: []process.StageModel{{ID: "fit", ModelRef: "linear/v1", Inputs: map[string]string{"x": "x"}, Outputs: map[string]string{"y": "y"}}}}},
		ExternalInputs: map[string][]process.PortRef{"x": {{Stage: "stage", Port: "x"}}},
	}
	plan, err := process.Compile(spec, reference.Catalog())
	if err != nil {
		t.Fatal(err)
	}
	ids := []string{"a", "b", "c", "d", "e"}
	err = store.update(func(s *state) error {
		s.Projects[projectID] = Project{ID: projectID, Members: map[string]application.Role{
			"owner": application.RoleOwner, creator: application.RoleCreator, "consumer1": application.RoleConsumer, "consumer2": application.RoleConsumer,
		}}
		s.Twins["twin"] = Twin{ID: "twin", ProjectID: projectID, Name: "Example", Revision: 1, Spec: spec}
		s.Datasets["observations"] = Dataset{ID: "observations", ProjectID: projectID, Name: "Data", Tables: data.Dataset{
			"observations": {IDs: ids, Columns: []data.Column{
				{Name: "x", Values: []float64{0, 1, 2, 3, 4}}, {Name: "y", Values: []float64{0.3, 2, 4.2, 5.8, 8.3}},
			}},
		}}
		s.Jobs["train"] = Job{
			ID: "train", TwinID: "twin", ProjectID: projectID, UserID: creator, Kind: "train", Status: queued, Revision: 1,
			Plan: plan, Total: replicates + 1, Train: &TrainInput{
				DatasetID: "observations", ExternalInputs: map[string]data.ColumnRef{"x": {Table: "observations", Column: "x"}},
				Mappings: []Mapping{{Binding: model.Binding{Stage: "stage", Model: "fit"}, BatchIDs: ids, Connection: "reference",
					Responses: map[string]data.ColumnRef{"y": {Table: "observations", Column: "y"}}}},
				Replicates: replicates, RootSeed: 7,
			},
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func openTestStore(t *testing.T, path string) *Store {
	t.Helper()
	store, err := OpenStore(path)
	if err != nil {
		t.Fatal(err)
	}
	return store
}

type recordingBackend struct {
	reference.Provider
	mu       sync.Mutex
	afterFit func()
	deny     bool
	last     model.FitHandle
}

func (b *recordingBackend) Fit(ctx context.Context, c model.Caller, req model.FitRequest) (model.FitHandle, error) {
	b.mu.Lock()
	deny, afterFit := b.deny, b.afterFit
	b.mu.Unlock()
	if deny {
		return model.FitHandle{}, remote.ErrReauthorization
	}
	handle, err := b.Provider.Fit(ctx, c, req)
	b.mu.Lock()
	b.last = handle
	b.mu.Unlock()
	if afterFit != nil {
		afterFit()
	}
	return handle, err
}

// stubEngine lets workbench lifecycle, RBAC, checkpoint, and API tests run in
// public builds where no proprietary execution engine is registered.
type stubEngine struct{}

func (stubEngine) ReviewTraining(context.Context, process.CompiledPlan, execution.TrainingRequest, execution.Operations) ([]execution.EdgeAlignment, error) {
	return nil, nil
}

func (stubEngine) Train(ctx context.Context, plan process.CompiledPlan, req execution.TrainingRequest, opts execution.TrainOptions) (execution.Manifest, error) {
	manifest := execution.Manifest{
		Version: "v1", RunID: req.RunID, DatasetID: req.DatasetID, Plan: plan,
		RootSeed: req.RootSeed, SeedVersion: "sha256/v1", ReplicateCount: req.Replicates,
	}
	fitOnce := func(rep int) ([]execution.BindingFit, error) {
		var fits []execution.BindingFit
		for _, step := range plan.Steps {
			if step.Stage == nil {
				continue
			}
			for _, m := range step.Stage.Models {
				key := model.Binding{Stage: step.Stage.ID, Model: m.ID}
				tb := req.Bindings[key]
				inCols := make([]data.Column, 0, len(m.Arguments))
				for _, arg := range m.Arguments {
					col, err := req.Dataset.Select(req.ExternalInputs[arg.Source.ExternalInput], tb.BatchIDs)
					if err != nil {
						return nil, err
					}
					col.Name = arg.Name
					inCols = append(inCols, col)
				}
				obsCols := make([]data.Column, 0, len(m.Results))
				for _, res := range m.Results {
					col, err := req.Dataset.Select(tb.Responses[res.Port.Port], tb.BatchIDs)
					if err != nil {
						return nil, err
					}
					col.Name = res.Name
					obsCols = append(obsCols, col)
				}
				handle, err := opts.Provider.Fit(ctx, model.FitRequest{
					Recipe:       model.Recipe{ConnectionID: req.Connections[key], Reference: m.Reference, Version: m.Version},
					Inputs:       data.Batch{IDs: tb.BatchIDs, Columns: inCols},
					Observations: data.Batch{IDs: tb.BatchIDs, Columns: obsCols},
					Seed:         req.RootSeed + uint64(rep),
					RequestID:    fmt.Sprintf("stub:%s:%s:%s:%d", req.RunID, key.Stage, key.Model, rep),
				})
				if err != nil {
					return nil, err
				}
				fits = append(fits, execution.BindingFit{Binding: key, Handle: handle})
				if rep == 0 {
					manifest.Cohorts = append(manifest.Cohorts, execution.BindingCohort{Binding: key, BatchIDs: tb.BatchIDs})
				}
			}
		}
		return fits, nil
	}
	var err error
	if manifest.Initial, err = fitOnce(0); err != nil {
		return execution.Manifest{}, err
	}
	for rep := 1; rep <= req.Replicates; rep++ {
		fits, err := fitOnce(rep)
		if err != nil {
			return execution.Manifest{}, err
		}
		manifest.Bootstrap = append(manifest.Bootstrap, execution.BootstrapFit{Replicate: rep, Fits: fits})
	}
	return manifest, nil
}

func (stubEngine) PredictInterval(ctx context.Context, manifest execution.Manifest, inputs data.Batch, targets []process.PortRef, opts execution.IntervalOptions) (execution.IntervalPrediction, error) {
	point, err := manifest.Predict(ctx, execution.Executor{Provider: opts.Provider, Operations: opts.Operations}, inputs, targets)
	if err != nil {
		return execution.IntervalPrediction{}, err
	}
	bounds := make([]execution.Bounds, len(point.Outputs))
	for i, out := range point.Outputs {
		bounds[i] = execution.Bounds{Lower: out.Values, Upper: out.Values}
	}
	return execution.IntervalPrediction{
		Prediction: point, Method: "stub-interval/v1", Level: opts.Level, Replicates: manifest.ReplicateCount, Bounds: bounds,
	}, nil
}

func testEngine() execution.Engine {
	if execution.HasDefaultEngine() {
		return nil
	}
	return stubEngine{}
}

func nextJob(t *testing.T, r Runner, ctx context.Context) {
	t.Helper()
	if r.Engine == nil {
		r.Engine = testEngine()
	}
	job, err := r.Repo.ClaimJob(t.Context(), r.workerID(), r.leaseTTL())
	if err != nil {
		t.Fatal(err)
	}
	r.run(ctx, job)
}

func TestRecoveryAfterFitBeforeCheckpoint(t *testing.T) {
	dir := t.TempDir()
	stateDir := filepath.Join(dir, "state")
	store := openTestStore(t, stateDir)
	jobFixture(t, store, 0)
	ctx, cancel := context.WithCancel(t.Context())
	backend := &recordingBackend{Provider: reference.Provider{Directory: filepath.Join(dir, "fits")}, afterFit: cancel}
	nextJob(t, Runner{Repo: store, Transport: backend}, ctx)
	first := backend.last
	store.view(func(s state) {
		job := s.Jobs["train"]
		if job.Status != running || len(job.Fits) != 0 || first.ID == "" {
			t.Fatalf("fixture did not stop between provider fit and checkpoint: %+v", job)
		}
	})
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store = openTestStore(t, stateDir)
	defer store.Close()
	backend.afterFit = nil
	nextJob(t, Runner{Repo: store, Transport: backend}, t.Context())
	store.view(func(s state) {
		if job := s.Jobs["train"]; job.Status != success || job.Attempt != 2 || len(s.Versions) != 1 {
			t.Fatalf("job was not recovered exactly once: %+v", job)
		}
	})
	ver, err := store.LoadVersion(t.Context(), projectID, "train")
	if err != nil {
		t.Fatal(err)
	}
	if got := ver.Manifest.Initial[0].Handle; got != first {
		t.Fatalf("provider returned a new handle: %+v", got)
	}
	files, err := os.ReadDir(backend.Directory)
	if err != nil || len(files) != 1 {
		t.Fatalf("expected one provider artifact, got %v, %v", files, err)
	}
}

func TestReauthorizeAndEnforceConsumerOwnership(t *testing.T) {
	store := openTestStore(t, t.TempDir())
	defer store.Close()
	jobFixture(t, store, 2)
	backend := &recordingBackend{Provider: reference.NewMemoryProvider(), deny: true}
	runner := Runner{Repo: store, Transport: backend}
	nextJob(t, runner, t.Context())
	store.view(func(s state) {
		if s.Jobs["train"].Status != waiting {
			t.Fatal("job did not pause for authorization")
		}
	})
	api := API{
		Repo: store, Catalog: reference.Catalog(),
		Connections: map[string]bool{"reference": true},
		Identify:    func(r *http.Request) (string, error) { return r.Header.Get("Test-Identity"), nil },
	}.Handler()
	request := func(user, method, path, body string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, "/api/v1/projects/"+projectID+path, strings.NewReader(body))
		r.Header.Set("Test-Identity", user)
		w := httptest.NewRecorder()
		api.ServeHTTP(w, r)
		return w
	}
	if response := request(creator, "POST", "/jobs/train/reauthorize", ""); response.Code != 200 {
		t.Fatal(response.Body.String())
	}
	backend.deny = false
	nextJob(t, runner, t.Context())
	input := `{"VersionID":"train","Inputs":{"IDs":["new"],"Columns":[{"Name":"x","Values":[2]}]},"Targets":[{"stage":"stage","port":"y"}],"Level":0.9,"Seed":9}`
	response := request("consumer1", "POST", "/twins/twin/predict", input)
	if response.Code != 202 {
		t.Fatalf("consumer prediction: %d %s", response.Code, response.Body)
	}
	var job JobView
	if err := json.Unmarshal(response.Body.Bytes(), &job); err != nil {
		t.Fatal(err)
	}
	nextJob(t, runner, t.Context())
	got := request("consumer1", "GET", "/jobs/"+job.ID, "")
	if got.Code != 200 {
		t.Fatalf("run owner cannot see result: %d %s", got.Code, got.Body)
	}
	var detail JobView
	if err := json.Unmarshal(got.Body.Bytes(), &detail); err != nil {
		t.Fatal(err)
	}
	if detail.Result == nil || detail.Result.Method == "" || len(detail.Result.Bounds) != 1 {
		t.Fatalf("unexpected interval prediction detail: %+v", detail.Result)
	}
	if got := request("consumer2", "GET", "/jobs/"+job.ID, ""); got.Code != 404 {
		t.Fatalf("another consumer can read the run: %d", got.Code)
	}
	if got := request("consumer2", "GET", "", ""); got.Code != 200 || strings.Contains(got.Body.String(), job.ID) {
		t.Fatalf("list leaked another consumer's run: %d %s", got.Code, got.Body)
	}
	if got := request("consumer2", "POST", "/jobs/"+job.ID+"/cancel", ""); got.Code != 404 {
		t.Fatalf("another consumer can cancel the run: %d", got.Code)
	}
	if got := request("consumer1", "POST", "/twins/twin/train", "{}"); got.Code != 403 {
		t.Fatalf("consumer can submit training: %d", got.Code)
	}
}

func TestReplayWithDifferentReplicateWorkers(t *testing.T) {
	if !execution.HasDefaultEngine() {
		t.Skip("execution engine not installed; skipping replicate worker replay test")
	}
	results := make([]Version, 0, 2)
	for _, workers := range []int{1, 3} {
		store := openTestStore(t, t.TempDir())
		jobFixture(t, store, 7)
		nextJob(t, Runner{Repo: store, Transport: reference.NewMemoryProvider(), ReplicateWorkers: workers}, t.Context())
		store.view(func(s state) {
			if s.Jobs["train"].Status != success {
				t.Fatalf("training with %d workers failed: %+v", workers, s.Jobs["train"])
			}
		})
		ver, err := store.LoadVersion(t.Context(), projectID, "train")
		if err != nil {
			t.Fatal(err)
		}
		results = append(results, ver)
		store.Close()
	}
	if !reflect.DeepEqual(results[0], results[1]) {
		t.Fatal("different worker counts changed the saved twin")
	}
}

func TestRevokedJobCannotDispatchOrPublish(t *testing.T) {
	store := openTestStore(t, t.TempDir())
	defer store.Close()
	jobFixture(t, store, 0)
	runner := Runner{Repo: store, Transport: reference.NewMemoryProvider()}
	job, err := runner.Repo.ClaimJob(t.Context(), runner.workerID(), runner.leaseTTL())
	if err != nil {
		t.Fatal(err)
	}
	if err := store.update(func(s *state) error {
		delete(s.Projects[projectID].Members, creator)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := runner.Repo.RenewJob(t.Context(), job, runner.workerID(), runner.leaseTTL()); !errors.Is(err, application.ErrForbidden) {
		t.Fatalf("revoked access: %v", err)
	}
	runner.run(t.Context(), job)
	store.view(func(s state) {
		if s.Jobs["train"].Status != failed || len(s.Versions) != 0 {
			t.Fatal("revoked job published")
		}
	})
}

func TestAPIValidationAndOrdering(t *testing.T) {
	store := openTestStore(t, t.TempDir())
	defer store.Close()
	jobFixture(t, store, 2)
	runner := Runner{Repo: store, Transport: reference.NewMemoryProvider()}
	nextJob(t, runner, t.Context())

	api := API{
		Repo: store, Catalog: reference.Catalog(),
		Connections: map[string]bool{"reference": true},
		Identify:    func(r *http.Request) (string, error) { return r.Header.Get("Test-Identity"), nil },
	}.Handler()
	request := func(user, method, path, body string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, "/api/v1/projects/"+projectID+path, strings.NewReader(body))
		r.Header.Set("Test-Identity", user)
		w := httptest.NewRecorder()
		api.ServeHTTP(w, r)
		return w
	}

	if got := request(creator, "POST", "/twins", `{"Name":"   ","Spec":{"version":"v1","stages":[{"id":"draft"}]}}`); got.Code != 400 {
		t.Fatalf("whitespace twin name accepted: %d %s", got.Code, got.Body)
	}
	if got := request(creator, "POST", "/datasets", `{"Name":"  ","Tables":{"t":{"IDs":["a"],"Columns":[{"Name":"x","Values":[1]}]}}}`); got.Code != 400 {
		t.Fatalf("whitespace dataset name accepted: %d %s", got.Code, got.Body)
	}
	if got := request("consumer1", "POST", "/twins/twin/predict", `{"VersionID":"train","Inputs":{"IDs":["new"],"Columns":[{"Name":"x","Values":[2]}]},"Targets":[{"stage":"stage","port":"missing"}],"Level":0,"Seed":1}`); got.Code != 400 {
		t.Fatalf("unknown target accepted: %d %s", got.Code, got.Body)
	}
	if got := request("consumer1", "POST", "/twins/twin/predict", `{"VersionID":"train","Inputs":{"IDs":["new"],"Columns":[{"Name":"wrong","Values":[2]}]},"Targets":[{"stage":"stage","port":"y"}],"Level":0,"Seed":1}`); got.Code != 400 {
		t.Fatalf("missing external input accepted: %d %s", got.Code, got.Body)
	}

	valid := `{"VersionID":"train","Inputs":{"IDs":["new"],"Columns":[{"Name":"x","Values":[2]}]},"Targets":[{"stage":"stage","port":"y"}],"Level":0,"Seed":1}`
	var first, second JobView
	for _, dst := range []*JobView{&first, &second} {
		resp := request("consumer1", "POST", "/twins/twin/predict", valid)
		if resp.Code != 202 {
			t.Fatalf("predict enqueue failed: %d %s", resp.Code, resp.Body)
		}
		if err := json.Unmarshal(resp.Body.Bytes(), dst); err != nil {
			t.Fatal(err)
		}
	}
	resp := request("consumer1", "GET", "", "")
	if resp.Code != 200 {
		t.Fatalf("project view failed: %d %s", resp.Code, resp.Body)
	}
	var view ProjectView
	if err := json.Unmarshal(resp.Body.Bytes(), &view); err != nil {
		t.Fatal(err)
	}
	if len(view.Jobs) != 2 || view.Jobs[0].ID != second.ID || view.Jobs[1].ID != first.ID {
		t.Fatalf("jobs not ordered newest-first: %+v", view.Jobs)
	}
}

func TestOpenStoreHandlesNullMapsWithoutRewritingCleanState(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")
	if err := os.WriteFile(path, []byte(`{"Sequence":0,"Projects":null,"Twins":null,"Datasets":null,"Versions":null,"Jobs":null}`), 0600); err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	store := openTestStore(t, dir)
	defer store.Close()
	after, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if !after.ModTime().Equal(before.ModTime()) || after.Size() != before.Size() {
		t.Fatalf("clean OpenStore unexpectedly rewrote state.json")
	}
	if err := store.Bootstrap("local", "owner"); err != nil {
		t.Fatalf("Bootstrap failed after null maps: %v", err)
	}
}

func TestCheckpointReplayAndCleanupAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	stateDir := filepath.Join(dir, "state")
	store := openTestStore(t, stateDir)
	jobFixture(t, store, 2)

	var calls int
	ctx, cancel := context.WithCancel(t.Context())
	backend := &recordingBackend{Provider: reference.Provider{Directory: filepath.Join(dir, "fits")}}
	backend.afterFit = func() {
		calls++
		if calls == 2 {
			cancel()
		}
	}
	nextJob(t, Runner{Repo: store, Transport: backend, ReplicateWorkers: 1}, ctx)
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	store = openTestStore(t, stateDir)
	defer store.Close()
	store.view(func(s state) {
		if got := len(s.Jobs["train"].Fits); got != 1 {
			t.Fatalf("expected 1 replayed fit checkpoint, got %d", got)
		}
	})
	backend.afterFit = nil
	nextJob(t, Runner{Repo: store, Transport: backend, ReplicateWorkers: 2}, t.Context())
	store.view(func(s state) {
		if s.Jobs["train"].Status != success {
			t.Fatalf("expected recovered training success, got %+v", s.Jobs["train"])
		}
	})
	if _, err := os.Stat(store.checkpointPath("train")); !os.IsNotExist(err) {
		t.Fatalf("expected checkpoint file cleanup after success, got %v", err)
	}
}

func TestDeleteTwinAuthorizationConflictAndCleanup(t *testing.T) {
	store := openTestStore(t, t.TempDir())
	defer store.Close()
	jobFixture(t, store, 2)

	api := API{
		Repo: store, Catalog: reference.Catalog(),
		Connections: map[string]bool{"reference": true},
		Identify:    func(r *http.Request) (string, error) { return r.Header.Get("Test-Identity"), nil },
	}.Handler()
	request := func(user, method, path string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, "/api/v1/projects/"+projectID+path, nil)
		r.Header.Set("Test-Identity", user)
		w := httptest.NewRecorder()
		api.ServeHTTP(w, r)
		return w
	}

	if got := request("consumer1", "DELETE", "/twins/twin"); got.Code != 403 {
		t.Fatalf("consumer should not delete twin: %d %s", got.Code, got.Body)
	}
	// Active queued training job blocks deletion with 409.
	if got := request(creator, "DELETE", "/twins/twin"); got.Code != 409 {
		t.Fatalf("expected 409 with active job, got %d %s", got.Code, got.Body)
	}

	nextJob(t, Runner{Repo: store, Transport: reference.NewMemoryProvider()}, t.Context())
	if got := request(creator, "DELETE", "/twins/twin"); got.Code != 204 {
		t.Fatalf("expected 204 on delete, got %d %s", got.Code, got.Body)
	}
	if got := request(creator, "DELETE", "/twins/twin"); got.Code != 404 {
		t.Fatalf("expected 404 on second delete, got %d %s", got.Code, got.Body)
	}
	store.view(func(s state) {
		if len(s.Twins) != 0 || len(s.Versions) != 0 || len(s.Jobs) != 0 {
			t.Fatalf("twin cascade cleanup incomplete: twins=%d versions=%d jobs=%d", len(s.Twins), len(s.Versions), len(s.Jobs))
		}
		if len(s.Datasets) != 1 {
			t.Fatalf("project datasets should remain intact, got %d", len(s.Datasets))
		}
	})
}

func TestDeleteDatasetAuthorizationConflictAndCleanup(t *testing.T) {
	store := openTestStore(t, t.TempDir())
	defer store.Close()
	jobFixture(t, store, 2)

	api := API{
		Repo: store, Catalog: reference.Catalog(),
		Connections: map[string]bool{"reference": true},
		Identify:    func(r *http.Request) (string, error) { return r.Header.Get("Test-Identity"), nil },
	}.Handler()
	request := func(user, method, path string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, "/api/v1/projects/"+projectID+path, nil)
		r.Header.Set("Test-Identity", user)
		w := httptest.NewRecorder()
		api.ServeHTTP(w, r)
		return w
	}

	if got := request("consumer1", "DELETE", "/datasets/observations"); got.Code != 403 {
		t.Fatalf("consumer should not delete dataset: %d %s", got.Code, got.Body)
	}
	if got := request(creator, "DELETE", "/datasets/observations"); got.Code != 409 {
		t.Fatalf("expected 409 while queued training job uses dataset, got %d %s", got.Code, got.Body)
	}

	nextJob(t, Runner{Repo: store, Transport: reference.NewMemoryProvider()}, t.Context())
	if got := request(creator, "DELETE", "/datasets/observations"); got.Code != 409 {
		t.Fatalf("expected 409 while trained version references dataset, got %d %s", got.Code, got.Body)
	}

	if got := request(creator, "DELETE", "/twins/twin"); got.Code != 204 {
		t.Fatalf("expected 204 deleting twin, got %d %s", got.Code, got.Body)
	}
	if got := request(creator, "DELETE", "/datasets/observations"); got.Code != 204 {
		t.Fatalf("expected 204 deleting unreferenced dataset, got %d %s", got.Code, got.Body)
	}
	if got := request(creator, "DELETE", "/datasets/observations"); got.Code != 404 {
		t.Fatalf("expected 404 on second delete, got %d %s", got.Code, got.Body)
	}

	// A dataset referenced only by a failed training job can be deleted, and retrying that job then returns 409.
	if err := store.update(func(s *state) error {
		s.Datasets["bad"] = Dataset{ID: "bad", ProjectID: projectID, Name: "Bad", Tables: data.Dataset{
			"t": {IDs: []string{"a"}, Columns: []data.Column{{Name: "x", Values: []float64{1}}}},
		}}
		s.Jobs["failed-train"] = Job{
			ID: "failed-train", ProjectID: projectID, TwinID: "twin", UserID: creator, Kind: "train",
			Status: failed, Phase: "failed", Train: &TrainInput{DatasetID: "bad"},
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if got := request(creator, "DELETE", "/datasets/bad"); got.Code != 204 {
		t.Fatalf("expected 204 deleting dataset used only by failed job, got %d %s", got.Code, got.Body)
	}
	if got := request(creator, "POST", "/jobs/failed-train/retry"); got.Code != 409 {
		t.Fatalf("expected 409 retrying failed job after dataset deletion, got %d %s", got.Code, got.Body)
	}
}

func TestDatasetSummaryAndDetailEndpoint(t *testing.T) {
	store := openTestStore(t, t.TempDir())
	defer store.Close()
	jobFixture(t, store, 1)

	api := API{
		Repo: store, Catalog: reference.Catalog(),
		Connections: map[string]bool{"reference": true},
		Identify:    func(r *http.Request) (string, error) { return r.Header.Get("Test-Identity"), nil },
	}.Handler()
	request := func(user, path string) *httptest.ResponseRecorder {
		r := httptest.NewRequest("GET", "/api/v1/projects/"+projectID+path, nil)
		r.Header.Set("Test-Identity", user)
		w := httptest.NewRecorder()
		api.ServeHTTP(w, r)
		return w
	}

	// Project view returns lightweight dataset summaries without numeric table values.
	proj := request(creator, "")
	if proj.Code != 200 {
		t.Fatalf("project view failed: %d %s", proj.Code, proj.Body)
	}
	if strings.Contains(proj.Body.String(), `"Values"`) || strings.Contains(proj.Body.String(), `"Tables"`) {
		t.Fatalf("project view should not embed raw dataset tables: %s", proj.Body)
	}
	var view ProjectView
	if err := json.Unmarshal(proj.Body.Bytes(), &view); err != nil {
		t.Fatal(err)
	}
	if len(view.Datasets) != 1 || view.Datasets[0].ID != "observations" || !reflect.DeepEqual(view.Datasets[0].TableNames, []string{"observations"}) {
		t.Fatalf("unexpected dataset summaries: %+v", view.Datasets)
	}

	// Detail endpoint returns full dataset tables for Creator, 403 for Consumer, 404 for unknown ID.
	detail := request(creator, "/datasets/observations")
	if detail.Code != 200 {
		t.Fatalf("dataset detail failed: %d %s", detail.Code, detail.Body)
	}
	var ds Dataset
	if err := json.Unmarshal(detail.Body.Bytes(), &ds); err != nil {
		t.Fatal(err)
	}
	if ds.ID != "observations" || len(ds.Tables["observations"].Columns) != 2 {
		t.Fatalf("unexpected dataset detail: %+v", ds)
	}
	if got := request("consumer1", "/datasets/observations"); got.Code != 403 {
		t.Fatalf("consumer should not read dataset detail: %d %s", got.Code, got.Body)
	}
	if got := request(creator, "/datasets/missing"); got.Code != 404 {
		t.Fatalf("expected 404 for unknown dataset: %d %s", got.Code, got.Body)
	}

	// Catalog endpoint requires authentication and returns available models and operations.
	unauthReq := httptest.NewRequest("GET", "/api/v1/catalog", nil)
	unauthW := httptest.NewRecorder()
	api.ServeHTTP(unauthW, unauthReq)
	if unauthW.Code != 401 {
		t.Fatalf("expected 401 for unauthenticated catalog request, got %d", unauthW.Code)
	}
	catReq := httptest.NewRequest("GET", "/api/v1/catalog", nil)
	catReq.Header.Set("Test-Identity", "consumer1")
	catW := httptest.NewRecorder()
	api.ServeHTTP(catW, catReq)
	if catW.Code != 200 {
		t.Fatalf("catalog request failed: %d %s", catW.Code, catW.Body)
	}
	var cat process.CatalogSnapshot
	if err := json.Unmarshal(catW.Body.Bytes(), &cat); err != nil {
		t.Fatal(err)
	}
	if _, ok := cat.Models["linear/v1"]; !ok {
		t.Fatalf("catalog missing linear/v1: %+v", cat.Models)
	}
	if _, ok := cat.Operations["sum/v1"]; !ok {
		t.Fatalf("catalog missing sum/v1: %+v", cat.Operations)
	}
}

func TestUnavailableEngineReturns501(t *testing.T) {
	prev := execution.DefaultEngine()
	had := execution.HasDefaultEngine()
	execution.RegisterDefaultEngine(nil)
	defer func() {
		if had {
			execution.RegisterDefaultEngine(prev)
		}
	}()

	store := openTestStore(t, t.TempDir())
	defer store.Close()
	jobFixture(t, store, 2)
	api := API{
		Repo: store, Catalog: reference.Catalog(),
		Connections: map[string]bool{"reference": true},
		Identify:    func(r *http.Request) (string, error) { return r.Header.Get("Test-Identity"), nil },
	}.Handler()
	body := `{"DatasetID":"observations","ExternalInputs":{"x":{"Table":"observations","Column":"x"}},"Mappings":[{"Binding":{"Stage":"stage","Model":"fit"},"BatchIDs":["a","b","c","d","e"],"Responses":{"y":{"Table":"observations","Column":"y"}},"Connection":"reference"}],"Replicates":2,"RootSeed":7}`
	r := httptest.NewRequest("POST", "/api/v1/projects/"+projectID+"/twins/twin/training-preview", strings.NewReader(body))
	r.Header.Set("Test-Identity", creator)
	w := httptest.NewRecorder()
	api.ServeHTTP(w, r)
	if w.Code != http.StatusNotImplemented {
		t.Fatalf("expected 501 when no engine is registered, got %d %s", w.Code, w.Body)
	}
}
