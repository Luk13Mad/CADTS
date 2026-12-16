package workbench

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Luk13Mad/cadts/internal/application"
	"github.com/Luk13Mad/cadts/internal/data"
	"github.com/Luk13Mad/cadts/internal/model"
	"github.com/Luk13Mad/cadts/internal/process"
	"github.com/Luk13Mad/cadts/internal/reference"
)

func copyTree(t *testing.T, src, dst string) {
	t.Helper()
	err := filepath.Walk(src, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if info.IsDir() {
			return os.MkdirAll(target, 0700)
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(target, raw, 0600)
	})
	if err != nil {
		t.Fatalf("copy %s -> %s: %v", src, dst, err)
	}
}

func TestBackupRestoreDrillAndReplay(t *testing.T) {
	root := t.TempDir()
	stateA := filepath.Join(root, "primary", "state")
	fitsA := filepath.Join(root, "primary", "fits")

	storeA := openTestStore(t, stateA)
	jobFixture(t, storeA, 2)
	providerA := reference.Provider{Directory: fitsA}
	runnerA := Runner{Repo: storeA, Transport: providerA, Engine: testEngine(), WorkerID: "primary-worker"}
	nextJob(t, runnerA, t.Context())

	apiA := API{
		Repo:        storeA,
		Catalog:     reference.Catalog(),
		Connections: map[string]bool{"reference": true},
		Engine:      testEngine(),
		Identify:    func(*http.Request) (string, error) { return creator, nil },
	}.Handler()
	predReq := PredictInput{
		VersionID: "train",
		Inputs:    data.Batch{IDs: []string{"sc-1"}, Columns: []data.Column{{Name: "x", Values: []float64{2.5}}}},
		Targets:   []process.PortRef{{Stage: "stage", Port: "y"}},
		Level:     0.9,
		Seed:      17,
	}
	code, jRaw := apiDoJSON(t, apiA, http.MethodPost, "/api/v1/projects/"+projectID+"/twins/twin/predict", predReq)
	if code != http.StatusAccepted {
		t.Fatalf("primary predict status=%d body=%s", code, jRaw)
	}
	var primaryJob JobView
	_ = json.Unmarshal(jRaw, &primaryJob)
	nextJob(t, runnerA, t.Context())
	_, jDoneRaw := apiDoJSON(t, apiA, http.MethodGet, "/api/v1/projects/"+projectID+"/jobs/"+primaryJob.ID, nil)
	_ = json.Unmarshal(jDoneRaw, &primaryJob)
	if primaryJob.Status != StatusSuccess || primaryJob.Result == nil {
		t.Fatalf("primary predict did not succeed: %+v", primaryJob)
	}
	_ = storeA.Close()

	// Snapshot persisted workbench state + fit artifacts into fresh restore location.
	stateB := filepath.Join(root, "restored", "state")
	fitsB := filepath.Join(root, "restored", "fits")
	copyTree(t, stateA, stateB)
	copyTree(t, fitsA, fitsB)

	storeB := openTestStore(t, stateB)
	defer storeB.Close()
	providerB := reference.Provider{Directory: fitsB}
	runnerB := Runner{Repo: storeB, Transport: providerB, Engine: testEngine(), WorkerID: "restored-worker"}
	apiB := API{
		Repo:        storeB,
		Catalog:     reference.Catalog(),
		Connections: map[string]bool{"reference": true},
		Engine:      testEngine(),
		Identify:    func(*http.Request) (string, error) { return "consumer1", nil },
	}.Handler()

	// Verify restored twin/version still serves identical replay under a Consumer role.
	code, rRaw := apiDoJSON(t, apiB, http.MethodPost, "/api/v1/projects/"+projectID+"/twins/twin/predict", predReq)
	if code != http.StatusAccepted {
		t.Fatalf("restored replay status=%d body=%s", code, rRaw)
	}
	var restoredJob JobView
	_ = json.Unmarshal(rRaw, &restoredJob)
	nextJob(t, runnerB, t.Context())
	_, rDoneRaw := apiDoJSON(t, apiB, http.MethodGet, "/api/v1/projects/"+projectID+"/jobs/"+restoredJob.ID, nil)
	_ = json.Unmarshal(rDoneRaw, &restoredJob)
	if restoredJob.Status != StatusSuccess || restoredJob.Result == nil {
		t.Fatalf("restored predict failed: %+v", restoredJob)
	}
	if restoredJob.Result.Outputs[0].Values[0] != primaryJob.Result.Outputs[0].Values[0] {
		t.Fatalf("restored prediction drifted: got %v, want %v",
			restoredJob.Result.Outputs[0].Values[0], primaryJob.Result.Outputs[0].Values[0])
	}
}

func TestMultiInstanceMidFitCrashAndTakeover(t *testing.T) {
	dir := t.TempDir()
	store := openTestStore(t, filepath.Join(dir, "state"))
	defer store.Close()
	if err := store.Bootstrap("local", "local-owner"); err != nil {
		t.Fatal(err)
	}
	sharedArtifacts := reference.NewMemoryArtifactStore()
	sharedProvider := reference.Provider{Store: sharedArtifacts}

	// Two independent API replicas sharing the repository.
	newAPI := func() http.Handler {
		return API{
			Repo:        store,
			Catalog:     reference.Catalog(),
			Connections: map[string]bool{"reference": true},
			Engine:      testEngine(),
			Identify:    func(*http.Request) (string, error) { return "local-owner", nil },
		}.Handler()
	}
	api1 := newAPI()
	api2 := newAPI()

	spec := process.DAGSpec{
		Version: "v1",
		Stages: []process.DAGStage{{ID: "stage", Inputs: []string{"x"}, Outputs: []string{"y"},
			Models: []process.StageModel{{ID: "fit", ModelRef: "linear/v1", Inputs: map[string]string{"x": "x"}, Outputs: map[string]string{"y": "y"}}}}},
		ExternalInputs: map[string][]process.PortRef{"x": {{Stage: "stage", Port: "x"}}},
	}
	code, twinRaw := apiDoJSON(t, api1, http.MethodPost, "/api/v1/projects/local/twins", map[string]any{"Name": "HA Twin", "Spec": spec})
	if code != http.StatusCreated && code != http.StatusOK {
		t.Fatalf("save twin on api1: status=%d body=%s", code, twinRaw)
	}
	var twin Twin
	_ = json.Unmarshal(twinRaw, &twin)

	ids := []string{"b1", "b2", "b3", "b4"}
	code, dsRaw := apiDoJSON(t, api1, http.MethodPost, "/api/v1/projects/local/datasets", map[string]any{
		"Name": "HA Dataset",
		"Tables": data.Dataset{"obs": {
			IDs:     ids,
			Columns: []data.Column{{Name: "x", Values: []float64{1, 2, 3, 4}}, {Name: "y", Values: []float64{2.2, 4.1, 6.0, 7.9}}},
		}},
	})
	if code != http.StatusCreated {
		t.Fatalf("save dataset on api1: status=%d body=%s", code, dsRaw)
	}
	var ds DatasetSummary
	_ = json.Unmarshal(dsRaw, &ds)

	// Enqueue training job via API-1.
	code, trainRaw := apiDoJSON(t, api1, http.MethodPost, "/api/v1/projects/local/twins/"+twin.ID+"/train", TrainInput{
		DatasetID:      ds.ID,
		ExternalInputs: map[string]data.ColumnRef{"x": {Table: "obs", Column: "x"}},
		Mappings: []Mapping{{
			Binding: model.Binding{Stage: "stage", Model: "fit"}, BatchIDs: ids, Connection: "reference",
			Responses: map[string]data.ColumnRef{"y": {Table: "obs", Column: "y"}},
		}},
		RootSeed:   5,
		Replicates: 0,
	})
	if code != http.StatusAccepted {
		t.Fatalf("queue train on api1: status=%d body=%s", code, trainRaw)
	}
	var submitted JobView
	_ = json.Unmarshal(trainRaw, &submitted)

	// Worker-1 fits on the provider, then dies abruptly before checkpointing or publishing.
	ctx1, cancel1 := context.WithCancel(t.Context())
	defer cancel1()
	fitDone := make(chan struct{}, 1)
	var once sync.Once
	crashingBackend := &recordingBackend{
		Provider: sharedProvider,
		afterFit: func() {
			once.Do(func() {
				fitDone <- struct{}{}
				cancel1()
			})
		},
	}
	worker1 := Runner{
		Repo: store, Transport: crashingBackend, Engine: testEngine(),
		WorkerID: "worker-1", LeaseTTL: 80 * time.Millisecond, HeartbeatInterval: 15 * time.Millisecond, PollInterval: 10 * time.Millisecond,
	}
	stopW1 := worker1.Start(ctx1)

	select {
	case <-fitDone:
	case <-time.After(3 * time.Second):
		t.Fatal("worker-1 never reached Fit")
	}
	stopW1() // Lose Worker-1 + discard API-1 cleanly.
	api1 = nil

	// Wait past Worker-1's short lease so Worker-2 takes over the expired lease.
	time.Sleep(110 * time.Millisecond)

	ctx2, cancel2 := context.WithCancel(t.Context())
	defer cancel2()
	worker2 := Runner{
		Repo: store, Transport: sharedProvider, Engine: testEngine(),
		WorkerID: "worker-2", LeaseTTL: 2 * time.Second, HeartbeatInterval: 15 * time.Millisecond, PollInterval: 10 * time.Millisecond,
	}
	stopW2 := worker2.Start(ctx2)
	defer stopW2()

	// Poll API-2 until the recovered job completes and publishes exactly one version.
	deadline := time.Now().Add(5 * time.Second)
	var finalJob JobView
	for {
		_, body := apiDoJSON(t, api2, http.MethodGet, "/api/v1/projects/local/jobs/"+submitted.ID, nil)
		_ = json.Unmarshal(body, &finalJob)
		if finalJob.Status == StatusSuccess {
			break
		}
		if finalJob.Status == StatusFailed || time.Now().After(deadline) {
			t.Fatalf("worker-2 / api-2 did not recover job in time: %+v", finalJob)
		}
		time.Sleep(15 * time.Millisecond)
	}

	view, err := store.ProjectView(t.Context(), "local", "local-owner", ProjectQuery{})
	if err != nil {
		t.Fatal(err)
	}
	if len(view.Versions) != 1 || finalJob.VersionID != view.Versions[0].ID {
		t.Fatalf("expected exactly 1 published version matching %q, got %+v", finalJob.VersionID, view.Versions)
	}
	_ = application.RoleCreator
}
