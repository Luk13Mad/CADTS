package workbench

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Luk13Mad/cadts/internal/application"
	"github.com/Luk13Mad/cadts/internal/data"
	"github.com/Luk13Mad/cadts/internal/execution"
	"github.com/Luk13Mad/cadts/internal/model"
	"github.com/Luk13Mad/cadts/internal/process"
	"github.com/Luk13Mad/cadts/internal/reference"
	"github.com/Luk13Mad/cadts/internal/remote"
)

func TestTwoWorkersKillAfterProviderFitBeforeCheckpoint(t *testing.T) {
	dir := t.TempDir()
	store := openTestStore(t, filepath.Join(dir, "state"))
	defer store.Close()
	jobFixture(t, store, 0)

	base := reference.Provider{Directory: filepath.Join(dir, "fits")}
	fitStarted := make(chan struct{})
	var kills atomic.Int32
	ctx1, cancel1 := context.WithCancel(t.Context())
	backend := &recordingBackend{
		Provider: base,
		afterFit: func() {
			if kills.Add(1) == 1 {
				cancel1()
				close(fitStarted)
			}
		},
	}

	leaseTTL := 40 * time.Millisecond
	runner1 := Runner{Repo: store, Transport: backend, Engine: testEngine(), WorkerID: "worker-1", LeaseTTL: leaseTTL}
	job1, err := store.ClaimJob(t.Context(), "worker-1", leaseTTL)
	if err != nil {
		t.Fatal(err)
	}
	runner1.run(ctx1, job1)
	<-fitStarted
	firstHandle := backend.last
	if firstHandle.ID == "" {
		t.Fatal("expected provider to commit fit handle before worker-1 died")
	}
	store.view(func(s state) {
		if j := s.Jobs["train"]; j.Status != running || len(j.Fits) != 0 {
			t.Fatalf("expected running job with 0 committed checkpoints, got %+v", j)
		}
	})

	// Wait until worker-1's lease expires so worker-2 can reclaim attempt 2.
	time.Sleep(leaseTTL + 20*time.Millisecond)

	backend.afterFit = nil
	runner2 := Runner{Repo: store, Transport: backend, Engine: testEngine(), WorkerID: "worker-2", LeaseTTL: time.Minute}
	job2, err := store.ClaimJob(t.Context(), "worker-2", time.Minute)
	if err != nil {
		t.Fatalf("worker-2 failed to claim expired job: %v", err)
	}
	if job2.Attempt != 2 || job2.WorkerID != "worker-2" {
		t.Fatalf("unexpected reclaimed job metadata: %+v", job2)
	}
	runner2.run(t.Context(), job2)

	store.view(func(s state) {
		if j := s.Jobs["train"]; j.Status != success || len(s.Versions) != 1 {
			t.Fatalf("expected exactly one published version after recovery, job=%+v versions=%d", j, len(s.Versions))
		}
	})
	ver, err := store.LoadVersion(t.Context(), projectID, "train")
	if err != nil {
		t.Fatal(err)
	}
	if ver.Manifest.Initial[0].Handle != firstHandle {
		t.Fatalf("expected worker-2 to obtain identical handle %+v, got %+v", firstHandle, ver.Manifest.Initial[0].Handle)
	}
}

func TestTwoWorkersStaleRenewalAndLateCompletionRejected(t *testing.T) {
	store := openTestStore(t, t.TempDir())
	defer store.Close()
	jobFixture(t, store, 0)

	shortLease := 30 * time.Millisecond
	job1, err := store.ClaimJob(t.Context(), "worker-1", shortLease)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(shortLease + 20*time.Millisecond)

	// Worker-2 claims attempt 2 and publishes.
	job2, err := store.ClaimJob(t.Context(), "worker-2", time.Minute)
	if err != nil || job2.Attempt != 2 {
		t.Fatalf("worker-2 claim failed: %+v, err=%v", job2, err)
	}

	staleHandle := model.FitHandle{ConnectionID: "reference", ID: "stale-fit"}
	if err := store.RenewJob(t.Context(), job1, "worker-1", time.Minute); !errors.Is(err, ErrStaleJob) {
		t.Fatalf("expected ErrStaleJob on stale worker-1 renewal, got %v", err)
	}
	if err := store.RecordFitCheckpoint(t.Context(), job1, "req-stale", staleHandle, "fit"); !errors.Is(err, ErrStaleJob) {
		t.Fatalf("expected ErrStaleJob on stale checkpoint, got %v", err)
	}
	if err := store.CompleteJob(t.Context(), job1, JobOutcome{
		Version: &Version{ID: job1.ID, ProjectID: projectID, TwinID: job1.TwinID, Revision: job1.Revision, DatasetID: "observations"},
	}); !errors.Is(err, ErrStaleJob) {
		t.Fatalf("expected ErrStaleJob on stale completion, got %v", err)
	}

	// Worker-2 finishes cleanly.
	Runner{Repo: store, Transport: reference.NewMemoryProvider(), Engine: testEngine(), WorkerID: "worker-2"}.run(t.Context(), job2)
	store.view(func(s state) {
		if j := s.Jobs["train"]; j.Status != success || j.Attempt != 2 || len(s.Versions) != 1 {
			t.Fatalf("expected worker-2 publication intact, got job=%+v versions=%d", j, len(s.Versions))
		}
	})
}

func TestReplayAcrossWorkerAndConnectionCounts(t *testing.T) {
	type runConfig struct {
		workers   int
		repWorker int
		connLimit int
	}
	configs := []runConfig{
		{workers: 1, repWorker: 1, connLimit: 1},
		{workers: 2, repWorker: 3, connLimit: 2},
	}
	var manifests []execution.Manifest
	var preds []*execution.IntervalPrediction

	for _, cfg := range configs {
		store := openTestStore(t, t.TempDir())
		jobFixture(t, store, 6)

		runner := Runner{
			Repo:               store,
			Transport:          reference.NewMemoryProvider(),
			Engine:             testEngine(),
			Workers:            cfg.workers,
			ReplicateWorkers:   cfg.repWorker,
			PerConnectionLimit: cfg.connLimit,
		}
		nextJob(t, runner, t.Context())
		_, ver, err := store.GetPredictionInputs(t.Context(), projectID, creator, "twin", "train")
		if err != nil {
			t.Fatal(err)
		}
		manifests = append(manifests, ver.Manifest)

		predJob, err := store.CreatePredictJob(t.Context(), projectID, creator, "twin", ver, PredictInput{
			VersionID: ver.ID,
			Inputs:    data.Batch{IDs: []string{"s1", "s2"}, Columns: []data.Column{{Name: "x", Values: []float64{2.5, 4.5}}}},
			Targets:   []process.PortRef{{Stage: "stage", Port: "y"}},
			Level:     0.9,
			Seed:      77,
		}, SubmissionOptions{})
		if err != nil {
			t.Fatal(err)
		}
		nextJob(t, runner, t.Context())
		pv, err := store.GetJob(t.Context(), projectID, creator, predJob.ID)
		if err != nil || pv.Result == nil {
			t.Fatalf("prediction failed: %+v, err=%v", pv, err)
		}
		preds = append(preds, pv.Result)
		_ = store.Close()
	}

	if !reflect.DeepEqual(manifests[0], manifests[1]) {
		t.Fatalf("manifests differ across worker configs: %+v vs %+v", manifests[0], manifests[1])
	}
	if !reflect.DeepEqual(preds[0], preds[1]) {
		t.Fatalf("predictions differ across worker configs: %+v vs %+v", preds[0], preds[1])
	}
}

func TestHTTPIdempotencyKeyHandling(t *testing.T) {
	store := openTestStore(t, t.TempDir())
	defer store.Close()
	jobFixture(t, store, 0)
	nextJob(t, Runner{Repo: store, Transport: reference.NewMemoryProvider(), Engine: testEngine()}, t.Context())

	api := API{
		Repo: store, Catalog: reference.Catalog(),
		Connections: map[string]bool{"reference": true},
		Engine:      stubEngine{},
		Identify:    func(r *http.Request) (string, error) { return r.Header.Get("X-User"), nil },
	}.Handler()

	send := func(user, path, key, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest("POST", "/api/v1/projects/"+projectID+path, strings.NewReader(body))
		req.Header.Set("X-User", user)
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		w := httptest.NewRecorder()
		api.ServeHTTP(w, req)
		return w
	}

	trainPayload := `{"DatasetID":"observations","ExternalInputs":{"x":{"Table":"observations","Column":"x"}},"Mappings":[{"Binding":{"Stage":"stage","Model":"fit"},"BatchIDs":["a","b","c","d","e"],"Responses":{"y":{"Table":"observations","Column":"y"}},"Connection":"reference"}],"Replicates":0,"RootSeed":7}`
	r1 := send(creator, "/twins/twin/train", "req-train-1", trainPayload)
	r2 := send(creator, "/twins/twin/train", "req-train-1", trainPayload)
	if r1.Code != http.StatusAccepted || r2.Code != http.StatusAccepted {
		t.Fatalf("expected 202 for idempotent train, got %d and %d", r1.Code, r2.Code)
	}
	var j1, j2 JobView
	_ = json.Unmarshal(r1.Body.Bytes(), &j1)
	_ = json.Unmarshal(r2.Body.Bytes(), &j2)
	if j1.ID == "" || j1.ID != j2.ID {
		t.Fatalf("idempotent train returned different IDs: %s vs %s", j1.ID, j2.ID)
	}
	// Modified payload with same key conflicts.
	if got := send(creator, "/twins/twin/train", "req-train-1", strings.Replace(trainPayload, `"RootSeed":7`, `"RootSeed":9`, 1)); got.Code != http.StatusConflict {
		t.Fatalf("expected 409 Conflict on idempotency mismatch, got %d %s", got.Code, got.Body)
	}
	// Same key under a different user succeeds independently.
	if got := send("owner", "/twins/twin/train", "req-train-1", trainPayload); got.Code != http.StatusAccepted {
		t.Fatalf("expected 202 for different user sharing key, got %d %s", got.Code, got.Body)
	}
	// Too-long key returns 400.
	if got := send(creator, "/twins/twin/train", strings.Repeat("k", 257), trainPayload); got.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on oversized Idempotency-Key, got %d", got.Code)
	}
	// Prediction idempotency key.
	predPayload := `{"VersionID":"train","Inputs":{"IDs":["n1"],"Columns":[{"Name":"x","Values":[2]}]},"Targets":[{"stage":"stage","port":"y"}],"Level":0,"Seed":1}`
	p1 := send("consumer1", "/twins/twin/predict", "pred-k", predPayload)
	p2 := send("consumer1", "/twins/twin/predict", "pred-k", predPayload)
	var pj1, pj2 JobView
	_ = json.Unmarshal(p1.Body.Bytes(), &pj1)
	_ = json.Unmarshal(p2.Body.Bytes(), &pj2)
	if p1.Code != 202 || p2.Code != 202 || pj1.ID != pj2.ID {
		t.Fatalf("expected idempotent predict match, got %d/%d %s vs %s", p1.Code, p2.Code, pj1.ID, pj2.ID)
	}
	if got := send("consumer1", "/twins/twin/predict", "pred-k", strings.Replace(predPayload, `"Seed":1`, `"Seed":2`, 1)); got.Code != http.StatusConflict {
		t.Fatalf("expected 409 on predict idempotency mismatch, got %d", got.Code)
	}
}

type flakyBackend struct {
	reference.Provider
	mu       sync.Mutex
	fitCalls map[string]int
	onFit    func(ctx context.Context, req model.FitRequest) error
}

func (f *flakyBackend) Fit(ctx context.Context, c model.Caller, req model.FitRequest) (model.FitHandle, error) {
	f.mu.Lock()
	if f.fitCalls == nil {
		f.fitCalls = make(map[string]int)
	}
	f.fitCalls[req.RequestID]++
	f.mu.Unlock()
	if f.onFit != nil {
		if err := f.onFit(ctx, req); err != nil {
			return model.FitHandle{}, err
		}
	}
	return f.Provider.Fit(ctx, c, req)
}

func TestTransientRetryBackoffAndPermanentFailure(t *testing.T) {
	mem := newMemoryRepository()
	mem.Bootstrap(projectID, "owner")
	_ = mem.SetMember(t.Context(), projectID, "owner", creator, application.RoleCreator)
	spec := process.DAGSpec{
		Version: "v1",
		Stages: []process.DAGStage{{ID: "stage", Inputs: []string{"x"}, Outputs: []string{"y"},
			Models: []process.StageModel{{ID: "fit", ModelRef: "linear/v1", Inputs: map[string]string{"x": "x"}, Outputs: map[string]string{"y": "y"}}}}},
		ExternalInputs: map[string][]process.PortRef{"x": {{Stage: "stage", Port: "x"}}},
	}
	plan, _ := process.Compile(spec, reference.Catalog())
	tw, _ := mem.SaveTwin(t.Context(), projectID, creator, "", "RetryTwin", spec, 0)
	ids := []string{"a", "b", "c"}
	ds, _ := mem.SaveDataset(t.Context(), projectID, creator, Dataset{
		Name:   "obs",
		Tables: data.Dataset{"obs": {IDs: ids, Columns: []data.Column{{Name: "x", Values: []float64{1, 2, 3}}, {Name: "y", Values: []float64{2, 4, 6}}}}},
	})

	// 1. Transient 429 on second fit succeeds on retry while preserving initial fit checkpoint.
	var failSecond atomic.Bool
	failSecond.Store(true)
	backend := &flakyBackend{
		Provider: reference.NewMemoryProvider(),
		onFit: func(_ context.Context, req model.FitRequest) error {
			if strings.HasSuffix(req.RequestID, ":1") && failSecond.Swap(false) {
				return &remote.ProviderError{Operation: "fit", StatusCode: http.StatusTooManyRequests, Retryable: true, RetryAfter: 45 * time.Millisecond, Message: "throttled"}
			}
			return nil
		},
	}
	jv, err := mem.CreateTrainJob(t.Context(), projectID, creator, tw.ID, plan, TrainInput{
		DatasetID: ds.ID, ExternalInputs: map[string]data.ColumnRef{"x": {Table: "obs", Column: "x"}},
		Mappings: []Mapping{{Binding: model.Binding{Stage: "stage", Model: "fit"}, BatchIDs: ids, Connection: "reference",
			Responses: map[string]data.ColumnRef{"y": {Table: "obs", Column: "y"}}}},
		Replicates: 1, RootSeed: 7,
	}, SubmissionOptions{})
	if err != nil {
		t.Fatal(err)
	}
	runner := Runner{Repo: mem, Transport: backend, Engine: stubEngine{}, MaxRetries: 2, RetryBaseDelay: 20 * time.Millisecond, RetryMaxDelay: 200 * time.Millisecond}
	nextJob(t, runner, t.Context())

	// Job should be queued with RetryCount=1, checkpoint preserved, and ineligible until NextEligibleAt.
	mem.mu.Lock()
	afterTransient := mem.data.Jobs[jv.ID]
	mem.mu.Unlock()
	if afterTransient.Status != queued || afterTransient.RetryCount != 1 || afterTransient.NextEligibleAt.IsZero() || len(afterTransient.Fits) != 1 {
		t.Fatalf("unexpected transient retry job state: %+v", afterTransient)
	}
	if _, err := mem.ClaimJob(t.Context(), "w", time.Minute); !errors.Is(err, ErrNoJob) {
		t.Fatalf("expected ErrNoJob before NextEligibleAt, got %v", err)
	}
	time.Sleep(time.Until(afterTransient.NextEligibleAt) + 15*time.Millisecond)
	nextJob(t, runner, t.Context())

	finalView, err := mem.GetJob(t.Context(), projectID, creator, jv.ID)
	if err != nil || finalView.Status != success || finalView.VersionID != jv.ID {
		t.Fatalf("expected succeeded job after transient backoff retry, got %+v err=%v", finalView, err)
	}
	// Initial fit request (:0) was checkpointed and only called once across both attempts.
	initReqID := "stub:" + jv.ID + ":stage:fit:0"
	if backend.fitCalls[initReqID] != 1 {
		t.Fatalf("expected cached initial fit to run only once, got %d calls", backend.fitCalls[initReqID])
	}

	// 2. Exhausting MaxRetries transitions job to failed.
	alwaysTransient := &flakyBackend{
		Provider: reference.NewMemoryProvider(),
		onFit: func(context.Context, model.FitRequest) error {
			return &remote.ProviderError{Operation: "fit", StatusCode: http.StatusServiceUnavailable, Retryable: true}
		},
	}
	exhaustJob, _ := mem.CreateTrainJob(t.Context(), projectID, creator, tw.ID, plan, TrainInput{
		DatasetID: ds.ID, ExternalInputs: map[string]data.ColumnRef{"x": {Table: "obs", Column: "x"}},
		Mappings: []Mapping{{Binding: model.Binding{Stage: "stage", Model: "fit"}, BatchIDs: ids, Connection: "reference",
			Responses: map[string]data.ColumnRef{"y": {Table: "obs", Column: "y"}}}},
		Replicates: 0, RootSeed: 7,
	}, SubmissionOptions{})
	exhaustRunner := Runner{Repo: mem, Transport: alwaysTransient, Engine: stubEngine{}, MaxRetries: 1, RetryBaseDelay: 5 * time.Millisecond, RetryMaxDelay: 5 * time.Millisecond}
	nextJob(t, exhaustRunner, t.Context())
	time.Sleep(15 * time.Millisecond)
	nextJob(t, exhaustRunner, t.Context())
	mem.mu.Lock()
	exState := mem.data.Jobs[exhaustJob.ID]
	mem.mu.Unlock()
	if exState.Status != failed || exState.RetryCount != 1 {
		t.Fatalf("expected failed after exhausting MaxRetries=1, got %+v", exState)
	}

	// 3. Permanent 422 error fails immediately without retry.
	permBackend := &flakyBackend{
		Provider: reference.NewMemoryProvider(),
		onFit: func(context.Context, model.FitRequest) error {
			return &remote.ProviderError{Operation: "fit", StatusCode: http.StatusUnprocessableEntity, Retryable: false, Err: model.ErrInvalidInput}
		},
	}
	permJob, _ := mem.CreateTrainJob(t.Context(), projectID, creator, tw.ID, plan, TrainInput{
		DatasetID: ds.ID, ExternalInputs: map[string]data.ColumnRef{"x": {Table: "obs", Column: "x"}},
		Mappings: []Mapping{{Binding: model.Binding{Stage: "stage", Model: "fit"}, BatchIDs: ids, Connection: "reference",
			Responses: map[string]data.ColumnRef{"y": {Table: "obs", Column: "y"}}}},
		Replicates: 0, RootSeed: 7,
	}, SubmissionOptions{})
	nextJob(t, Runner{Repo: mem, Transport: permBackend, Engine: stubEngine{}, MaxRetries: 3}, t.Context())
	mem.mu.Lock()
	permState := mem.data.Jobs[permJob.ID]
	mem.mu.Unlock()
	if permState.Status != failed || permState.RetryCount != 0 {
		t.Fatalf("expected immediate failure without retry on 422, got %+v", permState)
	}
}

func TestCancelAndRevocationDuringInFlightProviderCall(t *testing.T) {
	for _, tc := range []struct {
		name      string
		interrupt func(ctx context.Context, api APIRepository, jobID string)
		wantStat  string
	}{
		{
			name: "cancel_mid_fit",
			interrupt: func(ctx context.Context, api APIRepository, jobID string) {
				if _, err := api.CancelJob(ctx, projectID, creator, jobID); err != nil {
					t.Fatal(err)
				}
			},
			wantStat: canceled,
		},
		{
			name: "revocation_mid_fit",
			interrupt: func(ctx context.Context, api APIRepository, _ string) {
				if err := api.SetMember(ctx, projectID, "owner", creator, ""); err != nil {
					t.Fatal(err)
				}
			},
			wantStat: failed,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := newMemoryRepository()
			mem.Bootstrap(projectID, "owner")
			_ = mem.SetMember(t.Context(), projectID, "owner", creator, application.RoleCreator)
			spec := process.DAGSpec{
				Version: "v1",
				Stages: []process.DAGStage{{ID: "s", Inputs: []string{"x"}, Outputs: []string{"y"},
					Models: []process.StageModel{{ID: "m", ModelRef: "linear/v1", Inputs: map[string]string{"x": "x"}, Outputs: map[string]string{"y": "y"}}}}},
				ExternalInputs: map[string][]process.PortRef{"x": {{Stage: "s", Port: "x"}}},
			}
			plan, _ := process.Compile(spec, reference.Catalog())
			tw, _ := mem.SaveTwin(t.Context(), projectID, creator, "", "Twin", spec, 0)
			ids := []string{"a", "b", "c"}
			ds, _ := mem.SaveDataset(t.Context(), projectID, creator, Dataset{
				Name: "obs", Tables: data.Dataset{"t": {IDs: ids, Columns: []data.Column{{Name: "x", Values: []float64{1, 2, 3}}, {Name: "y", Values: []float64{2, 4, 6}}}}},
			})
			jv, _ := mem.CreateTrainJob(t.Context(), projectID, creator, tw.ID, plan, TrainInput{
				DatasetID: ds.ID, ExternalInputs: map[string]data.ColumnRef{"x": {Table: "t", Column: "x"}},
				Mappings: []Mapping{{Binding: model.Binding{Stage: "s", Model: "m"}, BatchIDs: ids, Connection: "reference",
					Responses: map[string]data.ColumnRef{"y": {Table: "t", Column: "y"}}}},
				Replicates: 0, RootSeed: 1,
			}, SubmissionOptions{})

			enteredFit := make(chan struct{})
			unblocked := make(chan error, 1)
			backend := &flakyBackend{
				Provider: reference.NewMemoryProvider(),
				onFit: func(ctx context.Context, _ model.FitRequest) error {
					close(enteredFit)
					<-ctx.Done()
					unblocked <- ctx.Err()
					return ctx.Err()
				},
			}
			runner := Runner{
				Repo: mem, Transport: backend, Engine: testEngine(),
				Workers: 1, HeartbeatInterval: 15 * time.Millisecond, PollInterval: 20 * time.Millisecond,
			}
			workerCtx, cancelWorkers := context.WithCancel(t.Context())
			stop := runner.Start(workerCtx)
			defer func() { cancelWorkers(); stop() }()

			<-enteredFit
			tc.interrupt(t.Context(), mem, jv.ID)
			select {
			case err := <-unblocked:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("expected worker context cancellation, got %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for heartbeat to cancel in-flight provider call")
			}

			// Wait briefly for CompleteJob settle.
			deadline := time.Now().Add(2 * time.Second)
			for time.Now().Before(deadline) {
				mem.mu.Lock()
				st := mem.data.Jobs[jv.ID].Status
				verCount := len(mem.data.Versions)
				mem.mu.Unlock()
				if st == tc.wantStat && verCount == 0 {
					return
				}
				time.Sleep(10 * time.Millisecond)
			}
			mem.mu.Lock()
			t.Fatalf("unexpected final state: job=%+v versions=%d", mem.data.Jobs[jv.ID], len(mem.data.Versions))
		})
	}
}

func TestPredictFromOlderVersionDuringFailedRetraining(t *testing.T) {
	mem := newMemoryRepository()
	mem.Bootstrap(projectID, "owner")
	_ = mem.SetMember(t.Context(), projectID, "owner", creator, application.RoleCreator)
	_ = mem.SetMember(t.Context(), projectID, "owner", "consumer1", application.RoleConsumer)

	spec := process.DAGSpec{
		Version: "v1",
		Stages: []process.DAGStage{{ID: "s", Inputs: []string{"x"}, Outputs: []string{"y"},
			Models: []process.StageModel{{ID: "m", ModelRef: "linear/v1", Inputs: map[string]string{"x": "x"}, Outputs: map[string]string{"y": "y"}}}}},
		ExternalInputs: map[string][]process.PortRef{"x": {{Stage: "s", Port: "x"}}},
	}
	plan, _ := process.Compile(spec, reference.Catalog())
	tw, _ := mem.SaveTwin(t.Context(), projectID, creator, "", "Twin", spec, 0)
	ids := []string{"a", "b", "c"}
	ds, _ := mem.SaveDataset(t.Context(), projectID, creator, Dataset{
		Name: "obs", Tables: data.Dataset{"t": {IDs: ids, Columns: []data.Column{{Name: "x", Values: []float64{1, 2, 3}}, {Name: "y", Values: []float64{2, 4, 6}}}}},
	})
	backend := &flakyBackend{Provider: reference.NewMemoryProvider()}
	runner := Runner{Repo: mem, Transport: backend, Engine: testEngine(), MaxRetries: -1}

	v1Job, _ := mem.CreateTrainJob(t.Context(), projectID, creator, tw.ID, plan, TrainInput{
		DatasetID: ds.ID, ExternalInputs: map[string]data.ColumnRef{"x": {Table: "t", Column: "x"}},
		Mappings: []Mapping{{Binding: model.Binding{Stage: "s", Model: "m"}, BatchIDs: ids, Connection: "reference",
			Responses: map[string]data.ColumnRef{"y": {Table: "t", Column: "y"}}}},
		Replicates: 2, RootSeed: 5,
	}, SubmissionOptions{})
	nextJob(t, runner, t.Context())

	// Submit retraining that fails permanently.
	backend.onFit = func(context.Context, model.FitRequest) error {
		return &remote.ProviderError{Operation: "fit", StatusCode: http.StatusUnprocessableEntity, Retryable: false, Err: model.ErrInvalidInput}
	}
	retrainJob, _ := mem.CreateTrainJob(t.Context(), projectID, creator, tw.ID, plan, TrainInput{
		DatasetID: ds.ID, ExternalInputs: map[string]data.ColumnRef{"x": {Table: "t", Column: "x"}},
		Mappings: []Mapping{{Binding: model.Binding{Stage: "s", Model: "m"}, BatchIDs: ids, Connection: "reference",
			Responses: map[string]data.ColumnRef{"y": {Table: "t", Column: "y"}}}},
		Replicates: 2, RootSeed: 99,
	}, SubmissionOptions{})
	nextJob(t, runner, t.Context())
	backend.onFit = nil

	if rv, _ := mem.GetJob(t.Context(), projectID, creator, retrainJob.ID); rv.Status != failed {
		t.Fatalf("expected failed retrain job, got %+v", rv)
	}

	// Consumer still predicts cleanly from v1.
	_, ver1, err := mem.GetPredictionInputs(t.Context(), projectID, "consumer1", tw.ID, v1Job.ID)
	if err != nil {
		t.Fatal(err)
	}
	predJob, _ := mem.CreatePredictJob(t.Context(), projectID, "consumer1", tw.ID, ver1, PredictInput{
		VersionID: ver1.ID,
		Inputs:    data.Batch{IDs: []string{"s1"}, Columns: []data.Column{{Name: "x", Values: []float64{2.5}}}},
		Targets:   []process.PortRef{{Stage: "s", Port: "y"}},
		Level:     0.9, Seed: 7,
	}, SubmissionOptions{})
	nextJob(t, runner, t.Context())
	pv, err := mem.GetJob(t.Context(), projectID, "consumer1", predJob.ID)
	if err != nil || pv.Status != success || pv.Result == nil || len(pv.Result.Outputs) != 1 {
		t.Fatalf("expected prediction from v1 during failed retraining to succeed, got %+v err=%v", pv, err)
	}
}

func TestPerConnectionConcurrencyLimit(t *testing.T) {
	mem := newMemoryRepository()
	mem.Bootstrap(projectID, "owner")
	_ = mem.SetMember(t.Context(), projectID, "owner", creator, application.RoleCreator)

	spec := process.DAGSpec{
		Version: "v1",
		Stages: []process.DAGStage{{ID: "s", Inputs: []string{"x"}, Outputs: []string{"y"},
			Models: []process.StageModel{{ID: "m", ModelRef: "linear/v1", Inputs: map[string]string{"x": "x"}, Outputs: map[string]string{"y": "y"}}}}},
		ExternalInputs: map[string][]process.PortRef{"x": {{Stage: "s", Port: "x"}}},
	}
	plan, _ := process.Compile(spec, reference.Catalog())
	tw, _ := mem.SaveTwin(t.Context(), projectID, creator, "", "Twin", spec, 0)
	ids := []string{"a", "b", "c"}
	ds, _ := mem.SaveDataset(t.Context(), projectID, creator, Dataset{
		Name: "obs", Tables: data.Dataset{"t": {IDs: ids, Columns: []data.Column{{Name: "x", Values: []float64{1, 2, 3}}, {Name: "y", Values: []float64{2, 4, 6}}}}},
	})

	var current, peak atomic.Int32
	base := reference.NewMemoryProvider()
	backend := &flakyBackend{
		Provider: base,
		onFit: func(context.Context, model.FitRequest) error {
			n := current.Add(1)
			defer current.Add(-1)
			for {
				prev := peak.Load()
				if n <= prev || peak.CompareAndSwap(prev, n) {
					break
				}
			}
			time.Sleep(8 * time.Millisecond)
			return nil
		},
	}

	var jobIDs []string
	for i := range 3 {
		jv, err := mem.CreateTrainJob(t.Context(), projectID, creator, tw.ID, plan, TrainInput{
			DatasetID: ds.ID, ExternalInputs: map[string]data.ColumnRef{"x": {Table: "t", Column: "x"}},
			Mappings: []Mapping{{Binding: model.Binding{Stage: "s", Model: "m"}, BatchIDs: ids, Connection: "reference",
				Responses: map[string]data.ColumnRef{"y": {Table: "t", Column: "y"}}}},
			Replicates: 2, RootSeed: uint64(i + 1),
		}, SubmissionOptions{})
		if err != nil {
			t.Fatal(err)
		}
		jobIDs = append(jobIDs, jv.ID)
	}

	runner := Runner{
		Repo: mem, Transport: backend, Engine: stubEngine{},
		Workers: 3, ReplicateWorkers: 3, PerConnectionLimit: 2,
		HeartbeatInterval: 20 * time.Millisecond, PollInterval: 10 * time.Millisecond,
	}
	ctx, cancel := context.WithCancel(t.Context())
	stop := runner.Start(ctx)
	defer func() { cancel(); stop() }()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		done := true
		for _, id := range jobIDs {
			jv, _ := mem.GetJob(t.Context(), projectID, creator, id)
			if jv.Status != success {
				done = false
				break
			}
		}
		if done {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if peak.Load() > 2 || peak.Load() < 1 {
		t.Fatalf("expected peak concurrent fits in [1,2], got %d", peak.Load())
	}
	for _, id := range jobIDs {
		jv, _ := mem.GetJob(t.Context(), projectID, creator, id)
		if jv.Status != success {
			t.Fatalf("expected job %s succeeded, got %+v", id, jv)
		}
	}
}
