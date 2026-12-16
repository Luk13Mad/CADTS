package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Luk13Mad/cadts/internal/config"
	"github.com/Luk13Mad/cadts/internal/data"
	"github.com/Luk13Mad/cadts/internal/execution"
	"github.com/Luk13Mad/cadts/internal/model"
	"github.com/Luk13Mad/cadts/internal/process"
	"github.com/Luk13Mad/cadts/internal/reference"
	"github.com/Luk13Mad/cadts/internal/workbench"
)

type testEngineStub struct{}

func (testEngineStub) ReviewTraining(context.Context, process.CompiledPlan, execution.TrainingRequest, execution.Operations) ([]execution.EdgeAlignment, error) {
	return nil, nil
}

func (testEngineStub) Train(ctx context.Context, plan process.CompiledPlan, req execution.TrainingRequest, opts execution.TrainOptions) (execution.Manifest, error) {
	key := model.Binding{Stage: "stage", Model: "fit"}
	tb := req.Bindings[key]
	x, err := req.Dataset.Select(req.ExternalInputs["x"], tb.BatchIDs)
	if err != nil {
		return execution.Manifest{}, err
	}
	x.Name = "x"
	y, err := req.Dataset.Select(tb.Responses["y"], tb.BatchIDs)
	if err != nil {
		return execution.Manifest{}, err
	}
	y.Name = "y"
	h, err := opts.Provider.Fit(ctx, model.FitRequest{
		Recipe:       model.Recipe{ConnectionID: req.Connections[key], Reference: "linear/v1", Version: reference.Version},
		Inputs:       data.Batch{IDs: tb.BatchIDs, Columns: []data.Column{x}},
		Observations: data.Batch{IDs: tb.BatchIDs, Columns: []data.Column{y}},
		Seed:         req.RootSeed,
		RequestID:    req.RunID + "-init",
	})
	if err != nil {
		return execution.Manifest{}, err
	}
	return execution.Manifest{
		Version: "v1", RunID: req.RunID, DatasetID: req.DatasetID, Plan: plan,
		RootSeed: req.RootSeed, SeedVersion: "sha256/v1",
		Cohorts:        []execution.BindingCohort{{Binding: key, BatchIDs: tb.BatchIDs}},
		Initial:        []execution.BindingFit{{Binding: key, Handle: h}},
		ReplicateCount: 0,
	}, nil
}

func (testEngineStub) PredictInterval(context.Context, execution.Manifest, data.Batch, []process.PortRef, execution.IntervalOptions) (execution.IntervalPrediction, error) {
	return execution.IntervalPrediction{}, nil
}

func waitAddr(t *testing.T, ch <-chan string) string {
	t.Helper()
	select {
	case addr := <-ch:
		return addr
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for service startup")
		return ""
	}
}

func waitDone(t *testing.T, ch <-chan error) {
	t.Helper()
	select {
	case err := <-ch:
		if err != nil {
			t.Fatalf("service exited with error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for service shutdown")
	}
}

func doJSON(t *testing.T, method, url string, payload any) (int, []byte) {
	t.Helper()
	var body []byte
	var err error
	if payload != nil {
		body, err = json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
	}
	req, err := http.NewRequest(method, url, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out bytes.Buffer
	_, _ = out.ReadFrom(resp.Body)
	return resp.StatusCode, out.Bytes()
}

func TestSplitSubcommandsWorkflow(t *testing.T) {
	if !execution.HasDefaultEngine() {
		execution.RegisterDefaultEngine(testEngineStub{})
		defer execution.RegisterDefaultEngine(nil)
	}

	dir := t.TempDir()
	env := func(k string) string {
		if k == "CADTS_PROVIDER_TOKEN" {
			return "test-provider-token"
		}
		return ""
	}

	// 1. migrate initializes local workspace cleanly.
	if err := runCommand(t.Context(), []string{"migrate", "-data", dir}, env, nil); err != nil {
		t.Fatalf("migrate failed: %v", err)
	}

	// 2. reference-provider runs independently.
	refCtx, refCancel := context.WithCancel(t.Context())
	defer refCancel()
	refAddrCh := make(chan string, 1)
	refErrCh := make(chan error, 1)
	go func() {
		refErrCh <- runCommand(refCtx, []string{"reference-provider", "-data", dir, "-listen", "127.0.0.1:0"}, env, func(addr string) {
			refAddrCh <- addr
		})
	}()
	refAddr := waitAddr(t, refAddrCh)
	refURL := "http://" + refAddr

	// Unauthenticated request to reference-provider is rejected with 401.
	code, _ := doJSON(t, "POST", refURL+"/v1/scale", map[string]any{
		"Caller": map[string]string{"ProjectID": "local", "UserID": "local-owner"},
		"Handle": map[string]string{"ConnectionID": "ext", "ID": "missing"},
	})
	if code != http.StatusUnauthorized {
		t.Fatalf("expected 401 from reference-provider without token, got %d", code)
	}

	// 3. api starts with worker stopped and queues a training job (202).
	apiCtx, apiCancel := context.WithCancel(t.Context())
	apiAddrCh := make(chan string, 1)
	apiErrCh := make(chan error, 1)
	go func() {
		apiErrCh <- runCommand(apiCtx, []string{
			"api", "-data", dir, "-listen", "127.0.0.1:0",
			"-provider-url", refURL, "-connection-id", "ext",
			"-web", filepath.Join(dir, "nonexistent-web"),
		}, env, func(addr string) { apiAddrCh <- addr })
	}()
	apiURL := "http://" + waitAddr(t, apiAddrCh)

	code, catBody := doJSON(t, "GET", apiURL+"/api/v1/catalog", nil)
	if code != 200 || !strings.Contains(string(catBody), "linear/v1") {
		t.Fatalf("catalog check failed: %d %s", code, catBody)
	}

	spec := process.DAGSpec{
		Version: "v1",
		Stages: []process.DAGStage{{ID: "stage", Inputs: []string{"x"}, Outputs: []string{"y"},
			Models: []process.StageModel{{ID: "fit", ModelRef: "linear/v1", Inputs: map[string]string{"x": "x"}, Outputs: map[string]string{"y": "y"}}}}},
		ExternalInputs: map[string][]process.PortRef{"x": {{Stage: "stage", Port: "x"}}},
	}
	code, twinBody := doJSON(t, "POST", apiURL+"/api/v1/projects/local/twins", map[string]any{
		"Name": "Split test", "Spec": spec,
	})
	if code != 200 {
		t.Fatalf("save twin failed: %d %s", code, twinBody)
	}
	var twin struct{ ID string }
	_ = json.Unmarshal(twinBody, &twin)

	code, dsBody := doJSON(t, "POST", apiURL+"/api/v1/projects/local/datasets", map[string]any{
		"Name": "Obs",
		"Tables": map[string]any{
			"t": map[string]any{
				"IDs": []string{"b1", "b2", "b3", "b4"},
				"Columns": []any{
					map[string]any{"Name": "x", "Values": []float64{1, 2, 3, 4}},
					map[string]any{"Name": "y", "Values": []float64{2.1, 3.9, 6.2, 8.1}},
				},
			},
		},
	})
	if code != 201 {
		t.Fatalf("save dataset failed: %d %s", code, dsBody)
	}
	var ds struct{ ID string }
	_ = json.Unmarshal(dsBody, &ds)

	code, jobBody := doJSON(t, "POST", apiURL+"/api/v1/projects/local/twins/"+twin.ID+"/train", map[string]any{
		"DatasetID":      ds.ID,
		"ExternalInputs": map[string]any{"x": map[string]string{"Table": "t", "Column": "x"}},
		"Mappings": []any{map[string]any{
			"Binding":    map[string]string{"Stage": "stage", "Model": "fit"},
			"BatchIDs":   []string{"b1", "b2", "b3", "b4"},
			"Responses":  map[string]any{"y": map[string]string{"Table": "t", "Column": "y"}},
			"Connection": "ext",
		}},
		"Replicates": 0,
		"RootSeed":   42,
	})
	if code != 202 {
		t.Fatalf("queue train failed: %d %s", code, jobBody)
	}
	var job struct {
		ID, Status string
	}
	_ = json.Unmarshal(jobBody, &job)
	if job.Status != "queued" {
		t.Fatalf("expected queued status with worker stopped, got %q", job.Status)
	}

	// Stop API cleanly to hand store lock to standalone worker.
	apiCancel()
	waitDone(t, apiErrCh)

	// 4. worker starts with no Angular build and no HTTP listener, and completes the queued job.
	workerCtx, workerCancel := context.WithCancel(t.Context())
	workerReady := make(chan string, 1)
	workerErr := make(chan error, 1)
	go func() {
		workerErr <- runCommand(workerCtx, []string{
			"worker", "-data", dir, "-provider-url", refURL, "-connection-id", "ext", "-worker-id", "test-worker",
		}, env, func(id string) { workerReady <- id })
	}()
	if id := waitAddr(t, workerReady); id != "test-worker" {
		t.Fatalf("unexpected worker ready ID: %q", id)
	}

	// Poll state.json until worker finishes the queued job, then stop worker.
	statePath := filepath.Join(dir, "state", "state.json")
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		raw, _ := os.ReadFile(statePath)
		if strings.Contains(string(raw), `"Status":"succeeded"`) {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	workerCancel()
	waitDone(t, workerErr)

	// 5. Re-open api (no worker) and verify job succeeded and version is published.
	apiCtx2, apiCancel2 := context.WithCancel(t.Context())
	defer apiCancel2()
	apiAddrCh2 := make(chan string, 1)
	apiErrCh2 := make(chan error, 1)
	go func() {
		apiErrCh2 <- runCommand(apiCtx2, []string{
			"api", "-data", dir, "-listen", "127.0.0.1:0",
			"-provider-url", refURL, "-connection-id", "ext",
		}, env, func(addr string) { apiAddrCh2 <- addr })
	}()
	apiURL2 := "http://" + waitAddr(t, apiAddrCh2)
	code, jobDetailBody := doJSON(t, "GET", apiURL2+"/api/v1/projects/local/jobs/"+job.ID, nil)
	if code != 200 || !strings.Contains(string(jobDetailBody), `"Status":"succeeded"`) {
		t.Fatalf("expected succeeded job after standalone worker run, got %d %s", code, jobDetailBody)
	}

	apiCancel2()
	waitDone(t, apiErrCh2)
	refCancel()
	waitDone(t, refErrCh)
}

func TestHostedProfileRequiresValidConfig(t *testing.T) {
	dir := t.TempDir()
	badCfg := filepath.Join(dir, "hosted-missing-oidc.json")
	if err := os.WriteFile(badCfg, []byte(`{"version":"v1","profile":"hosted"}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := runCommand(t.Context(), []string{"api", "-config", badCfg}, func(string) string { return "" }, nil); err == nil {
		t.Fatal("expected incomplete hosted api config to fail fast")
	}

	// Verify config package version constant matches expectation.
	if config.Version != "v1" {
		t.Fatalf("unexpected config version %q", config.Version)
	}

	// Verify hosted migrate fails cleanly without DB driver/DSN when misconfigured.
	badMigrate := filepath.Join(dir, "bad-migrate.json")
	if err := os.WriteFile(badMigrate, []byte(`{"version":"v1","profile":"hosted","database":{"driver":"sqlite","dsn":"x"}}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := runCommand(t.Context(), []string{"migrate", "-config", badMigrate}, func(string) string { return "" }, nil); err == nil || !strings.Contains(err.Error(), "unsupported database driver") {
		t.Fatalf("expected unsupported database driver error on migrate, got %v", err)
	}
}

func TestImportCommandDryRunAndValidation(t *testing.T) {
	dir := t.TempDir()
	srcDir := filepath.Join(dir, "src")
	dstDir := filepath.Join(dir, "dst")
	if err := runCommand(t.Context(), []string{"migrate", "-data", srcDir}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := runCommand(t.Context(), []string{"migrate", "-data", dstDir}, nil, nil); err != nil {
		t.Fatal(err)
	}
	// Seed a twin in srcDir and close cleanly.
	srcStore, err := workbench.OpenStore(filepath.Join(srcDir, "state"))
	if err != nil {
		t.Fatal(err)
	}
	spec := process.DAGSpec{
		Version: "v1",
		Stages: []process.DAGStage{{ID: "s", Inputs: []string{"x"}, Outputs: []string{"y"},
			Models: []process.StageModel{{ID: "m", ModelRef: "linear/v1", Inputs: map[string]string{"x": "x"}, Outputs: map[string]string{"y": "y"}}}}},
		ExternalInputs: map[string][]process.PortRef{"x": {{Stage: "s", Port: "x"}}},
	}
	if _, err := srcStore.SaveTwin(t.Context(), "local", "local-owner", "", "Imported Twin", spec, 0); err != nil {
		t.Fatal(err)
	}
	_ = srcStore.Close()

	var out bytes.Buffer
	err = runImport(t.Context(), []string{
		"-data", dstDir,
		"-source", srcDir,
		"-target-project", "local",
		"-dry-run",
	}, nil, &out)
	if err != nil {
		t.Fatalf("dry-run should succeed without error: %v", err)
	}
	var report workbench.ImportReport
	if err := json.Unmarshal(out.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	if report.Ready || report.Twins != 1 || len(report.Issues) == 0 {
		t.Fatalf("expected dry-run to report missing user-map issue for twin=1, got %+v", report)
	}

	// Now pass explicit user mapping and execute real import into dstDir.
	out.Reset()
	if err := runImport(t.Context(), []string{
		"-data", dstDir,
		"-source", srcDir,
		"-target-project", "local",
		"-user-map", "local-owner=local-owner",
	}, nil, &out); err != nil {
		t.Fatalf("import execute failed: %v\noutput:\n%s", err, out.String())
	}
	report = workbench.ImportReport{}
	if err := json.Unmarshal(out.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	if !report.Ready || report.Twins != 1 {
		t.Fatalf("unexpected import execute report: %+v", report)
	}
}

func TestLocalProbesOpenAPIAndClientCLI(t *testing.T) {
	dir := t.TempDir()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	addrCh := make(chan string, 1)
	doneCh := make(chan error, 1)
	go func() {
		doneCh <- runCommand(ctx, []string{"local", "-data", dir, "-listen", "127.0.0.1:0"}, func(string) string { return "" }, func(addr string) {
			addrCh <- addr
		})
	}()
	addr := waitAddr(t, addrCh)
	base := "http://" + addr

	// Probe endpoints and machine-readable API discovery endpoints respond cleanly.
	for _, path := range []string{"/healthz", "/readyz", "/metrics", "/openapi.json", "/llms.txt"} {
		resp, err := http.Get(base + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status = %d, want 200", path, resp.StatusCode)
		}
	}

	// cadts client talks cleanly over /api/v1 without bypassing auth.
	env := func(key string) string {
		switch key {
		case "CADTS_BASE_URL":
			return base
		case "CADTS_TOKEN":
			return "dev-token"
		default:
			return ""
		}
	}
	var out bytes.Buffer
	if err := runClient(ctx, []string{"session"}, env, &out); err != nil {
		t.Fatalf("client session: %v", err)
	}
	if !strings.Contains(out.String(), "local-owner") {
		t.Fatalf("unexpected client session output: %s", out.String())
	}

	out.Reset()
	if err := runClient(ctx, []string{"openapi"}, env, &out); err != nil {
		t.Fatalf("client openapi: %v", err)
	}
	if !strings.Contains(out.String(), `"3.1.0"`) {
		t.Fatalf("unexpected client openapi output: %s", out.String())
	}

	specFile := filepath.Join(dir, "spec.json")
	if err := os.WriteFile(specFile, []byte(`{"version":"v1","stages":[{"id":"s","inputs":["x"],"outputs":["y"],"models":[{"id":"m","modelRef":"linear/v1","inputs":{"x":"x"},"outputs":{"y":"y"}}]}],"externalInputs":{"x":[{"stage":"s","port":"x"}]}}`), 0600); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if err := runClient(ctx, []string{"-project", "local", "-file", specFile, "compile"}, env, &out); err != nil {
		t.Fatalf("client compile: %v", err)
	}
	if !strings.Contains(out.String(), `"steps"`) || !strings.Contains(out.String(), `"digest"`) {
		t.Fatalf("unexpected client compile output: %s", out.String())
	}

	// Shutdown transitions /readyz cleanly via StartDrain and closes listener.
	cancel()
	waitDone(t, doneCh)
}

func TestWorkerHealthServer(t *testing.T) {
	dir := t.TempDir()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	cfgPath := filepath.Join(dir, "worker.json")
	if err := os.WriteFile(cfgPath, []byte(`{
		"version":"v1",
		"profile":"local",
		"database":{"driver":"local","localStateDir":"`+filepath.ToSlash(filepath.Join(dir, "state"))+`"},
		"worker":{"id":"w-probe","concurrency":1,"healthAddress":"127.0.0.1:19876","drainTimeoutSec":2}
	}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := runCommand(ctx, []string{"migrate", "-data", dir}, nil, nil); err != nil {
		t.Fatal(err)
	}

	readyCh := make(chan string, 1)
	doneCh := make(chan error, 1)
	go func() {
		doneCh <- runCommand(ctx, []string{"worker", "-config", cfgPath}, func(string) string { return "" }, func(id string) {
			readyCh <- id
		})
	}()
	waitAddr(t, readyCh)

	deadline := time.Now().Add(3 * time.Second)
	for {
		resp, err := http.Get("http://127.0.0.1:19876/readyz")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("worker /readyz never became 200 OK")
		}
		time.Sleep(25 * time.Millisecond)
	}

	cancel()
	waitDone(t, doneCh)
}
