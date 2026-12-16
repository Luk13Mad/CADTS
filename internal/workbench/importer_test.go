package workbench

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/Luk13Mad/cadts/internal/application"
	"github.com/Luk13Mad/cadts/internal/data"
	"github.com/Luk13Mad/cadts/internal/model"
	"github.com/Luk13Mad/cadts/internal/process"
	"github.com/Luk13Mad/cadts/internal/reference"
	"github.com/Luk13Mad/cadts/internal/remote"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestImportLocalWorkspaceAndReplayPrediction(t *testing.T) {
	ctx := t.Context()
	srcDir := t.TempDir()
	srcStateDir := filepath.Join(srcDir, "state")
	srcFitsDir := filepath.Join(srcDir, "fits")

	srcStore := openTestStore(t, srcStateDir)
	if err := srcStore.Bootstrap("local", "local-owner"); err != nil {
		t.Fatal(err)
	}
	if err := srcStore.SetMember(ctx, "local", "local-owner", "local-creator", application.RoleCreator); err != nil {
		t.Fatal(err)
	}

	spec := process.DAGSpec{
		Version: "v1",
		Stages: []process.DAGStage{{
			ID: "stage", Inputs: []string{"x"}, Outputs: []string{"y"},
			Models: []process.StageModel{{
				ID: "fit", ModelRef: "linear/v1",
				Inputs: map[string]string{"x": "x"}, Outputs: map[string]string{"y": "y"},
			}},
		}},
		ExternalInputs: map[string][]process.PortRef{"x": {{Stage: "stage", Port: "x"}}},
	}
	plan, err := process.Compile(spec, reference.Catalog())
	if err != nil {
		t.Fatal(err)
	}
	twin, err := srcStore.SaveTwin(ctx, "local", "local-creator", "", "Filtration", spec, 0)
	if err != nil {
		t.Fatal(err)
	}
	ids := []string{"b1", "b2", "b3", "b4", "b5"}
	ds, err := srcStore.SaveDataset(ctx, "local", "local-creator", Dataset{
		Name: "obs",
		Tables: data.Dataset{
			"obs": {IDs: ids, Columns: []data.Column{
				{Name: "x", Values: []float64{1, 2, 3, 4, 5}},
				{Name: "y", Values: []float64{2.1, 3.9, 6.2, 8.0, 10.1}},
			}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	trainJob, err := srcStore.CreateTrainJob(ctx, "local", "local-creator", twin.ID, plan, TrainInput{
		DatasetID:      ds.ID,
		ExternalInputs: map[string]data.ColumnRef{"x": {Table: "obs", Column: "x"}},
		Mappings: []Mapping{{
			Binding:    model.Binding{Stage: "stage", Model: "fit"},
			BatchIDs:   ids,
			Responses:  map[string]data.ColumnRef{"y": {Table: "obs", Column: "y"}},
			Connection: "reference",
		}},
		Replicates: 5,
		RootSeed:   19,
	}, SubmissionOptions{})
	if err != nil {
		t.Fatal(err)
	}

	srcProvider := reference.Provider{Directory: srcFitsDir}
	runner := Runner{Repo: srcStore, Transport: srcProvider, Engine: testEngine()}
	nextJob(t, runner, ctx)

	verViewList, err := srcStore.ProjectView(ctx, "local", "local-creator", ProjectQuery{})
	if err != nil || len(verViewList.Versions) != 1 {
		t.Fatalf("expected 1 trained version, got %+v, err=%v", verViewList.Versions, err)
	}
	_, ver, err := srcStore.GetPredictionInputs(ctx, "local", "local-owner", twin.ID, trainJob.ID)
	if err != nil {
		t.Fatal(err)
	}

	predInput := PredictInput{
		VersionID: ver.ID,
		Inputs:    data.Batch{IDs: []string{"s1"}, Columns: []data.Column{{Name: "x", Values: []float64{2.5}}}},
		Targets:   []process.PortRef{{Stage: "stage", Port: "y"}},
		Level:     0.9,
		Seed:      42,
	}
	origPredJob, err := srcStore.CreatePredictJob(ctx, "local", "local-owner", twin.ID, ver, predInput, SubmissionOptions{})
	if err != nil {
		t.Fatal(err)
	}
	nextJob(t, runner, ctx)

	origJobView, err := srcStore.GetJob(ctx, "local", "local-owner", origPredJob.ID)
	if err != nil || origJobView.Result == nil {
		t.Fatalf("expected completed prediction result, got %+v, err=%v", origJobView, err)
	}

	// Queue one extra active job to test dry-run active-job detection, then close the stopped store.
	queuedJob, err := srcStore.CreatePredictJob(ctx, "local", "local-owner", twin.ID, ver, predInput, SubmissionOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := srcStore.Close(); err != nil {
		t.Fatal(err)
	}

	// Destination store and destination HTTP reference-provider.
	targetRepo := newMemoryRepository()
	targetRepo.Bootstrap("hosted-proj", "hosted-owner")
	if err := targetRepo.SetMember(ctx, "hosted-proj", "hosted-owner", "hosted-creator", application.RoleCreator); err != nil {
		t.Fatal(err)
	}

	dstProvider := reference.Provider{Directory: filepath.Join(t.TempDir(), "dst-fits")}
	authFn := func(r *http.Request, _ model.Caller) bool {
		return r.Header.Get("Authorization") == "Bearer dst-token"
	}
	mux := http.NewServeMux()
	mux.Handle("POST /v1/import-artifact", reference.ImportHandler(dstProvider, authFn))
	mux.Handle("/", remote.Handler(dstProvider, authFn))
	httpClient := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		return w.Result(), nil
	})}

	dstConns := map[string]remote.Connection{
		"hosted-ref": {
			Endpoint: "https://provider.test",
			Audience: "cadts-hosted",
			Scopes:   map[string]string{"fit": "fit", "mean": "mean", "sample": "sample", "scale": "scale"},
		},
	}
	dstTransport := remote.Transport{
		Connections: dstConns,
		Client:      httpClient,
		Credentials: remote.CredentialFunc(func(context.Context, model.Caller, string, remote.Connection, string) (string, error) {
			return "dst-token", nil
		}),
	}
	artImporter := RemoteArtifactImporter{
		Connections: dstConns,
		Tokens:      map[string]string{"hosted-ref": "dst-token"},
		Backend:     dstTransport,
		Client:      httpClient,
	}

	// Dry-run detects missing mappings, active jobs, and missing target project.
	dryBad, err := ImportLocalWorkspace(ctx, ImportOptions{
		SourceDir:       srcDir,
		TargetProjectID: "missing-proj",
		DryRun:          true,
		TargetRepo:      targetRepo,
		TargetPayloads:  targetRepo.payloads,
	})
	if err != nil {
		t.Fatalf("dry-run should return diagnostics cleanly, got err=%v", err)
	}
	if dryBad.Ready || len(dryBad.ActiveJobs) != 1 || dryBad.ActiveJobs[0] != queuedJob.ID {
		t.Fatalf("expected non-ready dry-run with active job %s, got %+v", queuedJob.ID, dryBad)
	}
	joined := strings.Join(dryBad.Issues, "\n")
	for _, want := range []string{"does not exist", "missing user mapping", "missing connection mapping", "active job"} {
		if !strings.Contains(joined, want) {
			t.Fatalf("expected dry-run issue %q in %q", want, joined)
		}
	}

	// Execute real import skipping the unresolved active job and remapping users + connection.
	resReport, err := ImportLocalWorkspace(ctx, ImportOptions{
		SourceDir:            srcDir,
		TargetProjectID:      "hosted-proj",
		UserMap:              map[string]string{"local-owner": "hosted-owner", "local-creator": "hosted-creator"},
		ConnectionMap:        map[string]string{"reference": "hosted-ref"},
		AvailableConnections: map[string]bool{"hosted-ref": true},
		SkipActiveJobs:       true,
		TargetRepo:           targetRepo,
		TargetPayloads:       targetRepo.payloads,
		Artifacts:            artImporter,
	})
	if err != nil || !resReport.Ready {
		t.Fatalf("ImportLocalWorkspace failed: report=%+v, err=%v", resReport, err)
	}
	if resReport.Twins != 1 || resReport.Datasets != 1 || resReport.Versions != 1 || resReport.Jobs != 2 || resReport.Artifacts != 6 {
		t.Fatalf("unexpected import counts: %+v", resReport)
	}

	// Verify provenance, saved digest/result, and live prediction replay using mapped connection.
	pv, err := targetRepo.ProjectView(ctx, "hosted-proj", "hosted-owner", ProjectQuery{})
	if err != nil || len(pv.Versions) != 1 || pv.Versions[0].Plan.Digest != plan.Digest {
		t.Fatalf("unexpected imported ProjectView: %+v, err=%v", pv, err)
	}
	savedPred, err := targetRepo.GetJob(ctx, "hosted-proj", "hosted-owner", origPredJob.ID)
	if err != nil || !reflect.DeepEqual(savedPred.Result, origJobView.Result) {
		t.Fatalf("imported committed prediction result mismatch: got=%+v want=%+v err=%v", savedPred.Result, origJobView.Result, err)
	}

	_, importedVer, err := targetRepo.GetPredictionInputs(ctx, "hosted-proj", "hosted-owner", twin.ID, ver.ID)
	if err != nil {
		t.Fatal(err)
	}
	if importedVer.Manifest.Initial[0].Handle.ConnectionID != "hosted-ref" {
		t.Fatalf("expected remapped handle connection hosted-ref, got %+v", importedVer.Manifest.Initial[0].Handle)
	}
	replayJob, err := targetRepo.CreatePredictJob(ctx, "hosted-proj", "hosted-owner", twin.ID, importedVer, predInput, SubmissionOptions{})
	if err != nil {
		t.Fatal(err)
	}
	nextJob(t, Runner{Repo: targetRepo, Transport: dstTransport, Engine: testEngine()}, ctx)

	replayed, err := targetRepo.GetJob(ctx, "hosted-proj", "hosted-owner", replayJob.ID)
	if err != nil || !reflect.DeepEqual(replayed.Result, origJobView.Result) {
		t.Fatalf("replayed prediction mismatch: got=%+v want=%+v err=%v", replayed.Result, origJobView.Result, err)
	}
}
