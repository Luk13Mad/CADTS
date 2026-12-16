package workbench

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/Luk13Mad/cadts/internal/application"
	"github.com/Luk13Mad/cadts/internal/data"
	"github.com/Luk13Mad/cadts/internal/execution"
	"github.com/Luk13Mad/cadts/internal/model"
	"github.com/Luk13Mad/cadts/internal/process"
	"github.com/Luk13Mad/cadts/internal/reference"
)

// VerifyPayloadStoreContract checks the immutability, integrity verification,
// deletion, and optional listing invariants of a PayloadStore implementation.
func VerifyPayloadStoreContract(t testing.TB, ps PayloadStore) {
	t.Helper()
	ctx := t.Context()
	dataA := []byte(`{"x":[1,2,3]}`)
	ref, err := ps.Put(ctx, "proj", "dataset", "ds-1", dataA)
	if err != nil {
		t.Fatal(err)
	}
	got, err := ps.Get(ctx, ref)
	if err != nil || string(got) != string(dataA) {
		t.Fatalf("Get mismatch: %q, %v", got, err)
	}
	// Idempotent repeat Put returns an identical reference.
	ref2, err := ps.Put(ctx, "proj", "dataset", "ds-1", dataA)
	if err != nil || ref2 != ref {
		t.Fatalf("idempotent Put mismatch: %+v vs %+v, %v", ref2, ref, err)
	}
	// Different content under the same immutable key must fail with ErrConflict.
	if _, err := ps.Put(ctx, "proj", "dataset", "ds-1", []byte(`{"x":[9]}`)); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict, got %v", err)
	}
	// Tampered checksum or size rejected on Get.
	badRef := ref
	badRef.SHA256 = "0000"
	if _, err := ps.Get(ctx, badRef); err == nil {
		t.Fatal("expected checksum mismatch error")
	}
	if lps, ok := ps.(ListablePayloadStore); ok {
		if _, err := ps.Put(ctx, "proj", "dataset", "ds-2", []byte(`{"x":[4]}`)); err != nil {
			t.Fatal(err)
		}
		objs, err := lps.List(ctx, "proj/dataset/")
		if err != nil {
			t.Fatal(err)
		}
		if len(objs) < 2 {
			t.Fatalf("expected at least 2 listed objects under proj/dataset/, got %+v", objs)
		}
		if err := ps.Delete(ctx, PayloadRef{Key: "proj/dataset/ds-2.json"}); err != nil {
			t.Fatal(err)
		}
	}
	// Delete removes blob and subsequent Get returns ErrNotFound.
	if err := ps.Delete(ctx, ref); err != nil {
		t.Fatal(err)
	}
	if _, err := ps.Get(ctx, ref); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound after Delete, got %v", err)
	}
}

// VerifyRepositoryContract exercises the shared authorization, concurrency,
// pagination, consumer isolation, and worker-leasing invariants of an
// APIRepository + WorkerRepository pair.
func VerifyRepositoryContract(t testing.TB, newRepo func(t testing.TB) (APIRepository, WorkerRepository, func(projectID, userID string))) {
	t.Helper()
	api, worker, bootstrap := newRepo(t)
	bootstrap("proj", "owner1")
	ctx := context.Background()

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

	// CreateProject creates a new project with caller as Owner.
	createdProj, err := api.CreateProject(ctx, "owner1", "Second workspace")
	if err != nil || createdProj.Role != application.RoleOwner || createdProj.Name != "Second workspace" {
		t.Fatalf("CreateProject unexpected: %+v, %v", createdProj, err)
	}
	if _, err := api.CreateProject(ctx, "owner1", "   "); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected ErrInvalid for blank project name, got %v", err)
	}

	// Membership setup, ListMembers (Owner-only), and ListProjects.
	if err := api.SetMember(ctx, "proj", "owner1", "creator1", application.RoleCreator); err != nil {
		t.Fatal(err)
	}
	if err := api.SetMember(ctx, "proj", "owner1", "consumer1", application.RoleConsumer); err != nil {
		t.Fatal(err)
	}
	if err := api.SetMember(ctx, "proj", "owner1", "consumer2", application.RoleConsumer); err != nil {
		t.Fatal(err)
	}
	if err := api.SetMember(ctx, "proj", "owner1", "owner1", application.RoleConsumer); err == nil {
		t.Fatal("expected error demoting sole owner")
	}
	members, err := api.ListMembers(ctx, "proj", "owner1")
	if err != nil || len(members) != 4 {
		t.Fatalf("unexpected ListMembers for owner: %+v, %v", members, err)
	}
	if _, err := api.ListMembers(ctx, "proj", "creator1"); !errors.Is(err, application.ErrForbidden) {
		t.Fatalf("expected ErrForbidden for creator ListMembers, got %v", err)
	}
	if _, err := api.ListMembers(ctx, "proj", "consumer1"); !errors.Is(err, application.ErrForbidden) {
		t.Fatalf("expected ErrForbidden for consumer ListMembers, got %v", err)
	}
	projs, err := api.ListProjects(ctx, "creator1")
	if err != nil || len(projs) != 1 || projs[0].Role != application.RoleCreator {
		t.Fatalf("unexpected ListProjects: %+v, %v", projs, err)
	}

	// SaveTwin + stale revision conflict + Consumer forbidden.
	if _, err := api.SaveTwin(ctx, "proj", "consumer1", "", "nope", spec, 0); !errors.Is(err, application.ErrForbidden) {
		t.Fatalf("expected forbidden for consumer SaveTwin, got %v", err)
	}
	twin, err := api.SaveTwin(ctx, "proj", "creator1", "", "Twin 1", spec, 0)
	if err != nil || twin.Revision != 1 {
		t.Fatalf("SaveTwin failed: %+v, %v", twin, err)
	}
	if _, err := api.SaveTwin(ctx, "proj", "creator1", twin.ID, "Twin 1b", spec, 0); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict on stale revision, got %v", err)
	}
	twin2, err := api.SaveTwin(ctx, "proj", "owner1", twin.ID, "Twin 1 updated", spec, 1)
	if err != nil || twin2.Revision != 2 {
		t.Fatalf("SaveTwin revision bump failed: %+v, %v", twin2, err)
	}
	// Stale client still holding revision 1 sees ErrConflict.
	if _, err := api.SaveTwin(ctx, "proj", "creator1", twin.ID, "Twin 1 stale", spec, 1); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict on concurrent revision 1 update, got %v", err)
	}

	// SaveDataset + GetDataset hydration.
	ds, err := api.SaveDataset(ctx, "proj", "creator1", Dataset{
		Name: "obs",
		Tables: data.Dataset{
			"t": {IDs: []string{"a", "b", "c"}, Columns: []data.Column{{Name: "x", Values: []float64{1, 2, 3}}, {Name: "y", Values: []float64{2, 4, 6}}}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	loadedDS, err := api.GetDataset(ctx, "proj", "creator1", ds.ID)
	if err != nil || len(loadedDS.Tables["t"].IDs) != 3 {
		t.Fatalf("GetDataset hydration failed: %+v, %v", loadedDS, err)
	}
	if _, err := api.GetDataset(ctx, "proj", "consumer1", ds.ID); !errors.Is(err, application.ErrForbidden) {
		t.Fatalf("expected consumer GetDataset to be forbidden, got %v", err)
	}

	// Create two training jobs so we also verify multi-version & multi-job pagination.
	trainInput := TrainInput{
		DatasetID:      ds.ID,
		ExternalInputs: map[string]data.ColumnRef{"x": {Table: "t", Column: "x"}},
		Mappings: []Mapping{{
			Binding: model.Binding{Stage: "stage", Model: "fit"}, BatchIDs: []string{"a", "b", "c"},
			Responses: map[string]data.ColumnRef{"y": {Table: "t", Column: "y"}}, Connection: "reference",
		}},
		RootSeed: 1, Replicates: 2,
	}
	var versionIDs []string
	for idx := range 2 {
		jv, err := api.CreateTrainJob(ctx, "proj", "creator1", twin.ID, plan, trainInput, SubmissionOptions{})
		if err != nil || jv.Status != StatusQueued {
			t.Fatalf("CreateTrainJob #%d failed: %+v, %v", idx, jv, err)
		}
		if idx == 0 {
			// Active/queued job prevents twin deletion and dataset deletion.
			if err := api.DeleteTwin(ctx, "proj", "creator1", twin.ID); !errors.Is(err, ErrConflict) {
				t.Fatalf("expected ErrConflict deleting twin with queued job, got %v", err)
			}
		}
		claimed, err := worker.ClaimJob(ctx, "worker-a", time.Minute)
		if err != nil || claimed.ID != jv.ID || claimed.Attempt != 1 || claimed.WorkerID != "worker-a" {
			t.Fatalf("ClaimJob #%d unexpected: %+v, %v", idx, claimed, err)
		}
		if err := worker.RenewJob(ctx, claimed, "worker-b", time.Minute); !errors.Is(err, ErrStaleJob) {
			t.Fatalf("expected ErrStaleJob for wrong worker, got %v", err)
		}
		if err := worker.RenewJob(ctx, claimed, "worker-a", time.Minute); err != nil {
			t.Fatal(err)
		}
		h := model.FitHandle{ConnectionID: "reference", ID: fmt.Sprintf("fit-%d", idx)}
		if err := worker.RecordFitCheckpoint(ctx, claimed, "req-1", h, "fit linear"); err != nil {
			t.Fatal(err)
		}
		gotH, ok, err := worker.GetFitCheckpoint(ctx, claimed, "req-1")
		if err != nil || !ok || gotH != h {
			t.Fatalf("checkpoint mismatch: got=%+v ok=%v err=%v", gotH, ok, err)
		}
		if err := api.DeleteDataset(ctx, "proj", "creator1", ds.ID); !errors.Is(err, ErrConflict) {
			t.Fatalf("expected ErrConflict deleting dataset in active job, got %v", err)
		}
		manifest := execution.Manifest{
			Version: "v1", RunID: claimed.ID, DatasetID: ds.ID, Plan: plan, SeedVersion: "sha256/v1",
			Cohorts:        []execution.BindingCohort{{Binding: model.Binding{Stage: "stage", Model: "fit"}, BatchIDs: []string{"a", "b", "c"}}},
			Initial:        []execution.BindingFit{{Binding: model.Binding{Stage: "stage", Model: "fit"}, Handle: h}},
			ReplicateCount: 0,
		}
		err = worker.CompleteJob(ctx, claimed, JobOutcome{
			Version: &Version{ID: claimed.ID, ProjectID: "proj", TwinID: twin.ID, Revision: twin2.Revision, DatasetID: ds.ID, Manifest: manifest},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := worker.CompleteJob(ctx, claimed, JobOutcome{Err: errors.New("late")}); !errors.Is(err, ErrStaleJob) {
			t.Fatalf("expected ErrStaleJob on second CompleteJob, got %v", err)
		}
		versionIDs = append(versionIDs, claimed.ID)
	}

	// Consumer isolation: consumer1 vs consumer2 prediction jobs.
	_, ver, err := api.GetPredictionInputs(ctx, "proj", "consumer1", twin.ID, versionIDs[1])
	if err != nil || ver.ID != versionIDs[1] {
		t.Fatalf("GetPredictionInputs failed: %+v, %v", ver, err)
	}
	predInput := PredictInput{
		VersionID: ver.ID,
		Inputs:    data.Batch{IDs: []string{"s1"}, Columns: []data.Column{{Name: "x", Values: []float64{2}}}},
		Targets:   []process.PortRef{{Stage: "stage", Port: "y"}},
	}
	c1Job, err := api.CreatePredictJob(ctx, "proj", "consumer1", twin.ID, ver, predInput, SubmissionOptions{})
	if err != nil {
		t.Fatal(err)
	}
	// Duplicate submission with matching IdempotencyKey + digest returns the original job.
	idempOpts := SubmissionOptions{IdempotencyKey: "pred-k1", RequestDigest: "digest-1"}
	firstSub, err := api.CreatePredictJob(ctx, "proj", "creator1", twin.ID, ver, predInput, idempOpts)
	if err != nil {
		t.Fatal(err)
	}
	dupSub, err := api.CreatePredictJob(ctx, "proj", "creator1", twin.ID, ver, predInput, idempOpts)
	if err != nil || dupSub.ID != firstSub.ID {
		t.Fatalf("expected idempotent submission to return %q, got %+v err=%v", firstSub.ID, dupSub, err)
	}
	// Reusing the same IdempotencyKey with a different digest returns ErrConflict.
	if _, err := api.CreatePredictJob(ctx, "proj", "creator1", twin.ID, ver, predInput, SubmissionOptions{IdempotencyKey: "pred-k1", RequestDigest: "digest-2"}); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict on idempotency digest mismatch, got %v", err)
	}
	// Same key under a different action (train) is scoped independently and allowed.
	otherActionSub, err := api.CreateTrainJob(ctx, "proj", "creator1", twin.ID, plan, trainInput, SubmissionOptions{IdempotencyKey: "pred-k1", RequestDigest: "digest-train"})
	if err != nil || otherActionSub.ID == firstSub.ID {
		t.Fatalf("expected independent train job for same key across action, got %+v err=%v", otherActionSub, err)
	}
	if _, err := api.CancelJob(ctx, "proj", "creator1", firstSub.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := api.CancelJob(ctx, "proj", "creator1", otherActionSub.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := api.GetJob(ctx, "proj", "consumer2", c1Job.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("consumer2 must not inspect consumer1 job, got %v", err)
	}
	if _, err := api.CancelJob(ctx, "proj", "consumer2", c1Job.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("consumer2 must not cancel consumer1 job, got %v", err)
	}
	c2View, err := api.ProjectView(ctx, "proj", "consumer2", ProjectQuery{})
	if err != nil || len(c2View.Jobs) != 0 || len(c2View.Datasets) != 0 || len(c2View.Versions) != 2 {
		t.Fatalf("unexpected consumer2 ProjectView: %+v, %v", c2View, err)
	}

	// Complete consumer1's prediction job and verify consumer2 still cannot see the result.
	claimedPred, err := worker.ClaimJob(ctx, "worker-a", time.Minute)
	if err != nil || claimedPred.ID != c1Job.ID {
		t.Fatalf("ClaimJob predict unexpected: %+v, %v", claimedPred, err)
	}
	err = worker.CompleteJob(ctx, claimedPred, JobOutcome{
		Result: &execution.IntervalPrediction{
			Prediction: execution.Prediction{
				IDs:     []string{"s1"},
				Outputs: []execution.Output{{Port: process.PortRef{Stage: "stage", Port: "y"}, Values: []float64{4}}},
			},
			Method: "initial-mean/v1",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if gotPred, err := api.GetJob(ctx, "proj", "consumer1", c1Job.ID); err != nil || gotPred.Result == nil || len(gotPred.Result.Outputs) != 1 {
		t.Fatalf("consumer1 GetJob failed: %+v, %v", gotPred, err)
	}
	if _, err := api.GetJob(ctx, "proj", "consumer2", c1Job.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("consumer2 must not read consumer1 completed prediction, got %v", err)
	}

	// Owner sees all 5 jobs and can paginate both jobs and versions deterministically.
	page1, err := api.ProjectView(ctx, "proj", "owner1", ProjectQuery{JobsLimit: 3, VersionsLimit: 1})
	if err != nil || page1.TotalJobs != 5 || len(page1.Jobs) != 3 || page1.NextJobsCursor == "" || page1.TotalVersions != 2 || len(page1.Versions) != 1 || page1.NextVersionsCursor == "" {
		t.Fatalf("unexpected page1: %+v, %v", page1, err)
	}
	page2, err := api.ProjectView(ctx, "proj", "owner1", ProjectQuery{
		JobsLimit: 3, JobsCursor: page1.NextJobsCursor,
		VersionsLimit: 1, VersionsCursor: page1.NextVersionsCursor,
	})
	if err != nil || len(page2.Jobs) != 2 || page2.NextJobsCursor != "" || len(page2.Versions) != 1 || page2.NextVersionsCursor != "" {
		t.Fatalf("unexpected page2: %+v, %v", page2, err)
	}
	if page2.Jobs[0].ID == page1.Jobs[0].ID || page2.Jobs[0].ID == page1.Jobs[1].ID {
		t.Fatalf("job pagination overlapped across pages")
	}
	if page2.Versions[0].ID == page1.Versions[0].ID {
		t.Fatalf("version pagination overlapped across pages")
	}

	// Clean up twin then dataset.
	if err := api.DeleteTwin(ctx, "proj", "creator1", twin.ID); err != nil {
		t.Fatal(err)
	}
	if err := api.DeleteDataset(ctx, "proj", "creator1", ds.ID); err != nil {
		t.Fatal(err)
	}
}
