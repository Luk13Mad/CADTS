package workbench

import (
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"sync"
	"time"

	"github.com/Luk13Mad/cadts/internal/data"
	"github.com/Luk13Mad/cadts/internal/execution"
	"github.com/Luk13Mad/cadts/internal/model"
	"github.com/Luk13Mad/cadts/internal/remote"
)

// Runner claims queued jobs from Repo, renews leases while enforcing current
// authorization, executes training/prediction via Engine and Transport, and
// publishes results through fenced writes.
type Runner struct {
	Repo              WorkerRepository
	Transport         remote.Backend
	Engine            execution.Engine
	WorkerID          string
	Workers           int
	ReplicateWorkers  int
	LeaseTTL          time.Duration
	HeartbeatInterval time.Duration
	PollInterval      time.Duration
}

func (r Runner) workerID() string {
	if r.WorkerID != "" {
		return r.WorkerID
	}
	return "local-worker"
}

func (r Runner) leaseTTL() time.Duration {
	if r.LeaseTTL > 0 {
		return r.LeaseTTL
	}
	return 30 * time.Second
}

func (r Runner) heartbeatInterval() time.Duration {
	if r.HeartbeatInterval > 0 {
		return r.HeartbeatInterval
	}
	return 100 * time.Millisecond
}

func (r Runner) pollInterval() time.Duration {
	if r.PollInterval > 0 {
		return r.PollInterval
	}
	return 150 * time.Millisecond
}

func (r Runner) Start(ctx context.Context) func() {
	ctx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	workerID := r.workerID()
	leaseTTL := r.leaseTTL()
	pollInterval := r.pollInterval()
	for range max(r.Workers, 1) {
		workers.Go(func() {
			for {
				if ctx.Err() != nil {
					return
				}
				job, err := r.Repo.ClaimJob(ctx, workerID, leaseTTL)
				switch {
				case err == nil:
					r.run(ctx, job)
					continue
				case !errors.Is(err, ErrNoJob):
					log.Printf("claim job: %v", err)
					select {
					case <-ctx.Done():
						return
					case <-time.After(pollInterval):
					}
					continue
				}
				ready := r.Repo.WaitForJob(ctx)
				if ready == nil {
					select {
					case <-ctx.Done():
						return
					case <-time.After(pollInterval):
					}
					continue
				}
				select {
				case <-ctx.Done():
					return
				case <-ready:
				case <-time.After(pollInterval):
				}
			}
		})
	}
	return func() { cancel(); workers.Wait() }
}

func (r Runner) run(ctx context.Context, job Job) {
	jobCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	workerID := r.workerID()
	leaseTTL := r.leaseTTL()
	heartbeat := r.heartbeatInterval()
	go func() {
		defer close(done)
		ticker := time.NewTicker(heartbeat)
		defer ticker.Stop()
		for {
			select {
			case <-jobCtx.Done():
				return
			case <-ticker.C:
				if err := r.Repo.RenewJob(jobCtx, job, workerID, leaseTTL); err != nil {
					cancel()
				}
			}
		}
	}()
	guarded := &jobTransport{
		runner: r, job: job,
		scales: make(map[model.FitHandle]map[string]float64),
	}
	caller := model.Caller{ProjectID: job.ProjectID, UserID: job.UserID}
	var outcome JobOutcome
	if err := r.Repo.RenewJob(jobCtx, job, workerID, leaseTTL); err != nil {
		outcome.Err = err
	} else if job.Kind == "train" {
		outcome.Version, outcome.Err = r.train(jobCtx, job, caller, guarded)
	} else {
		outcome.Result, outcome.Err = r.predict(jobCtx, job, caller, guarded)
	}
	cancel()
	<-done
	if ctx.Err() != nil {
		return // reopen durable store on next startup/worker to recover
	}
	if err := r.Repo.CompleteJob(ctx, job, outcome); err != nil && !errors.Is(err, ErrStaleJob) {
		log.Printf("finish job %s: %v", job.ID, err)
	}
}

func (r Runner) train(ctx context.Context, job Job, caller model.Caller, transport *jobTransport) (*Version, error) {
	dataset, err := r.Repo.LoadDataset(ctx, job.ProjectID, job.Train.DatasetID)
	if err != nil {
		return nil, err
	}
	provider, err := model.TrainingForCaller(caller, transport)
	if err != nil {
		return nil, err
	}
	request := trainingRequest(job.ID, dataset, *job.Train)
	manifest, err := resolveEngine(r.Engine).Train(ctx, job.Plan, request, execution.TrainOptions{
		Provider: provider, Operations: execution.DefaultOperations(), ReplicateWorkers: r.ReplicateWorkers,
	})
	if err != nil {
		return nil, err
	}
	return &Version{
		ID: job.ID, ProjectID: job.ProjectID, TwinID: job.TwinID,
		Revision: job.Revision, DatasetID: dataset.ID, Manifest: manifest,
	}, nil
}

func trainingRequest(runID string, dataset Dataset, input TrainInput) execution.TrainingRequest {
	request := execution.TrainingRequest{
		RunID: runID, DatasetID: dataset.ID, Dataset: dataset.Tables,
		ExternalInputs: input.ExternalInputs, RootSeed: input.RootSeed, Replicates: input.Replicates,
		Bindings: make(map[model.Binding]execution.TrainingBinding), Connections: make(map[model.Binding]string),
	}
	for _, mapping := range input.Mappings {
		request.Bindings[mapping.Binding] = execution.TrainingBinding{BatchIDs: mapping.BatchIDs, Responses: mapping.Responses}
		request.Connections[mapping.Binding] = mapping.Connection
	}
	return request
}

func (r Runner) predict(ctx context.Context, job Job, caller model.Caller, transport *jobTransport) (*execution.IntervalPrediction, error) {
	input := job.Predict
	version, err := r.Repo.LoadVersion(ctx, job.ProjectID, input.VersionID)
	if err != nil {
		return nil, err
	}
	provider, err := model.IntervalsForCaller(caller, transport)
	if err != nil {
		return nil, err
	}
	ops := execution.DefaultOperations()
	if input.Level != 0 {
		result, err := resolveEngine(r.Engine).PredictInterval(ctx, version.Manifest, input.Inputs, input.Targets, execution.IntervalOptions{
			Provider: provider, Operations: ops, ReplicateWorkers: r.ReplicateWorkers,
			Level: input.Level, Seed: input.Seed,
			OnReplicate: func(completed int) {
				_ = r.Repo.RecordProgress(ctx, job, completed, "predict")
			},
		})
		if err != nil {
			return nil, err
		}
		return &result, nil
	}
	point, err := version.Manifest.Predict(ctx, execution.Executor{Provider: provider, Operations: ops}, input.Inputs, input.Targets)
	if err != nil {
		return nil, err
	}
	return &execution.IntervalPrediction{Prediction: point, Method: "initial-mean/v1"}, nil
}

type jobTransport struct {
	runner   Runner
	job      Job
	scalesMu sync.Mutex
	scales   map[model.FitHandle]map[string]float64
}

func (t *jobTransport) check(ctx context.Context) error {
	return t.runner.Repo.RenewJob(ctx, t.job, t.runner.workerID(), t.runner.leaseTTL())
}

func (t *jobTransport) Fit(ctx context.Context, caller model.Caller, req model.FitRequest) (model.FitHandle, error) {
	cached, ok, err := t.runner.Repo.GetFitCheckpoint(ctx, t.job, req.RequestID)
	if err != nil {
		return model.FitHandle{}, err
	}
	if ok {
		if cached.ConnectionID != req.Recipe.ConnectionID {
			return model.FitHandle{}, fmt.Errorf("checkpoint has an incompatible connection")
		}
		return cached, nil
	}
	fit, err := t.runner.Transport.Fit(ctx, caller, req)
	if err != nil {
		return model.FitHandle{}, err
	}
	if err := fit.Validate(); err != nil {
		return model.FitHandle{}, err
	}
	if fit.ConnectionID != req.Recipe.ConnectionID {
		return model.FitHandle{}, fmt.Errorf("provider returned a handle for a different connection")
	}
	if err := ctx.Err(); err != nil {
		return model.FitHandle{}, err
	}
	err = t.runner.Repo.RecordFitCheckpoint(ctx, t.job, req.RequestID, fit, "fit "+req.Recipe.Reference)
	return fit, err
}

func (t *jobTransport) Mean(ctx context.Context, c model.Caller, fit model.FitHandle, inputs data.Batch) (data.Batch, error) {
	if err := t.check(ctx); err != nil {
		return data.Batch{}, err
	}
	return t.runner.Transport.Mean(ctx, c, fit, inputs)
}

func (t *jobTransport) SampleObserved(ctx context.Context, c model.Caller, fit model.FitHandle, inputs data.Batch, seed uint64) (data.Batch, error) {
	if err := t.check(ctx); err != nil {
		return data.Batch{}, err
	}
	return t.runner.Transport.SampleObserved(ctx, c, fit, inputs, seed)
}

func (t *jobTransport) ResidualScales(ctx context.Context, c model.Caller, fit model.FitHandle) (map[string]float64, error) {
	if err := t.check(ctx); err != nil {
		return nil, err
	}
	t.scalesMu.Lock()
	cached, ok := t.scales[fit]
	t.scalesMu.Unlock()
	if ok {
		return maps.Clone(cached), nil
	}
	scales, err := t.runner.Transport.ResidualScales(ctx, c, fit)
	if err != nil {
		return nil, err
	}
	t.scalesMu.Lock()
	t.scales[fit] = maps.Clone(scales)
	t.scalesMu.Unlock()
	return scales, nil
}
