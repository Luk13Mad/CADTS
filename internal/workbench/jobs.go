package workbench

import (
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"strconv"
	"sync"
	"time"

	"github.com/Luk13Mad/cadts/internal/application"
	"github.com/Luk13Mad/cadts/internal/data"
	"github.com/Luk13Mad/cadts/internal/execution"
	"github.com/Luk13Mad/cadts/internal/model"
	"github.com/Luk13Mad/cadts/internal/remote"
	"github.com/Luk13Mad/cadts/internal/telemetry"
)

// Runner claims queued jobs from Repo, renews leases while enforcing current
// authorization, enforces per-connection concurrency and bounded transient retries,
// executes training/prediction via Engine and Transport, and publishes results
// through fenced writes.
type Runner struct {
	Repo               WorkerRepository
	Transport          remote.Backend
	Engine             execution.Engine
	WorkerID           string
	Workers            int
	ReplicateWorkers   int
	PerConnectionLimit int
	MaxRetries         int
	RetryBaseDelay     time.Duration
	RetryMaxDelay      time.Duration
	LeaseTTL           time.Duration
	HeartbeatInterval  time.Duration
	PollInterval       time.Duration
	ProviderNamespaces map[string]string
	Telemetry          *telemetry.Recorder
}

type connectionLimiter struct {
	limit int
	mu    sync.Mutex
	sems  map[string]chan struct{}
}

func newConnectionLimiter(limit int) *connectionLimiter {
	return &connectionLimiter{
		limit: limit,
		sems:  make(map[string]chan struct{}),
	}
}

func (l *connectionLimiter) acquire(ctx context.Context, connID string) (func(), error) {
	if l == nil || l.limit <= 0 {
		return func() {}, nil
	}
	l.mu.Lock()
	ch := l.sems[connID]
	if ch == nil {
		ch = make(chan struct{}, l.limit)
		l.sems[connID] = ch
	}
	l.mu.Unlock()

	select {
	case ch <- struct{}{}:
		return func() { <-ch }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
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

func (r Runner) perConnectionLimit() int {
	if r.PerConnectionLimit < 0 {
		return 0
	}
	if r.PerConnectionLimit > 0 {
		return r.PerConnectionLimit
	}
	return 4
}

func (r Runner) maxRetries() int {
	if r.MaxRetries < 0 {
		return 0
	}
	if r.MaxRetries > 0 {
		return r.MaxRetries
	}
	return 3
}

func (r Runner) retryBaseDelay() time.Duration {
	if r.RetryBaseDelay > 0 {
		return r.RetryBaseDelay
	}
	return 500 * time.Millisecond
}

func (r Runner) retryMaxDelay() time.Duration {
	if r.RetryMaxDelay > 0 {
		return r.RetryMaxDelay
	}
	return 30 * time.Second
}

func (r Runner) backoffDelay(retryCount int, retryAfter time.Duration) time.Duration {
	base := r.retryBaseDelay()
	maxDelay := max(r.retryMaxDelay(), base)
	shift := min(max(retryCount, 0), 20)
	delay := base << shift
	if delay <= 0 || delay > maxDelay {
		delay = maxDelay
	}
	if retryAfter > delay {
		delay = min(retryAfter, maxDelay)
	}
	return delay
}

func classifyRetryable(err error) (bool, time.Duration) {
	if err == nil ||
		errors.Is(err, remote.ErrReauthorization) ||
		errors.Is(err, application.ErrForbidden) ||
		errors.Is(err, model.ErrInvalidInput) ||
		errors.Is(err, model.ErrNotFound) ||
		errors.Is(err, model.ErrConflict) ||
		errors.Is(err, ErrStaleJob) ||
		errors.Is(err, context.Canceled) {
		return false, 0
	}
	var pe *remote.ProviderError
	if errors.As(err, &pe) && pe.Retryable {
		return true, pe.RetryAfter
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true, 0
	}
	return false, 0
}

func (r Runner) Start(ctx context.Context) func() {
	return r.StartDrainable(ctx, ctx)
}

// StartDrainable separates admission (admitCtx) from active-job execution
// (runCtx) so termination stops claiming new jobs immediately while active
// jobs finish and keep their leases renewed until runCtx cancels.
func (r Runner) StartDrainable(admitCtx, runCtx context.Context) func() {
	admitCtx, cancelAdmit := context.WithCancel(admitCtx)
	runCtx, cancelRun := context.WithCancel(runCtx)
	var workers sync.WaitGroup
	workerID := r.workerID()
	leaseTTL := r.leaseTTL()
	pollInterval := r.pollInterval()
	limiter := newConnectionLimiter(r.perConnectionLimit())
	for range max(r.Workers, 1) {
		workers.Go(func() {
			for {
				if admitCtx.Err() != nil || runCtx.Err() != nil {
					return
				}
				job, err := r.Repo.ClaimJob(admitCtx, workerID, leaseTTL)
				switch {
				case err == nil:
					r.runWithLimiter(runCtx, job, limiter)
					continue
				case !errors.Is(err, ErrNoJob):
					if admitCtx.Err() == nil {
						log.Printf("claim job: %v", err)
					}
					select {
					case <-admitCtx.Done():
						return
					case <-runCtx.Done():
						return
					case <-time.After(pollInterval):
					}
					continue
				}
				ready := r.Repo.WaitForJob(admitCtx)
				if ready == nil {
					select {
					case <-admitCtx.Done():
						return
					case <-runCtx.Done():
						return
					case <-time.After(pollInterval):
					}
					continue
				}
				select {
				case <-admitCtx.Done():
					return
				case <-runCtx.Done():
					return
				case <-ready:
				case <-time.After(pollInterval):
				}
			}
		})
	}
	return func() { cancelAdmit(); cancelRun(); workers.Wait() }
}

func (r Runner) run(ctx context.Context, job Job) {
	r.runWithLimiter(ctx, job, newConnectionLimiter(r.perConnectionLimit()))
}

func (r Runner) runWithLimiter(ctx context.Context, job Job, limiter *connectionLimiter) {
	started := time.Now()
	attemptID := strconv.FormatUint(job.Attempt, 10)
	takeover := job.Attempt > uint64(job.RetryCount+1)
	var queueAge time.Duration
	if !job.NextEligibleAt.IsZero() && started.After(job.NextEligibleAt) {
		queueAge = started.Sub(job.NextEligibleAt)
	}
	r.Telemetry.RecordJobClaim(job.Kind, job.ProjectID, job.ID, attemptID, takeover, queueAge)
	r.Telemetry.AddActiveWorkers(1)
	defer r.Telemetry.AddActiveWorkers(-1)

	jobCtx, cancel := context.WithCancel(remote.WithJobCorrelation(ctx, job.ID, attemptID))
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
					return
				}
				r.Telemetry.RecordLeaseRenewal()
			}
		}
	}()
	guarded := &jobTransport{
		runner:    r,
		job:       job,
		limiter:   limiter,
		lastCheck: time.Now(),
		scales:    make(map[model.FitHandle]map[string]float64),
	}
	caller := model.Caller{ProjectID: job.ProjectID, UserID: job.UserID}
	var outcome JobOutcome
	if err := r.Repo.RenewJob(jobCtx, job, workerID, leaseTTL); err != nil {
		outcome.Err = err
	} else {
		r.Telemetry.RecordLeaseRenewal()
		guarded.markChecked()
		if job.Kind == "train" {
			outcome.Version, outcome.Err = r.train(jobCtx, job, caller, guarded)
		} else {
			outcome.Result, outcome.Err = r.predict(jobCtx, job, caller, guarded)
		}
	}
	jobCancelledByLeaseOrUser := jobCtx.Err() != nil && ctx.Err() == nil
	cancel()
	<-done
	if ctx.Err() != nil {
		return // shutdown drain: allow lease expiry so another worker reclaims cleanly
	}
	terminalStatus := success
	errMsg := ""
	if outcome.Err != nil {
		errMsg = outcome.Err.Error()
		terminalStatus = failed
		switch {
		case jobCancelledByLeaseOrUser:
			terminalStatus = canceled
		case errors.Is(outcome.Err, remote.ErrReauthorization):
			terminalStatus = waiting
			r.Telemetry.RecordAuthWait(job.Kind, job.ProjectID, job.ID, attemptID, "", errMsg)
			r.Telemetry.AuditEvent(ctx, "provider_auth", "denied", job.ProjectID, job.UserID, job.ID, errMsg)
		case errors.Is(outcome.Err, application.ErrForbidden):
			r.Telemetry.AuditEvent(ctx, "project_access", "denied", job.ProjectID, job.UserID, job.ID, errMsg)
		default:
			var pe *remote.ProviderError
			if errors.As(outcome.Err, &pe) && pe.StatusCode == 403 {
				r.Telemetry.AuditEvent(ctx, "provider_access", "denied", job.ProjectID, job.UserID, job.ID, errMsg)
			}
			if retryable, retryAfter := classifyRetryable(outcome.Err); retryable && job.RetryCount < r.maxRetries() {
				terminalStatus = "retry_scheduled"
				outcome.RetryAt = time.Now().Add(r.backoffDelay(job.RetryCount, retryAfter))
				r.Telemetry.RecordRetry(job.Kind, job.ProjectID, job.ID, attemptID, "", errMsg)
			}
		}
	}
	r.Telemetry.RecordJobComplete(job.Kind, job.ProjectID, job.ID, attemptID, terminalStatus, time.Since(started), errMsg)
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
	if len(r.ProviderNamespaces) > 0 {
		ns := make(map[string]string)
		for _, mapping := range job.Train.Mappings {
			if configured, ok := r.ProviderNamespaces[mapping.Connection]; ok && configured != "" {
				ns[mapping.Connection] = configured
			}
		}
		if len(ns) > 0 {
			manifest.Namespaces = ns
		}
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
	if err := verifyManifestNamespaces(version.Manifest, r.ProviderNamespaces); err != nil {
		return nil, err
	}
	provider, err := model.IntervalsForCaller(caller, transport)
	if err != nil {
		return nil, err
	}
	ops := execution.DefaultOperations()
	if input.Level != 0 {
		var progMu sync.Mutex
		var lastReport time.Time
		minGap := min(r.heartbeatInterval(), 500*time.Millisecond)
		if r.heartbeatInterval() < time.Second {
			minGap = 0
		}
		result, err := resolveEngine(r.Engine).PredictInterval(ctx, version.Manifest, input.Inputs, input.Targets, execution.IntervalOptions{
			Provider: provider, Operations: ops, ReplicateWorkers: r.ReplicateWorkers,
			Level: input.Level, Seed: input.Seed,
			OnReplicate: func(completed int) {
				if minGap > 0 && completed < job.Total {
					progMu.Lock()
					if time.Since(lastReport) < minGap {
						progMu.Unlock()
						return
					}
					lastReport = time.Now()
					progMu.Unlock()
				}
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
	runner    Runner
	job       Job
	limiter   *connectionLimiter
	checkMu   sync.Mutex
	lastCheck time.Time
	scalesMu  sync.Mutex
	scales    map[model.FitHandle]map[string]float64
}

func (t *jobTransport) markChecked() {
	t.checkMu.Lock()
	t.lastCheck = time.Now()
	t.checkMu.Unlock()
}

func (t *jobTransport) check(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	t.checkMu.Lock()
	defer t.checkMu.Unlock()
	if time.Since(t.lastCheck) < t.runner.heartbeatInterval() {
		return nil
	}
	if err := t.runner.Repo.RenewJob(ctx, t.job, t.runner.workerID(), t.runner.leaseTTL()); err != nil {
		return err
	}
	t.lastCheck = time.Now()
	return nil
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
	release, err := t.limiter.acquire(ctx, req.Recipe.ConnectionID)
	if err != nil {
		return model.FitHandle{}, err
	}
	fit, err := t.runner.Transport.Fit(ctx, caller, req)
	release()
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
	release, err := t.limiter.acquire(ctx, fit.ConnectionID)
	if err != nil {
		return data.Batch{}, err
	}
	defer release()
	return t.runner.Transport.Mean(ctx, c, fit, inputs)
}

func (t *jobTransport) SampleObserved(ctx context.Context, c model.Caller, fit model.FitHandle, inputs data.Batch, seed uint64) (data.Batch, error) {
	if err := t.check(ctx); err != nil {
		return data.Batch{}, err
	}
	release, err := t.limiter.acquire(ctx, fit.ConnectionID)
	if err != nil {
		return data.Batch{}, err
	}
	defer release()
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
	release, err := t.limiter.acquire(ctx, fit.ConnectionID)
	if err != nil {
		return nil, err
	}
	scales, err := t.runner.Transport.ResidualScales(ctx, c, fit)
	release()
	if err != nil {
		return nil, err
	}
	t.scalesMu.Lock()
	t.scales[fit] = maps.Clone(scales)
	t.scalesMu.Unlock()
	return scales, nil
}
