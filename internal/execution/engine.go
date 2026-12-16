package execution

import (
	"context"
	"errors"
	"sync"

	"github.com/Luk13Mad/cadts/internal/data"
	"github.com/Luk13Mad/cadts/internal/model"
	"github.com/Luk13Mad/cadts/internal/process"
)

// ErrEngineUnavailable is returned when training or interval prediction is
// requested without a registered execution engine.
var ErrEngineUnavailable = errors.New("execution engine is not installed")

// TrainingBinding chooses the ordered cohort and observed response columns
// for one model invocation. Response keys are stage output ports.
type TrainingBinding struct {
	BatchIDs  []string
	Responses map[string]data.ColumnRef
}

// EdgeAlignment groups transform input rows by their source before any fits run.
type EdgeAlignment struct {
	Transform   string          `json:"Transform"`
	Argument    string          `json:"Argument"`
	Port        process.PortRef `json:"Port"`
	Forwarded   []string        `json:"Forwarded"`
	Evaluated   []string        `json:"Evaluated"`
	Measured    []string        `json:"Measured"`
	Measurement *data.ColumnRef `json:"Measurement,omitempty"`
}

// TrainingRequest describes the immutable inputs for one twin training run.
type TrainingRequest struct {
	// RunID identifies a single immutable request across retries.
	RunID          string
	DatasetID      string
	Dataset        data.Dataset
	ExternalInputs map[string]data.ColumnRef
	Bindings       map[model.Binding]TrainingBinding
	Connections    map[model.Binding]string
	RootSeed       uint64
	Replicates     int // zero produces a mean-only manifest
}

// TrainOptions configures provider access and concurrency for Engine.Train.
type TrainOptions struct {
	Provider   model.TrainingProvider
	Operations Operations
	// ReplicateWorkers bounds concurrent replicate fits. A zero value is serial.
	ReplicateWorkers int
}

// IntervalPrediction carries point predictions along with uncertainty bounds
// and optional normalized predictive density profiles.
type IntervalPrediction struct {
	Prediction
	Method     string   `json:"Method"`
	Level      float64  `json:"Level"`
	Replicates int      `json:"Replicates"`
	Bounds     []Bounds `json:"Bounds"` // one per requested output
}

type Bounds struct {
	Lower         []float64      `json:"Lower"`
	Upper         []float64      `json:"Upper"`
	Distributions []Distribution `json:"Distributions,omitempty"`
}

// Distribution stores a normalized [0, 1] density profile sampled on evenly
// spaced points from Min to Max for right-side half-violin rendering.
type Distribution struct {
	Min       float64   `json:"Min"`
	Max       float64   `json:"Max"`
	Densities []float64 `json:"Densities"`
}

// IntervalOptions configures provider access, concurrency, and uncertainty
// parameters for Engine.PredictInterval.
type IntervalOptions struct {
	Provider   model.IntervalProvider
	Operations Operations
	// ReplicateWorkers bounds concurrent replicate evaluations. <= 1 runs serially.
	ReplicateWorkers int
	Level            float64
	Seed             uint64
	// OnReplicate is called after each replicate finishes with the total completed count.
	OnReplicate func(completed int)
}

// Engine encapsulates training route planning, twin training, and uncertainty
// interval prediction behind a replaceable boundary.
//
// CADTS separates platform orchestration (DAG compilation, transforms, manifest
// persistence, mean execution, authorization, and provider transport) from the
// statistical training and uncertainty algorithm. Implementations may supply
// the published model-based bootstrap and studentized interval method
// (see docs/execution/training.md and docs/execution/prediction.md) or any
// alternative method that honors the contract below (see
// docs/execution/engine-contract.md and VerifyEngineContract):
//
//   - ReviewTraining must verify plan.VerifyDigest(), validate all cohorts,
//     mappings, units, and registered operations before any provider calls,
//     and return per-edge batch provenance matching what Train will use.
//   - Train must return a Manifest passing Manifest.Validate(), preserve
//     req.RootSeed and req.DatasetID provenance, issue deterministic
//     FitRequest.RequestID values for identical (RunID, binding, replicate)
//     inputs so checkpoint recovery is idempotent across restarts, respect
//     ctx cancellation, and produce zero bootstrap replicates when
//     req.Replicates == 0.
//   - PredictInterval must validate manifest.Validate() and opts.Level in
//     (0, 1), return outputs aligned to targets and inputs.IDs with finite
//     bounds satisfying Lower <= Upper and a non-empty Method string, invoke
//     opts.OnReplicate (when non-nil) with monotonically bounded progress
//     counts, and—when populating Bounds.Distributions—normalize densities
//     to [0, 1] over a grid covering [Lower, Upper].
//
// Register a process-wide implementation at startup via RegisterDefaultEngine,
// or inject a specific Engine into workbench.API and workbench.Runner.
type Engine interface {
	ReviewTraining(ctx context.Context, plan process.CompiledPlan, req TrainingRequest, ops Operations) ([]EdgeAlignment, error)
	Train(ctx context.Context, plan process.CompiledPlan, req TrainingRequest, opts TrainOptions) (Manifest, error)
	PredictInterval(ctx context.Context, manifest Manifest, inputs data.Batch, targets []process.PortRef, opts IntervalOptions) (IntervalPrediction, error)
}

type unavailableEngine struct{}

func (unavailableEngine) ReviewTraining(context.Context, process.CompiledPlan, TrainingRequest, Operations) ([]EdgeAlignment, error) {
	return nil, ErrEngineUnavailable
}

func (unavailableEngine) Train(context.Context, process.CompiledPlan, TrainingRequest, TrainOptions) (Manifest, error) {
	return Manifest{}, ErrEngineUnavailable
}

func (unavailableEngine) PredictInterval(context.Context, Manifest, data.Batch, []process.PortRef, IntervalOptions) (IntervalPrediction, error) {
	return IntervalPrediction{}, ErrEngineUnavailable
}

var (
	engineMu      sync.RWMutex
	defaultEngine Engine
)

// RegisterDefaultEngine installs the process-wide default execution engine.
// Passing nil clears the registration back to the unavailable fallback.
func RegisterDefaultEngine(e Engine) {
	engineMu.Lock()
	defer engineMu.Unlock()
	defaultEngine = e
}

// HasDefaultEngine reports whether an execution engine has been registered.
func HasDefaultEngine() bool {
	engineMu.RLock()
	defer engineMu.RUnlock()
	return defaultEngine != nil
}

// DefaultEngine returns the registered execution engine, or a fallback that
// returns ErrEngineUnavailable.
func DefaultEngine() Engine {
	engineMu.RLock()
	defer engineMu.RUnlock()
	if defaultEngine == nil {
		return unavailableEngine{}
	}
	return defaultEngine
}
