package workbench

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Luk13Mad/cadts/internal/application"
	"github.com/Luk13Mad/cadts/internal/execution"
	"github.com/Luk13Mad/cadts/internal/model"
	"github.com/Luk13Mad/cadts/internal/process"
)

var (
	ErrNotFound  = errors.New("resource not found")
	ErrConflict  = errors.New("resource conflict")
	ErrInvalid   = errors.New("invalid request")
	ErrNoJob     = errors.New("no queued job")
	ErrStaleJob  = errors.New("worker no longer owns this job")
)

const (
	StatusQueued   = "queued"
	StatusRunning  = "running"
	StatusWaiting  = "awaiting_authorization"
	StatusFailed   = "failed"
	StatusCanceled = "cancelled"
	StatusSuccess  = "succeeded"
)

func invalidErr(message string) error  { return fmt.Errorf("%w: %s", ErrInvalid, message) }
func conflictErr(message string) error { return fmt.Errorf("%w: %s", ErrConflict, message) }

type SessionProject struct {
	ID   string           `json:"ID"`
	Name string           `json:"Name"`
	Role application.Role `json:"Role"`
}

type DatasetSummary struct {
	ID         string   `json:"ID"`
	ProjectID  string   `json:"ProjectID"`
	Name       string   `json:"Name"`
	TableNames []string `json:"TableNames"`
}

type VersionView struct {
	ID             string               `json:"ID"`
	TwinID         string               `json:"TwinID"`
	Revision       int                  `json:"Revision"`
	Replicates     int                  `json:"Replicates"`
	MeasuredInputs int                  `json:"MeasuredInputs"`
	Targets        []process.PortRef    `json:"Targets"`
	Plan           process.CompiledPlan `json:"Plan"`
}

type JobView struct {
	ID        string                        `json:"ID"`
	Kind      string                        `json:"Kind"`
	Status    string                        `json:"Status"`
	TwinID    string                        `json:"TwinID"`
	UserID    string                        `json:"UserID"`
	Phase     string                        `json:"Phase"`
	Error     string                        `json:"Error"`
	VersionID string                        `json:"VersionID"`
	Completed int                           `json:"Completed"`
	Total     int                           `json:"Total"`
	Result    *execution.IntervalPrediction `json:"Result,omitempty"`
}

type ProjectView struct {
	Project  SessionProject   `json:"Project"`
	Twins    []Twin           `json:"Twins"`
	Datasets []DatasetSummary `json:"Datasets"`
	Versions []VersionView    `json:"Versions"`
	Jobs     []JobView        `json:"Jobs"`
}

// JobOutcome reports the terminal result of one leased job execution.
type JobOutcome struct {
	Version *Version
	Result  *execution.IntervalPrediction
	Err     error
}

// APIRepository defines all metadata, authorization-checked mutations, and job
// submission/inspection operations required by workbench.API.
type APIRepository interface {
	ListProjects(ctx context.Context, userID string) ([]SessionProject, error)
	ProjectView(ctx context.Context, projectID, userID string) (ProjectView, error)
	Membership(ctx context.Context, projectID, userID string) (application.Membership, error)
	SaveTwin(ctx context.Context, projectID, userID, twinID, name string, spec process.DAGSpec, expectedRevision int) (Twin, error)
	DeleteTwin(ctx context.Context, projectID, userID, twinID string) error
	SaveDataset(ctx context.Context, projectID, userID string, dataset Dataset) (Dataset, error)
	GetDataset(ctx context.Context, projectID, userID, datasetID string) (Dataset, error)
	DeleteDataset(ctx context.Context, projectID, userID, datasetID string) error
	GetTrainingInputs(ctx context.Context, projectID, userID, twinID, datasetID string) (Twin, Dataset, error)
	CreateTrainJob(ctx context.Context, projectID, userID, twinID string, plan process.CompiledPlan, input TrainInput) (JobView, error)
	GetPredictionInputs(ctx context.Context, projectID, userID, twinID, versionID string) (Twin, Version, error)
	CreatePredictJob(ctx context.Context, projectID, userID, twinID string, version Version, input PredictInput) (JobView, error)
	GetJob(ctx context.Context, projectID, userID, jobID string) (JobView, error)
	CancelJob(ctx context.Context, projectID, userID, jobID string) (JobView, error)
	ReauthorizeJob(ctx context.Context, projectID, userID, jobID string) (JobView, error)
	RetryJob(ctx context.Context, projectID, userID, jobID string) (JobView, error)
	SetMember(ctx context.Context, projectID, actorUserID, targetUserID string, role application.Role) error
}

// WorkerRepository defines all lease, checkpoint, payload-loading, and fenced
// completion operations required by workbench.Runner.
type WorkerRepository interface {
	ClaimJob(ctx context.Context, workerID string, leaseTTL time.Duration) (Job, error)
	WaitForJob(ctx context.Context) <-chan struct{}
	RenewJob(ctx context.Context, job Job, workerID string, leaseTTL time.Duration) error
	LoadDataset(ctx context.Context, projectID, datasetID string) (Dataset, error)
	LoadVersion(ctx context.Context, projectID, versionID string) (Version, error)
	GetFitCheckpoint(ctx context.Context, job Job, requestID string) (model.FitHandle, bool, error)
	RecordFitCheckpoint(ctx context.Context, job Job, requestID string, fit model.FitHandle, phase string) error
	RecordProgress(ctx context.Context, job Job, completed int, phase string) error
	CompleteJob(ctx context.Context, job Job, outcome JobOutcome) error
}
