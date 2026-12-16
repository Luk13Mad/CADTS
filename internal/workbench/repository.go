package workbench

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/Luk13Mad/cadts/internal/application"
	"github.com/Luk13Mad/cadts/internal/execution"
	"github.com/Luk13Mad/cadts/internal/model"
	"github.com/Luk13Mad/cadts/internal/process"
)

var (
	ErrNotFound = errors.New("resource not found")
	ErrConflict = errors.New("resource conflict")
	ErrInvalid  = errors.New("invalid request")
	ErrNoJob    = errors.New("no queued job")
	ErrStaleJob = errors.New("worker no longer owns this job")
)

const (
	StatusQueued   = "queued"
	StatusRunning  = "running"
	StatusWaiting  = "awaiting_authorization"
	StatusFailed   = "failed"
	StatusCanceled = "cancelled"
	StatusSuccess  = "succeeded"

	DefaultPageLimit = 50
	MaxPageLimit     = 200
)

func invalidErr(message string) error  { return fmt.Errorf("%w: %s", ErrInvalid, message) }
func conflictErr(message string) error { return fmt.Errorf("%w: %s", ErrConflict, message) }

// InvalidErr wraps message with ErrInvalid for repository implementations.
func InvalidErr(message string) error { return invalidErr(message) }

// ConflictErr wraps message with ErrConflict for repository implementations.
func ConflictErr(message string) error { return conflictErr(message) }

type SessionProject struct {
	ID   string           `json:"ID"`
	Name string           `json:"Name"`
	Role application.Role `json:"Role"`
}

type ProjectMember struct {
	UserID string           `json:"UserID"`
	Role   application.Role `json:"Role"`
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

type ProjectQuery struct {
	JobsLimit      int
	JobsCursor     string
	VersionsLimit  int
	VersionsCursor string
}

type ProjectView struct {
	Project            SessionProject   `json:"Project"`
	Twins              []Twin           `json:"Twins"`
	Datasets           []DatasetSummary `json:"Datasets"`
	Versions           []VersionView    `json:"Versions"`
	Jobs               []JobView        `json:"Jobs"`
	TotalJobs          int              `json:"TotalJobs"`
	NextJobsCursor     string           `json:"NextJobsCursor,omitempty"`
	TotalVersions      int              `json:"TotalVersions"`
	NextVersionsCursor string           `json:"NextVersionsCursor,omitempty"`
}

// SubmissionOptions carries an optional caller-supplied idempotency key and
// canonical request digest for duplicate job submission detection.
type SubmissionOptions struct {
	IdempotencyKey string
	RequestDigest  string
}

// JobOutcome reports the terminal or retryable result of one leased job execution.
type JobOutcome struct {
	Version *Version
	Result  *execution.IntervalPrediction
	Err     error
	RetryAt time.Time
}

// NormalizePageLimit validates and defaults a bounded page limit.
func NormalizePageLimit(limit int) (int, error) {
	if limit == 0 {
		return DefaultPageLimit, nil
	}
	if limit < 0 || limit > MaxPageLimit {
		return 0, invalidErr(fmt.Sprintf("page limit must be between 1 and %d", MaxPageLimit))
	}
	return limit, nil
}

// PageCursor encodes a deterministic descending-(seq, rev), ascending-id keyset cursor.
type PageCursor struct {
	Sequence uint64
	Revision int
	ID       string
}

// EncodeCursor serializes a keyset pagination cursor.
func EncodeCursor(seq uint64, rev int, id string) string {
	raw := fmt.Sprintf("%d:%d:%s", seq, rev, id)
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

// DecodeCursor parses a keyset pagination cursor produced by EncodeCursor.
func DecodeCursor(encoded string) (PageCursor, error) {
	if encoded == "" {
		return PageCursor{}, nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		return PageCursor{}, invalidErr("invalid pagination cursor")
	}
	parts := strings.SplitN(string(raw), ":", 3)
	if len(parts) != 3 || parts[2] == "" {
		return PageCursor{}, invalidErr("invalid pagination cursor")
	}
	seq, err := strconv.ParseUint(parts[0], 10, 64)
	if err != nil {
		return PageCursor{}, invalidErr("invalid pagination cursor")
	}
	rev, err := strconv.Atoi(parts[1])
	if err != nil {
		return PageCursor{}, invalidErr("invalid pagination cursor")
	}
	return PageCursor{Sequence: seq, Revision: rev, ID: parts[2]}, nil
}

// APIRepository defines all metadata, authorization-checked mutations, and job
// submission/inspection operations required by workbench.API.
type APIRepository interface {
	ListProjects(ctx context.Context, userID string) ([]SessionProject, error)
	CreateProject(ctx context.Context, userID, name string) (SessionProject, error)
	ProjectView(ctx context.Context, projectID, userID string, query ProjectQuery) (ProjectView, error)
	Membership(ctx context.Context, projectID, userID string) (application.Membership, error)
	ListMembers(ctx context.Context, projectID, actorUserID string) ([]ProjectMember, error)
	SetMember(ctx context.Context, projectID, actorUserID, targetUserID string, role application.Role) error
	SaveTwin(ctx context.Context, projectID, userID, twinID, name string, spec process.DAGSpec, expectedRevision int) (Twin, error)
	DeleteTwin(ctx context.Context, projectID, userID, twinID string) error
	SaveDataset(ctx context.Context, projectID, userID string, dataset Dataset) (Dataset, error)
	GetDataset(ctx context.Context, projectID, userID, datasetID string) (Dataset, error)
	DeleteDataset(ctx context.Context, projectID, userID, datasetID string) error
	GetTrainingInputs(ctx context.Context, projectID, userID, twinID, datasetID string) (Twin, Dataset, error)
	CreateTrainJob(ctx context.Context, projectID, userID, twinID string, plan process.CompiledPlan, input TrainInput, opts SubmissionOptions) (JobView, error)
	GetPredictionInputs(ctx context.Context, projectID, userID, twinID, versionID string) (Twin, Version, error)
	CreatePredictJob(ctx context.Context, projectID, userID, twinID string, version Version, input PredictInput, opts SubmissionOptions) (JobView, error)
	GetJob(ctx context.Context, projectID, userID, jobID string) (JobView, error)
	CancelJob(ctx context.Context, projectID, userID, jobID string) (JobView, error)
	ReauthorizeJob(ctx context.Context, projectID, userID, jobID string) (JobView, error)
	RetryJob(ctx context.Context, projectID, userID, jobID string) (JobView, error)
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

// ImportedWorkspace carries a self-consistent workspace record set with remapped
// project, user, and connection identities and pre-uploaded payload references.
type ImportedWorkspace struct {
	Project     Project
	Twins       []Twin
	Datasets    []Dataset
	Versions    []Version
	Jobs        []Job
	MaxSequence uint64
}

// ImportRepository persists an offline-migrated workspace record set into a target store.
type ImportRepository interface {
	ProjectExists(ctx context.Context, projectID string) (bool, error)
	UserExists(ctx context.Context, userID string) (bool, error)
	ImportRecordSet(ctx context.Context, bundle ImportedWorkspace) error
}
