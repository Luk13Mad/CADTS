package workbench

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/Luk13Mad/cadts/internal/application"
	"github.com/Luk13Mad/cadts/internal/data"
	"github.com/Luk13Mad/cadts/internal/execution"
	"github.com/Luk13Mad/cadts/internal/model"
	"github.com/Luk13Mad/cadts/internal/process"
)

type Project struct {
	ID      string                      `json:"ID"`
	Name    string                      `json:"Name"`
	Members map[string]application.Role `json:"Members"`
}

type Twin struct {
	ID        string          `json:"ID"`
	ProjectID string          `json:"ProjectID"`
	Name      string          `json:"Name"`
	Revision  int             `json:"Revision"`
	Spec      process.DAGSpec `json:"Spec"`
}

type Dataset struct {
	ID         string       `json:"ID"`
	ProjectID  string       `json:"ProjectID"`
	Name       string       `json:"Name"`
	TableNames []string     `json:"TableNames,omitempty"`
	TablesRef  *PayloadRef  `json:"TablesRef,omitempty"`
	Tables     data.Dataset `json:"Tables,omitempty"`
}

type Version struct {
	ID          string             `json:"ID"`
	ProjectID   string             `json:"ProjectID"`
	TwinID      string             `json:"TwinID"`
	Revision    int                `json:"Revision"`
	DatasetID   string             `json:"DatasetID,omitempty"`
	ManifestRef *PayloadRef        `json:"ManifestRef,omitempty"`
	Manifest    execution.Manifest `json:"Manifest,omitempty"`
}

type Mapping struct {
	Binding    model.Binding             `json:"Binding"`
	BatchIDs   []string                  `json:"BatchIDs"`
	Responses  map[string]data.ColumnRef `json:"Responses"`
	Connection string                    `json:"Connection"`
}

type TrainInput struct {
	DatasetID      string                    `json:"DatasetID"`
	ExternalInputs map[string]data.ColumnRef `json:"ExternalInputs"`
	Mappings       []Mapping                 `json:"Mappings"`
	RootSeed       uint64                    `json:"RootSeed"`
	Replicates     int                       `json:"Replicates"`
}

type PredictInput struct {
	VersionID string            `json:"VersionID"`
	Inputs    data.Batch        `json:"Inputs"`
	Targets   []process.PortRef `json:"Targets"`
	Level     float64           `json:"Level"`
	Seed      uint64            `json:"Seed"`
}

const (
	queued   = StatusQueued
	running  = StatusRunning
	waiting  = StatusWaiting
	failed   = StatusFailed
	canceled = StatusCanceled
	success  = StatusSuccess
)

type Job struct {
	ID             string                        `json:"ID"`
	ProjectID      string                        `json:"ProjectID"`
	UserID         string                        `json:"UserID"`
	TwinID         string                        `json:"TwinID"`
	Revision       int                           `json:"Revision"`
	Kind           string                        `json:"Kind"`
	Status         string                        `json:"Status"`
	Sequence       uint64                        `json:"Sequence"`
	Attempt        uint64                        `json:"Attempt"`
	RetryCount     int                           `json:"RetryCount,omitempty"`
	WorkerID       string                        `json:"WorkerID,omitempty"`
	LeaseUntil     time.Time                     `json:"LeaseUntil,omitempty"`
	NextEligibleAt time.Time                     `json:"NextEligibleAt,omitempty"`
	WaitingSince   time.Time                     `json:"WaitingSince,omitempty"`
	IdempotencyKey string                        `json:"IdempotencyKey,omitempty"`
	RequestDigest  string                        `json:"RequestDigest,omitempty"`
	Plan           process.CompiledPlan          `json:"Plan"`
	Train          *TrainInput                   `json:"Train"`
	Predict        *PredictInput                 `json:"Predict"`
	Fits           map[string]model.FitHandle    `json:"Fits"`
	Error          string                        `json:"Error"`
	Completed      int                           `json:"Completed"`
	Total          int                           `json:"Total"`
	Phase          string                        `json:"Phase"`
	VersionID      string                        `json:"VersionID"`
	ResultRef      *PayloadRef                   `json:"ResultRef,omitempty"`
	Result         *execution.IntervalPrediction `json:"Result,omitempty"`
}

type fitCheckpoint struct {
	RequestID string          `json:"requestId"`
	Handle    model.FitHandle `json:"handle"`
	Phase     string          `json:"phase"`
}

type state struct {
	Sequence uint64             `json:"Sequence"`
	Projects map[string]Project `json:"Projects"`
	Twins    map[string]Twin    `json:"Twins"`
	Datasets map[string]Dataset `json:"Datasets"`
	Versions map[string]Version `json:"Versions"`
	Jobs     map[string]Job     `json:"Jobs"`
}

// Store persists an atomic snapshot for one workbench process. Fit checkpoints
// are appended to per-job JSONL files under checkpoints/ to avoid rewriting the
// full workspace snapshot on every fit, and immutable dataset/manifest/result
// blobs live in payloads.
type Store struct {
	mu       sync.Mutex
	data     state
	dir      string
	lock     *os.File
	notify   chan struct{}
	payloads PayloadStore
}

func OpenStore(directory string) (*Store, error) {
	return OpenStoreWithPayloads(directory, NewLocalPayloadStore(filepath.Join(directory, "payloads")))
}

func OpenStoreWithPayloads(directory string, payloads PayloadStore) (*Store, error) {
	if payloads == nil {
		return nil, fmt.Errorf("payload store is required")
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(filepath.Join(directory, ".lock"), os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		lock.Close()
		return nil, fmt.Errorf("workbench store is already open: %w", err)
	}
	s := &Store{
		dir: directory, lock: lock, notify: make(chan struct{}, 1), payloads: payloads,
		data: state{
			Projects: make(map[string]Project), Twins: make(map[string]Twin), Datasets: make(map[string]Dataset),
			Versions: make(map[string]Version), Jobs: make(map[string]Job),
		},
	}
	encoded, err := os.ReadFile(filepath.Join(directory, "state.json"))
	if errors.Is(err, fs.ErrNotExist) {
		return s, nil
	}
	if err == nil {
		err = json.Unmarshal(encoded, &s.data)
	}
	if err != nil {
		s.Close()
		return nil, fmt.Errorf("open workbench store: %w", err)
	}
	if s.data.Projects == nil {
		s.data.Projects = make(map[string]Project)
	}
	if s.data.Twins == nil {
		s.data.Twins = make(map[string]Twin)
	}
	if s.data.Datasets == nil {
		s.data.Datasets = make(map[string]Dataset)
	}
	if s.data.Versions == nil {
		s.data.Versions = make(map[string]Version)
	}
	if s.data.Jobs == nil {
		s.data.Jobs = make(map[string]Job)
	}
	if err := s.replayCheckpoints(); err != nil {
		s.Close()
		return nil, err
	}
	needsRecovery := false
	hasQueued := false
	for _, job := range s.data.Jobs {
		if job.Status == running {
			needsRecovery = true
		}
		if job.Status == queued {
			hasQueued = true
		}
	}
	if needsRecovery {
		if err := s.update(func(data *state) error {
			for id, job := range data.Jobs {
				if job.Status == running {
					job.Status = queued
					job.Phase = "recovering"
					job.WorkerID = ""
					job.LeaseUntil = time.Time{}
					data.Jobs[id] = job
				}
			}
			return nil
		}); err != nil {
			s.Close()
			return nil, err
		}
		return s, nil
	}
	if hasQueued {
		s.signal()
	}
	return s, nil
}

func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lock.Close()
}

func (s *Store) ready() <-chan struct{} { return s.notify }

func (s *Store) signal() {
	select {
	case s.notify <- struct{}{}:
	default:
	}
}

func (s *Store) checkpointPath(jobID string) string {
	return filepath.Join(s.dir, "checkpoints", jobID+".jsonl")
}

func (s *Store) replayCheckpoints() error {
	entries, err := os.ReadDir(filepath.Join(s.dir, "checkpoints"))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read checkpoints: %w", err)
	}
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".jsonl" {
			continue
		}
		jobID := entry.Name()[:len(entry.Name())-len(".jsonl")]
		job, exists := s.data.Jobs[jobID]
		if !exists || job.Status == success || job.Status == canceled {
			_ = os.Remove(s.checkpointPath(jobID))
			continue
		}
		file, err := os.Open(s.checkpointPath(jobID))
		if err != nil {
			return fmt.Errorf("open checkpoint %s: %w", jobID, err)
		}
		scanner := bufio.NewScanner(file)
		for scanner.Scan() {
			var record fitCheckpoint
			if err := json.Unmarshal(scanner.Bytes(), &record); err != nil || record.RequestID == "" {
				continue // ignore an incomplete trailing line after a crash
			}
			if job.Fits == nil {
				job.Fits = make(map[string]model.FitHandle)
			}
			job.Fits[record.RequestID] = record.Handle
			job.Completed = len(job.Fits)
			if record.Phase != "" {
				job.Phase = record.Phase
			}
		}
		_ = file.Close()
		s.data.Jobs[jobID] = job
	}
	return nil
}

// recordFit durably appends one fit checkpoint in O(1) without rewriting state.json.
func (s *Store) recordFit(job Job, requestID string, fit model.FitHandle, phase string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := access(s.data, job); err != nil {
		return err
	}
	current := s.data.Jobs[job.ID]
	if _, exists := current.Fits[requestID]; exists {
		return nil
	}
	dir := filepath.Join(s.dir, "checkpoints")
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	line, err := json.Marshal(fitCheckpoint{RequestID: requestID, Handle: fit, Phase: phase})
	if err != nil {
		return err
	}
	line = append(line, '\n')
	file, err := os.OpenFile(s.checkpointPath(job.ID), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	_, err = file.Write(line)
	if err == nil {
		err = file.Sync()
	}
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	nextFits := make(map[string]model.FitHandle, len(current.Fits)+1)
	maps.Copy(nextFits, current.Fits)
	nextFits[requestID] = fit
	current.Fits = nextFits
	current.Completed = len(nextFits)
	current.Phase = phase
	s.data.Jobs[job.ID] = current
	return nil
}

// recordProgress updates volatile in-memory progress counters for running jobs.
func (s *Store) recordProgress(job Job, completed int, phase string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if access(s.data, job) != nil {
		return
	}
	current := s.data.Jobs[job.ID]
	if completed > current.Completed {
		current.Completed = completed
	}
	if phase != "" {
		current.Phase = phase
	}
	s.data.Jobs[job.ID] = current
}

func (s *Store) removeCheckpoints(jobID string) {
	_ = os.Remove(s.checkpointPath(jobID))
}

func (s *Store) view(read func(state)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	read(s.data)
}

func (s *Store) update(change func(*state) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	encoded, err := json.Marshal(s.data)
	if err != nil {
		return err
	}
	var next state
	if err := json.Unmarshal(encoded, &next); err != nil {
		return err
	}
	if err := change(&next); err != nil {
		return err
	}
	file, err := os.CreateTemp(s.dir, ".state-")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	err = json.NewEncoder(file).Encode(next)
	if err == nil {
		err = file.Sync()
	}
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err := os.Rename(file.Name(), filepath.Join(s.dir, "state.json")); err != nil {
		return err
	}
	s.data = next
	for _, job := range next.Jobs {
		if job.Status == queued {
			s.signal()
			break
		}
	}
	return nil
}

func (s *Store) Bootstrap(projectID, userID string) error {
	return s.update(func(data *state) error {
		if _, existing := data.Projects[projectID]; !existing {
			data.Projects[projectID] = Project{
				ID: projectID, Name: "Local workspace", Members: map[string]application.Role{userID: application.RoleOwner},
			}
		}
		return nil
	})
}
