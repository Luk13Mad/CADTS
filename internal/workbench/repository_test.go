package workbench

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Luk13Mad/cadts/internal/application"
	"github.com/Luk13Mad/cadts/internal/data"
	"github.com/Luk13Mad/cadts/internal/execution"
	"github.com/Luk13Mad/cadts/internal/model"
	"github.com/Luk13Mad/cadts/internal/process"
	"github.com/Luk13Mad/cadts/internal/reference"
)

// memoryRepository is an in-memory reference implementation of APIRepository and
// WorkerRepository used to verify repository contracts independently of Store.
type memoryRepository struct {
	mu       sync.Mutex
	data     state
	payloads PayloadStore
	notify   chan struct{}
}

func newMemoryRepository() *memoryRepository {
	return &memoryRepository{
		payloads: NewMemoryPayloadStore(),
		notify:   make(chan struct{}, 1),
		data: state{
			Projects: make(map[string]Project),
			Twins:    make(map[string]Twin),
			Datasets: make(map[string]Dataset),
			Versions: make(map[string]Version),
			Jobs:     make(map[string]Job),
		},
	}
}

func (m *memoryRepository) Bootstrap(projectID, userID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.data.Projects[projectID]; !exists {
		m.data.Projects[projectID] = Project{
			ID: projectID, Name: "Memory workspace",
			Members: map[string]application.Role{userID: application.RoleOwner},
		}
	}
}

func (m *memoryRepository) ListProjects(ctx context.Context, userID string) ([]SessionProject, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	projects := []SessionProject{}
	for _, p := range m.data.Projects {
		if role := p.Members[userID]; application.Can(role, application.ActionPredict) {
			projects = append(projects, SessionProject{ID: p.ID, Name: p.Name, Role: role})
		}
	}
	slices.SortFunc(projects, func(a, b SessionProject) int { return cmp.Compare(a.ID, b.ID) })
	return projects, nil
}

func (m *memoryRepository) Membership(ctx context.Context, projectID, userID string) (application.Membership, error) {
	if err := ctx.Err(); err != nil {
		return application.Membership{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return membershipOf(m.data, projectID, userID), nil
}

func (m *memoryRepository) ProjectView(ctx context.Context, projectID, userID string) (ProjectView, error) {
	if err := ctx.Err(); err != nil {
		return ProjectView{}, err
	}
	m.mu.Lock()
	membership := membershipOf(m.data, projectID, userID)
	if err := application.Authorize(membership, projectID, userID, application.ActionPredict); err != nil {
		m.mu.Unlock()
		return ProjectView{}, err
	}
	project := m.data.Projects[projectID]
	role := membership.Role
	view := ProjectView{
		Project:  SessionProject{ID: project.ID, Name: project.Name, Role: role},
		Twins:    []Twin{},
		Datasets: []DatasetSummary{},
		Versions: []VersionView{},
		Jobs:     []JobView{},
	}
	jobSeq := make(map[string]uint64, len(m.data.Jobs))
	for jid, j := range m.data.Jobs {
		if j.ProjectID == projectID {
			jobSeq[jid] = j.Sequence
		}
	}
	visible := make(map[string]bool)
	var rawVersions []Version
	for _, v := range m.data.Versions {
		if v.ProjectID == projectID {
			visible[v.TwinID] = true
			rawVersions = append(rawVersions, v)
		}
	}
	for _, tw := range m.data.Twins {
		if tw.ProjectID == projectID && (role != application.RoleConsumer || visible[tw.ID]) {
			if role == application.RoleConsumer {
				tw = Twin{ID: tw.ID, Name: tw.Name, ProjectID: tw.ProjectID}
			}
			view.Twins = append(view.Twins, tw)
		}
	}
	if application.Can(role, application.ActionTrain) {
		for _, ds := range m.data.Datasets {
			if ds.ProjectID == projectID {
				view.Datasets = append(view.Datasets, DatasetSummary{ID: ds.ID, ProjectID: ds.ProjectID, Name: ds.Name, TableNames: datasetTableNames(ds)})
			}
		}
	}
	for _, j := range m.data.Jobs {
		if application.CanViewJob(membership, j.ProjectID, j.UserID, application.Action(j.Kind)) {
			view.Jobs = append(view.Jobs, publicJob(j, false))
		}
	}
	m.mu.Unlock()

	for _, v := range rawVersions {
		if v.Manifest.Version == "" && v.ManifestRef != nil {
			raw, err := m.payloads.Get(ctx, *v.ManifestRef)
			if err != nil {
				return ProjectView{}, err
			}
			if err := json.Unmarshal(raw, &v.Manifest); err != nil {
				return ProjectView{}, err
			}
		}
		vv := VersionView{ID: v.ID, TwinID: v.TwinID, Replicates: v.Manifest.ReplicateCount, Revision: v.Revision, Plan: v.Manifest.Plan}
		for _, edge := range v.Manifest.Alignment {
			vv.MeasuredInputs += len(edge.Measured)
		}
		for _, step := range v.Manifest.Plan.Steps {
			if step.Stage != nil {
				for _, b := range step.Stage.Models {
					for _, o := range b.Results {
						vv.Targets = append(vv.Targets, o.Port)
					}
				}
			}
		}
		view.Versions = append(view.Versions, vv)
	}
	slices.SortFunc(view.Twins, func(a, b Twin) int { return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.ID, b.ID)) })
	slices.SortFunc(view.Datasets, func(a, b DatasetSummary) int { return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.ID, b.ID)) })
	slices.SortFunc(view.Versions, func(a, b VersionView) int {
		return cmp.Or(cmp.Compare(jobSeq[b.ID], jobSeq[a.ID]), cmp.Compare(b.Revision, a.Revision), cmp.Compare(a.ID, b.ID))
	})
	slices.SortFunc(view.Jobs, func(a, b JobView) int { return cmp.Or(cmp.Compare(jobSeq[b.ID], jobSeq[a.ID]), cmp.Compare(a.ID, b.ID)) })
	return view, nil
}

func (m *memoryRepository) SaveTwin(ctx context.Context, projectID, userID, twinID, name string, spec process.DAGSpec, expectedRevision int) (Twin, error) {
	if err := ctx.Err(); err != nil {
		return Twin{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := application.Authorize(membershipOf(m.data, projectID, userID), projectID, userID, application.ActionTrain); err != nil {
		return Twin{}, err
	}
	if strings.TrimSpace(name) == "" {
		return Twin{}, invalidErr("twin name is required")
	}
	if err := spec.Validate(); err != nil {
		return Twin{}, invalidErr(err.Error())
	}
	var twin Twin
	if twinID != "" {
		twin = m.data.Twins[twinID]
		if twin.ProjectID != projectID {
			return Twin{}, ErrNotFound
		}
		if expectedRevision != twin.Revision {
			return Twin{}, conflictErr("twin revision changed")
		}
	} else {
		twin.ID, twin.ProjectID = rand.Text(), projectID
	}
	twin.Name, twin.Spec = name, spec
	twin.Revision++
	m.data.Twins[twin.ID] = twin
	return twin, nil
}

func (m *memoryRepository) DeleteTwin(ctx context.Context, projectID, userID, twinID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	if err := application.Authorize(membershipOf(m.data, projectID, userID), projectID, userID, application.ActionTrain); err != nil {
		m.mu.Unlock()
		return err
	}
	if m.data.Twins[twinID].ProjectID != projectID {
		m.mu.Unlock()
		return ErrNotFound
	}
	for _, j := range m.data.Jobs {
		if j.ProjectID == projectID && j.TwinID == twinID && (j.Status == queued || j.Status == running) {
			m.mu.Unlock()
			return conflictErr("cancel active jobs for this twin before deleting")
		}
	}
	var refs []PayloadRef
	delete(m.data.Twins, twinID)
	for vid, v := range m.data.Versions {
		if v.ProjectID == projectID && v.TwinID == twinID {
			if v.ManifestRef != nil {
				refs = append(refs, *v.ManifestRef)
			}
			delete(m.data.Versions, vid)
		}
	}
	for jid, j := range m.data.Jobs {
		if j.ProjectID == projectID && j.TwinID == twinID {
			if j.ResultRef != nil {
				refs = append(refs, *j.ResultRef)
			}
			delete(m.data.Jobs, jid)
		}
	}
	m.mu.Unlock()
	for _, ref := range refs {
		_ = m.payloads.Delete(ctx, ref)
	}
	return nil
}

func (m *memoryRepository) SaveDataset(ctx context.Context, projectID, userID string, dataset Dataset) (Dataset, error) {
	if err := ctx.Err(); err != nil {
		return Dataset{}, err
	}
	m.mu.Lock()
	err := application.Authorize(membershipOf(m.data, projectID, userID), projectID, userID, application.ActionTrain)
	m.mu.Unlock()
	if err != nil {
		return Dataset{}, err
	}
	if strings.TrimSpace(dataset.Name) == "" || len(dataset.Tables) == 0 {
		return Dataset{}, invalidErr("dataset name and tables are required")
	}
	names := make([]string, 0, len(dataset.Tables))
	for name, tbl := range dataset.Tables {
		if strings.TrimSpace(name) == "" || len(tbl.Columns) == 0 {
			return Dataset{}, invalidErr("each dataset table needs a name and columns")
		}
		if err := tbl.Validate(); err != nil {
			return Dataset{}, invalidErr(err.Error())
		}
		names = append(names, name)
	}
	slices.Sort(names)
	dataset.ID, dataset.ProjectID, dataset.TableNames = rand.Text(), projectID, names
	encoded, err := json.Marshal(dataset.Tables)
	if err != nil {
		return Dataset{}, err
	}
	ref, err := m.payloads.Put(ctx, projectID, "dataset", dataset.ID, encoded)
	if err != nil {
		return Dataset{}, err
	}
	stored := dataset
	stored.TablesRef = &ref
	stored.Tables = nil

	m.mu.Lock()
	if err := application.Authorize(membershipOf(m.data, projectID, userID), projectID, userID, application.ActionTrain); err != nil {
		m.mu.Unlock()
		_ = m.payloads.Delete(ctx, ref)
		return Dataset{}, err
	}
	m.data.Datasets[stored.ID] = stored
	m.mu.Unlock()
	dataset.TablesRef = &ref
	return dataset, nil
}

func (m *memoryRepository) GetDataset(ctx context.Context, projectID, userID, datasetID string) (Dataset, error) {
	if err := ctx.Err(); err != nil {
		return Dataset{}, err
	}
	m.mu.Lock()
	err := application.Authorize(membershipOf(m.data, projectID, userID), projectID, userID, application.ActionTrain)
	ds := m.data.Datasets[datasetID]
	m.mu.Unlock()
	if err != nil {
		return Dataset{}, err
	}
	if ds.ProjectID != projectID {
		return Dataset{}, ErrNotFound
	}
	return m.hydrateDataset(ctx, ds)
}

func (m *memoryRepository) hydrateDataset(ctx context.Context, ds Dataset) (Dataset, error) {
	if len(ds.Tables) == 0 && ds.TablesRef != nil {
		raw, err := m.payloads.Get(ctx, *ds.TablesRef)
		if err != nil {
			return Dataset{}, err
		}
		if err := json.Unmarshal(raw, &ds.Tables); err != nil {
			return Dataset{}, err
		}
	}
	return ds, nil
}

func (m *memoryRepository) DeleteDataset(ctx context.Context, projectID, userID, datasetID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	if err := application.Authorize(membershipOf(m.data, projectID, userID), projectID, userID, application.ActionTrain); err != nil {
		m.mu.Unlock()
		return err
	}
	ds := m.data.Datasets[datasetID]
	if ds.ProjectID != projectID {
		m.mu.Unlock()
		return ErrNotFound
	}
	for _, v := range m.data.Versions {
		if v.ProjectID == projectID && (v.DatasetID == datasetID || v.Manifest.DatasetID == datasetID) {
			m.mu.Unlock()
			return conflictErr("dataset is referenced by a trained version")
		}
	}
	for _, j := range m.data.Jobs {
		if j.ProjectID == projectID && j.Train != nil && j.Train.DatasetID == datasetID && (j.Status == queued || j.Status == running || j.Status == waiting) {
			m.mu.Unlock()
			return conflictErr("cancel active training jobs using this dataset before deleting")
		}
	}
	ref := ds.TablesRef
	delete(m.data.Datasets, datasetID)
	m.mu.Unlock()
	if ref != nil {
		_ = m.payloads.Delete(ctx, *ref)
	}
	return nil
}

func (m *memoryRepository) GetTrainingInputs(ctx context.Context, projectID, userID, twinID, datasetID string) (Twin, Dataset, error) {
	if err := ctx.Err(); err != nil {
		return Twin{}, Dataset{}, err
	}
	m.mu.Lock()
	err := application.Authorize(membershipOf(m.data, projectID, userID), projectID, userID, application.ActionTrain)
	twin := m.data.Twins[twinID]
	ds := m.data.Datasets[datasetID]
	m.mu.Unlock()
	if err != nil {
		return Twin{}, Dataset{}, err
	}
	if twin.ProjectID != projectID || ds.ProjectID != projectID {
		return Twin{}, Dataset{}, ErrNotFound
	}
	ds, err = m.hydrateDataset(ctx, ds)
	return twin, ds, err
}

func (m *memoryRepository) CreateTrainJob(ctx context.Context, projectID, userID, twinID string, plan process.CompiledPlan, input TrainInput) (JobView, error) {
	if err := ctx.Err(); err != nil {
		return JobView{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := application.Authorize(membershipOf(m.data, projectID, userID), projectID, userID, application.ActionTrain); err != nil {
		return JobView{}, err
	}
	twin := m.data.Twins[twinID]
	if twin.ProjectID != projectID || m.data.Datasets[input.DatasetID].ProjectID != projectID {
		return JobView{}, ErrNotFound
	}
	m.data.Sequence++
	job := Job{
		ID: rand.Text(), ProjectID: projectID, UserID: userID, TwinID: twin.ID, Revision: twin.Revision,
		Kind: "train", Status: queued, Phase: queued, Sequence: m.data.Sequence,
		Plan: plan, Train: &input, Total: len(input.Mappings) * (input.Replicates + 1),
	}
	m.data.Jobs[job.ID] = job
	select {
	case m.notify <- struct{}{}:
	default:
	}
	return publicJob(job, false), nil
}

func (m *memoryRepository) GetPredictionInputs(ctx context.Context, projectID, userID, twinID, versionID string) (Twin, Version, error) {
	if err := ctx.Err(); err != nil {
		return Twin{}, Version{}, err
	}
	m.mu.Lock()
	err := application.Authorize(membershipOf(m.data, projectID, userID), projectID, userID, application.ActionPredict)
	twin := m.data.Twins[twinID]
	v := m.data.Versions[versionID]
	m.mu.Unlock()
	if err != nil {
		return Twin{}, Version{}, err
	}
	if twin.ProjectID != projectID || v.ProjectID != projectID || v.TwinID != twin.ID {
		return Twin{}, Version{}, ErrNotFound
	}
	v, err = m.hydrateVersion(ctx, v)
	return twin, v, err
}

func (m *memoryRepository) hydrateVersion(ctx context.Context, v Version) (Version, error) {
	if v.Manifest.Version == "" && v.ManifestRef != nil {
		raw, err := m.payloads.Get(ctx, *v.ManifestRef)
		if err != nil {
			return Version{}, err
		}
		if err := json.Unmarshal(raw, &v.Manifest); err != nil {
			return Version{}, err
		}
	}
	return v, nil
}

func (m *memoryRepository) CreatePredictJob(ctx context.Context, projectID, userID, twinID string, version Version, input PredictInput) (JobView, error) {
	if err := ctx.Err(); err != nil {
		return JobView{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := application.Authorize(membershipOf(m.data, projectID, userID), projectID, userID, application.ActionPredict); err != nil {
		return JobView{}, err
	}
	twin := m.data.Twins[twinID]
	stored := m.data.Versions[input.VersionID]
	if twin.ProjectID != projectID || stored.ProjectID != projectID || stored.TwinID != twin.ID {
		return JobView{}, ErrNotFound
	}
	total := 1
	if input.Level > 0 {
		total = version.Manifest.ReplicateCount
	}
	m.data.Sequence++
	job := Job{
		ID: rand.Text(), ProjectID: projectID, UserID: userID, TwinID: twin.ID, Revision: stored.Revision,
		Kind: "predict", Status: queued, Phase: queued, Sequence: m.data.Sequence,
		Predict: &input, VersionID: version.ID, Total: total,
	}
	m.data.Jobs[job.ID] = job
	select {
	case m.notify <- struct{}{}:
	default:
	}
	return publicJob(job, false), nil
}

func (m *memoryRepository) GetJob(ctx context.Context, projectID, userID, jobID string) (JobView, error) {
	if err := ctx.Err(); err != nil {
		return JobView{}, err
	}
	m.mu.Lock()
	job := m.data.Jobs[jobID]
	permitted := application.CanViewJob(membershipOf(m.data, projectID, userID), job.ProjectID, job.UserID, application.Action(job.Kind))
	m.mu.Unlock()
	if !permitted {
		return JobView{}, ErrNotFound
	}
	if job.Result == nil && job.ResultRef != nil {
		raw, err := m.payloads.Get(ctx, *job.ResultRef)
		if err != nil {
			return JobView{}, err
		}
		var result execution.IntervalPrediction
		if err := json.Unmarshal(raw, &result); err != nil {
			return JobView{}, err
		}
		job.Result = &result
	}
	return publicJob(job, true), nil
}

func (m *memoryRepository) CancelJob(ctx context.Context, projectID, userID, jobID string) (JobView, error) {
	if err := ctx.Err(); err != nil {
		return JobView{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	job := m.data.Jobs[jobID]
	if !application.CanViewJob(membershipOf(m.data, projectID, userID), job.ProjectID, job.UserID, application.Action(job.Kind)) {
		return JobView{}, ErrNotFound
	}
	if job.Status != queued && job.Status != running && job.Status != waiting {
		return JobView{}, conflictErr("job has already finished")
	}
	job.Status, job.Phase = canceled, canceled
	m.data.Jobs[jobID] = job
	return publicJob(job, false), nil
}

func (m *memoryRepository) ReauthorizeJob(ctx context.Context, projectID, userID, jobID string) (JobView, error) {
	if err := ctx.Err(); err != nil {
		return JobView{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	job := m.data.Jobs[jobID]
	if !application.CanViewJob(membershipOf(m.data, projectID, userID), job.ProjectID, job.UserID, application.Action(job.Kind)) {
		return JobView{}, ErrNotFound
	}
	if job.UserID != userID || job.Status != waiting {
		return JobView{}, conflictErr("only the waiting job's initiator can resume it")
	}
	job.Status, job.Phase, job.Error = queued, queued, ""
	m.data.Jobs[jobID] = job
	return publicJob(job, false), nil
}

func (m *memoryRepository) RetryJob(ctx context.Context, projectID, userID, jobID string) (JobView, error) {
	if err := ctx.Err(); err != nil {
		return JobView{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	job := m.data.Jobs[jobID]
	if !application.CanViewJob(membershipOf(m.data, projectID, userID), job.ProjectID, job.UserID, application.Action(job.Kind)) {
		return JobView{}, ErrNotFound
	}
	if job.UserID != userID || job.Status != failed {
		return JobView{}, conflictErr("only the failed job's initiator can retry it")
	}
	if job.Train != nil && m.data.Datasets[job.Train.DatasetID].ProjectID != projectID {
		return JobView{}, conflictErr("training dataset was deleted")
	}
	job.Status, job.Phase, job.Error = queued, queued, ""
	m.data.Jobs[jobID] = job
	return publicJob(job, false), nil
}

func (m *memoryRepository) SetMember(ctx context.Context, projectID, actorUserID, targetUserID string, role application.Role) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	project := m.data.Projects[projectID]
	if err := application.ValidateMembershipChange(membershipOf(m.data, projectID, actorUserID), project.Members, projectID, actorUserID, targetUserID, role); err != nil {
		if errors.Is(err, application.ErrInvalidMembership) {
			return invalidErr(err.Error())
		}
		return err
	}
	if role == "" {
		delete(project.Members, targetUserID)
	} else {
		project.Members[targetUserID] = role
	}
	return nil
}

func (m *memoryRepository) WaitForJob(context.Context) <-chan struct{} { return m.notify }

func (m *memoryRepository) ClaimJob(ctx context.Context, workerID string, leaseTTL time.Duration) (Job, error) {
	if err := ctx.Err(); err != nil {
		return Job{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	var selected Job
	for _, job := range m.data.Jobs {
		eligible := job.Status == queued || (job.Status == running && !job.LeaseUntil.IsZero() && now.After(job.LeaseUntil))
		if eligible && (selected.ID == "" || job.Sequence < selected.Sequence) {
			selected = job
		}
	}
	if selected.ID == "" {
		return Job{}, ErrNoJob
	}
	selected.Status = running
	selected.Attempt++
	selected.WorkerID = workerID
	if leaseTTL > 0 {
		selected.LeaseUntil = now.Add(leaseTTL)
	}
	selected.Phase = selected.Kind
	m.data.Jobs[selected.ID] = selected
	return selected, nil
}

func (m *memoryRepository) RenewJob(ctx context.Context, job Job, workerID string, leaseTTL time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := access(m.data, job); err != nil {
		return err
	}
	current := m.data.Jobs[job.ID]
	if workerID != "" && current.WorkerID != "" && current.WorkerID != workerID {
		return ErrStaleJob
	}
	if leaseTTL > 0 {
		current.LeaseUntil = time.Now().Add(leaseTTL)
		m.data.Jobs[job.ID] = current
	}
	return nil
}

func (m *memoryRepository) LoadDataset(ctx context.Context, projectID, datasetID string) (Dataset, error) {
	if err := ctx.Err(); err != nil {
		return Dataset{}, err
	}
	m.mu.Lock()
	ds := m.data.Datasets[datasetID]
	m.mu.Unlock()
	if ds.ProjectID != projectID {
		return Dataset{}, ErrNotFound
	}
	return m.hydrateDataset(ctx, ds)
}

func (m *memoryRepository) LoadVersion(ctx context.Context, projectID, versionID string) (Version, error) {
	if err := ctx.Err(); err != nil {
		return Version{}, err
	}
	m.mu.Lock()
	v := m.data.Versions[versionID]
	m.mu.Unlock()
	if v.ProjectID != projectID {
		return Version{}, ErrNotFound
	}
	return m.hydrateVersion(ctx, v)
}

func (m *memoryRepository) GetFitCheckpoint(ctx context.Context, job Job, requestID string) (model.FitHandle, bool, error) {
	if err := ctx.Err(); err != nil {
		return model.FitHandle{}, false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := access(m.data, job); err != nil {
		return model.FitHandle{}, false, err
	}
	h := m.data.Jobs[job.ID].Fits[requestID]
	return h, h.ID != "", nil
}

func (m *memoryRepository) RecordFitCheckpoint(ctx context.Context, job Job, requestID string, fit model.FitHandle, phase string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := access(m.data, job); err != nil {
		return err
	}
	current := m.data.Jobs[job.ID]
	if _, ok := current.Fits[requestID]; ok {
		return nil
	}
	nextFits := make(map[string]model.FitHandle, len(current.Fits)+1)
	maps.Copy(nextFits, current.Fits)
	nextFits[requestID] = fit
	current.Fits = nextFits
	current.Completed = len(nextFits)
	current.Phase = phase
	m.data.Jobs[job.ID] = current
	return nil
}

func (m *memoryRepository) RecordProgress(ctx context.Context, job Job, completed int, phase string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := access(m.data, job); err != nil {
		return err
	}
	current := m.data.Jobs[job.ID]
	if completed > current.Completed {
		current.Completed = completed
	}
	if phase != "" {
		current.Phase = phase
	}
	m.data.Jobs[job.ID] = current
	return nil
}

func (m *memoryRepository) CompleteJob(ctx context.Context, job Job, outcome JobOutcome) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var refs []PayloadRef
	var storedVer *Version
	var resRef *PayloadRef
	if outcome.Err == nil {
		if outcome.Version != nil {
			encoded, err := json.Marshal(outcome.Version.Manifest)
			if err != nil {
				return err
			}
			ref, err := m.payloads.Put(ctx, job.ProjectID, "manifest", outcome.Version.ID, encoded)
			if err != nil {
				return err
			}
			refs = append(refs, ref)
			v := *outcome.Version
			v.DatasetID = v.Manifest.DatasetID
			v.ManifestRef = &ref
			v.Manifest = execution.Manifest{}
			storedVer = &v
		}
		if outcome.Result != nil {
			encoded, err := json.Marshal(outcome.Result)
			if err != nil {
				return err
			}
			ref, err := m.payloads.Put(ctx, job.ProjectID, "result", job.ID, encoded)
			if err != nil {
				return err
			}
			refs = append(refs, ref)
			resRef = &ref
		}
	}

	m.mu.Lock()
	current := m.data.Jobs[job.ID]
	if current.Status != running || current.Attempt != job.Attempt {
		m.mu.Unlock()
		return ErrStaleJob
	}
	err := outcome.Err
	if check := access(m.data, job); check != nil {
		err = check
	}
	finished := false
	switch {
	case err != nil:
		current.Status, current.Phase, current.Error = failed, "failed", err.Error()
	default:
		finished = true
		current.Status, current.Phase, current.Completed = success, "finished", current.Total
		if storedVer != nil {
			m.data.Versions[storedVer.ID] = *storedVer
			current.VersionID = storedVer.ID
			current.Fits = nil
		}
		current.ResultRef = resRef
		current.Result = nil
	}
	m.data.Jobs[job.ID] = current
	m.mu.Unlock()
	if !finished {
		for _, ref := range refs {
			_ = m.payloads.Delete(ctx, ref)
		}
	}
	return nil
}

func TestPayloadStoreContract(t *testing.T) {
	backends := []struct {
		name string
		open func(t *testing.T) PayloadStore
	}{
		{"local", func(t *testing.T) PayloadStore { return NewLocalPayloadStore(t.TempDir()) }},
		{"memory", func(t *testing.T) PayloadStore { return NewMemoryPayloadStore() }},
	}
	for _, b := range backends {
		t.Run(b.name, func(t *testing.T) {
			ps := b.open(t)
			dataA := []byte(`{"x":[1,2,3]}`)
			ref, err := ps.Put(t.Context(), "proj", "dataset", "ds-1", dataA)
			if err != nil {
				t.Fatal(err)
			}
			got, err := ps.Get(t.Context(), ref)
			if err != nil || string(got) != string(dataA) {
				t.Fatalf("Get mismatch: %q, %v", got, err)
			}
			// Idempotent repeat put succeeds cleanly.
			ref2, err := ps.Put(t.Context(), "proj", "dataset", "ds-1", dataA)
			if err != nil || ref2 != ref {
				t.Fatalf("idempotent Put mismatch: %+v vs %+v, %v", ref2, ref, err)
			}
			// Different content under same immutable key fails with ErrConflict.
			if _, err := ps.Put(t.Context(), "proj", "dataset", "ds-1", []byte(`{"x":[9]}`)); !errors.Is(err, ErrConflict) {
				t.Fatalf("expected ErrConflict, got %v", err)
			}
			// Tampered checksum or size rejected on Get.
			badRef := ref
			badRef.SHA256 = "0000"
			if _, err := ps.Get(t.Context(), badRef); err == nil {
				t.Fatal("expected checksum mismatch error")
			}
			// Delete removes blob and subsequent Get returns ErrNotFound.
			if err := ps.Delete(t.Context(), ref); err != nil {
				t.Fatal(err)
			}
			if _, err := ps.Get(t.Context(), ref); !errors.Is(err, ErrNotFound) {
				t.Fatalf("expected ErrNotFound after Delete, got %v", err)
			}
		})
	}
}

func TestRepositoryContract(t *testing.T) {
	type repoPair struct {
		api    APIRepository
		worker WorkerRepository
		close  func()
	}
	backends := []struct {
		name string
		open func(t *testing.T) repoPair
	}{
		{"local_store", func(t *testing.T) repoPair {
			s := openTestStore(t, t.TempDir())
			if err := s.Bootstrap("proj", "owner1"); err != nil {
				t.Fatal(err)
			}
			return repoPair{api: s, worker: s, close: func() { _ = s.Close() }}
		}},
		{"memory_repo", func(t *testing.T) repoPair {
			m := newMemoryRepository()
			m.Bootstrap("proj", "owner1")
			return repoPair{api: m, worker: m, close: func() {}}
		}},
	}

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

	for _, b := range backends {
		t.Run(b.name, func(t *testing.T) {
			pair := b.open(t)
			defer pair.close()
			ctx := t.Context()

			// Membership setup & ListProjects.
			if err := pair.api.SetMember(ctx, "proj", "owner1", "creator1", application.RoleCreator); err != nil {
				t.Fatal(err)
			}
			if err := pair.api.SetMember(ctx, "proj", "owner1", "consumer1", application.RoleConsumer); err != nil {
				t.Fatal(err)
			}
			if err := pair.api.SetMember(ctx, "proj", "owner1", "owner1", application.RoleConsumer); err == nil {
				t.Fatal("expected error demoting sole owner")
			}
			projs, err := pair.api.ListProjects(ctx, "creator1")
			if err != nil || len(projs) != 1 || projs[0].Role != application.RoleCreator {
				t.Fatalf("unexpected ListProjects: %+v, %v", projs, err)
			}

			// SaveTwin + stale revision conflict + Consumer forbidden.
			if _, err := pair.api.SaveTwin(ctx, "proj", "consumer1", "", "nope", spec, 0); !errors.Is(err, application.ErrForbidden) {
				t.Fatalf("expected forbidden for consumer SaveTwin, got %v", err)
			}
			twin, err := pair.api.SaveTwin(ctx, "proj", "creator1", "", "Twin 1", spec, 0)
			if err != nil || twin.Revision != 1 {
				t.Fatalf("SaveTwin failed: %+v, %v", twin, err)
			}
			if _, err := pair.api.SaveTwin(ctx, "proj", "creator1", twin.ID, "Twin 1b", spec, 0); !errors.Is(err, ErrConflict) {
				t.Fatalf("expected ErrConflict on stale revision, got %v", err)
			}

			// SaveDataset + GetDataset hydration + CreateTrainJob + Claim/Lease/Checkpoint/Complete.
			ds, err := pair.api.SaveDataset(ctx, "proj", "creator1", Dataset{
				Name: "obs",
				Tables: data.Dataset{
					"t": {IDs: []string{"a", "b", "c"}, Columns: []data.Column{{Name: "x", Values: []float64{1, 2, 3}}, {Name: "y", Values: []float64{2, 4, 6}}}},
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			loadedDS, err := pair.api.GetDataset(ctx, "proj", "creator1", ds.ID)
			if err != nil || len(loadedDS.Tables["t"].IDs) != 3 {
				t.Fatalf("GetDataset hydration failed: %+v, %v", loadedDS, err)
			}

			trainInput := TrainInput{
				DatasetID:      ds.ID,
				ExternalInputs: map[string]data.ColumnRef{"x": {Table: "t", Column: "x"}},
				Mappings: []Mapping{{
					Binding: model.Binding{Stage: "stage", Model: "fit"}, BatchIDs: []string{"a", "b", "c"},
					Responses: map[string]data.ColumnRef{"y": {Table: "t", Column: "y"}}, Connection: "reference",
				}},
				RootSeed: 1, Replicates: 2,
			}
			jv, err := pair.api.CreateTrainJob(ctx, "proj", "creator1", twin.ID, plan, trainInput)
			if err != nil || jv.Status != StatusQueued {
				t.Fatalf("CreateTrainJob failed: %+v, %v", jv, err)
			}

			claimed, err := pair.worker.ClaimJob(ctx, "worker-a", time.Minute)
			if err != nil || claimed.ID != jv.ID || claimed.Attempt != 1 || claimed.WorkerID != "worker-a" {
				t.Fatalf("ClaimJob unexpected: %+v, %v", claimed, err)
			}
			// Stale worker renewal is fenced.
			if err := pair.worker.RenewJob(ctx, claimed, "worker-b", time.Minute); !errors.Is(err, ErrStaleJob) {
				t.Fatalf("expected ErrStaleJob for wrong worker, got %v", err)
			}
			if err := pair.worker.RenewJob(ctx, claimed, "worker-a", time.Minute); err != nil {
				t.Fatal(err)
			}
			// Checkpoints round-trip.
			h := model.FitHandle{ConnectionID: "reference", ID: "fit-1"}
			if err := pair.worker.RecordFitCheckpoint(ctx, claimed, "req-1", h, "fit linear"); err != nil {
				t.Fatal(err)
			}
			gotH, ok, err := pair.worker.GetFitCheckpoint(ctx, claimed, "req-1")
			if err != nil || !ok || gotH != h {
				t.Fatalf("checkpoint mismatch: got=%+v ok=%v err=%v", gotH, ok, err)
			}

			// Dataset cannot be deleted while active training job uses it.
			if err := pair.api.DeleteDataset(ctx, "proj", "creator1", ds.ID); !errors.Is(err, ErrConflict) {
				t.Fatalf("expected ErrConflict deleting dataset in active job, got %v", err)
			}

			// Complete training job atomically.
			manifest := execution.Manifest{
				Version: "v1", RunID: claimed.ID, DatasetID: ds.ID, Plan: plan, SeedVersion: "sha256/v1",
				Cohorts:        []execution.BindingCohort{{Binding: model.Binding{Stage: "stage", Model: "fit"}, BatchIDs: []string{"a", "b", "c"}}},
				Initial:        []execution.BindingFit{{Binding: model.Binding{Stage: "stage", Model: "fit"}, Handle: h}},
				ReplicateCount: 0,
			}
			err = pair.worker.CompleteJob(ctx, claimed, JobOutcome{
				Version: &Version{ID: claimed.ID, ProjectID: "proj", TwinID: twin.ID, Revision: twin.Revision, DatasetID: ds.ID, Manifest: manifest},
			})
			if err != nil {
				t.Fatal(err)
			}
			// Stale second completion rejected.
			if err := pair.worker.CompleteJob(ctx, claimed, JobOutcome{Err: errors.New("late")}); !errors.Is(err, ErrStaleJob) {
				t.Fatalf("expected ErrStaleJob on second CompleteJob, got %v", err)
			}

			// Consumer sees published version in ProjectView and can submit prediction.
			pv, err := pair.api.ProjectView(ctx, "proj", "consumer1")
			if err != nil || len(pv.Versions) != 1 || len(pv.Datasets) != 0 {
				t.Fatalf("unexpected consumer ProjectView: %+v, %v", pv, err)
			}
			_, ver, err := pair.api.GetPredictionInputs(ctx, "proj", "consumer1", twin.ID, claimed.ID)
			if err != nil || ver.ID != claimed.ID {
				t.Fatalf("GetPredictionInputs failed: %+v, %v", ver, err)
			}

			// Clean up twin then dataset.
			if err := pair.api.DeleteTwin(ctx, "proj", "creator1", twin.ID); err != nil {
				t.Fatal(err)
			}
			if err := pair.api.DeleteDataset(ctx, "proj", "creator1", ds.ID); err != nil {
				t.Fatal(err)
			}
		})
	}
}
