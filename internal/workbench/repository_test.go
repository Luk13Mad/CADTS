package workbench

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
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
	"github.com/Luk13Mad/cadts/internal/remote"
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

func (m *memoryRepository) CreateProject(ctx context.Context, userID, name string) (SessionProject, error) {
	if err := ctx.Err(); err != nil {
		return SessionProject{}, err
	}
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return SessionProject{}, invalidErr("project name is required")
	}
	if strings.TrimSpace(userID) == "" {
		return SessionProject{}, application.ErrForbidden
	}
	project := Project{
		ID:      rand.Text(),
		Name:    trimmed,
		Members: map[string]application.Role{userID: application.RoleOwner},
	}
	m.mu.Lock()
	m.data.Projects[project.ID] = project
	m.mu.Unlock()
	return SessionProject{ID: project.ID, Name: project.Name, Role: application.RoleOwner}, nil
}

func (m *memoryRepository) Membership(ctx context.Context, projectID, userID string) (application.Membership, error) {
	if err := ctx.Err(); err != nil {
		return application.Membership{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return membershipOf(m.data, projectID, userID), nil
}

func (m *memoryRepository) ListMembers(ctx context.Context, projectID, actorUserID string) ([]ProjectMember, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := application.Authorize(membershipOf(m.data, projectID, actorUserID), projectID, actorUserID, application.ActionManageMembers); err != nil {
		return nil, err
	}
	project := m.data.Projects[projectID]
	members := make([]ProjectMember, 0, len(project.Members))
	for uid, role := range project.Members {
		members = append(members, ProjectMember{UserID: uid, Role: role})
	}
	slices.SortFunc(members, func(a, b ProjectMember) int { return cmp.Compare(a.UserID, b.UserID) })
	return members, nil
}

func (m *memoryRepository) ProjectView(ctx context.Context, projectID, userID string, query ProjectQuery) (ProjectView, error) {
	if err := ctx.Err(); err != nil {
		return ProjectView{}, err
	}
	jobsLimit, err := NormalizePageLimit(query.JobsLimit)
	if err != nil {
		return ProjectView{}, err
	}
	versionsLimit, err := NormalizePageLimit(query.VersionsLimit)
	if err != nil {
		return ProjectView{}, err
	}
	jobsCursor, err := DecodeCursor(query.JobsCursor)
	if err != nil {
		return ProjectView{}, err
	}
	versionsCursor, err := DecodeCursor(query.VersionsCursor)
	if err != nil {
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
	var allJobs []JobView
	for _, j := range m.data.Jobs {
		if application.CanViewJob(membership, j.ProjectID, j.UserID, application.Action(j.Kind)) {
			allJobs = append(allJobs, publicJob(j, false))
		}
	}
	m.mu.Unlock()

	view.TotalVersions = len(rawVersions)
	pageVersions, nextVersionsCursor := paginateSortedVersions(rawVersions, jobSeq, versionsLimit, versionsCursor)
	view.NextVersionsCursor = nextVersionsCursor
	for _, v := range pageVersions {
		hydrated, err := m.hydrateVersion(ctx, v)
		if err != nil {
			return ProjectView{}, err
		}
		view.Versions = append(view.Versions, BuildVersionView(hydrated))
	}
	view.TotalJobs = len(allJobs)
	view.Jobs, view.NextJobsCursor = paginateSortedJobs(allJobs, jobSeq, jobsLimit, jobsCursor)
	slices.SortFunc(view.Twins, func(a, b Twin) int { return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.ID, b.ID)) })
	slices.SortFunc(view.Datasets, func(a, b DatasetSummary) int { return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.ID, b.ID)) })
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
		if j.ProjectID == projectID && j.TwinID == twinID && (j.Status == queued || j.Status == running || j.Status == waiting) {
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

func (m *memoryRepository) CreateTrainJob(ctx context.Context, projectID, userID, twinID string, plan process.CompiledPlan, input TrainInput, opts SubmissionOptions) (JobView, error) {
	if err := ctx.Err(); err != nil {
		return JobView{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := application.Authorize(membershipOf(m.data, projectID, userID), projectID, userID, application.ActionTrain); err != nil {
		return JobView{}, err
	}
	if opts.IdempotencyKey != "" {
		for _, candidate := range m.data.Jobs {
			if candidate.ProjectID == projectID && candidate.UserID == userID && candidate.Kind == "train" && candidate.IdempotencyKey == opts.IdempotencyKey {
				if candidate.RequestDigest != opts.RequestDigest {
					return JobView{}, conflictErr("idempotency key already used with a different request")
				}
				return publicJob(candidate, false), nil
			}
		}
	}
	twin := m.data.Twins[twinID]
	if twin.ProjectID != projectID || m.data.Datasets[input.DatasetID].ProjectID != projectID {
		return JobView{}, ErrNotFound
	}
	m.data.Sequence++
	job := Job{
		ID: rand.Text(), ProjectID: projectID, UserID: userID, TwinID: twin.ID, Revision: twin.Revision,
		Kind: "train", Status: queued, Phase: queued, Sequence: m.data.Sequence,
		IdempotencyKey: opts.IdempotencyKey, RequestDigest: opts.RequestDigest,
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

func (m *memoryRepository) CreatePredictJob(ctx context.Context, projectID, userID, twinID string, version Version, input PredictInput, opts SubmissionOptions) (JobView, error) {
	if err := ctx.Err(); err != nil {
		return JobView{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := application.Authorize(membershipOf(m.data, projectID, userID), projectID, userID, application.ActionPredict); err != nil {
		return JobView{}, err
	}
	if opts.IdempotencyKey != "" {
		for _, candidate := range m.data.Jobs {
			if candidate.ProjectID == projectID && candidate.UserID == userID && candidate.Kind == "predict" && candidate.IdempotencyKey == opts.IdempotencyKey {
				if candidate.RequestDigest != opts.RequestDigest {
					return JobView{}, conflictErr("idempotency key already used with a different request")
				}
				return publicJob(candidate, false), nil
			}
		}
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
		IdempotencyKey: opts.IdempotencyKey, RequestDigest: opts.RequestDigest,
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
	job.NextEligibleAt = time.Time{}
	job.WaitingSince = time.Time{}
	job.RetryCount = 0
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
	job.NextEligibleAt = time.Time{}
	job.WaitingSince = time.Time{}
	job.RetryCount = 0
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
		queuedReady := job.Status == queued && (job.NextEligibleAt.IsZero() || !now.Before(job.NextEligibleAt))
		leaseExpired := job.Status == running && !job.LeaseUntil.IsZero() && now.After(job.LeaseUntil)
		if (queuedReady || leaseExpired) && (selected.ID == "" || job.Sequence < selected.Sequence) {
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
	check := access(m.data, job)
	if errors.Is(check, ErrStaleJob) {
		m.mu.Unlock()
		for _, ref := range refs {
			_ = m.payloads.Delete(ctx, ref)
		}
		return ErrStaleJob
	}
	current := m.data.Jobs[job.ID]
	err := outcome.Err
	if check != nil {
		err = check
	}
	finished := false
	switch {
	case errors.Is(err, remote.ErrReauthorization):
		current.Status, current.Phase = waiting, "authorization"
		current.Error = remote.ErrReauthorization.Error()
		if current.WaitingSince.IsZero() {
			current.WaitingSince = time.Now().UTC()
		}
	case err != nil && !outcome.RetryAt.IsZero() && check == nil:
		current.Status, current.Phase, current.Error = queued, "retrying", err.Error()
		current.RetryCount++
		current.NextEligibleAt = outcome.RetryAt
		current.WorkerID = ""
	case err != nil:
		current.Status, current.Phase, current.Error = failed, "failed", err.Error()
	default:
		finished = true
		current.Status, current.Phase, current.Completed = success, "finished", current.Total
		current.NextEligibleAt = time.Time{}
		if storedVer != nil {
			m.data.Versions[storedVer.ID] = *storedVer
			current.VersionID = storedVer.ID
			current.Fits = nil
		}
		current.ResultRef = resRef
		current.Result = nil
	}
	current.LeaseUntil = time.Time{}
	m.data.Jobs[job.ID] = current
	m.mu.Unlock()
	if !finished {
		for _, ref := range refs {
			_ = m.payloads.Delete(ctx, ref)
		}
	}
	return nil
}

func (m *memoryRepository) ExpireWaitingJobs(ctx context.Context, cutoff time.Time) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	expired := 0
	for id, job := range m.data.Jobs {
		if job.Status == waiting && !job.WaitingSince.IsZero() && job.WaitingSince.Before(cutoff) {
			job.Status = failed
			job.Phase = "expired"
			job.Error = "authorization wait expired"
			job.LeaseUntil = time.Time{}
			m.data.Jobs[id] = job
			expired++
		}
	}
	return expired, nil
}

func (m *memoryRepository) ProjectExists(ctx context.Context, projectID string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.data.Projects[projectID]
	return ok, nil
}

func (m *memoryRepository) UserExists(ctx context.Context, userID string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return strings.TrimSpace(userID) != "", nil
}

func (m *memoryRepository) ImportRecordSet(ctx context.Context, bundle ImportedWorkspace) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	project, ok := m.data.Projects[bundle.Project.ID]
	if !ok {
		return ErrNotFound
	}
	if project.Members == nil {
		project.Members = make(map[string]application.Role)
	}
	for uid, role := range bundle.Project.Members {
		project.Members[uid] = role
	}
	m.data.Projects[bundle.Project.ID] = project
	for _, tw := range bundle.Twins {
		m.data.Twins[tw.ID] = tw
	}
	for _, ds := range bundle.Datasets {
		m.data.Datasets[ds.ID] = ds
	}
	for _, job := range bundle.Jobs {
		m.data.Jobs[job.ID] = job
	}
	for _, ver := range bundle.Versions {
		v := ver
		v.Manifest = execution.Manifest{}
		m.data.Versions[v.ID] = v
	}
	if bundle.MaxSequence > m.data.Sequence {
		m.data.Sequence = bundle.MaxSequence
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
			VerifyPayloadStoreContract(t, b.open(t))
		})
	}
}

func TestPayloadCleanupRetention(t *testing.T) {
	ctx := t.Context()
	mem := NewMemoryPayloadStore()
	keepRef, err := mem.Put(ctx, "proj", "dataset", "keep", []byte(`{"a":1}`))
	if err != nil {
		t.Fatal(err)
	}
	recentRef, err := mem.Put(ctx, "proj", "dataset", "recent", []byte(`{"a":2}`))
	if err != nil {
		t.Fatal(err)
	}
	oldRef, err := mem.Put(ctx, "proj", "dataset", "stale", []byte(`{"a":3}`))
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	mem.SetModTimeForTest(oldRef.Key, now.Add(-2*time.Hour))
	mem.SetModTimeForTest(recentRef.Key, now.Add(-10*time.Minute))

	deleted, err := CleanupUnreferencedPayloads(ctx, mem, "proj/", map[string]bool{keepRef.Key: true}, time.Hour, now)
	if err != nil || deleted != 1 {
		t.Fatalf("expected 1 deleted object, got %d, err=%v", deleted, err)
	}
	if _, err := mem.Get(ctx, keepRef); err != nil {
		t.Fatalf("referenced object should remain: %v", err)
	}
	if _, err := mem.Get(ctx, recentRef); err != nil {
		t.Fatalf("in-window object should remain: %v", err)
	}
	if _, err := mem.Get(ctx, oldRef); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expired unreferenced object should be deleted, got %v", err)
	}

	// Verify LocalPayloadStore cleanup too.
	local := NewLocalPayloadStore(t.TempDir())
	localOld, err := local.Put(ctx, "proj", "result", "orphan", []byte(`{"ok":true}`))
	if err != nil {
		t.Fatal(err)
	}
	deleted, err = CleanupUnreferencedPayloads(ctx, local, "proj/", map[string]bool{}, 0, time.Now().UTC().Add(time.Second))
	if err != nil || deleted != 1 {
		t.Fatalf("expected 1 deleted local object, got %d, err=%v", deleted, err)
	}
	if _, err := local.Get(ctx, localOld); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected local orphan deletion, got %v", err)
	}
}

func TestRepositoryContract(t *testing.T) {
	t.Run("local_store", func(t *testing.T) {
		VerifyRepositoryContract(t, func(t testing.TB) (APIRepository, WorkerRepository, func(projectID, userID string)) {
			s, err := OpenStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = s.Close() })
			return s, s, func(projectID, userID string) {
				if err := s.Bootstrap(projectID, userID); err != nil {
					t.Fatal(err)
				}
			}
		})
	})
	t.Run("memory_repo", func(t *testing.T) {
		VerifyRepositoryContract(t, func(t testing.TB) (APIRepository, WorkerRepository, func(projectID, userID string)) {
			m := newMemoryRepository()
			return m, m, m.Bootstrap
		})
	})
}

func TestAPIHostedFlowsAndPagination(t *testing.T) {
	mem := newMemoryRepository()
	makeAPI := func() http.Handler {
		return API{
			Repo:        mem,
			Catalog:     reference.Catalog(),
			Connections: map[string]bool{"reference": true},
			Engine:      stubEngine{},
			Identify: func(r *http.Request) (string, error) {
				u := r.Header.Get("X-User")
				if u == "" {
					return "", errors.New("missing user")
				}
				return u, nil
			},
		}.Handler()
	}
	apiA := makeAPI()
	apiB := makeAPI()
	call := func(h http.Handler, user, method, path, body string) *httptest.ResponseRecorder {
		var rbody *strings.Reader
		if body != "" {
			rbody = strings.NewReader(body)
		} else {
			rbody = strings.NewReader("")
		}
		req := httptest.NewRequest(method, path, rbody)
		req.Header.Set("X-User", user)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	// Create project via POST /api/v1/projects.
	res := call(apiA, "owner1", "POST", "/api/v1/projects", `{"Name":"Hosted Project"}`)
	if res.Code != http.StatusCreated {
		t.Fatalf("create project failed: %d %s", res.Code, res.Body)
	}
	var createdProj SessionProject
	if err := json.Unmarshal(res.Body.Bytes(), &createdProj); err != nil {
		t.Fatal(err)
	}
	projPrefix := "/api/v1/projects/" + createdProj.ID

	// Add creator + two consumers via PUT /members and verify GET /members RBAC.
	if got := call(apiA, "owner1", "PUT", projPrefix+"/members/creator1", `{"Role":"creator"}`); got.Code != http.StatusNoContent {
		t.Fatalf("set creator member failed: %d %s", got.Code, got.Body)
	}
	if got := call(apiA, "owner1", "PUT", projPrefix+"/members/consumer1", `{"Role":"consumer"}`); got.Code != http.StatusNoContent {
		t.Fatalf("set consumer1 failed: %d %s", got.Code, got.Body)
	}
	if got := call(apiA, "owner1", "PUT", projPrefix+"/members/consumer2", `{"Role":"consumer"}`); got.Code != http.StatusNoContent {
		t.Fatalf("set consumer2 failed: %d %s", got.Code, got.Body)
	}
	if got := call(apiB, "creator1", "GET", projPrefix+"/members", ""); got.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for creator listing members, got %d", got.Code)
	}
	membersRes := call(apiB, "owner1", "GET", projPrefix+"/members", "")
	if membersRes.Code != http.StatusOK {
		t.Fatalf("owner list members failed: %d %s", membersRes.Code, membersRes.Body)
	}
	var members []ProjectMember
	if err := json.Unmarshal(membersRes.Body.Bytes(), &members); err != nil || len(members) != 4 {
		t.Fatalf("unexpected members: %+v, err=%v", members, err)
	}

	// Two independent API instances share revision state and reject stale edits with 409.
	spec := process.DAGSpec{
		Version: "v1",
		Stages: []process.DAGStage{{ID: "stage", Inputs: []string{"x"}, Outputs: []string{"y"},
			Models: []process.StageModel{{ID: "fit", ModelRef: "linear/v1", Inputs: map[string]string{"x": "x"}, Outputs: map[string]string{"y": "y"}}}}},
		ExternalInputs: map[string][]process.PortRef{"x": {{Stage: "stage", Port: "x"}}},
	}
	twinBody, _ := json.Marshal(map[string]any{"Name": "Shared", "Spec": spec, "Revision": 0})
	saveRes := call(apiA, "creator1", "POST", projPrefix+"/twins", string(twinBody))
	if saveRes.Code != http.StatusOK {
		t.Fatalf("saveTwin via apiA failed: %d %s", saveRes.Code, saveRes.Body)
	}
	var twin Twin
	_ = json.Unmarshal(saveRes.Body.Bytes(), &twin)
	// Update via apiB to revision 2.
	updB, _ := json.Marshal(map[string]any{"Name": "Shared v2", "Spec": spec, "Revision": 1})
	if got := call(apiB, "owner1", "PUT", projPrefix+"/twins/"+twin.ID, string(updB)); got.Code != http.StatusOK {
		t.Fatalf("saveTwin via apiB failed: %d %s", got.Code, got.Body)
	}
	// Stale revision 1 update via apiA returns 409 Conflict.
	updA, _ := json.Marshal(map[string]any{"Name": "Stale v2", "Spec": spec, "Revision": 1})
	if got := call(apiA, "creator1", "PUT", projPrefix+"/twins/"+twin.ID, string(updA)); got.Code != http.StatusConflict {
		t.Fatalf("expected 409 Conflict on stale revision, got %d %s", got.Code, got.Body)
	}

	// Create dataset, submit 3 jobs, test consumer isolation and bounded pagination.
	ds := Dataset{Name: "obs", Tables: data.Dataset{"t": {IDs: []string{"a", "b"}, Columns: []data.Column{{Name: "x", Values: []float64{1, 2}}, {Name: "y", Values: []float64{2, 4}}}}}}
	dsRaw, _ := json.Marshal(ds)
	dsRes := call(apiA, "creator1", "POST", projPrefix+"/datasets", string(dsRaw))
	if dsRes.Code != http.StatusCreated {
		t.Fatalf("saveDataset failed: %d %s", dsRes.Code, dsRes.Body)
	}
	var savedDS Dataset
	_ = json.Unmarshal(dsRes.Body.Bytes(), &savedDS)

	plan, _ := process.Compile(spec, reference.Catalog())
	trainInput := TrainInput{
		DatasetID:      savedDS.ID,
		ExternalInputs: map[string]data.ColumnRef{"x": {Table: "t", Column: "x"}},
		Mappings: []Mapping{{
			Binding: model.Binding{Stage: "stage", Model: "fit"}, BatchIDs: []string{"a", "b"},
			Responses: map[string]data.ColumnRef{"y": {Table: "t", Column: "y"}}, Connection: "reference",
		}},
		Replicates: 0, RootSeed: 1,
	}
	for range 3 {
		jv, err := mem.CreateTrainJob(t.Context(), createdProj.ID, "creator1", twin.ID, plan, trainInput, SubmissionOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if jv.ID == "" {
			t.Fatal("missing job id")
		}
	}
	// Invalid pagination queries return 400.
	if got := call(apiB, "owner1", "GET", projPrefix+"?jobsLimit=-1", ""); got.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on negative jobsLimit, got %d", got.Code)
	}
	if got := call(apiB, "owner1", "GET", projPrefix+"?jobsCursor=not-valid", ""); got.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on invalid cursor, got %d", got.Code)
	}
	p1 := call(apiB, "owner1", "GET", projPrefix+"?jobsLimit=2", "")
	if p1.Code != http.StatusOK {
		t.Fatalf("page1 failed: %d %s", p1.Code, p1.Body)
	}
	var view1 ProjectView
	_ = json.Unmarshal(p1.Body.Bytes(), &view1)
	if view1.TotalJobs != 3 || len(view1.Jobs) != 2 || view1.NextJobsCursor == "" {
		t.Fatalf("unexpected paginated view1: %+v", view1)
	}
	p2 := call(apiB, "owner1", "GET", projPrefix+"?jobsLimit=2&jobsCursor="+view1.NextJobsCursor, "")
	var view2 ProjectView
	_ = json.Unmarshal(p2.Body.Bytes(), &view2)
	if len(view2.Jobs) != 1 || view2.NextJobsCursor != "" {
		t.Fatalf("unexpected paginated view2: %+v", view2)
	}
	// Simulated interruption after PayloadStore.Put leaves no exposed dataset and gets cleaned after retention window.
	orphan, err := mem.payloads.Put(t.Context(), createdProj.ID, "dataset", "uncommitted-ds", []byte(`{"orphan":true}`))
	if err != nil {
		t.Fatal(err)
	}
	mem.payloads.(*MemoryPayloadStore).SetModTimeForTest(orphan.Key, time.Now().UTC().Add(-2*time.Hour))
	pvCheck := call(apiA, "owner1", "GET", projPrefix, "")
	if strings.Contains(pvCheck.Body.String(), "uncommitted-ds") {
		t.Fatalf("uncommitted payload leaked into ProjectView")
	}
	deleted, err := CleanupUnreferencedPayloads(t.Context(), mem.payloads.(ListablePayloadStore), createdProj.ID+"/", map[string]bool{savedDS.TablesRef.Key: true}, time.Hour, time.Now().UTC())
	if err != nil || deleted != 1 {
		t.Fatalf("expected orphan cleanup to delete 1 blob, got %d err=%v", deleted, err)
	}
	_ = application.ActionPredict
}
