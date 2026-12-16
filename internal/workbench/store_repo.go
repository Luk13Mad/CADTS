package workbench

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/Luk13Mad/cadts/internal/application"
	"github.com/Luk13Mad/cadts/internal/execution"
	"github.com/Luk13Mad/cadts/internal/model"
	"github.com/Luk13Mad/cadts/internal/process"
	"github.com/Luk13Mad/cadts/internal/remote"
)

var (
	_ APIRepository    = (*Store)(nil)
	_ WorkerRepository = (*Store)(nil)
	_ ImportRepository = (*Store)(nil)
)

func membershipOf(s state, project, user string) application.Membership {
	return application.Membership{
		ProjectID: project,
		UserID:    user,
		Role:      s.Projects[project].Members[user],
	}
}

func access(s state, job Job) error {
	current := s.Jobs[job.ID]
	if current.Status != running || current.Attempt != job.Attempt {
		return ErrStaleJob
	}
	if job.WorkerID != "" && current.WorkerID != "" && current.WorkerID != job.WorkerID {
		return ErrStaleJob
	}
	if !current.LeaseUntil.IsZero() && time.Now().After(current.LeaseUntil) {
		return ErrStaleJob
	}
	return application.Authorize(membershipOf(s, job.ProjectID, job.UserID), job.ProjectID, job.UserID, application.Action(job.Kind))
}

func publicJob(job Job, includeResult bool) JobView {
	view := JobView{
		ID: job.ID, Kind: job.Kind, Status: job.Status, TwinID: job.TwinID, UserID: job.UserID,
		Phase: job.Phase, Error: job.Error, VersionID: job.VersionID, Completed: job.Completed, Total: job.Total,
	}
	if includeResult {
		view.Result = job.Result
	}
	return view
}

func (s *Store) hydrateDataset(ctx context.Context, ds Dataset) (Dataset, error) {
	if len(ds.Tables) == 0 && ds.TablesRef != nil {
		raw, err := s.payloads.Get(ctx, *ds.TablesRef)
		if err != nil {
			return Dataset{}, err
		}
		if err := json.Unmarshal(raw, &ds.Tables); err != nil {
			return Dataset{}, fmt.Errorf("decode dataset payload %s: %w", ds.ID, err)
		}
	}
	return ds, nil
}

func (s *Store) hydrateVersion(ctx context.Context, v Version) (Version, error) {
	if v.Manifest.Version == "" && v.ManifestRef != nil {
		raw, err := s.payloads.Get(ctx, *v.ManifestRef)
		if err != nil {
			return Version{}, err
		}
		if err := json.Unmarshal(raw, &v.Manifest); err != nil {
			return Version{}, fmt.Errorf("decode manifest payload %s: %w", v.ID, err)
		}
	}
	return v, nil
}

func (s *Store) hydrateJob(ctx context.Context, j Job) (Job, error) {
	if j.Result == nil && j.ResultRef != nil {
		raw, err := s.payloads.Get(ctx, *j.ResultRef)
		if err != nil {
			return Job{}, err
		}
		var result execution.IntervalPrediction
		if err := json.Unmarshal(raw, &result); err != nil {
			return Job{}, fmt.Errorf("decode result payload %s: %w", j.ID, err)
		}
		j.Result = &result
	}
	return j, nil
}

func datasetTableNames(ds Dataset) []string {
	if len(ds.TableNames) > 0 {
		return slices.Clone(ds.TableNames)
	}
	names := make([]string, 0, len(ds.Tables))
	for name := range ds.Tables {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

func (s *Store) ListProjects(ctx context.Context, userID string) ([]SessionProject, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	projects := []SessionProject{}
	s.view(func(st state) {
		for _, p := range st.Projects {
			if role := p.Members[userID]; application.Can(role, application.ActionPredict) {
				projects = append(projects, SessionProject{ID: p.ID, Name: p.Name, Role: role})
			}
		}
	})
	slices.SortFunc(projects, func(a, b SessionProject) int { return cmp.Compare(a.ID, b.ID) })
	return projects, nil
}

func (s *Store) CreateProject(ctx context.Context, userID, name string) (SessionProject, error) {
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
	if err := s.update(func(st *state) error {
		st.Projects[project.ID] = project
		return nil
	}); err != nil {
		return SessionProject{}, err
	}
	return SessionProject{ID: project.ID, Name: project.Name, Role: application.RoleOwner}, nil
}

func (s *Store) Membership(ctx context.Context, projectID, userID string) (application.Membership, error) {
	if err := ctx.Err(); err != nil {
		return application.Membership{}, err
	}
	var m application.Membership
	s.view(func(st state) { m = membershipOf(st, projectID, userID) })
	return m, nil
}

func (s *Store) ListMembers(ctx context.Context, projectID, actorUserID string) ([]ProjectMember, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var members []ProjectMember
	var err error
	s.view(func(st state) {
		if err = application.Authorize(membershipOf(st, projectID, actorUserID), projectID, actorUserID, application.ActionManageMembers); err != nil {
			return
		}
		project := st.Projects[projectID]
		members = make([]ProjectMember, 0, len(project.Members))
		for uid, role := range project.Members {
			members = append(members, ProjectMember{UserID: uid, Role: role})
		}
		slices.SortFunc(members, func(a, b ProjectMember) int { return cmp.Compare(a.UserID, b.UserID) })
	})
	return members, err
}

// BuildVersionView builds a public VersionView summary from a hydrated Version.
func BuildVersionView(v Version) VersionView {
	view := VersionView{
		ID: v.ID, TwinID: v.TwinID,
		Replicates: v.Manifest.ReplicateCount, Revision: v.Revision,
		Plan: v.Manifest.Plan,
	}
	for _, edge := range v.Manifest.Alignment {
		view.MeasuredInputs += len(edge.Measured)
	}
	for _, step := range v.Manifest.Plan.Steps {
		if step.Stage != nil {
			for _, binding := range step.Stage.Models {
				for _, output := range binding.Results {
					view.Targets = append(view.Targets, output.Port)
				}
			}
		}
	}
	return view
}

func paginateSortedJobs(all []JobView, jobSeq map[string]uint64, limit int, cursor PageCursor) ([]JobView, string) {
	slices.SortFunc(all, func(a, b JobView) int {
		return cmp.Or(cmp.Compare(jobSeq[b.ID], jobSeq[a.ID]), cmp.Compare(a.ID, b.ID))
	})
	start := 0
	if cursor.ID != "" {
		start = len(all)
		for i, item := range all {
			seq := jobSeq[item.ID]
			if seq < cursor.Sequence || (seq == cursor.Sequence && item.ID > cursor.ID) {
				start = i
				break
			}
		}
	}
	end := min(start+limit, len(all))
	page := append([]JobView{}, all[start:end]...)
	var next string
	if end < len(all) && len(page) > 0 {
		last := page[len(page)-1]
		next = EncodeCursor(jobSeq[last.ID], 0, last.ID)
	}
	return page, next
}

func paginateSortedVersions(all []Version, jobSeq map[string]uint64, limit int, cursor PageCursor) ([]Version, string) {
	slices.SortFunc(all, func(a, b Version) int {
		return cmp.Or(cmp.Compare(jobSeq[b.ID], jobSeq[a.ID]), cmp.Compare(b.Revision, a.Revision), cmp.Compare(a.ID, b.ID))
	})
	start := 0
	if cursor.ID != "" {
		start = len(all)
		for i, item := range all {
			seq := jobSeq[item.ID]
			if seq < cursor.Sequence || (seq == cursor.Sequence && item.Revision < cursor.Revision) || (seq == cursor.Sequence && item.Revision == cursor.Revision && item.ID > cursor.ID) {
				start = i
				break
			}
		}
	}
	end := min(start+limit, len(all))
	page := append([]Version{}, all[start:end]...)
	var next string
	if end < len(all) && len(page) > 0 {
		last := page[len(page)-1]
		next = EncodeCursor(jobSeq[last.ID], last.Revision, last.ID)
	}
	return page, next
}

func (s *Store) ProjectView(ctx context.Context, projectID, userID string, query ProjectQuery) (ProjectView, error) {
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
	var result ProjectView
	var rawVersions []Version
	var allJobs []JobView
	var jobSeq map[string]uint64
	s.view(func(st state) {
		membership := membershipOf(st, projectID, userID)
		if err = application.Authorize(membership, projectID, userID, application.ActionPredict); err != nil {
			return
		}
		project := st.Projects[projectID]
		role := membership.Role
		result.Project = SessionProject{ID: project.ID, Name: project.Name, Role: role}
		result.Twins, result.Datasets, result.Versions, result.Jobs = []Twin{}, []DatasetSummary{}, []VersionView{}, []JobView{}
		jobSeq = make(map[string]uint64, len(st.Jobs))
		for jobID, job := range st.Jobs {
			if job.ProjectID == projectID {
				jobSeq[jobID] = job.Sequence
			}
		}
		visible := make(map[string]bool)
		for _, version := range st.Versions {
			if version.ProjectID != projectID {
				continue
			}
			visible[version.TwinID] = true
			rawVersions = append(rawVersions, version)
		}
		for _, twin := range st.Twins {
			if twin.ProjectID == projectID && (role != application.RoleConsumer || visible[twin.ID]) {
				if role == application.RoleConsumer {
					twin = Twin{ID: twin.ID, Name: twin.Name, ProjectID: twin.ProjectID}
				}
				result.Twins = append(result.Twins, twin)
			}
		}
		if application.Can(role, application.ActionTrain) {
			for _, dataset := range st.Datasets {
				if dataset.ProjectID == projectID {
					result.Datasets = append(result.Datasets, DatasetSummary{
						ID: dataset.ID, ProjectID: dataset.ProjectID, Name: dataset.Name, TableNames: datasetTableNames(dataset),
					})
				}
			}
		}
		for _, job := range st.Jobs {
			if application.CanViewJob(membership, job.ProjectID, job.UserID, application.Action(job.Kind)) {
				allJobs = append(allJobs, publicJob(job, false))
			}
		}
	})
	if err != nil {
		return ProjectView{}, err
	}
	result.TotalVersions = len(rawVersions)
	pageVersions, nextVersionsCursor := paginateSortedVersions(rawVersions, jobSeq, versionsLimit, versionsCursor)
	result.NextVersionsCursor = nextVersionsCursor
	for _, version := range pageVersions {
		hydrated, err := s.hydrateVersion(ctx, version)
		if err != nil {
			return ProjectView{}, err
		}
		result.Versions = append(result.Versions, BuildVersionView(hydrated))
	}
	result.TotalJobs = len(allJobs)
	result.Jobs, result.NextJobsCursor = paginateSortedJobs(allJobs, jobSeq, jobsLimit, jobsCursor)
	slices.SortFunc(result.Twins, func(a, b Twin) int {
		return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.ID, b.ID))
	})
	slices.SortFunc(result.Datasets, func(a, b DatasetSummary) int {
		return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.ID, b.ID))
	})
	return result, nil
}

func (s *Store) SaveTwin(ctx context.Context, projectID, userID, twinID, name string, spec process.DAGSpec, expectedRevision int) (Twin, error) {
	if err := ctx.Err(); err != nil {
		return Twin{}, err
	}
	var twin Twin
	err := s.update(func(st *state) error {
		if err := application.Authorize(membershipOf(*st, projectID, userID), projectID, userID, application.ActionTrain); err != nil {
			return err
		}
		if strings.TrimSpace(name) == "" {
			return invalidErr("twin name is required")
		}
		if err := spec.Validate(); err != nil {
			return invalidErr(err.Error())
		}
		if twinID != "" {
			twin = st.Twins[twinID]
			if twin.ProjectID != projectID {
				return ErrNotFound
			}
			if expectedRevision != twin.Revision {
				return conflictErr("twin revision changed")
			}
		} else {
			twin.ID, twin.ProjectID = rand.Text(), projectID
		}
		twin.Name, twin.Spec = name, spec
		twin.Revision++
		st.Twins[twin.ID] = twin
		return nil
	})
	return twin, err
}

func (s *Store) DeleteTwin(ctx context.Context, projectID, userID, twinID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var removedJobs []string
	var removedRefs []PayloadRef
	err := s.update(func(st *state) error {
		if err := application.Authorize(membershipOf(*st, projectID, userID), projectID, userID, application.ActionTrain); err != nil {
			return err
		}
		twin := st.Twins[twinID]
		if twin.ProjectID != projectID {
			return ErrNotFound
		}
		for _, job := range st.Jobs {
			if job.ProjectID == projectID && job.TwinID == twinID && (job.Status == queued || job.Status == running || job.Status == waiting) {
				return conflictErr("cancel active jobs for this twin before deleting")
			}
		}
		delete(st.Twins, twinID)
		for vid, version := range st.Versions {
			if version.ProjectID == projectID && version.TwinID == twinID {
				if version.ManifestRef != nil {
					removedRefs = append(removedRefs, *version.ManifestRef)
				}
				delete(st.Versions, vid)
			}
		}
		for jid, job := range st.Jobs {
			if job.ProjectID == projectID && job.TwinID == twinID {
				if job.ResultRef != nil {
					removedRefs = append(removedRefs, *job.ResultRef)
				}
				delete(st.Jobs, jid)
				removedJobs = append(removedJobs, jid)
			}
		}
		return nil
	})
	if err == nil {
		for _, jid := range removedJobs {
			s.removeCheckpoints(jid)
		}
		for _, ref := range removedRefs {
			_ = s.payloads.Delete(ctx, ref)
		}
	}
	return err
}

func (s *Store) SaveDataset(ctx context.Context, projectID, userID string, dataset Dataset) (Dataset, error) {
	if err := ctx.Err(); err != nil {
		return Dataset{}, err
	}
	// Pre-authorize and validate before storing immutable payload.
	var authErr error
	s.view(func(st state) {
		authErr = application.Authorize(membershipOf(st, projectID, userID), projectID, userID, application.ActionTrain)
	})
	if authErr != nil {
		return Dataset{}, authErr
	}
	if strings.TrimSpace(dataset.Name) == "" || len(dataset.Tables) == 0 {
		return Dataset{}, invalidErr("dataset name and tables are required")
	}
	names := make([]string, 0, len(dataset.Tables))
	for name, table := range dataset.Tables {
		if strings.TrimSpace(name) == "" || len(table.Columns) == 0 {
			return Dataset{}, invalidErr("each dataset table needs a name and columns")
		}
		if err := table.Validate(); err != nil {
			return Dataset{}, invalidErr(fmt.Sprintf("table %q: %v", name, err))
		}
		names = append(names, name)
	}
	slices.Sort(names)

	dataset.ID, dataset.ProjectID = rand.Text(), projectID
	dataset.TableNames = names
	encoded, err := json.Marshal(dataset.Tables)
	if err != nil {
		return Dataset{}, err
	}
	ref, err := s.payloads.Put(ctx, projectID, "dataset", dataset.ID, encoded)
	if err != nil {
		return Dataset{}, err
	}
	stored := dataset
	stored.TablesRef = &ref
	stored.Tables = nil

	err = s.update(func(st *state) error {
		if err := application.Authorize(membershipOf(*st, projectID, userID), projectID, userID, application.ActionTrain); err != nil {
			return err
		}
		st.Datasets[stored.ID] = stored
		return nil
	})
	if err != nil {
		_ = s.payloads.Delete(ctx, ref)
		return Dataset{}, err
	}
	dataset.TablesRef = &ref
	return dataset, nil
}

func (s *Store) GetDataset(ctx context.Context, projectID, userID, datasetID string) (Dataset, error) {
	if err := ctx.Err(); err != nil {
		return Dataset{}, err
	}
	var found Dataset
	var err error
	s.view(func(st state) {
		if err = application.Authorize(membershipOf(st, projectID, userID), projectID, userID, application.ActionTrain); err != nil {
			return
		}
		found = st.Datasets[datasetID]
	})
	if err != nil {
		return Dataset{}, err
	}
	if found.ProjectID != projectID {
		return Dataset{}, ErrNotFound
	}
	return s.hydrateDataset(ctx, found)
}

func (s *Store) DeleteDataset(ctx context.Context, projectID, userID, datasetID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var removedRef *PayloadRef
	err := s.update(func(st *state) error {
		if err := application.Authorize(membershipOf(*st, projectID, userID), projectID, userID, application.ActionTrain); err != nil {
			return err
		}
		ds := st.Datasets[datasetID]
		if ds.ProjectID != projectID {
			return ErrNotFound
		}
		for _, version := range st.Versions {
			if version.ProjectID == projectID && (version.DatasetID == datasetID || version.Manifest.DatasetID == datasetID) {
				return conflictErr("dataset is referenced by a trained version")
			}
		}
		for _, job := range st.Jobs {
			if job.ProjectID == projectID && job.Train != nil && job.Train.DatasetID == datasetID {
				if job.Status == queued || job.Status == running || job.Status == waiting {
					return conflictErr("cancel active training jobs using this dataset before deleting")
				}
				if job.Status == success && st.Versions[job.VersionID].ProjectID == projectID {
					return conflictErr("dataset is referenced by a trained version")
				}
			}
		}
		removedRef = ds.TablesRef
		delete(st.Datasets, datasetID)
		return nil
	})
	if err == nil && removedRef != nil {
		_ = s.payloads.Delete(ctx, *removedRef)
	}
	return err
}

func (s *Store) GetTrainingInputs(ctx context.Context, projectID, userID, twinID, datasetID string) (Twin, Dataset, error) {
	if err := ctx.Err(); err != nil {
		return Twin{}, Dataset{}, err
	}
	var twin Twin
	var ds Dataset
	var err error
	s.view(func(st state) {
		if err = application.Authorize(membershipOf(st, projectID, userID), projectID, userID, application.ActionTrain); err != nil {
			return
		}
		twin = st.Twins[twinID]
		ds = st.Datasets[datasetID]
	})
	if err != nil {
		return Twin{}, Dataset{}, err
	}
	if twin.ProjectID != projectID || ds.ProjectID != projectID {
		return Twin{}, Dataset{}, ErrNotFound
	}
	ds, err = s.hydrateDataset(ctx, ds)
	if err != nil {
		return Twin{}, Dataset{}, err
	}
	return twin, ds, nil
}

func (s *Store) CreateTrainJob(ctx context.Context, projectID, userID, twinID string, plan process.CompiledPlan, input TrainInput, opts SubmissionOptions) (JobView, error) {
	if err := ctx.Err(); err != nil {
		return JobView{}, err
	}
	job := Job{
		ID: rand.Text(), ProjectID: projectID, UserID: userID, Kind: "train", Status: queued, Phase: queued,
		IdempotencyKey: opts.IdempotencyKey, RequestDigest: opts.RequestDigest,
		Plan: plan, Train: &input, Total: len(input.Mappings) * (input.Replicates + 1),
	}
	var existing *JobView
	err := s.update(func(st *state) error {
		if err := application.Authorize(membershipOf(*st, projectID, userID), projectID, userID, application.ActionTrain); err != nil {
			return err
		}
		if opts.IdempotencyKey != "" {
			for _, candidate := range st.Jobs {
				if candidate.ProjectID == projectID && candidate.UserID == userID && candidate.Kind == "train" && candidate.IdempotencyKey == opts.IdempotencyKey {
					if candidate.RequestDigest != opts.RequestDigest {
						return conflictErr("idempotency key already used with a different request")
					}
					v := publicJob(candidate, false)
					existing = &v
					return nil
				}
			}
		}
		twin := st.Twins[twinID]
		if twin.ProjectID != projectID {
			return ErrNotFound
		}
		if st.Datasets[input.DatasetID].ProjectID != projectID {
			return ErrNotFound
		}
		job.TwinID, job.Revision = twin.ID, twin.Revision
		st.Sequence++
		job.Sequence = st.Sequence
		st.Jobs[job.ID] = job
		return nil
	})
	if err != nil {
		return JobView{}, err
	}
	if existing != nil {
		return *existing, nil
	}
	return publicJob(job, false), nil
}

func (s *Store) GetPredictionInputs(ctx context.Context, projectID, userID, twinID, versionID string) (Twin, Version, error) {
	if err := ctx.Err(); err != nil {
		return Twin{}, Version{}, err
	}
	var twin Twin
	var version Version
	var err error
	s.view(func(st state) {
		if err = application.Authorize(membershipOf(st, projectID, userID), projectID, userID, application.ActionPredict); err != nil {
			return
		}
		twin = st.Twins[twinID]
		version = st.Versions[versionID]
	})
	if err != nil {
		return Twin{}, Version{}, err
	}
	if twin.ProjectID != projectID || version.ProjectID != projectID || version.TwinID != twin.ID {
		return Twin{}, Version{}, ErrNotFound
	}
	version, err = s.hydrateVersion(ctx, version)
	if err != nil {
		return Twin{}, Version{}, err
	}
	return twin, version, nil
}

func (s *Store) CreatePredictJob(ctx context.Context, projectID, userID, twinID string, version Version, input PredictInput, opts SubmissionOptions) (JobView, error) {
	if err := ctx.Err(); err != nil {
		return JobView{}, err
	}
	total := 1
	if input.Level > 0 {
		total = version.Manifest.ReplicateCount
	}
	job := Job{
		ID: rand.Text(), ProjectID: projectID, UserID: userID, Kind: "predict", Status: queued, Phase: queued,
		IdempotencyKey: opts.IdempotencyKey, RequestDigest: opts.RequestDigest,
		Predict: &input, VersionID: version.ID, Total: total,
	}
	var existing *JobView
	err := s.update(func(st *state) error {
		if err := application.Authorize(membershipOf(*st, projectID, userID), projectID, userID, application.ActionPredict); err != nil {
			return err
		}
		if opts.IdempotencyKey != "" {
			for _, candidate := range st.Jobs {
				if candidate.ProjectID == projectID && candidate.UserID == userID && candidate.Kind == "predict" && candidate.IdempotencyKey == opts.IdempotencyKey {
					if candidate.RequestDigest != opts.RequestDigest {
						return conflictErr("idempotency key already used with a different request")
					}
					v := publicJob(candidate, false)
					existing = &v
					return nil
				}
			}
		}
		twin := st.Twins[twinID]
		storedVer := st.Versions[input.VersionID]
		if twin.ProjectID != projectID || storedVer.ProjectID != projectID || storedVer.TwinID != twin.ID {
			return ErrNotFound
		}
		job.TwinID, job.Revision = twin.ID, storedVer.Revision
		st.Sequence++
		job.Sequence = st.Sequence
		st.Jobs[job.ID] = job
		return nil
	})
	if err != nil {
		return JobView{}, err
	}
	if existing != nil {
		return *existing, nil
	}
	return publicJob(job, false), nil
}

func (s *Store) GetJob(ctx context.Context, projectID, userID, jobID string) (JobView, error) {
	if err := ctx.Err(); err != nil {
		return JobView{}, err
	}
	var job Job
	var permitted bool
	s.view(func(st state) {
		job = st.Jobs[jobID]
		permitted = application.CanViewJob(membershipOf(st, projectID, userID), job.ProjectID, job.UserID, application.Action(job.Kind))
	})
	if !permitted {
		return JobView{}, ErrNotFound
	}
	job, err := s.hydrateJob(ctx, job)
	if err != nil {
		return JobView{}, err
	}
	return publicJob(job, true), nil
}

func (s *Store) CancelJob(ctx context.Context, projectID, userID, jobID string) (JobView, error) {
	if err := ctx.Err(); err != nil {
		return JobView{}, err
	}
	var job Job
	err := s.update(func(st *state) error {
		job = st.Jobs[jobID]
		if !application.CanViewJob(membershipOf(*st, projectID, userID), job.ProjectID, job.UserID, application.Action(job.Kind)) {
			return ErrNotFound
		}
		if job.Status != queued && job.Status != running && job.Status != waiting {
			return conflictErr("job has already finished")
		}
		job.Status, job.Phase = canceled, canceled
		st.Jobs[jobID] = job
		return nil
	})
	if err == nil {
		s.removeCheckpoints(job.ID)
	}
	return publicJob(job, false), err
}

func (s *Store) ReauthorizeJob(ctx context.Context, projectID, userID, jobID string) (JobView, error) {
	if err := ctx.Err(); err != nil {
		return JobView{}, err
	}
	var job Job
	err := s.update(func(st *state) error {
		job = st.Jobs[jobID]
		if !application.CanViewJob(membershipOf(*st, projectID, userID), job.ProjectID, job.UserID, application.Action(job.Kind)) {
			return ErrNotFound
		}
		if job.UserID != userID || job.Status != waiting {
			return conflictErr("only the waiting job's initiator can resume it")
		}
		job.Status, job.Phase, job.Error = queued, queued, ""
		job.NextEligibleAt = time.Time{}
		job.RetryCount = 0
		st.Jobs[jobID] = job
		return nil
	})
	return publicJob(job, false), err
}

func (s *Store) RetryJob(ctx context.Context, projectID, userID, jobID string) (JobView, error) {
	if err := ctx.Err(); err != nil {
		return JobView{}, err
	}
	var job Job
	err := s.update(func(st *state) error {
		job = st.Jobs[jobID]
		if !application.CanViewJob(membershipOf(*st, projectID, userID), job.ProjectID, job.UserID, application.Action(job.Kind)) {
			return ErrNotFound
		}
		if job.UserID != userID || job.Status != failed {
			return conflictErr("only the failed job's initiator can retry it")
		}
		if job.Train != nil && st.Datasets[job.Train.DatasetID].ProjectID != projectID {
			return conflictErr("training dataset was deleted")
		}
		job.Status, job.Phase, job.Error = queued, queued, ""
		job.NextEligibleAt = time.Time{}
		job.RetryCount = 0
		st.Jobs[jobID] = job
		return nil
	})
	return publicJob(job, false), err
}

func (s *Store) SetMember(ctx context.Context, projectID, actorUserID, targetUserID string, role application.Role) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.update(func(st *state) error {
		project := st.Projects[projectID]
		if err := application.ValidateMembershipChange(membershipOf(*st, projectID, actorUserID), project.Members, projectID, actorUserID, targetUserID, role); err != nil {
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
	})
}

// WorkerRepository implementation

func (s *Store) WaitForJob(ctx context.Context) <-chan struct{} {
	return s.ready()
}

func (s *Store) ClaimJob(ctx context.Context, workerID string, leaseTTL time.Duration) (Job, error) {
	if err := ctx.Err(); err != nil {
		return Job{}, err
	}
	now := time.Now()
	var found bool
	s.view(func(st state) {
		for _, job := range st.Jobs {
			queuedReady := job.Status == queued && (job.NextEligibleAt.IsZero() || !now.Before(job.NextEligibleAt))
			leaseExpired := job.Status == running && !job.LeaseUntil.IsZero() && now.After(job.LeaseUntil)
			if queuedReady || leaseExpired {
				found = true
				break
			}
		}
	})
	if !found {
		return Job{}, ErrNoJob
	}
	var selected Job
	err := s.update(func(st *state) error {
		now := time.Now()
		for _, job := range st.Jobs {
			queuedReady := job.Status == queued && (job.NextEligibleAt.IsZero() || !now.Before(job.NextEligibleAt))
			leaseExpired := job.Status == running && !job.LeaseUntil.IsZero() && now.After(job.LeaseUntil)
			if (queuedReady || leaseExpired) && (selected.ID == "" || job.Sequence < selected.Sequence) {
				selected = job
			}
		}
		if selected.ID == "" {
			return ErrNoJob
		}
		selected.Status = running
		selected.Attempt++
		selected.WorkerID = workerID
		if leaseTTL > 0 {
			selected.LeaseUntil = now.Add(leaseTTL)
		} else {
			selected.LeaseUntil = time.Time{}
		}
		selected.Phase = selected.Kind
		st.Jobs[selected.ID] = selected
		return nil
	})
	return selected, err
}

func (s *Store) RenewJob(ctx context.Context, job Job, workerID string, leaseTTL time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := access(s.data, job); err != nil {
		return err
	}
	current := s.data.Jobs[job.ID]
	if workerID != "" && current.WorkerID != "" && current.WorkerID != workerID {
		return ErrStaleJob
	}
	if leaseTTL > 0 {
		current.LeaseUntil = time.Now().Add(leaseTTL)
		s.data.Jobs[job.ID] = current
	}
	return nil
}

func (s *Store) LoadDataset(ctx context.Context, projectID, datasetID string) (Dataset, error) {
	if err := ctx.Err(); err != nil {
		return Dataset{}, err
	}
	var ds Dataset
	s.view(func(st state) { ds = st.Datasets[datasetID] })
	if ds.ProjectID != projectID {
		return Dataset{}, ErrNotFound
	}
	return s.hydrateDataset(ctx, ds)
}

func (s *Store) LoadVersion(ctx context.Context, projectID, versionID string) (Version, error) {
	if err := ctx.Err(); err != nil {
		return Version{}, err
	}
	var v Version
	s.view(func(st state) { v = st.Versions[versionID] })
	if v.ProjectID != projectID {
		return Version{}, ErrNotFound
	}
	return s.hydrateVersion(ctx, v)
}

func (s *Store) GetFitCheckpoint(ctx context.Context, job Job, requestID string) (model.FitHandle, bool, error) {
	if err := ctx.Err(); err != nil {
		return model.FitHandle{}, false, err
	}
	var handle model.FitHandle
	var err error
	s.view(func(st state) {
		err = access(st, job)
		handle = st.Jobs[job.ID].Fits[requestID]
	})
	if err != nil {
		return model.FitHandle{}, false, err
	}
	return handle, handle.ID != "", nil
}

func (s *Store) RecordFitCheckpoint(ctx context.Context, job Job, requestID string, fit model.FitHandle, phase string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.recordFit(job, requestID, fit, phase)
}

func (s *Store) RecordProgress(ctx context.Context, job Job, completed int, phase string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.recordProgress(job, completed, phase)
	return nil
}

func (s *Store) CompleteJob(ctx context.Context, job Job, outcome JobOutcome) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var uploadedRefs []PayloadRef
	var storedVersion *Version
	var resultRef *PayloadRef

	if outcome.Err == nil {
		if outcome.Version != nil {
			encoded, err := json.Marshal(outcome.Version.Manifest)
			if err != nil {
				return err
			}
			ref, err := s.payloads.Put(ctx, job.ProjectID, "manifest", outcome.Version.ID, encoded)
			if err != nil {
				return err
			}
			uploadedRefs = append(uploadedRefs, ref)
			v := *outcome.Version
			if v.DatasetID == "" {
				v.DatasetID = v.Manifest.DatasetID
			}
			v.ManifestRef = &ref
			v.Manifest = execution.Manifest{}
			storedVersion = &v
		}
		if outcome.Result != nil {
			encoded, err := json.Marshal(outcome.Result)
			if err != nil {
				for _, ref := range uploadedRefs {
					_ = s.payloads.Delete(ctx, ref)
				}
				return err
			}
			ref, err := s.payloads.Put(ctx, job.ProjectID, "result", job.ID, encoded)
			if err != nil {
				for _, ref := range uploadedRefs {
					_ = s.payloads.Delete(ctx, ref)
				}
				return err
			}
			uploadedRefs = append(uploadedRefs, ref)
			resultRef = &ref
		}
	}

	var finished bool
	updateErr := s.update(func(st *state) error {
		current := st.Jobs[job.ID]
		if current.Status != running || current.Attempt != job.Attempt {
			return ErrStaleJob
		}
		if job.WorkerID != "" && current.WorkerID != "" && current.WorkerID != job.WorkerID {
			return ErrStaleJob
		}
		err := outcome.Err
		authErr := access(*st, job)
		if authErr != nil {
			err = authErr
		}
		switch {
		case errors.Is(err, remote.ErrReauthorization):
			current.Status, current.Phase = waiting, "authorization"
			current.Error = remote.ErrReauthorization.Error()
			if current.WaitingSince.IsZero() {
				current.WaitingSince = time.Now().UTC()
			}
		case err != nil && !outcome.RetryAt.IsZero() && authErr == nil:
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
			if storedVersion != nil {
				st.Versions[storedVersion.ID] = *storedVersion
				current.VersionID = storedVersion.ID
				current.Fits = nil
			}
			current.ResultRef = resultRef
			current.Result = nil
		}
		current.LeaseUntil = time.Time{}
		st.Jobs[job.ID] = current
		return nil
	})
	if updateErr != nil || !finished {
		for _, ref := range uploadedRefs {
			_ = s.payloads.Delete(ctx, ref)
		}
	}
	if updateErr == nil && finished {
		s.removeCheckpoints(job.ID)
	}
	return updateErr
}

// ExpireWaitingJobs fails jobs left in awaiting_authorization older than cutoff.
func (s *Store) ExpireWaitingJobs(ctx context.Context, cutoff time.Time) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	expired := 0
	err := s.update(func(st *state) error {
		for id, job := range st.Jobs {
			if job.Status == waiting && !job.WaitingSince.IsZero() && job.WaitingSince.Before(cutoff) {
				job.Status = failed
				job.Phase = "expired"
				job.Error = "authorization wait expired"
				job.LeaseUntil = time.Time{}
				st.Jobs[id] = job
				expired++
			}
		}
		return nil
	})
	return expired, err
}

func (s *Store) ProjectExists(ctx context.Context, projectID string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	var exists bool
	s.view(func(st state) { _, exists = st.Projects[projectID] })
	return exists, nil
}

func (s *Store) UserExists(ctx context.Context, userID string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return strings.TrimSpace(userID) != "", nil
}

func (s *Store) ImportRecordSet(ctx context.Context, bundle ImportedWorkspace) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.update(func(st *state) error {
		project, ok := st.Projects[bundle.Project.ID]
		if !ok {
			return ErrNotFound
		}
		if project.Members == nil {
			project.Members = make(map[string]application.Role)
		}
		for uid, role := range bundle.Project.Members {
			project.Members[uid] = role
		}
		st.Projects[bundle.Project.ID] = project
		for _, tw := range bundle.Twins {
			st.Twins[tw.ID] = tw
		}
		for _, ds := range bundle.Datasets {
			st.Datasets[ds.ID] = ds
		}
		for _, job := range bundle.Jobs {
			st.Jobs[job.ID] = job
		}
		for _, ver := range bundle.Versions {
			v := ver
			v.Manifest = execution.Manifest{}
			st.Versions[v.ID] = v
		}
		if bundle.MaxSequence > st.Sequence {
			st.Sequence = bundle.MaxSequence
		}
		return nil
	})
}
