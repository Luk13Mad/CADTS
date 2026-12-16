package postgres

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/Luk13Mad/cadts/internal/application"
	"github.com/Luk13Mad/cadts/internal/execution"
	"github.com/Luk13Mad/cadts/internal/model"
	"github.com/Luk13Mad/cadts/internal/process"
	"github.com/Luk13Mad/cadts/internal/remote"
	"github.com/Luk13Mad/cadts/internal/workbench"
)

// Repository persists workbench projects, twins, datasets metadata, jobs,
// fit checkpoints, and trained version summaries in PostgreSQL while delegating
// large immutable blobs to PayloadStore.
type Repository struct {
	db       *sql.DB
	payloads workbench.PayloadStore
}

var (
	_ workbench.APIRepository    = (*Repository)(nil)
	_ workbench.WorkerRepository = (*Repository)(nil)
	_ workbench.ImportRepository = (*Repository)(nil)
)

// NewRepository binds an open PostgreSQL *sql.DB and immutable PayloadStore.
func NewRepository(db *sql.DB, payloads workbench.PayloadStore) (*Repository, error) {
	if db == nil {
		return nil, errors.New("postgres db is required")
	}
	if payloads == nil {
		return nil, errors.New("payload store is required")
	}
	return &Repository{db: db, payloads: payloads}, nil
}

type queryRunner interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// EnsureUser creates a user row if it does not already exist.
func EnsureUser(ctx context.Context, q queryRunner, userID, displayName, email string) error {
	_, err := q.ExecContext(ctx,
		`INSERT INTO users (id, display_name, email) VALUES ($1, $2, $3) ON CONFLICT (id) DO NOTHING`,
		userID, displayName, email,
	)
	return err
}

// EnsureProject creates a project and grants ownerRole to ownerUserID if absent.
func (r *Repository) EnsureProject(ctx context.Context, projectID, name, ownerUserID string) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if err := EnsureUser(ctx, tx, ownerUserID, "", ""); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO projects (id, name) VALUES ($1, $2) ON CONFLICT (id) DO NOTHING`,
		projectID, name,
	); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO project_memberships (project_id, user_id, role) VALUES ($1, $2, $3) ON CONFLICT (project_id, user_id) DO NOTHING`,
		projectID, ownerUserID, string(application.RoleOwner),
	); err != nil {
		return err
	}
	return tx.Commit()
}

func membershipQuery(ctx context.Context, q queryRunner, projectID, userID string) (application.Membership, error) {
	var role string
	err := q.QueryRowContext(ctx,
		`SELECT role FROM project_memberships WHERE project_id = $1 AND user_id = $2`,
		projectID, userID,
	).Scan(&role)
	if errors.Is(err, sql.ErrNoRows) {
		return application.Membership{ProjectID: projectID, UserID: userID}, nil
	}
	if err != nil {
		return application.Membership{}, err
	}
	return application.Membership{ProjectID: projectID, UserID: userID, Role: application.Role(role)}, nil
}

func (r *Repository) Membership(ctx context.Context, projectID, userID string) (application.Membership, error) {
	return membershipQuery(ctx, r.db, projectID, userID)
}

func (r *Repository) ListProjects(ctx context.Context, userID string) ([]workbench.SessionProject, error) {
	rows, err := r.db.QueryContext(ctx, `
		SELECT p.id, p.name, m.role
		FROM project_memberships m
		JOIN projects p ON p.id = m.project_id
		WHERE m.user_id = $1
		ORDER BY p.id ASC`, userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []workbench.SessionProject{}
	for rows.Next() {
		var sp workbench.SessionProject
		var role string
		if err := rows.Scan(&sp.ID, &sp.Name, &role); err != nil {
			return nil, err
		}
		sp.Role = application.Role(role)
		if application.Can(sp.Role, application.ActionPredict) {
			out = append(out, sp)
		}
	}
	return out, rows.Err()
}

func (r *Repository) CreateProject(ctx context.Context, userID, name string) (workbench.SessionProject, error) {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return workbench.SessionProject{}, workbench.InvalidErr("project name is required")
	}
	if strings.TrimSpace(userID) == "" {
		return workbench.SessionProject{}, application.ErrForbidden
	}
	projectID := rand.Text()
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return workbench.SessionProject{}, err
	}
	defer tx.Rollback()

	if err := EnsureUser(ctx, tx, userID, "", ""); err != nil {
		return workbench.SessionProject{}, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO projects (id, name) VALUES ($1, $2)`, projectID, trimmed); err != nil {
		return workbench.SessionProject{}, err
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO project_memberships (project_id, user_id, role) VALUES ($1, $2, $3)`,
		projectID, userID, string(application.RoleOwner),
	); err != nil {
		return workbench.SessionProject{}, err
	}
	if err := tx.Commit(); err != nil {
		return workbench.SessionProject{}, err
	}
	return workbench.SessionProject{ID: projectID, Name: trimmed, Role: application.RoleOwner}, nil
}

func (r *Repository) ListMembers(ctx context.Context, projectID, actorUserID string) ([]workbench.ProjectMember, error) {
	m, err := membershipQuery(ctx, r.db, projectID, actorUserID)
	if err != nil {
		return nil, err
	}
	if err := application.Authorize(m, projectID, actorUserID, application.ActionManageMembers); err != nil {
		return nil, err
	}
	rows, err := r.db.QueryContext(ctx, `
		SELECT user_id, role
		FROM project_memberships
		WHERE project_id = $1
		ORDER BY user_id ASC`, projectID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	members := []workbench.ProjectMember{}
	for rows.Next() {
		var pm workbench.ProjectMember
		var role string
		if err := rows.Scan(&pm.UserID, &role); err != nil {
			return nil, err
		}
		pm.Role = application.Role(role)
		members = append(members, pm)
	}
	return members, rows.Err()
}

func (r *Repository) SetMember(ctx context.Context, projectID, actorUserID, targetUserID string, role application.Role) error {
	if strings.TrimSpace(targetUserID) == "" {
		return workbench.InvalidErr("target user is required")
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	rows, err := tx.QueryContext(ctx, `
		SELECT user_id, role
		FROM project_memberships
		WHERE project_id = $1
		FOR UPDATE`, projectID)
	if err != nil {
		return err
	}
	members := make(map[string]application.Role)
	for rows.Next() {
		var uid, roleStr string
		if err := rows.Scan(&uid, &roleStr); err != nil {
			_ = rows.Close()
			return err
		}
		members[uid] = application.Role(roleStr)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	_ = rows.Close()

	actor := application.Membership{ProjectID: projectID, UserID: actorUserID, Role: members[actorUserID]}
	if err := application.ValidateMembershipChange(actor, members, projectID, actorUserID, targetUserID, role); err != nil {
		if errors.Is(err, application.ErrInvalidMembership) {
			return workbench.InvalidErr(err.Error())
		}
		return err
	}

	if role == "" {
		if _, err := tx.ExecContext(ctx,
			`DELETE FROM project_memberships WHERE project_id = $1 AND user_id = $2`,
			projectID, targetUserID,
		); err != nil {
			return err
		}
	} else {
		if err := EnsureUser(ctx, tx, targetUserID, "", ""); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO project_memberships (project_id, user_id, role, updated_at)
			VALUES ($1, $2, $3, NOW())
			ON CONFLICT (project_id, user_id)
			DO UPDATE SET role = EXCLUDED.role, updated_at = NOW()`,
			projectID, targetUserID, string(role),
		); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (r *Repository) ProjectView(ctx context.Context, projectID, userID string, query workbench.ProjectQuery) (workbench.ProjectView, error) {
	jobsLimit, err := workbench.NormalizePageLimit(query.JobsLimit)
	if err != nil {
		return workbench.ProjectView{}, err
	}
	versionsLimit, err := workbench.NormalizePageLimit(query.VersionsLimit)
	if err != nil {
		return workbench.ProjectView{}, err
	}
	jobsCursor, err := workbench.DecodeCursor(query.JobsCursor)
	if err != nil {
		return workbench.ProjectView{}, err
	}
	versionsCursor, err := workbench.DecodeCursor(query.VersionsCursor)
	if err != nil {
		return workbench.ProjectView{}, err
	}

	m, err := membershipQuery(ctx, r.db, projectID, userID)
	if err != nil {
		return workbench.ProjectView{}, err
	}
	if err := application.Authorize(m, projectID, userID, application.ActionPredict); err != nil {
		return workbench.ProjectView{}, err
	}

	var projectName string
	if err := r.db.QueryRowContext(ctx, `SELECT name FROM projects WHERE id = $1`, projectID).Scan(&projectName); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return workbench.ProjectView{}, workbench.ErrNotFound
		}
		return workbench.ProjectView{}, err
	}

	view := workbench.ProjectView{
		Project:  workbench.SessionProject{ID: projectID, Name: projectName, Role: m.Role},
		Twins:    []workbench.Twin{},
		Datasets: []workbench.DatasetSummary{},
		Versions: []workbench.VersionView{},
		Jobs:     []workbench.JobView{},
	}

	// Twins visible to the caller (Consumer sees only twins with a published version, redacted).
	twinRows, err := r.db.QueryContext(ctx, `
		SELECT t.id, t.name, t.revision, t.spec_json,
			EXISTS(SELECT 1 FROM versions v WHERE v.project_id = t.project_id AND v.twin_id = t.id) AS has_version
		FROM twins t
		WHERE t.project_id = $1
		ORDER BY t.name ASC, t.id ASC`, projectID)
	if err != nil {
		return workbench.ProjectView{}, err
	}
	for twinRows.Next() {
		var tw workbench.Twin
		var specRaw []byte
		var hasVersion bool
		if err := twinRows.Scan(&tw.ID, &tw.Name, &tw.Revision, &specRaw, &hasVersion); err != nil {
			_ = twinRows.Close()
			return workbench.ProjectView{}, err
		}
		tw.ProjectID = projectID
		if m.Role == application.RoleConsumer {
			if !hasVersion {
				continue
			}
			view.Twins = append(view.Twins, workbench.Twin{ID: tw.ID, Name: tw.Name, ProjectID: projectID})
			continue
		}
		if err := json.Unmarshal(specRaw, &tw.Spec); err != nil {
			_ = twinRows.Close()
			return workbench.ProjectView{}, err
		}
		view.Twins = append(view.Twins, tw)
	}
	if err := twinRows.Err(); err != nil {
		_ = twinRows.Close()
		return workbench.ProjectView{}, err
	}
	_ = twinRows.Close()

	// Datasets summaries for creators/owners.
	if application.Can(m.Role, application.ActionTrain) {
		dsRows, err := r.db.QueryContext(ctx, `
			SELECT id, name, table_names_json
			FROM datasets
			WHERE project_id = $1
			ORDER BY name ASC, id ASC`, projectID)
		if err != nil {
			return workbench.ProjectView{}, err
		}
		for dsRows.Next() {
			var ds workbench.DatasetSummary
			var namesRaw []byte
			if err := dsRows.Scan(&ds.ID, &ds.Name, &namesRaw); err != nil {
				_ = dsRows.Close()
				return workbench.ProjectView{}, err
			}
			ds.ProjectID = projectID
			if err := json.Unmarshal(namesRaw, &ds.TableNames); err != nil {
				_ = dsRows.Close()
				return workbench.ProjectView{}, err
			}
			view.Datasets = append(view.Datasets, ds)
		}
		if err := dsRows.Err(); err != nil {
			_ = dsRows.Close()
			return workbench.ProjectView{}, err
		}
		_ = dsRows.Close()
	}

	// Paginated version summaries served directly from relational columns (no S3 fetch).
	if err := r.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM versions WHERE project_id = $1`, projectID).Scan(&view.TotalVersions); err != nil {
		return workbench.ProjectView{}, err
	}
	verArgs := []any{projectID}
	verCursorClause := ""
	if versionsCursor.ID != "" {
		verCursorClause = `AND (COALESCE(j.sequence, 0) < $2 OR (COALESCE(j.sequence, 0) = $2 AND (v.revision < $3 OR (v.revision = $3 AND v.id > $4))))`
		verArgs = append(verArgs, int64(versionsCursor.Sequence), versionsCursor.Revision, versionsCursor.ID)
	}
	verArgs = append(verArgs, versionsLimit+1)
	verQuery := fmt.Sprintf(`
		SELECT v.id, v.twin_id, v.revision, v.replicates, v.measured_inputs, v.targets_json, v.plan_json, COALESCE(j.sequence, 0) AS job_seq
		FROM versions v
		LEFT JOIN jobs j ON j.project_id = v.project_id AND j.id = v.job_id
		WHERE v.project_id = $1 %s
		ORDER BY COALESCE(j.sequence, 0) DESC, v.revision DESC, v.id ASC
		LIMIT $%d`, verCursorClause, len(verArgs))
	verRows, err := r.db.QueryContext(ctx, verQuery, verArgs...)
	if err != nil {
		return workbench.ProjectView{}, err
	}
	type verWithSeq struct {
		view workbench.VersionView
		seq  uint64
	}
	var verPage []verWithSeq
	for verRows.Next() {
		var item verWithSeq
		var targetsRaw, planRaw []byte
		var seqInt int64
		if err := verRows.Scan(&item.view.ID, &item.view.TwinID, &item.view.Revision, &item.view.Replicates, &item.view.MeasuredInputs, &targetsRaw, &planRaw, &seqInt); err != nil {
			_ = verRows.Close()
			return workbench.ProjectView{}, err
		}
		if seqInt > 0 {
			item.seq = uint64(seqInt)
		}
		if err := json.Unmarshal(targetsRaw, &item.view.Targets); err != nil {
			_ = verRows.Close()
			return workbench.ProjectView{}, err
		}
		if err := json.Unmarshal(planRaw, &item.view.Plan); err != nil {
			_ = verRows.Close()
			return workbench.ProjectView{}, err
		}
		verPage = append(verPage, item)
	}
	if err := verRows.Err(); err != nil {
		_ = verRows.Close()
		return workbench.ProjectView{}, err
	}
	_ = verRows.Close()
	if len(verPage) > versionsLimit {
		verPage = verPage[:versionsLimit]
		last := verPage[len(verPage)-1]
		view.NextVersionsCursor = workbench.EncodeCursor(last.seq, last.view.Revision, last.view.ID)
	}
	for _, item := range verPage {
		view.Versions = append(view.Versions, item.view)
	}

	// Paginated job list filtered by CanViewJob semantics.
	var jobFilterSQL string
	jobFilterArgs := []any{projectID}
	if m.Role == application.RoleOwner {
		jobFilterSQL = `project_id = $1`
	} else if application.Can(m.Role, application.ActionTrain) {
		jobFilterSQL = `project_id = $1 AND user_id = $2 AND kind IN ('train', 'predict')`
		jobFilterArgs = append(jobFilterArgs, userID)
	} else {
		jobFilterSQL = `project_id = $1 AND user_id = $2 AND kind = 'predict'`
		jobFilterArgs = append(jobFilterArgs, userID)
	}
	if err := r.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM jobs WHERE `+jobFilterSQL, jobFilterArgs...).Scan(&view.TotalJobs); err != nil {
		return workbench.ProjectView{}, err
	}

	jobPageArgs := slices.Clone(jobFilterArgs)
	jobCursorClause := ""
	if jobsCursor.ID != "" {
		seqPos := len(jobPageArgs) + 1
		idPos := len(jobPageArgs) + 2
		jobCursorClause = fmt.Sprintf(` AND (sequence < $%d OR (sequence = $%d AND id > $%d))`, seqPos, seqPos, idPos)
		jobPageArgs = append(jobPageArgs, int64(jobsCursor.Sequence), jobsCursor.ID)
	}
	jobPageArgs = append(jobPageArgs, jobsLimit+1)
	jobQuery := fmt.Sprintf(`
		SELECT id, kind, status, twin_id, user_id, phase, error_message, version_id, completed, total, sequence
		FROM jobs
		WHERE %s %s
		ORDER BY sequence DESC, id ASC
		LIMIT $%d`, jobFilterSQL, jobCursorClause, len(jobPageArgs))
	jobRows, err := r.db.QueryContext(ctx, jobQuery, jobPageArgs...)
	if err != nil {
		return workbench.ProjectView{}, err
	}
	type jobWithSeq struct {
		view workbench.JobView
		seq  uint64
	}
	var jobPage []jobWithSeq
	for jobRows.Next() {
		var item jobWithSeq
		var seqInt int64
		if err := jobRows.Scan(&item.view.ID, &item.view.Kind, &item.view.Status, &item.view.TwinID, &item.view.UserID,
			&item.view.Phase, &item.view.Error, &item.view.VersionID, &item.view.Completed, &item.view.Total, &seqInt); err != nil {
			_ = jobRows.Close()
			return workbench.ProjectView{}, err
		}
		if seqInt > 0 {
			item.seq = uint64(seqInt)
		}
		jobPage = append(jobPage, item)
	}
	if err := jobRows.Err(); err != nil {
		_ = jobRows.Close()
		return workbench.ProjectView{}, err
	}
	_ = jobRows.Close()
	if len(jobPage) > jobsLimit {
		jobPage = jobPage[:jobsLimit]
		last := jobPage[len(jobPage)-1]
		view.NextJobsCursor = workbench.EncodeCursor(last.seq, 0, last.view.ID)
	}
	for _, item := range jobPage {
		view.Jobs = append(view.Jobs, item.view)
	}

	return view, nil
}

func (r *Repository) SaveTwin(ctx context.Context, projectID, userID, twinID, name string, spec process.DAGSpec, expectedRevision int) (workbench.Twin, error) {
	if strings.TrimSpace(name) == "" {
		return workbench.Twin{}, workbench.InvalidErr("twin name is required")
	}
	if err := spec.Validate(); err != nil {
		return workbench.Twin{}, workbench.InvalidErr(err.Error())
	}
	specRaw, err := json.Marshal(spec)
	if err != nil {
		return workbench.Twin{}, err
	}

	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return workbench.Twin{}, err
	}
	defer tx.Rollback()

	m, err := membershipQuery(ctx, tx, projectID, userID)
	if err != nil {
		return workbench.Twin{}, err
	}
	if err := application.Authorize(m, projectID, userID, application.ActionTrain); err != nil {
		return workbench.Twin{}, err
	}

	var revision int
	if twinID != "" {
		err := tx.QueryRowContext(ctx,
			`SELECT revision FROM twins WHERE project_id = $1 AND id = $2 FOR UPDATE`,
			projectID, twinID,
		).Scan(&revision)
		if errors.Is(err, sql.ErrNoRows) {
			return workbench.Twin{}, workbench.ErrNotFound
		}
		if err != nil {
			return workbench.Twin{}, err
		}
		if expectedRevision != revision {
			return workbench.Twin{}, workbench.ConflictErr("twin revision changed")
		}
		revision++
		if _, err := tx.ExecContext(ctx,
			`UPDATE twins SET name = $1, revision = $2, spec_json = $3, updated_at = NOW() WHERE project_id = $4 AND id = $5`,
			name, revision, specRaw, projectID, twinID,
		); err != nil {
			return workbench.Twin{}, err
		}
	} else {
		twinID = rand.Text()
		revision = 1
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO twins (project_id, id, name, revision, spec_json) VALUES ($1, $2, $3, $4, $5)`,
			projectID, twinID, name, revision, specRaw,
		); err != nil {
			return workbench.Twin{}, err
		}
	}

	if _, err := tx.ExecContext(ctx,
		`INSERT INTO twin_revisions (project_id, twin_id, revision, name, spec_json, created_by) VALUES ($1, $2, $3, $4, $5, $6)`,
		projectID, twinID, revision, name, specRaw, userID,
	); err != nil {
		return workbench.Twin{}, err
	}
	if err := tx.Commit(); err != nil {
		return workbench.Twin{}, err
	}
	return workbench.Twin{ID: twinID, ProjectID: projectID, Name: name, Revision: revision, Spec: spec}, nil
}

func (r *Repository) DeleteTwin(ctx context.Context, projectID, userID, twinID string) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	m, err := membershipQuery(ctx, tx, projectID, userID)
	if err != nil {
		return err
	}
	if err := application.Authorize(m, projectID, userID, application.ActionTrain); err != nil {
		return err
	}

	var exists bool
	if err := tx.QueryRowContext(ctx,
		`SELECT TRUE FROM twins WHERE project_id = $1 AND id = $2 FOR UPDATE`,
		projectID, twinID,
	).Scan(&exists); errors.Is(err, sql.ErrNoRows) {
		return workbench.ErrNotFound
	} else if err != nil {
		return err
	}

	var hasActive bool
	if err := tx.QueryRowContext(ctx, `
		SELECT EXISTS(
			SELECT 1 FROM jobs
			WHERE project_id = $1 AND twin_id = $2 AND status IN ('queued', 'running', 'awaiting_authorization')
		)`, projectID, twinID).Scan(&hasActive); err != nil {
		return err
	}
	if hasActive {
		return workbench.ConflictErr("cancel active jobs for this twin before deleting")
	}

	var refs []workbench.PayloadRef
	verRows, err := tx.QueryContext(ctx,
		`SELECT manifest_key, manifest_size_bytes, manifest_sha256, manifest_format_version FROM versions WHERE project_id = $1 AND twin_id = $2`,
		projectID, twinID)
	if err != nil {
		return err
	}
	for verRows.Next() {
		var ref workbench.PayloadRef
		if err := verRows.Scan(&ref.Key, &ref.SizeBytes, &ref.SHA256, &ref.FormatVersion); err != nil {
			_ = verRows.Close()
			return err
		}
		refs = append(refs, ref)
	}
	_ = verRows.Close()

	jobRows, err := tx.QueryContext(ctx,
		`SELECT result_key, result_size_bytes, result_sha256, result_format_version FROM jobs WHERE project_id = $1 AND twin_id = $2 AND result_key <> ''`,
		projectID, twinID)
	if err != nil {
		return err
	}
	for jobRows.Next() {
		var ref workbench.PayloadRef
		if err := jobRows.Scan(&ref.Key, &ref.SizeBytes, &ref.SHA256, &ref.FormatVersion); err != nil {
			_ = jobRows.Close()
			return err
		}
		refs = append(refs, ref)
	}
	_ = jobRows.Close()

	if _, err := tx.ExecContext(ctx, `DELETE FROM twins WHERE project_id = $1 AND id = $2`, projectID, twinID); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	for _, ref := range refs {
		_ = r.payloads.Delete(ctx, ref)
	}
	return nil
}

func (r *Repository) SaveDataset(ctx context.Context, projectID, userID string, dataset workbench.Dataset) (workbench.Dataset, error) {
	m, err := membershipQuery(ctx, r.db, projectID, userID)
	if err != nil {
		return workbench.Dataset{}, err
	}
	if err := application.Authorize(m, projectID, userID, application.ActionTrain); err != nil {
		return workbench.Dataset{}, err
	}
	if strings.TrimSpace(dataset.Name) == "" || len(dataset.Tables) == 0 {
		return workbench.Dataset{}, workbench.InvalidErr("dataset name and tables are required")
	}
	names := make([]string, 0, len(dataset.Tables))
	for name, table := range dataset.Tables {
		if strings.TrimSpace(name) == "" || len(table.Columns) == 0 {
			return workbench.Dataset{}, workbench.InvalidErr("each dataset table needs a name and columns")
		}
		if err := table.Validate(); err != nil {
			return workbench.Dataset{}, workbench.InvalidErr(fmt.Sprintf("table %q: %v", name, err))
		}
		names = append(names, name)
	}
	slices.Sort(names)

	dataset.ID = rand.Text()
	dataset.ProjectID = projectID
	dataset.TableNames = names

	encoded, err := json.Marshal(dataset.Tables)
	if err != nil {
		return workbench.Dataset{}, err
	}
	namesRaw, err := json.Marshal(names)
	if err != nil {
		return workbench.Dataset{}, err
	}
	ref, err := r.payloads.Put(ctx, projectID, "dataset", dataset.ID, encoded)
	if err != nil {
		return workbench.Dataset{}, err
	}

	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		_ = r.payloads.Delete(ctx, ref)
		return workbench.Dataset{}, err
	}
	defer tx.Rollback()

	m, err = membershipQuery(ctx, tx, projectID, userID)
	if err == nil {
		err = application.Authorize(m, projectID, userID, application.ActionTrain)
	}
	if err != nil {
		_ = r.payloads.Delete(ctx, ref)
		return workbench.Dataset{}, err
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO datasets (project_id, id, name, table_names_json, payload_key, payload_size_bytes, payload_sha256, payload_format_version)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
		projectID, dataset.ID, dataset.Name, namesRaw, ref.Key, ref.SizeBytes, ref.SHA256, ref.FormatVersion,
	); err != nil {
		_ = r.payloads.Delete(ctx, ref)
		return workbench.Dataset{}, err
	}
	if err := tx.Commit(); err != nil {
		_ = r.payloads.Delete(ctx, ref)
		return workbench.Dataset{}, err
	}
	dataset.TablesRef = &ref
	return dataset, nil
}

func (r *Repository) loadDatasetRow(ctx context.Context, projectID, datasetID string) (workbench.Dataset, error) {
	var ds workbench.Dataset
	var namesRaw []byte
	var ref workbench.PayloadRef
	err := r.db.QueryRowContext(ctx, `
		SELECT name, table_names_json, payload_key, payload_size_bytes, payload_sha256, payload_format_version
		FROM datasets
		WHERE project_id = $1 AND id = $2`, projectID, datasetID,
	).Scan(&ds.Name, &namesRaw, &ref.Key, &ref.SizeBytes, &ref.SHA256, &ref.FormatVersion)
	if errors.Is(err, sql.ErrNoRows) {
		return workbench.Dataset{}, workbench.ErrNotFound
	}
	if err != nil {
		return workbench.Dataset{}, err
	}
	ds.ID = datasetID
	ds.ProjectID = projectID
	if err := json.Unmarshal(namesRaw, &ds.TableNames); err != nil {
		return workbench.Dataset{}, err
	}
	raw, err := r.payloads.Get(ctx, ref)
	if err != nil {
		return workbench.Dataset{}, err
	}
	if err := json.Unmarshal(raw, &ds.Tables); err != nil {
		return workbench.Dataset{}, fmt.Errorf("decode dataset payload %s: %w", datasetID, err)
	}
	ds.TablesRef = &ref
	return ds, nil
}

func (r *Repository) GetDataset(ctx context.Context, projectID, userID, datasetID string) (workbench.Dataset, error) {
	m, err := membershipQuery(ctx, r.db, projectID, userID)
	if err != nil {
		return workbench.Dataset{}, err
	}
	if err := application.Authorize(m, projectID, userID, application.ActionTrain); err != nil {
		return workbench.Dataset{}, err
	}
	return r.loadDatasetRow(ctx, projectID, datasetID)
}

func (r *Repository) LoadDataset(ctx context.Context, projectID, datasetID string) (workbench.Dataset, error) {
	return r.loadDatasetRow(ctx, projectID, datasetID)
}

func (r *Repository) DeleteDataset(ctx context.Context, projectID, userID, datasetID string) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	m, err := membershipQuery(ctx, tx, projectID, userID)
	if err != nil {
		return err
	}
	if err := application.Authorize(m, projectID, userID, application.ActionTrain); err != nil {
		return err
	}

	var ref workbench.PayloadRef
	err = tx.QueryRowContext(ctx, `
		SELECT payload_key, payload_size_bytes, payload_sha256, payload_format_version
		FROM datasets
		WHERE project_id = $1 AND id = $2
		FOR UPDATE`, projectID, datasetID,
	).Scan(&ref.Key, &ref.SizeBytes, &ref.SHA256, &ref.FormatVersion)
	if errors.Is(err, sql.ErrNoRows) {
		return workbench.ErrNotFound
	}
	if err != nil {
		return err
	}

	var inVersion bool
	if err := tx.QueryRowContext(ctx,
		`SELECT EXISTS(SELECT 1 FROM versions WHERE project_id = $1 AND dataset_id = $2)`,
		projectID, datasetID,
	).Scan(&inVersion); err != nil {
		return err
	}
	if inVersion {
		return workbench.ConflictErr("dataset is referenced by a trained version")
	}

	var inActiveJob bool
	if err := tx.QueryRowContext(ctx, `
		SELECT EXISTS(
			SELECT 1 FROM jobs
			WHERE project_id = $1 AND dataset_id = $2 AND status IN ('queued', 'running', 'awaiting_authorization')
		)`, projectID, datasetID).Scan(&inActiveJob); err != nil {
		return err
	}
	if inActiveJob {
		return workbench.ConflictErr("cancel active training jobs using this dataset before deleting")
	}

	if _, err := tx.ExecContext(ctx, `DELETE FROM datasets WHERE project_id = $1 AND id = $2`, projectID, datasetID); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	_ = r.payloads.Delete(ctx, ref)
	return nil
}

func (r *Repository) loadTwin(ctx context.Context, q queryRunner, projectID, twinID string) (workbench.Twin, error) {
	var tw workbench.Twin
	var specRaw []byte
	err := q.QueryRowContext(ctx, `
		SELECT name, revision, spec_json
		FROM twins
		WHERE project_id = $1 AND id = $2`, projectID, twinID,
	).Scan(&tw.Name, &tw.Revision, &specRaw)
	if errors.Is(err, sql.ErrNoRows) {
		return workbench.Twin{}, workbench.ErrNotFound
	}
	if err != nil {
		return workbench.Twin{}, err
	}
	tw.ID = twinID
	tw.ProjectID = projectID
	if err := json.Unmarshal(specRaw, &tw.Spec); err != nil {
		return workbench.Twin{}, err
	}
	return tw, nil
}

func (r *Repository) loadVersionRow(ctx context.Context, projectID, versionID string) (workbench.Version, error) {
	var v workbench.Version
	var ref workbench.PayloadRef
	err := r.db.QueryRowContext(ctx, `
		SELECT twin_id, revision, dataset_id, manifest_key, manifest_size_bytes, manifest_sha256, manifest_format_version
		FROM versions
		WHERE project_id = $1 AND id = $2`, projectID, versionID,
	).Scan(&v.TwinID, &v.Revision, &v.DatasetID, &ref.Key, &ref.SizeBytes, &ref.SHA256, &ref.FormatVersion)
	if errors.Is(err, sql.ErrNoRows) {
		return workbench.Version{}, workbench.ErrNotFound
	}
	if err != nil {
		return workbench.Version{}, err
	}
	v.ID = versionID
	v.ProjectID = projectID
	raw, err := r.payloads.Get(ctx, ref)
	if err != nil {
		return workbench.Version{}, err
	}
	if err := json.Unmarshal(raw, &v.Manifest); err != nil {
		return workbench.Version{}, fmt.Errorf("decode manifest payload %s: %w", versionID, err)
	}
	v.ManifestRef = &ref
	return v, nil
}

func (r *Repository) LoadVersion(ctx context.Context, projectID, versionID string) (workbench.Version, error) {
	return r.loadVersionRow(ctx, projectID, versionID)
}

func (r *Repository) GetTrainingInputs(ctx context.Context, projectID, userID, twinID, datasetID string) (workbench.Twin, workbench.Dataset, error) {
	m, err := membershipQuery(ctx, r.db, projectID, userID)
	if err != nil {
		return workbench.Twin{}, workbench.Dataset{}, err
	}
	if err := application.Authorize(m, projectID, userID, application.ActionTrain); err != nil {
		return workbench.Twin{}, workbench.Dataset{}, err
	}
	tw, err := r.loadTwin(ctx, r.db, projectID, twinID)
	if err != nil {
		return workbench.Twin{}, workbench.Dataset{}, err
	}
	ds, err := r.loadDatasetRow(ctx, projectID, datasetID)
	if err != nil {
		return workbench.Twin{}, workbench.Dataset{}, err
	}
	return tw, ds, nil
}

func lookupIdempotentJobTx(ctx context.Context, q queryRunner, projectID, userID, kind string, opts workbench.SubmissionOptions) (workbench.JobView, bool, error) {
	if opts.IdempotencyKey == "" {
		return workbench.JobView{}, false, nil
	}
	var jv workbench.JobView
	var existingDigest string
	err := q.QueryRowContext(ctx, `
		SELECT id, kind, status, twin_id, user_id, phase, error_message, version_id, completed, total, request_digest
		FROM jobs
		WHERE project_id = $1 AND user_id = $2 AND kind = $3 AND idempotency_key = $4`,
		projectID, userID, kind, opts.IdempotencyKey,
	).Scan(&jv.ID, &jv.Kind, &jv.Status, &jv.TwinID, &jv.UserID, &jv.Phase, &jv.Error, &jv.VersionID, &jv.Completed, &jv.Total, &existingDigest)
	if errors.Is(err, sql.ErrNoRows) {
		return workbench.JobView{}, false, nil
	}
	if err != nil {
		return workbench.JobView{}, false, err
	}
	if existingDigest != opts.RequestDigest {
		return workbench.JobView{}, false, workbench.ConflictErr("idempotency key already used with a different request")
	}
	return jv, true, nil
}

func (r *Repository) CreateTrainJob(ctx context.Context, projectID, userID, twinID string, plan process.CompiledPlan, input workbench.TrainInput, opts workbench.SubmissionOptions) (workbench.JobView, error) {
	planRaw, err := json.Marshal(plan)
	if err != nil {
		return workbench.JobView{}, err
	}
	trainRaw, err := json.Marshal(input)
	if err != nil {
		return workbench.JobView{}, err
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return workbench.JobView{}, err
	}
	defer tx.Rollback()

	m, err := membershipQuery(ctx, tx, projectID, userID)
	if err != nil {
		return workbench.JobView{}, err
	}
	if err := application.Authorize(m, projectID, userID, application.ActionTrain); err != nil {
		return workbench.JobView{}, err
	}
	if existing, found, err := lookupIdempotentJobTx(ctx, tx, projectID, userID, "train", opts); err != nil {
		return workbench.JobView{}, err
	} else if found {
		return existing, nil
	}
	var rev int
	if err := tx.QueryRowContext(ctx, `SELECT revision FROM twins WHERE project_id = $1 AND id = $2`, projectID, twinID).Scan(&rev); errors.Is(err, sql.ErrNoRows) {
		return workbench.JobView{}, workbench.ErrNotFound
	} else if err != nil {
		return workbench.JobView{}, err
	}
	var dsExists bool
	if err := tx.QueryRowContext(ctx, `SELECT TRUE FROM datasets WHERE project_id = $1 AND id = $2`, projectID, input.DatasetID).Scan(&dsExists); errors.Is(err, sql.ErrNoRows) {
		return workbench.JobView{}, workbench.ErrNotFound
	} else if err != nil {
		return workbench.JobView{}, err
	}

	jobID := rand.Text()
	total := len(input.Mappings) * (input.Replicates + 1)
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO jobs (project_id, id, user_id, twin_id, revision, kind, status, idempotency_key, request_digest, plan_json, train_json, dataset_id, total, phase)
		VALUES ($1, $2, $3, $4, $5, 'train', 'queued', $6, $7, $8, $9, $10, $11, 'queued')`,
		projectID, jobID, userID, twinID, rev, opts.IdempotencyKey, opts.RequestDigest, planRaw, trainRaw, input.DatasetID, total,
	); err != nil {
		return workbench.JobView{}, err
	}
	if err := tx.Commit(); err != nil {
		return workbench.JobView{}, err
	}
	return workbench.JobView{
		ID: jobID, Kind: "train", Status: workbench.StatusQueued, TwinID: twinID, UserID: userID, Phase: workbench.StatusQueued, Total: total,
	}, nil
}

func (r *Repository) GetPredictionInputs(ctx context.Context, projectID, userID, twinID, versionID string) (workbench.Twin, workbench.Version, error) {
	m, err := membershipQuery(ctx, r.db, projectID, userID)
	if err != nil {
		return workbench.Twin{}, workbench.Version{}, err
	}
	if err := application.Authorize(m, projectID, userID, application.ActionPredict); err != nil {
		return workbench.Twin{}, workbench.Version{}, err
	}
	tw, err := r.loadTwin(ctx, r.db, projectID, twinID)
	if err != nil {
		return workbench.Twin{}, workbench.Version{}, err
	}
	v, err := r.loadVersionRow(ctx, projectID, versionID)
	if err != nil {
		return workbench.Twin{}, workbench.Version{}, err
	}
	if v.TwinID != tw.ID {
		return workbench.Twin{}, workbench.Version{}, workbench.ErrNotFound
	}
	return tw, v, nil
}

func (r *Repository) CreatePredictJob(ctx context.Context, projectID, userID, twinID string, version workbench.Version, input workbench.PredictInput, opts workbench.SubmissionOptions) (workbench.JobView, error) {
	predictRaw, err := json.Marshal(input)
	if err != nil {
		return workbench.JobView{}, err
	}
	total := 1
	if input.Level > 0 {
		total = version.Manifest.ReplicateCount
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return workbench.JobView{}, err
	}
	defer tx.Rollback()

	m, err := membershipQuery(ctx, tx, projectID, userID)
	if err != nil {
		return workbench.JobView{}, err
	}
	if err := application.Authorize(m, projectID, userID, application.ActionPredict); err != nil {
		return workbench.JobView{}, err
	}
	if existing, found, err := lookupIdempotentJobTx(ctx, tx, projectID, userID, "predict", opts); err != nil {
		return workbench.JobView{}, err
	} else if found {
		return existing, nil
	}
	var rev int
	err = tx.QueryRowContext(ctx, `
		SELECT v.revision
		FROM versions v
		JOIN twins t ON t.project_id = v.project_id AND t.id = v.twin_id
		WHERE v.project_id = $1 AND v.twin_id = $2 AND v.id = $3`,
		projectID, twinID, input.VersionID,
	).Scan(&rev)
	if errors.Is(err, sql.ErrNoRows) {
		return workbench.JobView{}, workbench.ErrNotFound
	}
	if err != nil {
		return workbench.JobView{}, err
	}

	jobID := rand.Text()
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO jobs (project_id, id, user_id, twin_id, revision, kind, status, idempotency_key, request_digest, predict_json, version_id, total, phase)
		VALUES ($1, $2, $3, $4, $5, 'predict', 'queued', $6, $7, $8, $9, $10, 'queued')`,
		projectID, jobID, userID, twinID, rev, opts.IdempotencyKey, opts.RequestDigest, predictRaw, version.ID, total,
	); err != nil {
		return workbench.JobView{}, err
	}
	if err := tx.Commit(); err != nil {
		return workbench.JobView{}, err
	}
	return workbench.JobView{
		ID: jobID, Kind: "predict", Status: workbench.StatusQueued, TwinID: twinID, UserID: userID,
		Phase: workbench.StatusQueued, VersionID: version.ID, Total: total,
	}, nil
}

func (r *Repository) GetJob(ctx context.Context, projectID, userID, jobID string) (workbench.JobView, error) {
	m, err := membershipQuery(ctx, r.db, projectID, userID)
	if err != nil {
		return workbench.JobView{}, err
	}
	var jv workbench.JobView
	var ref workbench.PayloadRef
	err = r.db.QueryRowContext(ctx, `
		SELECT kind, status, twin_id, user_id, phase, error_message, version_id, completed, total,
			result_key, result_size_bytes, result_sha256, result_format_version
		FROM jobs
		WHERE project_id = $1 AND id = $2`, projectID, jobID,
	).Scan(&jv.Kind, &jv.Status, &jv.TwinID, &jv.UserID, &jv.Phase, &jv.Error, &jv.VersionID, &jv.Completed, &jv.Total,
		&ref.Key, &ref.SizeBytes, &ref.SHA256, &ref.FormatVersion)
	if errors.Is(err, sql.ErrNoRows) {
		return workbench.JobView{}, workbench.ErrNotFound
	}
	if err != nil {
		return workbench.JobView{}, err
	}
	jv.ID = jobID
	if !application.CanViewJob(m, projectID, jv.UserID, application.Action(jv.Kind)) {
		return workbench.JobView{}, workbench.ErrNotFound
	}
	if ref.Key != "" {
		raw, err := r.payloads.Get(ctx, ref)
		if err != nil {
			return workbench.JobView{}, err
		}
		var result execution.IntervalPrediction
		if err := json.Unmarshal(raw, &result); err != nil {
			return workbench.JobView{}, fmt.Errorf("decode result payload %s: %w", jobID, err)
		}
		jv.Result = &result
	}
	return jv, nil
}

func (r *Repository) CancelJob(ctx context.Context, projectID, userID, jobID string) (workbench.JobView, error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return workbench.JobView{}, err
	}
	defer tx.Rollback()

	m, err := membershipQuery(ctx, tx, projectID, userID)
	if err != nil {
		return workbench.JobView{}, err
	}
	var jv workbench.JobView
	err = tx.QueryRowContext(ctx, `
		SELECT kind, status, twin_id, user_id, phase, error_message, version_id, completed, total
		FROM jobs
		WHERE project_id = $1 AND id = $2
		FOR UPDATE`, projectID, jobID,
	).Scan(&jv.Kind, &jv.Status, &jv.TwinID, &jv.UserID, &jv.Phase, &jv.Error, &jv.VersionID, &jv.Completed, &jv.Total)
	if errors.Is(err, sql.ErrNoRows) {
		return workbench.JobView{}, workbench.ErrNotFound
	}
	if err != nil {
		return workbench.JobView{}, err
	}
	jv.ID = jobID
	if !application.CanViewJob(m, projectID, jv.UserID, application.Action(jv.Kind)) {
		return workbench.JobView{}, workbench.ErrNotFound
	}
	if jv.Status != workbench.StatusQueued && jv.Status != workbench.StatusRunning && jv.Status != workbench.StatusWaiting {
		return workbench.JobView{}, workbench.ConflictErr("job has already finished")
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE jobs SET status = 'cancelled', phase = 'cancelled', lease_until = NULL, updated_at = NOW()
		WHERE project_id = $1 AND id = $2`, projectID, jobID); err != nil {
		return workbench.JobView{}, err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM job_fit_checkpoints WHERE job_id = $1`, jobID); err != nil {
		return workbench.JobView{}, err
	}
	if err := tx.Commit(); err != nil {
		return workbench.JobView{}, err
	}
	jv.Status, jv.Phase = workbench.StatusCanceled, workbench.StatusCanceled
	return jv, nil
}

func (r *Repository) ReauthorizeJob(ctx context.Context, projectID, userID, jobID string) (workbench.JobView, error) {
	return r.requeueJob(ctx, projectID, userID, jobID, workbench.StatusWaiting, "only the waiting job's initiator can resume it", false)
}

func (r *Repository) RetryJob(ctx context.Context, projectID, userID, jobID string) (workbench.JobView, error) {
	return r.requeueJob(ctx, projectID, userID, jobID, workbench.StatusFailed, "only the failed job's initiator can retry it", true)
}

func (r *Repository) requeueJob(ctx context.Context, projectID, userID, jobID, expectedStatus, conflictMsg string, checkDataset bool) (workbench.JobView, error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return workbench.JobView{}, err
	}
	defer tx.Rollback()

	m, err := membershipQuery(ctx, tx, projectID, userID)
	if err != nil {
		return workbench.JobView{}, err
	}
	var jv workbench.JobView
	var datasetID string
	err = tx.QueryRowContext(ctx, `
		SELECT kind, status, twin_id, user_id, phase, error_message, version_id, completed, total, dataset_id
		FROM jobs
		WHERE project_id = $1 AND id = $2
		FOR UPDATE`, projectID, jobID,
	).Scan(&jv.Kind, &jv.Status, &jv.TwinID, &jv.UserID, &jv.Phase, &jv.Error, &jv.VersionID, &jv.Completed, &jv.Total, &datasetID)
	if errors.Is(err, sql.ErrNoRows) {
		return workbench.JobView{}, workbench.ErrNotFound
	}
	if err != nil {
		return workbench.JobView{}, err
	}
	jv.ID = jobID
	if !application.CanViewJob(m, projectID, jv.UserID, application.Action(jv.Kind)) {
		return workbench.JobView{}, workbench.ErrNotFound
	}
	if jv.UserID != userID || jv.Status != expectedStatus {
		return workbench.JobView{}, workbench.ConflictErr(conflictMsg)
	}
	if checkDataset && datasetID != "" {
		var dsExists bool
		if err := tx.QueryRowContext(ctx,
			`SELECT EXISTS(SELECT 1 FROM datasets WHERE project_id = $1 AND id = $2)`,
			projectID, datasetID,
		).Scan(&dsExists); err != nil {
			return workbench.JobView{}, err
		}
		if !dsExists {
			return workbench.JobView{}, workbench.ConflictErr("training dataset was deleted")
		}
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE jobs SET status = 'queued', phase = 'queued', error_message = '', retry_count = 0, next_eligible_at = NULL, waiting_since = NULL, updated_at = NOW()
		WHERE project_id = $1 AND id = $2`, projectID, jobID); err != nil {
		return workbench.JobView{}, err
	}
	if err := tx.Commit(); err != nil {
		return workbench.JobView{}, err
	}
	jv.Status, jv.Phase, jv.Error = workbench.StatusQueued, workbench.StatusQueued, ""
	return jv, nil
}

// WorkerRepository implementation

func (r *Repository) WaitForJob(context.Context) <-chan struct{} { return nil }

func (r *Repository) ClaimJob(ctx context.Context, workerID string, leaseTTL time.Duration) (workbench.Job, error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return workbench.Job{}, err
	}
	defer tx.Rollback()

	var job workbench.Job
	var seq, attempt int64
	var planRaw, trainRaw, predictRaw []byte
	var leaseMS sql.NullInt64
	if leaseTTL > 0 {
		leaseMS = sql.NullInt64{Int64: max(leaseTTL.Milliseconds(), 1), Valid: true}
	}

	err = tx.QueryRowContext(ctx, `
		WITH candidate AS (
			SELECT project_id, id
			FROM jobs
			WHERE (status = 'queued' AND (next_eligible_at IS NULL OR next_eligible_at <= NOW()))
			   OR (status = 'running' AND lease_until IS NOT NULL AND lease_until < NOW())
			ORDER BY sequence ASC
			FOR UPDATE SKIP LOCKED
			LIMIT 1
		)
		UPDATE jobs j
		SET status = 'running',
			attempt = j.attempt + 1,
			worker_id = $1,
			lease_until = CASE WHEN $2::bigint IS NULL THEN NULL ELSE NOW() + ($2::bigint * interval '1 millisecond') END,
			next_eligible_at = NULL,
			phase = j.kind,
			updated_at = NOW()
		FROM candidate
		WHERE j.project_id = candidate.project_id AND j.id = candidate.id
		RETURNING j.id, j.project_id, j.user_id, j.twin_id, j.revision, j.kind, j.status,
			j.sequence, j.attempt, j.retry_count, j.worker_id, j.lease_until, j.next_eligible_at,
			j.idempotency_key, j.request_digest, j.plan_json, j.train_json, j.predict_json,
			j.error_message, j.completed, j.total, j.phase, j.version_id`,
		workerID, leaseMS,
	).Scan(
		&job.ID, &job.ProjectID, &job.UserID, &job.TwinID, &job.Revision, &job.Kind, &job.Status,
		&seq, &attempt, &job.RetryCount, &job.WorkerID, &nullableTime{&job.LeaseUntil}, &nullableTime{&job.NextEligibleAt},
		&job.IdempotencyKey, &job.RequestDigest, &planRaw, &trainRaw, &predictRaw,
		&job.Error, &job.Completed, &job.Total, &job.Phase, &job.VersionID,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return workbench.Job{}, workbench.ErrNoJob
	}
	if err != nil {
		return workbench.Job{}, err
	}
	if seq > 0 {
		job.Sequence = uint64(seq)
	}
	if attempt > 0 {
		job.Attempt = uint64(attempt)
	}
	if len(planRaw) > 0 && string(planRaw) != "null" {
		if err := json.Unmarshal(planRaw, &job.Plan); err != nil {
			return workbench.Job{}, err
		}
	}
	if len(trainRaw) > 0 && string(trainRaw) != "null" {
		var tr workbench.TrainInput
		if err := json.Unmarshal(trainRaw, &tr); err != nil {
			return workbench.Job{}, err
		}
		job.Train = &tr
	}
	if len(predictRaw) > 0 && string(predictRaw) != "null" {
		var pr workbench.PredictInput
		if err := json.Unmarshal(predictRaw, &pr); err != nil {
			return workbench.Job{}, err
		}
		job.Predict = &pr
	}
	if err := tx.Commit(); err != nil {
		return workbench.Job{}, err
	}
	return job, nil
}

type nullableTime struct {
	target *time.Time
}

func (n *nullableTime) Scan(src any) error {
	if src == nil {
		*n.target = time.Time{}
		return nil
	}
	ts, ok := src.(time.Time)
	if !ok {
		return fmt.Errorf("unexpected time type %T", src)
	}
	*n.target = ts
	return nil
}

func (r *Repository) checkLeaseTx(ctx context.Context, q queryRunner, job workbench.Job, workerID string) error {
	var status, dbWorker, dbUser, kind string
	var attempt int64
	var leaseOK bool
	err := q.QueryRowContext(ctx, `
		SELECT status, attempt, worker_id, (lease_until IS NULL OR lease_until >= NOW()), user_id, kind
		FROM jobs
		WHERE project_id = $1 AND id = $2
		FOR UPDATE`, job.ProjectID, job.ID,
	).Scan(&status, &attempt, &dbWorker, &leaseOK, &dbUser, &kind)
	if errors.Is(err, sql.ErrNoRows) {
		return workbench.ErrStaleJob
	}
	if err != nil {
		return err
	}
	if status != workbench.StatusRunning || uint64(attempt) != job.Attempt || !leaseOK {
		return workbench.ErrStaleJob
	}
	if workerID != "" && dbWorker != "" && dbWorker != workerID {
		return workbench.ErrStaleJob
	}
	if job.WorkerID != "" && dbWorker != "" && dbWorker != job.WorkerID {
		return workbench.ErrStaleJob
	}
	m, err := membershipQuery(ctx, q, job.ProjectID, dbUser)
	if err != nil {
		return err
	}
	return application.Authorize(m, job.ProjectID, dbUser, application.Action(kind))
}

func (r *Repository) RenewJob(ctx context.Context, job workbench.Job, workerID string, leaseTTL time.Duration) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if err := r.checkLeaseTx(ctx, tx, job, workerID); err != nil {
		return err
	}
	if leaseTTL > 0 {
		leaseMS := max(leaseTTL.Milliseconds(), 1)
		if _, err := tx.ExecContext(ctx, `
			UPDATE jobs
			SET lease_until = NOW() + ($1::bigint * interval '1 millisecond'), updated_at = NOW()
			WHERE project_id = $2 AND id = $3`,
			leaseMS, job.ProjectID, job.ID,
		); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (r *Repository) GetFitCheckpoint(ctx context.Context, job workbench.Job, requestID string) (model.FitHandle, bool, error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return model.FitHandle{}, false, err
	}
	defer tx.Rollback()

	if err := r.checkLeaseTx(ctx, tx, job, job.WorkerID); err != nil {
		return model.FitHandle{}, false, err
	}
	var handle model.FitHandle
	err = tx.QueryRowContext(ctx,
		`SELECT connection_id, fit_id FROM job_fit_checkpoints WHERE job_id = $1 AND request_id = $2`,
		job.ID, requestID,
	).Scan(&handle.ConnectionID, &handle.ID)
	if errors.Is(err, sql.ErrNoRows) {
		return model.FitHandle{}, false, nil
	}
	if err != nil {
		return model.FitHandle{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return model.FitHandle{}, false, err
	}
	return handle, true, nil
}

func (r *Repository) RecordFitCheckpoint(ctx context.Context, job workbench.Job, requestID string, fit model.FitHandle, phase string) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if err := r.checkLeaseTx(ctx, tx, job, job.WorkerID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO job_fit_checkpoints (job_id, request_id, connection_id, fit_id, phase)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (job_id, request_id) DO NOTHING`,
		job.ID, requestID, fit.ConnectionID, fit.ID, phase,
	); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE jobs
		SET completed = (SELECT COUNT(*) FROM job_fit_checkpoints WHERE job_id = $1),
			phase = CASE WHEN $2 <> '' THEN $2 ELSE phase END,
			updated_at = NOW()
		WHERE project_id = $3 AND id = $1`,
		job.ID, phase, job.ProjectID,
	); err != nil {
		return err
	}
	return tx.Commit()
}

func (r *Repository) RecordProgress(ctx context.Context, job workbench.Job, completed int, phase string) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if err := r.checkLeaseTx(ctx, tx, job, job.WorkerID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE jobs
		SET completed = GREATEST(completed, $1),
			phase = CASE WHEN $2 <> '' THEN $2 ELSE phase END,
			updated_at = NOW()
		WHERE project_id = $3 AND id = $4`,
		completed, phase, job.ProjectID, job.ID,
	); err != nil {
		return err
	}
	return tx.Commit()
}

func (r *Repository) CompleteJob(ctx context.Context, job workbench.Job, outcome workbench.JobOutcome) error {
	var uploadedRefs []workbench.PayloadRef
	var manifestRef *workbench.PayloadRef
	var resultRef *workbench.PayloadRef
	var versionView workbench.VersionView
	var targetsRaw, planRaw []byte

	if outcome.Err == nil {
		if outcome.Version != nil {
			versionView = workbench.BuildVersionView(*outcome.Version)
			var err error
			targetsRaw, err = json.Marshal(versionView.Targets)
			if err != nil {
				return err
			}
			planRaw, err = json.Marshal(versionView.Plan)
			if err != nil {
				return err
			}
			encoded, err := json.Marshal(outcome.Version.Manifest)
			if err != nil {
				return err
			}
			ref, err := r.payloads.Put(ctx, job.ProjectID, "manifest", outcome.Version.ID, encoded)
			if err != nil {
				return err
			}
			uploadedRefs = append(uploadedRefs, ref)
			manifestRef = &ref
		}
		if outcome.Result != nil {
			encoded, err := json.Marshal(outcome.Result)
			if err != nil {
				for _, ref := range uploadedRefs {
					_ = r.payloads.Delete(ctx, ref)
				}
				return err
			}
			ref, err := r.payloads.Put(ctx, job.ProjectID, "result", job.ID, encoded)
			if err != nil {
				for _, ref := range uploadedRefs {
					_ = r.payloads.Delete(ctx, ref)
				}
				return err
			}
			uploadedRefs = append(uploadedRefs, ref)
			resultRef = &ref
		}
	}

	cleanupUploads := func() {
		for _, ref := range uploadedRefs {
			_ = r.payloads.Delete(ctx, ref)
		}
	}

	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		cleanupUploads()
		return err
	}
	defer tx.Rollback()

	var status, dbWorker, dbUser, kind string
	var attempt int64
	var leaseOK bool
	var total int
	err = tx.QueryRowContext(ctx, `
		SELECT status, attempt, worker_id, (lease_until IS NULL OR lease_until >= NOW()), user_id, kind, total
		FROM jobs
		WHERE project_id = $1 AND id = $2
		FOR UPDATE`, job.ProjectID, job.ID,
	).Scan(&status, &attempt, &dbWorker, &leaseOK, &dbUser, &kind, &total)
	if errors.Is(err, sql.ErrNoRows) || status != workbench.StatusRunning || uint64(attempt) != job.Attempt || !leaseOK ||
		(job.WorkerID != "" && dbWorker != "" && dbWorker != job.WorkerID) {
		cleanupUploads()
		return workbench.ErrStaleJob
	}
	if err != nil {
		cleanupUploads()
		return err
	}

	effectiveErr := outcome.Err
	var authErr error
	if m, mErr := membershipQuery(ctx, tx, job.ProjectID, dbUser); mErr != nil {
		cleanupUploads()
		return mErr
	} else if aErr := application.Authorize(m, job.ProjectID, dbUser, application.Action(kind)); aErr != nil {
		authErr = aErr
		effectiveErr = aErr
	}

	finished := false
	switch {
	case errors.Is(effectiveErr, remote.ErrReauthorization):
		if _, err := tx.ExecContext(ctx, `
			UPDATE jobs
			SET status = 'awaiting_authorization', phase = 'authorization', error_message = $1, waiting_since = COALESCE(waiting_since, NOW()), lease_until = NULL, updated_at = NOW()
			WHERE project_id = $2 AND id = $3`,
			remote.ErrReauthorization.Error(), job.ProjectID, job.ID,
		); err != nil {
			cleanupUploads()
			return err
		}
	case effectiveErr != nil && !outcome.RetryAt.IsZero() && authErr == nil:
		if _, err := tx.ExecContext(ctx, `
			UPDATE jobs
			SET status = 'queued', phase = 'retrying', error_message = $1, retry_count = retry_count + 1,
				next_eligible_at = $2, worker_id = '', lease_until = NULL, updated_at = NOW()
			WHERE project_id = $3 AND id = $4`,
			effectiveErr.Error(), outcome.RetryAt.UTC(), job.ProjectID, job.ID,
		); err != nil {
			cleanupUploads()
			return err
		}
	case effectiveErr != nil:
		if _, err := tx.ExecContext(ctx, `
			UPDATE jobs
			SET status = 'failed', phase = 'failed', error_message = $1, lease_until = NULL, updated_at = NOW()
			WHERE project_id = $2 AND id = $3`,
			effectiveErr.Error(), job.ProjectID, job.ID,
		); err != nil {
			cleanupUploads()
			return err
		}
	default:
		finished = true
		versionID := ""
		if outcome.Version != nil && manifestRef != nil {
			versionID = outcome.Version.ID
			datasetID := outcome.Version.DatasetID
			if datasetID == "" {
				datasetID = outcome.Version.Manifest.DatasetID
			}
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO versions (
					project_id, id, twin_id, revision, job_id, dataset_id, replicates, measured_inputs,
					targets_json, plan_json, manifest_key, manifest_size_bytes, manifest_sha256, manifest_format_version
				) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)`,
				job.ProjectID, versionID, outcome.Version.TwinID, outcome.Version.Revision, job.ID, datasetID,
				versionView.Replicates, versionView.MeasuredInputs, targetsRaw, planRaw,
				manifestRef.Key, manifestRef.SizeBytes, manifestRef.SHA256, manifestRef.FormatVersion,
			); err != nil {
				cleanupUploads()
				return err
			}
		}
		var resKey, resSHA, resFmt string
		var resSize int64
		if resultRef != nil {
			resKey, resSize, resSHA, resFmt = resultRef.Key, resultRef.SizeBytes, resultRef.SHA256, resultRef.FormatVersion
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE jobs
			SET status = 'succeeded', phase = 'finished', completed = $1,
				version_id = CASE WHEN $2 <> '' THEN $2 ELSE version_id END,
				result_key = $3, result_size_bytes = $4, result_sha256 = $5, result_format_version = $6,
				lease_until = NULL, updated_at = NOW()
			WHERE project_id = $7 AND id = $8`,
			total, versionID, resKey, resSize, resSHA, resFmt, job.ProjectID, job.ID,
		); err != nil {
			cleanupUploads()
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM job_fit_checkpoints WHERE job_id = $1`, job.ID); err != nil {
			cleanupUploads()
			return err
		}
	}

	if err := tx.Commit(); err != nil {
		cleanupUploads()
		return err
	}
	if !finished {
		cleanupUploads()
	}
	return nil
}

// ReferencedPayloadKeys returns every immutable object key still referenced in PostgreSQL.
func (r *Repository) ReferencedPayloadKeys(ctx context.Context) (map[string]bool, error) {
	rows, err := r.db.QueryContext(ctx, `
		SELECT payload_key FROM datasets
		UNION
		SELECT manifest_key FROM versions
		UNION
		SELECT result_key FROM jobs WHERE result_key <> ''`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	keys := make(map[string]bool)
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return nil, err
		}
		if key != "" {
			keys[key] = true
		}
	}
	return keys, rows.Err()
}

// ExpireWaitingJobs fails jobs stuck in awaiting_authorization older than cutoff.
func (r *Repository) ExpireWaitingJobs(ctx context.Context, cutoff time.Time) (int, error) {
	res, err := r.db.ExecContext(ctx, `
		UPDATE jobs
		SET status = 'failed', phase = 'expired', error_message = 'authorization wait expired', lease_until = NULL, updated_at = NOW()
		WHERE status = 'awaiting_authorization' AND waiting_since IS NOT NULL AND waiting_since < $1`,
		cutoff.UTC(),
	)
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	return int(n), nil
}

// ImportRepository implementation

func (r *Repository) ProjectExists(ctx context.Context, projectID string) (bool, error) {
	var exists bool
	err := r.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM projects WHERE id = $1)`, projectID).Scan(&exists)
	return exists, err
}

func (r *Repository) UserExists(ctx context.Context, userID string) (bool, error) {
	var exists bool
	err := r.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM users WHERE id = $1)`, userID).Scan(&exists)
	return exists, err
}

func (r *Repository) ImportRecordSet(ctx context.Context, bundle workbench.ImportedWorkspace) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	for uid, role := range bundle.Project.Members {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO project_memberships (project_id, user_id, role, updated_at)
			VALUES ($1, $2, $3, NOW())
			ON CONFLICT (project_id, user_id)
			DO UPDATE SET role = EXCLUDED.role, updated_at = NOW()`,
			bundle.Project.ID, uid, string(role),
		); err != nil {
			return err
		}
	}

	for _, tw := range bundle.Twins {
		specRaw, err := json.Marshal(tw.Spec)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO twins (project_id, id, name, revision, spec_json)
			VALUES ($1, $2, $3, $4, $5)`,
			tw.ProjectID, tw.ID, tw.Name, tw.Revision, specRaw,
		); err != nil {
			return fmt.Errorf("import twin %s: %w", tw.ID, err)
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO twin_revisions (project_id, twin_id, revision, name, spec_json)
			VALUES ($1, $2, $3, $4, $5)`,
			tw.ProjectID, tw.ID, tw.Revision, tw.Name, specRaw,
		); err != nil {
			return fmt.Errorf("import twin revision %s: %w", tw.ID, err)
		}
	}

	for _, ds := range bundle.Datasets {
		if ds.TablesRef == nil {
			return fmt.Errorf("import dataset %s: missing payload reference", ds.ID)
		}
		namesRaw, err := json.Marshal(ds.TableNames)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO datasets (project_id, id, name, table_names_json, payload_key, payload_size_bytes, payload_sha256, payload_format_version)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
			ds.ProjectID, ds.ID, ds.Name, namesRaw, ds.TablesRef.Key, ds.TablesRef.SizeBytes, ds.TablesRef.SHA256, ds.TablesRef.FormatVersion,
		); err != nil {
			return fmt.Errorf("import dataset %s: %w", ds.ID, err)
		}
	}

	// Import jobs before versions because versions reference their producing training job.
	for _, job := range bundle.Jobs {
		planRaw, err := json.Marshal(job.Plan)
		if err != nil {
			return err
		}
		var trainRaw, predictRaw []byte
		datasetID := ""
		if job.Train != nil {
			trainRaw, err = json.Marshal(job.Train)
			if err != nil {
				return err
			}
			datasetID = job.Train.DatasetID
		}
		if job.Predict != nil {
			predictRaw, err = json.Marshal(job.Predict)
			if err != nil {
				return err
			}
		}
		var resKey, resSHA, resFmt string
		var resSize int64
		if job.ResultRef != nil {
			resKey, resSize, resSHA, resFmt = job.ResultRef.Key, job.ResultRef.SizeBytes, job.ResultRef.SHA256, job.ResultRef.FormatVersion
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO jobs (
				project_id, id, user_id, twin_id, revision, kind, status, sequence, attempt,
				plan_json, train_json, predict_json, dataset_id, version_id, error_message,
				completed, total, phase, result_key, result_size_bytes, result_sha256, result_format_version
			) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22)`,
			job.ProjectID, job.ID, job.UserID, job.TwinID, job.Revision, job.Kind, job.Status, int64(job.Sequence), int64(job.Attempt),
			planRaw, nullableJSON(trainRaw), nullableJSON(predictRaw), datasetID, job.VersionID, job.Error,
			job.Completed, job.Total, job.Phase, resKey, resSize, resSHA, resFmt,
		); err != nil {
			return fmt.Errorf("import job %s: %w", job.ID, err)
		}
	}

	for _, ver := range bundle.Versions {
		if ver.ManifestRef == nil {
			return fmt.Errorf("import version %s: missing manifest reference", ver.ID)
		}
		vv := workbench.BuildVersionView(ver)
		targetsRaw, err := json.Marshal(vv.Targets)
		if err != nil {
			return err
		}
		planRaw, err := json.Marshal(vv.Plan)
		if err != nil {
			return err
		}
		datasetID := ver.DatasetID
		if datasetID == "" {
			datasetID = ver.Manifest.DatasetID
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO versions (
				project_id, id, twin_id, revision, job_id, dataset_id, replicates, measured_inputs,
				targets_json, plan_json, manifest_key, manifest_size_bytes, manifest_sha256, manifest_format_version
			) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)`,
			ver.ProjectID, ver.ID, ver.TwinID, ver.Revision, ver.ID, datasetID,
			vv.Replicates, vv.MeasuredInputs, targetsRaw, planRaw,
			ver.ManifestRef.Key, ver.ManifestRef.SizeBytes, ver.ManifestRef.SHA256, ver.ManifestRef.FormatVersion,
		); err != nil {
			return fmt.Errorf("import version %s: %w", ver.ID, err)
		}
	}

	if _, err := tx.ExecContext(ctx, `
		SELECT setval(
			pg_get_serial_sequence('jobs', 'sequence'),
			GREATEST((SELECT COALESCE(MAX(sequence), 0) FROM jobs), $1::bigint, 1)
		)`, int64(bundle.MaxSequence)); err != nil {
		return err
	}

	return tx.Commit()
}

func nullableJSON(raw []byte) any {
	if len(raw) == 0 {
		return nil
	}
	return raw
}
