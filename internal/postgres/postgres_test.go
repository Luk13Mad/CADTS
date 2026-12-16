package postgres

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Luk13Mad/cadts/internal/application"
	"github.com/Luk13Mad/cadts/internal/data"
	"github.com/Luk13Mad/cadts/internal/process"
	"github.com/Luk13Mad/cadts/internal/workbench"
)

func TestEmbeddedMigrationsStructure(t *testing.T) {
	migrations, err := Migrations()
	if err != nil {
		t.Fatal(err)
	}
	if len(migrations) < 2 || migrations[len(migrations)-1].Version != RequiredSchemaVersion {
		t.Fatalf("unexpected migrations: %+v", migrations)
	}
	ddl := migrations[0].SQL
	for _, want := range []string{
		"CREATE TABLE IF NOT EXISTS users",
		"CREATE TABLE IF NOT EXISTS external_identities",
		"CREATE TABLE IF NOT EXISTS projects",
		"CREATE TABLE IF NOT EXISTS project_memberships",
		"CREATE TABLE IF NOT EXISTS provider_connections",
		"CREATE TABLE IF NOT EXISTS twins",
		"CREATE TABLE IF NOT EXISTS twin_revisions",
		"CREATE TABLE IF NOT EXISTS datasets",
		"CREATE TABLE IF NOT EXISTS jobs",
		"CREATE TABLE IF NOT EXISTS job_fit_checkpoints",
		"PRIMARY KEY (job_id, request_id)",
		"CREATE TABLE IF NOT EXISTS versions",
		"FOREIGN KEY (project_id, twin_id) REFERENCES twins(project_id, id)",
		"FOREIGN KEY (project_id, job_id) REFERENCES jobs(project_id, id)",
		"FOREIGN KEY (project_id, dataset_id) REFERENCES datasets(project_id, id) ON DELETE RESTRICT",
	} {
		if !strings.Contains(ddl, want) {
			t.Fatalf("migration 0001 missing expected clause %q", want)
		}
	}
	ddl2 := migrations[1].SQL
	for _, want := range []string{
		"retry_count",
		"next_eligible_at",
		"idempotency_key",
		"request_digest",
		"idx_jobs_idempotency_unique",
	} {
		if !strings.Contains(ddl2, want) {
			t.Fatalf("migration 0002 missing expected clause %q", want)
		}
	}
	ddl3 := migrations[2].SQL
	for _, want := range []string{
		"CREATE TABLE IF NOT EXISTS sessions",
		"CREATE TABLE IF NOT EXISTS auth_transactions",
		"CREATE TABLE IF NOT EXISTS subject_grants",
		"waiting_since",
		"recipes_json",
	} {
		if !strings.Contains(ddl3, want) {
			t.Fatalf("migration 0003 missing expected clause %q", want)
		}
	}
}

// --- Offline sql/driver harness to verify Migrate, CheckSchema, and Put->DB failure cleanup ---

type mockState struct {
	mu           sync.Mutex
	schemaExists bool
	versions     map[int]string
	execLog      []string
	failNextExec bool
}

type mockDriver struct {
	state *mockState
}

func (d mockDriver) Open(string) (driver.Conn, error) {
	return &mockConn{state: d.state}, nil
}

type mockConn struct {
	state *mockState
	inTx  bool
}

func (c *mockConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unused") }
func (c *mockConn) Close() error                        { return nil }
func (c *mockConn) Begin() (driver.Tx, error)           { return c.BeginTx(context.Background(), driver.TxOptions{}) }

func (c *mockConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	c.inTx = true
	return &mockTx{conn: c}, nil
}

func (c *mockConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	c.state.execLog = append(c.state.execLog, query)
	if c.state.failNextExec {
		c.state.failNextExec = false
		return nil, errors.New("injected db write failure")
	}
	q := strings.TrimSpace(query)
	switch {
	case strings.Contains(q, "CREATE TABLE IF NOT EXISTS schema_migrations"):
		c.state.schemaExists = true
	case strings.Contains(q, "INSERT INTO schema_migrations"):
		ver := int(args[0].Value.(int64))
		name := args[1].Value.(string)
		c.state.versions[ver] = name
	}
	return driver.RowsAffected(1), nil
}

func (c *mockConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	q := strings.TrimSpace(query)
	switch {
	case strings.Contains(q, "SELECT COALESCE(MAX(version), 0) FROM schema_migrations"):
		if !c.state.schemaExists {
			return nil, errors.New(`relation "schema_migrations" does not exist`)
		}
		maxVer := int64(0)
		for v := range c.state.versions {
			if int64(v) > maxVer {
				maxVer = int64(v)
			}
		}
		return &mockRows{cols: []string{"version"}, data: [][]driver.Value{{maxVer}}}, nil
	case strings.Contains(q, "SELECT version FROM schema_migrations"):
		var rows [][]driver.Value
		for v := range c.state.versions {
			rows = append(rows, []driver.Value{int64(v)})
		}
		return &mockRows{cols: []string{"version"}, data: rows}, nil
	case strings.Contains(q, "SELECT role FROM project_memberships"):
		return &mockRows{cols: []string{"role"}, data: [][]driver.Value{{"owner"}}}, nil
	default:
		return &mockRows{cols: []string{"ok"}}, nil
	}
}

type mockTx struct{ conn *mockConn }

func (t *mockTx) Commit() error   { t.conn.inTx = false; return nil }
func (t *mockTx) Rollback() error { t.conn.inTx = false; return nil }

type mockRows struct {
	cols []string
	data [][]driver.Value
	idx  int
}

func (r *mockRows) Columns() []string { return r.cols }
func (r *mockRows) Close() error      { return nil }
func (r *mockRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.data) {
		return io.EOF
	}
	copy(dest, r.data[r.idx])
	r.idx++
	return nil
}

func TestMigrateCheckSchemaAndUploadRollback(t *testing.T) {
	ms := &mockState{versions: make(map[int]string)}
	db := sql.OpenDB(&mockConnector{state: ms})
	defer db.Close()

	// Unmigrated database fails compatibility check cleanly.
	if err := CheckSchema(t.Context(), db); err == nil || !strings.Contains(err.Error(), "cadts migrate") {
		t.Fatalf("expected cadts migrate hint before migration, got %v", err)
	}

	applied, err := Migrate(t.Context(), db)
	if err != nil || len(applied) != 3 || applied[0] != 1 || applied[1] != 2 || applied[2] != 3 {
		t.Fatalf("unexpected Migrate result: applied=%v err=%v", applied, err)
	}
	if err := CheckSchema(t.Context(), db); err != nil {
		t.Fatalf("CheckSchema failed after migration: %v", err)
	}
	// Re-running Migrate is a clean no-op.
	applied2, err := Migrate(t.Context(), db)
	if err != nil || len(applied2) != 0 {
		t.Fatalf("expected empty second migration run, got %v, err=%v", applied2, err)
	}

	// Simulate DB commit/insert failure after immutable payload upload:
	// SaveDataset must delete the uploaded blob and return an error.
	memPayloads := workbench.NewMemoryPayloadStore()
	repo, err := NewRepository(db, memPayloads)
	if err != nil {
		t.Fatal(err)
	}
	ms.mu.Lock()
	ms.failNextExec = true
	ms.mu.Unlock()

	_, err = repo.SaveDataset(t.Context(), "proj", "owner1", workbench.Dataset{
		Name: "failed-commit",
		Tables: data.Dataset{
			"t": {IDs: []string{"b1"}, Columns: []data.Column{{Name: "x", Values: []float64{1}}}},
		},
	})
	if err == nil {
		t.Fatal("expected SaveDataset to fail when DB insert fails")
	}
	objs, listErr := memPayloads.List(t.Context(), "proj/")
	if listErr != nil || len(objs) != 0 {
		t.Fatalf("expected rolled-back payload to be deleted, remaining=%+v, err=%v", objs, listErr)
	}
}

type mockConnector struct{ state *mockState }

func (c *mockConnector) Connect(context.Context) (driver.Conn, error) {
	return &mockConn{state: c.state}, nil
}
func (c *mockConnector) Driver() driver.Driver { return mockDriver{state: c.state} }

// TestPostgresIntegration runs full end-to-end checks against a live PostgreSQL
// instance when CADTS_TEST_POSTGRES_DSN is set.
func TestPostgresIntegration(t *testing.T) {
	dsn := strings.TrimSpace(os.Getenv("CADTS_TEST_POSTGRES_DSN"))
	if dsn == "" {
		t.Skip("CADTS_TEST_POSTGRES_DSN not set")
	}
	ctx := t.Context()
	db, err := Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	// Reset public schema cleanly for deterministic test runs.
	if _, err := db.ExecContext(ctx, `
		DROP TABLE IF EXISTS versions, job_fit_checkpoints, jobs, datasets,
			twin_revisions, twins, provider_connections, project_memberships,
			projects, external_identities, users, schema_migrations CASCADE`); err != nil {
		t.Fatal(err)
	}
	if err := CheckSchema(ctx, db); err == nil {
		t.Fatal("expected CheckSchema to reject unmigrated database")
	}
	if _, err := Migrate(ctx, db); err != nil {
		t.Fatal(err)
	}
	if err := CheckSchema(ctx, db); err != nil {
		t.Fatal(err)
	}

	payloads := workbench.NewMemoryPayloadStore()
	workbench.VerifyRepositoryContract(t, func(t testing.TB) (workbench.APIRepository, workbench.WorkerRepository, func(projectID, userID string)) {
		repo, err := NewRepository(db, payloads)
		if err != nil {
			t.Fatal(err)
		}
		return repo, repo, func(projectID, userID string) {
			if err := repo.EnsureProject(ctx, projectID, "Postgres Workspace", userID); err != nil {
				t.Fatal(err)
			}
		}
	})

	// Two independent Repository instances see identical revision & reject conflicting edits.
	repo1, err := NewRepository(db, payloads)
	if err != nil {
		t.Fatal(err)
	}
	repo2, err := NewRepository(db, payloads)
	if err != nil {
		t.Fatal(err)
	}
	if err := repo1.EnsureProject(ctx, "pg-shared", "Shared", "ownerA"); err != nil {
		t.Fatal(err)
	}
	if err := repo1.SetMember(ctx, "pg-shared", "ownerA", "ownerB", application.RoleOwner); err != nil {
		t.Fatal(err)
	}
	spec := process.DAGSpec{
		Version: "v1",
		Stages: []process.DAGStage{{ID: "s", Inputs: []string{"x"}, Outputs: []string{"y"},
			Models: []process.StageModel{{ID: "m", ModelRef: "linear/v1", Inputs: map[string]string{"x": "x"}, Outputs: map[string]string{"y": "y"}}}}},
		ExternalInputs: map[string][]process.PortRef{"x": {{Stage: "s", Port: "x"}}},
	}
	tw1, err := repo1.SaveTwin(ctx, "pg-shared", "ownerA", "", "Shared Twin", spec, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo2.SaveTwin(ctx, "pg-shared", "ownerB", tw1.ID, "Twin v2", spec, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := repo1.SaveTwin(ctx, "pg-shared", "ownerA", tw1.ID, "Stale Twin", spec, 1); !errors.Is(err, workbench.ErrConflict) {
		t.Fatalf("expected ErrConflict across two repo instances, got %v", err)
	}

	// Simulate an unreferenced blob left by an interrupted upload and clean it via ReferencedPayloadKeys.
	orphanRef, err := payloads.Put(ctx, "pg-shared", "result", "interrupted-job", []byte(`{"incomplete":true}`))
	if err != nil {
		t.Fatal(err)
	}
	payloads.SetModTimeForTest(orphanRef.Key, time.Now().UTC().Add(-2*time.Hour))
	referenced, err := repo1.ReferencedPayloadKeys(ctx)
	if err != nil {
		t.Fatal(err)
	}
	deleted, err := workbench.CleanupUnreferencedPayloads(ctx, payloads, "pg-shared/", referenced, time.Hour, time.Now().UTC())
	if err != nil || deleted != 1 {
		t.Fatalf("expected 1 orphan cleaned up, got %d, err=%v", deleted, err)
	}
}
