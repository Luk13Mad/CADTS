package workbench

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/Luk13Mad/cadts/internal/application"
	"github.com/Luk13Mad/cadts/internal/execution"
	"github.com/Luk13Mad/cadts/internal/model"
	"github.com/Luk13Mad/cadts/internal/reference"
	"github.com/Luk13Mad/cadts/internal/remote"
)

// ArtifactImporter imports locally saved reference fit artifacts into a
// destination provider namespace and verifies lookup with the saved handle.
type ArtifactImporter interface {
	ImportAndVerify(ctx context.Context, targetCaller model.Caller, targetHandle model.FitHandle, raw []byte) error
}

// RemoteArtifactImporter pushes local reference fit artifacts to a destination
// HTTP reference provider via /v1/import-artifact and verifies lookup via /v1/scale.
type RemoteArtifactImporter struct {
	Connections map[string]remote.Connection
	Tokens      map[string]string
	Backend     remote.Backend
	Client      *http.Client
}

func (r RemoteArtifactImporter) ImportAndVerify(ctx context.Context, targetCaller model.Caller, targetHandle model.FitHandle, raw []byte) error {
	conn, ok := r.Connections[targetHandle.ConnectionID]
	if !ok {
		return invalidErr(fmt.Sprintf("missing connection config for %q", targetHandle.ConnectionID))
	}
	if err := reference.ImportArtifactHTTP(ctx, r.Client, conn.Endpoint, r.Tokens[targetHandle.ConnectionID], targetCaller, targetHandle, raw); err != nil {
		return err
	}
	if r.Backend != nil {
		if _, err := r.Backend.ResidualScales(ctx, targetCaller, targetHandle); err != nil {
			return fmt.Errorf("verify imported artifact %s on connection %s: %w", targetHandle.ID, targetHandle.ConnectionID, err)
		}
	}
	return nil
}

// ImportOptions configures an offline local-to-hosted workspace migration.
type ImportOptions struct {
	SourceDir            string
	SourceProjectID      string
	TargetProjectID      string
	UserMap              map[string]string
	ConnectionMap        map[string]string
	AvailableConnections map[string]bool
	SkipActiveJobs       bool
	DryRun               bool
	TargetRepo           ImportRepository
	TargetPayloads       PayloadStore
	Artifacts            ArtifactImporter
}

// ImportReport summarizes validation checks and migrated entity counts.
type ImportReport struct {
	DryRun        bool     `json:"DryRun"`
	Ready         bool     `json:"Ready"`
	SourceProject string   `json:"SourceProject"`
	TargetProject string   `json:"TargetProject"`
	Issues        []string `json:"Issues,omitempty"`
	ActiveJobs    []string `json:"ActiveJobs,omitempty"`
	Twins         int      `json:"Twins"`
	Datasets      int      `json:"Datasets"`
	Versions      int      `json:"Versions"`
	Jobs          int      `json:"Jobs"`
	Artifacts     int      `json:"Artifacts"`
}

type artifactKey struct {
	connectionID string
	fitID        string
}

type preparedArtifact struct {
	oldHandle model.FitHandle
	newHandle model.FitHandle
	raw       []byte
	userID    string
}

// ImportLocalWorkspace validates and optionally migrates a stopped local
// workspace into a target repository, payload store, and destination provider.
func ImportLocalWorkspace(ctx context.Context, opts ImportOptions) (ImportReport, error) {
	sourceProject := strings.TrimSpace(opts.SourceProjectID)
	if sourceProject == "" {
		sourceProject = "local"
	}
	targetProject := strings.TrimSpace(opts.TargetProjectID)
	report := ImportReport{
		DryRun:        opts.DryRun,
		SourceProject: sourceProject,
		TargetProject: targetProject,
		Issues:        []string{},
		ActiveJobs:    []string{},
	}
	if strings.TrimSpace(opts.SourceDir) == "" {
		return report, invalidErr("source workspace directory is required")
	}
	if targetProject == "" {
		return report, invalidErr("target project ID is required")
	}
	if opts.TargetRepo == nil {
		return report, invalidErr("target repository is required")
	}
	if !opts.DryRun && opts.TargetPayloads == nil {
		return report, invalidErr("target payload store is required")
	}

	stateDir := filepath.Join(opts.SourceDir, "state")
	if _, err := os.Stat(filepath.Join(stateDir, "state.json")); err != nil {
		return report, fmt.Errorf("source workspace state not found in %s: %w", stateDir, err)
	}
	store, err := OpenStore(stateDir)
	if err != nil {
		return report, fmt.Errorf("open stopped local workspace %s: %w", stateDir, err)
	}
	defer store.Close()

	exists, err := opts.TargetRepo.ProjectExists(ctx, targetProject)
	if err != nil {
		return report, err
	}
	if !exists {
		report.Issues = append(report.Issues, fmt.Sprintf("target project %q does not exist", targetProject))
	}

	var srcProj Project
	var projOK bool
	var srcTwins []Twin
	var srcDatasets []Dataset
	var srcVersions []Version
	var srcJobs []Job
	store.view(func(st state) {
		srcProj, projOK = st.Projects[sourceProject]
		for _, tw := range st.Twins {
			if tw.ProjectID == sourceProject {
				srcTwins = append(srcTwins, tw)
			}
		}
		for _, ds := range st.Datasets {
			if ds.ProjectID == sourceProject {
				srcDatasets = append(srcDatasets, ds)
			}
		}
		for _, v := range st.Versions {
			if v.ProjectID == sourceProject {
				srcVersions = append(srcVersions, v)
			}
		}
		for _, j := range st.Jobs {
			if j.ProjectID == sourceProject {
				srcJobs = append(srcJobs, j)
			}
		}
	})
	if !projOK {
		report.Issues = append(report.Issues, fmt.Sprintf("source project %q not found in %s", sourceProject, opts.SourceDir))
		return finishPreflight(opts, report)
	}

	slices.SortFunc(srcTwins, func(a, b Twin) int { return cmp.Compare(a.ID, b.ID) })
	slices.SortFunc(srcDatasets, func(a, b Dataset) int { return cmp.Compare(a.ID, b.ID) })
	slices.SortFunc(srcVersions, func(a, b Version) int { return cmp.Compare(a.ID, b.ID) })
	slices.SortFunc(srcJobs, func(a, b Job) int {
		return cmp.Or(cmp.Compare(a.Sequence, b.Sequence), cmp.Compare(a.ID, b.ID))
	})

	referencedUsers := make(map[string]bool)
	for uid := range srcProj.Members {
		referencedUsers[uid] = true
	}

	var terminalJobs []Job
	var maxSeq uint64
	jobOwnerByVersion := make(map[string]string)
	for _, job := range srcJobs {
		if job.Sequence > maxSeq {
			maxSeq = job.Sequence
		}
		if job.Status == StatusQueued || job.Status == StatusRunning || job.Status == StatusWaiting {
			report.ActiveJobs = append(report.ActiveJobs, job.ID)
			continue
		}
		terminalJobs = append(terminalJobs, job)
		referencedUsers[job.UserID] = true
		if job.VersionID != "" {
			jobOwnerByVersion[job.VersionID] = job.UserID
		}
	}
	if !opts.SkipActiveJobs && len(report.ActiveJobs) > 0 {
		report.Issues = append(report.Issues, fmt.Sprintf("workspace has %d active job(s) (%s); drain/cancel or pass -skip-active-jobs", len(report.ActiveJobs), strings.Join(report.ActiveJobs, ", ")))
	}

	// Validate explicit user mappings and existence in target repository.
	defaultTargetUser := ""
	sortedLocalUsers := make([]string, 0, len(referencedUsers))
	for uid := range referencedUsers {
		sortedLocalUsers = append(sortedLocalUsers, uid)
	}
	slices.Sort(sortedLocalUsers)
	for _, localUser := range sortedLocalUsers {
		targetUser := strings.TrimSpace(opts.UserMap[localUser])
		if targetUser == "" {
			report.Issues = append(report.Issues, fmt.Sprintf("missing user mapping for local user %q", localUser))
			continue
		}
		userOK, err := opts.TargetRepo.UserExists(ctx, targetUser)
		if err != nil {
			return report, err
		}
		if !userOK {
			report.Issues = append(report.Issues, fmt.Sprintf("mapped user %q for local user %q does not exist in target store", targetUser, localUser))
			continue
		}
		if srcProj.Members[localUser] == application.RoleOwner || defaultTargetUser == "" {
			defaultTargetUser = targetUser
		}
	}

	// Hydrate datasets and verify integrity.
	hydratedDatasets := make([]Dataset, 0, len(srcDatasets))
	for _, ds := range srcDatasets {
		full, err := store.hydrateDataset(ctx, ds)
		if err != nil {
			report.Issues = append(report.Issues, fmt.Sprintf("dataset %s payload missing or corrupt: %v", ds.ID, err))
			continue
		}
		if len(full.Tables) == 0 {
			report.Issues = append(report.Issues, fmt.Sprintf("dataset %s has empty tables", ds.ID))
			continue
		}
		full.TableNames = datasetTableNames(full)
		hydratedDatasets = append(hydratedDatasets, full)
	}

	// Hydrate versions, check referenced connections and local fit artifacts.
	fitsDir := filepath.Join(opts.SourceDir, "fits")
	referencedConns := make(map[string]bool)
	artifactsByKey := make(map[artifactKey]preparedArtifact)
	var artifactOrder []artifactKey

	checkConn := func(oldConn string) string {
		if oldConn != "" {
			referencedConns[oldConn] = true
		}
		return strings.TrimSpace(opts.ConnectionMap[oldConn])
	}

	hydratedVersions := make([]Version, 0, len(srcVersions))
	for _, v := range srcVersions {
		full, err := store.hydrateVersion(ctx, v)
		if err != nil {
			report.Issues = append(report.Issues, fmt.Sprintf("version %s manifest missing or corrupt: %v", v.ID, err))
			continue
		}
		hydratedVersions = append(hydratedVersions, full)
		mappedUser := opts.UserMap[jobOwnerByVersion[full.ID]]
		if mappedUser == "" {
			mappedUser = defaultTargetUser
		}
		collectFit := func(h model.FitHandle) {
			newConn := checkConn(h.ConnectionID)
			k := artifactKey{connectionID: h.ConnectionID, fitID: h.ID}
			if _, seen := artifactsByKey[k]; seen {
				return
			}
			raw, err := reference.ExportArtifact(fitsDir, sourceProject, h)
			if err != nil {
				report.Issues = append(report.Issues, fmt.Sprintf("missing or invalid fit artifact (%s/%s) for version %s: %v", h.ConnectionID, h.ID, full.ID, err))
				return
			}
			artifactsByKey[k] = preparedArtifact{
				oldHandle: h,
				newHandle: model.FitHandle{ConnectionID: newConn, ID: h.ID},
				raw:       raw,
				userID:    mappedUser,
			}
			artifactOrder = append(artifactOrder, k)
		}
		for _, bf := range full.Manifest.Initial {
			collectFit(bf.Handle)
		}
		for _, rep := range full.Manifest.Bootstrap {
			for _, bf := range rep.Fits {
				collectFit(bf.Handle)
			}
		}
	}

	// Hydrate terminal job results and check training connection references.
	hydratedJobs := make([]Job, 0, len(terminalJobs))
	for _, job := range terminalJobs {
		if job.Train != nil {
			for _, m := range job.Train.Mappings {
				checkConn(m.Connection)
			}
		}
		full, err := store.hydrateJob(ctx, job)
		if err != nil {
			report.Issues = append(report.Issues, fmt.Sprintf("job %s result missing or corrupt: %v", job.ID, err))
			continue
		}
		hydratedJobs = append(hydratedJobs, full)
	}

	// Validate all connection mappings and target availability.
	sortedConns := make([]string, 0, len(referencedConns))
	for c := range referencedConns {
		sortedConns = append(sortedConns, c)
	}
	slices.Sort(sortedConns)
	for _, oldConn := range sortedConns {
		newConn := strings.TrimSpace(opts.ConnectionMap[oldConn])
		if newConn == "" {
			report.Issues = append(report.Issues, fmt.Sprintf("missing connection mapping for local connection %q", oldConn))
			continue
		}
		if len(opts.AvailableConnections) > 0 && !opts.AvailableConnections[newConn] {
			report.Issues = append(report.Issues, fmt.Sprintf("target connection %q (mapped from %q) is not configured", newConn, oldConn))
		}
	}

	if len(artifactsByKey) > 0 && opts.Artifacts == nil && !opts.DryRun {
		report.Issues = append(report.Issues, "artifact importer is required to migrate saved reference fit files")
	}

	report.Twins = len(srcTwins)
	report.Datasets = len(hydratedDatasets)
	report.Versions = len(hydratedVersions)
	report.Jobs = len(hydratedJobs)
	report.Artifacts = len(artifactOrder)

	if len(report.Issues) > 0 || opts.DryRun {
		return finishPreflight(opts, report)
	}
	report.Ready = true

	// Import and verify all reference fit artifacts in the destination provider namespace.
	for _, k := range artifactOrder {
		art := artifactsByKey[k]
		art.newHandle.ConnectionID = opts.ConnectionMap[art.oldHandle.ConnectionID]
		caller := model.Caller{ProjectID: targetProject, UserID: art.userID}
		if err := opts.Artifacts.ImportAndVerify(ctx, caller, art.newHandle, art.raw); err != nil {
			return report, fmt.Errorf("import fit artifact %s -> %s: %w", art.oldHandle.ID, art.newHandle.ConnectionID, err)
		}
	}

	// Upload immutable dataset, manifest, and result payloads to target PayloadStore.
	var uploaded []PayloadRef
	rollbackPayloads := func() {
		for _, ref := range uploaded {
			_ = opts.TargetPayloads.Delete(ctx, ref)
		}
	}

	bundle := ImportedWorkspace{
		Project: Project{
			ID:      targetProject,
			Name:    srcProj.Name,
			Members: make(map[string]application.Role),
		},
	}
	for localUser, role := range srcProj.Members {
		mappedUser := opts.UserMap[localUser]
		if existing, ok := bundle.Project.Members[mappedUser]; !ok || roleRank(role) > roleRank(existing) {
			bundle.Project.Members[mappedUser] = role
		}
	}

	for _, tw := range srcTwins {
		tw.ProjectID = targetProject
		bundle.Twins = append(bundle.Twins, tw)
	}

	for _, ds := range hydratedDatasets {
		encoded, err := json.Marshal(ds.Tables)
		if err != nil {
			rollbackPayloads()
			return report, err
		}
		ref, err := opts.TargetPayloads.Put(ctx, targetProject, "dataset", ds.ID, encoded)
		if err != nil {
			rollbackPayloads()
			return report, err
		}
		uploaded = append(uploaded, ref)
		bundle.Datasets = append(bundle.Datasets, Dataset{
			ID:         ds.ID,
			ProjectID:  targetProject,
			Name:       ds.Name,
			TableNames: ds.TableNames,
			TablesRef:  &ref,
		})
	}

	for _, v := range hydratedVersions {
		v.ProjectID = targetProject
		if v.DatasetID == "" {
			v.DatasetID = v.Manifest.DatasetID
		}
		// Remap handle connection IDs inside manifest while preserving digests, cohorts, and seeds.
		initial := slices.Clone(v.Manifest.Initial)
		for i := range initial {
			initial[i].Handle.ConnectionID = opts.ConnectionMap[initial[i].Handle.ConnectionID]
		}
		v.Manifest.Initial = initial
		bootstrap := make([]execution.BootstrapFit, len(v.Manifest.Bootstrap))
		for i, rep := range v.Manifest.Bootstrap {
			fits := slices.Clone(rep.Fits)
			for j := range fits {
				fits[j].Handle.ConnectionID = opts.ConnectionMap[fits[j].Handle.ConnectionID]
			}
			bootstrap[i] = execution.BootstrapFit{Replicate: rep.Replicate, Fits: fits}
		}
		v.Manifest.Bootstrap = bootstrap

		encoded, err := json.Marshal(v.Manifest)
		if err != nil {
			rollbackPayloads()
			return report, err
		}
		ref, err := opts.TargetPayloads.Put(ctx, targetProject, "manifest", v.ID, encoded)
		if err != nil {
			rollbackPayloads()
			return report, err
		}
		uploaded = append(uploaded, ref)
		v.ManifestRef = &ref
		bundle.Versions = append(bundle.Versions, v)
	}

	for _, job := range hydratedJobs {
		job.ProjectID = targetProject
		job.UserID = opts.UserMap[job.UserID]
		if job.Sequence == 0 {
			maxSeq++
			job.Sequence = maxSeq
		}
		if job.Train != nil {
			tr := *job.Train
			tr.Mappings = slices.Clone(job.Train.Mappings)
			for i := range tr.Mappings {
				tr.Mappings[i].Connection = opts.ConnectionMap[tr.Mappings[i].Connection]
			}
			job.Train = &tr
		}
		if job.Result != nil {
			encoded, err := json.Marshal(job.Result)
			if err != nil {
				rollbackPayloads()
				return report, err
			}
			ref, err := opts.TargetPayloads.Put(ctx, targetProject, "result", job.ID, encoded)
			if err != nil {
				rollbackPayloads()
				return report, err
			}
			uploaded = append(uploaded, ref)
			job.ResultRef = &ref
			job.Result = nil
		}
		bundle.Jobs = append(bundle.Jobs, job)
	}
	bundle.MaxSequence = maxSeq

	if err := opts.TargetRepo.ImportRecordSet(ctx, bundle); err != nil {
		rollbackPayloads()
		return report, err
	}
	return report, nil
}

func finishPreflight(opts ImportOptions, report ImportReport) (ImportReport, error) {
	report.Ready = len(report.Issues) == 0
	if opts.DryRun || report.Ready {
		return report, nil
	}
	return report, invalidErr(strings.Join(report.Issues, "; "))
}

func roleRank(r application.Role) int {
	switch r {
	case application.RoleOwner:
		return 3
	case application.RoleCreator:
		return 2
	case application.RoleConsumer:
		return 1
	default:
		return 0
	}
}
