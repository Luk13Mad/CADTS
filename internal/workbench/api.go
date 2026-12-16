package workbench

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/Luk13Mad/cadts/internal/application"
	"github.com/Luk13Mad/cadts/internal/execution"
	"github.com/Luk13Mad/cadts/internal/process"
	"github.com/Luk13Mad/cadts/internal/telemetry"
)

type API struct {
	Repo                 APIRepository
	Catalog              process.CatalogSnapshot
	Connections          map[string]bool
	CanonicalConnections map[string]string
	ProviderNamespaces   map[string]string
	AuthorizedRecipes    map[string][]string
	Identify             func(*http.Request) (string, error)
	Engine               execution.Engine
	Origin               OriginPolicy
	Telemetry            *telemetry.Recorder
}

func resolveEngine(e execution.Engine) execution.Engine {
	if e != nil {
		return e
	}
	return execution.DefaultEngine()
}

type apiError struct {
	code    int
	message string
}

func (e apiError) Error() string   { return e.message }
func invalid(message string) error { return apiError{http.StatusBadRequest, message} }

func (a API) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /openapi.json", serveOpenAPI)
	mux.HandleFunc("GET /llms.txt", serveLLMsTxt)
	mux.HandleFunc("GET /api/v1/session", a.withUser(a.session))
	mux.HandleFunc("GET /api/v1/catalog", a.withUser(a.catalog))
	mux.HandleFunc("POST /api/v1/projects", a.withUser(a.createProject))
	mux.HandleFunc("GET /api/v1/projects/{project}", a.withUser(a.project))
	mux.HandleFunc("GET /api/v1/projects/{project}/members", a.withUser(a.listMembers))
	mux.HandleFunc("PUT /api/v1/projects/{project}/members/{member}", a.withUser(a.setMember))
	mux.HandleFunc("POST /api/v1/projects/{project}/compile", a.withUser(a.compile))
	mux.HandleFunc("POST /api/v1/projects/{project}/twins", a.withUser(a.saveTwin))
	mux.HandleFunc("PUT /api/v1/projects/{project}/twins/{twin}", a.withUser(a.saveTwin))
	mux.HandleFunc("DELETE /api/v1/projects/{project}/twins/{twin}", a.withUser(a.deleteTwin))
	mux.HandleFunc("POST /api/v1/projects/{project}/datasets", a.withUser(a.saveDataset))
	mux.HandleFunc("GET /api/v1/projects/{project}/datasets/{dataset}", a.withUser(a.dataset))
	mux.HandleFunc("DELETE /api/v1/projects/{project}/datasets/{dataset}", a.withUser(a.deleteDataset))
	mux.HandleFunc("POST /api/v1/projects/{project}/twins/{twin}/train", a.withUser(a.queueTrain))
	mux.HandleFunc("POST /api/v1/projects/{project}/twins/{twin}/training-preview", a.withUser(a.previewTraining))
	mux.HandleFunc("POST /api/v1/projects/{project}/twins/{twin}/predict", a.withUser(a.queuePrediction))
	mux.HandleFunc("GET /api/v1/projects/{project}/jobs/{job}", a.withUser(a.job))
	mux.HandleFunc("POST /api/v1/projects/{project}/jobs/{job}/cancel", a.withUser(a.updateJob))
	mux.HandleFunc("POST /api/v1/projects/{project}/jobs/{job}/reauthorize", a.withUser(a.updateJob))
	mux.HandleFunc("POST /api/v1/projects/{project}/jobs/{job}/retry", a.withUser(a.updateJob))
	return mux
}

type endpointAction func(http.ResponseWriter, *http.Request, string) error

func (a API) withUser(action endpointAction) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if !a.Origin.Allows(r) {
			writeError(w, application.ErrForbidden)
			return
		}
		if a.Identify == nil {
			writeError(w, apiError{http.StatusUnauthorized, "authentication required"})
			return
		}
		user, err := a.Identify(r)
		if err != nil || user == "" {
			writeError(w, apiError{http.StatusUnauthorized, "authentication required"})
			return
		}
		if a.Repo == nil {
			writeError(w, errors.New("workbench repository is not configured"))
			return
		}
		if err := action(w, r, user); err != nil {
			writeError(w, err)
		}
	}
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func writeError(w http.ResponseWriter, err error) {
	var status apiError
	switch {
	case errors.As(err, &status):
		writeJSON(w, status.code, map[string]string{"error": status.message})
	case errors.Is(err, application.ErrForbidden):
		writeJSON(w, http.StatusForbidden, map[string]string{"error": "project action forbidden"})
	case errors.Is(err, ErrNotFound):
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "resource not found"})
	case errors.Is(err, ErrConflict):
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
	case errors.Is(err, ErrInvalid):
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
	case errors.Is(err, execution.ErrEngineUnavailable):
		writeJSON(w, http.StatusNotImplemented, map[string]string{"error": err.Error()})
	default:
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "could not access workbench store"})
	}
}

func decode(w http.ResponseWriter, r *http.Request, target any) error {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<20))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return invalid(err.Error())
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return invalid("unexpected data after request")
	}
	return nil
}

func (a API) session(w http.ResponseWriter, r *http.Request, user string) error {
	projects, err := a.Repo.ListProjects(r.Context(), user)
	if err != nil {
		return err
	}
	if projects == nil {
		projects = []SessionProject{}
	}
	slices.SortFunc(projects, func(a, b SessionProject) int { return cmp.Compare(a.ID, b.ID) })
	connections := make([]string, 0, len(a.Connections))
	for id, enabled := range a.Connections {
		if enabled {
			connections = append(connections, id)
		}
	}
	slices.Sort(connections)
	writeJSON(w, http.StatusOK, struct {
		User        string           `json:"User"`
		Projects    []SessionProject `json:"Projects"`
		Connections []string         `json:"Connections"`
	}{user, projects, connections})
	return nil
}

func (a API) catalog(w http.ResponseWriter, _ *http.Request, _ string) error {
	snapshot := a.Catalog
	if snapshot.Models == nil {
		snapshot.Models = map[string]process.Descriptor{}
	}
	if snapshot.Operations == nil {
		snapshot.Operations = map[string]process.Descriptor{}
	}
	writeJSON(w, http.StatusOK, snapshot)
	return nil
}

func parseLimitParam(raw string) (int, error) {
	if raw == "" {
		return 0, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		return 0, invalid("invalid page limit")
	}
	if n <= 0 || n > MaxPageLimit {
		return 0, invalid("page limit out of range")
	}
	return n, nil
}

func (a API) createProject(w http.ResponseWriter, r *http.Request, user string) error {
	var input struct {
		Name string `json:"Name"`
	}
	if err := decode(w, r, &input); err != nil {
		return err
	}
	created, err := a.Repo.CreateProject(r.Context(), user, input.Name)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusCreated, created)
	return nil
}

func (a API) listMembers(w http.ResponseWriter, r *http.Request, user string) error {
	members, err := a.Repo.ListMembers(r.Context(), r.PathValue("project"), user)
	if err != nil {
		return err
	}
	if members == nil {
		members = []ProjectMember{}
	}
	writeJSON(w, http.StatusOK, members)
	return nil
}

func (a API) project(w http.ResponseWriter, r *http.Request, user string) error {
	q := r.URL.Query()
	jobsLimit, err := parseLimitParam(q.Get("jobsLimit"))
	if err != nil {
		return err
	}
	versionsLimit, err := parseLimitParam(q.Get("versionsLimit"))
	if err != nil {
		return err
	}
	view, err := a.Repo.ProjectView(r.Context(), r.PathValue("project"), user, ProjectQuery{
		JobsLimit:      jobsLimit,
		JobsCursor:     q.Get("jobsCursor"),
		VersionsLimit:  versionsLimit,
		VersionsCursor: q.Get("versionsCursor"),
	})
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, view)
	return nil
}

func (a API) compile(w http.ResponseWriter, r *http.Request, user string) error {
	var spec process.DAGSpec
	if err := decode(w, r, &spec); err != nil {
		return err
	}
	id := r.PathValue("project")
	membership, err := a.Repo.Membership(r.Context(), id, user)
	if err != nil {
		return err
	}
	plan, err := application.CompileTwin(user, membership,
		application.TwinDefinition{ProjectID: id, Spec: spec}, a.Catalog)
	if errors.Is(err, application.ErrForbidden) {
		return err
	}
	if err != nil {
		return invalid(err.Error())
	}
	writeJSON(w, http.StatusOK, plan)
	return nil
}

func (a API) saveTwin(w http.ResponseWriter, r *http.Request, user string) error {
	var input struct {
		Name     string          `json:"Name"`
		Spec     process.DAGSpec `json:"Spec"`
		Revision int             `json:"Revision"`
	}
	if err := decode(w, r, &input); err != nil {
		return err
	}
	twin, err := a.Repo.SaveTwin(r.Context(), r.PathValue("project"), user, r.PathValue("twin"), input.Name, input.Spec, input.Revision)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, twin)
	return nil
}

func (a API) deleteTwin(w http.ResponseWriter, r *http.Request, user string) error {
	if err := a.Repo.DeleteTwin(r.Context(), r.PathValue("project"), user, r.PathValue("twin")); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (a API) saveDataset(w http.ResponseWriter, r *http.Request, user string) error {
	var input Dataset
	if err := decode(w, r, &input); err != nil {
		return err
	}
	saved, err := a.Repo.SaveDataset(r.Context(), r.PathValue("project"), user, input)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusCreated, saved)
	return nil
}

func (a API) dataset(w http.ResponseWriter, r *http.Request, user string) error {
	found, err := a.Repo.GetDataset(r.Context(), r.PathValue("project"), user, r.PathValue("dataset"))
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, found)
	return nil
}

func (a API) deleteDataset(w http.ResponseWriter, r *http.Request, user string) error {
	if err := a.Repo.DeleteDataset(r.Context(), r.PathValue("project"), user, r.PathValue("dataset")); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func submissionOptions(r *http.Request, digestPayload any) (SubmissionOptions, error) {
	key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if key == "" {
		return SubmissionOptions{}, nil
	}
	if len(key) > 256 {
		return SubmissionOptions{}, invalid("Idempotency-Key exceeds 256 characters")
	}
	encoded, err := json.Marshal(digestPayload)
	if err != nil {
		return SubmissionOptions{}, err
	}
	sum := sha256.Sum256(encoded)
	return SubmissionOptions{
		IdempotencyKey: key,
		RequestDigest:  hex.EncodeToString(sum[:]),
	}, nil
}

func (a API) queueTrain(w http.ResponseWriter, r *http.Request, user string) error {
	var input TrainInput
	if err := decode(w, r, &input); err != nil {
		return err
	}
	project := r.PathValue("project")
	twinID := r.PathValue("twin")
	twin, dataset, err := a.Repo.GetTrainingInputs(r.Context(), project, user, twinID, input.DatasetID)
	if err != nil {
		return err
	}
	plan, _, err := a.checkTraining(r, dataset, twin, &input)
	if err != nil {
		return err
	}
	opts, err := submissionOptions(r, struct {
		Kind       string
		TwinID     string
		PlanDigest string
		Input      TrainInput
	}{"train", twin.ID, plan.Digest, input})
	if err != nil {
		return err
	}
	view, err := a.Repo.CreateTrainJob(r.Context(), project, user, twin.ID, plan, input, opts)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusAccepted, view)
	return nil
}

func (a API) previewTraining(w http.ResponseWriter, r *http.Request, user string) error {
	var input TrainInput
	if err := decode(w, r, &input); err != nil {
		return err
	}
	twin, dataset, err := a.Repo.GetTrainingInputs(r.Context(), r.PathValue("project"), user, r.PathValue("twin"), input.DatasetID)
	if err != nil {
		return err
	}
	_, alignment, err := a.checkTraining(r, dataset, twin, &input)
	if err != nil {
		return err
	}
	if alignment == nil {
		alignment = []execution.EdgeAlignment{}
	}
	writeJSON(w, http.StatusOK, alignment)
	return nil
}

func (a API) checkTraining(r *http.Request, dataset Dataset, twin Twin, input *TrainInput) (process.CompiledPlan, []execution.EdgeAlignment, error) {
	if dataset.ProjectID != twin.ProjectID {
		return process.CompiledPlan{}, nil, ErrNotFound
	}
	if input.Replicates < 0 || input.Replicates > 10000 {
		return process.CompiledPlan{}, nil, invalid("replicate count must be between 0 and 10000")
	}
	plan, err := process.Compile(twin.Spec, a.Catalog)
	if err != nil {
		return process.CompiledPlan{}, nil, invalid(err.Error())
	}
	if err := a.resolveAndCheckConnections(input, twin); err != nil {
		return process.CompiledPlan{}, nil, err
	}
	request := trainingRequest("", dataset, *input)
	if len(request.Bindings) != len(input.Mappings) {
		return process.CompiledPlan{}, nil, invalid("duplicate model mapping")
	}
	for _, connection := range request.Connections {
		if !a.Connections[connection] {
			return process.CompiledPlan{}, nil, invalid("unknown provider connection")
		}
	}
	alignment, err := resolveEngine(a.Engine).ReviewTraining(r.Context(), plan, request, execution.DefaultOperations())
	if errors.Is(err, execution.ErrEngineUnavailable) {
		return process.CompiledPlan{}, nil, apiError{http.StatusNotImplemented, err.Error()}
	}
	if err != nil {
		return process.CompiledPlan{}, nil, invalid(err.Error())
	}
	return plan, alignment, nil
}

func (a API) resolveAndCheckConnections(input *TrainInput, twin Twin) error {
	modelRefs := make(map[string]string)
	for _, st := range twin.Spec.Stages {
		for _, m := range st.Models {
			modelRefs[st.ID+"\x00"+m.ID] = m.ModelRef
		}
	}
	for i := range input.Mappings {
		conn := input.Mappings[i].Connection
		if canonical, ok := a.CanonicalConnections[conn]; ok && canonical != "" {
			conn = canonical
			input.Mappings[i].Connection = canonical
		}
		if len(a.AuthorizedRecipes) > 0 {
			if allowed := a.AuthorizedRecipes[conn]; len(allowed) > 0 {
				ref := modelRefs[input.Mappings[i].Binding.Stage+"\x00"+input.Mappings[i].Binding.Model]
				if !slices.Contains(allowed, ref) {
					return invalid("recipe is not authorized on connection " + conn)
				}
			}
		}
	}
	return nil
}

func verifyManifestNamespaces(manifest execution.Manifest, active map[string]string) error {
	if len(active) == 0 || len(manifest.Namespaces) == 0 {
		return nil
	}
	for conn, pinned := range manifest.Namespaces {
		if current, ok := active[conn]; ok && current != "" && current != pinned {
			return conflictErr("trained fit namespace no longer matches configured provider connection")
		}
	}
	return nil
}

func (a API) queuePrediction(w http.ResponseWriter, r *http.Request, user string) error {
	var input PredictInput
	if err := decode(w, r, &input); err != nil {
		return err
	}
	project := r.PathValue("project")
	twinID := r.PathValue("twin")
	twin, version, err := a.Repo.GetPredictionInputs(r.Context(), project, user, twinID, input.VersionID)
	if err != nil {
		return err
	}
	if len(input.Targets) == 0 || math.IsNaN(input.Level) || input.Level < 0 || input.Level >= 1 ||
		(input.Level > 0 && version.Manifest.ReplicateCount < 2) {
		return invalid("prediction needs output targets and a valid interval level for this version")
	}
	if err := verifyManifestNamespaces(version.Manifest, a.ProviderNamespaces); err != nil {
		return err
	}
	if err := version.Manifest.ValidatePrediction(input.Inputs, input.Targets); err != nil {
		return invalid(err.Error())
	}
	opts, err := submissionOptions(r, struct {
		Kind   string
		TwinID string
		Input  PredictInput
	}{"predict", twin.ID, input})
	if err != nil {
		return err
	}
	view, err := a.Repo.CreatePredictJob(r.Context(), project, user, twin.ID, version, input, opts)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusAccepted, view)
	return nil
}

func (a API) job(w http.ResponseWriter, r *http.Request, user string) error {
	view, err := a.Repo.GetJob(r.Context(), r.PathValue("project"), user, r.PathValue("job"))
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, view)
	return nil
}

func (a API) updateJob(w http.ResponseWriter, r *http.Request, user string) error {
	project := r.PathValue("project")
	id := r.PathValue("job")
	var view JobView
	var err error
	switch r.Pattern {
	case "POST /api/v1/projects/{project}/jobs/{job}/cancel":
		view, err = a.Repo.CancelJob(r.Context(), project, user, id)
	case "POST /api/v1/projects/{project}/jobs/{job}/reauthorize":
		view, err = a.Repo.ReauthorizeJob(r.Context(), project, user, id)
		if err == nil {
			a.Telemetry.AuditEvent(r.Context(), "job_reauthorize", "allowed", project, user, id, "job requeued")
		} else {
			a.Telemetry.AuditEvent(r.Context(), "job_reauthorize", "denied", project, user, id, err.Error())
		}
	case "POST /api/v1/projects/{project}/jobs/{job}/retry":
		view, err = a.Repo.RetryJob(r.Context(), project, user, id)
	}
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, view)
	return nil
}

func (a API) setMember(w http.ResponseWriter, r *http.Request, user string) error {
	var input struct {
		Role application.Role `json:"Role"`
	}
	if err := decode(w, r, &input); err != nil {
		return err
	}
	project := r.PathValue("project")
	target := r.PathValue("member")
	if err := a.Repo.SetMember(r.Context(), project, user, target, input.Role); err != nil {
		a.Telemetry.AuditEvent(r.Context(), "member_set", "denied", project, user, target, err.Error())
		return err
	}
	a.Telemetry.AuditEvent(r.Context(), "member_set", "allowed", project, user, target, "role="+string(input.Role))
	w.WriteHeader(http.StatusNoContent)
	return nil
}
