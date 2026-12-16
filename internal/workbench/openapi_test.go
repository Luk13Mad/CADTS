package workbench_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Luk13Mad/cadts/internal/workbench"
)

func TestOpenAPIAndLLMsTxtEndpoints(t *testing.T) {
	api := workbench.API{}
	h := api.Handler()

	// Both /openapi.json and /llms.txt are readable without authentication.
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/openapi.json", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/openapi.json status = %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "application/json") {
		t.Fatalf("unexpected Content-Type for /openapi.json: %q", ct)
	}
	var spec struct {
		OpenAPI string         `json:"openapi"`
		Paths   map[string]any `json:"paths"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &spec); err != nil {
		t.Fatalf("invalid OpenAPI JSON: %v", err)
	}
	if spec.OpenAPI != "3.1.0" {
		t.Fatalf("openapi version = %q, want 3.1.0", spec.OpenAPI)
	}
	for _, wantPath := range []string{
		"/api/v1/catalog",
		"/api/v1/projects/{project}/compile",
		"/api/v1/projects/{project}/twins/{twin}/train",
		"/api/v1/projects/{project}/twins/{twin}/predict",
		"/api/v1/projects/{project}/jobs/{job}/reauthorize",
		"/healthz",
		"/readyz",
		"/llms.txt",
	} {
		if _, ok := spec.Paths[wantPath]; !ok {
			t.Fatalf("/openapi.json missing path %q", wantPath)
		}
	}

	llmsRec := httptest.NewRecorder()
	h.ServeHTTP(llmsRec, httptest.NewRequest(http.MethodGet, "/llms.txt", nil))
	if llmsRec.Code != http.StatusOK {
		t.Fatalf("/llms.txt status = %d", llmsRec.Code)
	}
	body := llmsRec.Body.String()
	for _, want := range []string{"/openapi.json", "/api/v1/catalog", "/healthz", "/readyz"} {
		if !strings.Contains(body, want) {
			t.Fatalf("/llms.txt missing %q", want)
		}
	}
}
