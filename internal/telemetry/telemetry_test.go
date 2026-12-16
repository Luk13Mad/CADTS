package telemetry

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestRecorderStructuredLogsAuditAndBoundedMetrics(t *testing.T) {
	var logs bytes.Buffer
	rec := NewRecorder(&logs, "cadts-test")

	rec.SetQueueStats(4, 1500*time.Millisecond)
	rec.RecordJobClaim("train", "proj-1", "job-secret-id", "attempt-1", true, 1200*time.Millisecond)
	rec.AddActiveWorkers(1)
	rec.RecordLeaseRenewal()
	rec.RecordProviderCall(context.Background(), "ref", "fit", "ok", "job-secret-id", "attempt-1", 45*time.Millisecond, nil)
	rec.RecordRetry("train", "proj-1", "job-secret-id", "attempt-1", "ref", "503 unavailable")
	rec.RecordAuthWait("predict", "proj-1", "job-2", "attempt-2", "ref", "reconsent_required")
	rec.RecordJobComplete("train", "proj-1", "job-secret-id", "attempt-1", "succeeded", 2*time.Second, "")
	rec.AddActiveWorkers(-1)
	rec.RecordProviderCall(context.Background(), "ref", "fit", "denied", "job-2", "attempt-2", 12*time.Millisecond, errors.New("forbidden"))
	rec.AuditEvent(context.Background(), "member_set", "allowed", "proj-1", "alice", "bob", "role=Creator")

	httpRec := httptest.NewRecorder()
	rec.MetricsHandler().ServeHTTP(httpRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if httpRec.Code != http.StatusOK {
		t.Fatalf("/metrics status = %d", httpRec.Code)
	}
	metrics := httpRec.Body.String()
	for _, want := range []string{
		`cadts_jobs_claimed_total{kind="train"} 1`,
		`cadts_jobs_completed_total{kind="train",status="succeeded"} 1`,
		`cadts_jobs_retries_total{kind="train"} 1`,
		`cadts_jobs_auth_waits_total{kind="predict"} 1`,
		`cadts_lease_renewals_total 1`,
		`cadts_lease_takeovers_total{kind="train"} 1`,
		`cadts_provider_calls_total{provider="ref",operation="fit",outcome="ok"} 1`,
		`cadts_provider_calls_total{provider="ref",operation="fit",outcome="denied"} 1`,
		`cadts_audit_events_total{action="member_set",outcome="allowed"} 1`,
		`cadts_active_workers 0`,
		`cadts_jobs_queue_depth 4`,
	} {
		if !strings.Contains(metrics, want) {
			t.Fatalf("metrics missing %q in:\n%s", want, metrics)
		}
	}
	// Ensure high-cardinality identifiers are never emitted as metrics labels.
	for _, forbidden := range []string{"job-secret-id", "proj-1", "alice", "attempt-1"} {
		if strings.Contains(metrics, forbidden) {
			t.Fatalf("high-cardinality value %q leaked into Prometheus metrics:\n%s", forbidden, metrics)
		}
	}

	// Verify structured JSON log lines parse cleanly and include job/attempt correlation.
	lines := strings.Split(strings.TrimSpace(logs.String()), "\n")
	if len(lines) < 5 {
		t.Fatalf("expected structured JSON logs, got %d lines", len(lines))
	}
	var first map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &first); err != nil {
		t.Fatalf("invalid JSON log line: %v (%s)", err, lines[0])
	}
	if first["service"] != "cadts-test" || first["job_id"] != "job-secret-id" || first["attempt_id"] != "attempt-1" {
		t.Fatalf("unexpected log correlation fields: %#v", first)
	}
}
