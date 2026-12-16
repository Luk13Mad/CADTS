package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestReadinessLifecycleAndTimeout(t *testing.T) {
	var depOK atomic.Bool
	depOK.Store(true)
	var slow atomic.Bool

	state := NewReadinessState(40*time.Millisecond, ReadinessCheck{
		Name: "postgres",
		Check: func(ctx context.Context) error {
			if slow.Load() {
				<-ctx.Done()
				return ctx.Err()
			}
			if !depOK.Load() {
				return errors.New("connection refused")
			}
			return nil
		},
	})

	checkReady := func(wantStatus int) map[string]any {
		t.Helper()
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
		state.ReadyzHandler().ServeHTTP(rec, req)
		if rec.Code != wantStatus {
			t.Fatalf("/readyz status = %d, want %d body=%s", rec.Code, wantStatus, rec.Body.String())
		}
		var out map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("decode readyz: %v", err)
		}
		return out
	}
	checkHealth := func() {
		t.Helper()
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
		state.HealthzHandler().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("/healthz status = %d, want 200", rec.Code)
		}
	}

	// Startup: not ready yet, /healthz still 200.
	checkHealth()
	if got := checkReady(http.StatusServiceUnavailable); got["reason"] != "starting" {
		t.Fatalf("expected starting reason, got %v", got)
	}

	// Ready once initialized.
	state.SetReady(true)
	checkReady(http.StatusOK)

	// Outage fails /readyz while keeping /healthz healthy.
	depOK.Store(false)
	checkHealth()
	checkReady(http.StatusServiceUnavailable)

	// Slow check honors bounded timeout.
	depOK.Store(true)
	slow.Store(true)
	start := time.Now()
	checkReady(http.StatusServiceUnavailable)
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("readiness timeout took too long: %v", elapsed)
	}

	// Recovery restores /readyz.
	slow.Store(false)
	checkReady(http.StatusOK)

	// Draining flips /readyz to 503 immediately while /healthz remains 200.
	state.StartDrain()
	if !state.IsDraining() {
		t.Fatal("expected IsDraining() = true")
	}
	checkHealth()
	if got := checkReady(http.StatusServiceUnavailable); got["reason"] != "draining" {
		t.Fatalf("expected draining reason, got %v", got)
	}
}
