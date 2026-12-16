package runtime

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"time"
)

// ReadinessCheck validates one backing dependency within a bounded timeout.
type ReadinessCheck struct {
	Name  string
	Check func(context.Context) error
}

// ReadinessState coordinates process liveness (/healthz), dependency readiness
// (/readyz), and graceful termination draining.
type ReadinessState struct {
	mu       sync.RWMutex
	ready    bool
	draining bool
	timeout  time.Duration
	checks   []ReadinessCheck
}

// NewReadinessState constructs a ReadinessState with the given bounded check
// timeout (defaulting to 2s when <= 0) and dependency checks.
func NewReadinessState(timeout time.Duration, checks ...ReadinessCheck) *ReadinessState {
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	copied := make([]ReadinessCheck, len(checks))
	copy(copied, checks)
	return &ReadinessState{
		timeout: timeout,
		checks:  copied,
	}
}

// SetReady marks whether initialization has completed.
func (s *ReadinessState) SetReady(ready bool) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.ready = ready
	s.mu.Unlock()
}

// AddCheck appends a named readiness check.
func (s *ReadinessState) AddCheck(check ReadinessCheck) {
	if s == nil || check.Check == nil {
		return
	}
	s.mu.Lock()
	s.checks = append(s.checks, check)
	s.mu.Unlock()
}

// StartDrain marks the workload as draining so /readyz fails immediately while
// /healthz continues returning 200 until process exit.
func (s *ReadinessState) StartDrain() {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.draining = true
	s.mu.Unlock()
}

// IsDraining reports whether termination draining has started.
func (s *ReadinessState) IsDraining() bool {
	if s == nil {
		return false
	}
	s.mu.RLock()
	draining := s.draining
	s.mu.RUnlock()
	return draining
}

// Check evaluates current readiness and dependency checks within the bounded timeout.
func (s *ReadinessState) Check(ctx context.Context) (bool, map[string]string, string) {
	if s == nil {
		return true, nil, ""
	}
	s.mu.RLock()
	ready := s.ready
	draining := s.draining
	timeout := s.timeout
	checks := append([]ReadinessCheck(nil), s.checks...)
	s.mu.RUnlock()

	if draining {
		return false, nil, "draining"
	}
	if !ready {
		return false, nil, "starting"
	}
	details := make(map[string]string, len(checks))
	allOK := true
	firstReason := ""
	for _, item := range checks {
		if item.Check == nil {
			continue
		}
		checkCtx, cancel := context.WithTimeout(ctx, timeout)
		err := item.Check(checkCtx)
		cancel()
		name := item.Name
		if name == "" {
			name = "dependency"
		}
		if err != nil {
			allOK = false
			details[name] = err.Error()
			if firstReason == "" {
				firstReason = name + ": " + err.Error()
			}
		} else {
			details[name] = "ok"
		}
	}
	return allOK, details, firstReason
}

// HealthzHandler reports process liveness independently of transient external outages.
func (s *ReadinessState) HealthzHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		writeProbeJSON(w, http.StatusOK, map[string]any{
			"status":   "alive",
			"draining": s.IsDraining(),
		})
	})
}

// ReadyzHandler reports whether this process is ready to admit new traffic or work.
func (s *ReadinessState) ReadyzHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		ok, details, reason := s.Check(r.Context())
		if !ok {
			writeProbeJSON(w, http.StatusServiceUnavailable, map[string]any{
				"status":  "not_ready",
				"reason":  reason,
				"checks":  details,
			})
			return
		}
		writeProbeJSON(w, http.StatusOK, map[string]any{
			"status": "ready",
			"checks": details,
		})
	})
}

func writeProbeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
