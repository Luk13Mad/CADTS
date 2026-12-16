package telemetry

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

var durationBuckets = []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60}

type histogram struct {
	buckets []uint64
	sum     float64
	count   uint64
}

func newHistogram() *histogram {
	return &histogram{buckets: make([]uint64, len(durationBuckets))}
}

func (h *histogram) observe(seconds float64) {
	if seconds < 0 {
		seconds = 0
	}
	for i, upper := range durationBuckets {
		if seconds <= upper {
			h.buckets[i]++
		}
	}
	h.sum += seconds
	h.count++
}

// Recorder emits structured JSON logs (never secrets or tokens), tracks
// bounded-label Prometheus metrics, and records security audit events.
type Recorder struct {
	service string
	logger  *slog.Logger

	mu                sync.Mutex
	activeWorkers     int64
	queueDepth        int64
	queueAgeSeconds   float64
	leaseRenewals     uint64
	jobsClaimed       map[string]uint64
	jobsCompleted     map[string]uint64
	jobsRetries       map[string]uint64
	jobsAuthWaits     map[string]uint64
	leaseTakeovers    map[string]uint64
	jobDurations      map[string]*histogram
	providerCalls     map[string]uint64
	providerDurations map[string]*histogram
	auditEvents       map[string]uint64
}

// NewRecorder builds a telemetry Recorder writing JSON structured logs to out.
// Passing io.Discard disables log output while keeping Prometheus metrics live.
func NewRecorder(out io.Writer, service string) *Recorder {
	if out == nil {
		out = io.Discard
	}
	if strings.TrimSpace(service) == "" {
		service = "cadts"
	}
	logger := slog.New(slog.NewJSONHandler(out, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	})).With("service", service)
	return &Recorder{
		service:           service,
		logger:            logger,
		jobsClaimed:       map[string]uint64{},
		jobsCompleted:     map[string]uint64{},
		jobsRetries:       map[string]uint64{},
		jobsAuthWaits:     map[string]uint64{},
		leaseTakeovers:    map[string]uint64{},
		jobDurations:      map[string]*histogram{},
		providerCalls:     map[string]uint64{},
		providerDurations: map[string]*histogram{},
		auditEvents:       map[string]uint64{},
	}
}

// Logger returns the underlying JSON slog.Logger.
func (r *Recorder) Logger() *slog.Logger {
	if r == nil {
		return nil
	}
	return r.logger
}

func sanitizeLabel(v string, fallback string) string {
	v = strings.TrimSpace(v)
	if v == "" {
		return fallback
	}
	return v
}

func (r *Recorder) RecordJobClaim(kind, projectID, jobID, attemptID string, takeover bool, queueAge time.Duration) {
	if r == nil {
		return
	}
	k := sanitizeLabel(kind, "unknown")
	r.mu.Lock()
	r.jobsClaimed[k]++
	if takeover {
		r.leaseTakeovers[k]++
	}
	if age := queueAge.Seconds(); age >= 0 {
		r.queueAgeSeconds = age
	}
	r.mu.Unlock()
	r.logger.Info("job claimed",
		slog.String("event", "job_claimed"),
		slog.String("project_id", projectID),
		slog.String("job_id", jobID),
		slog.String("attempt_id", attemptID),
		slog.String("kind", k),
		slog.Bool("takeover", takeover),
		slog.Float64("queue_age_seconds", queueAge.Seconds()),
	)
}

func (r *Recorder) AddActiveWorkers(delta int64) {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.activeWorkers += delta
	if r.activeWorkers < 0 {
		r.activeWorkers = 0
	}
	r.mu.Unlock()
}

func (r *Recorder) SetQueueStats(depth int, oldestAge time.Duration) {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.queueDepth = int64(depth)
	if oldestAge < 0 {
		oldestAge = 0
	}
	r.queueAgeSeconds = oldestAge.Seconds()
	r.mu.Unlock()
}

func (r *Recorder) RecordLeaseRenewal() {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.leaseRenewals++
	r.mu.Unlock()
}

func (r *Recorder) RecordRetry(kind, projectID, jobID, attemptID, provider, reason string) {
	if r == nil {
		return
	}
	k := sanitizeLabel(kind, "unknown")
	r.mu.Lock()
	r.jobsRetries[k]++
	r.mu.Unlock()
	r.logger.Warn("job retry scheduled",
		slog.String("event", "job_retry"),
		slog.String("project_id", projectID),
		slog.String("job_id", jobID),
		slog.String("attempt_id", attemptID),
		slog.String("kind", k),
		slog.String("provider", provider),
		slog.String("reason", reason),
	)
}

func (r *Recorder) RecordAuthWait(kind, projectID, jobID, attemptID, provider, reason string) {
	if r == nil {
		return
	}
	k := sanitizeLabel(kind, "unknown")
	r.mu.Lock()
	r.jobsAuthWaits[k]++
	r.mu.Unlock()
	r.logger.Warn("job awaiting authorization",
		slog.String("event", "job_auth_wait"),
		slog.String("project_id", projectID),
		slog.String("job_id", jobID),
		slog.String("attempt_id", attemptID),
		slog.String("kind", k),
		slog.String("provider", provider),
		slog.String("reason", reason),
	)
}

func (r *Recorder) RecordJobComplete(kind, projectID, jobID, attemptID, status string, duration time.Duration, errMsg string) {
	if r == nil {
		return
	}
	k := sanitizeLabel(kind, "unknown")
	s := sanitizeLabel(status, "unknown")
	key := k + "\x00" + s
	r.mu.Lock()
	r.jobsCompleted[key]++
	h := r.jobDurations[key]
	if h == nil {
		h = newHistogram()
		r.jobDurations[key] = h
	}
	h.observe(duration.Seconds())
	r.mu.Unlock()
	attrs := []any{
		slog.String("event", "job_completed"),
		slog.String("project_id", projectID),
		slog.String("job_id", jobID),
		slog.String("attempt_id", attemptID),
		slog.String("kind", k),
		slog.String("status", s),
		slog.Float64("duration_seconds", duration.Seconds()),
	}
	if errMsg != "" {
		attrs = append(attrs, slog.String("error", errMsg))
	}
	r.logger.Info("job finished", attrs...)
}

// RecordProviderCall tracks bounded-label provider RPC counts and latency plus
// structured logs correlated with job and attempt IDs when present on ctx.
func (r *Recorder) RecordProviderCall(ctx context.Context, provider, operation, outcome, jobID, attemptID string, duration time.Duration, err error) {
	if r == nil {
		return
	}
	prov := sanitizeLabel(provider, "unknown")
	op := sanitizeLabel(operation, "unknown")
	out := sanitizeLabel(outcome, "unknown")
	callKey := prov + "\x00" + op + "\x00" + out
	durKey := prov + "\x00" + op

	r.mu.Lock()
	r.providerCalls[callKey]++
	h := r.providerDurations[durKey]
	if h == nil {
		h = newHistogram()
		r.providerDurations[durKey] = h
	}
	h.observe(duration.Seconds())
	r.mu.Unlock()

	attrs := []any{
		slog.String("event", "provider_call"),
		slog.String("provider", prov),
		slog.String("operation", op),
		slog.String("outcome", out),
		slog.Float64("duration_seconds", duration.Seconds()),
	}
	if jobID != "" {
		attrs = append(attrs, slog.String("job_id", jobID))
	}
	if attemptID != "" {
		attrs = append(attrs, slog.String("attempt_id", attemptID))
	}
	if err != nil {
		attrs = append(attrs, slog.String("error", err.Error()))
		r.logger.WarnContext(ctx, "provider call failed", attrs...)
		return
	}
	r.logger.InfoContext(ctx, "provider call succeeded", attrs...)
}

// AuditEvent logs a security-relevant event and increments cadts_audit_events_total
// without recording tokens, credentials, or raw grants.
func (r *Recorder) AuditEvent(ctx context.Context, action, outcome, projectID, actorID, target, detail string) {
	if r == nil {
		return
	}
	act := sanitizeLabel(action, "unknown")
	out := sanitizeLabel(outcome, "unknown")
	key := act + "\x00" + out
	r.mu.Lock()
	r.auditEvents[key]++
	r.mu.Unlock()
	r.logger.InfoContext(ctx, "security audit event",
		slog.String("event", "audit"),
		slog.String("action", act),
		slog.String("outcome", out),
		slog.String("project_id", projectID),
		slog.String("actor_id", actorID),
		slog.String("target", target),
		slog.String("detail", detail),
	)
}

// MetricsHandler renders bounded-label Prometheus exposition text.
func (r *Recorder) MetricsHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodGet && req.Method != http.MethodHead {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = io.WriteString(w, r.RenderPrometheus())
	})
}

// RenderPrometheus formats all tracked metrics in Prometheus 0.0.4 text format.
func (r *Recorder) RenderPrometheus() string {
	if r == nil {
		return ""
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	var b strings.Builder
	writeGauge(&b, "cadts_active_workers", "Active running worker job goroutines.", float64(r.activeWorkers))
	writeGauge(&b, "cadts_jobs_queue_depth", "Queued jobs waiting for worker claim.", float64(r.queueDepth))
	writeGauge(&b, "cadts_jobs_queue_age_seconds", "Age in seconds of the most recently claimed or oldest queued job.", r.queueAgeSeconds)

	b.WriteString("# HELP cadts_lease_renewals_total Successful worker job lease renewals.\n")
	b.WriteString("# TYPE cadts_lease_renewals_total counter\n")
	fmt.Fprintf(&b, "cadts_lease_renewals_total %d\n", r.leaseRenewals)

	writeCounterMap(&b, "cadts_jobs_claimed_total", "Jobs claimed by workers.", []string{"kind"}, r.jobsClaimed)
	writeCounterMap(&b, "cadts_jobs_retries_total", "Retryable worker job failures.", []string{"kind"}, r.jobsRetries)
	writeCounterMap(&b, "cadts_jobs_auth_waits_total", "Jobs transitioned to awaiting_authorization.", []string{"kind"}, r.jobsAuthWaits)
	writeCounterMap(&b, "cadts_lease_takeovers_total", "Jobs reclaimed from expired worker leases.", []string{"kind"}, r.leaseTakeovers)
	writeCounterMap(&b, "cadts_jobs_completed_total", "Jobs completed by kind and terminal status.", []string{"kind", "status"}, r.jobsCompleted)
	writeCounterMap(&b, "cadts_provider_calls_total", "Remote provider HTTP calls by provider, operation, and outcome.", []string{"provider", "operation", "outcome"}, r.providerCalls)
	writeCounterMap(&b, "cadts_audit_events_total", "Security audit events by action and outcome.", []string{"action", "outcome"}, r.auditEvents)

	writeHistogramMap(&b, "cadts_job_duration_seconds", "End-to-end job runtime in seconds.", []string{"kind", "status"}, r.jobDurations)
	writeHistogramMap(&b, "cadts_provider_duration_seconds", "Remote provider RPC latency in seconds.", []string{"provider", "operation"}, r.providerDurations)
	return b.String()
}

func writeGauge(b *strings.Builder, name, help string, val float64) {
	fmt.Fprintf(b, "# HELP %s %s\n# TYPE %s gauge\n%s %s\n", name, help, name, name, strconv.FormatFloat(val, 'g', -1, 64))
}

func writeCounterMap(b *strings.Builder, name, help string, labels []string, values map[string]uint64) {
	fmt.Fprintf(b, "# HELP %s %s\n# TYPE %s counter\n", name, help, name)
	keys := make([]string, 0, len(values))
	for k := range values {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		fmt.Fprintf(b, "%s{%s} %d\n", name, formatLabels(labels, k), values[k])
	}
}

func writeHistogramMap(b *strings.Builder, name, help string, labels []string, values map[string]*histogram) {
	fmt.Fprintf(b, "# HELP %s %s\n# TYPE %s histogram\n", name, help, name)
	keys := make([]string, 0, len(values))
	for k := range values {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		h := values[k]
		prefix := formatLabels(labels, k)
		for i, upper := range durationBuckets {
			fmt.Fprintf(b, "%s_bucket{%s,le=\"%s\"} %d\n", name, prefix, strconv.FormatFloat(upper, 'g', -1, 64), h.buckets[i])
		}
		fmt.Fprintf(b, "%s_bucket{%s,le=\"+Inf\"} %d\n", name, prefix, h.count)
		fmt.Fprintf(b, "%s_sum{%s} %s\n", name, prefix, strconv.FormatFloat(h.sum, 'g', -1, 64))
		fmt.Fprintf(b, "%s_count{%s} %d\n", name, prefix, h.count)
	}
}

func formatLabels(names []string, joined string) string {
	parts := strings.Split(joined, "\x00")
	pairs := make([]string, len(names))
	for i, label := range names {
		val := ""
		if i < len(parts) {
			val = parts[i]
		}
		pairs[i] = fmt.Sprintf("%s=%q", label, val)
	}
	return strings.Join(pairs, ",")
}
