package remote

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/Luk13Mad/cadts/internal/data"
	"github.com/Luk13Mad/cadts/internal/model"
	"github.com/Luk13Mad/cadts/internal/telemetry"
)

var ErrReauthorization = errors.New("provider authorization is required")

// ProviderError describes a failed provider HTTP RPC and whether retrying it is safe.
type ProviderError struct {
	Operation  string
	StatusCode int
	Message    string
	Retryable  bool
	RetryAfter time.Duration
	Err        error
}

func (e *ProviderError) Error() string {
	if e.StatusCode == 0 {
		if e.Err != nil {
			return fmt.Sprintf("provider %s: %v", e.Operation, e.Err)
		}
		return fmt.Sprintf("provider %s: %s", e.Operation, e.Message)
	}
	if e.Message != "" {
		return fmt.Sprintf("provider %s returned HTTP %d: %s", e.Operation, e.StatusCode, e.Message)
	}
	return fmt.Sprintf("provider %s returned HTTP %d", e.Operation, e.StatusCode)
}

func (e *ProviderError) Unwrap() error { return e.Err }

// IsRetryable reports whether err is a transient provider failure safe to retry.
func IsRetryable(err error) bool {
	var pe *ProviderError
	return errors.As(err, &pe) && pe.Retryable
}

type Connection struct {
	Endpoint string
	Audience string
	Scopes   map[string]string
	// AllowLoopbackHTTP enables only the local reference provider.
	AllowLoopbackHTTP bool
}

type Credentials interface {
	Token(context.Context, model.Caller, string, Connection, string) (string, error)
}

type CredentialFunc func(context.Context, model.Caller, string, Connection, string) (string, error)

func (f CredentialFunc) Token(ctx context.Context, c model.Caller, id string, conn Connection, scope string) (string, error) {
	return f(ctx, c, id, conn, scope)
}

type jobCorrelationKey struct{}

type jobCorrelation struct {
	jobID     string
	attemptID string
}

// WithJobCorrelation attaches job and attempt identifiers to ctx for provider
// telemetry and request correlation headers (never sensitive credentials).
func WithJobCorrelation(ctx context.Context, jobID, attemptID string) context.Context {
	return context.WithValue(ctx, jobCorrelationKey{}, jobCorrelation{jobID: jobID, attemptID: attemptID})
}

func jobCorrelationFromContext(ctx context.Context) (string, string) {
	if v, ok := ctx.Value(jobCorrelationKey{}).(jobCorrelation); ok {
		return v.jobID, v.attemptID
	}
	return "", ""
}

type Transport struct {
	Connections map[string]Connection
	Credentials Credentials
	Client      *http.Client
	Telemetry   *telemetry.Recorder
}

type fitRequest struct {
	Caller model.Caller     `json:"Caller"`
	Fit    model.FitRequest `json:"Fit"`
}

type meanRequest struct {
	Caller model.Caller    `json:"Caller"`
	Handle model.FitHandle `json:"Handle"`
	Inputs data.Batch      `json:"Inputs"`
}

type sampleRequest struct {
	Caller model.Caller    `json:"Caller"`
	Handle model.FitHandle `json:"Handle"`
	Inputs data.Batch      `json:"Inputs"`
	Seed   uint64          `json:"Seed"`
}

type scaleRequest struct {
	Caller model.Caller    `json:"Caller"`
	Handle model.FitHandle `json:"Handle"`
}

func (t Transport) Fit(ctx context.Context, c model.Caller, req model.FitRequest) (result model.FitHandle, err error) {
	err = t.send(ctx, c, req.Recipe.ConnectionID, "fit", fitRequest{Caller: c, Fit: req}, &result)
	return
}

func (t Transport) Mean(ctx context.Context, c model.Caller, h model.FitHandle, x data.Batch) (result data.Batch, err error) {
	err = t.send(ctx, c, h.ConnectionID, "mean", meanRequest{Caller: c, Handle: h, Inputs: x}, &result)
	return
}

func (t Transport) SampleObserved(ctx context.Context, c model.Caller, h model.FitHandle, x data.Batch, seed uint64) (result data.Batch, err error) {
	err = t.send(ctx, c, h.ConnectionID, "sample", sampleRequest{Caller: c, Handle: h, Inputs: x, Seed: seed}, &result)
	return
}

func (t Transport) ResidualScales(ctx context.Context, c model.Caller, h model.FitHandle) (result map[string]float64, err error) {
	err = t.send(ctx, c, h.ConnectionID, "scale", scaleRequest{Caller: c, Handle: h}, &result)
	return
}

func (t Transport) send(ctx context.Context, caller model.Caller, id, operation string, payload, result any) (err error) {
	started := time.Now()
	jobID, attemptID := jobCorrelationFromContext(ctx)
	defer func() {
		if t.Telemetry != nil {
			t.Telemetry.RecordProviderCall(ctx, id, operation, classifyProviderOutcome(err), jobID, attemptID, time.Since(started), err)
		}
	}()
	connection, ok := t.Connections[id]
	if !ok || t.Credentials == nil {
		return fmt.Errorf("unknown or unconfigured provider connection %q", id)
	}
	target, err := endpoint(connection.Endpoint, connection.AllowLoopbackHTTP)
	if err != nil {
		return err
	}
	scope := connection.Scopes[operation]
	if scope == "" || connection.Audience == "" {
		return fmt.Errorf("provider connection %q has no audience or scope for operation %q", id, operation)
	}
	token, err := t.Credentials.Token(ctx, caller, id, connection, scope)
	if err != nil {
		return err
	}
	if token == "" {
		return ErrReauthorization
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	target.Path = strings.TrimRight(target.Path, "/") + "/v1/" + operation
	request, err := http.NewRequestWithContext(ctx, "POST", target.String(), bytes.NewReader(encoded))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Authorization", "Bearer "+token)
	if jobID != "" {
		request.Header.Set("X-CADTS-Job-ID", jobID)
	}
	if attemptID != "" {
		request.Header.Set("X-CADTS-Attempt-ID", attemptID)
	}
	response, err := noRedirectClient(t.Client).Do(request)
	if err != nil {
		return &ProviderError{
			Operation: operation,
			Retryable: ctx.Err() == nil,
			Err:       err,
		}
	}
	defer response.Body.Close()
	if response.StatusCode == http.StatusOK {
		return json.NewDecoder(io.LimitReader(response.Body, 32<<20)).Decode(result)
	}
	if response.StatusCode == http.StatusUnauthorized {
		return ErrReauthorization
	}
	raw, _ := io.ReadAll(io.LimitReader(response.Body, 4096))
	var body struct {
		Error string `json:"error"`
	}
	message := strings.TrimSpace(string(raw))
	if json.Unmarshal(raw, &body) == nil && body.Error != "" {
		message = body.Error
	}
	pe := &ProviderError{
		Operation:  operation,
		StatusCode: response.StatusCode,
		Message:    message,
	}
	switch response.StatusCode {
	case http.StatusForbidden:
		if pe.Message == "" {
			pe.Message = "access denied"
		}
	case http.StatusNotFound:
		pe.Err = model.ErrNotFound
	case http.StatusConflict:
		pe.Err = model.ErrConflict
	case http.StatusBadRequest, http.StatusUnprocessableEntity:
		pe.Err = model.ErrInvalidInput
	case http.StatusRequestTimeout, http.StatusTooManyRequests:
		pe.Retryable = true
		pe.RetryAfter = parseRetryAfter(response.Header.Get("Retry-After"))
	default:
		if response.StatusCode >= http.StatusInternalServerError {
			pe.Retryable = true
			pe.RetryAfter = parseRetryAfter(response.Header.Get("Retry-After"))
		}
	}
	return pe
}

func parseRetryAfter(raw string) time.Duration {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0
	}
	if seconds, err := strconv.Atoi(raw); err == nil {
		if seconds <= 0 {
			return 0
		}
		return time.Duration(seconds) * time.Second
	}
	if when, err := http.ParseTime(raw); err == nil {
		if d := time.Until(when); d > 0 {
			return d
		}
	}
	return 0
}

func endpoint(raw string, allowLoopback bool) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, fmt.Errorf("invalid provider endpoint")
	}
	if u.Scheme != "https" && !(allowLoopback && u.Scheme == "http" && net.ParseIP(u.Hostname()).IsLoopback()) {
		return nil, fmt.Errorf("provider endpoint requires HTTPS or explicit loopback HTTP")
	}
	return u, nil
}

func noRedirectClient(client *http.Client) *http.Client {
	var configured http.Client
	if client != nil {
		configured = *client
	}
	if configured.Timeout == 0 {
		configured.Timeout = 20 * time.Second
	}
	configured.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &configured
}

type Backend interface {
	model.TrainingTransport
	model.IntervalTransport
}

// Handler delegates caller authorization to an adapter before any model operation.
func Handler(backend Backend, authorize func(*http.Request, model.Caller) bool) http.Handler {
	return HandlerWithTelemetry(backend, authorize, nil)
}

// HandlerWithTelemetry delegates caller authorization and records bounded-label
// provider metrics and correlated JSON logs when rec is non-nil.
func HandlerWithTelemetry(backend Backend, authorize func(*http.Request, model.Caller) bool, rec *telemetry.Recorder) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/fit", handleOp("fit", rec, authorize, func(r *fitRequest) model.Caller { return r.Caller },
		func(ctx context.Context, r fitRequest) (any, error) {
			return backend.Fit(ctx, r.Caller, r.Fit)
		}))
	mux.HandleFunc("POST /v1/mean", handleOp("mean", rec, authorize, func(r *meanRequest) model.Caller { return r.Caller },
		func(ctx context.Context, r meanRequest) (any, error) {
			return backend.Mean(ctx, r.Caller, r.Handle, r.Inputs)
		}))
	mux.HandleFunc("POST /v1/sample", handleOp("sample", rec, authorize, func(r *sampleRequest) model.Caller { return r.Caller },
		func(ctx context.Context, r sampleRequest) (any, error) {
			return backend.SampleObserved(ctx, r.Caller, r.Handle, r.Inputs, r.Seed)
		}))
	mux.HandleFunc("POST /v1/scale", handleOp("scale", rec, authorize, func(r *scaleRequest) model.Caller { return r.Caller },
		func(ctx context.Context, r scaleRequest) (any, error) {
			return backend.ResidualScales(ctx, r.Caller, r.Handle)
		}))
	return mux
}

func handleOp[Req any](
	operation string,
	rec *telemetry.Recorder,
	authorize func(*http.Request, model.Caller) bool,
	callerOf func(*Req) model.Caller,
	run func(context.Context, Req) (any, error),
) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		started := time.Now()
		jobID := strings.TrimSpace(r.Header.Get("X-CADTS-Job-ID"))
		attemptID := strings.TrimSpace(r.Header.Get("X-CADTS-Attempt-ID"))
		var req Req
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 32<<20))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&req); err != nil {
			if rec != nil {
				rec.RecordProviderCall(r.Context(), "server", operation, "invalid", jobID, attemptID, time.Since(started), err)
			}
			writeProviderJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid provider request: " + err.Error()})
			return
		}
		if err := decoder.Decode(new(any)); err != io.EOF {
			if rec != nil {
				rec.RecordProviderCall(r.Context(), "server", operation, "invalid", jobID, attemptID, time.Since(started), errors.New("trailing data"))
			}
			writeProviderJSON(w, http.StatusBadRequest, map[string]string{"error": "unexpected trailing data in provider request"})
			return
		}
		caller := callerOf(&req)
		if caller.ProjectID == "" || caller.UserID == "" || authorize == nil || !authorize(r, caller) {
			if rec != nil {
				rec.RecordProviderCall(r.Context(), "server", operation, "denied", jobID, attemptID, time.Since(started), ErrReauthorization)
			}
			writeProviderJSON(w, http.StatusUnauthorized, map[string]string{"error": "provider credentials rejected"})
			return
		}
		response, err := run(r.Context(), req)
		if err != nil {
			if rec != nil {
				rec.RecordProviderCall(r.Context(), "server", operation, classifyProviderOutcome(err), jobID, attemptID, time.Since(started), err)
			}
			writeProviderJSON(w, providerStatus(err), map[string]string{"error": err.Error()})
			return
		}
		if rec != nil {
			rec.RecordProviderCall(r.Context(), "server", operation, "ok", jobID, attemptID, time.Since(started), nil)
		}
		writeProviderJSON(w, http.StatusOK, response)
	}
}

func classifyProviderOutcome(err error) string {
	if err == nil {
		return "ok"
	}
	if errors.Is(err, ErrReauthorization) {
		return "reauth"
	}
	var pe *ProviderError
	if errors.As(err, &pe) {
		switch {
		case pe.StatusCode == http.StatusForbidden:
			return "denied"
		case pe.Retryable:
			return "retryable_error"
		case pe.StatusCode == http.StatusConflict || errors.Is(err, model.ErrConflict):
			return "conflict"
		case pe.StatusCode == http.StatusNotFound || errors.Is(err, model.ErrNotFound):
			return "not_found"
		case errors.Is(err, model.ErrInvalidInput):
			return "invalid"
		}
	}
	if errors.Is(err, model.ErrConflict) {
		return "conflict"
	}
	if errors.Is(err, model.ErrNotFound) {
		return "not_found"
	}
	if errors.Is(err, model.ErrInvalidInput) {
		return "invalid"
	}
	return "error"
}

func providerStatus(err error) int {
	switch {
	case errors.Is(err, model.ErrNotFound):
		return http.StatusNotFound
	case errors.Is(err, model.ErrConflict):
		return http.StatusConflict
	case errors.Is(err, model.ErrInvalidInput):
		return http.StatusUnprocessableEntity
	case errors.Is(err, context.DeadlineExceeded):
		return http.StatusGatewayTimeout
	default:
		return http.StatusInternalServerError
	}
}

func writeProviderJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}
