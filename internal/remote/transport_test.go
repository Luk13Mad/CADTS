package remote

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Luk13Mad/cadts/internal/data"
	"github.com/Luk13Mad/cadts/internal/model"
	"github.com/Luk13Mad/cadts/internal/reference"
)

type routeFunc func(*http.Request) (*http.Response, error)

func (f routeFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestTokenExchangeDelegatesCurrentCaller(t *testing.T) {
	var user, grant string
	var exchanges, calls int
	client := &http.Client{Transport: routeFunc(func(r *http.Request) (*http.Response, error) {
		w := httptest.NewRecorder()
		switch r.URL.Host {
		case "issuer.test":
			exchanges++
			if err := r.ParseForm(); err != nil {
				t.Fatal(err)
			}
			id, secret, ok := r.BasicAuth()
			if !ok || id != "cadts" || secret != "test-secret" ||
				r.Form.Get("subject_token") != grant || r.Form.Get("scope") != "model:execute" ||
				r.Form.Get("audience") != "test-models" {
				t.Fatalf("wrong token exchange destination, client or requested delegation")
			}
			_, _ = io.WriteString(w, `{"access_token":"for-`+user+`","token_type":"Bearer"}`)
		case "models.test":
			calls++
			var payload meanRequest
			if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
				t.Fatal(err)
			}
			if r.Header.Get("Authorization") != "Bearer for-"+user || payload.Caller.UserID != user ||
				payload.Caller.ProjectID != "project" || payload.Handle.ConnectionID != "provider" {
				t.Fatal("incorrect delegated caller or connection")
			}
			_ = json.NewEncoder(w).Encode(payload.Inputs)
		default:
			t.Fatal("unexpected request destination")
		}
		return w.Result(), nil
	})}
	exchange := TokenExchange{
		Endpoint: "https://issuer.test/token", ClientID: "cadts", ClientSecret: "test-secret", Client: client,
		Grant: func(_ context.Context, caller model.Caller, connection string) (string, error) {
			if caller != (model.Caller{ProjectID: "project", UserID: user}) || connection != "provider" {
				t.Fatal("grant lookup used wrong user or connection")
			}
			return grant, nil
		},
	}
	transport := Transport{
		Connections: map[string]Connection{"provider": {Endpoint: "https://models.test", Audience: "test-models", Scopes: map[string]string{"mean": "model:execute"}}},
		Credentials: exchange, Client: client,
	}
	handle := model.FitHandle{ConnectionID: "provider", ID: "creator-fit"}
	inputs := data.Batch{IDs: []string{"batch"}, Columns: []data.Column{{Name: "x", Values: []float64{1}}}}
	for _, name := range []string{"creator", "consumer", "consumer"} {
		user, grant = name, "grant-"+name
		if _, err := transport.Mean(t.Context(), model.Caller{ProjectID: "project", UserID: user}, handle, inputs); err != nil {
			t.Fatal(err)
		}
	}
	grant = ""
	if _, err := transport.Mean(t.Context(), model.Caller{ProjectID: "project", UserID: user}, handle, inputs); !errors.Is(err, ErrReauthorization) {
		t.Fatalf("missing grant: %v", err)
	}
	if exchanges != 3 || calls != 3 {
		t.Fatalf("unexpected exchanges or calls: %d, %d", exchanges, calls)
	}
}

func TestProviderTimeoutPropagates(t *testing.T) {
	client := &http.Client{Transport: routeFunc(func(*http.Request) (*http.Response, error) {
		return nil, context.DeadlineExceeded
	})}
	transport := Transport{
		Connections: map[string]Connection{"provider": {Endpoint: "https://models.test", Audience: "models", Scopes: map[string]string{"mean": "execute"}}},
		Credentials: CredentialFunc(func(context.Context, model.Caller, string, Connection, string) (string, error) { return "token", nil }),
		Client:      client,
	}
	_, err := transport.Mean(t.Context(), model.Caller{ProjectID: "project", UserID: "user"}, model.FitHandle{ConnectionID: "provider", ID: "fit"}, data.Batch{})
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "provider mean") {
		t.Fatalf("missing provider timeout context: %v", err)
	}
}

func TestNonJSONProviderAndExchangeErrorsPreserveContext(t *testing.T) {
	client := &http.Client{Transport: routeFunc(func(*http.Request) (*http.Response, error) {
		w := httptest.NewRecorder()
		http.Error(w, "upstream gateway timeout", http.StatusBadGateway)
		return w.Result(), nil
	})}
	transport := Transport{
		Connections: map[string]Connection{"provider": {Endpoint: "https://models.test", Audience: "models", Scopes: map[string]string{"mean": "execute"}}},
		Credentials: CredentialFunc(func(context.Context, model.Caller, string, Connection, string) (string, error) { return "token", nil }),
		Client:      client,
	}
	_, err := transport.Mean(t.Context(), model.Caller{ProjectID: "project", UserID: "user"}, model.FitHandle{ConnectionID: "provider", ID: "fit"}, data.Batch{})
	if err == nil || !strings.Contains(err.Error(), "HTTP 502: upstream gateway timeout") {
		t.Fatalf("plain-text provider error lost: %v", err)
	}
	exchange := TokenExchange{
		Endpoint: "https://issuer.test/token", ClientID: "cadts", ClientSecret: "secret", Client: client,
		Grant: func(context.Context, model.Caller, string) (string, error) { return "grant", nil },
	}
	_, err = exchange.Token(t.Context(), model.Caller{ProjectID: "project", UserID: "user"}, "provider", Connection{Audience: "models"}, "execute")
	if err == nil || !strings.Contains(err.Error(), "HTTP 502") {
		t.Fatalf("non-JSON exchange status lost: %v", err)
	}
}

func TestPerOpPayloadsAndHandlerStrictDecoding(t *testing.T) {
	seenKeys := make(map[string][]string)
	handler := Handler(reference.NewMemoryProvider(), func(r *http.Request, _ model.Caller) bool {
		return r.Header.Get("Authorization") == "Bearer test-token"
	})
	client := &http.Client{Transport: routeFunc(func(r *http.Request) (*http.Response, error) {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			return nil, err
		}
		var fields map[string]any
		if err := json.Unmarshal(raw, &fields); err != nil {
			t.Fatalf("request %s not JSON object: %v", r.URL.Path, err)
		}
		keys := make([]string, 0, len(fields))
		for k := range fields {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		seenKeys[r.URL.Path] = keys

		req := r.Clone(r.Context())
		req.Body = io.NopCloser(strings.NewReader(string(raw)))
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		return w.Result(), nil
	})}
	transport := Transport{
		Connections: map[string]Connection{"ref": {
			Endpoint: "https://models.test", Audience: "models",
			Scopes: map[string]string{"fit": "fit", "mean": "mean", "sample": "sample", "scale": "scale"},
		}},
		Credentials: CredentialFunc(func(context.Context, model.Caller, string, Connection, string) (string, error) { return "test-token", nil }),
		Client:      client,
	}
	caller := model.Caller{ProjectID: "proj", UserID: "alice"}
	ids := []string{"a", "b", "c", "d"}
	x := data.Batch{IDs: ids, Columns: []data.Column{{Name: "x", Values: []float64{0, 1, 2, 3}}}}
	y := data.Batch{IDs: ids, Columns: []data.Column{{Name: "y", Values: []float64{0.2, 2.1, 3.9, 6.2}}}}
	req := model.FitRequest{
		Recipe:       model.Recipe{ConnectionID: "ref", Reference: "linear/v1", Version: reference.Version},
		Inputs:       x,
		Observations: y,
		RequestID:    "req-1",
	}

	handle, err := transport.Fit(t.Context(), caller, req)
	if err != nil {
		t.Fatalf("Fit failed: %v", err)
	}
	if _, err := transport.Mean(t.Context(), caller, handle, x); err != nil {
		t.Fatalf("Mean failed: %v", err)
	}
	if _, err := transport.SampleObserved(t.Context(), caller, handle, x, 7); err != nil {
		t.Fatalf("SampleObserved failed: %v", err)
	}
	if _, err := transport.ResidualScales(t.Context(), caller, handle); err != nil {
		t.Fatalf("ResidualScales failed: %v", err)
	}

	wantKeys := map[string][]string{
		"/v1/fit":    {"Caller", "Fit"},
		"/v1/mean":   {"Caller", "Handle", "Inputs"},
		"/v1/sample": {"Caller", "Handle", "Inputs", "Seed"},
		"/v1/scale":  {"Caller", "Handle"},
	}
	if !reflect.DeepEqual(seenKeys, wantKeys) {
		t.Fatalf("wire keys mismatch:\ngot:  %v\nwant: %v", seenKeys, wantKeys)
	}

	// Handler rejects unknown fields on per-op endpoints with 400.
	bad := httptest.NewRequest("POST", "/v1/scale", strings.NewReader(`{"Caller":{"ProjectID":"p","UserID":"u"},"Handle":{"ConnectionID":"ref","ID":"x"},"Seed":1}`))
	bad.Header.Set("Authorization", "Bearer test-token")
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, bad)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for unknown field on /v1/scale, got %d %s", w.Code, w.Body)
	}
}

type failingBackend struct{ err error }

func (f failingBackend) Fit(context.Context, model.Caller, model.FitRequest) (model.FitHandle, error) {
	return model.FitHandle{}, f.err
}
func (f failingBackend) Mean(context.Context, model.Caller, model.FitHandle, data.Batch) (data.Batch, error) {
	return data.Batch{}, f.err
}
func (f failingBackend) SampleObserved(context.Context, model.Caller, model.FitHandle, data.Batch, uint64) (data.Batch, error) {
	return data.Batch{}, f.err
}
func (f failingBackend) ResidualScales(context.Context, model.Caller, model.FitHandle) (map[string]float64, error) {
	return nil, f.err
}

func TestErrorClassificationAndStatusMapping(t *testing.T) {
	caller := model.Caller{ProjectID: "proj", UserID: "alice"}
	makeTransport := func(rt http.RoundTripper) Transport {
		return Transport{
			Connections: map[string]Connection{"ref": {
				Endpoint: "https://models.test", Audience: "models",
				Scopes: map[string]string{"fit": "fit", "mean": "mean", "scale": "scale"},
			}},
			Credentials: CredentialFunc(func(context.Context, model.Caller, string, Connection, string) (string, error) { return "tok", nil }),
			Client:      &http.Client{Transport: rt},
		}
	}
	serve := func(h http.Handler) http.RoundTripper {
		return routeFunc(func(r *http.Request) (*http.Response, error) {
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			return w.Result(), nil
		})
	}

	// End-to-end Handler + reference.Provider status mapping: 404, 409, 422.
	refHandler := Handler(reference.NewMemoryProvider(), func(*http.Request, model.Caller) bool { return true })
	tr := makeTransport(serve(refHandler))

	_, err := tr.ResidualScales(t.Context(), caller, model.FitHandle{ConnectionID: "ref", ID: "missing"})
	var pe *ProviderError
	if !errors.As(err, &pe) || pe.StatusCode != 404 || !errors.Is(err, model.ErrNotFound) || IsRetryable(err) {
		t.Fatalf("expected non-retryable 404 ErrNotFound, got %v (%+v)", err, pe)
	}

	ids := []string{"a", "b", "c", "d"}
	x := data.Batch{IDs: ids, Columns: []data.Column{{Name: "x", Values: []float64{0, 1, 2, 3}}}}
	y := data.Batch{IDs: ids, Columns: []data.Column{{Name: "y", Values: []float64{0.2, 2.1, 3.9, 6.2}}}}
	req := model.FitRequest{
		Recipe:       model.Recipe{ConnectionID: "ref", Reference: "linear/v1", Version: reference.Version},
		Inputs:       x,
		Observations: y,
		RequestID:    "id-1",
	}
	if _, err := tr.Fit(t.Context(), caller, req); err != nil {
		t.Fatal(err)
	}
	conflict := req
	conflict.Seed = 99
	_, err = tr.Fit(t.Context(), caller, conflict)
	if !errors.As(err, &pe) || pe.StatusCode != 409 || !errors.Is(err, model.ErrConflict) || IsRetryable(err) {
		t.Fatalf("expected non-retryable 409 ErrConflict, got %v (%+v)", err, pe)
	}

	badRecipe := req
	badRecipe.Recipe.Reference = "unknown/v1"
	badRecipe.RequestID = "id-2"
	_, err = tr.Fit(t.Context(), caller, badRecipe)
	if !errors.As(err, &pe) || pe.StatusCode != 422 || !errors.Is(err, model.ErrInvalidInput) || IsRetryable(err) {
		t.Fatalf("expected non-retryable 422 ErrInvalidInput, got %v (%+v)", err, pe)
	}

	// Internal backend error maps to retryable 500.
	failHandler := Handler(failingBackend{err: errors.New("disk I/O failure")}, func(*http.Request, model.Caller) bool { return true })
	_, err = makeTransport(serve(failHandler)).ResidualScales(t.Context(), caller, model.FitHandle{ConnectionID: "ref", ID: "x"})
	if !errors.As(err, &pe) || pe.StatusCode != 500 || !IsRetryable(err) {
		t.Fatalf("expected retryable 500, got %v (%+v)", err, pe)
	}

	// 429 with Retry-After parses duration and marks retryable.
	rateLimited := makeTransport(routeFunc(func(*http.Request) (*http.Response, error) {
		w := httptest.NewRecorder()
		w.Header().Set("Retry-After", "3")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(w, `{"error":"slow down"}`)
		return w.Result(), nil
	}))
	_, err = rateLimited.ResidualScales(t.Context(), caller, model.FitHandle{ConnectionID: "ref", ID: "x"})
	if !errors.As(err, &pe) || pe.StatusCode != 429 || !IsRetryable(err) || pe.RetryAfter != 3*time.Second {
		t.Fatalf("expected retryable 429 with 3s Retry-After, got %v (%+v)", err, pe)
	}

	// 403 is non-retryable.
	forbidden := makeTransport(routeFunc(func(*http.Request) (*http.Response, error) {
		w := httptest.NewRecorder()
		w.WriteHeader(http.StatusForbidden)
		return w.Result(), nil
	}))
	_, err = forbidden.ResidualScales(t.Context(), caller, model.FitHandle{ConnectionID: "ref", ID: "x"})
	if !errors.As(err, &pe) || pe.StatusCode != 403 || IsRetryable(err) {
		t.Fatalf("expected non-retryable 403, got %v (%+v)", err, pe)
	}

	// Client timeout (caller ctx alive) is retryable; caller cancellation is not.
	timeoutTr := makeTransport(routeFunc(func(*http.Request) (*http.Response, error) {
		return nil, context.DeadlineExceeded
	}))
	_, err = timeoutTr.ResidualScales(t.Context(), caller, model.FitHandle{ConnectionID: "ref", ID: "x"})
	if !IsRetryable(err) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected retryable client timeout, got %v", err)
	}
	cancelledCtx, cancel := context.WithCancel(t.Context())
	cancel()
	cancelTr := makeTransport(routeFunc(func(r *http.Request) (*http.Response, error) {
		return nil, r.Context().Err()
	}))
	_, err = cancelTr.ResidualScales(cancelledCtx, caller, model.FitHandle{ConnectionID: "ref", ID: "x"})
	if IsRetryable(err) || !errors.Is(err, context.Canceled) {
		t.Fatalf("expected non-retryable caller cancellation, got %v", err)
	}
}
