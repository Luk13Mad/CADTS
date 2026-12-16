package main

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/Luk13Mad/cadts/internal/config"
	"github.com/Luk13Mad/cadts/internal/model"
	"github.com/Luk13Mad/cadts/internal/reference"
	"github.com/Luk13Mad/cadts/internal/remote"
	"github.com/Luk13Mad/cadts/internal/runtime"
	"github.com/Luk13Mad/cadts/internal/telemetry"
	"github.com/Luk13Mad/cadts/internal/workbench"
)

func providerHandler(backend reference.Provider, token string, rec *telemetry.Recorder) http.Handler {
	return providerHandlerWithAuth(backend, func(r *http.Request, _ model.Caller) bool {
		actual, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		return ok && subtle.ConstantTimeCompare([]byte(actual), []byte(token)) == 1
	}, rec)
}

func providerHandlerWithAuth(backend reference.Provider, authFn func(*http.Request, model.Caller) bool, rec *telemetry.Recorder) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("POST /v1/import-artifact", reference.ImportHandler(backend, authFn))
	mux.Handle("/", remote.HandlerWithTelemetry(backend, authFn, rec))
	return mux
}

func listenAddress(address string, allowNonLoopback bool) (net.Listener, error) {
	if allowNonLoopback {
		if _, _, err := net.SplitHostPort(address); err != nil {
			return nil, fmt.Errorf("invalid listen address %q: %w", address, err)
		}
		return net.Listen("tcp", address)
	}
	ip, err := netip.ParseAddrPort(address)
	if err != nil || !ip.Addr().IsLoopback() {
		return nil, fmt.Errorf("listen address must be a numeric loopback host and port")
	}
	return net.Listen("tcp", address)
}

func serving(ctx context.Context, listen config.ListenConfig, origin workbench.OriginPolicy, handler http.Handler, onReady func(string)) error {
	return servingWithProbes(ctx, listen, origin, handler, nil, onReady)
}

func servingWithProbes(ctx context.Context, listen config.ListenConfig, origin workbench.OriginPolicy, handler http.Handler, readiness *runtime.ReadinessState, onReady func(string)) error {
	listener, err := listenAddress(listen.Address, listen.AllowNonLoopback)
	if err != nil {
		return err
	}
	host := listener.Addr().String()
	readHeaderTimeout := 5 * time.Second
	if listen.ReadHeaderTimeoutSec > 0 {
		readHeaderTimeout = time.Duration(listen.ReadHeaderTimeoutSec) * time.Second
	}
	shutdownTimeout := 5 * time.Second
	if listen.ShutdownTimeoutSec > 0 {
		shutdownTimeout = time.Duration(listen.ShutdownTimeoutSec) * time.Second
	}
	strictLocalHost := !listen.AllowNonLoopback && origin.PublicOrigin == "" && len(origin.TrustedProxyCIDRs) == 0
	server := &http.Server{
		ReadHeaderTimeout: readHeaderTimeout,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strictLocalHost && r.Host != host {
				http.Error(w, "invalid local host", http.StatusForbidden)
				return
			}
			handler.ServeHTTP(w, r)
		}),
	}
	readiness.SetReady(true)
	log.Printf("CADTS listening at http://%s", host)
	if onReady != nil {
		onReady(host)
	}
	go func() {
		<-ctx.Done()
		readiness.StartDrain()
		shutdown(server, shutdownTimeout)
	}()
	err = server.Serve(listener)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func mountOpsEndpoints(mux *http.ServeMux, readiness *runtime.ReadinessState, rec *telemetry.Recorder) {
	if readiness != nil {
		mux.Handle("GET /healthz", readiness.HealthzHandler())
		mux.Handle("GET /readyz", readiness.ReadyzHandler())
	}
	if rec != nil {
		mux.Handle("GET /metrics", rec.MetricsHandler())
	}
}

func mountAPIHandlers(mux *http.ServeMux, apiHandler http.Handler) {
	mux.Handle("/api/", apiHandler)
	mux.Handle("/openapi.json", apiHandler)
	mux.Handle("/llms.txt", apiHandler)
}

func shutdown(server *http.Server, timeout time.Duration) {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	_ = server.Shutdown(ctx)
}

func workbenchFiles(dir string) http.Handler {
	files := http.FileServer(http.Dir(dir))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if path := r.URL.Path; path != "/" && !strings.HasPrefix(path, "/projects/") && filepath.Ext(path) != "" {
			files.ServeHTTP(w, r)
			return
		}
		index := filepath.Join(dir, "index.html")
		if _, err := os.Stat(index); err != nil {
			http.Error(w, "Angular build unavailable. See the workbench README.", http.StatusServiceUnavailable)
			return
		}
		http.ServeFile(w, r, index)
	})
}
