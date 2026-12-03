// Package service is the runtime shared by the fleet-stream services: logging, configuration,
// signals and HTTP serving.
package service

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/Jason-Omondi/fleet-stream/internal/env"
)

// LatencyBuckets has edges at the 2 s freshness and 5 s alert targets, so histogram_quantile answers
// "is p95 under target?" exactly.
var LatencyBuckets = []float64{0.05, 0.1, 0.25, 0.5, 1, 2, 3, 5, 10, 30}

// Setup configures slog, loads .env from the working directory, and returns the service's logger.
func Setup(name string) *slog.Logger {
	level := slog.LevelInfo
	if strings.EqualFold(os.Getenv("LOG_LEVEL"), "debug") {
		level = slog.LevelDebug
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level})).With("service", name)
	slog.SetDefault(log)
	if err := env.LoadDotEnv(".env"); err != nil {
		Fatal(log, "reading .env", err)
	}
	return log
}

// Fatal logs err and exits with status 1.
func Fatal(log *slog.Logger, msg string, err error) {
	log.Error(msg, "err", err)
	os.Exit(1)
}

// SignalContext is cancelled on SIGINT or SIGTERM.
func SignalContext() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
}

// NewMux returns a mux that already serves GET /metrics and GET /healthz.
func NewMux() *http.ServeMux {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.Handler())
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok\n")) })
	return mux
}

// NewServer returns an http.Server with every timeout set (the zero value has none).
func NewServer(addr string, h http.Handler) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           h,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    64 << 10,
	}
}

// Start binds srv.Addr, so a port conflict fails at startup, and serves it in the background. When
// pprofAddr is set, pprof is served on that separate listener. stop shuts both down gracefully.
func Start(log *slog.Logger, srv *http.Server, pprofAddr string) (addr string, stop func(time.Duration), err error) {
	ln, err := net.Listen("tcp", srv.Addr)
	if err != nil {
		return "", nil, err
	}
	go serve(log, srv, ln)
	debug := startPprof(log, pprofAddr)
	stop = func(timeout time.Duration) {
		shutdown(log, srv, timeout)
		if debug != nil {
			shutdown(log, debug, time.Second)
		}
	}
	return ln.Addr().String(), stop, nil
}

// WriteJSON writes v as a JSON response.
func WriteJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func serve(log *slog.Logger, srv *http.Server, ln net.Listener) {
	if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Error("http server stopped", "addr", ln.Addr().String(), "err", err)
	}
}

func shutdown(log *slog.Logger, srv *http.Server, timeout time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		log.Warn("http shutdown", "addr", srv.Addr, "err", err)
	}
}

// startPprof serves net/http/pprof on its own listener, never on a service port. A failure to listen
// only disables it.
func startPprof(log *slog.Logger, addr string) *http.Server {
	if addr == "" {
		return nil
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		log.Warn("pprof disabled: cannot listen", "addr", addr, "err", err)
		return nil
	}
	log.Info("pprof listening", "addr", ln.Addr().String())
	go serve(log, srv, ln)
	return srv
}
