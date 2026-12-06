// Package httpserver builds the two HTTP listeners.
//
// The public listener serves only POST /webhook; every other method and path
// answers 404, so nothing else is discoverable from outside. The
// private listener serves the consumer API, health checks, status and metrics
// and must stay inside the internal network.
package httpserver

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"golang.org/x/sync/errgroup"
)

// Pinger checks that the database is reachable.
type Pinger interface {
	Ping(ctx context.Context) error
}

// readyTimeout bounds one /readyz check.
const readyTimeout = 2 * time.Second

// Public returns the handler of the public listener.
func Public(webhook http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/webhook" {
			webhook.ServeHTTP(w, r)
			return
		}
		http.NotFound(w, r)
	})
}

// Private returns the handler of the private listener. api serves /v1/,
// status serves GET /v1/status.
func Private(db Pinger, metrics, api, status http.Handler, log *slog.Logger) http.Handler {
	mux := http.NewServeMux()
	if api != nil {
		mux.Handle("/v1/", api)
	}
	if status != nil {
		mux.Handle("GET /v1/status", status)
	}
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeText(w, http.StatusOK, "ok")
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), readyTimeout)
		defer cancel()
		if err := db.Ping(ctx); err != nil {
			log.Warn("readiness check failed", "err", err)
			writeText(w, http.StatusServiceUnavailable, "database unavailable")
			return
		}
		writeText(w, http.StatusOK, "ok")
	})
	mux.Handle("GET /metrics", metrics)
	return mux
}

func writeText(w http.ResponseWriter, code int, s string) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(code)
	_, _ = w.Write([]byte(s + "\n"))
}

// Listener describes one server to run.
type Listener struct {
	Name    string
	Addr    string
	Handler http.Handler
}

// Run serves all listeners until ctx is cancelled, then shuts them down
// gracefully. It fails fast if any listener cannot bind.
func Run(ctx context.Context, log *slog.Logger, listeners ...Listener) error {
	lns := make([]net.Listener, 0, len(listeners))
	for _, l := range listeners {
		ln, err := new(net.ListenConfig).Listen(ctx, "tcp", l.Addr)
		if err != nil {
			for _, prev := range lns {
				_ = prev.Close()
			}
			return fmt.Errorf("%s listener: %w", l.Name, err)
		}
		lns = append(lns, ln)
	}
	g, gctx := errgroup.WithContext(ctx)
	for i, l := range listeners {
		ln := lns[i]
		srv := &http.Server{
			Handler:           l.Handler,
			ReadHeaderTimeout: 10 * time.Second,
			// A webhook delivery attempt times out after 15 seconds on the
			// sender side; leave room for a large body.
			ReadTimeout:  30 * time.Second,
			WriteTimeout: 30 * time.Second,
			IdleTimeout:  2 * time.Minute,
			ErrorLog:     slog.NewLogLogger(log.Handler(), slog.LevelWarn),
		}
		log.Info("listening", "listener", l.Name, "addr", ln.Addr().String())
		g.Go(func() error {
			if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
				return err
			}
			return nil
		})
		g.Go(func() error {
			<-gctx.Done()
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			return srv.Shutdown(shutdownCtx)
		})
	}
	return g.Wait()
}
