package lifecycle

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/farhanalimohammadi/GO-WebHook/internal/platform/buildinfo"
)

const readinessCheckTimeout = 2 * time.Second

// HealthChecker reports dependency readiness on GET /readyz.
type HealthChecker interface {
	Name() string
	Check(ctx context.Context) error
}

// HealthCheckFunc adapts a plain function to HealthChecker.
type HealthCheckFunc struct {
	CheckName string
	Fn        func(ctx context.Context) error
}

func (f HealthCheckFunc) Name() string {
	return f.CheckName
}

func (f HealthCheckFunc) Check(ctx context.Context) error {
	return f.Fn(ctx)
}

// AdminServer serves internal operational endpoints (/healthz, /readyz, and later /metrics, /debug/pprof).
type AdminServer struct {
	service  string
	addr     string
	log      *slog.Logger
	mux      *http.ServeMux
	server   *http.Server
	draining *atomic.Bool

	mu       sync.RWMutex
	checkers []HealthChecker
}

func newAdminServer(service, addr string, log *slog.Logger, draining *atomic.Bool) *AdminServer {
	mux := http.NewServeMux()
	a := &AdminServer{
		service:  service,
		addr:     addr,
		log:      log,
		mux:      mux,
		draining: draining,
	}
	mux.HandleFunc("GET /healthz", a.handleHealthz)
	mux.HandleFunc("GET /readyz", a.handleReadyz)

	a.server = &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       30 * time.Second,
	}
	return a
}

// RegisterHandler mounts additional operational routes such as /metrics or /debug/pprof.
func (a *AdminServer) RegisterHandler(pattern string, handler http.Handler) {
	a.mux.Handle(pattern, handler)
}

func (a *AdminServer) addHealthChecker(checker HealthChecker) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.checkers = append(a.checkers, checker)
}

// Handler returns the underlying HTTP handler (useful for httptest in unit tests).
func (a *AdminServer) Handler() http.Handler {
	return a.mux
}

func (a *AdminServer) start() error {
	lc := net.ListenConfig{}
	ln, err := lc.Listen(context.Background(), "tcp", a.addr)
	if err != nil {
		return err
	}
	a.log.Info("admin server listening", slog.String("addr", ln.Addr().String()))
	go func() {
		if serveErr := a.server.Serve(ln); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			a.log.Error("admin server stopped unexpectedly", slog.Any("error", serveErr))
		}
	}()
	return nil
}

func (a *AdminServer) shutdown(ctx context.Context) error {
	return a.server.Shutdown(ctx)
}

type healthzResponse struct {
	Status string         `json:"status"`
	Build  buildinfo.Info `json:"build"`
}

func (a *AdminServer) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, healthzResponse{
		Status: "ok",
		Build:  buildinfo.Get(a.service),
	})
}

type readyzResponse struct {
	Status string            `json:"status"`
	Checks map[string]string `json:"checks,omitempty"`
}

func (a *AdminServer) handleReadyz(w http.ResponseWriter, r *http.Request) {
	if a.draining.Load() {
		writeJSON(w, http.StatusServiceUnavailable, readyzResponse{Status: "draining"})
		return
	}

	a.mu.RLock()
	checkers := make([]HealthChecker, len(a.checkers))
	copy(checkers, a.checkers)
	a.mu.RUnlock()

	if len(checkers) == 0 {
		writeJSON(w, http.StatusOK, readyzResponse{Status: "ready"})
		return
	}

	checkCtx, cancel := context.WithTimeout(r.Context(), readinessCheckTimeout)
	defer cancel()

	type result struct {
		name string
		err  error
	}
	resCh := make(chan result, len(checkers))
	var wg sync.WaitGroup
	for _, c := range checkers {
		wg.Add(1)
		go func(hc HealthChecker) {
			defer wg.Done()
			resCh <- result{name: hc.Name(), err: hc.Check(checkCtx)}
		}(c)
	}
	wg.Wait()
	close(resCh)

	checks := make(map[string]string, len(checkers))
	healthy := true
	for res := range resCh {
		if res.err != nil {
			healthy = false
			checks[res.name] = res.err.Error()
		} else {
			checks[res.name] = "ok"
		}
	}

	if !healthy {
		writeJSON(w, http.StatusServiceUnavailable, readyzResponse{
			Status: "unready",
			Checks: checks,
		})
		return
	}

	writeJSON(w, http.StatusOK, readyzResponse{
		Status: "ready",
		Checks: checks,
	})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
