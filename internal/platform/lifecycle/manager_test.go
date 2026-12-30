package lifecycle_test

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/farhanalimohammadi/GO-WebHook/internal/platform/lifecycle"
	"github.com/farhanalimohammadi/GO-WebHook/internal/platform/logger"
)

func testLogger() *logger.Options {
	return &logger.Options{Service: "test-svc", Env: "prod", Level: "error", Writer: &bytes.Buffer{}}
}

func TestManagerDrainingLIFOAndDecoupledWorkContext(t *testing.T) {
	t.Parallel()

	log := logger.New(*testLogger())
	mgr := lifecycle.NewManager("test-svc", "127.0.0.1:0", 2*time.Second, log)

	mgr.AddHealthChecker(lifecycle.HealthCheckFunc{
		CheckName: "postgres",
		Fn:        func(_ context.Context) error { return nil },
	})

	// Before shutdown, /readyz must return 200 OK.
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/readyz", http.NoBody)
	mgr.Admin().Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected /readyz 200 before shutdown, got %d", rec.Code)
	}

	parentCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	runnerStarted := make(chan struct{})
	inFlightFinished := make(chan struct{})
	var workCtxAliveDuringDrain bool
	var readyzCodeDuringDrain int

	mgr.AddRunner("worker", func(intakeCtx context.Context, workCtx context.Context) error {
		close(runnerStarted)
		<-intakeCtx.Done()

		// Give manager a tick to flip draining atomic flag.
		deadline := time.Now().Add(500 * time.Millisecond)
		for !mgr.IsDraining() && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}

		// Verify /readyz immediately returns 503 during draining.
		drainRec := httptest.NewRecorder()
		drainReq := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/readyz", http.NoBody)
		mgr.Admin().Handler().ServeHTTP(drainRec, drainReq)
		readyzCodeDuringDrain = drainRec.Code

		// Verify workCtx is NOT canceled while in-flight work completes.
		time.Sleep(30 * time.Millisecond)
		workCtxAliveDuringDrain = workCtx.Err() == nil
		close(inFlightFinished)
		return nil
	})

	var mu sync.Mutex
	var cleanupOrder []string
	for _, name := range []string{"postgres", "redis", "telemetry"} {
		hookName := name
		mgr.AddCleanup(hookName, func(_ context.Context) error {
			mu.Lock()
			cleanupOrder = append(cleanupOrder, hookName)
			mu.Unlock()
			return nil
		})
	}

	done := make(chan error, 1)
	go func() {
		done <- mgr.Run(parentCtx)
	}()

	<-runnerStarted
	cancel()

	if err := <-done; err != nil {
		t.Fatalf("Manager.Run returned unexpected error: %v", err)
	}

	<-inFlightFinished
	if readyzCodeDuringDrain != http.StatusServiceUnavailable {
		t.Fatalf("expected /readyz 503 during draining, got %d", readyzCodeDuringDrain)
	}
	if !workCtxAliveDuringDrain {
		t.Fatalf("expected workCtx to remain active during graceful draining")
	}

	wantOrder := []string{"telemetry", "redis", "postgres"}
	if !reflect.DeepEqual(cleanupOrder, wantOrder) {
		t.Fatalf("LIFO cleanup order mismatch: want %v, got %v", wantOrder, cleanupOrder)
	}
}

func TestManagerWatchdogFiresOnHungRunner(t *testing.T) {
	t.Parallel()

	log := logger.New(*testLogger())
	mgr := lifecycle.NewManager("test-svc", "", 80*time.Millisecond, log)

	started := make(chan struct{})
	workCanceled := make(chan struct{})

	mgr.AddRunner("hung-runner", func(intakeCtx context.Context, workCtx context.Context) error {
		close(started)
		<-intakeCtx.Done()
		// Deliberately ignore intakeCtx cancellation and wait until watchdog cancels workCtx.
		<-workCtx.Done()
		close(workCanceled)
		return nil
	})

	parentCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- mgr.Run(parentCtx)
	}()

	<-started
	cancel()

	err := <-done
	if !errors.Is(err, lifecycle.ErrShutdownTimeout) {
		t.Fatalf("expected ErrShutdownTimeout, got %v", err)
	}

	select {
	case <-workCanceled:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("expected watchdog to cancel workCtx when firing")
	}
}

func TestReadyzFailsWhenDependencyUnhealthy(t *testing.T) {
	t.Parallel()

	log := logger.New(*testLogger())
	mgr := lifecycle.NewManager("test-svc", "127.0.0.1:0", time.Second, log)
	mgr.AddHealthChecker(lifecycle.HealthCheckFunc{
		CheckName: "redis",
		Fn:        func(_ context.Context) error { return errors.New("dial tcp refused") },
	})

	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/readyz", http.NoBody)
	mgr.Admin().Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when checker fails, got %d", rec.Code)
	}
}

func TestHealthzAndRunHealthcheck(t *testing.T) {
	t.Parallel()

	log := logger.New(*testLogger())
	mgr := lifecycle.NewManager("test-svc", "127.0.0.1:0", time.Second, log)

	srv := httptest.NewServer(mgr.Admin().Handler())
	defer srv.Close()

	addr := srv.Listener.Addr().String()
	if err := lifecycle.RunHealthcheck(context.Background(), addr); err != nil {
		t.Fatalf("RunHealthcheck failed against live server: %v", err)
	}
}
