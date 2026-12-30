package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"
)

// ErrShutdownTimeout is returned when runners or cleanup hooks exceed ShutdownTimeout.
var ErrShutdownTimeout = errors.New("graceful shutdown watchdog timeout exceeded")

// Runner executes a long-lived component.
// intakeCtx is canceled immediately on SIGTERM/SIGINT so the component stops accepting new work.
// workCtx remains active during graceful draining so in-flight HTTP/DB/Redis operations can finish cleanly,
// and is only canceled if the shutdown watchdog fires.
type Runner func(intakeCtx context.Context, workCtx context.Context) error

type namedRunner struct {
	name string
	fn   Runner
}

type cleanupHook struct {
	name string
	fn   func(ctx context.Context) error
}

// Manager coordinates errgroup runners, AdminServer readiness draining, LIFO resource teardown,
// and a hard shutdown watchdog across all 4 service binaries.
type Manager struct {
	service         string
	log             *slog.Logger
	shutdownTimeout time.Duration
	admin           *AdminServer
	draining        atomic.Bool
	runners         []namedRunner
	cleanups        []cleanupHook
}

// NewManager creates a lifecycle Manager. Pass an empty adminAddr to disable the Admin HTTP listener (e.g. in tests).
func NewManager(service, adminAddr string, shutdownTimeout time.Duration, log *slog.Logger) *Manager {
	if shutdownTimeout <= 0 {
		shutdownTimeout = 30 * time.Second
	}
	if log == nil {
		log = slog.Default()
	}
	m := &Manager{
		service:         service,
		log:             log,
		shutdownTimeout: shutdownTimeout,
	}
	if adminAddr != "" {
		m.admin = newAdminServer(service, adminAddr, log, &m.draining)
	}
	return m
}

// AddRunner registers a long-lived component managed under errgroup.
func (m *Manager) AddRunner(name string, fn Runner) {
	m.runners = append(m.runners, namedRunner{name: name, fn: fn})
}

// AddCleanup registers a teardown hook executed in strict LIFO order after all runners exit.
func (m *Manager) AddCleanup(name string, fn func(ctx context.Context) error) {
	m.cleanups = append(m.cleanups, cleanupHook{name: name, fn: fn})
}

// AddHealthChecker registers a readiness dependency check on AdminServer /readyz.
func (m *Manager) AddHealthChecker(checker HealthChecker) {
	if m.admin != nil {
		m.admin.addHealthChecker(checker)
	}
}

// Admin returns the AdminServer for mounting additional routes (e.g. /metrics) or testing.
func (m *Manager) Admin() *AdminServer {
	return m.admin
}

// IsDraining reports whether the service has entered graceful shutdown draining state.
func (m *Manager) IsDraining() bool {
	return m.draining.Load()
}

// Run starts the AdminServer and all Runners, then orchestrates 4-step graceful shutdown on context cancellation:
//  1. Immediate Draining (/readyz -> 503)
//  2. Graceful runner draining (intakeCtx canceled, workCtx stays alive for in-flight work)
//  3. LIFO Cleanup Hooks execution (e.g. Telemetry flush -> Redis close -> Postgres close)
//  4. Hard Watchdog enforcement if total shutdown exceeds shutdownTimeout.
func (m *Manager) Run(parentCtx context.Context) error {
	if m.admin != nil {
		if err := m.admin.start(); err != nil {
			return fmt.Errorf("start admin server: %w", err)
		}
	}

	g, intakeCtx := errgroup.WithContext(parentCtx)
	workCtx, cancelWork := context.WithCancel(context.Background())
	defer cancelWork()

	for _, r := range m.runners {
		runner := r
		g.Go(func() error {
			m.log.Info("starting runner", slog.String("runner", runner.name))
			err := runner.fn(intakeCtx, workCtx)
			if err != nil && !errors.Is(err, context.Canceled) {
				m.log.Error("runner exited with error", slog.String("runner", runner.name), slog.Any("error", err))
				return fmt.Errorf("runner %s: %w", runner.name, err)
			}
			m.log.Info("runner stopped cleanly", slog.String("runner", runner.name))
			return nil
		})
	}

	waitDone := make(chan error, 1)
	go func() {
		waitDone <- g.Wait()
	}()

	var runErr error
	select {
	case runErr = <-waitDone:
		// All runners exited before parentCtx canceled; still enter draining & run LIFO cleanups.
		m.draining.Store(true)
	case <-intakeCtx.Done():
		// Step 1: Immediate draining so load balancers stop sending traffic.
		m.draining.Store(true)
		m.log.Info("shutdown signal received; entering draining state",
			slog.Duration("shutdown_timeout", m.shutdownTimeout),
		)

		// Step 2 + Step 4: Wait for runners to drain in-flight work, bounded by Watchdog.
		watchdog := time.NewTimer(m.shutdownTimeout)
		defer watchdog.Stop()

		select {
		case runErr = <-waitDone:
		case <-watchdog.C:
			m.log.Error("shutdown watchdog expired while waiting for runners; forcing abort",
				slog.Duration("shutdown_timeout", m.shutdownTimeout),
			)
			cancelWork()
			return errors.Join(runErr, ErrShutdownTimeout)
		}
	}

	// Step 3: Execute registered cleanup hooks in strict LIFO order under a bounded context.
	cleanupCtx, cancelCleanup := context.WithTimeout(context.Background(), m.shutdownTimeout)
	defer cancelCleanup()

	var cleanupErrs []error
	for i := len(m.cleanups) - 1; i >= 0; i-- {
		hook := m.cleanups[i]
		m.log.Info("executing cleanup hook", slog.String("hook", hook.name))
		if err := hook.fn(cleanupCtx); err != nil {
			m.log.Error("cleanup hook failed", slog.String("hook", hook.name), slog.Any("error", err))
			cleanupErrs = append(cleanupErrs, fmt.Errorf("cleanup %s: %w", hook.name, err))
		}
	}

	if m.admin != nil {
		if err := m.admin.shutdown(cleanupCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
			cleanupErrs = append(cleanupErrs, fmt.Errorf("shutdown admin server: %w", err))
		}
	}

	if cleanupCtx.Err() != nil {
		cleanupErrs = append(cleanupErrs, ErrShutdownTimeout)
	}

	return errors.Join(append([]error{runErr}, cleanupErrs...)...)
}
