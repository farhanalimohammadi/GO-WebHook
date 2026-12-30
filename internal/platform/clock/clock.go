package clock

import (
	"sync"
	"time"
)

// Clock abstracts wall-clock time for deterministic testing of backoff, GCRA, and secret rotation.
type Clock interface {
	Now() time.Time
	Since(t time.Time) time.Duration
}

// RealClock returns real system time normalized to UTC.
type RealClock struct{}

func NewReal() RealClock {
	return RealClock{}
}

func (RealClock) Now() time.Time {
	return time.Now().UTC()
}

func (RealClock) Since(t time.Time) time.Duration {
	return time.Now().UTC().Sub(t)
}

// MockClock is a thread-safe deterministic clock for unit tests.
type MockClock struct {
	mu  sync.RWMutex
	now time.Time
}

func NewMock(initial time.Time) *MockClock {
	return &MockClock{now: initial.UTC()}
}

func (m *MockClock) Now() time.Time {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.now
}

func (m *MockClock) Since(t time.Time) time.Duration {
	return m.Now().Sub(t)
}

func (m *MockClock) Set(t time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.now = t.UTC()
}

func (m *MockClock) Advance(d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.now = m.now.Add(d)
}
