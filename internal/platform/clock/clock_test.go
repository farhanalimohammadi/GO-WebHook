package clock_test

import (
	"sync"
	"testing"
	"time"

	"github.com/farhanalimohammadi/GO-WebHook/internal/platform/clock"
)

func TestRealClockReturnsUTC(t *testing.T) {
	t.Parallel()

	c := clock.NewReal()
	now := c.Now()
	if now.Location() != time.UTC {
		t.Fatalf("expected UTC location, got %v", now.Location())
	}
}

func TestMockClockDeterministicAndThreadSafe(t *testing.T) {
	t.Parallel()

	base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	m := clock.NewMock(base)

	if !m.Now().Equal(base) {
		t.Fatalf("expected %v, got %v", base, m.Now())
	}

	m.Advance(45 * time.Second)
	if d := m.Since(base); d != 45*time.Second {
		t.Fatalf("expected Since=45s, got %v", d)
	}

	// Concurrent reads and advances under -race.
	var wg sync.WaitGroup
	for range 10 {
		wg.Add(2)
		go func() {
			defer wg.Done()
			m.Advance(time.Millisecond)
		}()
		go func() {
			defer wg.Done()
			_ = m.Now()
		}()
	}
	wg.Wait()

	if m.Since(base) != 45*time.Second+10*time.Millisecond {
		t.Fatalf("unexpected final duration: %v", m.Since(base))
	}
}
