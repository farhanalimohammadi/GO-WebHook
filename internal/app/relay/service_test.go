package relay_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/farhanalimohammadi/GO-WebHook/internal/app/relay"
	"github.com/farhanalimohammadi/GO-WebHook/internal/domain"
)

type fakeTx struct{}

func (fakeTx) WithinTx(ctx context.Context, fn func(ctx context.Context) error) error {
	return fn(ctx)
}

type fakeClock struct{ now time.Time }

func (c fakeClock) Now() time.Time { return c.now }

type fakeOutbox struct {
	mu      sync.Mutex
	items   []domain.OutboxBatchItem
	deleted []int64
}

func (f *fakeOutbox) ClaimBatch(_ context.Context, limit int) ([]domain.OutboxBatchItem, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.items) == 0 {
		return nil, nil
	}
	n := min(limit, len(f.items))
	batch := make([]domain.OutboxBatchItem, n)
	copy(batch, f.items[:n])
	return batch, nil
}

func (f *fakeOutbox) DeleteByIDs(_ context.Context, ids []int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleted = append(f.deleted, ids...)
	toDel := make(map[int64]struct{}, len(ids))
	for _, id := range ids {
		toDel[id] = struct{}{}
	}
	remaining := f.items[:0]
	for _, it := range f.items {
		if _, ok := toDel[it.OutboxID]; !ok {
			remaining = append(remaining, it)
		}
	}
	f.items = remaining
	return nil
}

type fakeProducer struct {
	errs []error
}

func (p *fakeProducer) EnsureGroups(_ context.Context) error { return nil }

func (p *fakeProducer) PublishBatch(_ context.Context, items []domain.StreamEnvelope) []error {
	out := make([]error, len(items))
	for i := range items {
		if i < len(p.errs) {
			out[i] = p.errs[i]
		}
	}
	return out
}

func silentLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(&bytes.Buffer{}, &slog.HandlerOptions{Level: slog.LevelError}))
}

func sampleItems() []domain.OutboxBatchItem {
	return []domain.OutboxBatchItem{
		{OutboxID: 101, DeliveryID: "dlv-1", TenantID: "t-1", EndpointID: "ep-1", EventID: "ev-1", EventType: "a.b", Payload: []byte(`{}`)},
		{OutboxID: 102, DeliveryID: "dlv-2", TenantID: "t-1", EndpointID: "ep-2", EventID: "ev-1", EventType: "a.b", Payload: []byte(`{}`)},
		{OutboxID: 103, DeliveryID: "dlv-3", TenantID: "t-1", EndpointID: "ep-3", EventID: "ev-1", EventType: "a.b", Payload: []byte(`{}`)},
	}
}

func TestProcessBatchFullSuccess(t *testing.T) {
	t.Parallel()

	outbox := &fakeOutbox{items: sampleItems()}
	svc := relay.NewService(relay.Config{
		Tx:        fakeTx{},
		Outbox:    outbox,
		Producer:  &fakeProducer{},
		Clock:     fakeClock{now: time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)},
		Logger:    silentLogger(),
		BatchSize: 10,
	})

	res, err := svc.ProcessBatch(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Claimed != 3 || res.Published != 3 || res.Failed != 0 {
		t.Fatalf("unexpected BatchResult: %+v", res)
	}
	if !reflect.DeepEqual(outbox.deleted, []int64{101, 102, 103}) {
		t.Fatalf("unexpected deleted IDs: %v", outbox.deleted)
	}
}

func TestProcessBatchPartialOOMCommitsOnlySucceededIDs(t *testing.T) {
	t.Parallel()

	outbox := &fakeOutbox{items: sampleItems()}
	oomErr := errors.New("OOM command not allowed when used memory > 'maxmemory'")
	svc := relay.NewService(relay.Config{
		Tx:        fakeTx{},
		Outbox:    outbox,
		Producer:  &fakeProducer{errs: []error{nil, oomErr, oomErr}},
		Clock:     fakeClock{now: time.Now().UTC()},
		Logger:    silentLogger(),
		BatchSize: 10,
	})

	res, err := svc.ProcessBatch(context.Background())
	if err == nil {
		t.Fatal("expected partial publish error for backoff")
	}
	if res.Claimed != 3 || res.Published != 1 || res.Failed != 2 {
		t.Fatalf("unexpected BatchResult: %+v", res)
	}
	if !reflect.DeepEqual(outbox.deleted, []int64{101}) {
		t.Fatalf("expected ONLY succeeded ID 101 to be deleted, got %v", outbox.deleted)
	}
	if len(outbox.items) != 2 {
		t.Fatalf("expected 2 OOM rows to remain durable in outbox, got %d", len(outbox.items))
	}
}

func TestProcessBatchTotalFailureDeletesNothing(t *testing.T) {
	t.Parallel()

	outbox := &fakeOutbox{items: sampleItems()}
	netErr := errors.New("dial tcp refused")
	svc := relay.NewService(relay.Config{
		Tx:        fakeTx{},
		Outbox:    outbox,
		Producer:  &fakeProducer{errs: []error{netErr, netErr, netErr}},
		Clock:     fakeClock{now: time.Now().UTC()},
		Logger:    silentLogger(),
		BatchSize: 10,
	})

	res, err := svc.ProcessBatch(context.Background())
	if err == nil {
		t.Fatal("expected error on total publish failure")
	}
	if res.Published != 0 || res.Failed != 3 {
		t.Fatalf("unexpected BatchResult: %+v", res)
	}
	if len(outbox.deleted) != 0 {
		t.Fatalf("expected 0 deletions on total failure, got %v", outbox.deleted)
	}
}

func TestRunDrainsCleanlyOnIntakeCancel(t *testing.T) {
	t.Parallel()

	outbox := &fakeOutbox{items: sampleItems()}
	svc := relay.NewService(relay.Config{
		Tx:          fakeTx{},
		Outbox:      outbox,
		Producer:    &fakeProducer{},
		Clock:       fakeClock{now: time.Now().UTC()},
		Logger:      silentLogger(),
		BatchSize:   10,
		MinPollWait: 5 * time.Millisecond,
		MaxPollWait: 20 * time.Millisecond,
	})

	intakeCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- svc.Run(intakeCtx, context.Background())
	}()

	time.Sleep(30 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run returned error on clean cancel: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run did not exit cleanly after intakeCtx cancellation")
	}

	if len(outbox.items) != 0 {
		t.Fatalf("expected all outbox rows to be drained, %d remaining", len(outbox.items))
	}
}
