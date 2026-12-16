package pipeline

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/Kayinamura-Karimba-Geofrey/FADE/internal/rules"
)

func TestDegradedDecisionsSurviveStoragePressure(t *testing.T) {
	ctx := context.Background()
	p, _ := newPipeline(t, loadManager(t, rulesTemplate, 1), &fakeFeatures{err: errors.New("redis unavailable")}, nil, NewMemoryIdempotency(), DefaultConfig())
	store := &captureWriter{err: errors.New("database unavailable")}
	dir := filepath.Join(t.TempDir(), "unwritable")
	if err := os.WriteFile(dir, nil, 0600); err != nil {
		t.Fatal(err)
	}
	sink := NewAsyncPersister(store, nil, dir, quietLogger(), nil)
	sink.queue = make(chan *StoredDecision, 1)
	sink.slots = make(chan struct{}, 1)
	p.sink = sink
	sink.Start(ctx)
	defer sink.Close()
	var ids []string
	for i := 0; i < 3; i++ {
		ev := testEvent()
		ev.EventID = NewDecisionID(p.now())
		dec, err := p.Decide(ctx, ev, Options{})
		if i == 2 {
			if !errors.Is(err, ErrShed) || dec != nil {
				t.Fatalf("expected backpressure, got %v %v", dec, err)
			}
			break
		}
		if err != nil || !dec.Degraded || dec.Decision != rules.StepUp {
			t.Fatalf("unsafe fallback: %+v %v", dec, err)
		}
		ids = append(ids, dec.DecisionID)
		if i == 0 {
			waitFor(t, "write attempt", func() bool { store.mu.Lock(); defer store.mu.Unlock(); return store.attempts > 0 })
		}
	}
	store.setErr(nil)
	waitFor(t, "persist both accepted decisions", func() bool { return store.count() == 2 })
	store.mu.Lock()
	defer store.mu.Unlock()
	for _, batch := range store.batches {
		for _, row := range batch {
			if row.Decision.DecisionID != ids[0] || !row.Decision.Degraded {
				t.Fatal("lost ordering or degradation flag")
			}
			ids = ids[1:]
		}
	}
}
