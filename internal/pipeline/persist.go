package pipeline

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/Kayinamura-Karimba-Geofrey/FADE/internal/obs"
)

const (
	persistQueueSize = 20000
	persistBatchSize = 500
	persistFlush     = 200 * time.Millisecond
	spoolMaxBytes    = 1 << 30 // 1 GiB
	spoolFile        = "decisions.ndjson"
)

// Publisher publishes decisions to the txn.decisions topic.
type Publisher interface {
	PublishDecisions(ctx context.Context, batch []*StoredDecision) error
}

// AsyncPersister batches decisions into Postgres and publishes them to Kafka.
// The response path reserves a queue slot without waiting on Postgres.
type AsyncPersister struct {
	queue     chan *StoredDecision
	slots     chan struct{}
	store     Store
	publisher Publisher
	spoolDir  string
	logger    *slog.Logger
	metrics   *obs.Metrics

	spoolMu sync.Mutex
	stop    chan struct{}
	done    sync.WaitGroup
}

// NewAsyncPersister builds the writer. store may be nil (decisions dropped
// after publishing); spoolDir empty disables disk spooling.
func NewAsyncPersister(store Store, publisher Publisher, spoolDir string, logger *slog.Logger, metrics *obs.Metrics) *AsyncPersister {
	if logger == nil {
		logger = slog.Default()
	}
	return &AsyncPersister{
		queue: make(chan *StoredDecision, persistQueueSize), slots: make(chan struct{}, persistQueueSize), store: store,
		publisher: publisher, spoolDir: spoolDir, logger: logger, metrics: metrics, stop: make(chan struct{}),
	}
}

// Reserve prevents a full queue from dropping decisions after feature state changes.
func (a *AsyncPersister) Reserve() bool {
	select {
	case a.slots <- struct{}{}:
		return true
	default:
		return false
	}
}

// Finish implements DecisionSink.
func (a *AsyncPersister) Finish(decision *StoredDecision) {
	if decision == nil {
		<-a.slots
		return
	}
	a.queue <- decision
	a.setQueueDepth(len(a.queue))
}

// Start launches the batching worker. Close stops it after HTTP shutdown.
// The server context can be cancelled while requests are still completing.
func (a *AsyncPersister) Start(ctx context.Context) {
	a.done.Add(1)
	go a.run(context.WithoutCancel(ctx))
}

// Close flushes remaining decisions (best effort) and waits for the worker.
func (a *AsyncPersister) Close() {
	close(a.stop)
	a.done.Wait()
}

func (a *AsyncPersister) run(ctx context.Context) {
	defer a.done.Done()
	ticker := time.NewTicker(persistFlush)
	defer ticker.Stop()
	batch := make([]*StoredDecision, 0, persistBatchSize)
	input := (<-chan *StoredDecision)(a.queue)
	flush := func() {
		if len(batch) == 0 {
			return
		}
		if a.flush(ctx, batch) {
			clear(batch)
			batch = batch[:0]
			input = a.queue
		} else {
			// Retain this batch and stop consuming until a retry persists it.
			input = nil
		}
	}
	for {
		select {
		case <-a.stop:
			for flush(); input != nil && len(a.queue) > 0; flush() {
				for len(batch) < persistBatchSize && len(a.queue) > 0 {
					batch = append(batch, <-a.queue)
					<-a.slots
				}
			}
			if remaining := len(batch) + len(a.queue); remaining > 0 {
				a.logger.Error("shutdown could not persist decisions", "count", remaining)
				a.reportBatch("dropped")
			}
			a.setQueueDepth(0)
			return
		case rec := <-input:
			<-a.slots
			batch = append(batch, rec)
			a.setQueueDepth(len(a.queue))
			if len(batch) >= persistBatchSize {
				flush()
			}
		case <-ticker.C:
			if err := a.drainSpool(ctx); err != nil {
				a.logger.Warn("spool drain failed", "error", err)
			}
			flush()
		}
	}
}

func (a *AsyncPersister) flush(ctx context.Context, batch []*StoredDecision) bool {
	if a.store != nil {
		writeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := a.store.WriteDecisions(writeCtx, batch)
		cancel()
		if err != nil {
			if spoolErr := a.spool(batch); spoolErr != nil {
				a.logger.Error("decision batch could not be stored or spooled",
					"database_error", err, "spool_error", spoolErr, "count", len(batch))
				a.reportBatch("retrying")
				return false
			}
			a.reportBatch("spooled")
		} else {
			a.reportBatch("ok")
		}
	} else {
		a.reportBatch("dropped")
	}
	if a.publisher != nil {
		pubCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		if err := a.publisher.PublishDecisions(pubCtx, batch); err != nil {
			a.logger.Warn("decision publish failed", "error", err)
		}
	}
	return true
}

func (a *AsyncPersister) spoolPath() string {
	return filepath.Join(a.spoolDir, spoolFile)
}

func (a *AsyncPersister) spool(batch []*StoredDecision) error {
	if a.spoolDir == "" {
		return errors.New("decision spool is disabled")
	}
	if err := os.MkdirAll(a.spoolDir, 0o750); err != nil {
		return err
	}
	var data bytes.Buffer
	// Separate new records from an incomplete last line left by a crash.
	data.WriteByte('\n')
	enc := json.NewEncoder(&data)
	for _, rec := range batch {
		if err := enc.Encode(rec); err != nil {
			return err
		}
	}
	a.spoolMu.Lock()
	defer a.spoolMu.Unlock()
	path := a.spoolPath()
	if st, err := os.Stat(path); err == nil && st.Size() >= spoolMaxBytes {
		switch _, err := os.Stat(path + ".1"); {
		case err == nil:
			return errors.New("decision spool is full")
		case !errors.Is(err, os.ErrNotExist):
			return err
		}
		if err := os.Rename(path, path+".1"); err != nil {
			return err
		}
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o640)
	if err != nil {
		return err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return err
	}
	if _, err := f.Write(data.Bytes()); err != nil {
		return errors.Join(err, f.Truncate(st.Size()))
	}
	if err := f.Sync(); err != nil {
		return err
	}
	dir, err := os.Open(a.spoolDir)
	if err != nil {
		return err
	}
	defer dir.Close()
	if err := dir.Sync(); err != nil {
		return err
	}
	a.reportSpool()
	return nil
}

type spoolRecord struct {
	Decision             *Decision       `json:"decision"`
	AccountID            string          `json:"account_id"`
	RecipientID          string          `json:"recipient_id,omitempty"`
	Amount               int64           `json:"amount"`
	TxnType              string          `json:"txn_type"`
	EventTime            time.Time       `json:"event_time"`
	LatencyUS            int64           `json:"latency_us"`
	SnapshotID           string          `json:"snapshot_id,omitempty"`
	Provenance           Provenance      `json:"provenance"`
	ExplainSchemaVersion int             `json:"explain_schema_version,omitempty"`
	InputEvent           json.RawMessage `json:"input_event,omitempty"`
}

func (rec *StoredDecision) MarshalJSON() ([]byte, error) {
	if rec.Decision == nil {
		return nil, errors.New("missing decision in spool record")
	}
	return json.Marshal(spoolRecord{
		Decision: rec.Decision, AccountID: rec.AccountID, RecipientID: rec.RecipientID,
		Amount: rec.Amount, TxnType: rec.TxnType, EventTime: rec.EventTime, LatencyUS: rec.LatencyUS,
		SnapshotID: rec.Decision.SnapshotID, Provenance: rec.Decision.Provenance,
		ExplainSchemaVersion: rec.Decision.ExplainSchemaVersion, InputEvent: rec.Decision.InputEvent,
	})
}

func (rec *StoredDecision) UnmarshalJSON(raw []byte) error {
	var s spoolRecord
	if err := json.Unmarshal(raw, &s); err != nil {
		return err
	}
	rec.Decision = s.Decision
	rec.AccountID, rec.RecipientID, rec.Amount = s.AccountID, s.RecipientID, s.Amount
	rec.TxnType, rec.EventTime, rec.LatencyUS = s.TxnType, s.EventTime, s.LatencyUS
	if rec.Decision != nil {
		rec.Decision.AccountID = s.AccountID
		rec.Decision.RecipientID = s.RecipientID
		rec.Decision.Amount = s.Amount
		rec.Decision.TxnType = s.TxnType
		rec.Decision.EventTime = s.EventTime
		rec.Decision.LatencyUS = s.LatencyUS
		rec.Decision.SnapshotID = s.SnapshotID
		rec.Decision.Provenance = s.Provenance
		rec.Decision.ExplainSchemaVersion = s.ExplainSchemaVersion
		rec.Decision.InputEvent = s.InputEvent
	}
	return nil
}

func (a *AsyncPersister) drainSpool(ctx context.Context) error {
	if a.store == nil || a.spoolDir == "" {
		return nil
	}
	a.spoolMu.Lock()
	defer a.spoolMu.Unlock()
	defer a.reportSpool()
	for _, path := range []string{a.spoolPath() + ".1", a.spoolPath()} {
		if err := a.drainSegment(ctx, path); err != nil {
			return fmt.Errorf("drain %s: %w", filepath.Base(path), err)
		}
	}
	return nil
}

func (a *AsyncPersister) drainSegment(ctx context.Context, path string) error {
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 16<<20)
	batch := make([]*StoredDecision, 0, persistBatchSize)
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		writeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		if err := a.store.WriteDecisions(writeCtx, batch); err != nil {
			return err
		}
		batch = batch[:0]
		return nil
	}
	corrupt := false
	for sc.Scan() {
		var rec StoredDecision
		if len(sc.Bytes()) == 0 {
			continue
		}
		if err := json.Unmarshal(sc.Bytes(), &rec); err != nil || rec.Decision == nil || rec.Decision.DecisionID == "" {
			a.logger.Error("invalid decision spool record", "error", err, "segment", filepath.Base(path))
			corrupt = true
			a.reportBatch("corrupt")
			continue
		}
		batch = append(batch, &rec)
		if len(batch) >= persistBatchSize {
			if err := flush(); err != nil {
				a.reportBatch("error")
				return err
			}
		}
	}
	if err := sc.Err(); err != nil {
		return err
	}
	if err := flush(); err != nil {
		a.reportBatch("error")
		return err
	}
	_ = f.Close()
	if corrupt {
		// Keep the original segment for reconciliation after draining valid records.
		target := path + ".corrupt-" + NewDecisionID(time.Now())
		if err := os.Rename(path, target); err != nil {
			return err
		}
		a.logger.Error("spool segment quarantined for reconciliation", "segment", filepath.Base(target))
		return nil
	}
	if err := os.Remove(path); err != nil {
		return err
	}
	a.reportBatch("ok")
	a.logger.Info("decision spool drained", "segment", filepath.Base(path))
	return nil
}

func (a *AsyncPersister) spoolSize() int64 {
	if a.spoolDir == "" {
		return 0
	}
	var total int64
	for _, path := range []string{a.spoolPath() + ".1", a.spoolPath()} {
		if st, err := os.Stat(path); err == nil {
			total += st.Size()
		}
	}
	return total
}

func (a *AsyncPersister) reportSpool() {
	if a.metrics != nil {
		a.metrics.SpoolBytes.Set(float64(a.spoolSize()))
	}
}

func (a *AsyncPersister) setQueueDepth(n int) {
	if a.metrics != nil {
		a.metrics.PersistQueueDepth.Set(float64(n))
	}
}

func (a *AsyncPersister) reportBatch(result string) {
	if a.metrics != nil {
		a.metrics.PersistBatches.WithLabelValues(result).Inc()
	}
}
