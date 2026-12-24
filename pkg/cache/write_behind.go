package cache

import (
	"context"
	"sync"
	"time"

	. "github.com/BeamFoundry/rays-cache/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
)

type pendingWrite struct {
	fullKey string
	value   []byte
	ttl     time.Duration
}

type writeBehindQueue struct {
	store     L2Store
	onError   func(context.Context, string, Error)
	pending   map[string]pendingWrite
	flushCh   chan struct{}
	stopCh    chan struct{}
	doneCh    chan struct{}
	order     []string
	interval  time.Duration
	maxBuffer int
	batchSize int
	mu        sync.Mutex
	closed    bool
}

func newWriteBehindQueue(
	store L2Store,
	cfg WriteBehindConfig,
	onError func(context.Context, string, Error),
) *writeBehindQueue {
	q := &writeBehindQueue{
		store:     store,
		onError:   onError,
		pending:   make(map[string]pendingWrite, cfg.BufferSize),
		order:     make([]string, 0, cfg.BufferSize),
		flushCh:   make(chan struct{}, 1),
		stopCh:    make(chan struct{}),
		doneCh:    make(chan struct{}),
		interval:  cfg.FlushInterval,
		maxBuffer: cfg.BufferSize,
		batchSize: cfg.BatchSize,
	}
	go q.run()
	return q
}

func (q *writeBehindQueue) Enqueue(fullKey string, value []byte, ttl time.Duration) {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return
	}
	copied := make([]byte, len(value))
	copy(copied, value)

	if _, exists := q.pending[fullKey]; !exists {
		if len(q.order) >= q.maxBuffer {
			// Evict oldest queued write if buffer is saturated.
			oldest := q.order[0]
			q.order = q.order[1:]
			delete(q.pending, oldest)
		}
		q.order = append(q.order, fullKey)
	}
	q.pending[fullKey] = pendingWrite{
		fullKey: fullKey,
		value:   copied,
		ttl:     ttl,
	}
	shouldSignal := len(q.order) >= q.batchSize
	q.mu.Unlock()

	if shouldSignal {
		select {
		case q.flushCh <- struct{}{}:
		default:
		}
	}
}

// Cancel removes any queued pending Set for fullKeys to prevent out-of-order write-behind
// flushes from resurrecting deleted keys in L2.
func (q *writeBehindQueue) Cancel(fullKeys ...string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, k := range fullKeys {
		delete(q.pending, k)
	}
}

// CancelAll discards all queued pending Sets (invoked prior to synchronous L2 Clear).
func (q *writeBehindQueue) CancelAll() {
	q.mu.Lock()
	defer q.mu.Unlock()
	clear(q.pending)
	q.order = q.order[:0]
}

// Flush synchronously writes all currently buffered entries to L2.
func (q *writeBehindQueue) Flush(ctx context.Context) {
	for {
		batch := q.drainBatch()
		if len(batch) == 0 {
			return
		}
		q.flushBatch(ctx, batch)
	}
}

// Close stops the background worker and flushes all remaining buffered entries.
func (q *writeBehindQueue) Close() {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return
	}
	q.closed = true
	close(q.stopCh)
	q.mu.Unlock()
	<-q.doneCh
}

func (q *writeBehindQueue) run() {
	defer close(q.doneCh)
	ticker := time.NewTicker(q.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			q.Flush(context.Background())
		case <-q.flushCh:
			q.Flush(context.Background())
		case <-q.stopCh:
			q.Flush(context.Background())
			return
		}
	}
}

func (q *writeBehindQueue) drainBatch() []pendingWrite {
	q.mu.Lock()
	defer q.mu.Unlock()

	if len(q.order) == 0 {
		return nil
	}
	batch := make([]pendingWrite, 0, min(q.batchSize, len(q.order)))
	for len(q.order) > 0 && len(batch) < q.batchSize {
		k := q.order[0]
		q.order = q.order[1:]
		if pw, ok := q.pending[k]; ok {
			delete(q.pending, k)
			batch = append(batch, pw)
		}
	}
	return batch
}

func (q *writeBehindQueue) flushBatch(ctx context.Context, batch []pendingWrite) {
	// Group by TTL so homogeneous batches use a single L2 SetMany call.
	byTTL := make(map[time.Duration]map[string][]byte)
	for _, item := range batch {
		group := byTTL[item.ttl]
		if group == nil {
			group = make(map[string][]byte)
			byTTL[item.ttl] = group
		}
		group[item.fullKey] = item.value
	}
	for ttl, entries := range byTTL {
		if err := q.store.SetMany(ctx, entries, ttl); err != nil && q.onError != nil {
			q.onError(ctx, "", err)
		}
	}
}
