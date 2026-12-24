package cache

import (
	"context"
	"slices"
	"sync"
	"time"

	. "github.com/BeamFoundry/rays-cache/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
)

type pendingWrite struct {
	expiresAt  time.Time
	fullKey    string
	encodedKey string
	value      []byte
	notify     bool
}

type writeBehindQueue struct {
	store     L2Store
	clock     Clock
	onError   func(context.Context, string, Error)
	onFlushed func(context.Context, []string)
	cond      *sync.Cond
	pending   map[string]pendingWrite
	inflight  map[string]int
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
	clock Clock,
	cfg WriteBehindConfig,
	onError func(context.Context, string, Error),
	onFlushed func(context.Context, []string),
) *writeBehindQueue {
	q := &writeBehindQueue{
		store:     store,
		clock:     clock,
		onError:   onError,
		onFlushed: onFlushed,
		pending:   make(map[string]pendingWrite, cfg.BufferSize),
		inflight:  make(map[string]int),
		order:     make([]string, 0, cfg.BufferSize),
		flushCh:   make(chan struct{}, 1),
		stopCh:    make(chan struct{}),
		doneCh:    make(chan struct{}),
		interval:  cfg.FlushInterval,
		maxBuffer: cfg.BufferSize,
		batchSize: cfg.BatchSize,
	}
	q.cond = sync.NewCond(&q.mu)
	go q.run()
	return q
}

func (q *writeBehindQueue) Enqueue(fullKey, encodedKey string, value []byte, ttl time.Duration, notify bool) {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return
	}
	copied := make([]byte, len(value))
	copy(copied, value)

	var expiresAt time.Time
	if ttl > 0 {
		expiresAt = q.clock.Now().Add(ttl)
	}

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
		fullKey:    fullKey,
		encodedKey: encodedKey,
		value:      copied,
		expiresAt:  expiresAt,
		notify:     notify,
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

// CancelByEncoded removes any queued pending Sets for encodedKeys and waits for any
// already-drained writes touching those keys to finish on L2 before returning, preventing
// out-of-order write-behind flushes from resurrecting deleted keys.
func (q *writeBehindQueue) CancelByEncoded(encodedKeys ...string) {
	if len(encodedKeys) == 0 {
		return
	}
	targets := make(map[string]struct{}, len(encodedKeys))
	for _, ek := range encodedKeys {
		targets[ek] = struct{}{}
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	q.order = slices.DeleteFunc(q.order, func(fk string) bool {
		pw := q.pending[fk]
		if _, match := targets[pw.encodedKey]; match {
			delete(q.pending, fk)
			return true
		}
		return false
	})

	for q.hasInflightLocked(targets) {
		q.cond.Wait()
	}
}

func (q *writeBehindQueue) hasInflightLocked(targets map[string]struct{}) bool {
	for ek := range targets {
		if q.inflight[ek] > 0 {
			return true
		}
	}
	return false
}

// CancelAll discards all queued pending Sets and waits for any in-flight L2 batch
// to complete (invoked prior to synchronous L2 Clear).
func (q *writeBehindQueue) CancelAll() {
	q.mu.Lock()
	defer q.mu.Unlock()
	clear(q.pending)
	q.order = q.order[:0]
	for len(q.inflight) > 0 {
		q.cond.Wait()
	}
}

// Flush synchronously writes all currently buffered entries to L2.
func (q *writeBehindQueue) Flush(ctx context.Context) {
	for {
		batch := q.drainBatch()
		if len(batch) == 0 {
			return
		}
		q.flushBatch(ctx, batch)
		q.finishBatch(batch)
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
			q.inflight[pw.encodedKey]++
			batch = append(batch, pw)
		}
	}
	return batch
}

func (q *writeBehindQueue) finishBatch(batch []pendingWrite) {
	q.mu.Lock()
	for _, item := range batch {
		q.inflight[item.encodedKey]--
		if q.inflight[item.encodedKey] == 0 {
			delete(q.inflight, item.encodedKey)
		}
	}
	q.cond.Broadcast()
	q.mu.Unlock()
}

func (q *writeBehindQueue) flushBatch(ctx context.Context, batch []pendingWrite) {
	type ttlBucket struct {
		entries     map[string][]byte
		encodedSeen map[string]struct{}
		notifyKeys  []string
	}
	now := q.clock.Now()
	byTTL := make(map[time.Duration]*ttlBucket)
	for _, item := range batch {
		var rem time.Duration
		if !item.expiresAt.IsZero() {
			rem = item.expiresAt.Sub(now)
			if rem <= 0 {
				continue
			}
		}
		bucket := byTTL[rem]
		if bucket == nil {
			bucket = &ttlBucket{
				entries:     make(map[string][]byte),
				encodedSeen: make(map[string]struct{}),
			}
			byTTL[rem] = bucket
		}
		bucket.entries[item.fullKey] = item.value
		if item.notify {
			if _, dup := bucket.encodedSeen[item.encodedKey]; !dup {
				bucket.encodedSeen[item.encodedKey] = struct{}{}
				bucket.notifyKeys = append(bucket.notifyKeys, item.encodedKey)
			}
		}
	}
	for ttl, bucket := range byTTL {
		if err := q.store.SetMany(ctx, bucket.entries, ttl); err != nil {
			if q.onError != nil {
				q.onError(ctx, "", err)
			}
			continue
		}
		if len(bucket.notifyKeys) > 0 && q.onFlushed != nil {
			q.onFlushed(ctx, bucket.notifyKeys)
		}
	}
}
