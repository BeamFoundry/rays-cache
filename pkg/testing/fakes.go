package testing

import (
	"context"
	"sync"
	"time"

	. "github.com/BeamFoundry/rays-cache/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
)

// FakeClock is a concurrency-safe deterministic [Clock] for testing TTL, TTI, jitter, and janitor sweeps.
type FakeClock struct {
	now time.Time
	mu  sync.RWMutex
}

// NewFakeClock creates a [FakeClock] starting at t (or a fixed epoch if t is zero).
func NewFakeClock(t time.Time) *FakeClock {
	if t.IsZero() {
		t = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	}
	return &FakeClock{now: t}
}

func (c *FakeClock) Now() time.Time {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.now
}

func (c *FakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func (c *FakeClock) Set(t time.Time) {
	c.mu.Lock()
	c.now = t
	c.mu.Unlock()
}

type fakeL2Record struct {
	expiry time.Time
	value  []byte
}

// FakeL2Store is an in-memory [L2Store] with deterministic TTL handling and error injection for unit tests.
type FakeL2Store struct {
	clock     Clock
	data      map[string]fakeL2Record
	gens      map[string]uint64
	getErr    Error
	setErr    Error
	delErr    Error
	genErr    Error
	closeErr  Error
	name      string
	getCalls  int
	setCalls  int
	delCalls  int
	mu        sync.RWMutex
	reportTTL bool
	closed    bool
}

// NewFakeL2Store creates a new in-memory [FakeL2Store].
func NewFakeL2Store(name string, clock Clock) *FakeL2Store {
	if name == "" {
		name = "fake:primary"
	}
	if clock == nil {
		clock = SystemClock{}
	}
	return &FakeL2Store{
		name:      name,
		clock:     clock,
		data:      make(map[string]fakeL2Record),
		gens:      make(map[string]uint64),
		reportTTL: true,
	}
}

func (s *FakeL2Store) Name() string { return s.name }

func (s *FakeL2Store) SetReportTTL(report bool) {
	s.mu.Lock()
	s.reportTTL = report
	s.mu.Unlock()
}

func (s *FakeL2Store) SetGetError(err Error) {
	s.mu.Lock()
	s.getErr = err
	s.mu.Unlock()
}

func (s *FakeL2Store) SetSetError(err Error) {
	s.mu.Lock()
	s.setErr = err
	s.mu.Unlock()
}

func (s *FakeL2Store) SetDeleteError(err Error) {
	s.mu.Lock()
	s.delErr = err
	s.mu.Unlock()
}

func (s *FakeL2Store) SetGenError(err Error) {
	s.mu.Lock()
	s.genErr = err
	s.mu.Unlock()
}

func (s *FakeL2Store) SetCloseError(err Error) {
	s.mu.Lock()
	s.closeErr = err
	s.mu.Unlock()
}

func (s *FakeL2Store) CallCounts() (gets, sets, dels int) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.getCalls, s.setCalls, s.delCalls
}

func (s *FakeL2Store) Closed() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.closed
}

func (s *FakeL2Store) Get(_ context.Context, key string) (Optional[L2Entry], Error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.getCalls++
	if s.getErr != nil {
		return OptionalEmpty[L2Entry](), s.getErr
	}
	rec, ok := s.data[key]
	if !ok {
		return OptionalEmpty[L2Entry](), nil
	}
	now := s.clock.Now()
	if !rec.expiry.IsZero() && !now.Before(rec.expiry) {
		delete(s.data, key)
		return OptionalEmpty[L2Entry](), nil
	}
	entry := L2Entry{Value: append([]byte(nil), rec.value...)}
	if s.reportTTL && !rec.expiry.IsZero() {
		entry.TTL = rec.expiry.Sub(now)
		entry.HasTTL = true
	}
	return OptionalOf(entry), nil
}

func (s *FakeL2Store) GetMany(_ context.Context, keys []string) (map[string]L2Entry, Error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.getCalls++
	if s.getErr != nil {
		return nil, s.getErr
	}
	now := s.clock.Now()
	out := make(map[string]L2Entry, len(keys))
	for _, k := range keys {
		rec, ok := s.data[k]
		if !ok {
			continue
		}
		if !rec.expiry.IsZero() && !now.Before(rec.expiry) {
			delete(s.data, k)
			continue
		}
		entry := L2Entry{Value: append([]byte(nil), rec.value...)}
		if s.reportTTL && !rec.expiry.IsZero() {
			entry.TTL = rec.expiry.Sub(now)
			entry.HasTTL = true
		}
		out[k] = entry
	}
	return out, nil
}

func (s *FakeL2Store) Set(_ context.Context, key string, value []byte, ttl time.Duration) Error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.setCalls++
	if s.setErr != nil {
		return s.setErr
	}
	var exp time.Time
	if ttl > 0 {
		exp = s.clock.Now().Add(ttl)
	}
	s.data[key] = fakeL2Record{value: append([]byte(nil), value...), expiry: exp}
	return nil
}

func (s *FakeL2Store) SetMany(_ context.Context, entries map[string][]byte, ttl time.Duration) Error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.setCalls++
	if s.setErr != nil {
		return s.setErr
	}
	var exp time.Time
	if ttl > 0 {
		exp = s.clock.Now().Add(ttl)
	}
	for k, v := range entries {
		s.data[k] = fakeL2Record{value: append([]byte(nil), v...), expiry: exp}
	}
	return nil
}

func (s *FakeL2Store) Delete(_ context.Context, keys ...string) Error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.delCalls++
	if s.delErr != nil {
		return s.delErr
	}
	for _, k := range keys {
		delete(s.data, k)
	}
	return nil
}

func (s *FakeL2Store) GetGeneration(_ context.Context, key string) (uint64, Error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.genErr != nil {
		return 0, s.genErr
	}
	return s.gens[key], nil
}

func (s *FakeL2Store) BumpGeneration(_ context.Context, key string) (uint64, Error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.genErr != nil {
		return 0, s.genErr
	}
	s.gens[key]++
	return s.gens[key], nil
}

func (s *FakeL2Store) Close() Error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	return s.closeErr
}

// RecordingInvalidationBus is an in-memory [InvalidationBus] for testing local broadcasts and peer fan-out.
type RecordingInvalidationBus struct {
	pubErr   Error
	subErr   Error
	closeErr Error
	events   []InvalidationEvent
	handlers []func(context.Context, *InvalidationEvent) Error
	mu       sync.Mutex
	fanOut   bool
	closed   bool
}

// NewRecordingInvalidationBus creates a [RecordingInvalidationBus].
// When fanOut is true, published events are immediately delivered to all subscribed handlers.
func NewRecordingInvalidationBus(fanOut bool) *RecordingInvalidationBus {
	return &RecordingInvalidationBus{fanOut: fanOut}
}

func (b *RecordingInvalidationBus) SetPublishError(err Error) {
	b.mu.Lock()
	b.pubErr = err
	b.mu.Unlock()
}

func (b *RecordingInvalidationBus) SetSubscribeError(err Error) {
	b.mu.Lock()
	b.subErr = err
	b.mu.Unlock()
}

func (b *RecordingInvalidationBus) SetCloseError(err Error) {
	b.mu.Lock()
	b.closeErr = err
	b.mu.Unlock()
}

func (b *RecordingInvalidationBus) Closed() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.closed
}

func (b *RecordingInvalidationBus) Close() Error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
	b.handlers = nil
	return b.closeErr
}

func (b *RecordingInvalidationBus) Publish(ctx context.Context, event *InvalidationEvent) Error {
	b.mu.Lock()
	if b.pubErr != nil {
		err := b.pubErr
		b.mu.Unlock()
		return err
	}
	b.events = append(b.events, *event)
	handlers := append([]func(context.Context, *InvalidationEvent) Error(nil), b.handlers...)
	fanOut := b.fanOut
	b.mu.Unlock()

	if fanOut {
		for _, h := range handlers {
			if err := h(ctx, event); err != nil {
				return err
			}
		}
	}
	return nil
}

func (b *RecordingInvalidationBus) Subscribe(handler func(context.Context, *InvalidationEvent) Error) Error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.subErr != nil {
		return b.subErr
	}
	b.handlers = append(b.handlers, handler)
	return nil
}

func (b *RecordingInvalidationBus) Events() []InvalidationEvent {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]InvalidationEvent(nil), b.events...)
}

func (b *RecordingInvalidationBus) Reset() {
	b.mu.Lock()
	b.events = nil
	b.mu.Unlock()
}

// RecordingEventListener captures all [CacheEvent] callbacks for assertions.
type RecordingEventListener struct {
	Hits     []CacheEvent
	Misses   []CacheEvent
	Sets     []CacheEvent
	Evicts   []CacheEvent
	Deletes  []CacheEvent
	Clears   []CacheEvent
	L2Errors []CacheEvent
	mu       sync.Mutex
}

func (l *RecordingEventListener) OnHit(_ context.Context, ev *CacheEvent) {
	l.mu.Lock()
	l.Hits = append(l.Hits, *ev)
	l.mu.Unlock()
}

func (l *RecordingEventListener) OnMiss(_ context.Context, ev *CacheEvent) {
	l.mu.Lock()
	l.Misses = append(l.Misses, *ev)
	l.mu.Unlock()
}

func (l *RecordingEventListener) OnSet(_ context.Context, ev *CacheEvent) {
	l.mu.Lock()
	l.Sets = append(l.Sets, *ev)
	l.mu.Unlock()
}

func (l *RecordingEventListener) OnEvict(_ context.Context, ev *CacheEvent) {
	l.mu.Lock()
	l.Evicts = append(l.Evicts, *ev)
	l.mu.Unlock()
}

func (l *RecordingEventListener) OnDelete(_ context.Context, ev *CacheEvent) {
	l.mu.Lock()
	l.Deletes = append(l.Deletes, *ev)
	l.mu.Unlock()
}

func (l *RecordingEventListener) OnClear(_ context.Context, ev *CacheEvent) {
	l.mu.Lock()
	l.Clears = append(l.Clears, *ev)
	l.mu.Unlock()
}

func (l *RecordingEventListener) OnL2Error(_ context.Context, ev *CacheEvent) {
	l.mu.Lock()
	l.L2Errors = append(l.L2Errors, *ev)
	l.mu.Unlock()
}
