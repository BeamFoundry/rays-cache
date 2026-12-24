package eviction

import (
	"fmt"
	"hash/fnv"
	"time"

	. "github.com/BeamFoundry/rays-cache/pkg/core"
)

const (
	cmSketchRows      = 4
	cmMinWidth        = 16
	cmMaxCount        = 15
	cmResetMultiplier = 10
	s3SmallDivisor    = 10
	s3MaxFreq         = 3
)

var cmSeeds = [cmSketchRows]uint64{
	0x9e3779b97f4a7c15,
	0xbf58476d1ce4e5b9,
	0x94d049bb133111eb,
	0xd6e8feb86659fd93,
}

type countMinSketch[K comparable] struct {
	doorkeeper map[uint64]struct{}
	rows       [cmSketchRows][]uint8
	mask       uint64
	sampleSize int
	additions  int
}

func newCountMinSketch[K comparable](capacity int) *countMinSketch[K] {
	width := uint64(cmMinWidth)
	target := uint64(max(capacity, cmMinWidth))
	for width < target {
		width <<= 1
	}
	s := &countMinSketch[K]{
		doorkeeper: make(map[uint64]struct{}, width),
		mask:       width - 1,
		sampleSize: int(width) * cmResetMultiplier,
	}
	for i := range cmSketchRows {
		s.rows[i] = make([]uint8, width)
	}
	return s
}

func (s *countMinSketch[K]) increment(key K) {
	h := hashKey(key)
	if _, seen := s.doorkeeper[h]; !seen {
		s.doorkeeper[h] = struct{}{}
	} else {
		for i := range cmSketchRows {
			idx := mixHash(h, cmSeeds[i]) & s.mask
			if s.rows[i][idx] < cmMaxCount {
				s.rows[i][idx]++
			}
		}
	}
	s.additions++
	if s.additions >= s.sampleSize {
		s.reset()
	}
}

func (s *countMinSketch[K]) estimate(key K) uint8 {
	h := hashKey(key)
	minVal := uint8(cmMaxCount)
	for i := range cmSketchRows {
		idx := mixHash(h, cmSeeds[i]) & s.mask
		if s.rows[i][idx] < minVal {
			minVal = s.rows[i][idx]
		}
	}
	if _, seen := s.doorkeeper[h]; seen {
		return minVal + 1
	}
	return minVal
}

func (s *countMinSketch[K]) reset() {
	for i := range cmSketchRows {
		for j, v := range s.rows[i] {
			s.rows[i][j] = v >> 1
		}
	}
	clear(s.doorkeeper)
	s.additions >>= 1
}

func (s *countMinSketch[K]) clear() {
	for i := range cmSketchRows {
		clear(s.rows[i])
	}
	clear(s.doorkeeper)
	s.additions = 0
}

func mixHash(h, seed uint64) uint64 {
	x := h ^ seed
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func hashKey[K comparable](key K) uint64 {
	h := fnv.New64a()
	switch v := any(key).(type) {
	case string:
		//nolint:errcheck // fnv.Hash.Write never returns an error
		_, _ = h.Write([]byte(v))
		return h.Sum64()
	case int:
		return mixHash(uint64(v), cmSeeds[0]) //nolint:gosec // G115: bit-pattern hash of signed integer key
	case int64:
		return mixHash(uint64(v), cmSeeds[0]) //nolint:gosec // G115: bit-pattern hash of signed integer key
	case uint:
		return mixHash(uint64(v), cmSeeds[0])
	case uint64:
		return mixHash(v, cmSeeds[0])
	default:
		_, _ = fmt.Fprint(h, key)
		return h.Sum64()
	}
}

type wtinySegment uint8

const (
	wtinyWindow wtinySegment = iota
	wtinyProbation
	wtinyProtected
)

type wtinyEntry[K comparable] struct {
	node *listNode[K]
	seg  wtinySegment
}

type wtinyLFUPolicy[K comparable] struct {
	sketch       *countMinSketch[K]
	entries      map[K]*wtinyEntry[K]
	window       linkedList[K]
	probation    linkedList[K]
	protected    linkedList[K]
	windowCap    int
	mainCap      int
	protectedCap int
	dynamic      bool
}

// NewWTinyLFU creates a Window-TinyLFU eviction policy combining a 1% window LRU,
// a 4-bit Count-Min Sketch admission filter with doorkeeper, and an SLRU main cache.
// When capacity <= 0 (cost-only caches), segment limits scale dynamically with resident count.
func NewWTinyLFU[K comparable](capacity int) EvictionPolicy[K] {
	dynamic := capacity <= 0
	c := max(capacity, 1)
	winCap := 0
	mainCap := 0
	protCap := 0
	if !dynamic && c >= 2 {
		winCap = max(c/100, 1)
		mainCap = max(c-winCap, 1)
		protCap = max((mainCap*slruProtectedPct)/100, 1)
	}
	return &wtinyLFUPolicy[K]{
		sketch:       newCountMinSketch[K](c),
		entries:      make(map[K]*wtinyEntry[K], max(capacity, 0)),
		windowCap:    winCap,
		mainCap:      mainCap,
		protectedCap: protCap,
		dynamic:      dynamic,
	}
}

func (p *wtinyLFUPolicy[K]) effectiveCaps() (winCap, mainCap, protCap int) {
	if !p.dynamic {
		return p.windowCap, p.mainCap, p.protectedCap
	}
	c := p.Len()
	if c < 2 {
		return 0, 0, 0
	}
	winCap = max(c/100, 1)
	mainCap = max(c-winCap, 1)
	protCap = max((mainCap*slruProtectedPct)/100, 1)
	return winCap, mainCap, protCap
}

func (p *wtinyLFUPolicy[K]) Name() string { return EvictionPolicies.W_TINYLFU.String() }

func (p *wtinyLFUPolicy[K]) OnAdd(key K, _ int64, _ time.Time) {
	if _, ok := p.entries[key]; ok {
		p.OnAccess(key)
		return
	}
	p.sketch.increment(key)
	n := &listNode[K]{key: key}
	p.window.pushFront(n)
	p.entries[key] = &wtinyEntry[K]{node: n, seg: wtinyWindow}
	// During warm-up before main is full, promote window overflow directly into probation.
	winCap, mainCap, _ := p.effectiveCaps()
	if winCap > 0 && p.window.size > winCap && p.probation.size+p.protected.size < mainCap {
		overflow := p.window.tail
		p.window.unlink(overflow)
		p.probation.pushFront(overflow)
		p.entries[overflow.key].seg = wtinyProbation
	}
}

func (p *wtinyLFUPolicy[K]) OnAccess(key K) {
	p.sketch.increment(key)
	e, ok := p.entries[key]
	if !ok {
		return
	}
	switch e.seg {
	case wtinyWindow:
		p.window.moveToFront(e.node)
	case wtinyProbation:
		p.probation.unlink(e.node)
		p.protected.pushFront(e.node)
		e.seg = wtinyProtected
		_, _, protCap := p.effectiveCaps()
		if protCap > 0 && p.protected.size > protCap {
			demoted := p.protected.tail
			p.protected.unlink(demoted)
			p.probation.pushFront(demoted)
			p.entries[demoted.key].seg = wtinyProbation
		}
	case wtinyProtected:
		p.protected.moveToFront(e.node)
	}
}

func (p *wtinyLFUPolicy[K]) OnUpdate(key K, _ int64, _ time.Time) {
	p.OnAccess(key)
}

func (p *wtinyLFUPolicy[K]) OnRemove(key K) {
	e, ok := p.entries[key]
	if !ok {
		return
	}
	switch e.seg {
	case wtinyWindow:
		p.window.unlink(e.node)
	case wtinyProbation:
		p.probation.unlink(e.node)
	case wtinyProtected:
		p.protected.unlink(e.node)
	}
	delete(p.entries, key)
}

func (p *wtinyLFUPolicy[K]) Evict() (K, bool) {
	var zero K
	if p.Len() == 0 {
		return zero, false
	}

	// If window exceeds its budget (or in cost-only dynamic mode with both window and main populated),
	// pit window's tail candidate against main's victim via TinyLFU sketch.
	winCap, _, _ := p.effectiveCaps()
	if p.window.size > winCap || (p.dynamic && p.window.size > 0 && (p.probation.size > 0 || p.protected.size > 0)) {
		candidate := p.window.tail
		mainVictim := p.probation.tail
		victimInProtected := false
		if mainVictim == nil {
			mainVictim = p.protected.tail
			victimInProtected = mainVictim != nil
		}
		if mainVictim == nil {
			p.window.unlink(candidate)
			delete(p.entries, candidate.key)
			return candidate.key, true
		}

		// TinyLFU admission filter: admit candidate to probation only if estimated frequency beats main victim.
		if p.sketch.estimate(candidate.key) > p.sketch.estimate(mainVictim.key) {
			p.window.unlink(candidate)
			p.probation.pushFront(candidate)
			p.entries[candidate.key].seg = wtinyProbation
			if victimInProtected {
				p.protected.unlink(mainVictim)
			} else {
				p.probation.unlink(mainVictim)
			}
			delete(p.entries, mainVictim.key)
			return mainVictim.key, true
		}

		// Candidate lost the frequency duel: evict candidate directly from window.
		p.window.unlink(candidate)
		delete(p.entries, candidate.key)
		return candidate.key, true
	}

	return p.evictFromWindowOrMain(), true
}

func (p *wtinyLFUPolicy[K]) evictFromWindowOrMain() K {
	if p.probation.size > 0 {
		victim := p.probation.tail
		p.probation.unlink(victim)
		delete(p.entries, victim.key)
		return victim.key
	}
	if p.protected.size > 0 {
		victim := p.protected.tail
		p.protected.unlink(victim)
		delete(p.entries, victim.key)
		return victim.key
	}
	victim := p.window.tail
	p.window.unlink(victim)
	delete(p.entries, victim.key)
	return victim.key
}

func (p *wtinyLFUPolicy[K]) Len() int {
	return p.window.size + p.probation.size + p.protected.size
}

func (p *wtinyLFUPolicy[K]) Clear() {
	clear(p.entries)
	p.window.clear()
	p.probation.clear()
	p.protected.clear()
	p.sketch.clear()
}

type s3QueueKind uint8

const (
	s3Small s3QueueKind = iota
	s3Main
	s3Ghost
)

type s3Entry[K comparable] struct {
	node *listNode[K]
	kind s3QueueKind
	freq uint8
}

type s3FIFOPolicy[K comparable] struct {
	entries  map[K]*s3Entry[K]
	small    linkedList[K]
	main     linkedList[K]
	ghost    linkedList[K]
	capacity int
	smallCap int
}

// NewS3FIFO creates an S3-FIFO eviction policy (Small/Main/Ghost FIFO queues with 2-bit
// frequency counters and zero list reordering on cache hits).
func NewS3FIFO[K comparable](capacity int) EvictionPolicy[K] {
	c := max(capacity, 1)
	smallCap := 0
	if c >= 2 {
		smallCap = max(c/s3SmallDivisor, 1)
	}
	return &s3FIFOPolicy[K]{
		entries:  make(map[K]*s3Entry[K], c),
		capacity: c,
		smallCap: smallCap,
	}
}

func (p *s3FIFOPolicy[K]) Name() string { return EvictionPolicies.S3_FIFO.String() }

func (p *s3FIFOPolicy[K]) OnAdd(key K, _ int64, _ time.Time) {
	if existing, ok := p.entries[key]; ok {
		if existing.kind == s3Ghost {
			p.ghost.unlink(existing.node)
			p.main.pushFront(existing.node)
			existing.kind = s3Main
			existing.freq = 0
			return
		}
		if existing.freq < s3MaxFreq {
			existing.freq++
		}
		return
	}
	n := &listNode[K]{key: key}
	p.small.pushFront(n)
	p.entries[key] = &s3Entry[K]{node: n, kind: s3Small}
}

func (p *s3FIFOPolicy[K]) OnAccess(key K) {
	if e, ok := p.entries[key]; ok && e.kind != s3Ghost && e.freq < s3MaxFreq {
		e.freq++
	}
}

func (p *s3FIFOPolicy[K]) OnUpdate(key K, _ int64, _ time.Time) {
	p.OnAccess(key)
}

func (p *s3FIFOPolicy[K]) OnRemove(key K) {
	e, ok := p.entries[key]
	if !ok {
		return
	}
	switch e.kind {
	case s3Small:
		p.small.unlink(e.node)
	case s3Main:
		p.main.unlink(e.node)
	case s3Ghost:
		p.ghost.unlink(e.node)
	}
	delete(p.entries, key)
}

func (p *s3FIFOPolicy[K]) Evict() (K, bool) {
	var zero K
	if p.small.size == 0 && p.main.size == 0 {
		return zero, false
	}
	for {
		if p.small.size > p.smallCap || p.main.size == 0 {
			o := p.small.tail
			e := p.entries[o.key]
			p.small.unlink(o)
			if e.freq > 0 {
				e.freq = 0
				p.main.pushFront(o)
				e.kind = s3Main
				continue
			}
			p.ghost.pushFront(o)
			e.kind = s3Ghost
			for p.ghost.size > p.capacity {
				old := p.ghost.tail
				p.ghost.unlink(old)
				delete(p.entries, old.key)
			}
			return o.key, true
		}

		o := p.main.tail
		e := p.entries[o.key]
		p.main.unlink(o)
		if e.freq > 0 {
			e.freq--
			p.main.pushFront(o)
			continue
		}
		delete(p.entries, o.key)
		return o.key, true
	}
}

func (p *s3FIFOPolicy[K]) Len() int { return p.small.size + p.main.size }

func (p *s3FIFOPolicy[K]) Clear() {
	clear(p.entries)
	p.small.clear()
	p.main.clear()
	p.ghost.clear()
}
