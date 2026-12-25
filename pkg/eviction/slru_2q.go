package eviction

import (
	"time"

	. "github.com/BeamFoundry/rays-cache/pkg/core"
)

const (
	slruProtectedPct = 80
	twoQInDivisor    = 4
	twoQOutDivisor   = 2
)

type slruEntry[K comparable] struct {
	node      *listNode[K]
	protected bool
}

type slruPolicy[K comparable] struct {
	entries      map[K]*slruEntry[K]
	probationary linkedList[K]
	protected    linkedList[K]
	protectedCap int
}

// NewSLRU creates a Segmented LRU eviction policy with probationary and protected segments
// (80% protected capacity by default).
func NewSLRU[K comparable](capacity int) EvictionPolicy[K] {
	protCap := 0
	if capacity >= 2 {
		protCap = max((capacity*slruProtectedPct)/100, 1)
	}
	return &slruPolicy[K]{
		entries:      make(map[K]*slruEntry[K], max(capacity, 0)),
		protectedCap: protCap,
	}
}

func (p *slruPolicy[K]) Name() string { return EvictionPolicies.SLRU.String() }

func (p *slruPolicy[K]) effectiveProtectedCap() int {
	if p.protectedCap > 0 {
		return p.protectedCap
	}
	return max((p.Len()*slruProtectedPct)/100, 1)
}

func (p *slruPolicy[K]) OnAdd(key K, _ int64, _ time.Time) {
	if _, ok := p.entries[key]; ok {
		p.OnAccess(key)
		return
	}
	n := &listNode[K]{key: key}
	p.probationary.pushFront(n)
	p.entries[key] = &slruEntry[K]{node: n}
}

func (p *slruPolicy[K]) OnAccess(key K) {
	e, ok := p.entries[key]
	if !ok {
		return
	}
	if e.protected {
		p.protected.moveToFront(e.node)
		return
	}
	p.probationary.unlink(e.node)
	p.protected.pushFront(e.node)
	e.protected = true
	if p.protected.size > p.effectiveProtectedCap() {
		demoted := p.protected.tail
		p.protected.unlink(demoted)
		p.probationary.pushFront(demoted)
		p.entries[demoted.key].protected = false
	}
}

func (p *slruPolicy[K]) OnUpdate(key K, _ int64, _ time.Time) {
	p.OnAccess(key)
}

func (p *slruPolicy[K]) OnRemove(key K) {
	e, ok := p.entries[key]
	if !ok {
		return
	}
	if e.protected {
		p.protected.unlink(e.node)
	} else {
		p.probationary.unlink(e.node)
	}
	delete(p.entries, key)
}

func (p *slruPolicy[K]) Evict() (K, bool) {
	var zero K
	if p.probationary.size > 0 {
		victim := p.probationary.tail
		p.probationary.unlink(victim)
		delete(p.entries, victim.key)
		return victim.key, true
	}
	if p.protected.size > 0 {
		victim := p.protected.tail
		p.protected.unlink(victim)
		delete(p.entries, victim.key)
		return victim.key, true
	}
	return zero, false
}

func (p *slruPolicy[K]) Len() int { return p.probationary.size + p.protected.size }

func (p *slruPolicy[K]) Clear() {
	clear(p.entries)
	p.probationary.clear()
	p.protected.clear()
}

type twoQSegment uint8

const (
	twoQIn twoQSegment = iota
	twoQMain
	twoQGhost
)

type twoQEntry[K comparable] struct {
	node *listNode[K]
	seg  twoQSegment
}

type twoQPolicy[K comparable] struct {
	entries map[K]*twoQEntry[K]
	a1in    linkedList[K]
	am      linkedList[K]
	a1out   linkedList[K]
	kin     int
	kout    int
}

// NewTwoQ creates a Two-Queue (2Q) scan-resistant eviction policy with FIFO admission (A1in),
// ghost history (A1out), and LRU main segment (Am).
func NewTwoQ[K comparable](capacity int) EvictionPolicy[K] {
	c := max(capacity, 1)
	return &twoQPolicy[K]{
		entries: make(map[K]*twoQEntry[K], c),
		kin:     max(c/twoQInDivisor, 1),
		kout:    max(c/twoQOutDivisor, 1),
	}
}

func (p *twoQPolicy[K]) Name() string { return EvictionPolicies.TWO_Q.String() }

func (p *twoQPolicy[K]) OnAdd(key K, _ int64, _ time.Time) {
	if existing, ok := p.entries[key]; ok {
		if existing.seg == twoQGhost {
			p.a1out.unlink(existing.node)
			p.am.pushFront(existing.node)
			existing.seg = twoQMain
			return
		}
		p.OnAccess(key)
		return
	}
	n := &listNode[K]{key: key}
	p.a1in.pushFront(n)
	p.entries[key] = &twoQEntry[K]{node: n, seg: twoQIn}
}

func (p *twoQPolicy[K]) OnAccess(key K) {
	if e, ok := p.entries[key]; ok && e.seg == twoQMain {
		p.am.moveToFront(e.node)
	}
}

func (p *twoQPolicy[K]) OnUpdate(key K, _ int64, _ time.Time) {
	p.OnAccess(key)
}

func (p *twoQPolicy[K]) OnRemove(key K) {
	e, ok := p.entries[key]
	if !ok {
		return
	}
	switch e.seg {
	case twoQIn:
		p.a1in.unlink(e.node)
	case twoQMain:
		p.am.unlink(e.node)
	case twoQGhost:
		p.a1out.unlink(e.node)
	}
	delete(p.entries, key)
}

func (p *twoQPolicy[K]) Evict() (K, bool) {
	var zero K
	if p.a1in.size == 0 && p.am.size == 0 {
		return zero, false
	}
	if p.a1in.size > p.kin || p.am.size == 0 {
		victim := p.a1in.tail
		p.a1in.unlink(victim)
		p.a1out.pushFront(victim)
		p.entries[victim.key].seg = twoQGhost
		for p.a1out.size > p.kout {
			oldGhost := p.a1out.tail
			p.a1out.unlink(oldGhost)
			delete(p.entries, oldGhost.key)
		}
		return victim.key, true
	}
	victim := p.am.tail
	p.am.unlink(victim)
	delete(p.entries, victim.key)
	return victim.key, true
}

func (p *twoQPolicy[K]) Len() int { return p.a1in.size + p.am.size }

func (p *twoQPolicy[K]) Clear() {
	clear(p.entries)
	p.a1in.clear()
	p.am.clear()
	p.a1out.clear()
}
