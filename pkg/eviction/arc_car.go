package eviction

import (
	"time"

	. "github.com/BeamFoundry/rays-cache/pkg/core"
)

type arcListKind uint8

const (
	arcT1 arcListKind = iota
	arcT2
	arcB1
	arcB2
)

type arcEntry[K comparable] struct {
	node *listNode[K]
	kind arcListKind
}

type arcPolicy[K comparable] struct {
	entries  map[K]*arcEntry[K]
	admitted *listNode[K]
	t1       linkedList[K]
	t2       linkedList[K]
	b1       linkedList[K]
	b2       linkedList[K]
	capacity int
	target   int
}

// NewARC creates an Adaptive Replacement Cache (ARC) policy that dynamically balances
// recency (T1) and frequency (T2) using ghost history lists (B1/B2).
func NewARC[K comparable](capacity int) EvictionPolicy[K] {
	c := max(capacity, 1)
	return &arcPolicy[K]{
		entries:  make(map[K]*arcEntry[K], c),
		capacity: c,
	}
}

func (p *arcPolicy[K]) Name() string { return EvictionPolicies.ARC.String() }

func (p *arcPolicy[K]) OnAdd(key K, _ int64, _ time.Time) {
	if e, ok := p.entries[key]; ok {
		switch e.kind {
		case arcT1:
			p.t1.unlink(e.node)
			p.t2.pushFront(e.node)
			e.kind = arcT2
			p.admitted = nil
		case arcT2:
			p.t2.moveToFront(e.node)
			p.admitted = nil
		case arcB1:
			delta := 1
			if p.b1.size < p.b2.size {
				delta = p.b2.size / p.b1.size
			}
			p.target = min(p.target+delta, p.capacity)
			p.b1.unlink(e.node)
			p.t2.pushFront(e.node)
			e.kind = arcT2
			p.admitted = e.node
		case arcB2:
			delta := 1
			if p.b2.size < p.b1.size {
				delta = p.b1.size / p.b2.size
			}
			p.target = max(p.target-delta, 0)
			p.b2.unlink(e.node)
			p.t2.pushFront(e.node)
			e.kind = arcT2
			p.admitted = e.node
		}
		return
	}

	// Brand-new key: bound ghost history before inserting into T1.
	if p.t1.size+p.b1.size >= p.capacity && p.b1.size > 0 {
		old := p.b1.tail
		p.b1.unlink(old)
		delete(p.entries, old.key)
	} else if p.t1.size+p.t2.size+p.b1.size+p.b2.size >= 2*p.capacity && p.b2.size > 0 {
		old := p.b2.tail
		p.b2.unlink(old)
		delete(p.entries, old.key)
	}

	n := &listNode[K]{key: key}
	p.t1.pushFront(n)
	p.entries[key] = &arcEntry[K]{node: n, kind: arcT1}
	p.admitted = n
}

func (p *arcPolicy[K]) OnAccess(key K) {
	e, ok := p.entries[key]
	if !ok {
		return
	}
	p.admitted = nil
	switch e.kind {
	case arcT1:
		p.t1.unlink(e.node)
		p.t2.pushFront(e.node)
		e.kind = arcT2
	case arcT2:
		p.t2.moveToFront(e.node)
	case arcB1, arcB2:
		// Ghost entries are not resident.
	}
}

func (p *arcPolicy[K]) OnUpdate(key K, _ int64, _ time.Time) {
	p.OnAccess(key)
}

func (p *arcPolicy[K]) OnRemove(key K) {
	e, ok := p.entries[key]
	if !ok {
		return
	}
	if p.admitted == e.node {
		p.admitted = nil
	}
	switch e.kind {
	case arcT1:
		p.t1.unlink(e.node)
	case arcT2:
		p.t2.unlink(e.node)
	case arcB1:
		p.b1.unlink(e.node)
	case arcB2:
		p.b2.unlink(e.node)
	}
	delete(p.entries, key)
}

func (p *arcPolicy[K]) Evict() (K, bool) {
	var zero K
	if p.t1.size == 0 && p.t2.size == 0 {
		return zero, false
	}
	admitted := p.admitted
	p.admitted = nil
	t1Avail := p.t1.size
	t2Avail := p.t2.size
	if admitted != nil {
		if p.t1.head == admitted {
			t1Avail--
		} else if p.t2.head == admitted {
			t2Avail--
		}
	}
	chooseT1 := t1Avail > 0 && (t1Avail > p.target || t2Avail == 0)
	if !chooseT1 && t2Avail == 0 {
		chooseT1 = p.t1.size > 0
	}
	if chooseT1 {
		victim := p.t1.tail
		p.t1.unlink(victim)
		p.b1.pushFront(victim)
		p.entries[victim.key].kind = arcB1
		for p.b1.size > p.capacity {
			old := p.b1.tail
			p.b1.unlink(old)
			delete(p.entries, old.key)
		}
		return victim.key, true
	}
	victim := p.t2.tail
	p.t2.unlink(victim)
	p.b2.pushFront(victim)
	p.entries[victim.key].kind = arcB2
	for p.b2.size > p.capacity {
		old := p.b2.tail
		p.b2.unlink(old)
		delete(p.entries, old.key)
	}
	return victim.key, true
}

func (p *arcPolicy[K]) Len() int { return p.t1.size + p.t2.size }

func (p *arcPolicy[K]) Clear() {
	clear(p.entries)
	p.admitted = nil
	p.t1.clear()
	p.t2.clear()
	p.b1.clear()
	p.b2.clear()
	p.target = 0
}

type carEntry[K comparable] struct {
	ringNode  *ringNode[K]
	ghostNode *listNode[K]
	kind      arcListKind
}

type carPolicy[K comparable] struct {
	entries  map[K]*carEntry[K]
	admitted *ringNode[K]
	t1       clockRing[K]
	t2       clockRing[K]
	b1       linkedList[K]
	b2       linkedList[K]
	capacity int
	target   int
}

// NewCAR creates a Clock with Adaptive Replacement (CAR) policy combining ARC's adaptive
// recency/frequency balancing with low-overhead Clock reference bits.
func NewCAR[K comparable](capacity int) EvictionPolicy[K] {
	c := max(capacity, 1)
	return &carPolicy[K]{
		entries:  make(map[K]*carEntry[K], c),
		capacity: c,
	}
}

func (p *carPolicy[K]) Name() string { return EvictionPolicies.CAR.String() }

func (p *carPolicy[K]) OnAdd(key K, _ int64, _ time.Time) {
	if e, ok := p.entries[key]; ok {
		switch e.kind {
		case arcT1, arcT2:
			e.ringNode.ref = true
			p.admitted = nil
		case arcB1:
			delta := 1
			if p.b1.size < p.b2.size {
				delta = p.b2.size / p.b1.size
			}
			p.target = min(p.target+delta, p.capacity)
			p.b1.unlink(e.ghostNode)
			rn := &ringNode[K]{key: key}
			p.t2.insertBeforeHand(rn)
			e.ghostNode = nil
			e.ringNode = rn
			e.kind = arcT2
			p.admitted = rn
		case arcB2:
			delta := 1
			if p.b2.size < p.b1.size {
				delta = p.b1.size / p.b2.size
			}
			p.target = max(p.target-delta, 0)
			p.b2.unlink(e.ghostNode)
			rn := &ringNode[K]{key: key}
			p.t2.insertBeforeHand(rn)
			e.ghostNode = nil
			e.ringNode = rn
			e.kind = arcT2
			p.admitted = rn
		}
		return
	}

	if p.t1.size+p.b1.size >= p.capacity && p.b1.size > 0 {
		old := p.b1.tail
		p.b1.unlink(old)
		delete(p.entries, old.key)
	} else if p.t1.size+p.t2.size+p.b1.size+p.b2.size >= 2*p.capacity && p.b2.size > 0 {
		old := p.b2.tail
		p.b2.unlink(old)
		delete(p.entries, old.key)
	}

	rn := &ringNode[K]{key: key}
	p.t1.insertBeforeHand(rn)
	p.entries[key] = &carEntry[K]{ringNode: rn, kind: arcT1}
	p.admitted = rn
}

func (p *carPolicy[K]) OnAccess(key K) {
	if e, ok := p.entries[key]; ok && e.ringNode != nil {
		e.ringNode.ref = true
		p.admitted = nil
	}
}

func (p *carPolicy[K]) OnUpdate(key K, _ int64, _ time.Time) {
	p.OnAccess(key)
}

func (p *carPolicy[K]) OnRemove(key K) {
	e, ok := p.entries[key]
	if !ok {
		return
	}
	if p.admitted == e.ringNode {
		p.admitted = nil
	}
	switch e.kind {
	case arcT1:
		p.t1.remove(e.ringNode)
	case arcT2:
		p.t2.remove(e.ringNode)
	case arcB1:
		p.b1.unlink(e.ghostNode)
	case arcB2:
		p.b2.unlink(e.ghostNode)
	}
	delete(p.entries, key)
}

func (p *carPolicy[K]) Evict() (K, bool) {
	var zero K
	if p.t1.size == 0 && p.t2.size == 0 {
		return zero, false
	}
	admitted := p.admitted
	p.admitted = nil
	admittedInT1 := false
	admittedInT2 := false
	if admitted != nil {
		if e := p.entries[admitted.key]; e.kind == arcT1 {
			admittedInT1 = true
		} else {
			admittedInT2 = true
		}
	}
	for {
		t1Avail := p.t1.size
		if admittedInT1 {
			t1Avail--
		}
		t2Avail := p.t2.size
		if admittedInT2 {
			t2Avail--
		}
		chooseT1 := t1Avail > 0 && (t1Avail >= max(1, p.target) || t2Avail == 0)
		if !chooseT1 && t2Avail == 0 {
			chooseT1 = p.t1.size > 0
		}
		if chooseT1 {
			n := p.t1.hand
			if !n.ref {
				p.t1.remove(n)
				gn := &listNode[K]{key: n.key}
				p.b1.pushFront(gn)
				p.entries[n.key] = &carEntry[K]{ghostNode: gn, kind: arcB1}
				for p.b1.size > p.capacity {
					old := p.b1.tail
					p.b1.unlink(old)
					delete(p.entries, old.key)
				}
				return n.key, true
			}
			n.ref = false
			p.t1.remove(n)
			p.t2.insertBeforeHand(n)
			p.entries[n.key].kind = arcT2
			continue
		}
		n := p.t2.hand
		if !n.ref {
			p.t2.remove(n)
			gn := &listNode[K]{key: n.key}
			p.b2.pushFront(gn)
			p.entries[n.key] = &carEntry[K]{ghostNode: gn, kind: arcB2}
			for p.b2.size > p.capacity {
				old := p.b2.tail
				p.b2.unlink(old)
				delete(p.entries, old.key)
			}
			return n.key, true
		}
		n.ref = false
		p.t2.hand = n.next
	}
}

func (p *carPolicy[K]) Len() int { return p.t1.size + p.t2.size }

func (p *carPolicy[K]) Clear() {
	clear(p.entries)
	p.admitted = nil
	p.t1.clear()
	p.t2.clear()
	p.b1.clear()
	p.b2.clear()
	p.target = 0
}
