package eviction

import (
	"time"

	. "github.com/BeamFoundry/rays-cache/pkg/core"
)

type ringNode[K comparable] struct {
	prev *ringNode[K]
	next *ringNode[K]
	key  K
	ref  bool
}

type clockRing[K comparable] struct {
	hand *ringNode[K]
	size int
}

func (r *clockRing[K]) insertBeforeHand(n *ringNode[K]) {
	if r.hand == nil {
		n.prev = n
		n.next = n
		r.hand = n
		r.size = 1
		return
	}
	prev := r.hand.prev
	prev.next = n
	n.prev = prev
	n.next = r.hand
	r.hand.prev = n
	r.size++
}

func (r *clockRing[K]) remove(n *ringNode[K]) {
	if r.size == 1 {
		r.hand = nil
		r.size = 0
		n.prev = nil
		n.next = nil
		return
	}
	if r.hand == n {
		r.hand = n.next
	}
	n.prev.next = n.next
	n.next.prev = n.prev
	n.prev = nil
	n.next = nil
	r.size--
}

func (r *clockRing[K]) clear() {
	r.hand = nil
	r.size = 0
}

type clockPolicy[K comparable] struct {
	nodes map[K]*ringNode[K]
	ring  clockRing[K]
}

// NewClock creates a Clock (Second-Chance) eviction policy.
func NewClock[K comparable](capacity int) EvictionPolicy[K] {
	return &clockPolicy[K]{
		nodes: make(map[K]*ringNode[K], max(capacity, 0)),
	}
}

func (p *clockPolicy[K]) Name() string { return EvictionPolicies.CLOCK.String() }

func (p *clockPolicy[K]) OnAdd(key K, _ int64, _ time.Time) {
	if existing, ok := p.nodes[key]; ok {
		existing.ref = true
		return
	}
	n := &ringNode[K]{key: key}
	p.ring.insertBeforeHand(n)
	p.nodes[key] = n
}

func (p *clockPolicy[K]) OnAccess(key K) {
	if n, ok := p.nodes[key]; ok {
		n.ref = true
	}
}

func (p *clockPolicy[K]) OnUpdate(key K, _ int64, _ time.Time) {
	if n, ok := p.nodes[key]; ok {
		n.ref = true
	}
}

func (p *clockPolicy[K]) OnRemove(key K) {
	n, ok := p.nodes[key]
	if !ok {
		return
	}
	p.ring.remove(n)
	delete(p.nodes, key)
}

func (p *clockPolicy[K]) Evict() (K, bool) {
	var zero K
	if p.ring.size == 0 {
		return zero, false
	}
	for p.ring.hand.ref {
		p.ring.hand.ref = false
		p.ring.hand = p.ring.hand.next
	}
	victim := p.ring.hand
	p.ring.remove(victim)
	delete(p.nodes, victim.key)
	return victim.key, true
}

func (p *clockPolicy[K]) Len() int { return p.ring.size }

func (p *clockPolicy[K]) Clear() {
	clear(p.nodes)
	p.ring.clear()
}

type cpStatus uint8

const (
	cpCold cpStatus = iota
	cpHot
	cpGhost
)

type clockProNode[K comparable] struct {
	prev   *clockProNode[K]
	next   *clockProNode[K]
	key    K
	status cpStatus
	ref    bool
	inTest bool
}

type clockProPolicy[K comparable] struct {
	nodes      map[K]*clockProNode[K]
	handHot    *clockProNode[K]
	handCold   *clockProNode[K]
	handTest   *clockProNode[K]
	capacity   int
	coldTarget int
	hotCount   int
	coldCount  int
	ghostCount int
	ringSize   int
}

// NewClockPro creates a CLOCK-Pro adaptive eviction policy with hot/cold classification
// and non-resident test ghost tracking.
func NewClockPro[K comparable](capacity int) EvictionPolicy[K] {
	c := max(capacity, 1)
	return &clockProPolicy[K]{
		nodes:      make(map[K]*clockProNode[K], c),
		capacity:   c,
		coldTarget: max(c/2, 1),
	}
}

func (p *clockProPolicy[K]) Name() string { return EvictionPolicies.CLOCK_PRO.String() }

func (p *clockProPolicy[K]) OnAdd(key K, _ int64, _ time.Time) {
	if existing, ok := p.nodes[key]; ok {
		if existing.status != cpGhost {
			existing.ref = true
			return
		}
		// Non-resident test hit: cold target was too small; increase coldTarget and promote to HOT.
		p.coldTarget = min(p.coldTarget+1, max(p.capacity-1, 1))
		p.ghostCount--
		p.removeNode(existing)
		n := &clockProNode[K]{key: key, status: cpHot}
		p.insertNode(n)
		p.nodes[key] = n
		p.hotCount++
		return
	}
	n := &clockProNode[K]{key: key, status: cpCold, inTest: true}
	p.insertNode(n)
	p.nodes[key] = n
	p.coldCount++
}

func (p *clockProPolicy[K]) OnAccess(key K) {
	if n, ok := p.nodes[key]; ok && n.status != cpGhost {
		n.ref = true
	}
}

func (p *clockProPolicy[K]) OnUpdate(key K, _ int64, _ time.Time) {
	if n, ok := p.nodes[key]; ok && n.status != cpGhost {
		n.ref = true
	}
}

func (p *clockProPolicy[K]) OnRemove(key K) {
	n, ok := p.nodes[key]
	if !ok {
		return
	}
	switch n.status {
	case cpHot:
		p.hotCount--
	case cpCold:
		p.coldCount--
	case cpGhost:
		p.ghostCount--
	}
	p.removeNode(n)
	delete(p.nodes, key)
}

func (p *clockProPolicy[K]) Evict() (K, bool) {
	var zero K
	if p.hotCount+p.coldCount == 0 {
		return zero, false
	}
	if p.coldCount == 0 {
		p.runHandHot()
	}
	for {
		n := p.handCold
		p.handCold = n.next
		if n.status != cpCold {
			continue
		}
		if n.ref {
			n.ref = false
			if n.inTest {
				n.status = cpHot
				n.inTest = false
				p.coldCount--
				p.hotCount++
				if p.hotCount > max(p.capacity-p.coldTarget, 0) || p.coldCount == 0 {
					p.runHandHot()
				}
			}
			continue
		}
		victimKey := n.key
		p.coldCount--
		if n.inTest {
			n.status = cpGhost
			p.ghostCount++
			for p.ghostCount > p.capacity {
				p.runHandTest()
			}
		} else {
			p.removeNode(n)
			delete(p.nodes, victimKey)
		}
		return victimKey, true
	}
}

func (p *clockProPolicy[K]) runHandHot() {
	for p.hotCount > 0 {
		n := p.handHot
		p.handHot = n.next
		if n.status == cpGhost {
			p.ghostCount--
			p.removeNode(n)
			delete(p.nodes, n.key)
			continue
		}
		if n.status != cpHot {
			continue
		}
		if n.ref {
			n.ref = false
			continue
		}
		n.status = cpCold
		n.inTest = false
		p.hotCount--
		p.coldCount++
		return
	}
}

func (p *clockProPolicy[K]) runHandTest() {
	for p.ghostCount > 0 {
		n := p.handTest
		p.handTest = n.next
		if n.status == cpCold && n.inTest {
			n.inTest = false
			p.coldTarget = max(p.coldTarget-1, 1)
		}
		if n.status == cpGhost {
			p.ghostCount--
			p.removeNode(n)
			delete(p.nodes, n.key)
			return
		}
	}
}

func (p *clockProPolicy[K]) insertNode(n *clockProNode[K]) {
	if p.ringSize == 0 {
		n.prev = n
		n.next = n
		p.handHot = n
		p.handCold = n
		p.handTest = n
		p.ringSize = 1
		return
	}
	prev := p.handHot.prev
	prev.next = n
	n.prev = prev
	n.next = p.handHot
	p.handHot.prev = n
	p.ringSize++
}

func (p *clockProPolicy[K]) removeNode(n *clockProNode[K]) {
	if p.ringSize == 1 {
		p.handHot = nil
		p.handCold = nil
		p.handTest = nil
		p.ringSize = 0
		n.prev = nil
		n.next = nil
		return
	}
	if p.handHot == n {
		p.handHot = n.next
	}
	if p.handCold == n {
		p.handCold = n.next
	}
	if p.handTest == n {
		p.handTest = n.next
	}
	n.prev.next = n.next
	n.next.prev = n.prev
	n.prev = nil
	n.next = nil
	p.ringSize--
}

func (p *clockProPolicy[K]) Len() int { return p.hotCount + p.coldCount }

func (p *clockProPolicy[K]) Clear() {
	clear(p.nodes)
	p.handHot = nil
	p.handCold = nil
	p.handTest = nil
	p.hotCount = 0
	p.coldCount = 0
	p.ghostCount = 0
	p.ringSize = 0
	p.coldTarget = max(p.capacity/2, 1)
}
