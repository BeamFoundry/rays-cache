package eviction

import (
	"math/rand/v2"
	"time"

	. "github.com/BeamFoundry/rays-cache/pkg/core"
)

type listNode[K comparable] struct {
	prev    *listNode[K]
	next    *listNode[K]
	expiry  time.Time
	key     K
	heapIdx int
	visited bool
}

type linkedList[K comparable] struct {
	head *listNode[K]
	tail *listNode[K]
	size int
}

func (l *linkedList[K]) pushFront(n *listNode[K]) {
	n.prev = nil
	n.next = l.head
	if l.head != nil {
		l.head.prev = n
	} else {
		l.tail = n
	}
	l.head = n
	l.size++
}

func (l *linkedList[K]) moveToFront(n *listNode[K]) {
	if l.head == n {
		return
	}
	l.unlink(n)
	l.pushFront(n)
}

func (l *linkedList[K]) unlink(n *listNode[K]) {
	if n.prev != nil {
		n.prev.next = n.next
	} else {
		l.head = n.next
	}
	if n.next != nil {
		n.next.prev = n.prev
	} else {
		l.tail = n.prev
	}
	n.prev = nil
	n.next = nil
	l.size--
}

func (l *linkedList[K]) clear() {
	l.head = nil
	l.tail = nil
	l.size = 0
}

type queuePolicy[K comparable] struct {
	nodes map[K]*listNode[K]
	list  linkedList[K]
	name  string
	lifo  bool
}

// NewFIFO creates a First-In, First-Out eviction policy.
func NewFIFO[K comparable](capacity int) EvictionPolicy[K] {
	return &queuePolicy[K]{
		nodes: make(map[K]*listNode[K], max(capacity, 0)),
		name:  EvictionPolicies.FIFO.String(),
		lifo:  false,
	}
}

// NewLIFO creates a Last-In, First-Out eviction policy.
func NewLIFO[K comparable](capacity int) EvictionPolicy[K] {
	return &queuePolicy[K]{
		nodes: make(map[K]*listNode[K], max(capacity, 0)),
		name:  EvictionPolicies.LIFO.String(),
		lifo:  true,
	}
}

func (p *queuePolicy[K]) Name() string { return p.name }

func (p *queuePolicy[K]) OnAdd(key K, _ int64, _ time.Time) {
	if _, exists := p.nodes[key]; exists {
		return
	}
	n := &listNode[K]{key: key}
	p.list.pushFront(n)
	p.nodes[key] = n
}

func (p *queuePolicy[K]) OnAccess(_ K) {}

func (p *queuePolicy[K]) OnUpdate(_ K, _ int64, _ time.Time) {}

func (p *queuePolicy[K]) OnRemove(key K) {
	if n, ok := p.nodes[key]; ok {
		p.list.unlink(n)
		delete(p.nodes, key)
	}
}

func (p *queuePolicy[K]) Evict() (K, bool) {
	var zero K
	var victim *listNode[K]
	if p.lifo {
		victim = p.list.head
	} else {
		victim = p.list.tail
	}
	if victim == nil {
		return zero, false
	}
	p.list.unlink(victim)
	delete(p.nodes, victim.key)
	return victim.key, true
}

func (p *queuePolicy[K]) Len() int { return p.list.size }

func (p *queuePolicy[K]) Clear() {
	clear(p.nodes)
	p.list.clear()
}

type randomPolicy[K comparable] struct {
	index map[K]int
	keys  []K
}

// NewRandom creates a uniform random eviction policy with O(1) add/remove/evict.
func NewRandom[K comparable](capacity int) EvictionPolicy[K] {
	capHint := max(capacity, 0)
	return &randomPolicy[K]{
		index: make(map[K]int, capHint),
		keys:  make([]K, 0, capHint),
	}
}

func (p *randomPolicy[K]) Name() string { return EvictionPolicies.RANDOM.String() }

func (p *randomPolicy[K]) OnAdd(key K, _ int64, _ time.Time) {
	if _, exists := p.index[key]; exists {
		return
	}
	p.index[key] = len(p.keys)
	p.keys = append(p.keys, key)
}

func (p *randomPolicy[K]) OnAccess(_ K) {}

func (p *randomPolicy[K]) OnUpdate(_ K, _ int64, _ time.Time) {}

func (p *randomPolicy[K]) OnRemove(key K) {
	idx, ok := p.index[key]
	if !ok {
		return
	}
	last := len(p.keys) - 1
	if idx != last {
		moved := p.keys[last]
		p.keys[idx] = moved
		p.index[moved] = idx
	}
	var zero K
	p.keys[last] = zero
	p.keys = p.keys[:last]
	delete(p.index, key)
}

func (p *randomPolicy[K]) Evict() (K, bool) {
	var zero K
	if len(p.keys) == 0 {
		return zero, false
	}
	//nolint:gosec // G404: random cache eviction does not require cryptographic randomness
	victimIdx := rand.IntN(len(p.keys))
	victim := p.keys[victimIdx]
	p.OnRemove(victim)
	return victim, true
}

func (p *randomPolicy[K]) Len() int { return len(p.keys) }

func (p *randomPolicy[K]) Clear() {
	clear(p.index)
	clear(p.keys)
	p.keys = p.keys[:0]
}
