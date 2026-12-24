package eviction

import (
	"container/heap"
	"time"

	. "github.com/BeamFoundry/rays-cache/pkg/core"
)

type recencyPolicy[K comparable] struct {
	nodes map[K]*listNode[K]
	list  linkedList[K]
	name  string
	mru   bool
}

// NewLRU creates a Least Recently Used eviction policy.
func NewLRU[K comparable](capacity int) EvictionPolicy[K] {
	return &recencyPolicy[K]{
		nodes: make(map[K]*listNode[K], max(capacity, 0)),
		name:  EvictionPolicies.LRU.String(),
		mru:   false,
	}
}

// NewMRU creates a Most Recently Used eviction policy.
func NewMRU[K comparable](capacity int) EvictionPolicy[K] {
	return &recencyPolicy[K]{
		nodes: make(map[K]*listNode[K], max(capacity, 0)),
		name:  EvictionPolicies.MRU.String(),
		mru:   true,
	}
}

func (p *recencyPolicy[K]) Name() string { return p.name }

func (p *recencyPolicy[K]) OnAdd(key K, _ int64, _ time.Time) {
	if existing, ok := p.nodes[key]; ok {
		p.list.moveToFront(existing)
		return
	}
	n := &listNode[K]{key: key}
	p.list.pushFront(n)
	p.nodes[key] = n
}

func (p *recencyPolicy[K]) OnAccess(key K) {
	if n, ok := p.nodes[key]; ok {
		p.list.moveToFront(n)
	}
}

func (p *recencyPolicy[K]) OnUpdate(key K, _ int64, _ time.Time) {
	if n, ok := p.nodes[key]; ok {
		p.list.moveToFront(n)
	}
}

func (p *recencyPolicy[K]) OnRemove(key K) {
	if n, ok := p.nodes[key]; ok {
		p.list.unlink(n)
		delete(p.nodes, key)
	}
}

func (p *recencyPolicy[K]) Evict() (K, bool) {
	var zero K
	var victim *listNode[K]
	if p.mru {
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

func (p *recencyPolicy[K]) Len() int { return p.list.size }

func (p *recencyPolicy[K]) Clear() {
	clear(p.nodes)
	p.list.clear()
}

type expiryHeap[K comparable] []*listNode[K]

func (h expiryHeap[K]) Len() int           { return len(h) }
func (h expiryHeap[K]) Less(i, j int) bool { return h[i].expiry.Before(h[j].expiry) }

func (h expiryHeap[K]) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].heapIdx = i
	h[j].heapIdx = j
}

func (h *expiryHeap[K]) Push(x any) {
	n := x.(*listNode[K])
	n.heapIdx = len(*h)
	*h = append(*h, n)
}

func (h *expiryHeap[K]) Pop() any {
	old := *h
	last := len(old) - 1
	n := old[last]
	old[last] = nil
	n.heapIdx = -1
	*h = old[:last]
	return n
}

type tlruPolicy[K comparable] struct {
	clock   Clock
	nodes   map[K]*listNode[K]
	list    linkedList[K]
	expHeap expiryHeap[K]
}

// NewTLRU creates a Time-aware Least Recently Used eviction policy.
// Expired entries are evicted first in earliest-expiry order; otherwise, the least recently used entry is evicted.
func NewTLRU[K comparable](capacity int, clock Clock) EvictionPolicy[K] {
	if clock == nil {
		clock = SystemClock{}
	}
	return &tlruPolicy[K]{
		clock: clock,
		nodes: make(map[K]*listNode[K], max(capacity, 0)),
	}
}

func (p *tlruPolicy[K]) Name() string { return EvictionPolicies.TLRU.String() }

func (p *tlruPolicy[K]) OnAdd(key K, cost int64, expiry time.Time) {
	if _, ok := p.nodes[key]; ok {
		p.OnUpdate(key, cost, expiry)
		return
	}
	n := &listNode[K]{
		key:     key,
		expiry:  expiry,
		heapIdx: -1,
	}
	p.list.pushFront(n)
	p.nodes[key] = n
	if !expiry.IsZero() {
		heap.Push(&p.expHeap, n)
	}
}

func (p *tlruPolicy[K]) OnAccess(key K) {
	if n, ok := p.nodes[key]; ok {
		p.list.moveToFront(n)
	}
}

func (p *tlruPolicy[K]) OnUpdate(key K, _ int64, expiry time.Time) {
	n, ok := p.nodes[key]
	if !ok {
		return
	}
	p.list.moveToFront(n)
	n.expiry = expiry
	switch {
	case expiry.IsZero() && n.heapIdx >= 0:
		heap.Remove(&p.expHeap, n.heapIdx)
	case !expiry.IsZero() && n.heapIdx >= 0:
		heap.Fix(&p.expHeap, n.heapIdx)
	case !expiry.IsZero() && n.heapIdx < 0:
		heap.Push(&p.expHeap, n)
	}
}

func (p *tlruPolicy[K]) OnRemove(key K) {
	n, ok := p.nodes[key]
	if !ok {
		return
	}
	p.unlinkNode(n)
}

func (p *tlruPolicy[K]) Evict() (K, bool) {
	var zero K
	if p.list.size == 0 {
		return zero, false
	}
	now := p.clock.Now()
	if len(p.expHeap) > 0 && !now.Before(p.expHeap[0].expiry) {
		victim := p.expHeap[0]
		p.unlinkNode(victim)
		return victim.key, true
	}
	victim := p.list.tail
	p.unlinkNode(victim)
	return victim.key, true
}

func (p *tlruPolicy[K]) unlinkNode(n *listNode[K]) {
	if n.heapIdx >= 0 {
		heap.Remove(&p.expHeap, n.heapIdx)
	}
	p.list.unlink(n)
	delete(p.nodes, n.key)
}

func (p *tlruPolicy[K]) Len() int { return p.list.size }

func (p *tlruPolicy[K]) Clear() {
	clear(p.nodes)
	p.list.clear()
	clear(p.expHeap)
	p.expHeap = p.expHeap[:0]
}
