package eviction

import (
	"time"

	. "github.com/BeamFoundry/rays-cache/pkg/core"
)

type sievePolicy[K comparable] struct {
	nodes map[K]*listNode[K]
	hand  *listNode[K]
	list  linkedList[K]
}

// NewSIEVE creates a SIEVE eviction policy (lazy promotion with quick demotion hand).
func NewSIEVE[K comparable](capacity int) EvictionPolicy[K] {
	return &sievePolicy[K]{
		nodes: make(map[K]*listNode[K], max(capacity, 0)),
	}
}

func (p *sievePolicy[K]) Name() string { return EvictionPolicies.SIEVE.String() }

func (p *sievePolicy[K]) OnAdd(key K, _ int64, _ time.Time) {
	if existing, ok := p.nodes[key]; ok {
		existing.visited = true
		return
	}
	n := &listNode[K]{key: key, visited: false}
	p.list.pushFront(n)
	p.nodes[key] = n
}

func (p *sievePolicy[K]) OnAccess(key K) {
	if n, ok := p.nodes[key]; ok {
		n.visited = true
	}
}

func (p *sievePolicy[K]) OnUpdate(key K, _ int64, _ time.Time) {
	if n, ok := p.nodes[key]; ok {
		n.visited = true
	}
}

func (p *sievePolicy[K]) OnRemove(key K) {
	n, ok := p.nodes[key]
	if !ok {
		return
	}
	if p.hand == n {
		p.hand = n.prev
	}
	p.list.unlink(n)
	delete(p.nodes, key)
}

func (p *sievePolicy[K]) Evict() (K, bool) {
	var zero K
	if p.list.size == 0 {
		return zero, false
	}
	o := p.hand
	if o == nil {
		o = p.list.tail
	}
	for o.visited {
		o.visited = false
		o = o.prev
		if o == nil {
			o = p.list.tail
		}
	}
	p.hand = o.prev
	p.list.unlink(o)
	delete(p.nodes, o.key)
	return o.key, true
}

func (p *sievePolicy[K]) Len() int { return p.list.size }

func (p *sievePolicy[K]) Clear() {
	clear(p.nodes)
	p.list.clear()
	p.hand = nil
}
