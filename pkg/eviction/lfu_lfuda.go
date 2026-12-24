package eviction

import (
	"container/heap"
	"time"

	. "github.com/BeamFoundry/rays-cache/pkg/core"
)

type lfuBucket[K comparable] struct {
	prev *lfuBucket[K]
	next *lfuBucket[K]
	list linkedList[K]
	freq uint64
}

type lfuEntry[K comparable] struct {
	node   *listNode[K]
	bucket *lfuBucket[K]
}

type lfuPolicy[K comparable] struct {
	entries    map[K]*lfuEntry[K]
	bucketHead *lfuBucket[K]
	bucketTail *lfuBucket[K]
	size       int
}

// NewLFU creates an O(1) Least Frequently Used eviction policy with LRU tie-breaking.
func NewLFU[K comparable](capacity int) EvictionPolicy[K] {
	return &lfuPolicy[K]{
		entries: make(map[K]*lfuEntry[K], max(capacity, 0)),
	}
}

func (p *lfuPolicy[K]) Name() string { return EvictionPolicies.LFU.String() }

func (p *lfuPolicy[K]) OnAdd(key K, _ int64, _ time.Time) {
	if _, ok := p.entries[key]; ok {
		p.OnAccess(key)
		return
	}
	b := p.bucketHead
	if b == nil || b.freq != 1 {
		b = p.insertBucketAfter(nil, 1)
	}
	n := &listNode[K]{key: key}
	b.list.pushFront(n)
	p.entries[key] = &lfuEntry[K]{node: n, bucket: b}
	p.size++
}

func (p *lfuPolicy[K]) OnAccess(key K) {
	e, ok := p.entries[key]
	if !ok {
		return
	}
	cur := e.bucket
	nextFreq := cur.freq + 1
	target := cur.next
	if target == nil || target.freq != nextFreq {
		target = p.insertBucketAfter(cur, nextFreq)
	}
	cur.list.unlink(e.node)
	target.list.pushFront(e.node)
	e.bucket = target
	if cur.list.size == 0 {
		p.removeBucket(cur)
	}
}

func (p *lfuPolicy[K]) OnUpdate(key K, _ int64, _ time.Time) {
	p.OnAccess(key)
}

func (p *lfuPolicy[K]) OnRemove(key K) {
	e, ok := p.entries[key]
	if !ok {
		return
	}
	e.bucket.list.unlink(e.node)
	if e.bucket.list.size == 0 {
		p.removeBucket(e.bucket)
	}
	delete(p.entries, key)
	p.size--
}

func (p *lfuPolicy[K]) Evict() (K, bool) {
	var zero K
	if p.bucketHead == nil {
		return zero, false
	}
	b := p.bucketHead
	victim := b.list.tail
	b.list.unlink(victim)
	if b.list.size == 0 {
		p.removeBucket(b)
	}
	delete(p.entries, victim.key)
	p.size--
	return victim.key, true
}

func (p *lfuPolicy[K]) Len() int { return p.size }

func (p *lfuPolicy[K]) Clear() {
	clear(p.entries)
	p.bucketHead = nil
	p.bucketTail = nil
	p.size = 0
}

func (p *lfuPolicy[K]) insertBucketAfter(after *lfuBucket[K], freq uint64) *lfuBucket[K] {
	b := &lfuBucket[K]{freq: freq}
	if after == nil {
		b.next = p.bucketHead
		if p.bucketHead != nil {
			p.bucketHead.prev = b
		} else {
			p.bucketTail = b
		}
		p.bucketHead = b
		return b
	}
	b.prev = after
	b.next = after.next
	if after.next != nil {
		after.next.prev = b
	} else {
		p.bucketTail = b
	}
	after.next = b
	return b
}

func (p *lfuPolicy[K]) removeBucket(b *lfuBucket[K]) {
	if b.prev != nil {
		b.prev.next = b.next
	} else {
		p.bucketHead = b.next
	}
	if b.next != nil {
		b.next.prev = b.prev
	} else {
		p.bucketTail = b.prev
	}
	b.prev = nil
	b.next = nil
}

type lfudaItem[K comparable] struct {
	key      K
	freq     uint64
	priority uint64
	seq      uint64
	index    int
}

type lfudaHeap[K comparable] []*lfudaItem[K]

func (h lfudaHeap[K]) Len() int { return len(h) }

func (h lfudaHeap[K]) Less(i, j int) bool {
	if h[i].priority != h[j].priority {
		return h[i].priority < h[j].priority
	}
	return h[i].seq < h[j].seq
}

func (h lfudaHeap[K]) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}

func (h *lfudaHeap[K]) Push(x any) {
	item := x.(*lfudaItem[K])
	item.index = len(*h)
	*h = append(*h, item)
}

func (h *lfudaHeap[K]) Pop() any {
	old := *h
	last := len(old) - 1
	item := old[last]
	old[last] = nil
	item.index = -1
	*h = old[:last]
	return item
}

type lfudaPolicy[K comparable] struct {
	items map[K]*lfudaItem[K]
	heap  lfudaHeap[K]
	age   uint64
	seq   uint64
}

// NewLFUDA creates an LFU with Dynamic Aging eviction policy that prevents stale
// historically popular keys from dominating the cache forever.
func NewLFUDA[K comparable](capacity int) EvictionPolicy[K] {
	capHint := max(capacity, 0)
	return &lfudaPolicy[K]{
		items: make(map[K]*lfudaItem[K], capHint),
		heap:  make(lfudaHeap[K], 0, capHint),
	}
}

func (p *lfudaPolicy[K]) Name() string { return EvictionPolicies.LFUDA.String() }

func (p *lfudaPolicy[K]) OnAdd(key K, _ int64, _ time.Time) {
	if _, ok := p.items[key]; ok {
		p.OnAccess(key)
		return
	}
	p.seq++
	item := &lfudaItem[K]{
		key:      key,
		freq:     1,
		priority: p.age + 1,
		seq:      p.seq,
	}
	heap.Push(&p.heap, item)
	p.items[key] = item
}

func (p *lfudaPolicy[K]) OnAccess(key K) {
	item, ok := p.items[key]
	if !ok {
		return
	}
	p.seq++
	item.freq++
	item.priority = item.freq + p.age
	item.seq = p.seq
	heap.Fix(&p.heap, item.index)
}

func (p *lfudaPolicy[K]) OnUpdate(key K, _ int64, _ time.Time) {
	p.OnAccess(key)
}

func (p *lfudaPolicy[K]) OnRemove(key K) {
	item, ok := p.items[key]
	if !ok {
		return
	}
	heap.Remove(&p.heap, item.index)
	delete(p.items, key)
}

func (p *lfudaPolicy[K]) Evict() (K, bool) {
	var zero K
	if len(p.heap) == 0 {
		return zero, false
	}
	victim := heap.Pop(&p.heap).(*lfudaItem[K])
	delete(p.items, victim.key)
	p.age = victim.priority
	return victim.key, true
}

func (p *lfudaPolicy[K]) Len() int { return len(p.heap) }

func (p *lfudaPolicy[K]) Clear() {
	clear(p.items)
	clear(p.heap)
	p.heap = p.heap[:0]
	p.age = 0
	p.seq = 0
}
