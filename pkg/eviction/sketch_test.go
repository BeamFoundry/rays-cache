package eviction

import (
	"hash/maphash"
	"math"
	"testing"
)

func TestCountMinSketchAgingAndZeroEquality(t *testing.T) {
	// Verify unseen keys estimate 0 and aged counters are retained after reset() clears the doorkeeper.
	s := newCountMinSketch[string](16)
	if got := s.estimate("unseen"); got != 0 {
		t.Fatalf("expected unseen estimate 0, got %d", got)
	}
	for range cmMaxCount + 1 {
		s.increment("hot")
	}
	if got := s.estimate("hot"); got != cmMaxCount+1 {
		t.Fatalf("expected saturated estimate %d before reset, got %d", cmMaxCount+1, got)
	}
	s.reset()
	wantAged := uint8(cmMaxCount >> 1)
	if got := s.estimate("hot"); got != wantAged {
		t.Fatalf("expected aged estimate %d after reset without doorkeeper entry, got %d", wantAged, got)
	}

	// Verify signed zeros (-0.0 and +0.0) inside composite keys hash to the exact same sketch identity.
	type floatKey struct {
		V float64
	}
	negZero := floatKey{V: math.Copysign(0, -1)}
	posZero := floatKey{V: 0}
	sf := newCountMinSketch[floatKey](16)
	if maphash.Comparable(sf.seed, negZero) != maphash.Comparable(sf.seed, posZero) {
		t.Fatal("expected -0.0 and +0.0 composite keys to produce identical hashes")
	}
	sf.increment(negZero)
	sf.increment(posZero)
	if got := sf.estimate(negZero); got != 2 {
		t.Fatalf("expected combined negZero/posZero estimate 2, got %d", got)
	}
	if got := sf.estimate(posZero); got != 2 {
		t.Fatalf("expected combined posZero estimate 2, got %d", got)
	}
}
