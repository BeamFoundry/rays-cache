package eviction

import (
	"fmt"
	"hash/maphash"
	"math"
	"testing"
	"time"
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

func findNonCollidingKey(s *countMinSketch[string], other string) string {
	hOther := maphash.Comparable(s.seed, other)
	for i := 1; ; i++ {
		cand := fmt.Sprintf("w-%d", i)
		hCand := maphash.Comparable(s.seed, cand)
		for row := range cmSketchRows {
			if (mixHash(hCand, cmSeeds[row]) & s.mask) != (mixHash(hOther, cmSeeds[row]) & s.mask) {
				return cand
			}
		}
	}
}

func TestWTinyLFUProtectedVictimDuelAndTie(t *testing.T) {
	// Winning duel against a protected victim (probation empty) with verified counter separation.
	wtWin := NewWTinyLFU[string](2).(*wtinyLFUPolicy[string])
	cand := findNonCollidingKey(wtWin.sketch, "p1")
	wtWin.OnAdd("p1", 1, time.Time{})
	wtWin.OnAdd(cand, 1, time.Time{}) // promotes p1 to probation
	wtWin.OnAccess("p1")              // promotes p1 to protected (probation empty, main full)
	for range 10 {
		wtWin.OnAccess(cand)
	}
	if wtWin.sketch.estimate(cand) <= wtWin.sketch.estimate("p1") {
		t.Fatalf("expected %q estimate (%d) > p1 estimate (%d)", cand, wtWin.sketch.estimate(cand), wtWin.sketch.estimate("p1"))
	}
	wtWin.OnAdd("w-next", 1, time.Time{}) // window overflows -> duel cand vs p1 (protected)
	v, ok := wtWin.Evict()
	if !ok || v != "p1" {
		t.Fatalf("expected protected victim p1 to be evicted, got (%q, %v)", v, ok)
	}

	// Tie rejection: equal frequency estimates reject the window candidate (strict '>' admission).
	wtTie := NewWTinyLFU[string](2).(*wtinyLFUPolicy[string])
	tieCand := findNonCollidingKey(wtTie.sketch, "p1")
	wtTie.OnAdd("p1", 1, time.Time{})
	wtTie.OnAdd(tieCand, 1, time.Time{}) // promotes p1 to probation
	wtTie.OnAccess("p1")                 // p1 promoted to protected (freq 2)
	wtTie.OnAccess(tieCand)              // tieCand freq 2 (ties p1)
	if wtTie.sketch.estimate(tieCand) != wtTie.sketch.estimate("p1") {
		t.Fatalf("expected equal estimates, got %d vs %d", wtTie.sketch.estimate(tieCand), wtTie.sketch.estimate("p1"))
	}
	wtTie.OnAdd("w-next", 1, time.Time{}) // window overflows -> tie rejects tieCand
	v, ok = wtTie.Evict()
	if !ok || v != tieCand {
		t.Fatalf("expected tied window candidate %q to be rejected, got (%q, %v)", tieCand, v, ok)
	}
}
