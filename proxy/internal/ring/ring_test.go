package ring

import (
	"math"
	"strconv"
	"testing"
)

func TestDistributionIsBalanced(t *testing.T) {
	nodes := []string{"a:1", "b:1", "c:1"}
	r := New(nodes, 512)
	counts := map[string]int{}
	const keys = 100000
	for i := 0; i < keys; i++ {
		counts[r.Lookup("user:"+strconv.Itoa(i), nil)]++
	}
	ideal := float64(keys) / float64(len(nodes))
	for n, c := range counts {
		if dev := math.Abs(float64(c)-ideal) / ideal; dev > 0.12 {
			t.Errorf("node %s has %d keys, %.1f%% off ideal", n, c, dev*100)
		}
	}
}

func TestAddingNodeMovesAboutOneQuarterOfKeys(t *testing.T) {
	before := New([]string{"a:1", "b:1", "c:1"}, 512)
	after := New([]string{"a:1", "b:1", "c:1", "d:1"}, 512)
	const keys = 100000
	moved := 0
	for i := 0; i < keys; i++ {
		k := "user:" + strconv.Itoa(i)
		old, now := before.Lookup(k, nil), after.Lookup(k, nil)
		if old != now {
			moved++
			if now != "d:1" {
				t.Fatalf("key %s moved between old nodes (%s -> %s)", k, old, now)
			}
		}
	}
	frac := float64(moved) / keys
	// Ideal is 1/4. hash % N would move ~75%.
	if frac < 0.18 || frac > 0.32 {
		t.Errorf("moved %.1f%% of keys, want ~25%%", frac*100)
	}
}

func TestDeadNodeOnlyMovesItsOwnKeys(t *testing.T) {
	r := New([]string{"a:1", "b:1", "c:1"}, 160)
	alive := func(n string) bool { return n != "b:1" }
	for i := 0; i < 20000; i++ {
		k := "k" + strconv.Itoa(i)
		owner, failover := r.Lookup(k, nil), r.Lookup(k, alive)
		if failover == "b:1" {
			t.Fatalf("dead node chosen for %s", k)
		}
		if owner != "b:1" && owner != failover {
			t.Fatalf("key %s on live node %s moved to %s", k, owner, failover)
		}
	}
}

func TestNoLiveNodes(t *testing.T) {
	r := New([]string{"a:1"}, 10)
	if got := r.Lookup("k", func(string) bool { return false }); got != "" {
		t.Fatalf("want empty, got %q", got)
	}
}
