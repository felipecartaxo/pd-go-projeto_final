package main

import (
	"testing"
	"time"
)

func TestNextPublication(t *testing.T) {
	for _, c := range []struct {
		elapsed, want time.Duration
		aggressive    bool
	}{
		{0, 20 * time.Millisecond, false}, {23 * time.Millisecond, 40 * time.Millisecond, false},
		{0, time.Millisecond, true}, {999 * time.Millisecond, time.Second, true},
		{time.Second, 1020 * time.Millisecond, true}, {4999 * time.Millisecond, 5 * time.Second, true}, {5 * time.Second, 5001 * time.Millisecond, true},
	} {
		if got := nextPublication(c.elapsed, 50, 1000, time.Second, 5*time.Second, c.aggressive); got != c.want {
			t.Errorf("elapsed %v: got %v want %v", c.elapsed, got, c.want)
		}
	}
}
func TestLatencyExtremaOutsideReservoir(t *testing.T) {
	c := newLatencyCollector(0, 1)
	c.Add(9 * time.Millisecond)
	c.Add(time.Millisecond)
	c.Add(4 * time.Millisecond)
	m := c.Snapshot()
	if m.MinMS != 1 || m.MaxMS != 9 {
		t.Fatalf("extrema: %+v", m)
	}
}
