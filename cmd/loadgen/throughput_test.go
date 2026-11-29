package main

import (
	"testing"
	"time"
)

func TestCalculateThroughputUsesLoadWindowAndObservedCounts(t *testing.T) {
	got := calculateThroughput(900, 800, 700, 10*time.Second)
	if got.LoadDurationMS != 10000 {
		t.Fatalf("load duration = %d ms, want 10000", got.LoadDurationMS)
	}
	if got.PublishOfferedPerSec != 90 || got.PublishSentPerSec != 80 || got.DeliverReceivedPerSec != 70 {
		t.Fatalf("throughput = %#v", got)
	}
}

func TestCalculateThroughputReturnsZeroForNonPositiveWindow(t *testing.T) {
	for _, elapsed := range []time.Duration{0, -time.Second} {
		got := calculateThroughput(10, 8, 6, elapsed)
		if got.PublishOfferedPerSec != 0 || got.PublishSentPerSec != 0 || got.DeliverReceivedPerSec != 0 {
			t.Errorf("throughput for %s = %#v, want zero rates", elapsed, got)
		}
	}
}

func TestThroughputRateForSubscriberUsesObservedDeliveries(t *testing.T) {
	if got := throughputRate(35, 10*time.Second); got != 3.5 {
		t.Fatalf("throughputRate() = %f, want 3.5", got)
	}
	if got := throughputRate(1, 0); got != 0 {
		t.Fatalf("throughputRate() for zero duration = %f, want zero", got)
	}
}
