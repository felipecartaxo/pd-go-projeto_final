package main

import (
	"testing"
	"time"

	"github.com/felipecartaxo/pd-go-projeto_final/internal/broker"
)

func TestCalculateBrokerThroughputUsesCounterDeltas(t *testing.T) {
	previous := broker.Metrics{
		PublishedReceived:     10,
		PublishedAccepted:     8,
		RateLimited:           1,
		InputDropped:          2,
		OutputDropped:         3,
		NoSubscribers:         1,
		DeliverAttempts:       12,
		DeliveryWriteFailures: 1,
	}
	current := broker.Metrics{
		PublishedReceived:     16,
		PublishedAccepted:     12,
		RateLimited:           3,
		InputDropped:          4,
		OutputDropped:         7,
		NoSubscribers:         2,
		DeliverAttempts:       20,
		DeliveryWriteFailures: 2,
	}

	got := calculateBrokerThroughput(previous, current, 2*time.Second)
	if got.PublishReceivedPerSec != 3 || got.PublishAcceptedPerSec != 2 || got.DeliverAttemptsPerSec != 4 {
		t.Fatalf("processing rates = %#v", got)
	}
	if got.RateLimitedPerSec != 1 || got.InputDroppedPerSec != 1 || got.OutputDroppedPerSec != 2 ||
		got.NoSubscribersPerSec != 0.5 || got.DeliveryWriteFailuresPerSec != 0.5 || got.DroppedEventsPerSec != 4.5 {
		t.Fatalf("discard rates = %#v", got)
	}
}

func TestCalculateBrokerThroughputZeroWindow(t *testing.T) {
	current := broker.Metrics{PublishedAccepted: 4, DeliverAttempts: 6}
	got := calculateBrokerThroughput(broker.Metrics{}, current, 0)
	if got.PublishAcceptedPerSec != 0 || got.DeliverAttemptsPerSec != 0 || got.DroppedEventsPerSec != 0 {
		t.Fatalf("zero-window throughput = %#v", got)
	}
}
