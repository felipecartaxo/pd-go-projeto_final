package main

import (
	"context"
	"log/slog"
	"time"

	"github.com/felipecartaxo/pd-go-projeto_final/internal/broker"
)

type brokerThroughputRates struct {
	PublishReceivedPerSec       float64
	PublishAcceptedPerSec       float64
	DeliverAttemptsPerSec       float64
	RateLimitedPerSec           float64
	InputDroppedPerSec          float64
	OutputDroppedPerSec         float64
	NoSubscribersPerSec         float64
	DeliveryWriteFailuresPerSec float64
	DroppedEventsPerSec         float64
}

func calculateBrokerThroughput(previous, current broker.Metrics, elapsed time.Duration) brokerThroughputRates {
	rates := brokerThroughputRates{
		PublishReceivedPerSec:       counterRate(previous.PublishedReceived, current.PublishedReceived, elapsed),
		PublishAcceptedPerSec:       counterRate(previous.PublishedAccepted, current.PublishedAccepted, elapsed),
		DeliverAttemptsPerSec:       counterRate(previous.DeliverAttempts, current.DeliverAttempts, elapsed),
		RateLimitedPerSec:           counterRate(previous.RateLimited, current.RateLimited, elapsed),
		InputDroppedPerSec:          counterRate(previous.InputDropped, current.InputDropped, elapsed),
		OutputDroppedPerSec:         counterRate(previous.OutputDropped, current.OutputDropped, elapsed),
		NoSubscribersPerSec:         counterRate(previous.NoSubscribers, current.NoSubscribers, elapsed),
		DeliveryWriteFailuresPerSec: counterRate(previous.DeliveryWriteFailures, current.DeliveryWriteFailures, elapsed),
	}
	rates.DroppedEventsPerSec = rates.RateLimitedPerSec + rates.InputDroppedPerSec +
		rates.OutputDroppedPerSec + rates.NoSubscribersPerSec
	return rates
}

func counterRate(previous, current uint64, elapsed time.Duration) float64 {
	if elapsed <= 0 {
		return 0
	}
	delta := current - previous
	if current < previous {
		delta = current
	}
	return float64(delta) / elapsed.Seconds()
}

func reportThroughput(ctx context.Context, server *broker.Server, brokerID int, done chan<- struct{}) {
	defer close(done)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	previous := server.Metrics()
	previousAt := time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			now := time.Now()
			current := server.Metrics()
			rates := calculateBrokerThroughput(previous, current, now.Sub(previousAt))
			logBrokerRates("broker throughput interval", brokerID, now.Sub(previousAt), rates)
			previous = current
			previousAt = now
		}
	}
}

func logBrokerRates(event string, brokerID int, elapsed time.Duration, rates brokerThroughputRates) {
	slog.Info(event,
		"broker_id", brokerID,
		"window_ms", elapsed.Milliseconds(),
		"publish_received_per_sec", rates.PublishReceivedPerSec,
		"publish_accepted_per_sec", rates.PublishAcceptedPerSec,
		"deliver_attempted_per_sec", rates.DeliverAttemptsPerSec,
		"rate_limited_per_sec", rates.RateLimitedPerSec,
		"no_subscribers_per_sec", rates.NoSubscribersPerSec,
		"input_dropped_per_sec", rates.InputDroppedPerSec,
		"output_dropped_per_sec", rates.OutputDroppedPerSec,
		"dropped_events_per_sec", rates.DroppedEventsPerSec,
		"delivery_write_failures_per_sec", rates.DeliveryWriteFailuresPerSec,
	)
}
