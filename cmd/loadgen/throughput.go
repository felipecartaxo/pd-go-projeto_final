package main

import "time"

type throughputMetrics struct {
	LoadDurationMS        int64   `json:"load_duration_ms"`
	PublishOfferedPerSec  float64 `json:"publish_offered_per_sec"`
	PublishSentPerSec     float64 `json:"publish_sent_per_sec"`
	DeliverReceivedPerSec float64 `json:"deliver_received_per_sec"`
}

type publisherThroughputResult struct {
	ClientID              string  `json:"client_id"`
	Offered               uint64  `json:"offered"`
	Sent                  uint64  `json:"sent"`
	DeliveriesReceived    uint64  `json:"deliveries_received"`
	PublishOfferedPerSec  float64 `json:"publish_offered_per_sec"`
	PublishSentPerSec     float64 `json:"publish_sent_per_sec"`
	DeliverReceivedPerSec float64 `json:"deliver_received_per_sec"`
}

func calculateThroughput(offered, sent, received uint64, elapsed time.Duration) throughputMetrics {
	if elapsed < 0 {
		elapsed = 0
	}
	return throughputMetrics{
		LoadDurationMS:        elapsed.Milliseconds(),
		PublishOfferedPerSec:  throughputRate(offered, elapsed),
		PublishSentPerSec:     throughputRate(sent, elapsed),
		DeliverReceivedPerSec: throughputRate(received, elapsed),
	}
}

func throughputRate(count uint64, elapsed time.Duration) float64 {
	if elapsed <= 0 {
		return 0
	}
	return float64(count) / elapsed.Seconds()
}
