package main

import (
	"sync/atomic"
	"time"
)

const (
	burstActiveDuration = time.Second
	burstQuietDuration  = time.Second
	burstCycleDuration  = burstActiveDuration + burstQuietDuration
)

type burstPhase uint8

const (
	burstPhaseActive burstPhase = iota
	burstPhaseQuiet
)

func (p burstPhase) String() string {
	if p == burstPhaseActive {
		return "burst"
	}
	return "quiet"
}

func intermittentBurstPhase(elapsed time.Duration) burstPhase {
	if elapsed < 0 {
		elapsed = 0
	}
	if elapsed%burstCycleDuration < burstActiveDuration {
		return burstPhaseActive
	}
	return burstPhaseQuiet
}

func intermittentPhaseDuration(elapsed time.Duration, phase burstPhase) time.Duration {
	if elapsed <= 0 {
		return 0
	}
	fullCycles := elapsed / burstCycleDuration
	remainder := elapsed % burstCycleDuration
	duration := fullCycles * burstActiveDuration
	if phase == burstPhaseQuiet {
		duration = fullCycles * burstQuietDuration
		if remainder > burstActiveDuration {
			duration += remainder - burstActiveDuration
		}
		return duration
	}
	if remainder < burstActiveDuration {
		duration += remainder
	} else {
		duration += burstActiveDuration
	}
	return duration
}

type intermittentPublisherResult struct {
	ClientID              string         `json:"client_id"`
	Offered               uint64         `json:"offered"`
	Sent                  uint64         `json:"sent"`
	DeliveriesReceived    uint64         `json:"deliveries_received"`
	PublishOfferedPerSec  float64        `json:"publish_offered_per_sec"`
	PublishSentPerSec     float64        `json:"publish_sent_per_sec"`
	DeliverReceivedPerSec float64        `json:"deliver_received_per_sec"`
	Latency               latencyMetrics `json:"latency"`
}

type intermittentBurstPhaseResult struct {
	Phase      string                        `json:"phase"`
	DurationMS int64                         `json:"duration_ms"`
	Publishers []intermittentPublisherResult `json:"publishers"`
}

type intermittentPublisherAccumulator struct {
	offered  atomic.Uint64
	sent     atomic.Uint64
	received atomic.Uint64
	latency  *latencyCollector
}

type intermittentBurstAccumulator struct {
	publishers [][]intermittentPublisherAccumulator
}

func newIntermittentBurstAccumulator(publishers int) *intermittentBurstAccumulator {
	result := &intermittentBurstAccumulator{
		publishers: make([][]intermittentPublisherAccumulator, publishers),
	}
	collectorLimit := maxLatencySamples / max(1, publishers*2)
	for publisherIndex := range result.publishers {
		result.publishers[publisherIndex] = make([]intermittentPublisherAccumulator, 2)
		for phaseIndex := range result.publishers[publisherIndex] {
			result.publishers[publisherIndex][phaseIndex].latency =
				newLatencyCollector(collectorLimit, int64(publisherIndex*2+phaseIndex+1))
		}
	}
	return result
}

func (a *intermittentBurstAccumulator) RecordPublish(publisherIndex int, phase burstPhase) {
	if a == nil || publisherIndex < 0 || publisherIndex >= len(a.publishers) {
		return
	}
	a.publishers[publisherIndex][phase].offered.Add(1)
}

func (a *intermittentBurstAccumulator) RecordPublishSent(publisherIndex int, phase burstPhase) {
	if a == nil || publisherIndex < 0 || publisherIndex >= len(a.publishers) {
		return
	}
	a.publishers[publisherIndex][phase].sent.Add(1)
}

func (a *intermittentBurstAccumulator) RecordDelivery(publisherIndex int, phase burstPhase, latency time.Duration) {
	if a == nil || publisherIndex < 0 || publisherIndex >= len(a.publishers) {
		return
	}
	publisher := &a.publishers[publisherIndex][phase]
	publisher.received.Add(1)
	publisher.latency.Add(latency)
}

func (a *intermittentBurstAccumulator) Snapshot(elapsed time.Duration, publisherIDs []string) []intermittentBurstPhaseResult {
	if a == nil {
		return nil
	}
	results := make([]intermittentBurstPhaseResult, 0, 2)
	for _, phase := range []burstPhase{burstPhaseActive, burstPhaseQuiet} {
		duration := intermittentPhaseDuration(elapsed, phase)
		phaseResult := intermittentBurstPhaseResult{
			Phase:      phase.String(),
			DurationMS: duration.Milliseconds(),
			Publishers: make([]intermittentPublisherResult, len(a.publishers)),
		}
		for publisherIndex := range a.publishers {
			metrics := &a.publishers[publisherIndex][phase]
			offered := metrics.offered.Load()
			sent := metrics.sent.Load()
			received := metrics.received.Load()
			phaseResult.Publishers[publisherIndex] = intermittentPublisherResult{
				ClientID:              publisherIDs[publisherIndex],
				Offered:               offered,
				Sent:                  sent,
				DeliveriesReceived:    received,
				PublishOfferedPerSec:  throughputRate(offered, duration),
				PublishSentPerSec:     throughputRate(sent, duration),
				DeliverReceivedPerSec: throughputRate(received, duration),
				Latency:               metrics.latency.Snapshot(),
			}
		}
		results = append(results, phaseResult)
	}
	return results
}
