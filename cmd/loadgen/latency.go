package main

import (
	"encoding/json"
	"math"
	"math/rand"
	"sort"
	"sync"
	"time"
)

const maxLatencySamples = 1_000_000

type loadgenPayload struct {
	RunID             string `json:"run_id"`
	PublisherID       string `json:"publisher_id"`
	SentAtElapsedNS   int64  `json:"sent_at_elapsed_ns"`
	ScenarioElapsedNS int64  `json:"scenario_elapsed_ns,omitempty"`
}

type latencyMetrics struct {
	Samples           uint64  `json:"samples"`
	PercentileSamples int     `json:"percentile_samples"`
	MeanMS            float64 `json:"mean_ms"`
	P50MS             float64 `json:"p50_ms"`
	P95MS             float64 `json:"p95_ms"`
	P99MS             float64 `json:"p99_ms"`
}

type subscriberLatencyResult struct {
	ClientID              string         `json:"client_id"`
	Received              uint64         `json:"received"`
	DeliverReceivedPerSec float64        `json:"deliver_received_per_sec"`
	Latency               latencyMetrics `json:"latency"`
}

type latencyCollector struct {
	mu      sync.Mutex
	limit   int
	count   uint64
	sumNS   float64
	samples []int64
	random  *rand.Rand
}

func newLatencyCollector(limit int, seed int64) *latencyCollector {
	if limit < 0 {
		limit = 0
	}
	return &latencyCollector{
		limit:   limit,
		samples: make([]int64, 0, min(limit, 1024)),
		random:  rand.New(rand.NewSource(seed)),
	}
}

func (c *latencyCollector) Add(latency time.Duration) {
	if latency < 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	c.count++
	value := latency.Nanoseconds()
	c.sumNS += float64(value)
	if len(c.samples) < c.limit {
		c.samples = append(c.samples, value)
		return
	}
	index := c.random.Int63n(int64(c.count))
	if index < int64(c.limit) {
		c.samples[index] = value
	}
}

func (c *latencyCollector) Snapshot() latencyMetrics {
	c.mu.Lock()
	count := c.count
	sumNS := c.sumNS
	samples := append([]int64(nil), c.samples...)
	c.mu.Unlock()

	metrics := latencyMetrics{
		Samples:           count,
		PercentileSamples: len(samples),
	}
	if count > 0 {
		metrics.MeanMS = sumNS / float64(count) / float64(time.Millisecond)
	}
	if len(samples) == 0 {
		return metrics
	}
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	metrics.P50MS = nearestRankMS(samples, 0.50)
	metrics.P95MS = nearestRankMS(samples, 0.95)
	metrics.P99MS = nearestRankMS(samples, 0.99)
	return metrics
}

func nearestRankMS(sortedSamples []int64, percentile float64) float64 {
	index := int(math.Ceil(percentile*float64(len(sortedSamples)))) - 1
	index = max(index, 0)
	return float64(sortedSamples[index]) / float64(time.Millisecond)
}

func measureLatency(payload []byte, runID string, runStarted, observedAt time.Time) (time.Duration, bool) {
	latency, _, ok := measureLatencyAndPublisher(payload, runID, runStarted, observedAt)
	return latency, ok
}

func measureLatencyAndPublisher(payload []byte, runID string, runStarted, observedAt time.Time) (time.Duration, string, bool) {
	latency, publisherID, _, ok := measureLatencyAndPublisherDetails(payload, runID, runStarted, observedAt)
	return latency, publisherID, ok
}

func measureLatencyAndPublisherDetails(payload []byte, runID string, runStarted, observedAt time.Time) (time.Duration, string, time.Duration, bool) {
	var sent loadgenPayload
	if err := json.Unmarshal(payload, &sent); err != nil || sent.RunID != runID ||
		sent.PublisherID == "" || sent.SentAtElapsedNS < 0 || sent.ScenarioElapsedNS < 0 {
		return 0, "", 0, false
	}
	elapsedNS := observedAt.Sub(runStarted).Nanoseconds()
	latencyNS := elapsedNS - sent.SentAtElapsedNS
	if latencyNS < 0 {
		return 0, "", 0, false
	}
	return time.Duration(latencyNS), sent.PublisherID, time.Duration(sent.ScenarioElapsedNS), true
}
