package main

import (
	"encoding/json"
	"testing"
	"time"
)

func TestMeasureLatencyUsesRunRelativeElapsedTime(t *testing.T) {
	runStarted := time.Now()
	payload, err := json.Marshal(loadgenPayload{
		RunID:           "run-1",
		PublisherID:     "loadgen-pub-0",
		SentAtElapsedNS: int64(7 * time.Millisecond),
	})
	if err != nil {
		t.Fatal(err)
	}

	got, publisherID, ok := measureLatencyAndPublisher(payload, "run-1", runStarted, runStarted.Add(19*time.Millisecond))
	if !ok {
		t.Fatal("measureLatency() did not accept a matching run payload")
	}
	if want := 12 * time.Millisecond; got != want {
		t.Fatalf("measureLatency() = %s, want %s", got, want)
	}
	if publisherID != "loadgen-pub-0" {
		t.Fatalf("publisher ID = %q, want loadgen-pub-0", publisherID)
	}
}

func TestMeasureLatencyRejectsForeignRunAndNegativeResult(t *testing.T) {
	runStarted := time.Now()
	tests := []struct {
		name        string
		runID       string
		sentElapsed int64
		observed    time.Duration
	}{
		{name: "foreign run", runID: "other", sentElapsed: int64(time.Millisecond), observed: 2 * time.Millisecond},
		{name: "future send", runID: "run-1", sentElapsed: int64(3 * time.Millisecond), observed: 2 * time.Millisecond},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			payload, err := json.Marshal(loadgenPayload{RunID: tt.runID, PublisherID: "loadgen-pub-0", SentAtElapsedNS: tt.sentElapsed})
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := measureLatency(payload, "run-1", runStarted, runStarted.Add(tt.observed)); ok {
				t.Fatal("measureLatency() accepted an invalid sample")
			}
		})
	}
}

func TestMeasureLatencyDetailsReturnsScenarioElapsedTime(t *testing.T) {
	runStarted := time.Now()
	payload, err := json.Marshal(loadgenPayload{
		RunID:             "run-1",
		PublisherID:       "loadgen-pub-0",
		SentAtElapsedNS:   int64(7 * time.Millisecond),
		ScenarioElapsedNS: int64(3 * time.Millisecond),
	})
	if err != nil {
		t.Fatal(err)
	}

	got, publisherID, scenarioElapsed, ok := measureLatencyAndPublisherDetails(
		payload, "run-1", runStarted, runStarted.Add(19*time.Millisecond),
	)
	if !ok || got != 12*time.Millisecond || publisherID != "loadgen-pub-0" ||
		scenarioElapsed != 3*time.Millisecond {
		t.Fatalf("measurement = %s/%q/%s/%v", got, publisherID, scenarioElapsed, ok)
	}
}

func TestLatencyCollectorComputesMeanAndNearestRankPercentiles(t *testing.T) {
	collector := newLatencyCollector(100, 1)
	for sample := 1; sample <= 100; sample++ {
		collector.Add(time.Duration(sample) * time.Millisecond)
	}

	got := collector.Snapshot()
	if got.Samples != 100 || got.PercentileSamples != 100 {
		t.Fatalf("sample counts = %d/%d, want 100/100", got.Samples, got.PercentileSamples)
	}
	if got.MeanMS != 50.5 || got.P50MS != 50 || got.P95MS != 95 || got.P99MS != 99 {
		t.Fatalf("latency metrics = %#v", got)
	}
}

func TestLatencyCollectorBoundsPercentileSamples(t *testing.T) {
	collector := newLatencyCollector(3, 1)
	var sum time.Duration
	for sample := 1; sample <= 10; sample++ {
		latency := time.Duration(sample) * time.Millisecond
		sum += latency
		collector.Add(latency)
	}

	got := collector.Snapshot()
	if got.Samples != 10 || got.PercentileSamples != 3 {
		t.Fatalf("sample counts = %d/%d, want 10/3", got.Samples, got.PercentileSamples)
	}
	if got.MeanMS != float64(sum)/float64(10*time.Millisecond) {
		t.Fatalf("mean latency = %f ms", got.MeanMS)
	}
	if got.P50MS < 1 || got.P99MS > 10 {
		t.Fatalf("reservoir percentiles out of input range: %#v", got)
	}
}

func TestLatencyCollectorWithoutPercentileBudgetKeepsMean(t *testing.T) {
	collector := newLatencyCollector(0, 1)
	collector.Add(2 * time.Millisecond)
	collector.Add(4 * time.Millisecond)

	got := collector.Snapshot()
	if got.Samples != 2 || got.PercentileSamples != 0 || got.MeanMS != 3 {
		t.Fatalf("zero-budget metrics = %#v", got)
	}
	if got.P50MS != 0 || got.P95MS != 0 || got.P99MS != 0 {
		t.Fatalf("percentiles without samples = %#v, want zero", got)
	}
}
