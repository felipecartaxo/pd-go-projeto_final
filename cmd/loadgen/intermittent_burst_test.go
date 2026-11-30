package main

import (
	"encoding/csv"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestIntermittentBurstPhaseAlternates(t *testing.T) {
	tests := []struct {
		elapsed time.Duration
		want    burstPhase
	}{
		{elapsed: 0, want: burstPhaseActive},
		{elapsed: 999 * time.Millisecond, want: burstPhaseActive},
		{elapsed: time.Second, want: burstPhaseQuiet},
		{elapsed: 1999 * time.Millisecond, want: burstPhaseQuiet},
		{elapsed: 2 * time.Second, want: burstPhaseActive},
	}

	for _, tt := range tests {
		if got := intermittentBurstPhase(tt.elapsed); got != tt.want {
			t.Errorf("intermittentBurstPhase(%s) = %v, want %v", tt.elapsed, got, tt.want)
		}
	}
}

func TestIntermittentBurstPhaseDurationCountsPartialCycle(t *testing.T) {
	elapsed := 2500 * time.Millisecond
	if got, want := intermittentPhaseDuration(elapsed, burstPhaseActive), 1500*time.Millisecond; got != want {
		t.Errorf("active phase duration = %s, want %s", got, want)
	}
	if got, want := intermittentPhaseDuration(elapsed, burstPhaseQuiet), time.Second; got != want {
		t.Errorf("quiet phase duration = %s, want %s", got, want)
	}
}

func TestIntermittentBurstMetricsSeparatePublisherRatesByPhase(t *testing.T) {
	accumulator := newIntermittentBurstAccumulator(2)
	accumulator.RecordPublish(0, burstPhaseActive)
	accumulator.RecordPublish(0, burstPhaseActive)
	accumulator.RecordPublishSent(0, burstPhaseActive)
	accumulator.RecordDelivery(0, burstPhaseActive, 5*time.Millisecond)
	accumulator.RecordDelivery(0, burstPhaseActive, 7*time.Millisecond)
	accumulator.RecordPublish(1, burstPhaseQuiet)
	accumulator.RecordPublishSent(1, burstPhaseQuiet)
	accumulator.RecordDelivery(1, burstPhaseQuiet, 10*time.Millisecond)

	got := accumulator.Snapshot(2500*time.Millisecond, []string{"pub-0", "pub-1"})
	if len(got) != 2 || got[0].Phase != "burst" || got[1].Phase != "quiet" {
		t.Fatalf("phase results = %#v", got)
	}
	active := got[0].Publishers[0]
	if active.Offered != 2 || active.Sent != 1 || active.DeliveriesReceived != 2 ||
		active.PublishOfferedPerSec != 2/1.5 || active.Latency.Samples != 2 {
		t.Errorf("active publisher metrics = %#v", active)
	}
	quiet := got[1].Publishers[1]
	if quiet.Offered != 1 || quiet.Sent != 1 || quiet.DeliveriesReceived != 1 ||
		quiet.PublishOfferedPerSec != 1 || quiet.Latency.Samples != 1 {
		t.Errorf("quiet publisher metrics = %#v", quiet)
	}
}

func TestIntermittentBurstMetricsExportJSONAndCSV(t *testing.T) {
	metrics := []intermittentBurstPhaseResult{{
		Phase:      "burst",
		DurationMS: 1000,
		Publishers: []intermittentPublisherResult{{
			ClientID:           "pub-0",
			Offered:            10,
			Sent:               9,
			DeliveriesReceived: 8,
			Latency:            latencyMetrics{Samples: 8, P95MS: 4.5},
		}},
	}}

	jsonPath := filepath.Join(t.TempDir(), "metrics.json")
	if err := writeResult(jsonPath, result{IntermittentBurstMetrics: metrics}); err != nil {
		t.Fatalf("write JSON result: %v", err)
	}
	data, err := os.ReadFile(jsonPath)
	if err != nil {
		t.Fatalf("read JSON result: %v", err)
	}
	var decoded struct {
		Metrics []intermittentBurstPhaseResult `json:"intermittent_burst_metrics"`
	}
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("decode JSON result: %v", err)
	}
	if len(decoded.Metrics) != 1 || decoded.Metrics[0].Publishers[0].Latency.P95MS != 4.5 {
		t.Fatalf("decoded metrics = %#v", decoded.Metrics)
	}

	csvPath := filepath.Join(t.TempDir(), "metrics.csv")
	if err := writeResult(csvPath, result{IntermittentBurstMetrics: metrics}); err != nil {
		t.Fatalf("write CSV result: %v", err)
	}
	csvFile, err := os.Open(csvPath)
	if err != nil {
		t.Fatalf("open CSV result: %v", err)
	}
	defer csvFile.Close()
	records, err := csv.NewReader(csvFile).ReadAll()
	if err != nil {
		t.Fatalf("read CSV result: %v", err)
	}
	headerIndex := -1
	for index, column := range records[0] {
		if column == "intermittent_burst_metrics_json" {
			headerIndex = index
			break
		}
	}
	if headerIndex < 0 || !strings.Contains(records[1][headerIndex], `"phase":"burst"`) {
		t.Fatalf("CSV intermittent metrics missing: %v", records)
	}
}
