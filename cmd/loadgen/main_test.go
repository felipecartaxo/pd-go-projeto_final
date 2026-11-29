package main

import (
	"encoding/csv"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/felipecartaxo/pd-go-projeto_final/pkg/pubsub"
)

func TestWriteResultJSONExportsEachMetric(t *testing.T) {
	path := filepath.Join(t.TempDir(), "results.json")
	want := result{
		Scenario:    "fairness",
		RunID:       "run-001",
		StartedAt:   time.Date(2026, time.November, 21, 12, 0, 0, 0, time.UTC),
		DurationMS:  15000,
		Publishers:  2,
		Subscribers: 20,
		Topic:       "leilao/lances",
		Topics:      []string{"leilao/lances", "leilao/resultado"},
		Offered:     900,
		Sent:        800,
		Received:    700,
		RateLimited: 100,
		Throughput: throughputMetrics{
			LoadDurationMS:        10000,
			PublishOfferedPerSec:  90,
			PublishSentPerSec:     80,
			DeliverReceivedPerSec: 70,
		},
		PublisherMetrics: []publisherThroughputResult{{
			ClientID:              "loadgen-pub-0",
			Offered:               900,
			Sent:                  800,
			DeliveriesReceived:    700,
			PublishOfferedPerSec:  90,
			PublishSentPerSec:     80,
			DeliverReceivedPerSec: 70,
		}},
		LatencySamples:           680,
		LatencyPercentileSamples: 680,
		LatencyUnmeasured:        20,
		LatencyMeanMS:            4.25,
		LatencyP50MS:             3.1,
		LatencyP95MS:             8.7,
		LatencyP99MS:             12.4,
		SubscriberMetrics: []subscriberLatencyResult{{
			ClientID:              "loadgen-sub-0",
			Received:              35,
			DeliverReceivedPerSec: 3.5,
			Latency: latencyMetrics{
				Samples:           35,
				PercentileSamples: 35,
				MeanMS:            4.5,
				P50MS:             3.2,
				P95MS:             9.1,
				P99MS:             11.7,
			},
		}},
		GoVersion:  "go1.26.1",
		GOOS:       "windows",
		GOARCH:     "amd64",
		CPUCount:   8,
		GOMAXPROCS: 1,
		Note:       "test result",
	}

	if err := writeResult(path, want); err != nil {
		t.Fatalf("writeResult() error = %v", err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile() error = %v", err)
	}
	var got map[string]json.RawMessage
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}

	for field, expected := range map[string]uint64{
		"publishers":                 2,
		"subscribers":                20,
		"offered":                    900,
		"sent":                       800,
		"received":                   700,
		"rate_limited":               100,
		"latency_samples":            680,
		"latency_percentile_samples": 680,
		"latency_unmeasured":         20,
	} {
		value, ok := got[field]
		if !ok {
			t.Errorf("JSON result missing %q", field)
			continue
		}
		var actual uint64
		if err := json.Unmarshal(value, &actual); err != nil {
			t.Errorf("JSON result %q = %s; expected number: %v", field, value, err)
			continue
		}
		if actual != expected {
			t.Errorf("JSON result %q = %d, want %d", field, actual, expected)
		}
	}
	for field, expected := range map[string]float64{
		"latency_mean_ms": 4.25,
		"latency_p50_ms":  3.1,
		"latency_p95_ms":  8.7,
		"latency_p99_ms":  12.4,
	} {
		var actual float64
		if err := json.Unmarshal(got[field], &actual); err != nil {
			t.Errorf("JSON result %q = %s; expected number: %v", field, got[field], err)
			continue
		}
		if actual != expected {
			t.Errorf("JSON result %q = %f, want %f", field, actual, expected)
		}
	}
	var topics []string
	if err := json.Unmarshal(got["topics"], &topics); err != nil {
		t.Fatalf("JSON result topics = %s; expected topic list: %v", got["topics"], err)
	}
	if strings.Join(topics, ",") != "leilao/lances,leilao/resultado" {
		t.Fatalf("JSON result topics = %v", topics)
	}
	var subscribers []subscriberLatencyResult
	if err := json.Unmarshal(got["subscriber_metrics"], &subscribers); err != nil {
		t.Fatalf("JSON subscriber metrics = %s; expected structured data: %v", got["subscriber_metrics"], err)
	}
	if len(subscribers) != 1 || subscribers[0].ClientID != "loadgen-sub-0" ||
		subscribers[0].Latency.P95MS != 9.1 || subscribers[0].Received != 35 || subscribers[0].DeliverReceivedPerSec != 3.5 {
		t.Fatalf("JSON subscriber metrics = %#v", subscribers)
	}
	var throughput throughputMetrics
	if err := json.Unmarshal(got["throughput"], &throughput); err != nil {
		t.Fatalf("JSON throughput = %s; expected structured metrics: %v", got["throughput"], err)
	}
	if throughput.LoadDurationMS != 10000 || throughput.PublishOfferedPerSec != 90 ||
		throughput.PublishSentPerSec != 80 || throughput.DeliverReceivedPerSec != 70 {
		t.Fatalf("JSON throughput = %#v", throughput)
	}
	var publishers []publisherThroughputResult
	if err := json.Unmarshal(got["publisher_metrics"], &publishers); err != nil {
		t.Fatalf("JSON publisher metrics = %s; expected structured metrics: %v", got["publisher_metrics"], err)
	}
	if len(publishers) != 1 || publishers[0].Offered != 900 || publishers[0].Sent != 800 ||
		publishers[0].DeliveriesReceived != 700 || publishers[0].DeliverReceivedPerSec != 70 {
		t.Fatalf("JSON publisher metrics = %#v", publishers)
	}
}

func TestWriteResultCSVIncludesEnvironmentAndRunIdentity(t *testing.T) {
	path := filepath.Join(t.TempDir(), "results.csv")
	want := result{
		Scenario:    "fanout",
		RunID:       "run-001",
		StartedAt:   time.Date(2026, time.November, 21, 12, 0, 0, 0, time.UTC),
		DurationMS:  30000,
		Publishers:  1,
		Subscribers: 20,
		Topic:       "loadgen/fanout-manual",
		Topics:      []string{"loadgen/fanout-manual", "loadgen/fanout-result"},
		Offered:     1499,
		Sent:        1499,
		Received:    29980,
		RateLimited: 0,
		Throughput: throughputMetrics{
			LoadDurationMS:        30000,
			PublishOfferedPerSec:  49.96666666666667,
			PublishSentPerSec:     49.96666666666667,
			DeliverReceivedPerSec: 999.3333333333334,
		},
		PublisherMetrics: []publisherThroughputResult{{
			ClientID:              "loadgen-pub-0",
			Offered:               1499,
			Sent:                  1499,
			DeliveriesReceived:    29980,
			PublishOfferedPerSec:  49.96666666666667,
			PublishSentPerSec:     49.96666666666667,
			DeliverReceivedPerSec: 999.3333333333334,
		}},
		LatencySamples:           29980,
		LatencyPercentileSamples: 29980,
		LatencyUnmeasured:        0,
		LatencyMeanMS:            3.125,
		LatencyP50MS:             2.5,
		LatencyP95MS:             6.75,
		LatencyP99MS:             10.125,
		SubscriberMetrics: []subscriberLatencyResult{{
			ClientID:              "loadgen-sub-0",
			Received:              1499,
			DeliverReceivedPerSec: 49.96666666666667,
			Latency: latencyMetrics{
				Samples:           1499,
				PercentileSamples: 1499,
				MeanMS:            3.125,
				P50MS:             2.5,
				P95MS:             6.75,
				P99MS:             10.125,
			},
		}},
		GoVersion:  "go1.26.1",
		GOOS:       "windows",
		GOARCH:     "amd64",
		CPUCount:   8,
		GOMAXPROCS: 1,
		Note:       "test result",
	}

	if err := writeResult(path, want); err != nil {
		t.Fatalf("writeResult() error = %v", err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile() error = %v", err)
	}
	text := string(data)
	for _, field := range []string{
		"run_id",
		"topic",
		"go_version",
		"goos",
		"goarch",
		"cpu_count",
		"gomaxprocs",
		"run-001",
		"loadgen/fanout-manual",
		"loadgen/fanout-result",
		"go1.26.1",
		"windows",
		"amd64",
		"latency_mean_ms",
		"latency_p50_ms",
		"latency_p95_ms",
		"latency_p99_ms",
		"subscriber_metrics_json",
		"publisher_metrics_json",
		"load_duration_ms",
		"publish_offered_per_sec",
		"publish_sent_per_sec",
		"deliver_received_per_sec",
		"3.125",
		"6.750",
	} {
		if !strings.Contains(text, field) {
			t.Errorf("CSV result missing %q:\n%s", field, text)
		}
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	records, err := csv.NewReader(file).ReadAll()
	if closeErr := file.Close(); closeErr != nil {
		t.Fatal(closeErr)
	}
	if err != nil {
		t.Fatalf("parse CSV result: %v", err)
	}
	if len(records) != 2 || len(records[0]) != len(records[1]) {
		t.Fatalf("CSV records have inconsistent shape: %d rows", len(records))
	}
	columns := make(map[string]string, len(records[0]))
	for i, name := range records[0] {
		columns[name] = records[1][i]
	}
	if columns["latency_p95_ms"] != "6.750" {
		t.Errorf("CSV latency_p95_ms = %q, want 6.750", columns["latency_p95_ms"])
	}
	if columns["latency_samples"] != "29980" {
		t.Errorf("CSV latency_samples = %q, want 29980", columns["latency_samples"])
	}
	if columns["load_duration_ms"] != "30000" || columns["publish_offered_per_sec"] != "49.967" ||
		columns["publish_sent_per_sec"] != "49.967" || columns["deliver_received_per_sec"] != "999.333" {
		t.Errorf("CSV throughput columns = %q/%q/%q/%q", columns["load_duration_ms"], columns["publish_offered_per_sec"], columns["publish_sent_per_sec"], columns["deliver_received_per_sec"])
	}
	var publishers []publisherThroughputResult
	if err := json.Unmarshal([]byte(columns["publisher_metrics_json"]), &publishers); err != nil {
		t.Fatalf("parse CSV publisher_metrics_json: %v", err)
	}
	if len(publishers) != 1 || publishers[0].DeliveriesReceived != 29980 ||
		publishers[0].DeliverReceivedPerSec != 999.3333333333334 {
		t.Fatalf("CSV publisher metrics = %#v", publishers)
	}
	var subscribers []subscriberLatencyResult
	if err := json.Unmarshal([]byte(columns["subscriber_metrics_json"]), &subscribers); err != nil {
		t.Fatalf("parse CSV subscriber_metrics_json: %v", err)
	}
	if len(subscribers) != 1 || subscribers[0].Latency.P99MS != 10.125 || subscribers[0].DeliverReceivedPerSec != 49.96666666666667 {
		t.Fatalf("CSV subscriber metrics = %#v", subscribers)
	}
	if _, err := strconv.ParseFloat(columns["latency_mean_ms"], 64); err != nil {
		t.Errorf("CSV latency_mean_ms is not numeric: %q", columns["latency_mean_ms"])
	}
}

func TestTopicForSequenceUsesRoundRobin(t *testing.T) {
	topics := []string{"auction", "bids", "results"}
	want := []string{"auction", "bids", "results", "auction", "bids", "results"}
	for sequence, expected := range want {
		if got := topicForSequence(topics, uint64(sequence)); got != expected {
			t.Errorf("topicForSequence(%d) = %q, want %q", sequence, got, expected)
		}
	}
}

func TestRateLimitedEventsDoNotTriggerPublisherTick(t *testing.T) {
	ctxDone := make(chan struct{})
	events := make(chan pubsub.Event)
	ticks := make(chan time.Time, 1)
	result := make(chan struct {
		publish     bool
		rateLimited uint64
	}, 1)
	go func() {
		publish, rateLimited := waitForPublisherTick(ctxDone, events, ticks)
		result <- struct {
			publish     bool
			rateLimited uint64
		}{publish: publish, rateLimited: rateLimited}
	}()
	events <- pubsub.Event{Type: pubsub.EventRateLimited}

	select {
	case <-result:
		t.Fatal("rate-limited event triggered a publication")
	case <-time.After(20 * time.Millisecond):
	}

	ticks <- time.Now()
	got := <-result
	if !got.publish {
		t.Fatal("publisher tick was not recognized")
	}
	if got.rateLimited != 1 {
		t.Fatalf("rate-limited events counted = %d, want 1", got.rateLimited)
	}
}
