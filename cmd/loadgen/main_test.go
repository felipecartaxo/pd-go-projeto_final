package main

import (
	"encoding/json"
	"os"
	"path/filepath"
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
		GoVersion:   "go1.26.1",
		GOOS:        "windows",
		GOARCH:      "amd64",
		CPUCount:    8,
		GOMAXPROCS:  1,
		Note:        "test result",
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
		"publishers":   2,
		"subscribers":  20,
		"offered":      900,
		"sent":         800,
		"received":     700,
		"rate_limited": 100,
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
		var topics []string
		if err := json.Unmarshal(got["topics"], &topics); err != nil {
			t.Fatalf("JSON result topics = %s; expected topic list: %v", got["topics"], err)
		}
		if strings.Join(topics, ",") != "leilao/lances,leilao/resultado" {
			t.Fatalf("JSON result topics = %v", topics)
		}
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
		GoVersion:   "go1.26.1",
		GOOS:        "windows",
		GOARCH:      "amd64",
		CPUCount:    8,
		GOMAXPROCS:  1,
		Note:        "test result",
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
	} {
		if !strings.Contains(text, field) {
			t.Errorf("CSV result missing %q:\n%s", field, text)
		}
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
