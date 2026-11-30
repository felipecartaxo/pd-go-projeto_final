package main

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/felipecartaxo/pd-go-projeto_final/internal/topiclist"
	"github.com/felipecartaxo/pd-go-projeto_final/pkg/pubsub"
)

type result struct {
	Scenario                 string                         `json:"scenario"`
	RunID                    string                         `json:"run_id"`
	StartedAt                time.Time                      `json:"started_at"`
	DurationMS               int64                          `json:"duration_ms"`
	Publishers               int                            `json:"publishers"`
	Subscribers              int                            `json:"subscribers"`
	Topic                    string                         `json:"topic"`
	Topics                   []string                       `json:"topics"`
	Offered                  uint64                         `json:"offered"`
	Sent                     uint64                         `json:"sent"`
	Received                 uint64                         `json:"received"`
	RateLimited              uint64                         `json:"rate_limited"`
	Throughput               throughputMetrics              `json:"throughput"`
	PublisherMetrics         []publisherThroughputResult    `json:"publisher_metrics"`
	LatencySamples           uint64                         `json:"latency_samples"`
	LatencyPercentileSamples int                            `json:"latency_percentile_samples"`
	LatencyUnmeasured        uint64                         `json:"latency_unmeasured"`
	LatencyMeanMS            float64                        `json:"latency_mean_ms"`
	LatencyP50MS             float64                        `json:"latency_p50_ms"`
	LatencyP95MS             float64                        `json:"latency_p95_ms"`
	LatencyP99MS             float64                        `json:"latency_p99_ms"`
	SubscriberMetrics        []subscriberLatencyResult      `json:"subscriber_metrics"`
	IntermittentBurstMetrics []intermittentBurstPhaseResult `json:"intermittent_burst_metrics,omitempty"`
	GoVersion                string                         `json:"go_version"`
	GOOS                     string                         `json:"goos"`
	GOARCH                   string                         `json:"goarch"`
	CPUCount                 int                            `json:"cpu_count"`
	GOMAXPROCS               int                            `json:"gomaxprocs"`
	Note                     string                         `json:"note"`
}

func main() {
	scenario := flag.String("scenario", "fanout", "fanout|burst|intermittent-burst|fairness|failover")
	duration := flag.Duration("duration", 15*time.Second, "duration")
	publishers := flag.Int("publishers", 1, "publishers")
	subscribers := flag.Int("subscribers", 1, "subscribers")
	brokers := flag.String("brokers", "127.0.0.1:9001,127.0.0.1:9002", "B1,B2")
	output := flag.String("output", "results.json", ".json or .csv")
	topic := flag.String("topic", "loadgen/events", "single topic")
	topicsFlag := flag.String("topics", "", "comma-separated topics")
	gomaxprocs := flag.Int("gomaxprocs", 0, "maximum Go worker threads; 0 keeps the runtime default")
	runID := flag.String("run-id", "", "optional identifier for comparing repeated executions")
	flag.Parse()
	if *gomaxprocs < 0 {
		log.Fatal("-gomaxprocs must be zero or positive")
	}
	if *gomaxprocs > 0 {
		runtime.GOMAXPROCS(*gomaxprocs)
	}
	topicProvided := false
	flag.Visit(func(f *flag.Flag) {
		if f.Name == "topic" {
			topicProvided = true
		}
	})
	topicValue := *topic
	if *topicsFlag != "" {
		if topicProvided {
			log.Fatal("use either -topic or -topics, not both")
		}
		topicValue = ""
	}
	topics, err := topiclist.Parse(topicValue, *topicsFlag)
	if err != nil {
		log.Fatal(err)
	}
	parts := strings.Split(*brokers, ",")
	if len(parts) != 2 {
		log.Fatal("-brokers must be B1,B2")
	}
	if *publishers < 1 || *subscribers < 1 || *duration <= 0 {
		log.Fatal("positive duration, publishers and subscribers required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), *duration)
	defer cancel()
	started := time.Now()
	executionID := *runID
	if executionID == "" {
		executionID = fmt.Sprintf("run-%d", started.UnixNano())
	}
	cfg := func(id string, prefer int) pubsub.Config {
		return pubsub.Config{Brokers: [2]string{parts[0], parts[1]}, ClientID: id, PreferredBroker: prefer}
	}
	admin, err := pubsub.NewClient(cfg("loadgen-admin", 1))
	if err != nil {
		log.Fatal(err)
	}
	defer admin.Close()
	if err = admin.Connect(ctx); err != nil {
		log.Fatal(err)
	}
	for _, topic := range topics {
		if err = admin.CreateTopic(ctx, topic); err != nil {
			log.Printf("create topic %q: %v (continuing if it already exists)", topic, err)
		}
	}
	var received, limited, latencyUnmeasured uint64
	var clients []*pubsub.Client
	var wg sync.WaitGroup
	latency := newLatencyCollector(maxLatencySamples, started.UnixNano())
	perSubscriberSampleLimit := maxLatencySamples / *subscribers
	subscriberLatencies := make([]*latencyCollector, *subscribers)
	subscriberReceived := make([]uint64, *subscribers)
	publisherIDs := make([]string, *publishers)
	publisherIndexes := make(map[string]int, *publishers)
	publisherOffered := make([]uint64, *publishers)
	publisherSent := make([]uint64, *publishers)
	publisherReceived := make([]uint64, *publishers)
	var intermittentMetrics *intermittentBurstAccumulator
	if *scenario == "intermittent-burst" {
		intermittentMetrics = newIntermittentBurstAccumulator(*publishers)
	}
	for i := range publisherIDs {
		publisherIDs[i] = fmt.Sprintf("loadgen-pub-%d", i)
		publisherIndexes[publisherIDs[i]] = i
	}
	for i := 0; i < *subscribers; i++ {
		subscriberID := fmt.Sprintf("loadgen-sub-%d", i)
		c, e := pubsub.NewClient(cfg(subscriberID, 1+i%2))
		if e != nil {
			log.Fatal(e)
		}
		if e = c.Connect(ctx); e != nil {
			log.Fatal(e)
		}
		messageCases := make([]reflect.SelectCase, 0, len(topics))
		for _, topic := range topics {
			ch, subscribeErr := c.Subscribe(ctx, topic)
			if subscribeErr != nil {
				log.Fatal(subscribeErr)
			}
			messageCases = append(messageCases, reflect.SelectCase{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(ch)})
		}
		clients = append(clients, c)
		subscriberIndex := i
		subscriberLatencies[subscriberIndex] = newLatencyCollector(perSubscriberSampleLimit, started.UnixNano()+int64(i)+1)
		wg.Add(1)
		selectCases := append(messageCases, reflect.SelectCase{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(ctx.Done())})
		go func(cases []reflect.SelectCase, index int) {
			defer wg.Done()
			for {
				selected, messageValue, open := reflect.Select(cases)
				if selected == len(cases)-1 {
					return
				}
				if !open {
					cases[selected].Chan = reflect.Value{}
					continue
				}
				message := messageValue.Interface().(pubsub.Message)
				atomic.AddUint64(&received, 1)
				subscriberReceived[index]++
				if measured, publisherID, sentAtElapsed, ok := measureLatencyAndPublisherDetails(message.Payload, executionID, started, time.Now()); ok {
					publisherIndex, knownPublisher := publisherIndexes[publisherID]
					if !knownPublisher {
						atomic.AddUint64(&latencyUnmeasured, 1)
						continue
					}
					latency.Add(measured)
					subscriberLatencies[index].Add(measured)
					atomic.AddUint64(&publisherReceived[publisherIndex], 1)
					intermittentMetrics.RecordDelivery(
						publisherIndex,
						intermittentBurstPhase(sentAtElapsed),
						measured,
					)
				} else {
					atomic.AddUint64(&latencyUnmeasured, 1)
				}
			}
		}(selectCases, subscriberIndex)
	}
	var offered, sent uint64
	var topicSequence uint64
	loadStarted := time.Now()
	for i := 0; i < *publishers; i++ {
		c, e := pubsub.NewClient(cfg(publisherIDs[i], 1))
		if e != nil {
			log.Fatal(e)
		}
		if e = c.Connect(ctx); e != nil {
			log.Fatal(e)
		}
		clients = append(clients, c)
		wg.Add(1)
		go func(i int, c *pubsub.Client) {
			defer wg.Done()
			interval := 20 * time.Millisecond
			if (*scenario == "burst" || *scenario == "fairness" || *scenario == "intermittent-burst") && i == 0 {
				interval = time.Millisecond
			}
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			for {
				publish, limitedEvents := waitForPublisherTick(ctx.Done(), c.Events(), ticker.C)
				if limitedEvents > 0 {
					atomic.AddUint64(&limited, limitedEvents)
				}
				if !publish {
					return
				}
				publishPhase := intermittentBurstPhase(time.Since(loadStarted))
				if *scenario == "intermittent-burst" && i == 0 && publishPhase != burstPhaseActive {
					continue
				}
				atomic.AddUint64(&offered, 1)
				atomic.AddUint64(&publisherOffered[i], 1)
				intermittentMetrics.RecordPublish(i, publishPhase)
				topic := topicForSequence(topics, atomic.AddUint64(&topicSequence, 1)-1)
				loadPayload := loadgenPayload{
					RunID:           executionID,
					PublisherID:     publisherIDs[i],
					SentAtElapsedNS: time.Since(started).Nanoseconds(),
				}
				if *scenario == "intermittent-burst" {
					loadPayload.ScenarioElapsedNS = time.Since(loadStarted).Nanoseconds()
				}
				payload, marshalErr := json.Marshal(loadPayload)
				if marshalErr != nil {
					log.Printf("encode loadgen payload: %v", marshalErr)
					continue
				}
				if _, e := c.Publish(ctx, topic, payload); e == nil {
					atomic.AddUint64(&sent, 1)
					atomic.AddUint64(&publisherSent[i], 1)
					intermittentMetrics.RecordPublishSent(i, publishPhase)
				}
			}
		}(i, c)
	}
	<-ctx.Done()
	for _, c := range clients {
		_ = c.Close()
	}
	wg.Wait()
	loadElapsed := time.Since(loadStarted)
	loadThroughput := calculateThroughput(offered, sent, received, loadElapsed)
	publisherMetrics := make([]publisherThroughputResult, *publishers)
	for i := range publisherMetrics {
		publisherMetrics[i] = publisherThroughputResult{
			ClientID:              publisherIDs[i],
			Offered:               atomic.LoadUint64(&publisherOffered[i]),
			Sent:                  atomic.LoadUint64(&publisherSent[i]),
			DeliveriesReceived:    atomic.LoadUint64(&publisherReceived[i]),
			PublishOfferedPerSec:  throughputRate(atomic.LoadUint64(&publisherOffered[i]), loadElapsed),
			PublishSentPerSec:     throughputRate(atomic.LoadUint64(&publisherSent[i]), loadElapsed),
			DeliverReceivedPerSec: throughputRate(atomic.LoadUint64(&publisherReceived[i]), loadElapsed),
		}
	}
	latencySummary := latency.Snapshot()
	subscriberMetrics := make([]subscriberLatencyResult, *subscribers)
	for i := range subscriberMetrics {
		subscriberMetrics[i] = subscriberLatencyResult{
			ClientID:              fmt.Sprintf("loadgen-sub-%d", i),
			Received:              subscriberReceived[i],
			DeliverReceivedPerSec: throughputRate(subscriberReceived[i], loadElapsed),
			Latency:               subscriberLatencies[i].Snapshot(),
		}
	}
	r := result{
		Scenario:                 *scenario,
		RunID:                    executionID,
		StartedAt:                started,
		DurationMS:               time.Since(started).Milliseconds(),
		Publishers:               *publishers,
		Subscribers:              *subscribers,
		Topic:                    strings.Join(topics, ","),
		Topics:                   topics,
		Offered:                  offered,
		Sent:                     sent,
		Received:                 received,
		RateLimited:              limited,
		Throughput:               loadThroughput,
		PublisherMetrics:         publisherMetrics,
		LatencySamples:           latencySummary.Samples,
		LatencyPercentileSamples: latencySummary.PercentileSamples,
		LatencyUnmeasured:        latencyUnmeasured,
		LatencyMeanMS:            latencySummary.MeanMS,
		LatencyP50MS:             latencySummary.P50MS,
		LatencyP95MS:             latencySummary.P95MS,
		LatencyP99MS:             latencySummary.P99MS,
		SubscriberMetrics:        subscriberMetrics,
		IntermittentBurstMetrics: intermittentMetrics.Snapshot(loadElapsed, publisherIDs),
		GoVersion:                runtime.Version(),
		GOOS:                     runtime.GOOS,
		GOARCH:                   runtime.GOARCH,
		CPUCount:                 runtime.NumCPU(),
		GOMAXPROCS:               runtime.GOMAXPROCS(0),
		Note:                     "throughput uses load_duration_ms; sent is a local UDP send attempt and received is observed DELIVER; latency is payload timestamp to observed DELIVER; data delivery is best effort",
	}
	if err := writeResult(*output, r); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("wrote %s: topics=%s offered=%d sent=%d received=%d rate_limited=%d load_duration_ms=%d publish_offered_per_sec=%.3f publish_sent_per_sec=%.3f deliver_received_per_sec=%.3f latency_mean_ms=%.3f latency_p50_ms=%.3f latency_p95_ms=%.3f latency_p99_ms=%.3f latency_samples=%d percentile_samples=%d latency_unmeasured=%d\n",
		*output, strings.Join(topics, ","), r.Offered, r.Sent, r.Received, r.RateLimited,
		r.Throughput.LoadDurationMS, r.Throughput.PublishOfferedPerSec, r.Throughput.PublishSentPerSec,
		r.Throughput.DeliverReceivedPerSec,
		r.LatencyMeanMS, r.LatencyP50MS, r.LatencyP95MS, r.LatencyP99MS,
		r.LatencySamples, r.LatencyPercentileSamples, r.LatencyUnmeasured)
}

func topicForSequence(topics []string, sequence uint64) string {
	if len(topics) == 0 {
		return ""
	}
	return topics[sequence%uint64(len(topics))]
}

func waitForPublisherTick(ctxDone <-chan struct{}, events <-chan pubsub.Event, ticks <-chan time.Time) (bool, uint64) {
	var rateLimited uint64
	for {
		select {
		case <-ctxDone:
			return false, rateLimited
		case event, open := <-events:
			if !open {
				return false, rateLimited
			}
			if event.Type == pubsub.EventRateLimited {
				rateLimited++
			}
		case <-ticks:
			return true, rateLimited
		}
	}
}

func writeResult(path string, r result) error {
	f, e := os.Create(path)
	if e != nil {
		return e
	}
	defer f.Close()
	if strings.HasSuffix(path, ".csv") {
		w := csv.NewWriter(f)
		subscriberMetrics, marshalErr := json.Marshal(r.SubscriberMetrics)
		if marshalErr != nil {
			return fmt.Errorf("marshal subscriber metrics: %w", marshalErr)
		}
		publisherMetrics, marshalErr := json.Marshal(r.PublisherMetrics)
		if marshalErr != nil {
			return fmt.Errorf("marshal publisher metrics: %w", marshalErr)
		}
		intermittentMetrics, marshalErr := json.Marshal(r.IntermittentBurstMetrics)
		if marshalErr != nil {
			return fmt.Errorf("marshal intermittent burst metrics: %w", marshalErr)
		}
		if e = w.Write([]string{"scenario", "run_id", "started_at", "duration_ms", "publishers", "subscribers", "topic", "topics", "offered", "sent", "received", "rate_limited", "load_duration_ms", "publish_offered_per_sec", "publish_sent_per_sec", "deliver_received_per_sec", "latency_samples", "latency_percentile_samples", "latency_unmeasured", "latency_mean_ms", "latency_p50_ms", "latency_p95_ms", "latency_p99_ms", "subscriber_metrics_json", "publisher_metrics_json", "intermittent_burst_metrics_json", "go_version", "goos", "goarch", "cpu_count", "gomaxprocs", "note"}); e != nil {
			return e
		}
		if e = w.Write([]string{
			r.Scenario, r.RunID, r.StartedAt.Format(time.RFC3339Nano), fmt.Sprint(r.DurationMS),
			fmt.Sprint(r.Publishers), fmt.Sprint(r.Subscribers), r.Topic, strings.Join(r.Topics, ","),
			fmt.Sprint(r.Offered), fmt.Sprint(r.Sent), fmt.Sprint(r.Received), fmt.Sprint(r.RateLimited),
			fmt.Sprint(r.Throughput.LoadDurationMS), fmt.Sprintf("%.3f", r.Throughput.PublishOfferedPerSec),
			fmt.Sprintf("%.3f", r.Throughput.PublishSentPerSec), fmt.Sprintf("%.3f", r.Throughput.DeliverReceivedPerSec),
			fmt.Sprint(r.LatencySamples), fmt.Sprint(r.LatencyPercentileSamples), fmt.Sprint(r.LatencyUnmeasured),
			fmt.Sprintf("%.3f", r.LatencyMeanMS), fmt.Sprintf("%.3f", r.LatencyP50MS),
			fmt.Sprintf("%.3f", r.LatencyP95MS), fmt.Sprintf("%.3f", r.LatencyP99MS),
			string(subscriberMetrics), string(publisherMetrics), string(intermittentMetrics),
			r.GoVersion, r.GOOS, r.GOARCH, fmt.Sprint(r.CPUCount),
			fmt.Sprint(r.GOMAXPROCS), r.Note,
		}); e != nil {
			return e
		}
		w.Flush()
		return w.Error()
	}
	return json.NewEncoder(f).Encode(r)
}
