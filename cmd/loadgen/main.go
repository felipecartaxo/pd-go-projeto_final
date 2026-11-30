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
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/felipecartaxo/pd-go-projeto_final/internal/topiclist"
	"github.com/felipecartaxo/pd-go-projeto_final/pkg/pubsub"
)

type publisherMetrics struct {
	ID             int            `json:"publisher_id"`
	Role           string         `json:"role"`
	Offered        uint64         `json:"offered"`
	Sent           uint64         `json:"sent"`
	Received       uint64         `json:"received"`
	RateLimited    uint64         `json:"rate_limited"`
	Duplicates     uint64         `json:"duplicates"`
	BrokerSwitches uint64         `json:"broker_switches"`
	Throughput     float64        `json:"throughput_msg_s"`
	DeliveryRate   float64        `json:"delivery_rate_pct"`
	Latency        latencyMetrics `json:"latency"`
}

type subscriberMetrics struct {
	ID             int            `json:"subscriber_id"`
	InitialBroker  int            `json:"initial_broker"`
	Received       uint64         `json:"received"`
	Distinct       uint64         `json:"distinct"`
	Duplicates     uint64         `json:"duplicates"`
	BrokerSwitches uint64         `json:"broker_switches"`
	MaxGapMS       float64        `json:"max_gap_ms"`
	DeliveryRate   float64        `json:"delivery_rate_pct"`
	Latency        latencyMetrics `json:"latency"`
}

type brokerEvent struct {
	Client    string `json:"client"`
	Type      string `json:"type"`
	Broker    int    `json:"broker"`
	ElapsedMS int64  `json:"elapsed_ms"`
}

type result struct {
	Scenario                 string                      `json:"scenario"`
	RunID                    string                      `json:"run_id"`
	StartedAt                time.Time                   `json:"started_at"`
	DurationMS               int64                       `json:"duration_ms"`
	Publishers               int                         `json:"publishers"`
	Subscribers              int                         `json:"subscribers"`
	Topic                    string                      `json:"topic"`
	Topics                   []string                    `json:"topics"`
	Offered                  uint64                      `json:"offered"`
	Sent                     uint64                      `json:"sent"`
	Received                 uint64                      `json:"received"`
	RateLimited              uint64                      `json:"rate_limited"`
	Throughput               throughputMetrics           `json:"throughput"`
	PublisherMetrics         []publisherThroughputResult `json:"publisher_metrics"`
	LatencySamples           uint64                      `json:"latency_samples"`
	LatencyPercentileSamples int                         `json:"latency_percentile_samples"`
	LatencyUnmeasured        uint64                      `json:"latency_unmeasured"`
	LatencyMinMS             float64                     `json:"latency_min_ms"`
	LatencyMaxMS             float64                     `json:"latency_max_ms"`
	LatencyMeanMS            float64                     `json:"latency_mean_ms"`
	LatencyP50MS             float64                     `json:"latency_p50_ms"`
	LatencyP95MS             float64                     `json:"latency_p95_ms"`
	LatencyP99MS             float64                     `json:"latency_p99_ms"`
	SubscriberMetrics        []subscriberLatencyResult   `json:"subscriber_metrics"`
	GoVersion                string                      `json:"go_version"`
	GOOS                     string                      `json:"goos"`
	GOARCH                   string                      `json:"goarch"`
	CPUCount                 int                         `json:"cpu_count"`
	GOMAXPROCS               int                         `json:"gomaxprocs"`
	Note                     string                      `json:"note"`
	Distinct                 uint64                      `json:"distinct"`
	Duplicates               uint64                      `json:"duplicates"`
	Expected                 uint64                      `json:"expected_deliveries"`
	DeliveryRate             float64                     `json:"delivery_rate_pct"`
	LossRate                 float64                     `json:"loss_rate_pct"`
	PublishThroughput        float64                     `json:"publish_throughput_msg_s"`
	DeliveryThroughput       float64                     `json:"delivery_throughput_msg_s"`
	BrokerSwitches           uint64                      `json:"broker_switches"`

	Rate             int    `json:"rate"`
	BurstRate        int    `json:"burst_rate"`
	BurstDurationMS  int64  `json:"burst_duration_ms"`
	BurstPeriodMS    int64  `json:"burst_period_ms"`
	WarmupMS         int64  `json:"warmup_ms"`
	DrainMS          int64  `json:"drain_ms"`
	SubscriberBroker string `json:"subscriber_broker"`
	PublisherBroker  int    `json:"publisher_broker"`
	Brokers          string `json:"brokers"`

	PublisherDetails  []publisherMetrics  `json:"publisher_details"`
	SubscriberDetails []subscriberMetrics `json:"subscriber_details"`
	Failover          []recoveryResult    `json:"failover,omitempty"`
	FaultMarker       *time.Time          `json:"fault_marker,omitempty"`
	Events            []brokerEvent       `json:"events"`
}

func main() {
	brokers := flag.String(
		"brokers",
		"127.0.0.1:9001,127.0.0.1:9002",
		"broker addresses B1,B2",
	)

	scenario := flag.String(
		"scenario", "fanout",
		"fanout|burst|fairness|failover",
	)

	publishers := flag.Int("publishers", 1, "publishers")
	subscribers := flag.Int("subscribers", 1, "subscribers")
	duration := flag.Duration("duration", 15*time.Second, "load duration")
	topic := flag.String("topic", "loadgen/events", "single topic")
	topicsFlag := flag.String("topics", "", "comma-separated topics")
	output := flag.String("output", "results.json", "CSV or JSON output")
	runID := flag.String("run-id", "", "execution identifier")
	gomaxprocs := flag.Int("gomaxprocs", 0, "Go worker threads")

	rate := flag.Int("rate", 50, "normal messages per second")
	burstRate := flag.Int("burst-rate", 1000, "burst messages per second")
	burstDuration := flag.Duration("burst-duration", time.Second, "burst duration")
	burstPeriod := flag.Duration("burst-period", 5*time.Second, "burst period")

	subBroker := flag.String(
		"subscriber-broker", "mixed",
		"1|2|mixed",
	)

	pubBroker := flag.Int("publisher-broker", 1, "preferred publisher broker")
	warmup := flag.Duration("warmup", 2*time.Second, "stabilization interval")

	faultFile := flag.String("fault-file", "", "file containing UTC fault timestamp (RFC3339Nano)")
	flag.Parse()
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
	if len(topics) == 0 {
		log.Fatal("no topics")
	}

	if *publishers <= 0 || *subscribers <= 0 ||
		*duration <= 0 || *rate <= 0 ||
		*burstRate < *rate ||
		*burstRate > 1000000 ||
		*warmup < 0 || *gomaxprocs < 0 ||
		*burstDuration <= 0 ||
		*burstPeriod <= *burstDuration {

		log.Fatal("invalid load parameters")
	}

	switch *scenario {
	case "fanout", "burst", "fairness", "failover":
	default:
		log.Fatal("invalid scenario")
	}

	if *subBroker != "1" &&
		*subBroker != "2" &&
		*subBroker != "mixed" {
		log.Fatal("invalid subscriber-broker")
	}

	if *pubBroker != 1 && *pubBroker != 2 {
		log.Fatal("invalid publisher-broker")
	}

	if *gomaxprocs > 0 {
		runtime.GOMAXPROCS(*gomaxprocs)
	}

	parts := strings.Split(*brokers, ",")
	if len(parts) != 2 {
		log.Fatal("two brokers are required")
	}

	executionID := *runID
	if executionID == "" {
		executionID = fmt.Sprintf("run-%d", time.Now().UnixNano())
	}

	// Prefixo unico evita colisoes entre execucoes.
	prefix := fmt.Sprintf("lg-%d", time.Now().UnixNano())

	cfg := func(id string, prefer int) pubsub.Config {
		return pubsub.Config{
			Brokers: [2]string{
				strings.TrimSpace(parts[0]),
				strings.TrimSpace(parts[1]),
			},
			ClientID:        id,
			PreferredBroker: prefer,
		}
	}

	setupCtx, setupCancel := context.WithTimeout(
		context.Background(), 60*time.Second,
	)
	defer setupCancel()

	admin, err := pubsub.NewClient(cfg(prefix+"-admin", 1))
	if err != nil {
		log.Fatal(err)
	}

	if err := admin.Connect(setupCtx); err != nil {
		log.Fatal(err)
	}

	for _, name := range topics {
		if err := admin.CreateTopic(setupCtx, name); err != nil {
			if err.Error() != "TOPIC_ALREADY_EXISTS" {
				log.Fatal(err)
			}
		}

	}
	_ = admin.Close()

	var clients []*pubsub.Client
	var pubClients []*pubsub.Client
	var subClients []*pubsub.Client
	var subChannels [][]<-chan pubsub.Message

	// Cria todos os assinantes antes de iniciar a carga.
	for i := 0; i < *subscribers; i++ {
		prefer := 1 + i%2

		if *subBroker == "1" {
			prefer = 1
		} else if *subBroker == "2" {
			prefer = 2
		}

		c, err := pubsub.NewClient(
			cfg(fmt.Sprintf("%s-sub-%d", prefix, i+1), prefer),
		)
		if err != nil {
			log.Fatal(err)
		}

		if err := c.Connect(setupCtx); err != nil {
			log.Fatal(err)
		}

		var channels []<-chan pubsub.Message
		for _, name := range topics {
			ch, err := c.Subscribe(setupCtx, name)
			if err != nil {
				log.Fatal(err)
			}
			channels = append(channels, ch)
		}

		clients = append(clients, c)
		subClients = append(subClients, c)
		subChannels = append(subChannels, channels)
	}

	for i := 0; i < *publishers; i++ {
		c, err := pubsub.NewClient(
			cfg(fmt.Sprintf("%s-pub-%d", prefix, i+1), *pubBroker),
		)
		if err != nil {
			log.Fatal(err)
		}

		if err := c.Connect(setupCtx); err != nil {
			log.Fatal(err)
		}

		clients = append(clients, c)
		pubClients = append(pubClients, c)
	}

	setupCancel()

	fmt.Printf("Warmup: %s\n", *warmup)
	time.Sleep(*warmup)

	pubStats := make([]publisherMetrics, *publishers)
	subStats := make([]subscriberMetrics, *subscribers)

	pubLatency := make([]*latencyCollector, *publishers)
	subLatency := make([]*latencyCollector, *subscribers)
	allLatency := newLatencyCollector(maxLatencySamples, time.Now().UnixNano())
	for i := range pubLatency {
		pubLatency[i] = newLatencyCollector(max(1, maxLatencySamples / *publishers), int64(i+1))
	}
	for i := range subLatency {
		subLatency[i] = newLatencyCollector(max(1, maxLatencySamples / *subscribers), int64(i+1))
	}
	var unmeasured uint64

	var events []brokerEvent
	deliveries := make([][]deliveryObservation, *subscribers)
	var mu sync.Mutex
	var readers sync.WaitGroup
	var writers sync.WaitGroup

	// A carga inicia somente depois da configuracao.
	started := time.Now()

	loadCtx, stopLoad := context.WithDeadline(
		context.Background(), started.Add(*duration),
	)
	defer stopLoad()

	readCtx, stopReaders := context.WithCancel(context.Background())
	defer stopReaders()

	for i := range pubStats {
		pubStats[i].ID = i + 1
		pubStats[i].Role = "healthy"

		if i == 0 &&
			(*scenario == "burst" || *scenario == "fairness") &&
			*publishers > 1 {
			pubStats[i].Role = "aggressive"
		}
	}

	monitorEvents := func(
		c *pubsub.Client,
		name string,
		index int,
		isPublisher bool,
	) {
		defer readers.Done()

		for {
			select {
			case <-readCtx.Done():
				return

			case ev, ok := <-c.Events():
				if !ok {
					return
				}

				mu.Lock()

				switch ev.Type {
				case pubsub.EventRateLimited:
					if isPublisher {
						pubStats[index].RateLimited++
					}

				case pubsub.EventBrokerChanged:
					if isPublisher {
						pubStats[index].BrokerSwitches++
					} else {
						subStats[index].BrokerSwitches++
					}
				}

				if ev.Type == pubsub.EventBrokerChanged ||
					ev.Type == pubsub.EventUnavailable || ev.Type == pubsub.EventFailureDetected {

					events = append(events, brokerEvent{
						Client:    name,
						Type:      string(ev.Type),
						Broker:    ev.Broker,
						ElapsedMS: ev.ObservedAt.Sub(started).Milliseconds(),
					})

					fmt.Printf(
						"EVENT %s %s broker=%d elapsed=%dms\n",
						name, ev.Type, c.ActiveBroker(),
						time.Since(started).Milliseconds(),
					)
				}

				mu.Unlock()
			}
		}
	}

	for i, c := range subClients {
		subStats[i].ID = i + 1
		subStats[i].InitialBroker = c.ActiveBroker()

		readers.Add(1)
		go monitorEvents(
			c, fmt.Sprintf("sub-%d", i+1), i, false,
		)

		readers.Add(1)

		go func(index int, channels []<-chan pubsub.Message) {
			defer readers.Done()

			seen := make(map[string]struct{})
			var lastDelivery time.Time
			cases := []reflect.SelectCase{{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(readCtx.Done())}}
			for _, ch := range channels {
				cases = append(cases, reflect.SelectCase{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(ch)})
			}

			for {
				selected, value, ok := reflect.Select(cases)
				if selected == 0 {
					return
				}
				if !ok {
					cases[selected].Chan = reflect.Value{}
					continue
				}
				msg := value.Interface().(pubsub.Message)
				{

					now := time.Now()

					var payload loadgenPayload
					if json.Unmarshal(msg.Payload, &payload) != nil || payload.RunID != prefix {
						continue
					}
					id, err := strconv.Atoi(payload.PublisherID)
					if err != nil || id < 1 || id > *publishers {
						continue
					}
					p := id - 1

					mu.Lock()

					subStats[index].Received++
					pubStats[p].Received++

					if _, exists := seen[msg.MessageID]; exists {
						subStats[index].Duplicates++
						pubStats[p].Duplicates++
						mu.Unlock()
						continue
					}

					seen[msg.MessageID] = struct{}{}
					subStats[index].Distinct++

					if !lastDelivery.IsZero() {
						gap := float64(now.Sub(lastDelivery)) /
							float64(time.Millisecond)

						if gap > subStats[index].MaxGapMS {
							subStats[index].MaxGapMS = gap
						}
					}

					lastDelivery = now
					if *scenario == "failover" {
						deliveries[index] = append(deliveries[index], deliveryObservation{now.Sub(started).Milliseconds(), payload.SentAtElapsedNS / int64(time.Millisecond)})
					}

					latency := now.Sub(started) - time.Duration(payload.SentAtElapsedNS)
					if payload.SentAtElapsedNS >= 0 && latency >= 0 {
						subLatency[index].Add(latency)
						pubLatency[p].Add(latency)
						allLatency.Add(latency)
					} else {
						unmeasured++
					}

					mu.Unlock()
				}
			}
		}(i, subChannels[i])
	}

	var topicSequence uint64
	for i, c := range pubClients {
		readers.Add(1)
		go monitorEvents(
			c, fmt.Sprintf("pub-%d", i+1), i, true,
		)

		writers.Add(1)

		go func(index int, client *pubsub.Client) {
			defer writers.Done()

			aggressive := index == 0 &&
				(*scenario == "burst" || *scenario == "fairness") &&
				*publishers > 1

			for {
				if loadCtx.Err() != nil {
					return
				}

				next := nextPublication(time.Since(started), *rate, *burstRate, *burstDuration, *burstPeriod, aggressive)
				timer := time.NewTimer(time.Until(started.Add(next)))

				select {
				case <-loadCtx.Done():
					timer.Stop()
					return

				case <-timer.C:
				}

				if loadCtx.Err() != nil {
					return
				}

				payload, err := json.Marshal(loadgenPayload{RunID: prefix, PublisherID: strconv.Itoa(index + 1), SentAtElapsedNS: time.Since(started).Nanoseconds()})

				if err != nil {
					continue
				}

				mu.Lock()
				pubStats[index].Offered++
				mu.Unlock()

				_, err = client.Publish(
					loadCtx, topicForSequence(topics, atomic.AddUint64(&topicSequence, 1)-1), payload,
				)

				if err == nil {
					mu.Lock()
					pubStats[index].Sent++
					mu.Unlock()
				}
			}
		}(i, c)
	}

	fmt.Printf(
		"START run=%s scenario=%s duration=%s\n",
		executionID, *scenario, *duration,
	)

	<-loadCtx.Done()
	writers.Wait()

	elapsed := time.Since(started)

	// Permite receber entregas que ainda estao em transito.
	drain := 500 * time.Millisecond
	time.Sleep(drain)

	stopReaders()
	readers.Wait()

	for _, c := range clients {
		_ = c.Close()
	}

	r := result{
		Scenario:    *scenario,
		RunID:       executionID,
		StartedAt:   started,
		DurationMS:  elapsed.Milliseconds(),
		Publishers:  *publishers,
		Subscribers: *subscribers,
		Topic:       strings.Join(topics, ","),
		Topics:      topics,

		Rate:             *rate,
		BurstRate:        *burstRate,
		BurstDurationMS:  burstDuration.Milliseconds(),
		BurstPeriodMS:    burstPeriod.Milliseconds(),
		WarmupMS:         warmup.Milliseconds(),
		DrainMS:          drain.Milliseconds(),
		SubscriberBroker: *subBroker,
		PublisherBroker:  *pubBroker,
		Brokers:          *brokers,

		GoVersion:  runtime.Version(),
		GOOS:       runtime.GOOS,
		GOARCH:     runtime.GOARCH,
		CPUCount:   runtime.NumCPU(),
		GOMAXPROCS: runtime.GOMAXPROCS(0),

		Note: "sent is local UDP send; rate_limited is observed notification; max_gap_ms is not exact recovery time; rates are offered targets; delivery includes drain window",
	}

	for i := range pubStats {
		p := &pubStats[i]

		p.Latency = pubLatency[i].Snapshot()

		distinct := p.Received - p.Duplicates

		p.Throughput = throughputRate(
			distinct, elapsed,
		)

		p.DeliveryRate = calculateDeliveryRate(
			distinct,
			p.Sent*uint64(*subscribers),
		)

		r.Offered += p.Offered
		r.Sent += p.Sent
		r.RateLimited += p.RateLimited
		r.BrokerSwitches += p.BrokerSwitches
	}

	for i := range subStats {
		s := &subStats[i]

		s.Latency = subLatency[i].Snapshot()

		s.DeliveryRate = calculateDeliveryRate(
			s.Distinct, r.Sent,
		)

		r.Received += s.Received
		r.Distinct += s.Distinct
		r.Duplicates += s.Duplicates
		r.BrokerSwitches += s.BrokerSwitches

	}

	r.Expected = r.Sent * uint64(*subscribers)

	r.DeliveryRate = calculateDeliveryRate(
		r.Distinct, r.Expected,
	)

	if r.Expected > 0 {
		r.LossRate = 100 - r.DeliveryRate
	}

	r.PublishThroughput = throughputRate(
		r.Sent, elapsed,
	)

	r.DeliveryThroughput = throughputRate(
		r.Distinct, elapsed,
	)

	summary := allLatency.Snapshot()
	r.LatencySamples = summary.Samples
	r.LatencyPercentileSamples = summary.PercentileSamples
	r.LatencyUnmeasured = unmeasured
	r.LatencyMinMS = summary.MinMS
	r.LatencyMaxMS = summary.MaxMS
	r.LatencyMeanMS = summary.MeanMS
	r.LatencyP50MS = summary.P50MS
	r.LatencyP95MS = summary.P95MS
	r.LatencyP99MS = summary.P99MS
	r.Throughput = calculateThroughput(r.Offered, r.Sent, r.Received, elapsed)
	for i, p := range pubStats {
		r.PublisherMetrics = append(r.PublisherMetrics, publisherThroughputResult{ClientID: fmt.Sprintf("%s-pub-%d", prefix, i+1), Offered: p.Offered, Sent: p.Sent, DeliveriesReceived: p.Received, PublishOfferedPerSec: throughputRate(p.Offered, elapsed), PublishSentPerSec: throughputRate(p.Sent, elapsed), DeliverReceivedPerSec: throughputRate(p.Received, elapsed)})
	}
	for i, v := range subStats {
		r.SubscriberMetrics = append(r.SubscriberMetrics, subscriberLatencyResult{ClientID: fmt.Sprintf("%s-sub-%d", prefix, i+1), Received: v.Received, DeliverReceivedPerSec: throughputRate(v.Received, elapsed), Latency: v.Latency})
	}
	r.PublisherDetails = pubStats
	r.SubscriberDetails = subStats
	r.Events = events
	if *scenario == "failover" && *faultFile != "" {
		marker, err := readFaultMarker(*faultFile, started, elapsed)
		if err != nil {
			log.Printf("failover measurement unavailable: %v", err)
		} else {
			r.FaultMarker = &marker
			for i, sub := range subStats {
				if sub.InitialBroker == 1 {
					r.Failover = append(r.Failover, summarizeRecovery(fmt.Sprintf("sub-%d", i+1), marker.Sub(started).Milliseconds(), events, deliveries[i]))
				}
			}
		}
	}

	if err := writeResult(*output, r); err != nil {
		log.Fatal(err)
	}

	// Quando a saida principal e CSV, gera tambem
	// JSON detalhado com metricas individuais e eventos.
	if strings.HasSuffix(strings.ToLower(*output), ".csv") {
		detailPath := (*output)[:len(*output)-4] + ".json"

		if err := writeResult(detailPath, r); err != nil {
			log.Fatal(err)
		}
	}

	fmt.Printf("\nRESULTADO: %s\n", executionID)
	fmt.Printf("Offered: %d\n", r.Offered)
	fmt.Printf("Sent: %d\n", r.Sent)
	fmt.Printf("Expected deliveries: %d\n", r.Expected)
	fmt.Printf("Received: %d\n", r.Received)
	fmt.Printf("Distinct: %d\n", r.Distinct)
	fmt.Printf("Duplicates: %d\n", r.Duplicates)
	fmt.Printf("Rate limited: %d\n", r.RateLimited)
	fmt.Printf("Delivery rate: %.2f%%\n", r.DeliveryRate)
	fmt.Printf("Observed loss: %.2f%%\n", r.LossRate)
	fmt.Printf("Delivery throughput: %.2f msg/s\n", r.DeliveryThroughput)
	fmt.Printf("Latency samples: %d\n", r.LatencySamples)
	fmt.Printf("Latency avg: %.3f ms\n", r.LatencyMeanMS)
	fmt.Printf("Latency P50: %.3f ms\n", r.LatencyP50MS)
	fmt.Printf("Latency P95: %.3f ms\n", r.LatencyP95MS)
	fmt.Printf("Latency P99: %.3f ms\n", r.LatencyP99MS)
	fmt.Printf("Broker switches: %d\n", r.BrokerSwitches)
	fmt.Printf("Output: %s\n", *output)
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
		if e = w.Write([]string{"scenario", "run_id", "started_at", "duration_ms", "publishers", "subscribers", "topic", "topics", "offered", "sent", "received", "rate_limited", "load_duration_ms", "publish_offered_per_sec", "publish_sent_per_sec", "deliver_received_per_sec", "latency_samples", "latency_percentile_samples", "latency_unmeasured", "latency_mean_ms", "latency_p50_ms", "latency_p95_ms", "latency_p99_ms", "subscriber_metrics_json", "publisher_metrics_json", "go_version", "goos", "goarch", "cpu_count", "gomaxprocs", "note", "distinct", "duplicates", "expected_deliveries", "delivery_rate_pct", "loss_rate_pct", "delivery_throughput_msg_s", "rate", "burst_rate", "burst_duration_ms", "burst_period_ms", "warmup_ms", "drain_ms", "subscriber_broker", "publisher_broker", "broker_switches", "latency_min_ms", "latency_max_ms"}); e != nil {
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
			string(subscriberMetrics), string(publisherMetrics), r.GoVersion, r.GOOS, r.GOARCH, fmt.Sprint(r.CPUCount),
			fmt.Sprint(r.GOMAXPROCS), r.Note, fmt.Sprint(r.Distinct), fmt.Sprint(r.Duplicates), fmt.Sprint(r.Expected), fmt.Sprint(r.DeliveryRate), fmt.Sprint(r.LossRate), fmt.Sprint(r.DeliveryThroughput), fmt.Sprint(r.Rate), fmt.Sprint(r.BurstRate), fmt.Sprint(r.BurstDurationMS), fmt.Sprint(r.BurstPeriodMS), fmt.Sprint(r.WarmupMS), fmt.Sprint(r.DrainMS), r.SubscriberBroker, fmt.Sprint(r.PublisherBroker), fmt.Sprint(r.BrokerSwitches), fmt.Sprint(r.LatencyMinMS), fmt.Sprint(r.LatencyMaxMS),
		}); e != nil {
			return e
		}
		w.Flush()
		return w.Error()
	}
	return json.NewEncoder(f).Encode(r)
}

// topicForSequence distributes publications across topics in round-robin order.
func topicForSequence(topics []string, sequence uint64) string {
	if len(topics) == 0 {
		return ""
	}
	return topics[sequence%uint64(len(topics))]
}

// waitForPublisherTick retains compatibility with the upstream unit test.
// The main workload uses a dedicated event monitor instead.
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
