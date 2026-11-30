package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"time"

	"github.com/felipecartaxo/pd-go-projeto_final/internal/broker"
)

func main() {
	config, err := broker.ParseConfig(os.Args[1:])
	if err != nil {
		slog.Error("invalid broker configuration", "error", err)
		os.Exit(2)
	}
	server, err := broker.NewServer(config)
	if err != nil {
		slog.Error("could not start broker", "error", err)
		os.Exit(1)
	}
	defer server.Close()

	started := time.Now()
	slog.Info("broker listening", "broker_id", config.ID, "listen", server.Addr(), "peer", config.PeerAddress)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	metricsDone := make(chan struct{})
	if config.LogThroughputInterval {
		go reportThroughput(ctx, server, config.ID, metricsDone)
	} else {
		close(metricsDone)
	}
	serveErr := server.Serve(ctx)
	stop()
	<-metricsDone
	elapsed := time.Since(started)
	metrics := server.Metrics()
	finalRates := calculateBrokerThroughput(broker.Metrics{}, metrics, elapsed)
	logBrokerRates("broker throughput summary", config.ID, elapsed, finalRates)
	slog.Info("broker metric totals",
		"broker_id", config.ID,
		"published_received", metrics.PublishedReceived,
		"published_accepted", metrics.PublishedAccepted,
		"deliver_attempted", metrics.DeliverAttempts,
		"rate_limited", metrics.RateLimited,
		"no_subscribers", metrics.NoSubscribers,
		"input_dropped", metrics.InputDropped,
		"output_dropped", metrics.OutputDropped,
		"delivery_write_failures", metrics.DeliveryWriteFailures,
	)
	if serveErr != nil && !errors.Is(serveErr, context.Canceled) {
		slog.Error("broker stopped with error", "error", serveErr)
		os.Exit(1)
	}
	slog.Info("broker stopped", "broker_id", config.ID)
}
