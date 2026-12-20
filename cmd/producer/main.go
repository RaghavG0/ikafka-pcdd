// Command producer streams simulated air-quality events into Kafka.
//
//	go run ./cmd/producer -config configs/dev.yaml -count 100
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/RaghavG0/ikafka-pcdd/internal/config"
	"github.com/RaghavG0/ikafka-pcdd/internal/event"
	"github.com/RaghavG0/ikafka-pcdd/internal/kafka"
	"github.com/RaghavG0/ikafka-pcdd/internal/logging"
	"github.com/RaghavG0/ikafka-pcdd/internal/producer"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "producer:", err)
		os.Exit(1)
	}
}

func run() error {
	cfgPath := flag.String("config", "", "path to YAML config (optional)")
	count := flag.Uint64("count", 0, "events per event type (0 = run until interrupted)")
	topic := flag.String("topic", "", "target topic (default: <prefix>.events.default)")
	verbose := flag.Bool("print", false, "log every produced record")
	flag.Parse()

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		return err
	}
	log := logging.New(os.Stderr, cfg.Log, "producer")
	if *topic == "" {
		*topic = cfg.DataTopic()
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cl, err := kafka.NewClient(cfg.Kafka)
	if err != nil {
		return err
	}
	defer cl.Close()
	if err := kafka.WaitReady(ctx, cl, time.Duration(cfg.Kafka.ReadyTimeoutMs)*time.Millisecond, log); err != nil {
		return err
	}
	created, err := kafka.EnsureTopic(ctx, kadm.NewClient(cl), *topic, cfg.Topics.Partitions,
		cfg.Topics.ReplicationFactor, cfg.Topics.Default)
	if err != nil {
		return err
	}
	log.Info("topic ready", "topic", *topic, "created", created)

	clock, err := event.NewClock(time.Now(), cfg.Time.SlotDuration(), cfg.Time.SlotsPerRound)
	if err != nil {
		return err
	}
	opts := producer.Options{
		EventTypes:    cfg.Producer.EventTypes,
		RatePerSecond: cfg.Producer.RatePerSecond,
		CountPerType:  *count,
		Seed:          cfg.Producer.Seed,
		Clock:         clock,
		Router:        producer.StaticRouter(*topic),
	}
	if *verbose {
		opts.OnProduced = func(p producer.Produced) {
			log.Info("produced", "event_id", p.Event.EventID, "type", p.Event.EventType,
				"round", p.Event.Round, "slot", p.Event.Slot,
				"topic", p.Topic, "partition", p.Partition, "offset", p.Offset)
		}
	}
	log.Info("producing", "types", cfg.Producer.EventTypes, "rate_per_type", cfg.Producer.RatePerSecond,
		"count_per_type", *count, "seed", cfg.Producer.Seed)
	start := time.Now()
	stats, err := producer.Run(ctx, cl, opts, log)
	log.Info("done", "produced", stats.Produced, "failed", stats.Failed,
		"elapsed_s", time.Since(start).Seconds(), slog.Any("err", err))
	if err != nil {
		return err
	}
	if stats.Failed > 0 {
		return fmt.Errorf("%d records failed", stats.Failed)
	}
	return nil
}
