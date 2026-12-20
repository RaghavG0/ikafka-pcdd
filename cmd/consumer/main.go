// Command consumer reads events, either as a real-time consumer group or as
// a one-off read of an exact offset range (the backtracking primitive).
//
//	go run ./cmd/consumer -group rt -max 100          # group consumer
//	go run ./cmd/consumer -from 0 -to 50              # exact range, no group
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/RaghavG0/ikafka-pcdd/internal/config"
	"github.com/RaghavG0/ikafka-pcdd/internal/consumer"
	"github.com/RaghavG0/ikafka-pcdd/internal/kafka"
	"github.com/RaghavG0/ikafka-pcdd/internal/logging"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "consumer:", err)
		os.Exit(1)
	}
}

func run() error {
	cfgPath := flag.String("config", "", "path to YAML config (optional)")
	topic := flag.String("topic", "", "topic (default: <prefix>.events.default)")
	group := flag.String("group", "rt", "consumer group for real-time mode")
	maxN := flag.Int("max", 0, "stop after this many records in group mode (0 = until interrupted)")
	from := flag.Int64("from", -1, "range mode: first offset (>= 0 enables range mode)")
	to := flag.Int64("to", -1, "range mode: end offset, exclusive (default: current end)")
	partition := flag.Int("partition", 0, "range mode: partition")
	flag.Parse()

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		return err
	}
	log := logging.New(os.Stderr, cfg.Log, "consumer")
	if *topic == "" {
		*topic = cfg.DataTopic()
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	newClient := func(opts ...kgo.Opt) (*kgo.Client, error) { return kafka.NewClient(cfg.Kafka, opts...) }
	probe, err := newClient()
	if err != nil {
		return err
	}
	defer probe.Close()
	if err := kafka.WaitReady(ctx, probe, time.Duration(cfg.Kafka.ReadyTimeoutMs)*time.Millisecond, log); err != nil {
		return err
	}

	if *from >= 0 {
		p := int32(*partition)
		offs, err := kafka.Offsets(ctx, probe, *topic, p)
		if err != nil {
			return err
		}
		end := *to
		if end < 0 {
			end = offs.End
		}
		log.Info("range read", "topic", *topic, "partition", p, "from", *from, "to", end,
			"log_start", offs.LogStart, "local_log_start", offs.LocalLogStart, "log_end", offs.End)
		recs, derrs, err := consumer.ReadRange(ctx, newClient, *topic, p, *from, end)
		for _, r := range recs {
			log.Info("record", "offset", r.Offset, "event_id", r.Event.EventID, "type", r.Event.EventType,
				"round", r.Event.Round, "slot", r.Event.Slot, "value", r.Event.Value)
		}
		for _, d := range derrs {
			log.Warn("undecodable record", "err", d)
		}
		if errors.Is(err, consumer.ErrOffsetGone) {
			log.Warn("historical data missing", "err", err)
		}
		log.Info("range done", "records", len(recs))
		return err
	}

	cl, err := newClient(consumer.GroupClientOpts(consumer.GroupOptions{
		Group: *group, Topics: []string{*topic}, FromStart: true})...)
	if err != nil {
		return err
	}
	defer cl.Close()
	n := 0
	for ctx.Err() == nil && (*maxN == 0 || n < *maxN) {
		recs, errs := consumer.Poll(ctx, cl)
		for _, e := range errs {
			if ctx.Err() == nil {
				log.Warn("poll error", "err", e)
			}
		}
		for _, r := range recs {
			n++
			log.Info("record", "group", *group, "offset", r.Offset, "event_id", r.Event.EventID,
				"type", r.Event.EventType, "lag_ms", r.ReceivedAt.Sub(time.Unix(0, r.Event.ProducedAt)).Milliseconds())
		}
	}
	log.Info("group done", "records", n)
	return nil
}
