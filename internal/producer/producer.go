package producer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/RaghavG0/ikafka-pcdd/internal/event"
)

// Produced is an event together with where Kafka stored it.
type Produced struct {
	Event     event.Event
	Topic     string
	Partition int32
	Offset    int64
}

// Router chooses the topics an event is written to. One topic per
// namespace: the benchmark fans each event out to every configuration's
// namespace so all configurations see an identical workload.
type Router func(e event.Event) []string

// StaticRouter sends everything to one topic.
func StaticRouter(topic string) Router {
	return func(event.Event) []string { return []string{topic} }
}

// Options configures a Run.
type Options struct {
	EventTypes    []string
	RatePerSecond float64 // per event type; 0 = as fast as possible
	CountPerType  uint64  // 0 = run until ctx is cancelled
	Seed          int64
	Clock         event.Clock
	Router        Router
	// Now returns the timestamp for the next event (nil = time.Now).
	Now func() time.Time
	// OnProduced is called once per acknowledged record (may be nil). It is
	// called from multiple goroutines.
	OnProduced func(Produced)
}

// Stats summarises a run.
type Stats struct {
	Produced uint64
	Failed   uint64
}

// Run starts one generator goroutine per event type and produces until each
// has produced CountPerType events or ctx is cancelled. Records are keyed by
// event type, so per-type order is preserved within a partition.
func Run(ctx context.Context, cl *kgo.Client, opts Options, log *slog.Logger) (Stats, error) {
	if len(opts.EventTypes) == 0 {
		return Stats{}, errors.New("no event types")
	}
	if opts.Router == nil {
		return Stats{}, errors.New("no router")
	}
	if opts.RatePerSecond == 0 && opts.CountPerType == 0 {
		return Stats{}, errors.New("unbounded run needs a rate (rate_per_second > 0)")
	}
	var (
		mu    sync.Mutex
		stats Stats
		wg    sync.WaitGroup
	)
	record := func(ok bool) {
		mu.Lock()
		if ok {
			stats.Produced++
		} else {
			stats.Failed++
		}
		mu.Unlock()
	}

	for _, et := range opts.EventTypes {
		gen := NewGenerator(opts.Seed, et, opts.Clock)
		wg.Add(1)
		go func() {
			defer wg.Done()
			var tick <-chan time.Time
			if opts.RatePerSecond > 0 {
				t := time.NewTicker(time.Duration(float64(time.Second) / opts.RatePerSecond))
				defer t.Stop()
				tick = t.C
			}
			for opts.CountPerType == 0 || gen.Seq() < opts.CountPerType {
				if tick != nil {
					select {
					case <-ctx.Done():
						return
					case <-tick:
					}
				} else if ctx.Err() != nil {
					return
				}
				now := time.Now
				if opts.Now != nil {
					now = opts.Now
				}
				ev := gen.Next(now())
				payload, err := ev.Encode()
				if err != nil {
					log.Error("encode event", "event_id", ev.EventID, "err", err)
					record(false)
					continue
				}
				for _, topic := range opts.Router(ev) {
					rec := &kgo.Record{Topic: topic, Key: []byte(ev.EventType), Value: payload}
					cl.Produce(ctx, rec, func(r *kgo.Record, err error) {
						if err != nil {
							log.Error("produce failed", "event_id", ev.EventID, "topic", r.Topic, "err", err)
							record(false)
							return
						}
						record(true)
						if opts.OnProduced != nil {
							opts.OnProduced(Produced{Event: ev, Topic: r.Topic, Partition: r.Partition, Offset: r.Offset})
						}
					})
				}
			}
		}()
	}
	wg.Wait()
	// Wait for in-flight records even if ctx was cancelled, so stats are final.
	flushCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := cl.Flush(flushCtx); err != nil {
		return stats, fmt.Errorf("flush: %w", err)
	}
	mu.Lock()
	defer mu.Unlock()
	return stats, nil
}
