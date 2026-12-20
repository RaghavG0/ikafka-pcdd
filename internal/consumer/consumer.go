// Package consumer reads events from Kafka. ReadRange is the primitive that
// historical backtracking builds on: it reads an exact offset range of one
// partition without joining a consumer group, so a revisit never disturbs a
// group's committed position.
package consumer

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/RaghavG0/ikafka-pcdd/internal/event"
)

// Record is a decoded event plus its Kafka coordinates and the time this
// consumer received it.
type Record struct {
	Event      event.Event
	Topic      string
	Partition  int32
	Offset     int64
	AppendTime time.Time // broker LogAppendTime (topic uses LogAppendTime)
	ReceivedAt time.Time
}

// ErrOffsetGone is returned when the requested start offset is below the
// partition's log start offset, i.e. the data was deleted by retention.
var ErrOffsetGone = errors.New("requested offset no longer in the log")

// ReadRange reads offsets [from, to) of topic/partition using a short-lived
// client built by newClient. It stops early when ctx is done. Records that
// fail to decode are returned in decodeErrs rather than aborting the read.
func ReadRange(ctx context.Context, newClient func(opts ...kgo.Opt) (*kgo.Client, error),
	topic string, partition int32, from, to int64) (recs []Record, decodeErrs []error, err error) {
	if from < 0 || to < from {
		return nil, nil, fmt.Errorf("invalid range [%d,%d)", from, to)
	}
	if to == from {
		return nil, nil, nil
	}
	cl, err := newClient(
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			topic: {partition: kgo.NewOffset().At(from)},
		}),
		// Fail instead of silently jumping to the earliest/latest offset when
		// the requested offset was deleted: a silent reset would hide losses.
		kgo.ConsumeResetOffset(kgo.NoResetOffset()),
	)
	if err != nil {
		return nil, nil, err
	}
	defer cl.Close()

	for {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return recs, decodeErrs, ctx.Err()
		}
		var fetchErr error
		fetches.EachError(func(_ string, _ int32, e error) {
			if errors.Is(e, kerr.OffsetOutOfRange) {
				fetchErr = fmt.Errorf("%w: %s/%d offset %d", ErrOffsetGone, topic, partition, from)
				return
			}
			if fetchErr == nil {
				fetchErr = e
			}
		})
		if fetchErr != nil {
			return recs, decodeErrs, fetchErr
		}
		done := false
		now := time.Now()
		fetches.EachRecord(func(r *kgo.Record) {
			if done || r.Offset >= to {
				done = true
				return
			}
			if r.Offset < from {
				return
			}
			if len(recs) == 0 && r.Offset != from {
				// The first record we got is past `from`: the earlier records
				// were deleted (or are control records). Report as gone.
				fetchErr = fmt.Errorf("%w: wanted %d, first available %d", ErrOffsetGone, from, r.Offset)
				done = true
				return
			}
			ev, derr := event.Decode(r.Value)
			if derr != nil {
				decodeErrs = append(decodeErrs, fmt.Errorf("offset %d: %w", r.Offset, derr))
			} else {
				recs = append(recs, Record{Event: ev, Topic: r.Topic, Partition: r.Partition,
					Offset: r.Offset, AppendTime: r.Timestamp, ReceivedAt: now})
			}
			if r.Offset+1 >= to {
				done = true
			}
		})
		if fetchErr != nil {
			return recs, decodeErrs, fetchErr
		}
		if done {
			return recs, decodeErrs, nil
		}
	}
}

// GroupOptions configures a group consumer.
type GroupOptions struct {
	Group  string
	Topics []string
	// FromStart makes a new group start at the earliest offset.
	FromStart bool
}

// GroupClientOpts returns franz-go options for a real-time group consumer.
// Offsets are committed automatically after records are polled.
func GroupClientOpts(o GroupOptions) []kgo.Opt {
	opts := []kgo.Opt{
		kgo.ConsumerGroup(o.Group),
		kgo.ConsumeTopics(o.Topics...),
	}
	if o.FromStart {
		opts = append(opts, kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	}
	return opts
}

// Poll reads one batch from a group client and decodes it.
func Poll(ctx context.Context, cl *kgo.Client) (recs []Record, errs []error) {
	fetches := cl.PollFetches(ctx)
	fetches.EachError(func(t string, p int32, e error) {
		errs = append(errs, fmt.Errorf("%s/%d: %w", t, p, e))
	})
	now := time.Now()
	fetches.EachRecord(func(r *kgo.Record) {
		ev, err := event.Decode(r.Value)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s/%d@%d: %w", r.Topic, r.Partition, r.Offset, err))
			return
		}
		recs = append(recs, Record{Event: ev, Topic: r.Topic, Partition: r.Partition,
			Offset: r.Offset, AppendTime: r.Timestamp, ReceivedAt: now})
	})
	return recs, errs
}
