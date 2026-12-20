// Package kafka wraps franz-go client construction, broker readiness checks
// and the topic administration used across binaries.
package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/RaghavG0/ikafka-pcdd/internal/config"
)

// NewClient builds a franz-go client from config. Extra options (consumer
// groups, partitions to consume) are appended by callers.
func NewClient(cfg config.KafkaConfig, opts ...kgo.Opt) (*kgo.Client, error) {
	base := []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ClientID(cfg.ClientID),
		kgo.DialTimeout(time.Duration(cfg.DialTimeoutMs) * time.Millisecond),
		kgo.RetryBackoffFn(func(n int) time.Duration {
			// 100ms, 200ms, ... capped at 2s.
			d := time.Duration(100*(1<<min(n, 5))) * time.Millisecond
			return min(d, 2*time.Second)
		}),
	}
	cl, err := kgo.NewClient(append(base, opts...)...)
	if err != nil {
		return nil, fmt.Errorf("create kafka client: %w", err)
	}
	return cl, nil
}

// WaitReady pings the cluster until it answers or ctx/timeout expires. It
// lets binaries start before the broker and fail with a clear error.
func WaitReady(ctx context.Context, cl *kgo.Client, timeout time.Duration, log *slog.Logger) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	backoff := 250 * time.Millisecond
	for attempt := 1; ; attempt++ {
		err := cl.Ping(ctx)
		if err == nil {
			return nil
		}
		log.Warn("kafka not ready", "attempt", attempt, "err", err)
		select {
		case <-ctx.Done():
			return fmt.Errorf("kafka not reachable after %s: %w", timeout, err)
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 4*time.Second)
	}
}

// EnsureTopic creates the topic with the given spec if it does not exist. If
// it exists, it returns nil without altering it: configuration changes are
// the policy controller's job and must be deliberate.
func EnsureTopic(ctx context.Context, adm *kadm.Client, name string, partitions int32, rf int16, spec config.TopicSpec) (created bool, err error) {
	if err := spec.Validate(); err != nil {
		return false, fmt.Errorf("topic %s: %w", name, err)
	}
	cfgs := map[string]*string{}
	for k, v := range spec.KafkaConfigs() {
		cfgs[k] = kadm.StringPtr(v)
	}
	resp, err := adm.CreateTopic(ctx, partitions, rf, cfgs, name)
	if err == nil {
		err = resp.Err
	}
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, kerr.TopicAlreadyExists):
		return false, nil
	default:
		return false, fmt.Errorf("create topic %s: %w", name, err)
	}
}

// TopicConfig returns the effective value of each requested config key.
func TopicConfig(ctx context.Context, adm *kadm.Client, topic string, keys ...string) (map[string]string, error) {
	rcs, err := adm.DescribeTopicConfigs(ctx, topic)
	if err != nil {
		return nil, fmt.Errorf("describe configs %s: %w", topic, err)
	}
	rc, err := rcs.On(topic, nil)
	if err != nil {
		return nil, fmt.Errorf("describe configs %s: %w", topic, err)
	}
	if rc.Err != nil {
		return nil, fmt.Errorf("describe configs %s: %w", topic, rc.Err)
	}
	want := map[string]bool{}
	for _, k := range keys {
		want[k] = true
	}
	out := map[string]string{}
	for _, c := range rc.Configs {
		if len(want) == 0 || want[c.Key] {
			out[c.Key] = c.MaybeValue()
		}
	}
	return out, nil
}

// PartitionOffsets describes the readable range of one partition.
type PartitionOffsets struct {
	// LogStart is the earliest readable offset (including tiered/remote data).
	LogStart int64
	// LocalLogStart is the earliest offset still on the broker's local disk.
	// Equal to LogStart when tiered storage is off.
	LocalLogStart int64
	// End is the next offset to be written (high watermark).
	End int64
}

// Special ListOffsets timestamps (-4 = earliest local offset, KIP-405).
const (
	tsEarliest      = -2
	tsLatest        = -1
	tsEarliestLocal = -4
)

// Offsets returns log-start, local-log-start and end offsets of a partition.
// Local log start (-4) needs a broker that supports tiered-storage ListOffsets
// (Kafka 3.6+); the 4.4 broker we pin does.
func Offsets(ctx context.Context, cl *kgo.Client, topic string, partition int32) (PartitionOffsets, error) {
	var out PartitionOffsets
	for _, q := range []struct {
		ts  int64
		dst *int64
	}{{tsEarliest, &out.LogStart}, {tsEarliestLocal, &out.LocalLogStart}, {tsLatest, &out.End}} {
		off, err := listOffset(ctx, cl, topic, partition, q.ts)
		if err != nil {
			return PartitionOffsets{}, err
		}
		*q.dst = off
	}
	return out, nil
}

func listOffset(ctx context.Context, cl *kgo.Client, topic string, partition int32, ts int64) (int64, error) {
	req := kmsg.NewPtrListOffsetsRequest()
	req.ReplicaID = -1
	t := kmsg.NewListOffsetsRequestTopic()
	t.Topic = topic
	p := kmsg.NewListOffsetsRequestTopicPartition()
	p.Partition = partition
	p.Timestamp = ts
	p.CurrentLeaderEpoch = -1
	t.Partitions = append(t.Partitions, p)
	req.Topics = append(req.Topics, t)
	resp, err := req.RequestWith(ctx, cl)
	if err != nil {
		return 0, fmt.Errorf("list offsets %s/%d ts=%d: %w", topic, partition, ts, err)
	}
	for _, rt := range resp.Topics {
		for _, rp := range rt.Partitions {
			if rp.Partition != partition {
				continue
			}
			if err := kerr.ErrorForCode(rp.ErrorCode); err != nil {
				return 0, fmt.Errorf("list offsets %s/%d ts=%d: %w", topic, partition, ts, err)
			}
			return rp.Offset, nil
		}
	}
	return 0, fmt.Errorf("list offsets %s/%d ts=%d: partition missing from response", topic, partition, ts)
}
