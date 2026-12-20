//go:build integration

package integration

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/RaghavG0/ikafka-pcdd/internal/config"
	"github.com/RaghavG0/ikafka-pcdd/internal/consumer"
	"github.com/RaghavG0/ikafka-pcdd/internal/kafka"
)

// TestRetentionClassExpiryLag measures how Kafka enforces a retention class:
// records must stay readable for at least retention.ms (no early deletion)
// and disappear some time after it. The lag comes from segment rolling
// (segment.ms) and the broker's retention check interval (5 s in
// docker-compose.yml); it is reported, not hidden.
func TestRetentionClassExpiryLag(t *testing.T) {
	e := setup(t)
	const retention = 10 * time.Second
	topic := e.topic(t, config.TopicSpec{RetentionMs: retention.Milliseconds(), SegmentMs: 1000,
		SegmentBytes: config.MinSegmentBytes, LocalRetentionMs: -2})

	batchStart := time.Now()
	first := e.produce(t, topic, 10) // 70 records, offsets 0..69
	batchEnd := time.Now()
	last := int64(len(first)) - 1

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	// Keep appending so the segment holding the batch is rolled.
	go func() {
		for ctx.Err() == nil {
			time.Sleep(1500 * time.Millisecond)
			// Filler records (not events): only used to roll the segment.
			_ = e.cl.ProduceSync(ctx, &kgo.Record{Topic: topic, Value: []byte("{}")}).FirstErr()
		}
	}()

	checkedReadable := false
	for {
		offs, err := kafka.Offsets(ctx, e.cl, topic, 0)
		if err != nil {
			t.Fatal(err)
		}
		now := time.Now()
		if offs.LogStart > last {
			if now.Before(batchStart.Add(retention)) {
				t.Fatalf("early deletion: batch gone %s after production, retention %s", now.Sub(batchStart), retention)
			}
			lag := now.Sub(batchEnd.Add(retention))
			t.Logf("retention %s: batch deleted %s after retention expired (bound includes 500 ms polling)", retention, lag)
			if lag > 30*time.Second {
				t.Fatalf("deletion lag %s exceeds 30 s", lag)
			}
			if !checkedReadable {
				t.Fatal("never verified the batch was readable before expiry")
			}
			return
		}
		if !checkedReadable && now.Before(batchStart.Add(retention/2)) {
			recs, _, err := consumer.ReadRange(ctx, e.newClient, topic, 0, 0, last+1)
			if err != nil || int64(len(recs)) != last+1 {
				t.Fatalf("batch not readable before expiry: err=%v got %d", err, len(recs))
			}
			checkedReadable = true
		}
		select {
		case <-ctx.Done():
			t.Fatalf("batch not deleted within 90 s; offsets %+v", offs)
		case <-time.After(500 * time.Millisecond):
		}
	}
}
