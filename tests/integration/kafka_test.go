//go:build integration

// Integration tests against a live broker started with `make up`.
// Run with: make test-integration   (or go test -tags integration ./tests/integration/...)
// Set IKAFKA_IT_REQUIRE=1 to fail instead of skip when Kafka is unreachable.
package integration

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/RaghavG0/ikafka-pcdd/internal/config"
	"github.com/RaghavG0/ikafka-pcdd/internal/consumer"
	"github.com/RaghavG0/ikafka-pcdd/internal/event"
	"github.com/RaghavG0/ikafka-pcdd/internal/kafka"
	"github.com/RaghavG0/ikafka-pcdd/internal/producer"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

type env struct {
	cfg config.Config
	cl  *kgo.Client
	adm *kadm.Client
}

func setup(t *testing.T) *env {
	t.Helper()
	cfg, err := config.Load("")
	if err != nil {
		t.Fatal(err)
	}
	cl, err := kafka.NewClient(cfg.Kafka)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	if err := kafka.WaitReady(context.Background(), cl, 5*time.Second, quiet); err != nil {
		if os.Getenv("IKAFKA_IT_REQUIRE") == "1" {
			t.Fatalf("kafka unreachable: %v", err)
		}
		t.Skipf("kafka unreachable (start it with `make up`): %v", err)
	}
	return &env{cfg: cfg, cl: cl, adm: kadm.NewClient(cl)}
}

func (e *env) newClient(opts ...kgo.Opt) (*kgo.Client, error) {
	return kafka.NewClient(e.cfg.Kafka, opts...)
}

// topic creates a uniquely named topic and deletes it after the test.
func (e *env) topic(t *testing.T, spec config.TopicSpec) string {
	t.Helper()
	name := fmt.Sprintf("it.%s.%d", t.Name(), time.Now().UnixNano())
	created, err := kafka.EnsureTopic(context.Background(), e.adm, name, 1, 1, spec)
	if err != nil || !created {
		t.Fatalf("create %s: created=%v err=%v", name, created, err)
	}
	t.Cleanup(func() { _, _ = e.adm.DeleteTopics(context.Background(), name) })
	return name
}

func plainSpec() config.TopicSpec {
	return config.TopicSpec{RetentionMs: 3_600_000, SegmentMs: 60_000, SegmentBytes: config.MinSegmentBytes, LocalRetentionMs: -2}
}

// produce writes countPerType events per type and returns them by offset.
func (e *env) produce(t *testing.T, topic string, countPerType uint64) map[int64]event.Event {
	t.Helper()
	clock, _ := event.NewClock(time.Now(), time.Second, 5)
	var mu sync.Mutex
	byOffset := map[int64]event.Event{}
	stats, err := producer.Run(context.Background(), e.cl, producer.Options{
		EventTypes:   e.cfg.Producer.EventTypes,
		CountPerType: countPerType,
		Seed:         42,
		Clock:        clock,
		Router:       producer.StaticRouter(topic),
		OnProduced: func(p producer.Produced) {
			mu.Lock()
			byOffset[p.Offset] = p.Event
			mu.Unlock()
		},
	}, quiet)
	if err != nil {
		t.Fatal(err)
	}
	want := countPerType * uint64(len(e.cfg.Producer.EventTypes))
	if stats.Produced != want || stats.Failed != 0 {
		t.Fatalf("produced %d failed %d, want %d/0", stats.Produced, stats.Failed, want)
	}
	return byOffset
}

func TestProduceAndReadRangeMatchesManifest(t *testing.T) {
	e := setup(t)
	topic := e.topic(t, plainSpec())
	manifest := e.produce(t, topic, 50)
	n := int64(len(manifest))

	offs, err := kafka.Offsets(context.Background(), e.cl, topic, 0)
	if err != nil {
		t.Fatal(err)
	}
	if offs.LogStart != 0 || offs.End != n {
		t.Fatalf("offsets %+v, want start 0 end %d", offs, n)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	recs, derrs, err := consumer.ReadRange(ctx, e.newClient, topic, 0, 0, n)
	if err != nil || len(derrs) > 0 {
		t.Fatalf("read: err=%v decode=%v", err, derrs)
	}
	if int64(len(recs)) != n {
		t.Fatalf("read %d records, want %d", len(recs), n)
	}
	lastSeq := map[string]uint64{}
	for i, r := range recs {
		if r.Offset != int64(i) {
			t.Fatalf("record %d has offset %d", i, r.Offset)
		}
		if r.Event != manifest[r.Offset] {
			t.Fatalf("offset %d: read %+v, produced %+v", r.Offset, r.Event, manifest[r.Offset])
		}
		// Per-type order is preserved (records keyed by type, one partition).
		if r.Event.Seq != lastSeq[r.Event.EventType]+1 {
			t.Fatalf("type %s: seq %d after %d", r.Event.EventType, r.Event.Seq, lastSeq[r.Event.EventType])
		}
		lastSeq[r.Event.EventType] = r.Event.Seq
		if r.AppendTime.IsZero() {
			t.Fatal("missing LogAppendTime timestamp")
		}
	}

	// A sub-range (the backtracking primitive) returns exactly that slice.
	sub, _, err := consumer.ReadRange(ctx, e.newClient, topic, 0, 100, 120)
	if err != nil || len(sub) != 20 || sub[0].Offset != 100 || sub[19].Offset != 119 {
		t.Fatalf("sub-range: err=%v len=%d", err, len(sub))
	}
}

func TestGroupConsumerReadsEverything(t *testing.T) {
	e := setup(t)
	topic := e.topic(t, plainSpec())
	manifest := e.produce(t, topic, 20)

	cl, err := e.newClient(consumer.GroupClientOpts(consumer.GroupOptions{
		Group: "it-rt-" + topic, Topics: []string{topic}, FromStart: true})...)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	seen := map[int64]bool{}
	for len(seen) < len(manifest) && ctx.Err() == nil {
		recs, errs := consumer.Poll(ctx, cl)
		if len(errs) > 0 && ctx.Err() == nil {
			t.Fatalf("poll errors: %v", errs)
		}
		for _, r := range recs {
			if r.Event != manifest[r.Offset] {
				t.Fatalf("offset %d mismatch", r.Offset)
			}
			seen[r.Offset] = true
		}
	}
	if len(seen) != len(manifest) {
		t.Fatalf("group consumer saw %d of %d", len(seen), len(manifest))
	}
}

func TestTopicConfigsApplied(t *testing.T) {
	e := setup(t)
	spec := config.TopicSpec{RetentionMs: 120_000, SegmentMs: 15_000, SegmentBytes: 2 * config.MinSegmentBytes, LocalRetentionMs: -2}
	topic := e.topic(t, spec)
	got, err := kafka.TopicConfig(context.Background(), e.adm, topic,
		"retention.ms", "segment.ms", "segment.bytes", "message.timestamp.type", "cleanup.policy")
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"retention.ms": "120000", "segment.ms": "15000", "segment.bytes": "2097152",
		"message.timestamp.type": "LogAppendTime", "cleanup.policy": "delete"}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s = %q, want %q", k, got[k], v)
		}
	}
	// EnsureTopic on an existing topic must not fail or alter it.
	created, err := kafka.EnsureTopic(context.Background(), e.adm, topic, 1, 1, plainSpec())
	if err != nil || created {
		t.Fatalf("re-ensure: created=%v err=%v", created, err)
	}
	again, _ := kafka.TopicConfig(context.Background(), e.adm, topic, "retention.ms")
	if again["retention.ms"] != "120000" {
		t.Fatalf("EnsureTopic altered an existing topic: %v", again)
	}
}

func TestReadRangeReportsDeletedOffsets(t *testing.T) {
	e := setup(t)
	topic := e.topic(t, plainSpec())
	e.produce(t, topic, 10) // 70 records
	// Advance the log start offset to 30, as retention would.
	so := kadm.Offsets{}
	so.Add(kadm.Offset{Topic: topic, Partition: 0, At: 30})
	resp, err := e.adm.DeleteRecords(context.Background(), so)
	if err != nil || resp.Error() != nil {
		t.Fatalf("delete records: %v %v", err, resp.Error())
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	recs, _, err := consumer.ReadRange(ctx, e.newClient, topic, 0, 10, 40)
	if !errors.Is(err, consumer.ErrOffsetGone) {
		t.Fatalf("want ErrOffsetGone, got err=%v (%d records)", err, len(recs))
	}
	if len(recs) != 0 {
		t.Fatalf("got %d records from a deleted range", len(recs))
	}
	// The surviving part is still readable.
	recs, _, err = consumer.ReadRange(ctx, e.newClient, topic, 0, 30, 40)
	if err != nil || len(recs) != 10 {
		t.Fatalf("surviving range: err=%v len=%d", err, len(recs))
	}
}

// TestTieredStorageRoundTrip checks the hot -> cold path used by the tiering
// extension: closed segments are uploaded, removed locally after
// local.retention.ms, and still readable from the remote tier.
func TestTieredStorageRoundTrip(t *testing.T) {
	e := setup(t)
	spec := config.TopicSpec{
		RetentionMs:      3_600_000,
		SegmentMs:        5_000,
		SegmentBytes:     config.MinSegmentBytes,
		RemoteStorage:    true,
		LocalRetentionMs: 1_000,
	}
	topic := e.topic(t, spec)
	manifest := e.produce(t, topic, 3000) // ~21k records, several 1 MiB segments
	n := int64(len(manifest))

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	var offs kafka.PartitionOffsets
	for {
		var err error
		offs, err = kafka.Offsets(ctx, e.cl, topic, 0)
		if err != nil {
			t.Fatal(err)
		}
		if offs.LocalLogStart > 0 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("no segment moved to the remote tier in time; offsets %+v", offs)
		case <-time.After(2 * time.Second):
		}
	}
	t.Logf("offsets after tiering: %+v", offs)
	if offs.LogStart != 0 {
		t.Fatalf("log start moved to %d: data was deleted, not tiered", offs.LogStart)
	}

	// Offsets below the local log start must be served from the cold tier.
	coldEnd := min(offs.LocalLogStart, 200)
	start := time.Now()
	recs, derrs, err := consumer.ReadRange(ctx, e.newClient, topic, 0, 0, coldEnd)
	if err != nil || len(derrs) > 0 || int64(len(recs)) != coldEnd {
		t.Fatalf("cold read: err=%v decode=%v got %d want %d", err, derrs, len(recs), coldEnd)
	}
	for _, r := range recs {
		if r.Event != manifest[r.Offset] {
			t.Fatalf("cold offset %d mismatch", r.Offset)
		}
	}
	t.Logf("cold read of %d records took %s", coldEnd, time.Since(start))

	if dir := remoteDir(); dir != "" {
		var files int
		_ = filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
			if err == nil && !d.IsDir() {
				files++
			}
			return nil
		})
		if files == 0 {
			t.Errorf("remote storage dir %s is empty", dir)
		}
	}
	if offs.LocalLogStart > n || offs.End != n {
		t.Fatalf("inconsistent offsets %+v for %d records", offs, n)
	}
}

// remoteDir returns the host path of the cold tier bind mount, if visible.
func remoteDir() string {
	if d := os.Getenv("IKAFKA_IT_REMOTE_DIR"); d != "" {
		return d
	}
	d := filepath.Join("..", "..", ".data", "remote")
	if _, err := os.Stat(d); err == nil {
		return d
	}
	return ""
}
