package kafka

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/RaghavG0/ikafka-pcdd/internal/config"
)

// WaitReady must give up with an error, not hang, when no broker listens.
func TestWaitReadyUnreachable(t *testing.T) {
	cfg := config.Default().Kafka
	cfg.Brokers = []string{"127.0.0.1:1"} // nothing listens on port 1
	cfg.DialTimeoutMs = 200
	cl, err := NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	start := time.Now()
	err = WaitReady(context.Background(), cl, time.Second, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err == nil {
		t.Fatal("expected error for unreachable broker")
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("WaitReady took %s, should respect its 1s timeout", d)
	}
}

func TestEnsureTopicRejectsInvalidSpec(t *testing.T) {
	// Validation happens before any network call, so a nil admin is fine.
	_, err := EnsureTopic(context.Background(), nil, "t", 1, 1,
		config.TopicSpec{RetentionMs: 1, SegmentMs: 1, SegmentBytes: 10, LocalRetentionMs: -2})
	if err == nil {
		t.Fatal("expected validation error for segment_bytes below 1 MiB")
	}
}
