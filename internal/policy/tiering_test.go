package policy

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// TestAHCTKafkaDownDegradesWithoutChangingRouting: when the broker cannot be
// reached, AHCT records errors and marks itself degraded, but the retention
// routing (and therefore what gets deleted when) is unaffected, and the slot
// loop is not blocked beyond the context deadline.
func TestAHCTKafkaDownDegradesWithoutChangingRouting(t *testing.T) {
	c := newTestController(t)
	cl, err := kgo.NewClient(kgo.SeedBrokers("127.0.0.1:1"), kgo.RetryTimeout(500*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	c.env.Admin = kadm.NewClient(cl)
	c.ns.Spec.Tiered, c.ns.Spec.AdaptiveTier = true, true
	c.Tier = NewAHCT(c)
	c.pending = preds(12, 1.0, 100, 11)
	c.lastTrainAt = 1000
	before := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c.OnSlot(ctx, 12, 1)
	st := c.Tier.Status().(map[string]any)
	if st["errors"].(int) == 0 || st["degraded"] != true {
		t.Fatalf("expected tiering errors with Kafka down, status %+v", st)
	}
	if c.route.Load().reason != "model" {
		t.Fatal("tiering failure must not change retention routing")
	}
	if time.Since(before) > 10*time.Second {
		t.Fatal("tiering blocked the slot loop for too long")
	}
}
