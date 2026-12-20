//go:build integration

package policy

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/RaghavG0/ikafka-pcdd/internal/bench"
	"github.com/RaghavG0/ikafka-pcdd/internal/config"
	"github.com/RaghavG0/ikafka-pcdd/internal/consumer"
	"github.com/RaghavG0/ikafka-pcdd/internal/event"
	"github.com/RaghavG0/ikafka-pcdd/internal/kafka"
	"github.com/RaghavG0/ikafka-pcdd/internal/monitoring"
	"github.com/RaghavG0/ikafka-pcdd/internal/retention"
)

// TestAHCTSetsHotWindowsOnLiveTopics creates the class topics of a tiered
// adaptive namespace on the running broker, feeds revisit ages, and checks
// that AHCT lowers local.retention.ms (hot window) without touching
// retention.ms (total retention).
func TestAHCTSetsHotWindowsOnLiveTopics(t *testing.T) {
	shared, err := config.Load("")
	if err != nil {
		t.Fatal(err)
	}
	cl, err := kafka.NewClient(shared.Kafka)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if err := kafka.WaitReady(context.Background(), cl, 5*time.Second, discardLogger()); err != nil {
		if os.Getenv("IKAFKA_IT_REQUIRE") == "1" {
			t.Fatal(err)
		}
		t.Skipf("kafka unreachable: %v", err)
	}
	adm := kadm.NewClient(cl)
	cfg := bench.DefaultConfig()
	start := time.Now().Add(-time.Minute)
	clock, _ := event.NewClock(start, cfg.Slot(), cfg.SlotsPerRound)
	runID := fmt.Sprintf("it-ahct-%d", time.Now().UnixNano())
	env := &bench.Env{Cfg: cfg, Client: cl, Admin: adm, Clock: clock, RunDir: t.TempDir(), RunID: runID, Seed: 1, Log: discardLogger()}
	ns := &bench.Namespace{Spec: bench.NamespaceSpec{Name: "t", Kind: bench.KindAdaptive, Tiered: true, AdaptiveTier: true},
		Prefix: runID + ".t", Mon: monitoring.New("t", start, cfg.Slot(), cfg.SlotsPerRound)}
	SetHook(func(c *Controller) { c.Tier = NewAHCT(c) })
	defer SetHook(nil)
	pol, err := New(context.Background(), env, ns)
	if err != nil {
		t.Fatal(err)
	}
	defer bench.DeleteRunTopics(context.Background(), shared.Kafka, runID) //nolint:errcheck
	c := pol.(*Controller)

	// 30 revisits of cell (slot 2, CO), all 6 s after production, in round 5.
	cell := retention.Cell{Slot: 2, Type: "CO"}
	for i := 0; i < 30; i++ {
		p := start.Add(time.Duration(i) * time.Millisecond).UnixNano()
		ns.Mon.Access(consumer.Access{Group: "g", Kind: consumer.KindRevisit, EventID: fmt.Sprint("e", i),
			EventType: "CO", Round: 5, Slot: 2, ProducedAt: p, AccessedAt: p + 6e9, ReqRound: 5, ReqSlot: 3})
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c.Tier.Apply(ctx, 6, map[int][]retention.Cell{8: {cell}}, false)

	got, err := kafka.TopicConfig(ctx, adm, c.ClassTopic(8), "local.retention.ms", "retention.ms", "remote.storage.enable")
	if err != nil {
		t.Fatal(err)
	}
	// q90 of 6 s = 6 s -> ceil(6/5) = 2 slots + 1 margin = 3 slots = 15 s.
	if got["local.retention.ms"] != "15000" {
		t.Fatalf("hot window: got %s, want 15000", got["local.retention.ms"])
	}
	if got["retention.ms"] != "40000" || got["remote.storage.enable"] != "true" {
		t.Fatalf("total retention or tiering changed: %v", got)
	}
	def, err := kafka.TopicConfig(ctx, adm, c.ClassTopic(0), "local.retention.ms")
	if err != nil {
		t.Fatal(err)
	}
	if want := fmt.Sprint(int64(cfg.DefaultHotSlots) * cfg.SlotMs()); def["local.retention.ms"] != want {
		t.Fatalf("default hot window: got %s, want %s", def["local.retention.ms"], want)
	}
	st := c.Tier.Status().(map[string]any)
	if st["errors"].(int) != 0 {
		t.Fatalf("tiering errors: %+v", st)
	}
}
