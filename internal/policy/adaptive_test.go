package policy

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/RaghavG0/ikafka-pcdd/internal/bench"
	"github.com/RaghavG0/ikafka-pcdd/internal/event"
	"github.com/RaghavG0/ikafka-pcdd/internal/monitoring"
	"github.com/RaghavG0/ikafka-pcdd/internal/retention"
)

// newTestController builds a controller without Kafka: topics are named but
// not created. Used for the routing and safeguard logic only.
func newTestController(t *testing.T) *Controller {
	t.Helper()
	cfg := bench.DefaultConfig()
	dir := t.TempDir()
	start := time.Now().Add(-time.Hour)
	clock, err := event.NewClock(start, cfg.Slot(), cfg.SlotsPerRound)
	if err != nil {
		t.Fatal(err)
	}
	env := &bench.Env{Cfg: cfg, Clock: clock, RunDir: dir, Seed: 1, Log: discardLogger()}
	ns := &bench.Namespace{Spec: bench.NamespaceSpec{Name: "b3", Kind: bench.KindAdaptive}, Prefix: "test.b3",
		Mon: monitoring.New("b3", start, cfg.Slot(), cfg.SlotsPerRound)}
	c := &Controller{env: env, ns: ns, ladder: cfg.ClassesSlots, log: env.Log, dir: dir,
		classTopic: map[int]string{}, defaultTopic: "test.b3.events.default"}
	for _, cls := range cfg.ClassesSlots {
		c.classTopic[cls] = "test.b3.events.c" + twoDigits(cls)
	}
	c.audit, err = os.Create(filepath.Join(dir, "audit.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.audit.Close() })
	c.route.Store(&routing{topics: map[retention.Cell]string{}, inUse: map[int][]retention.Cell{}, fallback: true, reason: "no_model"})
	return c
}

func twoDigits(n int) string { return fmt.Sprintf("%02d", n) }

func discardLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// preds builds a model where group "g" revisits slot 2 / CO for predS
// seconds, with the given validation coverage.
func preds(round int, coverage float64, n int, predS float64) *retention.Predictions {
	cells := []retention.CellPred{}
	for s := 1; s <= 5; s++ {
		for _, ty := range Types {
			p := 0.0
			if s == 2 && ty == "CO" {
				p = predS
			}
			cells = append(cells, retention.CellPred{Slot: s, Type: ty, PredS: p})
		}
	}
	return &retention.Predictions{SchemaVersion: 1, Status: "ok", ModelID: "m", CurrentRound: round,
		TrainedOn: [2]int{1, round - 7}, Groups: map[string]retention.GroupPred{
			"g": {Status: "ok", Metrics: retention.Metrics{N: n, SafeCoverage: coverage},
				Interest: []retention.Cell{{Slot: 2, Type: "CO"}}, Cells: cells},
		}}
}

func ev(slot int, ty string) event.Event { return event.Event{Slot: slot, EventType: ty} }

func TestNoModelRoutesEverythingToDefault(t *testing.T) {
	c := newTestController(t)
	c.OnSlot(context.Background(), 1, 1)
	if got := c.Route(ev(2, "CO")); got != c.defaultTopic {
		t.Fatalf("no model: routed to %s", got)
	}
	if r := c.route.Load(); !r.fallback || r.reason != "no_model" {
		t.Fatalf("routing %+v", r)
	}
}

func TestPassingModelRoutesToSmallestCoveringClass(t *testing.T) {
	c := newTestController(t)
	c.pending = preds(12, 1.0, 100, 11) // 11 s -> ceil(11/5)=3 slots + 1 margin = 4
	c.OnSlot(context.Background(), 12, 1)
	if got, want := c.Route(ev(2, "CO")), c.ClassTopic(4); got != want {
		t.Fatalf("interest cell routed to %s, want %s", got, want)
	}
	if got, want := c.Route(ev(1, "NO2")), c.ClassTopic(1); got != want {
		t.Fatalf("non-revisited cell routed to %s, want %s (0 s + 1 slot margin)", got, want)
	}
	if c.route.Load().reason != "model" {
		t.Fatal("expected model routing")
	}
}

func TestGateFailurePinsInterestCellsToDefault(t *testing.T) {
	c := newTestController(t)
	c.pending = preds(12, 0.5, 100, 11) // coverage 0.5 < 0.90
	c.OnSlot(context.Background(), 12, 1)
	if got := c.Route(ev(2, "CO")); got != c.defaultTopic {
		t.Fatalf("failed gate: interest cell routed to %s", got)
	}
	if g := c.gates["g"]; g.Pass || g.Reason != "safe_coverage_below_threshold" {
		t.Fatalf("gate %+v", g)
	}
}

func TestTooFewValidationEventsFailsGate(t *testing.T) {
	c := newTestController(t)
	c.pending = preds(12, 1.0, 5, 11) // perfect but only 5 events (< 20)
	c.OnSlot(context.Background(), 12, 1)
	if got := c.Route(ev(2, "CO")); got != c.defaultTopic {
		t.Fatalf("thin evidence: interest cell routed to %s", got)
	}
}

func TestStaleModelFallsBackToDefault(t *testing.T) {
	c := newTestController(t)
	c.pending = preds(12, 1.0, 100, 11)
	c.lastTrainAt = 1000 // suppress retraining in this test
	c.OnSlot(context.Background(), 12, 1)
	stale := 12 + c.env.Cfg.PredictionMaxAge + 1
	c.OnSlot(context.Background(), stale, 1)
	if r := c.route.Load(); !r.fallback || r.reason != "model_stale" {
		t.Fatalf("stale model: routing %+v", r)
	}
}

func TestMissingTrainerKeepsDefault(t *testing.T) {
	c := newTestController(t)
	c.env.Cfg.Python = "/nonexistent/python"
	// Round 12 is the first round with enough final labels (3 train + 2 val
	// rounds before round 12-1-4).
	c.OnSlot(context.Background(), 12, 1)
	deadline := time.Now().Add(10 * time.Second)
	for {
		c.mu.Lock()
		done := !c.training && c.retrains == 1
		c.mu.Unlock()
		if done || time.Now().After(deadline) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if c.retrains != 1 {
		t.Fatalf("retrain was not attempted (retrains=%d)", c.retrains)
	}
	c.OnSlot(context.Background(), 13, 1)
	if r := c.route.Load(); !r.fallback || r.reason != "no_model" {
		t.Fatalf("trainer missing: routing %+v", r)
	}
	b, _ := os.ReadFile(filepath.Join(c.dir, "audit.jsonl"))
	if !strings.Contains(string(b), `"event":"retrain"`) || !strings.Contains(string(b), "error") {
		t.Fatalf("audit log lacks the retrain error:\n%s", b)
	}
}

type fakeGuard struct {
	allowed  bool
	episode  int // open drift episode round, 0 = none
	resolved []int
	refs     int
}

func (f *fakeGuard) OnSlot(int, int) bool                     { return f.allowed }
func (f *fakeGuard) Reference(*retention.Predictions, [2]int) { f.refs++ }
func (f *fakeGuard) RetrainSince() (int, bool) {
	if f.episode > 0 {
		return f.episode, true
	}
	return 1, false
}
func (f *fakeGuard) Resolve(r int) { f.resolved = append(f.resolved, r); f.episode = 0 }
func (f *fakeGuard) Status() any   { return nil }

func TestOnlyPostDriftModelResolvesEpisode(t *testing.T) {
	c := newTestController(t)
	g := &fakeGuard{allowed: false, episode: 16}
	c.Drift = g
	c.lastTrainAt = 1000
	old := preds(17, 1.0, 100, 11)
	old.TrainedOn = [2]int{1, 10} // launched before the alarm: pre-drift data
	c.pending = old
	c.OnSlot(context.Background(), 17, 1)
	if len(g.resolved) != 0 || g.refs != 0 {
		t.Fatalf("pre-drift model resolved the episode (resolved=%v refs=%d)", g.resolved, g.refs)
	}
	if r := c.route.Load(); !r.fallback {
		t.Fatal("routing left fallback during an open drift episode")
	}
	post := preds(25, 1.0, 100, 11)
	post.TrainedOn = [2]int{16, 18}
	c.pending = post
	c.OnSlot(context.Background(), 25, 1)
	if len(g.resolved) != 1 || g.resolved[0] != 25 || g.refs != 1 {
		t.Fatalf("post-drift model did not resolve (resolved=%v refs=%d)", g.resolved, g.refs)
	}
}

func TestDriftGuardSwitchesToDefaultMidRound(t *testing.T) {
	c := newTestController(t)
	g := &fakeGuard{allowed: true}
	c.Drift = g
	c.pending = preds(12, 1.0, 100, 11)
	c.lastTrainAt = 1000
	c.OnSlot(context.Background(), 12, 1)
	if c.route.Load().fallback {
		t.Fatal("expected adaptive routing before drift")
	}
	g.allowed = false
	c.OnSlot(context.Background(), 12, 3) // mid-round
	if r := c.route.Load(); !r.fallback || r.reason != "drift_fallback" {
		t.Fatalf("drift: routing %+v", r)
	}
	if got := c.Route(ev(2, "CO")); got != c.defaultTopic {
		t.Fatalf("drift: routed to %s", got)
	}
}
