// Package policy is the adaptive retention controller. Per namespace it
// creates the retention-class topics, periodically retrains the model (as a
// Python subprocess), applies the reliability gate, maps predictions to
// classes and publishes the routing table used by the producer. Every change
// is written to an audit log.
package policy

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/RaghavG0/ikafka-pcdd/internal/bench"
	"github.com/RaghavG0/ikafka-pcdd/internal/config"
	"github.com/RaghavG0/ikafka-pcdd/internal/event"
	"github.com/RaghavG0/ikafka-pcdd/internal/kafka"
	"github.com/RaghavG0/ikafka-pcdd/internal/monitoring"
	"github.com/RaghavG0/ikafka-pcdd/internal/retention"
)

// Types are the event types routed by the controller.
var Types = config.Default().Producer.EventTypes

// DriftGuard is implemented by the PCDD extension (Milestone 7). Adaptive
// retention is only allowed while it returns true.
type DriftGuard interface {
	// OnSlot feeds the detector at each slot start and returns whether
	// adaptive retention is currently allowed.
	OnSlot(round, slot int) bool
	// Reference installs a newly approved model as the behaviour reference.
	Reference(p *retention.Predictions, trainedRounds [2]int)
	// RetrainSince returns (round, true) if retraining must use only rounds
	// >= round (post-drift data), and whether a drift episode is open.
	RetrainSince() (int, bool)
	// Resolve is called when a post-drift model passed validation.
	Resolve(round int)
	Status() any
}

// Tierer is implemented by the AHCT extension (Milestone 8).
type Tierer interface {
	Apply(ctx context.Context, round int, classesInUse map[int][]retention.Cell, fallback bool)
	Status() any
}

// routing is an immutable routing table.
type routing struct {
	version  int
	topics   map[retention.Cell]string
	inUse    map[int][]retention.Cell // class slots -> cells routed there
	fallback bool                     // every cell on the default class
	reason   string
}

// Controller implements bench.Policy for adaptive namespaces.
type Controller struct {
	env    *bench.Env
	ns     *bench.Namespace
	dir    string
	ladder retention.Ladder
	log    *slog.Logger

	defaultTopic string
	classTopic   map[int]string

	route atomic.Pointer[routing]

	mu          sync.Mutex
	current     *retention.Predictions // approved model in force
	currentAt   int                    // round it was approved
	pending     *retention.Predictions // finished training not yet applied
	training    bool
	gates       map[string]retention.GateResult
	retrains    int
	trainTimes  []float64
	changes     int
	slotsTotal  int
	slotsFull   int // slots with every cell on default
	slotsAny    int // slots with at least one cell on default
	lastTrainAt int
	audit       *os.File

	Drift DriftGuard
	Tier  Tierer
}

// New creates the class topics and the controller. It is registered as
// bench.AdaptiveFactory by cmd/ikafka.
func New(ctx context.Context, env *bench.Env, ns *bench.Namespace) (bench.Policy, error) {
	c := &Controller{env: env, ns: ns, ladder: env.Cfg.ClassesSlots, log: env.Log.With("ns", ns.Spec.Name),
		dir: filepath.Join(env.RunDir, ns.Spec.Name), classTopic: map[int]string{}}
	if err := c.ladder.Validate(); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(c.dir, 0o755); err != nil {
		return nil, err
	}
	var err error
	if c.audit, err = os.Create(filepath.Join(c.dir, "audit.jsonl")); err != nil {
		return nil, err
	}
	slotMs := env.Cfg.SlotMs()
	mk := func(name string, retMs, hotMs int64) (string, error) {
		spec := config.TopicSpec{RetentionMs: retMs, SegmentMs: env.Cfg.SegmentMsFor(retMs, ns.Spec.Tiered),
			SegmentBytes: config.MinSegmentBytes, LocalRetentionMs: -2}
		if ns.Spec.Tiered {
			spec.RemoteStorage, spec.LocalRetentionMs = true, min(hotMs, retMs)
		}
		topic := ns.Prefix + ".events." + name
		_, err := kafka.EnsureTopic(ctx, env.Admin, topic, 1, 1, spec)
		return topic, err
	}
	for _, cls := range c.ladder {
		t, err := mk(fmt.Sprintf("c%02d", cls), int64(cls)*slotMs, int64(cls)*slotMs)
		if err != nil {
			return nil, err
		}
		c.classTopic[cls] = t
	}
	defHot := env.Cfg.DefaultRetentionMs
	if ns.Spec.AdaptiveTier {
		defHot = int64(env.Cfg.DefaultHotSlots) * slotMs
	}
	if c.defaultTopic, err = mk("default", env.Cfg.DefaultRetentionMs, defHot); err != nil {
		return nil, err
	}
	c.route.Store(&routing{version: 0, topics: map[retention.Cell]string{}, fallback: true, reason: "no_model"})
	if hook != nil {
		hook(c)
	}
	return c, nil
}

// hook lets later extensions (PCDD, AHCT) attach to new controllers.
var hook func(*Controller)

// SetHook registers an extension initialiser (called for every controller).
func SetHook(h func(*Controller)) { hook = h }

// Env exposes the runner environment to extensions.
func (c *Controller) Env() *bench.Env { return c.env }

// NS exposes the namespace to extensions.
func (c *Controller) NS() *bench.Namespace { return c.ns }

// Dir is the namespace's output directory.
func (c *Controller) Dir() string { return c.dir }

// ClassTopic returns the topic of a class (0 = default).
func (c *Controller) ClassTopic(cls int) string {
	if cls == 0 {
		return c.defaultTopic
	}
	return c.classTopic[cls]
}

// Route implements bench.Policy.
func (c *Controller) Route(ev event.Event) string {
	r := c.route.Load()
	if t, ok := r.topics[retention.Cell{Slot: ev.Slot, Type: ev.EventType}]; ok {
		return t
	}
	return c.defaultTopic
}

// Audit appends one JSON line to the namespace's audit log.
func (c *Controller) Audit(round, slot int, kind string, details map[string]any) {
	rec := map[string]any{"t": time.Now().UTC().Format(time.RFC3339Nano), "round": round, "slot": slot, "event": kind}
	for k, v := range details {
		rec[k] = v
	}
	b, _ := json.Marshal(rec)
	c.mu.Lock()
	defer c.mu.Unlock()
	_, _ = c.audit.Write(append(b, '\n'))
}

// OnSlot implements bench.Policy.
func (c *Controller) OnSlot(ctx context.Context, round, slot int) {
	allowed := true
	if c.Drift != nil {
		allowed = c.Drift.OnSlot(round, slot)
	}
	cur := c.route.Load()
	if !allowed && !cur.fallback {
		// PCDD: switch to the conservative default immediately, mid-round.
		c.publish(round, slot, nil, "drift_fallback")
	}
	if slot == 1 {
		c.maybeRetrain(ctx, round)
		c.applyPending(round)
		c.decide(round, allowed)
		if c.Tier != nil {
			// AHCT re-evaluates hot windows every round, even when the
			// routing did not change (revisit ages keep accumulating).
			r := c.route.Load()
			c.Tier.Apply(ctx, round, r.inUse, r.fallback)
		}
	}
	r := c.route.Load()
	c.mu.Lock()
	c.slotsTotal++
	if r.fallback {
		c.slotsFull++
	}
	if r.fallback || len(r.topics) < len(Types)*c.env.Cfg.SlotsPerRound || c.anyDefault(r) {
		c.slotsAny++
	}
	c.mu.Unlock()
}

func (c *Controller) anyDefault(r *routing) bool {
	for _, t := range r.topics {
		if t == c.defaultTopic {
			return true
		}
	}
	return false
}

// maybeRetrain launches training in the background on the schedule, or
// right away for a post-drift retrain.
func (c *Controller) maybeRetrain(ctx context.Context, round int) {
	cfg := c.env.Cfg
	c.mu.Lock()
	if c.training {
		c.mu.Unlock()
		return
	}
	since, driftOpen := 1, false
	if c.Drift != nil {
		since, driftOpen = c.Drift.RetrainSince()
	}
	lastFinal := round - 1 - cfg.LabelHorizonRounds
	needVal := cfg.ValRounds
	minTrain := cfg.MinTrainRounds
	if driftOpen {
		minTrain = cfg.PostDriftRounds
	}
	enough := lastFinal-needVal-max(since, 1)+1 >= minTrain
	due := c.lastTrainAt == 0 || round-c.lastTrainAt >= cfg.RetrainEveryRounds
	if driftOpen {
		due = true // retry every round until a post-drift model passes
	}
	if !enough || !due {
		c.mu.Unlock()
		return
	}
	c.training = true
	c.lastTrainAt = round
	c.mu.Unlock()

	labels := filepath.Join(c.dir, fmt.Sprintf("labels_r%02d.csv", round))
	reqs := filepath.Join(c.dir, "requests_snapshot.csv")
	if err := c.snapshot(labels, reqs, round); err != nil {
		c.log.Error("snapshot for training", "err", err)
		c.mu.Lock()
		c.training = false
		c.mu.Unlock()
		return
	}
	outDir := filepath.Join(c.dir, fmt.Sprintf("model_r%02d", round))
	go func() {
		start := time.Now()
		p, err := c.runTrainer(ctx, labels, reqs, outDir, round, since, minTrain)
		dur := time.Since(start).Seconds()
		_ = os.Remove(labels) // snapshots are large; predictions.json is kept
		c.mu.Lock()
		c.training = false
		c.retrains++
		c.trainTimes = append(c.trainTimes, dur)
		if err == nil {
			c.pending = p
		}
		c.mu.Unlock()
		details := map[string]any{"duration_s": dur, "since_round": since, "drift_retrain": driftOpen}
		if err != nil {
			details["error"] = err.Error()
		} else {
			details["model_id"] = p.ModelID
			details["status"] = p.Status
		}
		c.Audit(round, 1, "retrain", details)
	}()
}

func (c *Controller) snapshot(labelsPath, reqPath string, round int) error {
	groups := c.ns.Mon.Groups()
	f, err := os.Create(labelsPath)
	if err != nil {
		return err
	}
	defer f.Close()
	// Only labels that were final at the start of this round: produced at
	// least label_horizon_rounds full rounds ago. Python filters again by round.
	now := c.env.Clock.SlotStart(round, 1)
	horizon := time.Duration(c.env.Cfg.LabelHorizonRounds*c.env.Cfg.SlotsPerRound) * c.env.Cfg.Slot()
	if err := monitoring.WriteLabels(f, c.ns.Mon.Labels(now, horizon, groups)); err != nil {
		return err
	}
	rf, err := os.Create(reqPath)
	if err != nil {
		return err
	}
	defer rf.Close()
	return c.ns.Mon.WriteRequests(rf)
}

func (c *Controller) runTrainer(ctx context.Context, labels, reqs, outDir string, round, since, minTrain int) (*retention.Predictions, error) {
	cfg := c.env.Cfg
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	args := []string{"-m", "ml.training.train", "--labels", labels, "--requests", reqs, "--out-dir", outDir,
		"--current-round", strconv.Itoa(round), "--horizon-rounds", strconv.Itoa(cfg.LabelHorizonRounds),
		"--train-window", strconv.Itoa(cfg.TrainWindowRounds), "--min-train-rounds", strconv.Itoa(minTrain),
		"--val-rounds", strconv.Itoa(cfg.ValRounds), "--since-round", strconv.Itoa(max(since, 1)),
		"--slot-seconds", strconv.FormatFloat(cfg.SlotSeconds, 'f', -1, 64),
		"--slots-per-round", strconv.Itoa(cfg.SlotsPerRound), "--margin-slots", strconv.Itoa(cfg.MarginSlots),
		"--seed", strconv.FormatInt(c.env.Seed, 10)}
	cmd := exec.CommandContext(ctx, cfg.Python, args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok && ee.ExitCode() == 3 {
			return nil, fmt.Errorf("insufficient data")
		}
		return nil, fmt.Errorf("trainer: %w: %s", err, tail(out, 400))
	}
	return retention.LoadPredictions(filepath.Join(outDir, "predictions.json"))
}

func tail(b []byte, n int) string {
	if len(b) > n {
		b = b[len(b)-n:]
	}
	return string(b)
}

// applyPending gates a freshly trained model and makes it current if it
// passes for at least the groups that matter.
func (c *Controller) applyPending(round int) {
	c.mu.Lock()
	p := c.pending
	c.pending = nil
	c.mu.Unlock()
	if p == nil || p.Status != "ok" {
		return
	}
	cfg := c.env.Cfg
	gates := retention.Gate(p, cfg.GateThreshold, cfg.MinValRelevant)
	c.mu.Lock()
	c.current, c.currentAt, c.gates = p, round, gates
	c.mu.Unlock()
	gs := make([]retention.GateResult, 0, len(gates))
	for _, g := range gates {
		gs = append(gs, g)
	}
	sort.Slice(gs, func(i, j int) bool { return gs[i].Group < gs[j].Group })
	c.Audit(round, 1, "gate", map[string]any{"model_id": p.ModelID, "gates": gs})
	if c.Drift != nil {
		if since, open := c.Drift.RetrainSince(); open {
			// Only a model trained entirely on post-drift rounds may close
			// a drift episode. A retrain that was already running when the
			// alarm fired was trained on old behaviour: it neither resolves
			// the episode nor replaces the reference.
			if p.TrainedOn[0] < since {
				c.Audit(round, 1, "drift_pending", map[string]any{"model_id": p.ModelID,
					"trained_from": p.TrainedOn[0], "episode_round": since})
				return
			}
			allPass := len(gates) > 0
			for _, g := range gates {
				allPass = allPass && g.Pass
			}
			if allPass {
				c.Drift.Resolve(round)
			}
		}
		c.Drift.Reference(p, p.TrainedOn)
	}
}

// decide builds and publishes the routing table for the round.
func (c *Controller) decide(round int, allowed bool) {
	cfg := c.env.Cfg
	c.mu.Lock()
	p, at, gates := c.current, c.currentAt, c.gates
	c.mu.Unlock()
	switch {
	case p == nil:
		c.publish(round, 1, nil, "no_model")
		return
	case round-at > cfg.PredictionMaxAge:
		c.publish(round, 1, nil, "model_stale")
		return
	case !allowed:
		c.publish(round, 1, nil, "drift_fallback")
		return
	}
	// Unknown consumer groups (seen in traffic but not in the model) mean the
	// model cannot cover them: the paper-style controller ignores them until
	// the next retrain; PCDD treats them as drift (cold start).
	d := retention.Decide(p, gates, c.ladder, cfg.SlotSeconds, cfg.MarginSlots, cfg.SlotsPerRound, Types)
	c.publish(round, 1, &d, "model")
}

func (c *Controller) publish(round, slot int, d *retention.Decision, reason string) {
	prev := c.route.Load()
	inUse := map[int][]retention.Cell{}
	next := &routing{version: prev.version + 1, topics: map[retention.Cell]string{}, reason: reason, inUse: inUse}
	if d == nil {
		next.fallback = true
	} else {
		for cell, cls := range d.Classes {
			next.topics[cell] = c.ClassTopic(cls)
			inUse[cls] = append(inUse[cls], cell)
		}
	}
	if sameRouting(prev, next) {
		return
	}
	c.route.Store(next)
	c.mu.Lock()
	c.changes++
	c.mu.Unlock()
	summary := map[int]int{}
	for cls, cells := range inUse {
		summary[cls] = len(cells)
	}
	c.Audit(round, slot, "policy", map[string]any{"version": next.version, "reason": reason,
		"fallback": next.fallback, "cells_per_class": summary})
}

func sameRouting(a, b *routing) bool {
	if a.fallback != b.fallback || len(a.topics) != len(b.topics) {
		return false
	}
	for k, v := range a.topics {
		if b.topics[k] != v {
			return false
		}
	}
	return true
}

// CurrentClasses returns the routing table as class topics per cell.
func (c *Controller) CurrentClasses() map[retention.Cell]string {
	return c.route.Load().topics
}

// Admin returns the Kafka admin client.
func (c *Controller) Admin() *kadm.Client { return c.env.Admin }

// Status implements bench.Policy.
func (c *Controller) Status() any {
	r := c.route.Load()
	c.mu.Lock()
	defer c.mu.Unlock()
	perClass := map[string]int{}
	for _, t := range r.topics {
		perClass[t]++
	}
	st := map[string]any{
		"kind": "adaptive", "routing_version": r.version, "fallback": r.fallback, "reason": r.reason,
		"cells_per_topic": perClass, "retrains": c.retrains, "train_times_s": c.trainTimes,
		"policy_changes": c.changes, "slots_total": c.slotsTotal, "slots_full_fallback": c.slotsFull,
		"slots_any_default": c.slotsAny, "gates": c.gates,
	}
	if c.current != nil {
		st["model_id"] = c.current.ModelID
		st["model_round"] = c.currentAt
	}
	if c.Drift != nil {
		st["pcdd"] = c.Drift.Status()
	}
	if c.Tier != nil {
		st["tiering"] = c.Tier.Status()
	}
	return st
}
