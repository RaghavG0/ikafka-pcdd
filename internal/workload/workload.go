// Package workload describes consumer revisit behaviour declaratively and
// turns it into concrete revisit requests per (round, slot). The analysis
// pipeline never reads these files: periods and drift points must be
// recovered from observed access data.
package workload

import (
	"errors"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"os"
	"slices"
	"strings"

	"go.yaml.in/yaml/v3"
)

// Rule kinds.
const (
	// KindSinceRoundStart: at slot j, read slots 1..j-1 of the current round
	// (paper: full retention, certain-key retention).
	KindSinceRoundStart = "since_round_start"
	// KindWindow: at slot j, read the Lookback slots immediately before j,
	// possibly crossing round boundaries (paper: regular, certain-part).
	KindWindow = "window"
	// KindRandom: at each eligible slot, trigger with Probability and read a
	// uniformly drawn lookback in [LookbackMin, LookbackMax] (irregular).
	KindRandom = "random"
)

// Rule is one revisit behaviour.
type Rule struct {
	Kind string `yaml:"kind"`
	// Slots at which a revisit may trigger (1-based). Empty = every slot.
	Slots []int `yaml:"slots"`
	// Rounds in which the rule is active. Empty = every round. When
	// RoundCycle > 0, the round number is first mapped to ((r-1) % cycle)+1.
	Rounds     []int `yaml:"rounds"`
	RoundCycle int   `yaml:"round_cycle"`
	// EveryNRounds > 1 activates the rule only in rounds where
	// (r-1) % EveryNRounds == 0.
	EveryNRounds int      `yaml:"every_n_rounds"`
	Lookback     int      `yaml:"lookback"`
	LookbackMin  int      `yaml:"lookback_min"`
	LookbackMax  int      `yaml:"lookback_max"`
	Probability  float64  `yaml:"probability"`
	Keys         []string `yaml:"keys"` // event types; empty = all
}

// Phase applies Rule from FromRound until the next phase. A nil Rule means
// the group is idle (only real-time consumption).
type Phase struct {
	FromRound int   `yaml:"from_round"`
	Rule      *Rule `yaml:"rule"`
}

// Group is one backtracking consumer group.
type Group struct {
	Name   string  `yaml:"name"`
	Phases []Phase `yaml:"phases"`
}

// ChangePoint is ground truth for drift evaluation only.
type ChangePoint struct {
	Round int    `yaml:"round"`
	Group string `yaml:"group"`
	Kind  string `yaml:"kind"` // sudden | gradual_start | gradual_end | new_pattern
}

// Workload is a complete experiment scenario.
type Workload struct {
	Name         string        `yaml:"name"`
	Description  string        `yaml:"description"`
	Rounds       int           `yaml:"rounds"`
	Groups       []Group       `yaml:"groups"`
	ChangePoints []ChangePoint `yaml:"change_points"`
}

// SlotRef identifies one production slot.
type SlotRef struct{ Round, Slot int }

// Request is one revisit: group g, at (Round, Slot), wants the events of
// Targets restricted to Keys (nil = all types).
type Request struct {
	Group   string
	Round   int
	Slot    int
	Targets []SlotRef
	Keys    []string
}

// Load reads and validates a workload YAML file.
func Load(path string) (Workload, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return Workload{}, err
	}
	var w Workload
	dec := yaml.NewDecoder(strings.NewReader(string(raw)))
	dec.KnownFields(true)
	if err := dec.Decode(&w); err != nil {
		return Workload{}, fmt.Errorf("parse workload %s: %w", path, err)
	}
	return w, w.Validate()
}

// Validate checks structural consistency.
func (w Workload) Validate() error {
	var errs []error
	if w.Name == "" {
		errs = append(errs, errors.New("name is required"))
	}
	if w.Rounds < 1 {
		errs = append(errs, errors.New("rounds must be >= 1"))
	}
	names := map[string]bool{}
	for _, g := range w.Groups {
		if g.Name == "" || names[g.Name] || g.Name == "rt" {
			errs = append(errs, fmt.Errorf("group name %q empty, duplicate or reserved", g.Name))
		}
		names[g.Name] = true
		prev := 0
		for i, p := range g.Phases {
			if p.FromRound <= prev {
				errs = append(errs, fmt.Errorf("group %s phase %d: from_round must increase and be >= 1", g.Name, i))
			}
			prev = p.FromRound
			if p.Rule != nil {
				if err := p.Rule.validate(); err != nil {
					errs = append(errs, fmt.Errorf("group %s phase %d: %w", g.Name, i, err))
				}
			}
		}
	}
	for _, c := range w.ChangePoints {
		if !names[c.Group] {
			errs = append(errs, fmt.Errorf("change point refers to unknown group %q", c.Group))
		}
	}
	return errors.Join(errs...)
}

func (r Rule) validate() error {
	switch r.Kind {
	case KindSinceRoundStart:
	case KindWindow:
		if r.Lookback < 1 {
			return errors.New("window rule needs lookback >= 1")
		}
	case KindRandom:
		if r.Probability <= 0 || r.Probability > 1 {
			return errors.New("random rule needs 0 < probability <= 1")
		}
		if r.LookbackMin < 1 || r.LookbackMax < r.LookbackMin {
			return errors.New("random rule needs 1 <= lookback_min <= lookback_max")
		}
	default:
		return fmt.Errorf("unknown rule kind %q", r.Kind)
	}
	return nil
}

// ActiveRule returns the rule in force for a group in a round (nil = idle).
func (g Group) ActiveRule(round int) *Rule {
	var r *Rule
	for _, p := range g.Phases {
		if round >= p.FromRound {
			r = p.Rule
		}
	}
	return r
}

func (r *Rule) activeIn(round, slot int) bool {
	if len(r.Slots) > 0 && !slices.Contains(r.Slots, slot) {
		return false
	}
	if r.EveryNRounds > 1 && (round-1)%r.EveryNRounds != 0 {
		return false
	}
	if len(r.Rounds) > 0 {
		rr := round
		if r.RoundCycle > 0 {
			rr = (round-1)%r.RoundCycle + 1
		}
		if !slices.Contains(r.Rounds, rr) {
			return false
		}
	}
	return true
}

// Requests returns the revisit requests issued at the start of (round, slot)
// by all groups. seed makes random rules reproducible.
func (w Workload) Requests(round, slot, slotsPerRound int, seed int64) []Request {
	var out []Request
	for _, g := range w.Groups {
		r := g.ActiveRule(round)
		if r == nil || !r.activeIn(round, slot) {
			continue
		}
		var targets []SlotRef
		switch r.Kind {
		case KindSinceRoundStart:
			for s := 1; s < slot; s++ {
				targets = append(targets, SlotRef{round, s})
			}
		case KindWindow:
			targets = window(round, slot, slotsPerRound, r.Lookback)
		case KindRandom:
			rng := rand.New(rand.NewPCG(uint64(seed), hash(g.Name, round, slot)))
			if rng.Float64() >= r.Probability {
				continue
			}
			lb := r.LookbackMin + rng.IntN(r.LookbackMax-r.LookbackMin+1)
			targets = window(round, slot, slotsPerRound, lb)
		}
		if len(targets) == 0 {
			continue
		}
		out = append(out, Request{Group: g.Name, Round: round, Slot: slot, Targets: targets,
			Keys: slices.Clone(r.Keys)})
	}
	return out
}

// window returns the lookback slots before (round, slot), oldest first,
// never before round 1 slot 1.
func window(round, slot, k, lookback int) []SlotRef {
	g := (round-1)*k + (slot - 1)
	var out []SlotRef
	for i := g - lookback; i < g; i++ {
		if i < 0 {
			continue
		}
		out = append(out, SlotRef{Round: i/k + 1, Slot: i%k + 1})
	}
	return out
}

func hash(name string, round, slot int) uint64 {
	h := fnv.New64a()
	fmt.Fprintf(h, "%s/%d/%d", name, round, slot)
	return h.Sum64()
}

// GroupNames lists the backtracking groups.
func (w Workload) GroupNames() []string {
	out := make([]string, 0, len(w.Groups))
	for _, g := range w.Groups {
		out = append(out, g.Name)
	}
	return out
}
