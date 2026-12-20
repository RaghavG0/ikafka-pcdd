// Package retention maps model predictions to Kafka retention classes.
//
// Kafka retention is per topic (or partition), never per record. We therefore
// keep a fixed ladder of retention-class topics and decide, per
// (slot-in-round, event type) cell, which class new events are routed to.
// Already-written events keep the retention of the topic they were written
// to, so lowering a prediction can never delete existing data early.
package retention

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"sort"
)

// Cell is the routing key: the paper's (time sequence, variable).
type Cell struct {
	Slot int    `json:"slot"`
	Type string `json:"type"`
}

// Metrics mirrors ml/evaluation/metrics.py output.
type Metrics struct {
	N            int      `json:"n"`
	MAE          float64  `json:"mae_s"`
	RMSE         float64  `json:"rmse_s"`
	R2           *float64 `json:"r2"`
	SafeCoverage float64  `json:"safe_coverage"`
	TolAcc       float64  `json:"tolerance_acc"`
}

// Period mirrors ml/periodicity PeriodResult.
type Period struct {
	Periodic     bool     `json:"periodic"`
	Reason       string   `json:"reason"`
	PeriodFFTS   *float64 `json:"period_fft_s"`
	PeriodPeaksS *float64 `json:"period_peaks_s"`
	PValue       *float64 `json:"p_value"`
}

// CellPred is one predicted retention.
type CellPred struct {
	Slot  int     `json:"slot"`
	Type  string  `json:"type"`
	PredS float64 `json:"pred_s"`
}

// GroupPred is one consumer group's model output.
type GroupPred struct {
	Status   string     `json:"status"`
	Metrics  Metrics    `json:"metrics"`
	FitS     float64    `json:"fit_s"`
	Period   *Period    `json:"period"`
	Interest []Cell     `json:"interest"`
	Cells    []CellPred `json:"cells"`
}

// Predictions is the versioned file contract written by ml/training/train.py.
type Predictions struct {
	SchemaVersion int                  `json:"schema_version"`
	Status        string               `json:"status"`
	ModelID       string               `json:"model_id"`
	CurrentRound  int                  `json:"current_round"`
	TrainedOn     [2]int               `json:"trained_on_rounds"`
	ValidatedOn   [2]int               `json:"validated_on_rounds"`
	SlotSeconds   float64              `json:"slot_seconds"`
	SlotsPerRound int                  `json:"slots_per_round"`
	MarginSlots   int                  `json:"margin_slots"`
	FeatureSet    string               `json:"feature_set"`
	TrainTimeS    float64              `json:"train_time_s"`
	Groups        map[string]GroupPred `json:"groups"`
}

// LoadPredictions reads and checks a predictions file.
func LoadPredictions(path string) (*Predictions, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var p Predictions
	if err := json.Unmarshal(b, &p); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	if p.SchemaVersion != 1 {
		return nil, fmt.Errorf("unsupported predictions schema %d", p.SchemaVersion)
	}
	return &p, nil
}

// Ladder is the ascending list of class retentions, in slots.
type Ladder []int

// Validate checks the ladder is non-empty and strictly ascending.
func (l Ladder) Validate() error {
	if len(l) == 0 || l[0] < 1 {
		return errors.New("ladder must be non-empty with classes >= 1 slot")
	}
	for i := 1; i < len(l); i++ {
		if l[i] <= l[i-1] {
			return errors.New("ladder must be strictly ascending")
		}
	}
	return nil
}

// ClassFor returns the smallest class >= required. ok is false when the
// requirement exceeds the ladder (caller must use the default class).
func (l Ladder) ClassFor(required int) (class int, ok bool) {
	i := sort.SearchInts(l, required)
	if i == len(l) {
		return 0, false
	}
	return l[i], true
}

// RequiredSlots is the retention promised for a prediction:
// ceil(pred / slot) + margin, at least 1 slot. Same rule as the Python
// safe-coverage metric, so the gate measures what the controller applies.
func RequiredSlots(predS, slotS float64, margin int) int {
	p := math.Max(predS, 0)
	return max(1, int(math.Ceil(p/slotS-1e-9))+margin)
}

// GateResult explains whether a group's predictions may be used.
type GateResult struct {
	Group        string  `json:"group"`
	Pass         bool    `json:"pass"`
	SafeCoverage float64 `json:"safe_coverage"`
	N            int     `json:"n"`
	Reason       string  `json:"reason"`
}

// Gate applies the reliability safeguard to every group: model status ok,
// at least minN validation events that were revisited, and safe-coverage on
// those events >= threshold.
func Gate(p *Predictions, threshold float64, minN int) map[string]GateResult {
	out := map[string]GateResult{}
	for g, gp := range p.Groups {
		r := GateResult{Group: g, SafeCoverage: gp.Metrics.SafeCoverage, N: gp.Metrics.N}
		switch {
		case gp.Status != "ok":
			r.Reason = "model_" + gp.Status
		case gp.Metrics.N < minN:
			r.Reason = "insufficient_validation_evidence"
		case gp.Metrics.SafeCoverage < threshold:
			r.Reason = "safe_coverage_below_threshold"
		default:
			r.Pass, r.Reason = true, "ok"
		}
		// A group that never revisits anything has nothing to protect.
		if !r.Pass && len(gp.Interest) == 0 && gp.Status == "ok" {
			r.Pass, r.Reason = true, "no_revisits"
		}
		out[g] = r
	}
	return out
}

// Decision is a routing decision: class (in slots) per cell, 0 = default.
type Decision struct {
	Classes  map[Cell]int `json:"-"`
	Default  []Cell       `json:"-"`
	Required map[Cell]int `json:"-"`
}

// Decide maps predictions to classes. Cells in the interest set of a group
// that failed the gate are pinned to the default class (the paper falls back
// to default retention for that consumer). All other cells get the smallest
// class covering the largest requirement over all groups.
func Decide(p *Predictions, gates map[string]GateResult, ladder Ladder, slotS float64, margin int,
	slotsPerRound int, types []string) Decision {
	d := Decision{Classes: map[Cell]int{}, Required: map[Cell]int{}}
	pinned := map[Cell]bool{}
	for g, gp := range p.Groups {
		if gates[g].Pass {
			continue
		}
		for _, c := range gp.Interest {
			pinned[c] = true
		}
		if gp.Status != "ok" { // no usable model at all: be conservative everywhere
			for s := 1; s <= slotsPerRound; s++ {
				for _, t := range types {
					pinned[Cell{s, t}] = true
				}
			}
		}
	}
	for s := 1; s <= slotsPerRound; s++ {
		for _, t := range types {
			c := Cell{s, t}
			req := 1
			found := false
			for _, gp := range p.Groups {
				for _, cp := range gp.Cells {
					if cp.Slot == s && cp.Type == t {
						req = max(req, RequiredSlots(cp.PredS, slotS, margin))
						found = true
					}
				}
			}
			d.Required[c] = req
			if pinned[c] || !found {
				d.Classes[c] = 0
				d.Default = append(d.Default, c)
				continue
			}
			if cls, ok := ladder.ClassFor(req); ok {
				d.Classes[c] = cls
			} else {
				d.Classes[c] = 0
				d.Default = append(d.Default, c)
			}
		}
	}
	return d
}

// HotWindow computes the AHCT hot window (slots) for a class from the
// revisit-age samples (seconds) of the cells routed to it: the q-quantile of
// ages, rounded up, plus margin, clamped to [minSlots, classSlots]. With
// fewer than minSamples samples it returns classSlots (no tiering).
func HotWindow(ages []float64, q float64, slotS float64, margin, minSlots, classSlots, minSamples int) int {
	if len(ages) < minSamples {
		return classSlots
	}
	s := append([]float64(nil), ages...)
	sort.Float64s(s)
	idx := int(math.Ceil(q*float64(len(s)))) - 1
	idx = min(max(idx, 0), len(s)-1)
	h := int(math.Ceil(s[idx]/slotS-1e-9)) + margin
	return min(max(h, minSlots), classSlots)
}
