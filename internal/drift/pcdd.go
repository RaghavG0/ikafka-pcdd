package drift

import (
	"math"
	"sync"

	"github.com/RaghavG0/ikafka-pcdd/internal/retention"
)

// Source is what PCDD reads from the monitor.
type Source interface {
	SlotSeries(group string, from, to int64) (counts, maxAges []float64)
	Groups() []string
}

// States of the PCDD state machine (docs/innovation.md section 5).
const (
	StateNoModel  = "NO_MODEL"
	StateAdaptive = "ADAPTIVE"
	StateFallback = "FALLBACK" // drift or unseen pattern: default retention until revalidated
)

// Params configures PCDD.
type Params struct {
	SlotsPerRound  int
	SlotSeconds    float64
	HorizonSeconds float64 // normaliser for lookback residuals
	Delta          float64 // ADWIN confidence
	MinEffect      float64 // minimum mean shift of residuals to accept an ADWIN cut
	GraceRounds    int     // no ADWIN alarms during the first rounds after a reference
	Novelty        bool    // out-of-support lookback check
	NoveltyTol     float64 // relative slack on the reference max lookback
	CooldownRounds int
}

// Alarm records one detection.
type Alarm struct {
	Round  int     `json:"round"`
	Slot   int     `json:"slot"`
	Group  string  `json:"group"`
	Signal string  `json:"signal"` // adwin_count | adwin_lookback | novelty_lookback | unseen_group
	Value  float64 `json:"value"`
}

type groupRef struct {
	period   int       // phase period in slots
	muC      []float64 // reference mean request count per phase
	muD      []float64 // reference mean max lookback (s) per phase
	maxC     float64
	maxD     float64 // largest lookback seen in the reference window
	adwinC   *ADWIN
	adwinD   *ADWIN
	fromSlot int64 // first global slot fed to the detectors
}

// PCDD detects changes in consumer access behaviour relative to the
// behaviour the current model was trained on. It implements policy.DriftGuard.
type PCDD struct {
	P   Params
	Src Source

	mu        sync.Mutex
	state     string
	refs      map[string]*groupRef
	episode   int // round the open drift episode started (0 = none)
	cooldown  int // no alarms before this round
	alarms    []Alarm
	resolved  []int
	lastFed   int64
	fallbackN int
}

// New returns a detector in state NO_MODEL.
func New(p Params, src Source) *PCDD {
	return &PCDD{P: p, Src: src, state: StateNoModel, refs: map[string]*groupRef{}, lastFed: -1}
}

func (d *PCDD) global(round, slot int) int64 {
	return int64(round-1)*int64(d.P.SlotsPerRound) + int64(slot-1)
}

// Reference implements policy.DriftGuard: builds per-group phase profiles
// from the training window of the approved model.
func (d *PCDD) Reference(p *retention.Predictions, trained [2]int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	k := d.P.SlotsPerRound
	from := d.global(trained[0], 1)
	to := d.global(p.CurrentRound, 1) // up to the start of the round the model was trained in
	d.refs = map[string]*groupRef{}
	for g, gp := range p.Groups {
		period := k
		if gp.Period != nil && gp.Period.Periodic && gp.Period.PeriodFFTS != nil {
			ps := int(math.Round(*gp.Period.PeriodFFTS / d.P.SlotSeconds))
			if ps >= 1 && ps <= 4*k {
				period = ps
			}
		}
		counts, ages := d.Src.SlotSeries(g, from, to)
		r := &groupRef{period: period, muC: make([]float64, period), muD: make([]float64, period),
			adwinC: NewADWIN(d.P.Delta), adwinD: NewADWIN(d.P.Delta), fromSlot: to}
		n := make([]float64, period)
		for i := range counts {
			ph := int((from + int64(i)) % int64(period))
			r.muC[ph] += counts[i]
			r.muD[ph] += ages[i]
			n[ph]++
			r.maxD = math.Max(r.maxD, ages[i])
		}
		for ph := range n {
			if n[ph] > 0 {
				r.muC[ph] /= n[ph]
				r.muD[ph] /= n[ph]
			}
			r.maxC = math.Max(r.maxC, r.muC[ph])
		}
		// Preload the detectors with the reference window's own residuals:
		// ADWIN can only detect a shift of size e once the older sub-window is
		// long enough (its bound has a (2/3)·dd/n0 term), so a reference of
		// historical behaviour is what makes timely detection possible.
		for i := range counts {
			ph := int((from + int64(i)) % int64(period))
			r.adwinC.Update(math.Min(math.Abs(counts[i]-r.muC[ph])/math.Max(1, r.maxC), 1))
			r.adwinD.Update(math.Min(math.Abs(ages[i]-r.muD[ph])/d.P.HorizonSeconds, 1))
		}
		grace := len(counts) + d.P.GraceRounds*k
		r.adwinC.Grace, r.adwinD.Grace = max(grace, 10), max(grace, 10)
		r.adwinC.seen, r.adwinD.seen = len(counts), len(counts)
		d.refs[g] = r
	}
	if d.state == StateNoModel {
		d.state = StateAdaptive
	}
	d.lastFed = to - 1
}

// OnSlot implements policy.DriftGuard. It feeds every complete slot since
// the last call and returns whether adaptive retention is allowed.
func (d *PCDD) OnSlot(round, slot int) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	now := d.global(round, slot)
	if d.state == StateNoModel {
		return true // controller has no model anyway
	}
	if d.state == StateFallback {
		d.fallbackN++
		d.lastFed = now - 1
		return false
	}
	// Unseen consumer group: no reference behaviour, so no prediction covers it.
	for _, g := range d.Src.Groups() {
		if _, ok := d.refs[g]; !ok && round >= d.cooldown {
			d.alarm(round, slot, g, "unseen_group", 0)
			return false
		}
	}
	for s := d.lastFed + 1; s < now; s++ {
		r0, s0 := int(s/int64(d.P.SlotsPerRound))+1, int(s%int64(d.P.SlotsPerRound))+1
		for g, r := range d.refs {
			if s < r.fromSlot {
				continue
			}
			c, a := d.Src.SlotSeries(g, s, s+1)
			ph := int(s % int64(r.period))
			xc := math.Min(math.Abs(c[0]-r.muC[ph])/math.Max(1, r.maxC), 1)
			xd := math.Min(math.Abs(a[0]-r.muD[ph])/d.P.HorizonSeconds, 1)
			if r0 < d.cooldown {
				continue
			}
			if d.P.Novelty && a[0] > r.maxD*(1+d.P.NoveltyTol)+d.P.SlotSeconds {
				d.alarm(r0, s0, g, "novelty_lookback", a[0])
				d.lastFed = now - 1
				return false
			}
			if r.adwinC.Update(xc) && d.effect(r.adwinC) {
				d.alarm(r0, s0, g, "adwin_count", xc)
				d.lastFed = now - 1
				return false
			}
			if r.adwinD.Update(xd) && d.effect(r.adwinD) {
				d.alarm(r0, s0, g, "adwin_lookback", xd)
				d.lastFed = now - 1
				return false
			}
		}
	}
	d.lastFed = now - 1
	return true
}

func (d *PCDD) effect(a *ADWIN) bool {
	old, recent := a.LastChange()
	return math.Abs(recent-old) >= d.P.MinEffect
}

func (d *PCDD) alarm(round, slot int, g, signal string, v float64) {
	d.alarms = append(d.alarms, Alarm{Round: round, Slot: slot, Group: g, Signal: signal, Value: v})
	d.state = StateFallback
	d.episode = round
	d.fallbackN++
}

// RetrainSince implements policy.DriftGuard.
func (d *PCDD) RetrainSince() (int, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.state == StateFallback {
		return d.episode, true
	}
	return 1, false
}

// Resolve implements policy.DriftGuard: a post-drift model passed the gate.
func (d *PCDD) Resolve(round int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.state = StateAdaptive
	d.episode = 0
	d.cooldown = round + d.P.CooldownRounds
	d.resolved = append(d.resolved, round)
}

// Alarms returns all detections so far.
func (d *PCDD) Alarms() []Alarm {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]Alarm(nil), d.alarms...)
}

// State returns the current state.
func (d *PCDD) State() string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.state
}

// Status implements policy.DriftGuard.
func (d *PCDD) Status() any {
	d.mu.Lock()
	defer d.mu.Unlock()
	periods := map[string]int{}
	for g, r := range d.refs {
		periods[g] = r.period
	}
	return map[string]any{"state": d.state, "alarms": d.alarms, "resolved_rounds": d.resolved,
		"episode_round": d.episode, "fallback_slots": d.fallbackN, "reference_period_slots": periods,
		"novelty": d.P.Novelty}
}
