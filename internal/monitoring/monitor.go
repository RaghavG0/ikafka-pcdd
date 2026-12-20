// Package monitoring turns raw access instrumentation into retention-time
// labels, request time series and revisit-age samples.
//
// Retention time (paper definition): last relevant access time minus the
// event's production time. Per group g:
//
//	R_g(e) = last revisit or miss of g - produced_at(e), or 0 if g never
//	         revisited e (a real-time read needs no retained history)
//
// A miss counts as an access: the group wanted the event at that time, so
// the requirement existed even though retention had already deleted it.
// Labels are only emitted once the event is older than the label horizon H
// (right-censoring guard): before that, a later access could still raise it.
package monitoring

import (
	"encoding/csv"
	"fmt"
	"io"
	"sort"
	"sync"
	"time"

	"github.com/RaghavG0/ikafka-pcdd/internal/consumer"
)

// CellKey identifies a (slot-in-round, event type) cell: the paper's
// "time sequence" x "variable".
type CellKey struct {
	Slot int
	Type string
}

type evState struct {
	id         string
	typ        string
	round      int
	slot       int
	producedAt int64
	rtAt       int64
	last       map[string]int64
	revisited  map[string]bool
	missed     map[string]bool
}

// AgeSample is one revisit of one event: how old it was when accessed.
type AgeSample struct {
	Group       string
	AccessRound int
	AgeS        float64
}

// SlotStat aggregates one group's revisit requests issued in one slot.
type SlotStat struct {
	Requests int
	MaxAgeS  float64
	Misses   int
}

// Monitor is safe for concurrent use.
type Monitor struct {
	NS            string
	SlotsPerRound int
	Start         time.Time
	Slot          time.Duration

	mu       sync.Mutex
	events   map[string]*evState
	requests []consumer.RequestLog
	ages     map[CellKey][]AgeSample
	slots    map[string]map[int64]*SlotStat // group -> global slot index -> stat
	groups   map[string]bool
}

// New creates a monitor.
func New(ns string, start time.Time, slot time.Duration, slotsPerRound int) *Monitor {
	return &Monitor{NS: ns, Start: start, Slot: slot, SlotsPerRound: slotsPerRound,
		events: map[string]*evState{}, ages: map[CellKey][]AgeSample{},
		slots: map[string]map[int64]*SlotStat{}, groups: map[string]bool{}}
}

func (m *Monitor) globalSlot(t int64) int64 {
	return int64(time.Unix(0, t).Sub(m.Start) / m.Slot)
}

// Access implements consumer.Sink.
func (m *Monitor) Access(a consumer.Access) {
	m.mu.Lock()
	defer m.mu.Unlock()
	ev := m.events[a.EventID]
	if ev == nil {
		ev = &evState{id: a.EventID, typ: a.EventType, round: a.Round, slot: a.Slot, producedAt: a.ProducedAt,
			last: map[string]int64{}, revisited: map[string]bool{}, missed: map[string]bool{}}
		m.events[a.EventID] = ev
	}
	switch a.Kind {
	case consumer.KindRealtime:
		if ev.rtAt == 0 || a.AccessedAt < ev.rtAt {
			ev.rtAt = a.AccessedAt
		}
	case consumer.KindRevisit, consumer.KindMiss:
		m.groups[a.Group] = true
		if a.AccessedAt > ev.last[a.Group] {
			ev.last[a.Group] = a.AccessedAt
		}
		ev.revisited[a.Group] = true
		if a.Kind == consumer.KindMiss {
			ev.missed[a.Group] = true
		}
		k := CellKey{Slot: ev.slot, Type: ev.typ}
		m.ages[k] = append(m.ages[k], AgeSample{Group: a.Group, AccessRound: a.ReqRound,
			AgeS: float64(a.AccessedAt-ev.producedAt) / 1e9})
	}
}

// Request implements consumer.Sink.
func (m *Monitor) Request(r consumer.RequestLog) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.requests = append(m.requests, r)
	m.groups[r.Group] = true
	g := m.globalSlot(r.IssuedAt)
	bySlot := m.slots[r.Group]
	if bySlot == nil {
		bySlot = map[int64]*SlotStat{}
		m.slots[r.Group] = bySlot
	}
	st := bySlot[g]
	if st == nil {
		st = &SlotStat{}
		bySlot[g] = st
	}
	st.Requests++
	st.Misses += r.Misses
	if a := float64(r.MaxAgeNs) / 1e9; a > st.MaxAgeS {
		st.MaxAgeS = a
	}
}

// Groups returns every backtracking group observed so far, sorted.
func (m *Monitor) Groups() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]string, 0, len(m.groups))
	for g := range m.groups {
		out = append(out, g)
	}
	sort.Strings(out)
	return out
}

// Label is one training/validation row.
type Label struct {
	Group      string
	EventID    string
	Type       string
	Round      int
	Slot       int
	ProducedAt int64
	LabelS     float64
	Revisited  bool
	Missed     bool
}

// Labels returns finalised labels: events produced at least horizon before
// now, for every group in groups (nil = all observed groups). Events the
// real-time consumer never read are skipped.
func (m *Monitor) Labels(now time.Time, horizon time.Duration, groups []string) []Label {
	if groups == nil {
		groups = m.Groups()
	}
	cut := now.Add(-horizon).UnixNano()
	m.mu.Lock()
	defer m.mu.Unlock()
	evs := make([]*evState, 0, len(m.events))
	for _, e := range m.events {
		if e.rtAt > 0 && e.producedAt <= cut {
			evs = append(evs, e)
		}
	}
	sort.Slice(evs, func(i, j int) bool {
		if evs[i].producedAt != evs[j].producedAt {
			return evs[i].producedAt < evs[j].producedAt
		}
		return evs[i].id < evs[j].id
	})
	out := make([]Label, 0, len(evs)*len(groups))
	for _, g := range groups {
		for _, e := range evs {
			label := 0.0 // only read in real time: no retention needed beyond that
			if e.revisited[g] {
				label = float64(e.last[g]-e.producedAt) / 1e9
			}
			out = append(out, Label{Group: g, EventID: e.id, Type: e.typ, Round: e.round, Slot: e.slot,
				ProducedAt: e.producedAt, LabelS: label,
				Revisited: e.revisited[g], Missed: e.missed[g]})
		}
	}
	return out
}

// LabelHeader is the column list of labels.csv.
var LabelHeader = []string{"group", "event_id", "event_type", "round", "slot", "produced_at_ns",
	"label_s", "revisited", "missed"}

func b2s(b bool) string {
	if b {
		return "1"
	}
	return "0"
}

// WriteLabels writes rows as CSV.
func WriteLabels(w io.Writer, rows []Label) error {
	cw := csv.NewWriter(w)
	if err := cw.Write(LabelHeader); err != nil {
		return err
	}
	for _, r := range rows {
		if err := cw.Write([]string{r.Group, r.EventID, r.Type, fmt.Sprint(r.Round), fmt.Sprint(r.Slot),
			fmt.Sprint(r.ProducedAt), fmt.Sprintf("%.4f", r.LabelS), b2s(r.Revisited), b2s(r.Missed)}); err != nil {
			return err
		}
	}
	cw.Flush()
	return cw.Error()
}

// WriteRequests writes the request log as CSV (same columns as requests.csv).
func (m *Monitor) WriteRequests(w io.Writer) error {
	m.mu.Lock()
	reqs := append([]consumer.RequestLog(nil), m.requests...)
	m.mu.Unlock()
	cw := csv.NewWriter(w)
	if err := cw.Write(consumer.RequestHeader); err != nil {
		return err
	}
	for _, r := range reqs {
		if err := cw.Write([]string{r.NS, r.Group, fmt.Sprint(r.RequestID), fmt.Sprint(r.Round), fmt.Sprint(r.Slot),
			fmt.Sprint(r.IssuedAt), fmt.Sprint(r.DoneAt), fmt.Sprint(r.Requested), fmt.Sprint(r.Hits),
			fmt.Sprint(r.Misses), fmt.Sprint(r.Cold), fmt.Sprintf("%.3f", float64(r.MaxAgeNs)/1e9),
			fmt.Sprintf("%.3f", float64(r.DoneAt-r.IssuedAt)/1e6), r.Err}); err != nil {
			return err
		}
	}
	cw.Flush()
	return cw.Error()
}

// SlotSeries returns the group's per-slot request counts and max lookback
// ages for global slots [from, to). Slots without requests are zero.
func (m *Monitor) SlotSeries(group string, from, to int64) (counts []float64, maxAges []float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	by := m.slots[group]
	for g := from; g < to; g++ {
		if st := by[g]; st != nil {
			counts = append(counts, float64(st.Requests))
			maxAges = append(maxAges, st.MaxAgeS)
		} else {
			counts = append(counts, 0)
			maxAges = append(maxAges, 0)
		}
	}
	return counts, maxAges
}

// RevisitAges returns revisit-age samples per cell for accesses issued in
// rounds [fromRound, toRound].
func (m *Monitor) RevisitAges(fromRound, toRound int) map[CellKey][]float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := map[CellKey][]float64{}
	for k, samples := range m.ages {
		for _, s := range samples {
			if s.AccessRound >= fromRound && s.AccessRound <= toRound {
				out[k] = append(out[k], s.AgeS)
			}
		}
	}
	return out
}
