package policy

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"sync"

	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/RaghavG0/ikafka-pcdd/internal/monitoring"
	"github.com/RaghavG0/ikafka-pcdd/internal/retention"
)

// AHCT is the Adaptive Hot/Cold Tiering extension (docs/tiering.md). At
// every round boundary it sets each retention class's hot window
// (local.retention.ms) from the revisit ages of the cells routed to it.
// Lowering a hot window only moves data to the remote tier earlier; it never
// deletes anything, so the window can be changed in place.
type AHCT struct {
	c *Controller

	mu       sync.Mutex
	hot      map[int]int // class slots (0 = default) -> applied hot window in slots
	changes  int
	errors   int
	degraded bool
	history  []map[string]int
}

// NewAHCT attaches tiering to a controller.
func NewAHCT(c *Controller) *AHCT { return &AHCT{c: c, hot: map[int]int{}} }

// Apply implements Tierer.
func (t *AHCT) Apply(ctx context.Context, round int, inUse map[int][]retention.Cell, fallback bool) {
	cfg := t.c.env.Cfg
	from := max(1, round-cfg.LabelHorizonRounds-cfg.TrainWindowRounds)
	ages := t.c.ns.Mon.RevisitAges(from, round-1)
	want := map[int]int{0: cfg.DefaultHotSlots}
	inputs := map[string]any{}
	for cls, cells := range inUse {
		if cls == 0 {
			continue
		}
		var samples []float64
		for _, cell := range cells {
			samples = append(samples, ages[monitoring.CellKey{Slot: cell.Slot, Type: cell.Type}]...)
		}
		want[cls] = retention.HotWindow(samples, cfg.HotQuantile, cfg.SlotSeconds, cfg.MarginSlots, 1, cls, cfg.HotMinSamples)
		inputs[strconv.Itoa(cls)] = len(samples)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	applied := map[string]int{}
	classes := make([]int, 0, len(want))
	for cls := range want {
		classes = append(classes, cls)
	}
	sort.Ints(classes)
	for _, cls := range classes {
		h := want[cls]
		if t.hot[cls] == h {
			continue
		}
		topic := t.c.ClassTopic(cls)
		ms := int64(h) * cfg.SlotMs()
		if cls > 0 {
			ms = min(ms, int64(cls)*cfg.SlotMs())
		}
		resp, err := t.c.env.Admin.AlterTopicConfigs(ctx,
			[]kadm.AlterConfig{{Op: kadm.SetConfig, Name: "local.retention.ms", Value: kadm.StringPtr(strconv.FormatInt(ms, 10))}}, topic)
		if err == nil {
			for _, r := range resp {
				if r.Err != nil {
					err = r.Err
				}
			}
		}
		if err != nil {
			t.errors++
			t.degraded = true
			t.c.Audit(round, 1, "tier_error", map[string]any{"topic": topic, "error": err.Error()})
			continue
		}
		t.hot[cls] = h
		t.changes++
		applied[topic] = h
	}
	if len(applied) > 0 {
		t.history = append(t.history, applied)
		t.c.Audit(round, 1, "tier", map[string]any{"hot_slots": applied, "samples_per_class": inputs,
			"fallback": fallback, "quantile": cfg.HotQuantile})
	}
}

// Status implements Tierer.
func (t *AHCT) Status() any {
	t.mu.Lock()
	defer t.mu.Unlock()
	hot := map[string]int{}
	for cls, h := range t.hot {
		hot[fmt.Sprintf("c%02d", cls)] = h
	}
	return map[string]any{"hot_slots": hot, "changes": t.changes, "errors": t.errors, "degraded": t.degraded}
}
