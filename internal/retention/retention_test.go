package retention

import (
	"os"
	"path/filepath"
	"testing"
)

var types = []string{"CO", "PM2.5"}

func TestLadderClassFor(t *testing.T) {
	l := Ladder{1, 2, 3, 5, 8}
	if err := l.Validate(); err != nil {
		t.Fatal(err)
	}
	cases := map[int]struct {
		c  int
		ok bool
	}{1: {1, true}, 2: {2, true}, 4: {5, true}, 8: {8, true}, 9: {0, false}}
	for req, want := range cases {
		c, ok := l.ClassFor(req)
		if c != want.c || ok != want.ok {
			t.Errorf("ClassFor(%d) = %d,%v want %d,%v", req, c, ok, want.c, want.ok)
		}
	}
	if (Ladder{2, 2}).Validate() == nil || (Ladder{}).Validate() == nil {
		t.Error("bad ladders accepted")
	}
}

func TestRequiredSlots(t *testing.T) {
	for _, c := range []struct {
		pred   float64
		margin int
		want   int
	}{{0, 1, 1}, {0, 0, 1}, {4.9, 1, 2}, {5, 1, 2}, {5.01, 1, 3}, {-2, 1, 1}, {19, 1, 5}} {
		if got := RequiredSlots(c.pred, 5, c.margin); got != c.want {
			t.Errorf("RequiredSlots(%v,%d) = %d want %d", c.pred, c.margin, got, c.want)
		}
	}
}

func preds() *Predictions {
	return &Predictions{SchemaVersion: 1, Status: "ok", Groups: map[string]GroupPred{
		"full": {Status: "ok", Metrics: Metrics{N: 100, SafeCoverage: 0.97},
			Interest: []Cell{{1, "CO"}, {1, "PM2.5"}},
			Cells:    []CellPred{{1, "CO", 19}, {1, "PM2.5", 19}, {2, "CO", 0}, {2, "PM2.5", 0}}},
		"key": {Status: "ok", Metrics: Metrics{N: 50, SafeCoverage: 0.80},
			Interest: []Cell{{2, "PM2.5"}},
			Cells:    []CellPred{{1, "CO", 0}, {1, "PM2.5", 2}, {2, "CO", 0}, {2, "PM2.5", 9}}},
	}}
}

func TestGate(t *testing.T) {
	g := Gate(preds(), 0.9, 20)
	if !g["full"].Pass || g["key"].Pass || g["key"].Reason != "safe_coverage_below_threshold" {
		t.Fatalf("gate: %+v", g)
	}
	p := preds()
	gp := p.Groups["full"]
	gp.Metrics.N = 3
	p.Groups["full"] = gp
	if Gate(p, 0.9, 20)["full"].Pass {
		t.Error("too little validation evidence must fail the gate")
	}
	gp.Interest = nil
	p.Groups["full"] = gp
	if r := Gate(p, 0.9, 20)["full"]; !r.Pass || r.Reason != "no_revisits" {
		t.Errorf("group without revisits: %+v", r)
	}
}

func TestDecide(t *testing.T) {
	p := preds()
	d := Decide(p, Gate(p, 0.9, 20), Ladder{1, 2, 3, 5, 8}, 5, 1, 2, types)
	// full passes: slot 1 cells need ceil(19/5)+1 = 5 slots -> class 5.
	if d.Classes[Cell{1, "CO"}] != 5 || d.Classes[Cell{1, "PM2.5"}] != 5 {
		t.Errorf("slot 1: %v", d.Classes)
	}
	// key failed the gate: its interest cell (2, PM2.5) is pinned to default.
	if d.Classes[Cell{2, "PM2.5"}] != 0 {
		t.Errorf("pinned cell got class %d", d.Classes[Cell{2, "PM2.5"}])
	}
	// (2, CO): every group predicts 0 -> 1 slot (0 + margin).
	if d.Classes[Cell{2, "CO"}] != 1 {
		t.Errorf("(2,CO) class %d", d.Classes[Cell{2, "CO"}])
	}
}

func TestDecideNeverBelowRequirement(t *testing.T) {
	// Invariant: any non-default class >= the max requirement over groups.
	p := preds()
	for _, ladder := range []Ladder{{1, 2, 3, 5, 8}, {2, 4, 6}, {1, 10}, {3}} {
		d := Decide(p, Gate(p, 0.5, 1), ladder, 5, 1, 2, types)
		for c, cls := range d.Classes {
			if cls != 0 && cls < d.Required[c] {
				t.Fatalf("ladder %v cell %v: class %d < required %d", ladder, c, cls, d.Required[c])
			}
		}
	}
}

func TestDecideModelFailureIsConservative(t *testing.T) {
	p := preds()
	p.Groups["broken"] = GroupPred{Status: "no_data"}
	d := Decide(p, Gate(p, 0.9, 20), Ladder{1, 2, 3, 5, 8}, 5, 1, 2, types)
	for c, cls := range d.Classes {
		if cls != 0 {
			t.Fatalf("cell %v routed to class %d although a group has no model", c, cls)
		}
	}
}

func TestHotWindow(t *testing.T) {
	ages := []float64{1, 2, 3, 4, 5, 6, 7, 8, 9, 50}
	// 90% quantile = 9 s -> ceil(9/5)=2 +1 margin = 3 slots
	if h := HotWindow(ages, 0.9, 5, 1, 1, 8, 5); h != 3 {
		t.Errorf("hot window %d want 3", h)
	}
	if h := HotWindow(ages, 1.0, 5, 1, 1, 8, 5); h != 8 {
		t.Errorf("q=1 should clamp to class: %d", h)
	}
	if h := HotWindow(ages[:3], 0.9, 5, 1, 1, 8, 5); h != 8 {
		t.Errorf("too few samples must disable tiering: %d", h)
	}
	if h := HotWindow([]float64{0.1, 0.1, 0.1}, 0.9, 5, 0, 2, 8, 1); h != 2 {
		t.Errorf("min clamp: %d", h)
	}
}

func TestLoadPredictions(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "p.json")
	os.WriteFile(p, []byte(`{"schema_version":1,"status":"ok","groups":{"g":{"status":"ok","metrics":{"n":5,"safe_coverage":1,"r2":null},"cells":[{"slot":1,"type":"CO","pred_s":3.5}]}}}`), 0o600)
	got, err := LoadPredictions(p)
	if err != nil || got.Groups["g"].Cells[0].PredS != 3.5 || got.Groups["g"].Metrics.R2 != nil {
		t.Fatalf("load: %+v %v", got, err)
	}
	os.WriteFile(p, []byte(`{"schema_version":2}`), 0o600)
	if _, err := LoadPredictions(p); err == nil {
		t.Error("unknown schema accepted")
	}
	if _, err := LoadPredictions(filepath.Join(dir, "missing.json")); err == nil {
		t.Error("missing file accepted")
	}
}
