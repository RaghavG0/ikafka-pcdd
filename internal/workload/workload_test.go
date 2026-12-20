package workload

import (
	"path/filepath"
	"reflect"
	"testing"
)

func paper() Workload {
	return Workload{Name: "t", Rounds: 10, Groups: []Group{
		{Name: "full", Phases: []Phase{{FromRound: 1, Rule: &Rule{Kind: KindSinceRoundStart}}}},
		{Name: "part", Phases: []Phase{{FromRound: 1, Rule: &Rule{Kind: KindWindow, Slots: []int{3}, Lookback: 1}}}},
		{Name: "regular", Phases: []Phase{{FromRound: 1, Rule: &Rule{Kind: KindWindow, Lookback: 1}}}},
		{Name: "key", Phases: []Phase{{FromRound: 1, Rule: &Rule{Kind: KindSinceRoundStart, Keys: []string{"PM2.5"}}}}},
	}}
}

func byGroup(rs []Request) map[string]Request {
	m := map[string]Request{}
	for _, r := range rs {
		m[r.Group] = r
	}
	return m
}

func TestPaperScenarios(t *testing.T) {
	w := paper()
	if err := w.Validate(); err != nil {
		t.Fatal(err)
	}
	// Slot 1 of round 2: only "regular" fires, reading slot 5 of round 1.
	got := byGroup(w.Requests(2, 1, 5, 1))
	if len(got) != 1 || !reflect.DeepEqual(got["regular"].Targets, []SlotRef{{1, 5}}) {
		t.Fatalf("round 2 slot 1: %+v", got)
	}
	// Slot 3 of round 2: full reads slots 1-2, part reads slot 2, regular slot 2, key slots 1-2 PM2.5.
	got = byGroup(w.Requests(2, 3, 5, 1))
	if !reflect.DeepEqual(got["full"].Targets, []SlotRef{{2, 1}, {2, 2}}) {
		t.Errorf("full: %+v", got["full"].Targets)
	}
	if !reflect.DeepEqual(got["part"].Targets, []SlotRef{{2, 2}}) {
		t.Errorf("part: %+v", got["part"].Targets)
	}
	if !reflect.DeepEqual(got["regular"].Targets, []SlotRef{{2, 2}}) {
		t.Errorf("regular: %+v", got["regular"].Targets)
	}
	if !reflect.DeepEqual(got["key"].Keys, []string{"PM2.5"}) || len(got["key"].Targets) != 2 {
		t.Errorf("key: %+v", got["key"])
	}
	// Part only fires at slot 3.
	if _, ok := byGroup(w.Requests(2, 4, 5, 1))["part"]; ok {
		t.Error("certain-part fired outside slot 3")
	}
	// Round 1 slot 1: nothing to look back at.
	if rs := w.Requests(1, 1, 5, 1); len(rs) != 0 {
		t.Errorf("round 1 slot 1 should issue no requests, got %+v", rs)
	}
}

func TestWindowCrossesRounds(t *testing.T) {
	got := window(3, 2, 5, 4)
	want := []SlotRef{{2, 3}, {2, 4}, {2, 5}, {3, 1}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v want %v", got, want)
	}
	if got := window(1, 2, 5, 4); !reflect.DeepEqual(got, []SlotRef{{1, 1}}) {
		t.Fatalf("clipped window: %v", got)
	}
}

func TestRoundFilters(t *testing.T) {
	r := &Rule{Kind: KindWindow, Lookback: 1, Rounds: []int{1, 3}, RoundCycle: 9}
	for round, want := range map[int]bool{1: true, 2: false, 3: true, 10: true, 11: false, 12: true} {
		if got := r.activeIn(round, 2); got != want {
			t.Errorf("round %d: active=%v want %v", round, got, want)
		}
	}
	e := &Rule{Kind: KindWindow, Lookback: 1, EveryNRounds: 3}
	for round, want := range map[int]bool{1: true, 2: false, 3: false, 4: true, 16: true} {
		if got := e.activeIn(round, 1); got != want {
			t.Errorf("every 3: round %d active=%v", round, got)
		}
	}
}

func TestPhases(t *testing.T) {
	g := Group{Name: "g", Phases: []Phase{{FromRound: 1}, {FromRound: 5, Rule: &Rule{Kind: KindWindow, Lookback: 2}}}}
	if g.ActiveRule(4) != nil {
		t.Error("idle phase should have nil rule")
	}
	if r := g.ActiveRule(7); r == nil || r.Lookback != 2 {
		t.Error("phase 2 not active at round 7")
	}
}

func TestRandomRuleReproducible(t *testing.T) {
	w := Workload{Name: "r", Rounds: 50, Groups: []Group{{Name: "adhoc", Phases: []Phase{{FromRound: 1,
		Rule: &Rule{Kind: KindRandom, Probability: 0.3, LookbackMin: 1, LookbackMax: 4}}}}}}
	count := 0
	for r := 1; r <= 50; r++ {
		for s := 1; s <= 5; s++ {
			a, b := w.Requests(r, s, 5, 7), w.Requests(r, s, 5, 7)
			if !reflect.DeepEqual(a, b) {
				t.Fatal("same seed gave different requests")
			}
			count += len(a)
			for _, q := range a {
				if n := len(q.Targets); n < 1 || n > 4 {
					t.Fatalf("lookback %d out of range", n)
				}
			}
		}
	}
	// 250 slots * 0.3 = 75 expected; allow wide statistical slack.
	if count < 45 || count > 105 {
		t.Errorf("random rule fired %d times, expected about 75", count)
	}
}

func TestValidate(t *testing.T) {
	bad := []Workload{
		{Name: "", Rounds: 1},
		{Name: "x", Rounds: 0},
		{Name: "x", Rounds: 1, Groups: []Group{{Name: "rt"}}},
		{Name: "x", Rounds: 1, Groups: []Group{{Name: "a", Phases: []Phase{{FromRound: 1, Rule: &Rule{Kind: KindWindow}}}}}},
		{Name: "x", Rounds: 1, Groups: []Group{{Name: "a", Phases: []Phase{{FromRound: 2}, {FromRound: 2}}}}},
		{Name: "x", Rounds: 1, Groups: []Group{{Name: "a"}}, ChangePoints: []ChangePoint{{Round: 1, Group: "b"}}},
	}
	for i, w := range bad {
		if w.Validate() == nil {
			t.Errorf("case %d: expected validation error", i)
		}
	}
}

func TestShippedWorkloadsLoad(t *testing.T) {
	files, _ := filepath.Glob("../../experiments/workloads/*.yaml")
	if len(files) < 7 {
		t.Fatalf("expected >= 7 workload files, found %d", len(files))
	}
	for _, f := range files {
		if _, err := Load(f); err != nil {
			t.Errorf("%s: %v", f, err)
		}
	}
}
