package drift

import (
	"testing"

	"github.com/RaghavG0/ikafka-pcdd/internal/retention"
)

// fakeSource generates per-slot request counts/lookbacks from a function of
// the global slot index.
type fakeSource struct {
	groups []string
	fn     func(group string, slot int64) (count, age float64)
}

func (f *fakeSource) Groups() []string { return f.groups }
func (f *fakeSource) SlotSeries(g string, from, to int64) (c, a []float64) {
	for s := from; s < to; s++ {
		x, y := f.fn(g, s)
		c, a = append(c, x), append(a, y)
	}
	return c, a
}

const K = 5

func params(novelty bool) Params {
	return Params{SlotsPerRound: K, SlotSeconds: 5, HorizonSeconds: 100, Delta: 0.002, MinEffect: 0.1,
		GraceRounds: 2, Novelty: novelty, NoveltyTol: 0.5, CooldownRounds: 1}
}

func period(sec float64) *retention.Period {
	return &retention.Period{Periodic: true, PeriodFFTS: &sec}
}

// "certain-part": one request at slot 3 of each round reading the previous
// slot (lookback ~5 s); after changeRound: every 3rd round, lookback 75 s.
func certainPart(changeRound int) func(string, int64) (float64, float64) {
	return func(_ string, s int64) (float64, float64) {
		round, slot := int(s/K)+1, int(s%K)+1
		if slot != 3 {
			return 0, 0
		}
		if changeRound > 0 && round >= changeRound {
			if (round-1)%3 == 0 {
				return 1, 75
			}
			return 0, 0
		}
		return 1, 5.5
	}
}

func run(d *PCDD, from, to int) (alarmRound int) {
	for r := from; r <= to; r++ {
		for s := 1; s <= K; s++ {
			if !d.OnSlot(r, s) {
				return r
			}
		}
	}
	return -1
}

func reference(d *PCDD, groups ...string) {
	p := &retention.Predictions{CurrentRound: 11, Groups: map[string]retention.GroupPred{}}
	for _, g := range groups {
		p.Groups[g] = retention.GroupPred{Status: "ok", Period: period(25)}
	}
	d.Reference(p, [2]int{3, 8})
}

func TestStableNoAlarm(t *testing.T) {
	src := &fakeSource{groups: []string{"part"}, fn: certainPart(0)}
	for _, nov := range []bool{false, true} {
		d := New(params(nov), src)
		reference(d, "part")
		if r := run(d, 11, 80); r != -1 {
			t.Fatalf("novelty=%v: false alarm in round %d: %+v", nov, r, d.Alarms())
		}
	}
}

func TestSuddenChangeDetected(t *testing.T) {
	src := &fakeSource{groups: []string{"part"}, fn: certainPart(16)}
	d := New(params(true), src)
	reference(d, "part")
	// The first changed request is at round 16 slot 3; it is fed at slot 4.
	if r := run(d, 11, 40); r != 16 {
		t.Fatalf("novelty detection in round %d, want 16 (%+v)", r, d.Alarms())
	}
	if a := d.Alarms()[0]; a.Signal != "novelty_lookback" {
		t.Fatalf("signal %s", a.Signal)
	}
	if since, open := d.RetrainSince(); !open || since != 16 {
		t.Fatalf("RetrainSince = %d,%v", since, open)
	}
	if d.OnSlot(17, 1) {
		t.Fatal("must stay in fallback until revalidated")
	}
	d.Resolve(25)
	if d.State() != StateAdaptive {
		t.Fatal("not adaptive after resolve")
	}
}

// "regular": a request every slot reading the previous slot; after the change
// it reads 40 s back every slot (a dense shift ADWIN can see).
func regular(changeRound int) func(string, int64) (float64, float64) {
	return func(_ string, s int64) (float64, float64) {
		if changeRound > 0 && int(s/K)+1 >= changeRound {
			return 1, 40
		}
		return 1, 5.5
	}
}

func TestADWINOnlyDetectsDenseChange(t *testing.T) {
	src := &fakeSource{groups: []string{"regular"}, fn: regular(16)}
	d := New(params(false), src)
	reference(d, "regular")
	r := run(d, 11, 60)
	if r < 16 || r > 28 { // measured: 10 rounds (50 per-slot samples) at delta=0.002
		t.Fatalf("ADWIN-only detection in round %d (%+v)", r, d.Alarms())
	}
	if d.Alarms()[0].Signal != "adwin_lookback" {
		t.Fatalf("signal %+v", d.Alarms())
	}
	t.Logf("ADWIN-only detection delay: %d rounds", r-16)
}

// A sparse change (one request every third round) is too weak for ADWIN at
// delta=0.002 within 40 rounds; only the novelty check catches it. This is
// a documented limitation, asserted so it is not silently "fixed".
func TestADWINOnlyMissesSparseChange(t *testing.T) {
	src := &fakeSource{groups: []string{"part"}, fn: certainPart(16)}
	d := New(params(false), src)
	reference(d, "part")
	if r := run(d, 11, 40); r != -1 && r < 20 {
		t.Fatalf("unexpectedly early ADWIN detection in round %d", r)
	}
}

func TestUnseenGroup(t *testing.T) {
	src := &fakeSource{groups: []string{"part"}, fn: certainPart(0)}
	d := New(params(false), src)
	reference(d, "part")
	if run(d, 11, 15) != -1 {
		t.Fatal("unexpected alarm")
	}
	src.groups = append(src.groups, "newcomer")
	if r := run(d, 16, 20); r != 16 {
		t.Fatalf("unseen group not flagged immediately: %d", r)
	}
	if d.Alarms()[0].Signal != "unseen_group" {
		t.Fatalf("signal %+v", d.Alarms())
	}
}

func TestNoModelAllows(t *testing.T) {
	d := New(params(true), &fakeSource{fn: certainPart(0)})
	if !d.OnSlot(1, 1) {
		t.Fatal("without a model PCDD must not block (controller is on default anyway)")
	}
}
