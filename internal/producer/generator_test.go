package producer

import (
	"testing"
	"time"

	"github.com/RaghavG0/ikafka-pcdd/internal/event"
)

func testClock(t *testing.T) event.Clock {
	t.Helper()
	c, err := event.NewClock(time.Unix(1_700_000_000, 0), time.Minute, 5)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestGeneratorDeterministic(t *testing.T) {
	c := testClock(t)
	a, b := NewGenerator(42, "PM2.5", c), NewGenerator(42, "PM2.5", c)
	for i := 0; i < 100; i++ {
		now := c.Start.Add(time.Duration(i) * time.Second)
		ea, eb := a.Next(now), b.Next(now)
		if ea != eb {
			t.Fatalf("event %d differs:\n%+v\n%+v", i, ea, eb)
		}
	}
}

func TestGeneratorSeedAndTypeIndependence(t *testing.T) {
	c := testClock(t)
	now := c.Start
	v1 := NewGenerator(1, "CO", c).Next(now).Value
	v2 := NewGenerator(2, "CO", c).Next(now).Value
	if v1 == v2 {
		t.Error("different seeds produced identical first values")
	}
	// The CO stream must not depend on which other types exist.
	g := NewGenerator(1, "CO", c)
	_ = NewGenerator(1, "NO2", c).Next(now)
	if g.Next(now).Value != v1 {
		t.Error("CO stream changed when another generator was created")
	}
}

func TestGeneratorFields(t *testing.T) {
	c := testClock(t)
	g := NewGenerator(42, "SO2", c)
	var last uint64
	for i := 0; i < 50; i++ {
		now := c.Start.Add(time.Duration(i) * 7 * time.Second)
		e := g.Next(now)
		if err := e.Validate(); err != nil {
			t.Fatalf("invalid event: %v", err)
		}
		if e.Seq != last+1 {
			t.Fatalf("seq %d after %d", e.Seq, last)
		}
		last = e.Seq
		if e.Value < 0 {
			t.Fatalf("negative concentration %v", e.Value)
		}
		r, s := c.RoundSlot(now)
		if e.Round != r || e.Slot != s {
			t.Fatalf("round/slot (%d,%d) want (%d,%d)", e.Round, e.Slot, r, s)
		}
	}
	if g.Seq() != 50 {
		t.Errorf("Seq() = %d", g.Seq())
	}
}

func TestGeneratorUniqueIDs(t *testing.T) {
	c := testClock(t)
	seen := map[string]bool{}
	for _, et := range []string{"CO", "NO2", "O3"} {
		g := NewGenerator(42, et, c)
		for i := 0; i < 200; i++ {
			id := g.Next(c.Start).EventID
			if seen[id] {
				t.Fatalf("duplicate id %s", id)
			}
			seen[id] = true
		}
	}
}
