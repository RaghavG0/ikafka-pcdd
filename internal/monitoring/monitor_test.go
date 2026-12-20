package monitoring

import (
	"bytes"
	"encoding/csv"
	"math"
	"testing"
	"time"

	"github.com/RaghavG0/ikafka-pcdd/internal/consumer"
)

var t0 = time.Unix(1_700_000_000, 0)

func ns(sec float64) int64 { return t0.Add(time.Duration(sec * float64(time.Second))).UnixNano() }

// fixture: two events in round 1; e1 (slot 1, CO) revisited by "full" at
// 9 s and 14 s, missed by "regular" at 12 s; e2 (slot 2, PM2.5) only read in
// real time. Slots are 5 s, 5 per round.
func fixture() *Monitor {
	m := New("ns", t0, 5*time.Second, 5)
	m.Access(consumer.Access{Kind: consumer.KindRealtime, Group: "rt", EventID: "e1", EventType: "CO",
		Round: 1, Slot: 1, ProducedAt: ns(1), AccessedAt: ns(1.01)})
	m.Access(consumer.Access{Kind: consumer.KindRealtime, Group: "rt", EventID: "e2", EventType: "PM2.5",
		Round: 1, Slot: 2, ProducedAt: ns(6), AccessedAt: ns(6.02)})
	m.Access(consumer.Access{Kind: consumer.KindRevisit, Group: "full", EventID: "e1", EventType: "CO",
		Round: 1, Slot: 1, ProducedAt: ns(1), AccessedAt: ns(9), ReqRound: 1, ReqSlot: 2})
	m.Access(consumer.Access{Kind: consumer.KindRevisit, Group: "full", EventID: "e1", EventType: "CO",
		Round: 1, Slot: 1, ProducedAt: ns(1), AccessedAt: ns(14), ReqRound: 1, ReqSlot: 3})
	m.Access(consumer.Access{Kind: consumer.KindMiss, Group: "regular", EventID: "e1", EventType: "CO",
		Round: 1, Slot: 1, ProducedAt: ns(1), AccessedAt: ns(12), ReqRound: 1, ReqSlot: 3})
	m.Request(consumer.RequestLog{Group: "full", IssuedAt: ns(9), MaxAgeNs: int64(8 * time.Second)})
	m.Request(consumer.RequestLog{Group: "full", IssuedAt: ns(14), MaxAgeNs: int64(13 * time.Second)})
	m.Request(consumer.RequestLog{Group: "regular", IssuedAt: ns(12), MaxAgeNs: int64(11 * time.Second), Misses: 1})
	return m
}

func find(rows []Label, g, id string) Label {
	for _, r := range rows {
		if r.Group == g && r.EventID == id {
			return r
		}
	}
	return Label{}
}

func TestLabelsDefinition(t *testing.T) {
	m := fixture()
	rows := m.Labels(t0.Add(time.Hour), time.Minute, nil)
	if len(rows) != 4 { // 2 events x 2 groups
		t.Fatalf("got %d rows", len(rows))
	}
	cases := []struct {
		g, id   string
		label   float64
		rev, ms bool
	}{
		{"full", "e1", 13, true, false},   // last revisit 14 s - produced 1 s
		{"regular", "e1", 11, true, true}, // a miss is still a relevant access
		{"full", "e2", 0, false, false},   // never revisited: no retention needed
		{"regular", "e2", 0, false, false},
	}
	for _, c := range cases {
		r := find(rows, c.g, c.id)
		if math.Abs(r.LabelS-c.label) > 1e-6 || r.Revisited != c.rev || r.Missed != c.ms {
			t.Errorf("%s/%s: got %+v want label %v rev %v missed %v", c.g, c.id, r, c.label, c.rev, c.ms)
		}
	}
}

func TestLabelsCensoring(t *testing.T) {
	m := fixture()
	// At t0+30s with a 26 s horizon only e1 (produced at 1 s) is final.
	rows := m.Labels(t0.Add(30*time.Second), 26*time.Second, []string{"full"})
	if len(rows) != 1 || rows[0].EventID != "e1" {
		t.Fatalf("censoring: %+v", rows)
	}
	if rows := m.Labels(t0.Add(10*time.Second), time.Minute, nil); len(rows) != 0 {
		t.Fatalf("nothing should be final yet, got %d", len(rows))
	}
}

func TestEventsWithoutRealtimeReadAreSkipped(t *testing.T) {
	m := New("ns", t0, 5*time.Second, 5)
	m.Access(consumer.Access{Kind: consumer.KindRevisit, Group: "g", EventID: "x", ProducedAt: ns(1), AccessedAt: ns(2)})
	if rows := m.Labels(t0.Add(time.Hour), 0, nil); len(rows) != 0 {
		t.Fatalf("event never seen in real time must not be labelled: %+v", rows)
	}
}

func TestSlotSeries(t *testing.T) {
	m := fixture()
	counts, ages := m.SlotSeries("full", 0, 4)
	// Requests at 9 s (slot 1) and 14 s (slot 2).
	if counts[0] != 0 || counts[1] != 1 || counts[2] != 1 || counts[3] != 0 {
		t.Fatalf("counts %v", counts)
	}
	if ages[1] != 8 || ages[2] != 13 {
		t.Fatalf("ages %v", ages)
	}
	if g := m.Groups(); len(g) != 2 || g[0] != "full" || g[1] != "regular" {
		t.Fatalf("groups %v", g)
	}
}

func TestRevisitAges(t *testing.T) {
	m := fixture()
	ages := m.RevisitAges(1, 1)[CellKey{Slot: 1, Type: "CO"}]
	if len(ages) != 3 {
		t.Fatalf("ages %v", ages)
	}
	if len(m.RevisitAges(2, 5)) != 0 {
		t.Fatal("round filter ignored")
	}
}

func TestWriteLabelsCSV(t *testing.T) {
	m := fixture()
	var buf bytes.Buffer
	if err := WriteLabels(&buf, m.Labels(t0.Add(time.Hour), 0, nil)); err != nil {
		t.Fatal(err)
	}
	rows, err := csv.NewReader(&buf).ReadAll()
	if err != nil || len(rows) != 5 || len(rows[0]) != len(LabelHeader) {
		t.Fatalf("csv rows=%d err=%v", len(rows), err)
	}
	var req bytes.Buffer
	if err := m.WriteRequests(&req); err != nil {
		t.Fatal(err)
	}
	r2, _ := csv.NewReader(&req).ReadAll()
	if len(r2) != 4 {
		t.Fatalf("requests csv rows %d", len(r2))
	}
}
