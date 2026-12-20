package event

import (
	"testing"
	"time"
)

func sample() Event {
	return Event{EventID: "CO-1-1", SensorID: "sensor-CO", EventType: "CO", Value: 0.81,
		ProducedAt: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano(), Seq: 1, Round: 1, Slot: 1}
}

func TestEncodeDecodeRoundTrip(t *testing.T) {
	e := sample()
	b, err := e.Encode()
	if err != nil {
		t.Fatal(err)
	}
	got, err := Decode(b)
	if err != nil {
		t.Fatal(err)
	}
	if got != e {
		t.Fatalf("round trip mismatch:\n got %+v\nwant %+v", got, e)
	}
}

func TestDecodeRejectsInvalid(t *testing.T) {
	for name, in := range map[string]string{
		"not json":   "{",
		"missing id": `{"sensor_id":"s","event_type":"CO","produced_at_ns":1,"seq":1,"round":1,"slot":1}`,
		"zero seq":   `{"event_id":"x","sensor_id":"s","event_type":"CO","produced_at_ns":1,"seq":0,"round":1,"slot":1}`,
		"zero round": `{"event_id":"x","sensor_id":"s","event_type":"CO","produced_at_ns":1,"seq":1,"round":0,"slot":1}`,
	} {
		if _, err := Decode([]byte(in)); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}
}

func TestClockRoundSlot(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	c, err := NewClock(start, time.Minute, 5)
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		offset      time.Duration
		round, slot int
	}{
		{0, 1, 1},
		{59*time.Second + 999*time.Millisecond, 1, 1},
		{time.Minute, 1, 2},
		{4*time.Minute + 30*time.Second, 1, 5},
		{5 * time.Minute, 2, 1},
		{12 * time.Minute, 3, 3},
		{-time.Second, 0, 0},
	}
	for _, tc := range cases {
		r, s := c.RoundSlot(start.Add(tc.offset))
		if r != tc.round || s != tc.slot {
			t.Errorf("offset %v: got (%d,%d) want (%d,%d)", tc.offset, r, s, tc.round, tc.slot)
		}
	}
	if got := c.SlotIndex(start.Add(-time.Second)); got != -1 {
		t.Errorf("SlotIndex before start = %d, want -1", got)
	}
}

func TestClockSlotStartInverse(t *testing.T) {
	start := time.Unix(1_700_000_000, 0)
	c, _ := NewClock(start, 15*time.Second, 5)
	for round := 1; round <= 4; round++ {
		for slot := 1; slot <= 5; slot++ {
			r, s := c.RoundSlot(c.SlotStart(round, slot))
			if r != round || s != slot {
				t.Fatalf("SlotStart(%d,%d) maps back to (%d,%d)", round, slot, r, s)
			}
		}
	}
}

func TestNewClockValidates(t *testing.T) {
	if _, err := NewClock(time.Now(), 0, 5); err == nil {
		t.Error("zero slot accepted")
	}
	if _, err := NewClock(time.Now(), time.Second, 0); err == nil {
		t.Error("zero slots per round accepted")
	}
}
