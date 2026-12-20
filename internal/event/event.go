// Package event defines the air-quality event carried through Kafka and the
// experiment clock that assigns each event to a round and a slot.
package event

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// Event is one sensor measurement. Field names are stable: the monitor and
// the Python pipeline read them.
type Event struct {
	EventID    string  `json:"event_id"`
	SensorID   string  `json:"sensor_id"`
	EventType  string  `json:"event_type"`
	Value      float64 `json:"value"`
	ProducedAt int64   `json:"produced_at_ns"` // producer wall clock, Unix ns
	Seq        uint64  `json:"seq"`            // per-sensor sequence number, from 1
	Round      int     `json:"round"`          // 1-based
	Slot       int     `json:"slot"`           // 1-based slot within the round
}

// Validate checks required fields.
func (e Event) Validate() error {
	var errs []error
	if e.EventID == "" {
		errs = append(errs, errors.New("event_id is empty"))
	}
	if e.SensorID == "" {
		errs = append(errs, errors.New("sensor_id is empty"))
	}
	if e.EventType == "" {
		errs = append(errs, errors.New("event_type is empty"))
	}
	if e.ProducedAt <= 0 {
		errs = append(errs, errors.New("produced_at_ns must be > 0"))
	}
	if e.Seq == 0 {
		errs = append(errs, errors.New("seq must be >= 1"))
	}
	if e.Round < 1 || e.Slot < 1 {
		errs = append(errs, errors.New("round and slot must be >= 1"))
	}
	return errors.Join(errs...)
}

// Encode serialises the event as JSON.
func (e Event) Encode() ([]byte, error) { return json.Marshal(e) }

// Decode parses and validates an event.
func Decode(b []byte) (Event, error) {
	var e Event
	if err := json.Unmarshal(b, &e); err != nil {
		return Event{}, fmt.Errorf("decode event: %w", err)
	}
	if err := e.Validate(); err != nil {
		return Event{}, fmt.Errorf("invalid event: %w", err)
	}
	return e, nil
}

// Clock maps wall-clock time to (round, slot) relative to an experiment start.
type Clock struct {
	Start         time.Time
	Slot          time.Duration
	SlotsPerRound int
}

// NewClock validates its arguments.
func NewClock(start time.Time, slot time.Duration, slotsPerRound int) (Clock, error) {
	if slot <= 0 {
		return Clock{}, errors.New("slot duration must be > 0")
	}
	if slotsPerRound < 1 {
		return Clock{}, errors.New("slots per round must be >= 1")
	}
	return Clock{Start: start, Slot: slot, SlotsPerRound: slotsPerRound}, nil
}

// SlotIndex is the 0-based global slot number of t (negative before Start).
func (c Clock) SlotIndex(t time.Time) int64 {
	d := t.Sub(c.Start)
	idx := int64(d / c.Slot)
	if d < 0 && d%c.Slot != 0 {
		idx-- // floor for times before Start
	}
	return idx
}

// RoundSlot returns the 1-based round and slot of t. Times before Start
// belong to round 0.
func (c Clock) RoundSlot(t time.Time) (round, slot int) {
	idx := c.SlotIndex(t)
	if idx < 0 {
		return 0, 0
	}
	k := int64(c.SlotsPerRound)
	return int(idx/k) + 1, int(idx%k) + 1
}

// SlotStart returns the start time of the given 1-based round and slot.
func (c Clock) SlotStart(round, slot int) time.Time {
	idx := int64(round-1)*int64(c.SlotsPerRound) + int64(slot-1)
	return c.Start.Add(time.Duration(idx) * c.Slot)
}
