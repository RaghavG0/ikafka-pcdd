// Package producer generates simulated air-quality events and writes them
// to Kafka.
package producer

import (
	"fmt"
	"math"
	"math/rand/v2"
	"time"

	"github.com/RaghavG0/ikafka-pcdd/internal/event"
)

// baseline holds a plausible mean and noise scale per variable (units as
// commonly reported: CO in mg/m3, the rest in ug/m3). Values only need to be
// realistic-looking; retention does not depend on them.
var baseline = map[string]struct{ mean, scale float64 }{
	"CO":    {0.8, 0.05},
	"NO2":   {35, 2},
	"O3":    {60, 3},
	"PM10":  {45, 3},
	"PM2.5": {25, 2},
	"SO2":   {8, 0.6},
	"VOC":   {150, 8},
}

// Generator produces a deterministic event stream for one sensor: the same
// seed, sensor and sequence of timestamps always yield the same events.
type Generator struct {
	sensorID  string
	eventType string
	rng       *rand.Rand
	seq       uint64
	level     float64
	mean      float64
	scale     float64
	clock     event.Clock
}

// NewGenerator creates a generator for one sensor. The RNG stream is derived
// from (seed, eventType) so adding a variable does not change the others.
func NewGenerator(seed int64, eventType string, clock event.Clock) *Generator {
	b, ok := baseline[eventType]
	if !ok {
		b = struct{ mean, scale float64 }{50, 2}
	}
	h := fnv64(eventType)
	return &Generator{
		sensorID:  "sensor-" + eventType,
		eventType: eventType,
		rng:       rand.New(rand.NewPCG(uint64(seed), h)),
		level:     b.mean,
		mean:      b.mean,
		scale:     b.scale,
		clock:     clock,
	}
}

// Next returns the next event stamped with time now.
func (g *Generator) Next(now time.Time) event.Event {
	g.seq++
	// Mean-reverting random walk plus a slow sinusoid, clamped at zero.
	g.level += 0.1*(g.mean-g.level) + g.rng.NormFloat64()*g.scale
	daily := 0.1 * g.mean * math.Sin(2*math.Pi*float64(now.Unix()%86400)/86400)
	v := math.Max(0, g.level+daily)
	round, slot := g.clock.RoundSlot(now)
	if round < 1 { // before the experiment start: treat as first slot
		round, slot = 1, 1
	}
	return event.Event{
		EventID:    fmt.Sprintf("%s-%d-%d", g.eventType, g.clock.Start.UnixNano(), g.seq),
		SensorID:   g.sensorID,
		EventType:  g.eventType,
		Value:      math.Round(v*1000) / 1000,
		ProducedAt: now.UnixNano(),
		Seq:        g.seq,
		Round:      round,
		Slot:       slot,
	}
}

// Seq returns the number of events generated so far.
func (g *Generator) Seq() uint64 { return g.seq }

func fnv64(s string) uint64 {
	const offset, prime = 14695981039346656037, 1099511628211
	h := uint64(offset)
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= prime
	}
	return h
}
