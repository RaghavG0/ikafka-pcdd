// Package drift implements ADWIN (Bifet & Gavaldà, SDM 2007) and the
// Proactive Consumer-Pattern Drift Detection (PCDD) extension built on it.
package drift

import "math"

// ADWIN is an adaptive-window change detector for a bounded real-valued
// stream. It keeps the window W of recent values and, every Clock updates,
// tests every split W = W0·W1 (both parts at least MinWindow long). When the
// means differ by more than
//
//	eps = sqrt(2·m·v·dd) + (2/3)·dd·m,
//	m   = 1/(n0-MinWindow+1) + 1/(n1-MinWindow+1),
//	v   = variance of W,  dd = ln(2·ln(|W|)/Delta)
//
// the older part is dropped and a change is reported. This is the cut rule
// used by MOA and river. Unlike ADWIN2 we keep the exact window instead of
// an exponential histogram (O(|W|) memory instead of O(log |W|)), which is
// fine for the few thousand per-slot observations PCDD sees and makes the
// detector easy to verify.
type ADWIN struct {
	Delta     float64 // confidence; smaller = fewer false alarms, slower detection
	MinWindow int     // minimum length of each sub-window
	Clock     int     // test every Clock updates
	Grace     int     // no detection before this many values

	w       []float64
	seen    int
	lastOld float64 // mean of the dropped part at the last change
	lastNew float64 // mean of the kept part at the last change
}

// NewADWIN returns a detector with MOA/river-like defaults for the given delta.
func NewADWIN(delta float64) *ADWIN {
	return &ADWIN{Delta: delta, MinWindow: 5, Clock: 1, Grace: 10}
}

// Width is the current window length.
func (a *ADWIN) Width() int { return len(a.w) }

// Mean is the mean of the current window.
func (a *ADWIN) Mean() float64 {
	if len(a.w) == 0 {
		return 0
	}
	s := 0.0
	for _, x := range a.w {
		s += x
	}
	return s / float64(len(a.w))
}

// LastChange returns the means before and after the last detected cut.
func (a *ADWIN) LastChange() (old, recent float64) { return a.lastOld, a.lastNew }

// Reset clears the window.
func (a *ADWIN) Reset() { a.w, a.seen = nil, 0 }

// Update adds a value and reports whether a change was detected.
func (a *ADWIN) Update(x float64) bool {
	a.w = append(a.w, x)
	a.seen++
	if a.seen < a.Grace || a.Clock > 1 && a.seen%a.Clock != 0 {
		return false
	}
	changed := false
	for a.cut() {
		changed = true
	}
	return changed
}

// cut tests all split points (oldest first) and drops the older part at the
// first significant one.
func (a *ADWIN) cut() bool {
	n := len(a.w)
	if n < 2*a.MinWindow {
		return false
	}
	total, sq := 0.0, 0.0
	for _, x := range a.w {
		total += x
		sq += x * x
	}
	mean := total / float64(n)
	v := sq/float64(n) - mean*mean
	if v < 0 {
		v = 0
	}
	dd := math.Log(2 * math.Log(float64(n)) / a.Delta)
	s0 := 0.0
	for i := 1; i < n; i++ {
		s0 += a.w[i-1]
		n0, n1 := i, n-i
		if n0 < a.MinWindow || n1 < a.MinWindow {
			continue
		}
		u0 := s0 / float64(n0)
		u1 := (total - s0) / float64(n1)
		m := 1/float64(n0-a.MinWindow+1) + 1/float64(n1-a.MinWindow+1)
		eps := math.Sqrt(2*m*v*dd) + 2.0/3.0*dd*m
		if math.Abs(u0-u1) > eps {
			a.lastOld, a.lastNew = u0, u1
			a.w = append([]float64(nil), a.w[i:]...)
			return true
		}
	}
	return false
}
