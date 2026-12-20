package consumer

import (
	"encoding/csv"
	"fmt"
	"io"
	"strconv"
	"sync"
)

// CSVSink writes request summaries (and, optionally, per-event access
// records) as CSV. Per-event logging is large (one row per event read), so
// it is off unless accesses is non-nil.
type CSVSink struct {
	mu       sync.Mutex
	requests *csv.Writer
	accesses *csv.Writer
}

// RequestHeader is the column list of requests.csv.
var RequestHeader = []string{"ns", "group", "request_id", "round", "slot", "issued_at_ns", "done_at_ns",
	"requested", "hits", "misses", "cold", "max_age_s", "latency_ms", "err"}

// AccessHeader is the column list of accesses.csv.
var AccessHeader = []string{"ns", "group", "kind", "event_id", "event_type", "round", "slot",
	"produced_at_ns", "accessed_at_ns", "topic", "partition", "offset", "cold", "request_id", "req_round", "req_slot"}

// NewCSVSink writes headers immediately. accesses may be nil.
func NewCSVSink(requests, accesses io.Writer) (*CSVSink, error) {
	s := &CSVSink{requests: csv.NewWriter(requests)}
	if err := s.requests.Write(RequestHeader); err != nil {
		return nil, err
	}
	if accesses != nil {
		s.accesses = csv.NewWriter(accesses)
		if err := s.accesses.Write(AccessHeader); err != nil {
			return nil, err
		}
	}
	return s, nil
}

func itoa(n int64) string { return strconv.FormatInt(n, 10) }

// Request implements Sink.
func (s *CSVSink) Request(r RequestLog) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_ = s.requests.Write([]string{r.NS, r.Group, itoa(r.RequestID), itoa(int64(r.Round)), itoa(int64(r.Slot)),
		itoa(r.IssuedAt), itoa(r.DoneAt), itoa(int64(r.Requested)), itoa(int64(r.Hits)), itoa(int64(r.Misses)),
		itoa(int64(r.Cold)), fmt.Sprintf("%.3f", float64(r.MaxAgeNs)/1e9),
		fmt.Sprintf("%.3f", float64(r.DoneAt-r.IssuedAt)/1e6), r.Err})
}

// Access implements Sink.
func (s *CSVSink) Access(a Access) {
	if s.accesses == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	cold := "0"
	if a.Cold {
		cold = "1"
	}
	_ = s.accesses.Write([]string{a.NS, a.Group, a.Kind, a.EventID, a.EventType, itoa(int64(a.Round)),
		itoa(int64(a.Slot)), itoa(a.ProducedAt), itoa(a.AccessedAt), a.Topic, itoa(int64(a.Partition)),
		itoa(a.Offset), cold, itoa(a.RequestID), itoa(int64(a.ReqRound)), itoa(int64(a.ReqSlot))})
}

// Flush writes buffered rows.
func (s *CSVSink) Flush() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests.Flush()
	if s.accesses != nil {
		s.accesses.Flush()
		if err := s.accesses.Error(); err != nil {
			return err
		}
	}
	return s.requests.Error()
}

// MultiSink fans instrumentation out to several sinks.
type MultiSink []Sink

// Access implements Sink.
func (m MultiSink) Access(a Access) {
	for _, s := range m {
		s.Access(a)
	}
}

// Request implements Sink.
func (m MultiSink) Request(r RequestLog) {
	for _, s := range m {
		s.Request(r)
	}
}
