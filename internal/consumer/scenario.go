package consumer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/RaghavG0/ikafka-pcdd/internal/kafka"
	"github.com/RaghavG0/ikafka-pcdd/internal/workload"
)

// Access kinds.
const (
	KindRealtime = "rt"
	KindRevisit  = "revisit"
	KindMiss     = "miss" // requested but already deleted by retention
)

// Access is the explicit instrumentation record for one event a consumer
// used (or wanted and could not get). Committed offsets are not used.
type Access struct {
	NS         string
	Group      string
	Kind       string
	EventID    string
	EventType  string
	Round      int // production round
	Slot       int // production slot
	ProducedAt int64
	AccessedAt int64 // receive time; request time for misses
	Topic      string
	Partition  int32
	Offset     int64
	Cold       bool  // served from the remote (cold) tier
	RequestID  int64 // 0 for real-time reads
	ReqRound   int   // round/slot in which the request was issued
	ReqSlot    int
}

// RequestLog summarises one revisit request.
type RequestLog struct {
	NS        string
	Group     string
	RequestID int64
	Round     int
	Slot      int
	IssuedAt  int64
	DoneAt    int64
	Requested int
	Hits      int
	Misses    int
	Cold      int
	MaxAgeNs  int64 // oldest requested event's age at request time
	Err       string
}

// Sink receives instrumentation. Implementations must be safe for
// concurrent use.
type Sink interface {
	Access(Access)
	Request(RequestLog)
}

// IndexEntry is what the real-time consumer records about each event: the
// paper's "beginning and ending offset for each minute, plus all offsets for
// each variable".
type IndexEntry struct {
	Topic      string
	Partition  int32
	Offset     int64
	EventID    string
	EventType  string
	ProducedAt int64
	Round      int
	Slot       int
}

// Index maps production slots to the offsets the real-time consumer saw.
type Index struct {
	mu    sync.RWMutex
	cells map[workload.SlotRef][]IndexEntry
}

// NewIndex returns an empty index.
func NewIndex() *Index { return &Index{cells: map[workload.SlotRef][]IndexEntry{}} }

// Add records one event.
func (ix *Index) Add(round, slot int, e IndexEntry) {
	ix.mu.Lock()
	k := workload.SlotRef{Round: round, Slot: slot}
	ix.cells[k] = append(ix.cells[k], e)
	ix.mu.Unlock()
}

// Lookup returns entries for the target slots restricted to keys (nil = all).
func (ix *Index) Lookup(targets []workload.SlotRef, keys []string) []IndexEntry {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	var out []IndexEntry
	for _, t := range targets {
		for _, e := range ix.cells[t] {
			if len(keys) == 0 || slices.Contains(keys, e.EventType) {
				out = append(out, e)
			}
		}
	}
	return out
}

// Len returns the number of indexed events.
func (ix *Index) Len() int {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	n := 0
	for _, v := range ix.cells {
		n += len(v)
	}
	return n
}

// RealTime consumes a namespace's data topics as a consumer group, records
// an rt access per event and fills the offset index.
type RealTime struct {
	NS      string
	Pattern string // regex of the namespace's data topics
	Index   *Index
	Sink    Sink
	Log     *slog.Logger
	seen    atomic.Int64
}

// Seen returns how many records were consumed.
func (r *RealTime) Seen() int64 { return r.seen.Load() }

// Run blocks until ctx is done.
func (r *RealTime) Run(ctx context.Context, newClient func(opts ...kgo.Opt) (*kgo.Client, error)) error {
	cl, err := newClient(
		kgo.ConsumerGroup(r.NS+".rt"),
		kgo.ConsumeRegex(),
		kgo.ConsumeTopics(r.Pattern),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.MetadataMinAge(time.Second),
		kgo.MetadataMaxAge(2*time.Second), // discover class topics quickly
		kgo.FetchMaxWait(100*time.Millisecond),
	)
	if err != nil {
		return err
	}
	defer cl.Close()
	for ctx.Err() == nil {
		recs, errs := Poll(ctx, cl)
		for _, e := range errs {
			if ctx.Err() == nil {
				r.Log.Warn("rt poll error", "ns", r.NS, "err", e)
			}
		}
		for _, rec := range recs {
			ev := rec.Event
			r.Index.Add(ev.Round, ev.Slot, IndexEntry{Topic: rec.Topic, Partition: rec.Partition,
				Offset: rec.Offset, EventID: ev.EventID, EventType: ev.EventType, ProducedAt: ev.ProducedAt,
				Round: ev.Round, Slot: ev.Slot})
			r.Sink.Access(Access{NS: r.NS, Group: "rt", Kind: KindRealtime, EventID: ev.EventID,
				EventType: ev.EventType, Round: ev.Round, Slot: ev.Slot, ProducedAt: ev.ProducedAt,
				AccessedAt: rec.ReceivedAt.UnixNano(), Topic: rec.Topic, Partition: rec.Partition, Offset: rec.Offset})
			r.seen.Add(1)
		}
	}
	return nil
}

// Backtracker executes revisit requests for one namespace by looking up the
// offset index and reading exact offset ranges (historical backtracking).
type Backtracker struct {
	NS        string
	Index     *Index
	Sink      Sink
	Log       *slog.Logger
	NewClient func(opts ...kgo.Opt) (*kgo.Client, error)
	Admin     *kgo.Client // for ListOffsets
	nextID    atomic.Int64
}

type tp struct {
	topic     string
	partition int32
}

// Execute performs one request and returns its summary. Every requested
// event yields exactly one access record: revisit (hit) or miss.
func (b *Backtracker) Execute(ctx context.Context, req workload.Request) RequestLog {
	issued := time.Now()
	id := b.nextID.Add(1)
	entries := b.Index.Lookup(req.Targets, req.Keys)
	log := RequestLog{NS: b.NS, Group: req.Group, RequestID: id, Round: req.Round, Slot: req.Slot,
		IssuedAt: issued.UnixNano(), Requested: len(entries)}
	for _, e := range entries {
		if age := issued.UnixNano() - e.ProducedAt; age > log.MaxAgeNs {
			log.MaxAgeNs = age
		}
	}
	byTP := map[tp][]IndexEntry{}
	for _, e := range entries {
		k := tp{e.Topic, e.Partition}
		byTP[k] = append(byTP[k], e)
	}
	var errs []error
	for k, es := range byTP {
		hits, misses, cold, err := b.readPartition(ctx, req, id, issued, k, es)
		log.Hits += hits
		log.Misses += misses
		log.Cold += cold
		if err != nil {
			errs = append(errs, err)
		}
	}
	log.DoneAt = time.Now().UnixNano()
	if err := errors.Join(errs...); err != nil {
		log.Err = err.Error()
	}
	b.Sink.Request(log)
	return log
}

func (b *Backtracker) readPartition(ctx context.Context, req workload.Request, id int64, issued time.Time,
	k tp, es []IndexEntry) (hits, misses, cold int, err error) {
	sort.Slice(es, func(i, j int) bool { return es[i].Offset < es[j].Offset })
	emit := func(e IndexEntry, kind string, at int64, isCold bool) {
		b.Sink.Access(Access{NS: b.NS, Group: req.Group, Kind: kind, EventID: e.EventID, EventType: e.EventType,
			ProducedAt: e.ProducedAt, AccessedAt: at, Topic: e.Topic, Partition: e.Partition, Offset: e.Offset,
			Cold: isCold, RequestID: id, ReqRound: req.Round, ReqSlot: req.Slot,
			Round: e.Round, Slot: e.Slot})
	}
	missAll := func(list []IndexEntry) {
		for _, e := range list {
			emit(e, KindMiss, issued.UnixNano(), false)
		}
		misses += len(list)
	}

	var got map[int64]Record
	var offs kafka.PartitionOffsets
	for attempt := 0; attempt < 2; attempt++ {
		offs, err = kafka.Offsets(ctx, b.Admin, k.topic, k.partition)
		if err != nil {
			missAll(es)
			return hits, misses, cold, fmt.Errorf("offsets %s/%d: %w", k.topic, k.partition, err)
		}
		from := max(es[0].Offset, offs.LogStart)
		to := es[len(es)-1].Offset + 1
		if from >= to {
			got = map[int64]Record{}
			err = nil
			break
		}
		var recs []Record
		recs, _, err = ReadRange(ctx, b.NewClient, k.topic, k.partition, from, to)
		if errors.Is(err, ErrOffsetGone) {
			continue // retention advanced while we read; refresh and retry
		}
		got = make(map[int64]Record, len(recs))
		for _, r := range recs {
			got[r.Offset] = r
		}
		break
	}
	if got == nil {
		got = map[int64]Record{}
	}
	for _, e := range es {
		r, ok := got[e.Offset]
		if !ok || r.Event.EventID != e.EventID {
			emit(e, KindMiss, issued.UnixNano(), false)
			misses++
			continue
		}
		isCold := e.Offset < offs.LocalLogStart
		if isCold {
			cold++
		}
		emit(e, KindRevisit, r.ReceivedAt.UnixNano(), isCold)
		hits++
	}
	if err != nil && !errors.Is(err, ErrOffsetGone) {
		return hits, misses, cold, err
	}
	return hits, misses, cold, nil
}
