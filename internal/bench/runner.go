package bench

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/RaghavG0/ikafka-pcdd/internal/config"
	"github.com/RaghavG0/ikafka-pcdd/internal/consumer"
	"github.com/RaghavG0/ikafka-pcdd/internal/event"
	"github.com/RaghavG0/ikafka-pcdd/internal/kafka"
	"github.com/RaghavG0/ikafka-pcdd/internal/monitoring"
	"github.com/RaghavG0/ikafka-pcdd/internal/producer"
	"github.com/RaghavG0/ikafka-pcdd/internal/workload"
)

// Policy decides where a namespace's events go and reacts to the clock.
type Policy interface {
	// Route returns the topic for an event.
	Route(ev event.Event) string
	// OnSlot is called at the start of every slot, concurrently for all
	// namespaces; the slot's requests are issued without waiting for it.
	OnSlot(ctx context.Context, round, slot int)
	// Status returns a JSON-serialisable snapshot.
	Status() any
}

// Namespace is one configuration under test.
type Namespace struct {
	Spec   NamespaceSpec
	Prefix string // topic prefix: <run>.<ns>
	Policy Policy
	Index  *consumer.Index
	RT     *consumer.RealTime
	BT     *consumer.Backtracker
	Sinks  consumer.MultiSink
	Mon    *monitoring.Monitor

	mu       sync.Mutex
	reqs     []consumer.RequestLog
	produced int64
}

// Request implements consumer.Sink to keep request summaries in memory.
func (n *Namespace) Request(r consumer.RequestLog) {
	n.mu.Lock()
	n.reqs = append(n.reqs, r)
	n.mu.Unlock()
}

// Access implements consumer.Sink (no-op; monitors keep their own state).
func (n *Namespace) Access(consumer.Access) {}

// Env bundles what policies need from the runner.
type Env struct {
	Cfg      Config
	Workload workload.Workload
	Kafka    config.KafkaConfig
	Client   *kgo.Client
	Admin    *kadm.Client
	Clock    event.Clock
	RunDir   string
	RunID    string
	Seed     int64
	Log      *slog.Logger
}

// PolicyFactory builds a namespace policy. Static namespaces are built in;
// adaptive ones are registered by later milestones.
type PolicyFactory func(ctx context.Context, env *Env, ns *Namespace) (Policy, error)

// AdaptiveFactory is set by the policy package wiring (see cmd/ikafka).
var AdaptiveFactory PolicyFactory

// Result is the per-namespace summary written to summary.json.
type Result struct {
	Namespace        string  `json:"namespace"`
	Produced         int64   `json:"produced"`
	RealtimeRead     int64   `json:"realtime_read"`
	Requests         int     `json:"requests"`
	Requested        int     `json:"requested_events"`
	Hits             int     `json:"hits"`
	Misses           int     `json:"misses"`
	ColdHits         int     `json:"cold_hits"`
	RetrievalSuccess float64 `json:"retrieval_success"`
	LatencyP50Ms     float64 `json:"latency_p50_ms"`
	LatencyP95Ms     float64 `json:"latency_p95_ms"`
	Status           any     `json:"status,omitempty"`
}

// Run executes one experiment and writes results under outDir/<runID>.
func Run(ctx context.Context, cfg Config, wl workload.Workload, kcfg config.KafkaConfig, seed int64,
	outDir string, log *slog.Logger) (string, []Result, error) {
	runID := fmt.Sprintf("r%d-%s-s%d", time.Now().Unix(), strings.ReplaceAll(wl.Name, "_", "-"), seed)
	runDir := filepath.Join(outDir, runID)
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		return "", nil, err
	}
	if err := writeJSON(filepath.Join(runDir, "config.json"), map[string]any{
		"config": cfg, "workload": wl, "seed": seed, "run_id": runID}); err != nil {
		return "", nil, err
	}

	cl, err := kafka.NewClient(kcfg, kgo.ProducerLinger(5*time.Millisecond))
	if err != nil {
		return "", nil, err
	}
	defer cl.Close()
	if err := kafka.WaitReady(ctx, cl, 30*time.Second, log); err != nil {
		return "", nil, err
	}
	adm := kadm.NewClient(cl)
	newClient := func(opts ...kgo.Opt) (*kgo.Client, error) { return kafka.NewClient(kcfg, opts...) }

	// The clock starts a few seconds ahead so topics and consumers are ready.
	start := time.Now().Truncate(time.Second).Add(5 * time.Second)
	clock, err := event.NewClock(start, cfg.Slot(), cfg.SlotsPerRound)
	if err != nil {
		return "", nil, err
	}
	env := &Env{Cfg: cfg, Workload: wl, Kafka: kcfg, Client: cl, Admin: adm, Clock: clock,
		RunDir: runDir, RunID: runID, Seed: seed, Log: log}
	if err := writeJSON(filepath.Join(runDir, "clock.json"), map[string]any{
		"start_ns": start.UnixNano(), "slot_seconds": cfg.SlotSeconds, "slots_per_round": cfg.SlotsPerRound}); err != nil {
		return "", nil, err
	}

	reqFile, err := os.Create(filepath.Join(runDir, "requests.csv"))
	if err != nil {
		return "", nil, err
	}
	defer reqFile.Close()
	var accFile *os.File
	if cfg.AccessLog {
		if accFile, err = os.Create(filepath.Join(runDir, "accesses.csv")); err != nil {
			return "", nil, err
		}
		defer accFile.Close()
	}
	var csvSink *consumer.CSVSink
	if accFile != nil {
		csvSink, err = consumer.NewCSVSink(reqFile, accFile)
	} else {
		csvSink, err = consumer.NewCSVSink(reqFile, nil)
	}
	if err != nil {
		return "", nil, err
	}

	// Build namespaces.
	var nss []*Namespace
	for _, spec := range cfg.Namespaces {
		ns := &Namespace{Spec: spec, Prefix: runID + "." + spec.Name, Index: consumer.NewIndex(),
			Mon: monitoring.New(spec.Name, start, cfg.Slot(), cfg.SlotsPerRound)}
		ns.Sinks = consumer.MultiSink{csvSink, ns, ns.Mon}
		var p Policy
		switch spec.Kind {
		case KindStatic:
			p, err = newStaticPolicy(ctx, env, ns)
		case KindAdaptive:
			if AdaptiveFactory == nil {
				err = fmt.Errorf("namespace %s: adaptive policies are not available in this build", spec.Name)
			} else {
				p, err = AdaptiveFactory(ctx, env, ns)
			}
		}
		if err != nil {
			return "", nil, err
		}
		ns.Policy = p
		ns.RT = &consumer.RealTime{NS: spec.Name, Pattern: "^" + regexp.QuoteMeta(ns.Prefix+".events.") + ".*",
			Index: ns.Index, Sink: ns.Sinks, Log: log}
		ns.BT = &consumer.Backtracker{NS: spec.Name, Index: ns.Index, Sink: ns.Sinks, Log: log,
			NewClient: newClient, Admin: cl}
		nss = append(nss, ns)
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var bg sync.WaitGroup
	for _, ns := range nss {
		bg.Add(1)
		go func() {
			defer bg.Done()
			if err := ns.RT.Run(runCtx, newClient); err != nil {
				log.Error("real-time consumer failed", "ns", ns.Spec.Name, "err", err)
			}
		}()
	}
	sampler := newStorageSampler(adm, nss, filepath.Join(runDir, "storage.csv"), log)
	bg.Add(1)
	go func() { defer bg.Done(); sampler.run(runCtx, cfg.Slot()/4) }()
	status := startStatusServer(cfg.StatusAddr, nss, log)
	defer status.close()

	// Producer: identical events fanned out to every namespace.
	prodCtx, stopProd := context.WithCancel(runCtx)
	defer stopProd()
	var prodWG sync.WaitGroup
	prodWG.Add(1)
	go func() {
		defer prodWG.Done()
		waitUntil(prodCtx, start)
		_, perr := producer.Run(prodCtx, cl, producer.Options{
			EventTypes: config.Default().Producer.EventTypes, RatePerSecond: cfg.RatePerSecond,
			Seed: seed, Clock: clock,
			Router: func(ev event.Event) []string {
				out := make([]string, len(nss))
				for i, ns := range nss {
					out[i] = ns.Policy.Route(ev)
				}
				return out
			},
			OnProduced: func(p producer.Produced) {
				for _, ns := range nss {
					if strings.HasPrefix(p.Topic, ns.Prefix+".") {
						ns.mu.Lock()
						ns.produced++
						ns.mu.Unlock()
						return
					}
				}
			},
		}, log)
		if perr != nil && prodCtx.Err() == nil {
			log.Error("producer stopped", "err", perr)
		}
	}()

	// Slot scheduler: policies first, then the workload's revisit requests.
	offset := time.Duration(cfg.RequestOffsetFraction * float64(cfg.Slot()))
	var reqWG sync.WaitGroup
	// Policies run concurrently and must not delay the workload: requests are
	// issued at slot start + offset whether or not a controller has finished
	// (a slow training snapshot would otherwise make every namespace's
	// requests late). A policy's next slot waits for its previous one.
	var polWG sync.WaitGroup
	log.Info("run started", "run_id", runID, "rounds", wl.Rounds, "namespaces", len(nss), "start", start)
	for r := 1; r <= wl.Rounds && ctx.Err() == nil; r++ {
		for s := 1; s <= cfg.SlotsPerRound && ctx.Err() == nil; s++ {
			slotStart := clock.SlotStart(r, s)
			waitUntil(ctx, slotStart)
			polWG.Wait()
			for _, ns := range nss {
				polWG.Add(1)
				go func() { defer polWG.Done(); ns.Policy.OnSlot(ctx, r, s) }()
			}
			waitUntil(ctx, slotStart.Add(offset))
			reqs := wl.Requests(r, s, cfg.SlotsPerRound, seed)
			for _, req := range reqs {
				for _, ns := range nss {
					reqWG.Add(1)
					go func() { defer reqWG.Done(); ns.BT.Execute(runCtx, req) }()
				}
			}
			if s == 1 {
				log.Info("round", "round", r, "requests_per_ns", len(reqs))
			}
		}
	}
	waitUntil(ctx, clock.SlotStart(wl.Rounds+1, 1))
	polWG.Wait()
	stopProd()
	prodWG.Wait()
	reqWG.Wait()
	time.Sleep(2 * time.Second) // let real-time consumers drain
	cancel()
	bg.Wait()
	if err := csvSink.Flush(); err != nil {
		return runDir, nil, err
	}

	// Reference labels (all events, all groups) from the first namespace that
	// never deletes data, else the first namespace. Events from the last
	// label_horizon_rounds rounds are right-censored by the end of the run.
	ref := nss[0]
	for _, ns := range nss {
		if ns.Spec.Kind == KindStatic && ns.Spec.RetentionMs >= cfg.DefaultRetentionMs {
			ref = ns
			break
		}
	}
	if err := writeLabels(filepath.Join(runDir, "labels.csv"), ref, wl.GroupNames()); err != nil {
		log.Warn("write labels", "err", err)
	}

	results := make([]Result, 0, len(nss))
	for _, ns := range nss {
		results = append(results, ns.result())
	}
	if err := writeJSON(filepath.Join(runDir, "summary.json"), results); err != nil {
		return runDir, results, err
	}
	return runDir, results, ctx.Err()
}

func writeLabels(path string, ns *Namespace, groups []string) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return monitoring.WriteLabels(f, ns.Mon.Labels(time.Now(), 0, groups))
}

func (n *Namespace) result() Result {
	n.mu.Lock()
	defer n.mu.Unlock()
	r := Result{Namespace: n.Spec.Name, Produced: n.produced, RealtimeRead: n.RT.Seen(),
		Requests: len(n.reqs), Status: n.Policy.Status()}
	var lat []float64
	for _, q := range n.reqs {
		r.Requested += q.Requested
		r.Hits += q.Hits
		r.Misses += q.Misses
		r.ColdHits += q.Cold
		lat = append(lat, float64(q.DoneAt-q.IssuedAt)/1e6)
	}
	if r.Requested > 0 {
		r.RetrievalSuccess = float64(r.Hits) / float64(r.Requested)
	}
	r.LatencyP50Ms, r.LatencyP95Ms = percentile(lat, 0.5), percentile(lat, 0.95)
	return r
}

func percentile(xs []float64, q float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	s := append([]float64(nil), xs...)
	sort.Float64s(s)
	return s[int(q*float64(len(s)-1))]
}

func waitUntil(ctx context.Context, t time.Time) {
	d := time.Until(t)
	if d <= 0 {
		return
	}
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

func writeJSON(path string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, b, 0o644)
}

// staticPolicy routes everything to one topic with fixed retention.
type staticPolicy struct {
	topic string
	spec  config.TopicSpec
}

func newStaticPolicy(ctx context.Context, env *Env, ns *Namespace) (Policy, error) {
	ret := ns.Spec.RetentionMs
	if ns.Spec.RetentionSlots > 0 {
		ret = int64(ns.Spec.RetentionSlots) * env.Cfg.SlotMs()
	}
	spec := config.TopicSpec{RetentionMs: ret, SegmentMs: env.Cfg.SegmentMsFor(ret, ns.Spec.Tiered),
		SegmentBytes: config.MinSegmentBytes, LocalRetentionMs: -2}
	if ns.Spec.Tiered {
		spec.RemoteStorage = true
		spec.LocalRetentionMs = min(int64(ns.Spec.HotSlots)*env.Cfg.SlotMs(), ret)
	}
	topic := ns.Prefix + ".events.static"
	if _, err := kafka.EnsureTopic(ctx, env.Admin, topic, 1, 1, spec); err != nil {
		return nil, err
	}
	return &staticPolicy{topic: topic, spec: spec}, nil
}

func (p *staticPolicy) Route(event.Event) string         { return p.topic }
func (p *staticPolicy) OnSlot(context.Context, int, int) {}
func (p *staticPolicy) Status() any {
	return map[string]any{"kind": "static", "topic": p.topic, "retention_ms": p.spec.RetentionMs,
		"tiered": p.spec.RemoteStorage, "local_retention_ms": p.spec.LocalRetentionMs}
}

// storageSampler records local (hot) bytes per namespace from DescribeLogDirs.
type storageSampler struct {
	adm  *kadm.Client
	nss  []*Namespace
	path string
	log  *slog.Logger
	// RemoteBytes, when set, returns cold-tier bytes per namespace prefix.
	RemoteBytes func(prefix string) int64
}

func newStorageSampler(adm *kadm.Client, nss []*Namespace, path string, log *slog.Logger) *storageSampler {
	return &storageSampler{adm: adm, nss: nss, path: path, log: log, RemoteBytes: remoteBytesFunc()}
}

func (s *storageSampler) run(ctx context.Context, every time.Duration) {
	f, err := os.Create(s.path)
	if err != nil {
		s.log.Error("storage sampler", "err", err)
		return
	}
	defer f.Close()
	w := csv.NewWriter(f)
	defer w.Flush()
	_ = w.Write([]string{"t_ns", "ns", "local_bytes", "remote_bytes"})
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			dirs, err := s.adm.DescribeAllLogDirs(ctx, nil)
			if err != nil {
				if ctx.Err() == nil {
					s.log.Warn("describe log dirs", "err", err)
				}
				continue
			}
			local := map[string]int64{}
			dirs.Each(func(d kadm.DescribedLogDir) {
				for topic, parts := range d.Topics {
					for _, p := range parts {
						local[topic] += p.Size
					}
				}
			})
			for _, ns := range s.nss {
				var sum int64
				for topic, b := range local {
					if strings.HasPrefix(topic, ns.Prefix+".events.") {
						sum += b
					}
				}
				var remote int64
				if s.RemoteBytes != nil {
					remote = s.RemoteBytes(ns.Prefix + ".events.")
				}
				_ = w.Write([]string{fmt.Sprint(now.UnixNano()), ns.Spec.Name, fmt.Sprint(sum), fmt.Sprint(remote)})
			}
			w.Flush()
		}
	}
}

// DeleteRunTopics deletes every topic of a run (prefix "<runID>.").
func DeleteRunTopics(ctx context.Context, kcfg config.KafkaConfig, runID string) error {
	cl, err := kafka.NewClient(kcfg)
	if err != nil {
		return err
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	topics, err := adm.ListTopics(ctx)
	if err != nil {
		return err
	}
	var del []string
	for _, t := range topics.Names() {
		if strings.HasPrefix(t, runID+".") {
			del = append(del, t)
		}
	}
	if len(del) == 0 {
		return nil
	}
	resp, err := adm.DeleteTopics(ctx, del...)
	if err != nil {
		return err
	}
	return resp.Error()
}
