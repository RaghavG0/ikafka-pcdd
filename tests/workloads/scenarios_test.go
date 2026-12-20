//go:build integration

// Runs the paper's four scenarios for a few fast rounds against the live
// broker and checks, from the access log, that every revisit request fetched
// exactly the expected events (b2: 24 h retention, nothing may be missing),
// and that a 1-slot static retention produces misses.
package workloads

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/RaghavG0/ikafka-pcdd/internal/bench"
	"github.com/RaghavG0/ikafka-pcdd/internal/config"
	"github.com/RaghavG0/ikafka-pcdd/internal/workload"
)

func readCSV(t *testing.T, path string) []map[string]string {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	rows, err := csv.NewReader(f).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	var out []map[string]string
	for _, r := range rows[1:] {
		m := map[string]string{}
		for i, h := range rows[0] {
			m[h] = r[i]
		}
		out = append(out, m)
	}
	return out
}

func atoi(s string) int { n, _ := strconv.Atoi(s); return n }

func TestPaperScenariosRevisitExpectedEvents(t *testing.T) {
	if err := os.Chdir("../.."); err != nil { // repo root, for .data/remote
		t.Fatal(err)
	}
	cfg := bench.DefaultConfig()
	cfg.SlotSeconds, cfg.SegmentMs, cfg.AccessLog, cfg.StatusAddr = 2, 500, true, ""
	cfg.Namespaces = []bench.NamespaceSpec{
		{Name: "b2", Kind: bench.KindStatic, RetentionMs: 86_400_000},
		{Name: "b1-1", Kind: bench.KindStatic, RetentionSlots: 1},
	}
	wl, err := workload.Load("experiments/workloads/w_paper.yaml")
	if err != nil {
		t.Fatal(err)
	}
	wl.Rounds = 3
	k := config.Default().Kafka
	dir, results, err := bench.Run(context.Background(), cfg, wl, k, 42, t.TempDir(),
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Skipf("kafka unavailable or run failed (start with `make up`): %v", err)
	}

	// Ground truth from real-time reads: events per (round, slot, type) in b2.
	type cell struct {
		round, slot int
		typ         string
	}
	events := map[cell]map[string]bool{}
	accesses := readCSV(t, filepath.Join(dir, "accesses.csv"))
	byReq := map[string]map[string]bool{} // "ns/request_id" -> event ids
	for _, a := range accesses {
		if a["ns"] != "b2" {
			continue
		}
		if a["kind"] == "rt" {
			c := cell{atoi(a["round"]), atoi(a["slot"]), a["event_type"]}
			if events[c] == nil {
				events[c] = map[string]bool{}
			}
			events[c][a["event_id"]] = true
			continue
		}
		key := a["request_id"]
		if byReq[key] == nil {
			byReq[key] = map[string]bool{}
		}
		byReq[key][a["event_id"]] = true
	}

	reqs := readCSV(t, filepath.Join(dir, "requests.csv"))
	checked := map[string]int{}
	for _, r := range reqs {
		if r["ns"] != "b2" {
			continue
		}
		round, slot := atoi(r["round"]), atoi(r["slot"])
		var want map[string]bool
		for _, q := range wl.Requests(round, slot, cfg.SlotsPerRound, 42) {
			if q.Group != r["group"] {
				continue
			}
			want = map[string]bool{}
			for _, tgt := range q.Targets {
				for c, ids := range events {
					if c.round != tgt.Round || c.slot != tgt.Slot {
						continue
					}
					if len(q.Keys) > 0 && q.Keys[0] != c.typ {
						continue
					}
					for id := range ids {
						want[id] = true
					}
				}
			}
		}
		got := byReq[r["request_id"]]
		if len(got) != len(want) || atoi(r["misses"]) != 0 {
			t.Errorf("%s r%d s%d: fetched %d events, expected %d (misses %s)",
				r["group"], round, slot, len(got), len(want), r["misses"])
			continue
		}
		for id := range want {
			if !got[id] {
				t.Errorf("%s r%d s%d: missing %s", r["group"], round, slot, id)
				break
			}
		}
		checked[r["group"]]++
	}
	for _, g := range []string{"full", "certain_part", "regular", "certain_key"} {
		if checked[g] == 0 {
			t.Errorf("no requests verified for group %s", g)
		}
	}
	t.Logf("verified requests per group: %v", checked)

	// Labels: retention = last revisit - production, bounded by each pattern.
	labels := readCSV(t, filepath.Join(dir, "labels.csv"))
	slotS := cfg.SlotSeconds
	maxFull := 0.0
	for _, l := range labels {
		v, _ := strconv.ParseFloat(l["label_s"], 64)
		rev := l["revisited"] == "1"
		switch l["group"] {
		case "regular":
			// read once, one slot later (at slot start + 10%): age < 2 slots
			if rev && (v <= 0 || v > 2*slotS) {
				t.Errorf("regular label %.2fs out of (0, %.0f]", v, 2*slotS)
			}
		case "certain_key":
			if l["event_type"] != "PM2.5" && rev {
				t.Errorf("certain_key revisited a %s event", l["event_type"])
			}
		case "full":
			if l["slot"] == "1" && v > maxFull {
				maxFull = v
			}
		}
		if !rev && v != 0 {
			t.Errorf("non-revisited event has label %v", v)
		}
	}
	// Slot-1 events are last re-read at the start of slot 5: about 4 slots old.
	if maxFull < 3*slotS || maxFull > 4.5*slotS {
		t.Errorf("full: max slot-1 retention %.2fs, expected about %.0fs", maxFull, 4*slotS)
	}

	var b1 bench.Result
	for _, r := range results {
		if r.Namespace == "b1-1" {
			b1 = r
		}
	}
	if b1.Misses == 0 {
		t.Error("1-slot static retention should lose some historical events")
	}
	b, _ := json.Marshal(results)
	t.Logf("results: %s", b)
}
