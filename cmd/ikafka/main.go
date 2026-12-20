// Command ikafka runs an experiment: producer, consumer scenarios, monitor
// and retention controllers for every configured namespace, against the
// local Kafka broker.
//
//	go run ./cmd/ikafka -bench experiments/configs/bench.yaml -workload experiments/workloads/w_paper.yaml
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/RaghavG0/ikafka-pcdd/internal/bench"
	"github.com/RaghavG0/ikafka-pcdd/internal/config"
	"github.com/RaghavG0/ikafka-pcdd/internal/drift"
	"github.com/RaghavG0/ikafka-pcdd/internal/logging"
	"github.com/RaghavG0/ikafka-pcdd/internal/policy"
	"github.com/RaghavG0/ikafka-pcdd/internal/workload"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "ikafka:", err)
		os.Exit(1)
	}
}

func run() error {
	benchPath := flag.String("bench", "experiments/configs/bench.yaml", "experiment config")
	wlPath := flag.String("workload", "experiments/workloads/w_paper.yaml", "workload file")
	kafkaCfg := flag.String("config", "", "shared config (Kafka brokers etc.; optional)")
	seed := flag.Int64("seed", 42, "random seed")
	rounds := flag.Int("rounds", 0, "override the workload's round count")
	out := flag.String("out", "experiments/runs", "output directory")
	cleanup := flag.Bool("cleanup", false, "delete the run's topics (and their cold-tier data) after the results are written")
	flag.Parse()

	shared, err := config.Load(*kafkaCfg)
	if err != nil {
		return err
	}
	log := logging.New(os.Stderr, shared.Log, "ikafka")
	cfg, err := bench.LoadConfig(*benchPath)
	if err != nil {
		return err
	}
	wl, err := workload.Load(*wlPath)
	if err != nil {
		return err
	}
	if *rounds > 0 {
		wl.Rounds = *rounds
	}
	bench.AdaptiveFactory = policy.New
	policy.SetHook(func(c *policy.Controller) {
		spec := c.NS().Spec
		if spec.PCDD {
			c.Drift = drift.New(drift.Params{
				SlotsPerRound:  cfg.SlotsPerRound,
				SlotSeconds:    cfg.SlotSeconds,
				HorizonSeconds: float64(cfg.LabelHorizonRounds*cfg.SlotsPerRound) * cfg.SlotSeconds,
				Delta:          cfg.ADWINDelta,
				MinEffect:      cfg.ADWINMinEffect,
				GraceRounds:    cfg.ADWINGraceRounds,
				Novelty:        spec.PCDDNovelty,
				NoveltyTol:     cfg.NoveltyTolerance,
				CooldownRounds: cfg.CooldownRounds,
			}, c.NS().Mon)
		}
		if spec.AdaptiveTier {
			c.Tier = policy.NewAHCT(c)
		}
	})
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	dir, results, err := bench.Run(ctx, cfg, wl, shared.Kafka, *seed, *out, log)
	for _, r := range results {
		log.Info("result", "ns", r.Namespace, "produced", r.Produced, "rt", r.RealtimeRead,
			"requests", r.Requests, "requested", r.Requested, "hits", r.Hits, "misses", r.Misses,
			"retrieval_success", r.RetrievalSuccess, "p95_ms", r.LatencyP95Ms)
	}
	fmt.Println(dir)
	if *cleanup && dir != "" {
		if cerr := bench.DeleteRunTopics(context.Background(), shared.Kafka, filepath.Base(dir)); cerr != nil {
			log.Warn("cleanup", "err", cerr)
		}
	}
	return err
}
