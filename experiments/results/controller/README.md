# Adaptive retention controller checks (Milestone 6)

## Unit tests (no Kafka): `go test ./internal/policy/ ./internal/retention/`

| test | what it checks |
|---|---|
| TestNoModelRoutesEverythingToDefault | before any model exists every cell goes to the 24 h default class |
| TestPassingModelRoutesToSmallestCoveringClass | prediction 11 s → ceil(11/5) + 1 margin = 4 slots → class c04; non-revisited cells → 1-slot class |
| TestGateFailurePinsInterestCellsToDefault | coverage 0.5 < 0.90: that group's cells stay on default |
| TestTooFewValidationEventsFailsGate | 5 validation events (< 20) is not enough evidence |
| TestStaleModelFallsBackToDefault | a model older than 6 rounds is not used |
| TestMissingTrainerKeepsDefault | trainer cannot start (bad Python path): retrain error audited, routing stays on default |
| TestDriftGuardSwitchesToDefaultMidRound | a drift guard that revokes permission switches to default at once, mid-round |

## Kafka expiry lag: `go test -tags integration -run TestRetentionClassExpiryLag ./tests/integration/`

A 10 s retention topic (segment.ms 1 s, broker retention check every 5 s).
The test fails if any record disappears before retention.ms (early deletion)
or more than 30 s after it. Three runs on 2026-12-20 measured deletion
**2.1 s, 2.1 s and 4.1 s after retention expired** (polling every 500 ms).
Kafka deletes late, never early, so a retention class is a lower bound on how
long a record stays. Benchmark storage numbers include this lag.

## Live smoke run: `experiments/configs/smoke_adaptive.yaml`, `w_paper`, 18 rounds, seed 42

```bash
go run ./cmd/ikafka -bench experiments/configs/smoke_adaptive.yaml -workload experiments/workloads/w_paper.yaml -rounds 18 -out experiments/runs/m6
.venv/bin/python experiments/analysis/analyze_bench.py --runs experiments/runs/m6 --out /tmp/m6
```

Audit log of `b3` (run `r1797773893-w-paper-s42`):

* Round 10: first training (enough final labels: 3 train + 2 validation rounds
  before round 10 − 1 − H). Took 2.3 s, model `lgbm-F0-r10-seed42`.
* Round 11: gate passed for all four groups (safe-coverage 1.0, n = 160 to
  1400); routing v1 put 14 cells on the 2-slot class and 7 each on the 3-, 4-
  and 5-slot classes.
* Rounds 13 and 16: retrains (1.7 s each), gate passed again, routing unchanged.

| config | retrieval success | misses | p95 latency | mean hot storage vs B2, rounds 12–18 | peak |
|---|---|---|---|---|---|
| B2 (24 h static) | 1.0000 | 0 | 49.7 ms | 1.00× | 1.00× |
| B3 (adaptive) | 1.0000 | 0 | 65.4 ms | 1.35× smaller | 1.62× smaller |

Hot storage growth (least-squares slope of local bytes): B2 0.049 MiB per
round in both rounds 0–10 and 12–18; B3 0.049 MiB per round before the model
and **0.000 MiB per round** in rounds 12–18.

**Why the reduction is small here.** Until the first model is approved
(round 11), every event goes to the 24 h default class and stays there for the
rest of the run. In an 18-round run those 10 warm-up rounds dominate B3's
storage. B3's class topics stop growing once routing starts (bounded storage),
while B2 grows linearly. The ratio against a 24 h baseline therefore depends on
run length; the paper's 5.51× is also a peak ratio over a fixed window. The
benchmark (Milestone 9) reports the ratio together with storage growth rates
so this effect is visible, and makes no claim to match 5.51×.

The extra latency of B3 comes from requests that span several class topics
(one fetch per topic).
