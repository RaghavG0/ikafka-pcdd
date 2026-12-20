# Experiment guide

How to reproduce every number in [results.md](results.md) and the
`experiments/results/` folders.

## 0. Setup (once)

```bash
make up          # Kafka 4.4.0 + tiered storage in Docker, waits until healthy
make ml-setup    # .venv with LightGBM, scikit-learn, SciPy, river, pandas, matplotlib
make test        # Go unit tests (no Kafka)
make ml-test     # Python unit tests
make test-integration   # live Kafka tests (expiry lag, tiering, scenarios, AHCT)
```

## 1. Observation runs (Milestones 4–5)

One static 24 h namespace, so every revisit succeeds and the access data is
complete.

```bash
for w in w_paper w_paper_int d4_irregular; do
  go run ./cmd/ikafka -bench experiments/configs/observe.yaml \
     -workload experiments/workloads/$w.yaml -rounds 20 -out experiments/runs/observe
done
RUN=experiments/runs/observe/<run-id>
.venv/bin/python -m ml.periodicity.analyze --run-dir $RUN --out experiments/results/periodicity/<workload>
.venv/bin/python -m ml.evaluation.evaluate  --run-dir $RUN --out experiments/results/model/<workload>
```

## 2. Controller and PCDD smoke runs (Milestones 6–7)

```bash
go run ./cmd/ikafka -bench experiments/configs/smoke_adaptive.yaml -workload experiments/workloads/w_paper.yaml   -rounds 18 -out experiments/runs/m6
go run ./cmd/ikafka -bench experiments/configs/smoke_pcdd.yaml     -workload experiments/workloads/d3_sudden.yaml -rounds 30 -out experiments/runs/m7
```

Each adaptive namespace writes `<run>/<ns>/audit.jsonl`: one line per
retrain, gate decision, routing change, drift wait and tiering change.

## 3. Benchmark (Milestone 9)

```bash
experiments/scripts/run_bench.sh                     # 7 workloads × seeds 1 2 3
SEEDS="1" WORKLOADS="d3_sudden" PARALLEL=1 experiments/scripts/run_bench.sh   # one run
.venv/bin/python experiments/analysis/analyze_bench.py --runs experiments/runs/bench --out experiments/results/bench
```

* Each run takes about 14 minutes (32 rounds of 25 s, plus start-up and the
  final flush). `PARALLEL` runs at once; 6 fitted in a 4-CPU sandbox with a
  20 000 open-file limit for the broker.
* `-cleanup` (set by the script) deletes the run's topics after its results
  are written, so the broker does not accumulate segments.
* Configuration: `experiments/configs/bench.yaml` (10 namespaces, identical
  stream).

### Files per run (`experiments/runs/bench/<run-id>/`)

| File | Content |
|---|---|
| `config.json`, `clock.json` | Exact configuration, workload, seed, clock start |
| `requests.csv` | One row per revisit request per namespace: hits, misses, cold reads, latency, max age |
| `storage.csv` | Every ~1.25 s: hot (local) and cold (remote) bytes per namespace |
| `labels.csv` | Final retention labels of the reference namespace (b2) |
| `summary.json` | Per-namespace totals and controller / PCDD / AHCT status |
| `<ns>/audit.jsonl`, `<ns>/model_rNN/predictions.json` | Adaptive namespaces: decisions and every model |

### Metrics (computed by `analyze_bench.py`)

| Metric | Definition |
|---|---|
| Hot storage reduction vs B2 | mean local bytes of B2 ÷ mean local bytes of the config, rounds 12–32 (after a first model can exist) |
| Total storage reduction | same with local + remote bytes |
| Peak hot reduction | peak local bytes of B2 ÷ peak of the config (the paper's style) |
| Storage growth | least-squares slope of local + remote bytes in rounds 12–32, MiB per round |
| Footprint after warm-up | static: mean local MiB in rounds 12–32; untiered adaptive: the same minus the local bytes present when the first model-based routing was published (the warm-up data that stays in the 24 h default class) |
| Request lateness | how late the harness issued requests against their schedule (a harness health check) |
| Retrieval success | requested events that were still in Kafka ÷ requested events |
| Misses | requested events already deleted |
| Detected within 3 rounds | an alarm in [change, change + 3 rounds) |
| Delay | slots from the change point to the first alarm at or after it |
| False alarms | alarms before the first change point (every alarm on workloads without one) |
| Recovery | rounds from the change point to the first resolved episode |
| Fallback slots | slots with every cell on the default class |

## 4. Rules we followed

* Every number in `experiments/results/` is produced by the scripts above
  from run files. Numbers quoted in `docs/` and the README are copied from
  those generated tables, with the table named next to them.
* Raw runs are gitignored (`experiments/runs/`); the derived tables, plots and
  per-run CSV are committed.
* Failed or incomplete runs are listed in `experiments/results/bench/runs.json`.
