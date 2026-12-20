# ikafka-pcdd

Adaptive event retention for Apache Kafka, reproducing the core of **iKafka**
(Wang et al., IEEE EDGE 2025,
[DOI 10.1109/EDGE67623.2025.00013](https://doi.org/10.1109/EDGE67623.2025.00013)) on stock Kafka 4.4,
plus two engineering extensions:

* **PCDD**, Proactive Consumer-Pattern Drift Detection: ADWIN and a novelty check on the consumers'
  access stream switch retention to a safe default as soon as consumer behaviour changes, instead of
  waiting until labels show the model is wrong.
* **AHCT**, Adaptive Hot/Cold Tiering: Kafka tiered storage moves each retention class to the cold
  tier once most re-reads are over.

Neither extension is claimed as novel research; both combine established techniques with the
retention controller and are evaluated against the paper-style controller on an identical workload.

## How it works

```
producer ──▶ routing table ──▶ retention-class topics (1, 2, 3, 4, 5, 8, 12, 16, 24 slots) + 24 h default
consumers (real-time + 4 re-reading patterns) ──▶ hits / misses ──▶ monitor ──▶ retention labels
labels (final after 4 rounds) ──▶ FFT periodicity + LightGBM per consumer ──▶ predictions.json
predictions + 1-slot margin ──▶ safety gate (safe-coverage ≥ 0.90) ──▶ new routing table
PCDD: alarm ──▶ default class at once ──▶ retrain on post-change data ──▶ gate ──▶ adaptive again
AHCT: revisit-age quantile per class ──▶ local.retention.ms (hot window); retention.ms never touched
```

Kafka has no per-message TTL and lowering a topic's `retention.ms` deletes existing data
retroactively, so retention is **topic-level**: the controller only changes which fixed class topic
new events go to. Details: [architecture](docs/architecture.md).

## Results

Measured on a single broker in Docker with an accelerated clock (5 s slots, 25 s rounds, 32 rounds),
7 workloads × 3 seeds, all ten configurations on one identical event stream. Full tables:
[docs/results.md](docs/results.md) and
[experiments/results/bench/tables.md](experiments/results/bench/tables.md).

| Question | Measured answer |
|---|---|
| Stable consumers (paper workload, stable, intermittent) | Adaptive retention (B3) lost **no** events and stopped growing once the first model was approved. After the warm-up it needed 30–51% less storage than the smallest static retention that loses nothing (B1-5). |
| Against the 24 h baseline | 2.1× less hot storage on average, 3.0–3.1× at peak, in 32-round runs; the warm-up data (rounds 1–10) stays in the 24 h default class. |
| Behaviour changes | PCDD cut events lost after the change by **99%** (gradual), **52%** (sudden) and **79%** (new consumer) vs B3, at the cost of more time on the default class. |
| Who detected the changes | The novelty and unseen-group checks. ADWIN alone did not detect the sparse gradual or sudden changes. No false alarms on 9 stable runs; 1 on 3 random-access runs. |
| Hot/cold tiering | PCDD + AHCT kept the same losses as PCDD with 13–17× less data on the broker's local disk; cold reads were slower (p95 up to about 2.4 s vs 0.23 s) and total bytes (hot + cold) went up. |
| Weak spots | F0 features cannot model intermittent or random consumers; the gate sometimes passed a random consumer's model by chance (2 validation rounds), which caused losses on `d4_irregular`. |

What the numbers do **not** show is in [docs/limitations.md](docs/limitations.md). In particular, the
paper's 5.51× is not reproduced as such: every ratio against a 24 h baseline depends on run length and
on the warm-up before the first model.

## Quick start

Prerequisites: Docker with Compose v2, Go ≥ 1.21 (the Go 1.26 toolchain named in `go.mod` is
downloaded automatically), Python ≥ 3.11, `make`. About 2 GB of RAM.

```bash
make up                 # Kafka 4.4.0 (KRaft) + tiered-storage plugin, waits until healthy
make ml-setup           # Python venv: LightGBM, scikit-learn, SciPy, river, pandas, matplotlib
make test ml-test       # unit tests (Go, Python), no Kafka needed
make test-integration   # live-broker tests: expiry lag, tiering, scenarios, AHCT
make run                # one experiment: bench.yaml on the paper workload (~14 min)
make bench              # full benchmark: 7 workloads x 3 seeds (about 45-60 min with PARALLEL=7)
make analyze            # tables and plots into experiments/results/bench
make down               # stop (make clean also deletes broker and cold-tier data)
```

Guides: [configuration](docs/configuration.md) · [experiments](docs/experiment_guide.md) ·
[interview preparation](docs/interview_preparation.md)

## Documentation

| Document | Content |
|---|---|
| [paper_analysis.md](docs/paper_analysis.md) | What iKafka does, what it leaves undefined, what can be reproduced |
| [architecture.md](docs/architecture.md) | Components, Kafka retention semantics, policy mapping, failure behaviour |
| [methodology.md](docs/methodology.md) | Labels, features, FFT, LightGBM, metrics |
| [innovation.md](docs/innovation.md) | PCDD design |
| [tiering.md](docs/tiering.md) | AHCT design and implementation notes |
| [experiments.md](docs/experiments.md) · [experiment_guide.md](docs/experiment_guide.md) | Benchmark design and how to run it |
| [results.md](docs/results.md) | Measured results and discussion |
| [limitations.md](docs/limitations.md) | What the results do not show |
| [configuration.md](docs/configuration.md) | Every configuration key |
| [interview_preparation.md](docs/interview_preparation.md) | Pitch, concepts, follow-up questions |
| [progress.md](docs/progress.md) | Milestones and commits |

## Layout

```
cmd/ikafka                 experiment runner (producer, consumers, monitor, controllers per namespace)
cmd/producer, cmd/consumer stand-alone tools
internal/bench             runner, namespaces, storage sampler, experiment config
internal/policy            adaptive retention controller (adaptive.go) and AHCT (tiering.go)
internal/drift             ADWIN and PCDD
internal/retention         predictions contract, gate, class mapping, hot-window rule
internal/monitoring        labels, slot series, revisit ages
internal/consumer          offset index, backtracking reads, access logging
internal/workload          declarative consumer workloads
internal/producer, event, kafka, config, logging
ml/                        features, FFT periodicity, LightGBM training, evaluation (Python)
experiments/               configs, workloads, run script, analysis, committed results
tests/                     live-broker integration tests (build tag `integration`)
```

## Stack

Go 1.26 (franz-go v1.22, kadm) · Apache Kafka 4.4.0 (KRaft, Docker Compose) · Aiven tiered-storage
plugin 1.2.1 (filesystem backend as the cold tier) · Python: LightGBM 4.7, scikit-learn, SciPy,
pandas, river 0.27 (ADWIN reference), matplotlib.
