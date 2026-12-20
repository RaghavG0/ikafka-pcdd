# Implementation plan

Each milestone ends with tests run, a commit with the agreed message, a verified push, and a review
stop. A milestone is not started before the previous one is reviewed.

| M | Deliverable | Key tests / acceptance criteria |
|---|---|---|
| 0 | Paper analysis, architecture, methodology, PCDD design, experiment design, this plan; AHCT design added after review | Docs reviewed by the user |
| 1 | Repo skeleton, `go.mod`, Docker Compose (Kafka 4.4 KRaft, persistent volume, health check, tiered storage via the Aiven plugin + filesystem backend), config loading (YAML + env overrides), basic producer/consumer, Makefile | Unit tests for config; integration test: produce N events, consume N, verify order/offsets against a live broker (skipped with a clear message when Docker is unavailable) |
| 2 | Air-quality producers, routing hook (default-only for now), manifest topic, real-time consumer + offset index, four backtracking consumers (+ intermittent schedules), access/miss instrumentation, workload YAMLs | Integration: each scenario revisits exactly the expected event ids for 3 rounds; a forced miss is recorded when the requested offset is below the log start offset |
| 3 | Monitor: manifest + access ingestion, per-event labels with censoring horizon, cell aggregation (mean, round up), F0/F1 features, dataset export | Unit tests per transformation with hand-computed fixtures; leakage tests; integration over a recorded M2 run |
| 4 | `ml/periodicity`: FFT, significance test, time-domain peaks, plots | Synthetic signals with known period (pass), white noise (reject), short series (reject); run on M2 data vs configured period (analyser never reads the config) |
| 5 | `ml/training`, `ml/evaluation`, `ml/inference`: chronological split, LightGBM F0 (+F1 reported separately), metrics, safe-coverage gate, `predictions.json`, artefacts, timing | Determinism test (same seed → identical model hash/predictions); gate unit tests; measured train time and inference latency recorded |
| 6 | Controller: class ladder topics via `kadm`, margin + class mapping, gate, routing table on `ikafka.policy`, audit log, `/status` `/policy` `/metrics`, storage sampler, failure fallbacks | Unit tests for mapping/invariant ("never below predicted+margin"); integration: real expiry test per class with measured lag; Kafka-down and model-missing tests fall back to default |
| 7 | PCDD: Go ADWIN2, phase-normalised residual streams, state machine, retrain trigger, controller integration | ADWIN unit tests (stable/gradual/sudden), cross-check vs river fixtures, state-machine tests, end-to-end drift on D3 in scaled profile |
| 8 | AHCT: revisit-age quantiles per cell, per-class hot windows applied via `IncrementalAlterConfigs`, tiering degraded mode, hot/cold metrics, cold-read instrumentation | Unit tests for quantile/hot-window mapping; integration: data moves hot→cold and stays readable; lowering a hot window loses nothing |
| 9 | Benchmark harness (namespaces, B1 sweep, B2, B3, P, B4, T), all workloads, seeds, plots/tables | Runs complete; every number in the results doc traces to a run directory and config hash |
| 10 | README, setup/run guide, config guide, results discussion, limitations, interview preparation | A clean clone reproduces M1–M5 checks with the documented commands |

## Repository layout (target)

```
ikafka-pcdd/
├── README.md  LICENSE  .gitignore  docker-compose.yml  Makefile  go.mod
├── cmd/{producer,consumer,monitor,controller}/main.go
├── internal/{config,kafka,producer,consumer,monitoring,retention,policy,drift}/
├── ml/{preprocessing,periodicity,training,evaluation,inference}/  ml/requirements.txt  ml/data/ (gitignored raw)
├── experiments/{workloads,configs,scripts,results}/
├── docs/  (this folder)
└── tests/{integration,workloads}/   (Go unit tests live next to the code as *_test.go)
```

Change from the suggested structure: Go unit tests sit beside the code (Go convention); `tests/` holds
integration and workload tests. `dashboard/` is dropped unless Grafana proves useful in M6.

## Open decisions for the user

1. **Repository:** created as private `RaghavG0/ikafka-pcdd`. Rename or make public whenever you like.
2. **License:** not added yet (MIT is the usual choice for a portfolio project; your call).
3. **Variables:** we use the paper's seven (adds VOCs to your six).
4. **Time profiles:** faithful 60 s slots for the paper reproduction, 15 s slots for drift experiments.

## Progress record

See [progress.md](progress.md).
