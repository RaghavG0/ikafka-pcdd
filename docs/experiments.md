# Experiment design

Status: **design written in Milestone 0.** The benchmark was run in Milestone 9; how to run it is in
[experiment_guide.md](experiment_guide.md) and the measured results are in [results.md](results.md).
Differences from this design: 3 seeds instead of 5, 32 rounds per run, an added ADWIN-only ablation
(PA), and B4 uses one fixed hot window (5 slots) instead of a sweep.

## 1. Configurations

| ID | Name | Policy | Retraining | Drift |
|---|---|---|---|---|
| B1 | Static | one topic, fixed `retention.ms`; swept over {1, 2, 3, 5, 10} slots | – | – |
| B2 | Conservative | one topic, 24 h (faithful default, as in the paper) | – | – |
| B3 | iKafka-style | class topics + routing from LightGBM (F0), +1 slot margin, gate θ = 0.90 | every `R_train` = 3 rounds | – |
| P | iKafka + PCDD | B3 + PCDD state machine | every 3 rounds **and** on drift | ADWIN |
| B4 | Static tiering | one tiered topic, 24 h `retention.ms`, fixed hot window swept over {1, 2, 5} rounds | – | – |
| T | Full system | P + adaptive hot/cold tiering ([tiering.md](tiering.md)) | as P | ADWIN |

B1 is a sweep rather than one value so that the comparison is against the *best* static choice for
each workload (a Pareto curve of storage vs retrieval success), not a strawman.

## 2. Identical workload guarantee

One producer process generates each event once and writes it to every configuration's namespace
(`b1.*`, `b2.*`, `b3.*`, `p.*`, `b4.*`, `t.*`). Each namespace has its own consumer groups running the **same schedule** and its own
controller. Storage, losses and latency are measured per namespace. Event ids and timestamps are
identical across namespaces, so per-event outcomes can be compared directly. (B1's sweep values run
as separate namespaces `b1-1`, `b1-2`, … in the same run.)

## 3. Workloads

| ID | Source | Purpose |
|---|---|---|
| W-paper | paper Table II, four consumers, stable | faithful reproduction (accuracy, storage ratio) |
| W-paper-int | paper intermittent rounds | faithful reproduction of the failure case (R², fallback) |
| D1–D5 | methodology.md §2.3 | PCDD evaluation (stable, gradual, sudden, irregular, unseen) |

## 4. Runs and repetitions

* W-paper and W-paper-int: **faithful profile** (60 s slots, 10 rounds ≈ 50 min + warm-up), 1 run each,
  plus 3 seeds in the scaled profile.
* D1–D5: **scaled profile** (15 s slots), 30 rounds ≈ 38 min each, 3 seeds each (≈ 10 h total on one
  machine, all configurations in parallel). Exact durations will be replaced by measured ones.
* Reported as mean ± standard deviation over seeds; individual seeds in the appendix tables.
* Everything needed to rerun is in the committed config; raw logs stay out of git (size), summaries and
  plots are committed.

## 5. Measurements

All metric definitions are in [methodology.md §8](methodology.md) and [innovation.md §6](innovation.md).
Collected per run:

* storage time series per namespace (bytes, every `S/4`)
* access/miss records per group → retrieval success, premature losses, retrieval latency
* policy audit log → policy changes, fallback time
* training runs → count, wall time, metrics (MAE, RMSE, R², safe-coverage, tolerance accuracy)
* PCDD log → alarms vs ground-truth change points → delay, FP, FN
* expiry-lag probe per class topic
* hot/cold bytes, cold-read fraction, tiered read latency, hot→cold lag (tiering.md §4)

## 6. Hypotheses (to test, not to assume)

* H1 (paper RQ1/RQ2): on W-paper, B3 uses less storage than B2 with retrieval success ≥ θ for
  consumers that pass the gate. We will report our measured ratio whatever it is; the paper's 5.51× is
  for one consumer pattern vs a 24 h baseline over ~70 min and is not a target.
* H2: on W-paper-int, the gate rejects predictions for intermittent consumers (paper Fig. 8–10).
* H3: on D2/D3/D5, P has fewer premature losses than B3, at the cost of more fallback time.
* H4: on D1, P's false-alarm rate is ≤ 1 per 100 stable rounds at the default δ.
* H6: T matches P on premature losses while using less **hot** storage, mostly during fallback periods
  (tiering.md §5).
* H5: on D4, both B3 and P mostly stay on default; P may raise false alarms (measured, reported).

## 7. Threats to validity (planned mitigations)

| Threat | Mitigation |
|---|---|
| Simulated consumers are predictable | Include D4 irregular and intermittent workloads; report failures. |
| Single broker, single partition | State it; scale-out is not part of the claims. |
| Ratios depend on run length and the 24 h baseline | Also report time-averaged storage and the B1 sweep. |
| Segment granularity blurs short classes | Measure expiry lag; report class retention as configured and as observed. |
| Machine noise (laptop) | Repeat seeds; report throughput/latency with hardware details. |
