# Methodology

Status: **design written in Milestone 0, implemented in Milestones 2–9.** Deviations are listed in [architecture.md](architecture.md) §8 and in the per-milestone result READMEs under `experiments/results/`. Defines exactly what each later milestone computes, so results can
be checked against these definitions. Paper references point to [paper_analysis.md](paper_analysis.md).

## 1. Time model

| Symbol | Meaning | Faithful profile | Scaled dev profile |
|---|---|---|---|
| `S` | slot length (paper: "minute", "time sequence") | 60 s | 15 s |
| `K` | slots per round | 5 | 5 |
| `T_round = K·S` | round (cycle) length | 300 s | 75 s |
| rounds | rounds per run | 10 (paper) or more | 20–40 |

All durations in configs are expressed in slots so the scaled profile is the same experiment, faster.
Results always state which profile produced them.

## 2. Workloads

### 2.1 Events

Seven producers (CO, NO₂, O₃, PM10, PM2.5, SO₂, VOCs), rate `λ` events/s each (default 5/s, paper used
≈167/s). Values from a seeded per-sensor random walk with a daily-like sinusoid, so payloads are
realistic but irrelevant to retention. Each event carries `event_id` (deterministic: `<type>-<run start ns>-<seq>`, so reruns are comparable), `sensor_id`,
`event_type`, `value`, `produced_at` (ns), `seq` (per sensor), `round`, `slot`.

### 2.2 Paper scenarios (faithful)

| Group | Revisit rule at the start of slot `j` of every round |
|---|---|
| `full` | read all events of the current round produced in slots `1..j-1` |
| `certain-part` | when a configured trigger fires (default: slot 3), read slot 2 |
| `regular` | read slot `j-1` |
| `certain-key` | read PM2.5 events of slots `1..j-1` |
| `*-intermittent` | as above, only in the paper's listed rounds (C1: 1,3,5,7; C2: 1,3,4,5,7; C3: 1,2,3,4,7,8,9; C4: every round) |

### 2.3 Drift scenarios (for PCDD, ground-truth change points recorded in config)

| ID | Description |
|---|---|
| D1 stable | `regular` revisits every round, unchanged (false-alarm measurement) |
| D2 gradual | revisit lookback grows from 1 slot to 4 slots linearly over rounds 10–20 |
| D3 sudden | at round 12, `certain-part` switches from "every round, lookback 1 slot" to "every 3rd round, lookback 3 rounds" (the brief's 5-min → 1-h example, scaled) |
| D4 irregular | revisit times drawn from a seeded Poisson process; lookback uniform in [1, 6] slots |
| D5 unseen | at round 12 a new group (or a new key, e.g. CO for `certain-key`) starts revisiting |

All schedules are declarative YAML under `experiments/workloads/`; the simulator never hardcodes a
period anywhere the analysis can read.

## 3. Labels: retention time

For event `e`, group `g`, using **access records** (not committed offsets):

```
R_g(e) = max{accessed_at(g, e)} − produced_at(e),   over all access kinds (real-time read included)
R(e)   = max_g R_g(e)
```

* **Censoring.** `R_g(e)` is only final once no further access can happen. We treat it as final when
  `now − produced_at(e) ≥ H`, with `H` = label horizon (default `3·T_round`, configurable; must be ≤
  the default class retention). Events younger than `H` are **excluded** from training and validation.
  This is also why the accuracy gate is inherently delayed (motivation for PCDD).
* **Paper aggregation (faithful).** Per `(group, round, slot, type)` cell: mean of `R_g(e)`, then
  rounded **up** to whole slots. This cell table is the faithful training set.
* **Per-event variant.** Same features, per-event target in seconds, for the error-distribution
  analysis.
* Missed accesses (`miss` records) are kept as labels too: the consumer *wanted* the event at that time,
  so the requirement exists even though the event was gone.

## 4. Features

| Set | Features | Available at prediction time? |
|---|---|---|
| **F0 faithful** | `slot` (time sequence in round), `event_type` (categorical), one model per group | Yes, both known when the event is produced |
| **F1 extended** (reported separately) | F0 + `R` of the same cell in the previous 1, 2, 3 finalised rounds; revisit count of the group in the previous finalised round; `phase = (t mod P̂)/S` from detected period `P̂` | Yes, only finalised past rounds; `P̂` from data before the prediction round |

F1 is added only to quantify the value of history features; every result table states F0 or F1.
Leakage tests (M3/M5) assert that no feature row references a round ≥ the prediction round or a label
that was not final at prediction time.

## 5. Periodicity detection (FFT + peak detection)

Input per group: **revisit-count series** `x[n]` = number of revisit requests in bin `n`, bin width
`Δ = S/6` (10 s faithful), over an observation window `W ≥ 4` candidate cycles. A second series, the
per-slot mean retention (the paper's Fig. 3 signal), is analysed the same way for comparison.

Steps:

1. Reject if `W` covers fewer than 2 cycles of the longest period of interest or < 3 non-zero bins →
   `periodic = false, reason = insufficient_data`.
2. Remove mean, apply a Hann window, `rfft`, power spectrum `|X(f)|²`; drop DC and periods > `W/2`.
3. `scipy.signal.find_peaks` on the spectrum with prominence ≥ `ρ · max` (default ρ = 0.2); dominant
   period `P̂ = 1/f*`, refined by parabolic interpolation around the top bin.
4. **Significance:** compare the peak power with the max-peak distribution from 200 seeded shuffles of
   `x`; `periodic = true` if p < 0.01.
5. **Time-domain peak detection** (the paper's second Table I column): `find_peaks` on the smoothed
   series, median spacing between peaks → `P̂_peaks`. Report both, plus their agreement.
6. Output: `{period_fft_s, period_peaks_s, power_ratio, p_value, periodic, reason}`.

Validation (M4): compare `P̂` with the configured schedule period (which the analyser never reads), and
report failures on D4 irregular and intermittent workloads instead of hiding them.

## 6. LightGBM training and evaluation

* Split: **chronological by round**. Train on rounds `[r0, r−2]`, validate (gate) on round `r−1`
  (most recent finalised), report test results on later rounds when available. Never random.
* `lightgbm.LGBMRegressor(objective="regression", n_estimators=200, learning_rate=0.05,
  num_leaves=15, min_child_samples=5, random_state=seed, deterministic=True, force_row_wise=True,
  n_jobs=1)` as a starting point; small grid on the train rounds only. Seeds fixed (`seed=42` + runs
  over 3 seeds).
* Saved: `ml/artifacts/<model_id>/model.txt`, `metadata.json` (features, rounds, seed, versions,
  metrics, training time), `predictions.json`.

**Metrics** (on the held-out round(s), in seconds and in slots):

| Metric | Definition |
|---|---|
| MAE | mean `|ŷ − y|` |
| RMSE | `sqrt(mean (ŷ − y)²)` |
| R² | `1 − SS_res/SS_tot` (undefined if `y` is constant → reported as n/a) |
| Error distribution | histogram and quantiles (5, 50, 95 %) of `ŷ − y` |
| **Safe-coverage** (our gate metric) | fraction of held-out events with `ceil_slot(ŷ) + margin ≥ y` — i.e. would not have been deleted before their last access under the class rule |
| Tolerance accuracy | fraction with `|ceil_slot(ŷ) − ceil_slot(y)| ≤ 1` slot |
| Under-prediction rate | `1 − safe-coverage` |
| Training time, inference latency | wall clock, measured per run |

**Gate:** adaptive policy is allowed only if safe-coverage ≥ `θ` (default 0.90, configurable 0.80–0.99)
on the most recent finalised round. Rationale and the paper ambiguity: paper_analysis.md §11.

## 7. Retention classes and margin

`required(cell) = max_g ceil_slot(ŷ_g(cell)) + m` with margin `m` = 1 slot (paper). Class = smallest
class in the ladder ≥ `required`; above the ladder → `default`. Cells with no prediction → `default`.
Policy switches at round boundaries only.

## 8. Metrics for the system evaluation

| Metric | Definition | Source |
|---|---|---|
| Storage (time-avg, peak) | Sum of on-disk partition bytes of a namespace's data topics, sampled every `S/4` via `DescribeLogDirs` | controller sampler |
| Storage ratio | storage(config) / storage(B2 conservative) | derived |
| Retrieval success | revisit-requested events delivered / revisit-requested events | access + miss records |
| Premature losses | requested events that were already deleted (`miss`), count and % | miss records |
| Expiry lag | actual deletion time − (`appended_at + retention.ms`) per segment | log-start-offset polling |
| Throughput | events/s processed per consumer group | consumer counters |
| Retrieval latency | time from revisit request to last requested event delivered (p50/p95) | consumers |
| Policy changes | routing-table versions with any cell change | audit log |
| Fallback time | fraction of wall time the namespace routed all cells to default | audit log |
| Training / retraining | count and wall time per training run | controller |
| Drift delay, FP, FN | see [innovation.md](innovation.md) §6 | PCDD log vs workload ground truth |
| Hot/cold bytes, cold-read fraction, tiered latency | see [tiering.md](tiering.md) §4 | log dirs, remote store, consumers |
