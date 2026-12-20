# Retention model evaluation (Milestone 5)

Offline evaluation of the LightGBM retention regressor on the same three
observation runs used for periodicity (20 rounds, slot 5 s, seed 42).
Regenerate with:

```bash
.venv/bin/python -m ml.evaluation.evaluate --run-dir experiments/runs/observe/<run-id> --out experiments/results/model/<workload>
```

## Setup

* One model per consumer group (the paper trains per consumer).
* **F0** = the paper's features: slot-in-round (the paper's "minute in round")
  and event type (the paper's "variable").
* **F1** = F0 plus lag features: per-cell mean label and revisit count from
  rounds `<= r - 1 - H`, i.e. only labels that were already final when round
  `r` started. `assert_no_leakage` checks this in the tests.
* **Split**: chronological, not the paper's 70/30. Rounds 1–13 train, rounds
  14–16 test. Rounds 17–20 are dropped because their labels are
  right-censored (the run ended before late revisits could happen).
* **Safe-coverage** is the reliability metric used by the controller's gate:
  the share of revisited events for which `(ceil(pred / S) + margin) * S >=
  actual`, with margin = 1 slot. The paper reports an "accuracy" but never
  defines it, so we do not compare against its number.

## Measured results (F0, revisited test events)

| workload | group | MAE (s) | safe-coverage | n revisited |
|---|---|---|---|---|
| w_paper | full | 1.00 | 1.000 | 1680 |
| w_paper | certain_part | 0.25 | 1.000 | 420 |
| w_paper | certain_key | 0.14 | 1.000 | 240 |
| w_paper | regular | 1.25 | 1.000 | 2100 |
| w_paper_int | full | 4.38 | **0.675** | 1120 |
| w_paper_int | certain_part | 0.33 | 1.000 | 280 |
| w_paper_int | regular | 2.10 | 1.000 | 840 |
| w_paper_int | certain_key | 0.18 | 1.000 | 300 |
| d4_irregular | adhoc | 6.16 | **0.744** | 1260 |
| d4_irregular | regular | 1.25 | 1.000 | 2100 |

Full tables (both feature sets, all events, fit time, inference latency) are
in `<workload>/evaluation.md`; per-cell heatmaps (actual vs predicted, the
paper's Fig. 4 view) in `<workload>/heatmap_<group>.png`; error histograms in
`<workload>/error_distribution.png`.

## What this shows

* On the regular paper workload the model is reliable for every group:
  coverage 1.0 with a 1-slot margin.
* It is **not** reliable on intermittent rounds (`w_paper_int/full`: 0.675)
  or random access (`d4_irregular/adhoc`: 0.744). F0 features cannot express
  "which round of the cycle" or randomness. With the gate threshold at 0.90
  these groups fail the gate and the controller keeps their cells on the
  default class. This is the intended behaviour of the accuracy safeguard, not
  a tuning failure.
* F1 (lags) improves MAE in some unreliable cases (intermittent `full`
  4.38 → 2.95 s) but does not make coverage reach 0.90, and it lowers
  coverage for `adhoc` (0.744 → 0.633). F0 stays the default; F1 is an option.
* R² is near zero or negative for `regular`: its labels are almost constant
  (about one slot plus timing jitter), so R² is not informative there.
* Training cost: 0.03–0.17 s per group model on CPU; inference 2–5 µs per row.

These are single-seed numbers from 20-round runs; the benchmark milestone
repeats the full pipeline over several seeds.
