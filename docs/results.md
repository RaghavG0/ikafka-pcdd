# Results and discussion

All numbers are means ± standard deviation over 3 seeds, copied from the
generated tables in
[experiments/results/bench/tables.md](../experiments/results/bench/tables.md)
(per-run values: `per_run.csv`). Earlier single-run checks are in
`experiments/results/{periodicity,model,controller,pcdd}/README.md`.

## Setup

* Kafka 4.4.0, one broker in Docker, Aiven tiered storage with a filesystem
  cold tier, 4-CPU sandbox.
* Accelerated clock: 5 s slots, 5 slots per round, 32 rounds per run (about
  13 minutes). 7 event types at 4 events/s each.
* 7 workloads × seeds 1, 2, 3 = 21 runs, 7 runs in parallel. In every run one
  producer fans the same events out to all 10 configurations.
* Configurations: **B1-N** static N slots (1, 2, 3, 5); **B2** static 24 h;
  **B3** adaptive, paper-style; **PA** adaptive + PCDD with ADWIN and the
  unseen-group check only; **P** adaptive + full PCDD (with novelty); **B4**
  static 24 h with tiered storage (hot window 5 slots); **T** = P + AHCT.
* Harness health: requests were issued at most 0.22 s late (p99 ≤ 0.09 s)
  against their schedule. A first attempt at the benchmark ran the controllers
  inside the slot scheduler; their training snapshots made requests up to
  3.0 s late in retrain rounds. That was fixed (controllers now run
  concurrently, `internal/bench/runner.go`) and all 21 runs were repeated; the
  first attempt's runs are not used.

## 1. Stable workloads: does adaptive retention work?

| workload | config | retrieval success | hot storage vs B2 (mean, rounds 12–32) | peak vs B2 | footprint after warm-up (MiB) |
|---|---|---|---|---|---|
| w_paper | B1-3 static 3 slots | 0.9499 ± 0.0017 | 29.22× smaller | 35.71× | 0.038 |
| w_paper | B1-5 static 5 slots | 1.0000 | 18.56× | 24.32× | 0.060 |
| w_paper | B3 adaptive | 1.0000 | 2.08 ± 0.01× | 3.03× | 0.042 |
| d1_stable | B1-5 | 1.0000 | 18.97× | 24.91× | 0.057 |
| d1_stable | B3 | 1.0000 | 2.09 ± 0.03× | 3.10× | 0.028 |
| w_paper_int | B1-5 | 1.0000 | 18.61× | 24.45× | 0.059 |
| w_paper_int | B3 | 1.0000 | 1.11× | 1.15× | 0.501 |

* **B3 never lost an event** on the stable workloads and stopped growing once
  the first model was approved (storage growth 0.000 MiB per round in rounds
  12–32, against 0.055 for B2).
* **Against B2 the reduction is only about 2×**, because everything produced
  before the first approved model (rounds 1–10) sits in the 24 h default class
  for the rest of the run. The paper's 5.51× is not reproduced; it is a
  run-length-dependent peak ratio and we make no claim about it.
* **Without the warm-up**, B3 needs 0.042 MiB on `w_paper` and 0.028 MiB on
  `d1_stable`, against 0.060 / 0.057 MiB for the smallest static setting that
  loses nothing (B1-5): 30% and 51% less, without having to know the right
  static value in advance. B1-3 is smaller than B3 on `w_paper` but loses 5%
  of requested events.
* **Intermittent rounds (`w_paper_int`)**: the gate rejected the `full`
  group's model (F0 features cannot express a 9-round cycle), so its cells
  stayed on the default class: no losses, little saving (1.11×). This is the
  accuracy safeguard doing its job.
* **Random access (`d4_irregular`)**: B3 lost 1157 ± 1084 events (273, 833
  and 2366 per seed; success 0.963 ± 0.034). The audit logs show why: the
  random group's model failed the gate in most rounds (safe-coverage 0.39–0.8)
  but **passed in some rounds by chance** (1.0 on the two validation rounds),
  and the next random lookbacks were longer than promised. Two validation
  rounds are too few to judge a random consumer; this is a weakness of the
  gate, not only of the model.

## 2. Behaviour changes: PCDD

| workload | config | detected within 3 rounds | first alarm (slots after change round start) | lost events after change | success after change | footprint after warm-up (MiB) |
|---|---|---|---|---|---|---|
| d2_gradual | B3 | – | – | 4397 ± 21 | 0.8531 | 0.126 |
| d2_gradual | PA (ADWIN only) | 0/3 | none | 4402 ± 33 | 0.8530 | 0.126 |
| d2_gradual | **P** | **3/3** | 4 (novelty) | **47 ± 4** | **0.9984** | 0.317 |
| d3_sudden | B3 | – | – | 3937 ± 113 | 0.8392 | 0.261 |
| d3_sudden | PA | 0/3 | none | 3942 ± 109 | 0.8390 | 0.261 |
| d3_sudden | **P** | **3/3** | 2 (novelty) | **1904 ± 49** | **0.9222** | 0.401 |
| d5_unseen | B3 | – | – | 3779 ± 16 | 0.8518 | 0.095 |
| d5_unseen | PA | 3/3 | 1 (unseen group) | 781 ± 4 | 0.9694 | 0.324 |
| d5_unseen | **P** | **3/3** | 1 (unseen group) | **780 ± 4** | **0.9694** | 0.324 |

* **PCDD cut losses after a change by 99% (gradual), 52% (sudden) and 79%
  (new consumer)** compared with the paper-style controller. B3 only reacts
  once labels for the new behaviour are final (H = 4 rounds later) and the gate
  fails.
* **What remains**: on `d3_sudden` the first changed request (lookback 15
  slots at round 16, slot 3) already finds data deleted, because it was routed
  under the old model. PCDD reacts to a change; it does not predict it.
* **ADWIN alone did not detect the gradual or the sudden change** within the
  run: both are sparse in the request stream (one request every few slots or
  rounds). The detections came from the novelty check (out-of-range lookback)
  and the unseen-group check. This matches the unit tests and is the main
  limitation of the ADWIN part.
* **False alarms**: none on `w_paper`, `w_paper_int` and `d1_stable` (9 runs);
  one alarm in one of three `d4_irregular` runs (random lookbacks crossed the
  novelty threshold). With PCDD, `d4_irregular` losses fell from 1157 ± 1084
  to 791 ± 498 at the cost of 63 of 160 slots on the default class.
* **Recovery**: only `d5_unseen` returned to adaptive retention (10 rounds
  after the change, once the new group had enough final history). On `d2` and
  `d3` the post-change models failed the gate every round, so P stayed on the
  default class until the end: safe, but it costs storage (footprint 0.317
  vs 0.126 MiB on d2).
* **Cost**: P spent 130–132 of 160 slots fully on the default class on d2/d3,
  against 50 for B3 (the warm-up).

## 3. Hot/cold tiering: AHCT

| workload | config | hot MiB | cold MiB | requests touching cold | p95 latency, hot-only / with cold reads (ms) | lost events |
|---|---|---|---|---|---|---|
| d2_gradual | P (no tiering) | 0.80 | 0 | – | – | 47 ± 4 |
| d2_gradual | B4 static tiered | 0.06 | 1.41 | 6.8% | 225 / 457 | 0 |
| d2_gradual | **T** | **0.05** | 1.06 | 6.8% | 217 / 458 | 56 ± 19 |
| d3_sudden | P | 0.99 | 0 | – | – | 1904 ± 49 |
| d3_sudden | B4 | 0.07 | 1.65 | 3.3% | 247 / 2387 | 0 |
| d3_sudden | **T** | **0.06** | 1.27 | 3.1% | 230 / 2351 | 1874 ± 35 |
| d5_unseen | B4 | 0.06 | 1.41 | 34.8% | 307 / 884 | 0 |
| d5_unseen | **T** | **0.05** | 1.07 | 24.9% | 403 / 839 | 725 ± 17 |
| w_paper | P | 0.53 | 0 | – | – | 0 |
| w_paper | **T** | **0.04** | 0.70 | none | – | 0 |

* **T keeps P's retention behaviour** (same losses within noise) while
  holding **13–17× less data on the broker's local disk** than P. AHCT makes
  PCDD's conservative fallback cheap on hot storage, which was the
  hypothesis in [tiering.md](tiering.md).
* Against static tiering (B4, hot window 5 slots), T holds slightly less hot
  data and less cold data (class retention still deletes), and on `d5_unseen`
  fewer requests had to go to the cold tier (24.9% vs 34.8%).
* **Cold reads are slow**: on `d3_sudden` requests that touched the cold tier
  had a p95 of about 2.4 s (± 1.0 s across seeds) against 0.23–0.25 s for hot-only requests. The cold
  tier here is a local filesystem; object storage would differ.
* **Total bytes go up with tiering**: B4 holds 1.37× B2's bytes (hot +
  cold), and T holds more than P in total (for example 0.74 vs 0.53 MiB on
  `w_paper`). Segments exist locally and remotely while inside the hot window,
  and the plugin writes an index and a manifest per segment (about 33% extra
  on 1 s segments, counted on the cold tier). Tiering moves bytes to cheaper
  storage; it does not reduce them.

## 4. Training and latency

* LightGBM retraining took 1.5–2.3 s per namespace when run alone (smoke
  runs) and 15–16 s on average (max 22 s) in the benchmark, where up to 26
  trainers ran at once on 4 CPUs. Retraining is asynchronous; a model is used
  from the first round boundary after it finishes.
* Request latencies (p95 200–1100 ms) are dominated by CPU contention from 7
  parallel runs and are only comparable within a workload. Adaptive
  namespaces read several class topics per request, which made them slower
  than B2 on `w_paper` (1078 vs 626 ms).

## 5. Summary

| Question | Answer from these runs |
|---|---|
| Does adaptive retention bound storage without losing data on stable consumers? | Yes: zero losses on w_paper, d1, w_paper_int; growth stops after the first model. |
| Does it beat the best static setting? | After warm-up, by 30–51% on the paper and stable workloads; overall, no, because of the warm-up in a 32-round run. |
| Does it reproduce 5.51×? | Not claimed. Mean 2.1×, peak 3.0–3.1× against 24 h in 32 rounds. |
| Does PCDD reduce losses after behaviour changes? | Yes: −99% (gradual), −52% (sudden), −79% (new consumer), at the cost of more time on the default class. |
| Is ADWIN doing the detecting? | Not on these workloads; the novelty and unseen-group checks did. |
| Does AHCT make the fallback cheaper? | On local disk, yes (13–17× less hot data than P); total bytes rise, and cold reads are slower. |
