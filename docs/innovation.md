# Extension: Proactive Consumer-Pattern Drift Detection (PCDD)

Status: **designed in Milestone 0, implemented in Milestone 7** (`internal/drift`; results in `experiments/results/pcdd` and [results.md](results.md)). Implementation differences: exact-window ADWIN (not ADWIN2 buckets), an added novelty check, and namespace-wide fallback only. This is our proposed engineering extension to iKafka. We have not
done a literature review that would justify calling it novel research; drift detection with ADWIN is
well established (Bifet & Gavaldà, 2007). What is ours is applying it to consumer access behaviour to
drive a retention safety fallback in Kafka.

## 1. Problem

iKafka's safeguard reacts to **prediction accuracy**. In a retention system that check is necessarily
late:

* A retention label `R(e)` (last access − production) is only known once the event can no longer be
  accessed, i.e. after the label horizon `H` (methodology.md §3). Until then the accuracy of today's
  predictions is unknown.
* Meanwhile the routing table keeps sending new events to short classes based on the old pattern. If a
  consumer that used to look back 1 slot now looks back 3 rounds, every event written since the change
  may be deleted before it is needed, and the accuracy gate only sees this `H` later.

## 2. Idea

Monitor the **input behaviour** (what consumers actually do) instead of the model's error, and react
the moment it departs from the behaviour the current model was trained on:

| Mechanism | Watches | Signal available | Reaction |
|---|---|---|---|
| Accuracy gate (paper) | model error on finalised labels | after horizon `H` | default if safe-coverage < θ |
| **PCDD (ours)** | consumer access stream vs the trained reference | at access time (within a slot) | default immediately, trigger retraining, resume only after revalidation |

Both run together. PCDD never relaxes the gate; it can only make the system more conservative.

## 3. Monitored signals

For each consumer group `g`, at every slot tick `t`, the monitor computes from access records:

* `c_t` = number of revisit requests in slot `t`
* `d_t` = max lookback depth of revisits in slot `t` (`accessed_at − produced_at`, seconds; 0 if none)

Raw values are periodic by design (e.g. `certain-part` is active only in slot 3), and ADWIN on a
periodic stream would mostly measure the cycle. So we **phase-normalise** against a reference profile
built from the same window the current model was trained on:

```
phase(t)      = slot index within the detected period P̂ (from the FFT step; fixed round length K if not periodic)
μ_c[phase], μ_d[phase] = reference means per phase over the training window
x_t^c = clip(|c_t − μ_c[phase(t)]| / C_max, 0, 1)
x_t^d = clip(|d_t − μ_d[phase(t)]| / H,     0, 1)
```

Under unchanged behaviour the residuals stay near a stable mean; a change in frequency, lookback depth
or timing raises the mean. Silence also shows up (expected revisits missing ⇒ residual > 0). Both
streams are bounded in [0, 1], which the ADWIN bound assumes.

## 4. ADWIN

ADWIN keeps a variable-length window `W` of recent values (compressed in an exponential histogram of
buckets, O(log |W|) memory). After each value it checks every split `W = W0 · W1` and drops the older
part when

```
|μ̂_W0 − μ̂_W1| ≥ ε_cut,  ε_cut = sqrt( (1/(2m)) · ln(4/δ') ),  m = 1/(1/|W0| + 1/|W1|),  δ' = δ/|W|
```

This is the Hoeffding-bound form from Bifet & Gavaldà (2007). Their practical variant (and river's)
uses the variance-aware bound `ε_cut = sqrt((2/m)·σ²_W·ln(2/δ')) + (2/(3m))·ln(2/δ')` together with the
exponential-histogram buckets (ADWIN2). We will implement the variance-aware ADWIN2 and keep the
Hoeffding form as a test oracle. Parameters:

| Parameter | Default | Trade-off |
|---|---|---|
| `δ` (confidence) | 0.002 | smaller → fewer false alarms, longer delay |
| `min_window` (grace) | 2 · K slots | no detection until the reference window holds ≥ 2 cycles |
| `min_effect` | 0.10 | ignore statistically significant but tiny mean shifts |
| `confirm` | 1 of 2 streams, sustained for 2 consecutive slot checks | suppresses single-slot spikes |
| `cooldown` | 1 round after a retrain | avoid re-triggering on the transition itself |

Implementation: Go (`internal/drift`), unit-tested on synthetic streams, and cross-checked against
`river.drift.ADWIN` (river 0.27) on shared seeded fixtures, so detection points must agree within a
documented tolerance (river uses a slightly different bucket/check schedule).

## 5. State machine (per group; any group in drift forces the namespace to default)

```
          unseen group/key                         ADWIN alarm confirmed
COLD_START ───────────────▶ FALLBACK ◀──────────────────────────────────── ADAPTIVE
   │                          │  collect ≥ N_post rounds after change             ▲
   │                          ▼                                                    │
   └────────────────────▶ RETRAINING ──▶ VALIDATING ── safe-coverage ≥ θ and no ──┘
                                            │           new alarm during validation
                                            └── fail ──▶ FALLBACK (retry next round)
```

* **FALLBACK:** all cells routed to `default` from the next routing decision (immediately, not at the
  next round boundary, because the risk is to data being written now).
* **RETRAINING:** train only on post-change rounds (`N_post` default 3), so the new model reflects the
  new behaviour; new reference profile and ADWIN reset after training.
* **VALIDATING:** standard gate on the most recent finalised post-change round.
* Global vs per-scope fallback: since class topics are shared, a drifting group can affect any cell, so
  the default is namespace-wide fallback. Per-group scoping is a config option, off by default.

## 6. Evaluation

Compared on identical workloads (experiments.md):

* **B3 iKafka-style:** periodic retraining every `R_train` rounds + accuracy gate.
* **PCDD:** the same + drift-triggered fallback/retrain.

| Metric | Definition |
|---|---|
| Detection delay | first confirmed alarm time − ground-truth change time (slots); for gradual drift, measured from the start of the ramp |
| False positive | alarm with no ground-truth change in `[t − tol, t]`, `tol` = 1 round; rate = FP alarms per 100 rounds of stable behaviour |
| False negative | ground-truth change with no alarm within `D_max` (default 3 rounds) |
| Premature losses | requested events already deleted (main QoS outcome) |
| Storage | as methodology.md §8 |
| Retrieval success | as methodology.md §8 |
| Fallback time | % of wall time in FALLBACK/COLD_START |
| Retraining frequency | trainings per 100 rounds, and their wall time |

Expected trade-off (hypothesis, to be measured, not assumed): PCDD reduces premature losses after
sudden/gradual drift at the cost of more time on default retention (more storage) and some false
alarms on irregular workloads.

## 7. What PCDD is not

* Not a replacement for the accuracy gate, and not a re-implementation of it on a different metric.
* Not a predictor of the *new* pattern; it only says "the old one no longer holds".
* Not protection against adversarial consumers (paper limitation stays).
