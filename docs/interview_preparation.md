# Interview preparation

> **How to use this file.** The answers describe what the project does and
> why. They are written in the third person ("the system", "the project") on
> purpose. Before saying "I built X" in an interview, make sure you have
> worked through that part of the code yourself and can change it. The
> numbers come from [results.md](results.md); quote them with their
> conditions (accelerated clock, single broker, 3 seeds).

## 1. Two-minute pitch

Kafka keeps data for a fixed time per topic, usually days. Many consumers,
though, only go back a few minutes: to recompute an aggregate, to recover
after a crash, or to re-read one sensor. The iKafka paper (IEEE EDGE 2025)
proposed learning how far back consumers actually look and keeping each
event only that long.

This project rebuilds that idea on stock Kafka 4.4. A Go harness produces an
air-quality stream and runs scripted consumers that re-read history in the
paper's four patterns. A monitor turns every re-read into a retention label.
Python finds the consumers' periods with an FFT and trains a LightGBM model per
consumer. A Go controller maps predictions plus a one-slot margin onto fixed
retention-class topics, because Kafka has no per-message TTL and lowering a
topic's retention would delete data retroactively. A safety gate sends
everything to a 24 h default whenever the model cannot be trusted.

Two engineering extensions sit on top. PCDD watches consumer behaviour with
ADWIN plus a novelty check and falls back as soon as behaviour changes,
instead of waiting four rounds for labels to show the model is wrong. AHCT
uses Kafka tiered storage to move each class to the cold tier once most
re-reads are over.

On the benchmark (7 workloads × 3 seeds, everything on one identical
stream, accelerated clock, one broker), the paper-style controller lost no
events on stable consumers and, after its warm-up, used 30–51% less storage
than the smallest static retention that also loses nothing. When consumer
behaviour changed, PCDD cut the events lost afterwards by 52–99% compared with
the paper-style controller, and adding AHCT kept that protection while holding
13–17× less data on the broker's local disk. The honest caveats: ADWIN itself
did not catch the sparse changes (the novelty and new-consumer checks did),
the first changed request can still miss, and the paper's 5.51× is not
reproduced as such (2.1× mean and about 3× peak against 24 h in 32-round runs).

## 2. Kafka fundamentals

**Why Kafka?** A durable, ordered, replayable log. Consumers keep their own
position (offset), so re-reading the past is a seek, not a special query. That
replay ability is exactly what makes retention a QoS question: delete too
early and a consumer that goes back finds nothing.

**Topics, partitions, offsets.** A topic is split into partitions; each
partition is an append-only log where every record has an increasing offset.
Ordering holds within a partition. The project uses one partition per topic so
offsets map directly to time order.

**Consumer groups.** Members of a group share the partitions of a topic; each
group tracks its own committed offsets, so groups are independent readers. The
real-time consumer is a group; backtracking reads use direct partition
assignment and seek, because a re-read should not disturb the group's
committed position or trigger rebalances.

**Backtracking.** The real-time consumer records, for every (round, slot,
event type), the offsets of the events. A backtracking request ("the last 3
slots of PM2.5") becomes a list of offset ranges that are read directly. If
the first wanted offset is below the partition's log start offset, the data
was deleted: that is a **miss**.

**Retention policies.** `cleanup.policy=delete` with `retention.ms` /
`retention.bytes`, enforced per closed segment by a periodic check; or
`compact`, which keeps the latest value per key. Tiered storage adds
`local.retention.ms`: how long segments stay on the broker's disk before only
the remote copy remains.

**Why static retention is inefficient.** It has to cover the worst consumer
for all data. If one consumer occasionally re-reads 2 hours back, everything
is kept for 24 h "to be safe", even data that nobody will read again after a
minute. Static short retention is the other failure: it is cheap but loses
data that a consumer still needs (B1-1 in the benchmark).

## 3. The method

**Labels.** For each event and consumer group: last re-read time minus
production time, 0 if never re-read. A label is final only after H = 4 rounds;
before that a later re-read could still extend it (right censoring).

**Features.** The paper's two: position in the round (slot, the paper's
"minute") and event type (the paper's "variable"). An optional F1 set adds
lagged cell means from rounds that were already final; a test asserts that no
feature uses rounds ≥ r − H.

**FFT.** Consumer requests are binned per slot and transformed; spectral peaks
are candidate periods. Pulse trains put a lot of power on harmonics, so each
candidate is checked with the autocorrelation at that lag and the shortest
well-supported one wins (AUTOPERIOD-style). Significance comes from a shuffle
test. Result: correct on the paper workload, wrong on 9-round intermittent
cycles with only 20 rounds of data (documented in
`experiments/results/periodicity/README.md`).

**Why LightGBM.** Small tabular data, categorical features, non-linear
interactions between slot and type, CPU training in tens of milliseconds, and
it is what the paper used. A per-cell lookup table would also work for the
paper workload; the model matters more once lag features are added.

**Retention time.** Promised retention = (ceil(prediction / slot) + 1 margin
slot) × slot, then rounded up to the next class on the ladder 1, 2, 3, 4, 5, 8,
12, 16, 24 slots. Kafka deletes late, never early (measured 2–4 s late on a
10 s class), so the promise is a lower bound.

**The controller.** Fixed class topics created once; per round it decides
which class each (slot, type) cell goes to and swaps an immutable routing
table that the producer reads. Shortening a class never touches data already
written.

**The accuracy safeguard.** The paper falls back to the default retention
when accuracy is low but never defines accuracy. Here a model is used for a
consumer only if, on the two most recent final rounds it did not train on, at
least 90% of re-read events would have been covered by the promised retention
(safe-coverage) and there were at least 20 such events. Otherwise that
consumer's cells go to the 24 h default. Also default when there is no model,
when the model is older than 6 rounds, or when drift is open.

## 4. Extensions

**Concept drift.** The relationship the model learned (slot, type → how far
back consumers read) changes: a recovery job starts reading an hour back
instead of five minutes. The old model then under-promises and data is
deleted before it is needed.

**ADWIN.** Keeps a window of recent values and drops the older part whenever
two sub-windows have means that differ by more than a Hoeffding-style bound
(δ = 0.002). It needs no fixed window size. The Go implementation matches
river's ADWIN detection points within 12 samples on shared fixtures.

**PCDD.** Per consumer group, two residual streams (requests per slot and
maximum lookback per slot, minus the phase profile of the model's training
window) feed ADWIN. Two direct checks complement it: a lookback far outside
anything seen in training (novelty), and a group the model has never seen.
On an alarm: all cells to the default class immediately; retrain on
post-change rounds only; resume when that model passes the gate.

**How the extensions differ from the paper.** The paper retrains and
re-checks accuracy periodically; it can only notice a change once labels for
the new behaviour are final, H rounds later. PCDD acts on the access stream
directly. AHCT is outside the paper's scope: the paper decides when data is
deleted; AHCT decides where it lives until then.

**Is it novel?** No claim of academic novelty. ADWIN, drift-triggered
retraining and tiered storage are established. The project's contribution is
the integration with a retention controller and a measured comparison.

## 5. Failure handling

**Kafka down.** At start the run fails fast. Mid-run the clients retry; no
data can be deleted early because deletion happens inside the broker on its
own schedule. Tiering calls that fail are recorded and the tierer marks itself
degraded without touching retention (unit-tested with an unreachable broker).
Not fault-injected end to end.

**Model unavailable.** No model, trainer crash, stale model (older than 6
rounds) or gate failure → default class. Unit tests cover each case; the audit
log records the reason.

**Preventing early deletion.** (1) Never lower a topic's retention; route new
events instead. (2) A margin of one slot plus rounding up to the next class.
(3) The gate. (4) Labels only from final rounds, so training never sees
truncated futures. (5) PCDD to catch changes before labels do. (6) Kafka
itself deletes late, never early (tested).

## 6. Trade-offs and limitations

**Storage vs QoS.** Short static retention is cheapest and loses data;
24 h static never loses data and grows without bound; adaptive retention
bounds storage but pays for the warm-up period and for every fallback. PCDD
spends more storage (more time on default) to lose less data after a change;
AHCT makes that fallback cheaper on local disk by moving default data to cold
storage. See the measured table in [results.md](results.md).

**Limitations** (full list: [limitations.md](limitations.md)): topic-level not
per-message retention; accelerated clock; one broker; filesystem cold tier;
F0 features cannot model intermittent or random access; PCDD is reactive at
the first changed request; three seeds.

## 7. Diagrams

Data path:

```
producer ─▶ Policy.Route(cell) ─▶ class topic cNN (retention = NN slots) ─▶ deleted after NN slots
                                  default (24 h) when no model / gate fail / drift
consumers ─▶ offset index ─▶ backtracking reads ─▶ hits / misses ─▶ monitor ─▶ labels
labels (final after H rounds) ─▶ LightGBM per group ─▶ predictions.json ─▶ gate ─▶ routing table
```

PCDD state machine:

```
NO_MODEL ──first model──▶ ADAPTIVE ──alarm (ADWIN / novelty / unseen group)──▶ FALLBACK
                              ▲                                                    │
                              └──── post-drift model passes the gate ◀── retrain on post-change rounds
```

## 8. Likely follow-up questions

* *Why not just lower `retention.ms` on one topic?* It is retroactive: data
  written under a 1-hour promise would be deleted at once.
* *Why not `DeleteRecords`?* It truncates a prefix only; one long-lived record
  blocks all short-lived ones behind it.
* *What does the margin cost?* Up to one slot of extra storage per event, plus
  rounding to the class ladder.
* *How do you avoid leakage?* Labels are final after H rounds; training uses
  only final rounds; validation rounds come after training rounds; lag
  features use rounds ≤ r − 1 − H and are asserted in tests.
* *Why safe-coverage and not MAE?* Under-prediction loses data, over-prediction
  only costs storage. Coverage measures the dangerous side directly.
* *Why 0.90?* A configurable trade-off; with the one-slot margin the paper
  workload reaches 1.0, so 0.90 only rejects models that are clearly wrong.
* *How fast does PCDD react, and what does it miss?* See the detection table in
  results.md; ADWIN alone is slow on sparse changes, the novelty check is
  immediate for out-of-range lookbacks, and the first changed request can still
  miss.
* *What happens with many partitions or brokers?* The design does not depend on
  partition count (offset index per partition); it has only been run with one
  partition and one broker.
* *How would this run in production?* Split the harness into a producer-side
  router, a monitor fed by an access topic and a controller service; the M0
  design in architecture.md §8 describes that split.
