# Limitations

What this project does **not** show, and where its numbers should not be
over-read. Measured results are in [results.md](results.md).

## Relation to the paper

* **Not a full reproduction of iKafka.** We reproduce the core loop (access
  monitoring → retention labels → FFT periodicity → LightGBM → retention-class
  topics with a margin → accuracy fallback) on a local single broker with a
  synthetic air-quality stream and scripted consumers. The paper's testbed,
  data and exact consumer code are not available.
* **The paper's "accuracy" is undefined**, so our gate uses safe-coverage
  (share of revisited events whose promised retention covers the actual
  revisit). Numbers are not comparable with the paper's accuracy figures.
* **The 5.51× storage figure is not reproduced as such.** It is a peak-memory
  ratio for one consumer against a 24 h default over about 70 minutes. Any
  ratio against a 24 h baseline depends on run length and on how long the
  system runs before the first model exists (see "warm-up" below). We report
  our own measured ratios and storage growth rates instead.
* **Time is accelerated**: 5 s slots, 5 slots per round (25 s rounds) instead
  of 60 s slots. `configs/faithful.yaml` keeps 60 s slots but the benchmark
  was not run at that scale.
* Split is chronological, not the paper's random 70/30, to avoid training on
  the future.

## Retention semantics

* **Topic-level, not per-message retention.** Retention is a property of a
  class topic; an event's retention is the class it was routed to when it was
  written. Rounding up to the next class wastes some storage.
* **Deletion is late, never early.** Kafka deletes whole segments after the
  retention check; we measured 2.1–4.1 s of extra life for a 10 s class.
  Storage numbers include this.
* **Warm-up.** Until the first model passes the gate (round 11 with the
  default settings), everything goes to the 24 h default class and stays
  there for the rest of a run. In short runs this dominates the adaptive
  configurations' storage.

## Model and safeguard

* F0 features (slot, event type) cannot express intermittent rounds or random
  access. On those workloads the gate fails and the controller falls back; the
  safety comes from the fallback, not from a better model.
* The gate is evaluated on the most recent final rounds only (H = 4 rounds of
  label delay). Behaviour that changes faster than that is not caught by the
  gate; this is the gap PCDD addresses.
* The gate validates on two rounds. For a random consumer that is too few:
  in `d4_irregular` a model passed the gate by chance in some rounds and the
  following random lookbacks were longer than promised (B3 lost 273–2366
  events per seed).
* One model per consumer group; a new group has no model until it has enough
  final history.

## PCDD

* **Reactive at the first changed request.** PCDD sees a change only once a
  consumer behaves differently, so the first request after a sudden change
  can already miss data that was routed under the old model. It reduces losses
  on the requests that follow, compared with waiting for the gate.
* **In the benchmark ADWIN did not detect any change**; every detection
  came from the novelty or unseen-group check.
* **ADWIN alone is slow or blind on sparse changes** (unit tests: about 10
  rounds for a dense shift, no detection for a change that occurs once every
  few rounds). The novelty check catches out-of-range lookbacks immediately,
  but it is a simple threshold rule, not a statistical test.
* Fallback is namespace-wide (class topics are shared), which costs storage
  for groups that did not change.
* Not novel research: ADWIN and the idea of drift-triggered retraining are
  established. The contribution is the engineering integration with a
  retention controller, with a measured comparison.

## AHCT

* The cold tier is the Aiven plugin's **filesystem** backend on the same
  disk, so cold reads are not slower in a way that reflects S3 or HDFS, and
  "cold bytes" cost the same disk here. The measurement shows *where* data
  lives, not real cost savings.
* Hot windows only apply to closed segments; with 1 s segments that is close
  to exact, with larger segments it is not.
* The quantile (0.9) and margin are fixed; the cost-aware variant in
  [tiering.md](tiering.md) is not implemented.

## Engineering

* Single broker, single partition per topic, replication factor 1.
* The benchmark runs all components in one process per run (see
  [architecture.md](architecture.md) §8). It is a research harness, not a
  deployable service.
* Kafka outages mid-run are not fault-injected; behaviour is argued from the
  design (deletion only happens inside the broker) and from the AHCT
  Kafka-down unit test.
* The sandbox where the benchmark ran limits open files to 20 000 per
  container, which capped the number of parallel runs.
* Results come from 3 seeds per workload; that is enough to see large effects,
  not to resolve small ones.
