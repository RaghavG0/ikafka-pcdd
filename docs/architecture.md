# Architecture

This describes the system **as implemented** (Milestones 1–9). Where the
implementation differs from the Milestone 0 design, §8 says how and why.

## 1. Design goals

1. Faithful to iKafka where the paper is specific; explicit where we adapt
   ([paper_analysis.md](paper_analysis.md)).
2. Stock Apache Kafka only: no broker changes, no custom storage layer.
3. Never shorten retention for data that was written under a longer promise.
4. Safe by default: if the model, the trainer, the drift detector or the
   tiering call fails or is unsure, events go to the conservative default class.
5. Small: one experiment binary, one Python package, one broker in Docker Compose.

## 2. Kafka retention semantics that shape the design

| Fact | Consequence |
|---|---|
| `retention.ms` deletes whole **closed segments** whose newest timestamp is older than the limit. | Expiry is per segment. A record is never deleted before `timestamp + retention.ms`, but can live longer. Measured lag on our broker: 2.1–4.1 s after a 10 s retention (`tests/integration/expiry_test.go`). |
| Lowering `retention.ms` applies **immediately to data already in the topic**. | We never lower a topic's retention. Classes are fixed; the policy only changes where *new* events go (§4). |
| There is no per-record TTL; `DeleteRecords` only truncates a prefix. | Per-event retention is approximated with retention-class topics, as in the paper. We do not claim per-message retention. |
| `segment.ms` may be below one minute in Kafka 4.x; `segment.bytes` ≥ 1 MiB. | Class topics and tiered topics use 1 s segments; untiered 24 h topics use 60 s segments to save file handles (`bench.Config.SegmentMsFor`). |
| `message.timestamp.type=LogAppendTime` | Retention is measured on the broker clock. |
| Lowering `local.retention.ms` on a tiered topic only moves closed segments to the remote tier; reads below the local log start are served from remote. | The hot window can be changed in place safely; AHCT does exactly that (§5). |

## 3. Components

```
                    experiment runner (cmd/ikafka, internal/bench), one process per run
 ┌───────────────────────────────────────────────────────────────────────────────────────┐
 │  producer ──fan-out──▶ every namespace: Policy.Route(event) → topic                     │
 │     (7 sensors,           b2:  <run>.b2.events.static                (24 h)             │
 │      seeded)              b3:  <run>.b3.events.c01 … c24, .default   (classes)          │
 │                           t:   same, tiered (local.retention.ms per class)              │
 │                                                                                         │
 │  per namespace:                                                                         │
 │    real-time consumer (group, regex) ──▶ offset index (round, slot, type) → offsets     │
 │    backtracker (4–5 groups from the workload file) ──seek/read──▶ Kafka                 │
 │         │ access / miss / request records                                               │
 │         ▼                                                                               │
 │    monitor: labels R_g(e), slot series, revisit ages ──▶ controller (adaptive ns only)  │
 │                                                          │ snapshot CSV                 │
 │    storage sampler: DescribeAllLogDirs (hot) + remote dir walk (cold) → storage.csv     │
 └──────────────────────────────────────────────────────────┼──────────────────────────────┘
                                                            ▼ subprocess, file contract
                                    ml/ (Python): features, FFT periodicity, LightGBM,
                                    validation metrics → predictions.json
                                                            │
             Kafka 4.4.0 (KRaft, 1 broker, Docker) ◀────────┘ kadm: CreateTopics,
             + Aiven tiered storage (filesystem cold tier)        IncrementalAlterConfigs
```

### 3.1 Producer (`internal/producer`)

Seeded value generator per variable (CO, NO2, O3, PM10, PM2.5, SO2, VOCs),
configurable rate. Each event carries `event_id, type, value, produced_at,
round, slot`. The router returns one topic per namespace, so every
configuration receives the identical event stream.

### 3.2 Consumers (`internal/consumer`)

* **Real-time** group consumer per namespace (regex over the namespace's
  topics). Builds the offset index: for each `(round, slot, type)` the
  `(topic, partition, offset)` of every event. This is the paper's "beginning
  and ending offset for each minute".
* **Backtracker**: for each request of the workload (group, window, keys),
  looks up offsets in the index and reads them with `ReadRange` (direct
  partition assignment and seek). Offsets below the log start offset are
  **misses** (the data was deleted before it was needed). Offsets below the
  *local* log start offset are **cold** reads.
* Every used event produces an access record; every request produces a
  request record (latency, hits, misses, cold, max age).

### 3.3 Workloads (`internal/workload`, `experiments/workloads/*.yaml`)

Declarative rules per consumer group and phase: `since_round_start` (the
paper's full revisit), `window` (slots, lookback, keys, rounds-in-cycle,
every-n-rounds), `random` (seeded). Change points are recorded in the file
and used only by the analysis, never by the detector.

### 3.4 Monitor (`internal/monitoring`)

Per event and group: last revisit time. Label `R_g(e)` = last revisit or miss
− production time, 0 if never revisited. Labels are **final** only once the
event is older than the horizon H (4 rounds), which prevents right-censored
labels and future information from entering training. It also keeps per-slot
request counts and maximum lookback (PCDD input) and revisit ages per cell
(AHCT input).

### 3.5 ML pipeline (`ml/`)

* `preprocessing/features.py`: F0 (slot, type) and F1 (+ lagged cell means
  from rounds ≤ r − 1 − H), with an explicit leakage assertion.
* `periodicity/fft.py`: FFT proposes, ACF verifies, shuffle test for
  significance, time-domain peak spacing as a second estimate.
* `training/train.py`: one LightGBM regressor per group on the last train
  window, chronological validation on the next rounds, writes
  `predictions.json` atomically. Exit code 3 = not enough final data.
* `evaluation/`: metrics (MAE, RMSE, R², safe-coverage, tolerance accuracy)
  and the offline evaluation used in Milestone 5.

**File contract instead of a model server:** the model's output for the next
round is a small table (cells × groups). Exporting it keeps Python off the hot
path and lets the controller keep working, on the default class, when Python
fails.

### 3.6 Controller (`internal/policy/adaptive.go`)

At every slot start (`OnSlot`):

1. PCDD (if enabled) is fed the finished slots and says whether adaptive
   retention is allowed. If not, routing switches to the default class
   **immediately, mid-round**.
2. At slot 1 of each round: launch a retrain when due (every 3 rounds, or
   every round during a drift episode, on post-drift rounds only), apply a
   finished model (gate), then decide the routing:
   * no model → default; model older than 6 rounds → default;
     drift episode open → default;
   * otherwise per cell: `required = max_g ceil(pred_g / S) + margin` slots,
     class = smallest class ≥ required. Cells of a group that failed the gate
     are pinned to the default class.
3. AHCT (if enabled) recomputes hot windows.

Every decision (retrain, gate, policy, drift_pending, tier, tier_error) is
appended to `<run>/<ns>/audit.jsonl`.

**Gate (the accuracy safeguard):** per group, model status ok, at least 20
revisited validation events, and safe-coverage ≥ 0.90, where safe-coverage
is the share of revisited validation events with
`(ceil(pred/S) + margin) · S ≥ actual`. A group with no revisits passes
(nothing to protect).

### 3.7 PCDD (`internal/drift`)

Exact-window ADWIN (cut rule as in MOA/river, cross-checked against river
0.27) on two residual streams per group: request count and maximum lookback
per slot, normalised against a phase profile of the model's training
window. Plus two direct checks: **novelty** (a lookback beyond the largest
seen in the reference window, with tolerance) and **unseen group**. Details
and state machine: [innovation.md](innovation.md).

### 3.8 AHCT (`internal/policy/tiering.go`)

Per class topic: hot window = 0.9-quantile of the revisit ages of the cells
routed to it, plus one slot, clamped to [1 slot, class retention]; fewer than
20 samples → no tiering for that class. The default class keeps a fixed hot
window (`default_hot_slots`). Applied with `IncrementalAlterConfigs` on
`local.retention.ms` only. Details: [tiering.md](tiering.md).

## 4. Retention-policy mapping

| Option | Problem |
|---|---|
| Alter one topic's `retention.ms` per prediction | Lowering it deletes data written under a longer promise. |
| `DeleteRecords` watermarks | Prefix only; a long-lived record blocks short-lived ones behind it. |
| External per-event store | Not Kafka retention any more. |
| **Fixed retention-class topics + routing (chosen)** | Shortening only affects new data. Costs: more topics, multi-topic reads, rounding up to the next class. |

Class ladder (slots): `1, 2, 3, 4, 5, 8, 12, 16, 24`, plus `default` (24 h).
The routing table is immutable and swapped atomically, so the producer always
sees a consistent version.

## 5. Failure behaviour (tested where marked)

| Failure | Behaviour |
|---|---|
| No model yet | Default class for all cells (unit test). |
| Trainer cannot start or crashes | Error audited, previous model kept while younger than 6 rounds, else default (unit test). |
| Model older than 6 rounds | Default (unit test). |
| Gate fails for a group | That group's cells pinned to default (unit test). |
| Drift alarm | Default immediately, mid-round; only a model trained entirely on post-drift rounds can close the episode (unit tests, live run). |
| Kafka unreachable during tiering | AHCT records errors, marks itself degraded; retention routing unchanged (unit test). |
| Kafka unreachable at start | The run fails fast in `WaitReady`/topic creation. |
| Kafka unreachable mid-run | Producer and consumers retry (franz-go); requests that fail are logged with their error. Nothing can be deleted early, because deletion only happens inside the broker. Not separately tested. |

## 6. Benchmark layout

One producer fans each event out to every namespace (`b1-N`, `b2`, `b3`, `pa`,
`p`, `b4`, `t`), each with its own topics, consumers, monitor and controller.
Storage is sampled per namespace every ~1.25 s. See
[experiment_guide.md](experiment_guide.md) and [results.md](results.md).

## 7. Technology choices

| Need | Choice | Why |
|---|---|---|
| Broker | Apache Kafka 4.4.0, KRaft single node | Latest release; no ZooKeeper. |
| Tiered storage | Aiven tiered-storage plugin 1.2.1, filesystem backend | Apache-2.0, maintained; the filesystem backend makes the cold tier inspectable. |
| Go client | franz-go v1.22.4 + kadm v1.20.1 | Pure Go, full admin API. |
| Model | LightGBM 4.7 | As in the paper; fast on CPU. |
| Drift | ADWIN in Go, river 0.27 as reference | Runs in-process on the live stream. |
| Storage of metadata | Files (CSV, JSON, JSONL) | Append-only, auditable; no database needed. |

## 8. Differences from the Milestone 0 design

| Design (M0) | Implemented | Reason |
|---|---|---|
| Separate binaries (producer, consumer, monitor, controller) talking through Kafka topics (`ikafka.access`, `ikafka.policy`, `ikafka.drift`, `ikafka.produced`) | One experiment process per run (`cmd/ikafka`) with in-process components; access logs, labels, policy and audit as files | Benchmarks need several namespaces on an identical stream with exact timing; in-process wiring keeps that deterministic and simple. Event data, retention, deletion and tiering still go through the real broker. `cmd/producer` and `cmd/consumer` remain as stand-alone tools. |
| `/status` HTTP for the controller | A status server exists in the runner (`status_addr`), disabled in benchmark configs | Parallel runs would clash on the port. |
| `segment.ms = slot / 4` | 1 s (and 60 s for untiered 24 h topics) | Same intent; fewer files. |
| PCDD as part of the monitor | PCDD as a guard object attached to the controller | Same inputs (monitor series), simpler wiring. |
| Per-group scoped fallback option | Namespace-wide fallback only | Class topics are shared between groups. |
