# Architecture

Status: **design (Milestone 0, amended for the tiering extension)**. Implementation status is in
[progress.md](progress.md).

## 1. Design goals

1. Faithful to iKafka where the paper is specific; explicit where we adapt (see
   [paper_analysis.md](paper_analysis.md) §16–17).
2. Stock Apache Kafka only: no broker changes, no custom storage layer.
3. Never shorten retention for data that was written under a longer promise.
4. Safe by default: if Kafka, the model, the monitor or the drift detector is unavailable or unsure,
   events go to the conservative default class.
5. Small: four Go binaries, one Python package, one Kafka broker in Docker Compose.

## 2. Kafka retention semantics that shape the design

Verified against the Kafka 4.3 topic-config documentation and KIP-1030 (Dec 2026):

| Fact | Consequence for us |
|---|---|
| `retention.ms` deletes whole **closed segments** whose newest record timestamp is older than the limit; retention can also trigger a roll of the active segment. | Expiry is per segment, not per record. A record is never deleted *before* `timestamp + retention.ms`, but may live up to about `retention.ms + segment.ms + log.retention.check.interval.ms`. We use small `segment.ms` and measure the real lag. |
| `segment.bytes` minimum is 1 MiB in Kafka 4.x; `segment.ms` minimum is 1 ms in 4.x (1 min planned for 5.0). | Segment rolling by time is our granularity knob. Like the paper (`segment.ms` ≈ 30 s), both our profiles use sub-minute segments, which Kafka 4.x allows; we pin a 4.x broker. |
| `file.delete.delay.ms` (default 60 s) delays the *file* delete after the log start offset moves. | Reads fail as soon as the log start offset moves; disk bytes drop up to 60 s later. Storage metrics must account for this (we set it low in experiments). |
| `retention.ms` is a dynamic topic config (IncrementalAlterConfigs). Lowering it applies **immediately to data already in the topic**. | Changing one topic's retention up and down per prediction can delete data that was promised longer. We do not do that (§4). |
| `message.timestamp.type` can be `CreateTime` or `LogAppendTime`. | Class topics use `LogAppendTime` so retention is measured on the broker clock, independent of producer clock skew (the paper attributes C4 errors partly to producer timestamps). The production timestamp is still carried in the payload for labels. |
| There is no per-record TTL in Kafka. `DeleteRecords` can only truncate a partition **prefix**. | Per-event retention is impossible without a separate store. We approximate it with **retention-class topics** (the paper's approach). We do not claim per-message retention. |

## 3. Component overview

```
                         ┌──────────────────────────── Kafka (KRaft, 1 broker) ───────────────────────────┐
                         │                                                                               │
 ┌───────────┐ events    │  ikafka.events.c01 … c24  (retention-class topics, fixed retention each)        │
 │ producer  │──────────▶│  ikafka.events.default    (conservative default class)                         │
 │ (Go)      │ manifest  │  ikafka.produced          (ground-truth manifest: id, slot, topic, offset)     │
 │ 7 sensors │──────────▶│  ikafka.offset-index      (written by real-time consumer)                       │
 └─────▲─────┘           │  ikafka.access            (one record per event a consumer actually uses)      │
       │ routing table   │  ikafka.policy            (compacted: current routing table + version)         │
       └─────────────────│  ikafka.drift             (drift state changes)                                 │
                         └───────▲───────────────────────▲──────────────────────────▲──────────────────────┘
                                 │ read/seek             │ consume                  │ Admin API (kadm)
                     ┌───────────┴──────────┐  ┌─────────┴──────────┐   ┌───────────┴────────────────┐
                     │ consumers (Go)       │  │ monitor (Go)       │   │ controller (Go)            │
                     │ rt + 4 backtracking  │  │ labels, features,  │   │ classes, safety margin,    │
                     │ groups, access log   │  │ time series, PCDD  │   │ gate, drift fallback,      │
                     └──────────────────────┘  │ ADWIN              │   │ routing, audit, /status,   │
                                               └─────────┬──────────┘   │ storage sampler            │
                                                         │ datasets     └───────────┬────────────────┘
                                                         ▼                          │ exec: train / predict
                                               ┌──────────────────────────────────────────────┐
                                               │ ml/ (Python): FFT periodicity, LightGBM,     │
                                               │ evaluation, safeguard, predictions.json      │
                                               └──────────────────────────────────────────────┘
```

### 3.1 Producer (`cmd/producer`, Go)

* One goroutine per variable (CO, NO₂, O₃, PM10, PM2.5, SO₂, VOCs); seeded RNG per sensor so runs
  are repeatable; configurable rate and value distribution.
* Event: `event_id, sensor_id, event_type, value, produced_at, seq, round, slot` (+ Kafka topic,
  partition, offset recorded from the produce result).
* For each event it looks up the **routing table** for `(slot-in-round, event_type)` and writes to that
  class topic. Unknown cell, stale table or no table → `ikafka.events.default`.
* After the broker acknowledges, writes a manifest record to `ikafka.produced` (ground truth for loss
  detection).
* Policy changes take effect only at a **round boundary**, never mid-round.

### 3.2 Consumers (`cmd/consumer`, Go, franz-go)

* **Real-time consumer** (group `rt`): reads all class topics as data arrives; per slot it publishes the
  offset range per `(topic, partition)` and per variable to `ikafka.offset-index` (the paper's
  "beginning and ending offset for each minute").
* **Backtracking consumers**, one group each: `full`, `certain-part`, `regular`, `certain-key`. A
  schedule (from workload config) says *when* to revisit and *which window/keys*. They look up offsets
  in the index and use `seek` (direct partition assignment, no group rebalancing for revisits).
* **Access instrumentation:** every event a consumer's logic uses produces an access record:
  `group, topic, partition, offset, event_id, event_type, produced_at, accessed_at, kind (realtime |
  revisit), revisit_request_id, round, slot`. A requested event that is no longer in the log
  (offset < log start offset) produces a `miss` record. Committed offsets are not used for this.

### 3.3 Monitor (`cmd/monitor`, Go)

* Consumes `ikafka.produced` and `ikafka.access`.
* Maintains per-event last access per group; finalises a label once the event is older than the label
  horizon *H* (right-censoring guard, see methodology.md §3).
* Writes training records (per event and per `(group, round, slot, type)` aggregate) to
  `ml/data/processed/` as Parquet/CSV.
* Builds the per-group revisit time series used by FFT.
* Hosts **PCDD**: per-group ADWIN detectors over phase-normalised access residuals; publishes state
  changes to `ikafka.drift` (see [innovation.md](innovation.md)).

### 3.4 ML pipeline (`ml/`, Python)

* `periodicity/`: FFT + peak detection per group on observed series.
* `training/`: LightGBM regression, chronological split, fixed seeds, saved model + metadata.
* `evaluation/`: MAE, RMSE, R², error distribution, safe-coverage, tolerance accuracy.
* `inference/`: produces `predictions.json` (the Go contract, below).
* Run by the controller as a subprocess (`python -m ml.training.train …`, `python -m
  ml.inference.predict …`) on a schedule or on a drift trigger. No always-on Python service.

**Why a file contract instead of in-Go LightGBM inference or an HTTP model server:** the features are
discrete `(group, slot, type, history)` cells, so the model's whole output for the next round is a
small table. Exporting that table is simpler, auditable, and lets the controller keep running when
Python fails (it just keeps the last approved table or falls back).

`predictions.json` (versioned contract):

```json
{
  "schema_version": 1,
  "model_id": "lgbm-2026-12-20T10:05:00Z-seed42",
  "trained_on_rounds": [1, 8], "validated_on_round": 9,
  "slot_seconds": 60, "slots_per_round": 5,
  "metrics": {"safe_coverage": 0.97, "tolerance_acc": 0.91, "mae_s": 12.4, "rmse_s": 20.1, "r2": 0.88},
  "groups": {
    "full": {"period_s": 300, "periodic": true,
             "cells": [{"slot": 1, "type": "PM2.5", "pred_retention_s": 238.0}, "…"]}
  }
}
```

### 3.5 Controller (`cmd/controller`, Go, `kadm`)

Loop per round boundary:

1. Read latest `predictions.json` and PCDD state.
2. **Gate:** model metrics ≥ threshold (safe-coverage, default 0.90) and no group in drift/cold-start.
   Otherwise → every cell to the default class.
3. For each cell: `required = max_g(pred_g) + margin` (default margin = 1 slot, as in the paper), then
   pick the **smallest class ≥ required**.
4. Publish the routing table (versioned) to `ikafka.policy`; append to the audit log.
5. **AHCT** ([tiering.md](tiering.md)): set each class topic's `local.retention.ms` (hot window) from
   the revisit-age quantiles, through `IncrementalAlterConfigs`. Lowering a hot window is safe (data
   moves to cold, nothing is deleted), so this one knob is changed in place.
6. Every N seconds sample on-disk bytes per topic via `DescribeLogDirs` (storage metric) and verify
   class topic configs via `DescribeConfigs` (detect manual tampering).

HTTP: `GET /status` (gate state, drift state per group, model id, routing version), `GET /policy`,
`GET /audit?since=`, `GET /healthz`, `GET /metrics` (Prometheus text format; Prometheus/Grafana
optional, not required).

## 4. Retention-policy mapping (the key engineering decision)

**Options considered**

| Option | How | Problem |
|---|---|---|
| A. One topic per data category, alter its `retention.ms` per prediction | Admin API `IncrementalAlterConfigs` | Lowering retention retroactively deletes data written under a longer promise. Unsafe. |
| B. `DeleteRecords` watermarks per partition | Controller truncates the prefix when the oldest record expires | Only prefix deletion; a short-lived record behind a long-lived one blocks it. Non-paper. |
| C. External per-event store (e.g. object store + TTL) | Separate storage layer | Not Kafka retention any more; out of scope. |
| **D. Fixed retention-class topics + routing (chosen)** | Classes are created once with fixed `retention.ms`; the policy decides *which class new events go to* | Shortening only affects new data, so it is safe. Matches the paper's 1–5 min topics. Costs: more topics, consumers read several topics, rounding up to the next class. |

**Class ladder** (configurable, in slots): `1, 2, 3, 4, 5, 8, 12, 24`, plus `default` (24 h in the
faithful profile, matching the paper's baseline). Each class topic: `cleanup.policy=delete`,
`retention.ms = class`, `segment.ms = 1 slot / 4`, `segment.bytes = 1 MiB`,
`message.timestamp.type=LogAppendTime`, 1 partition (faithful profile).

**Admin API use:** create/verify classes (`CreateTopics`, `DescribeConfigs`), raise a class's
retention when a configuration asks for it (`IncrementalAlterConfigs`, increase-only), never lower a
class that has data; static baselines B1/B2 set their single topic's retention with the same API.

**Invariant (tested):** for every produced event, `class_retention(event) ≥ predicted + margin` at the
time it was written, or the event went to `default`. A lowered prediction never moves existing data.

## 5. Failure behaviour

| Failure | Behaviour |
|---|---|
| Tiered storage unavailable | Affected classes set to all-hot (`local.retention.ms=-2`); `/status` shows `tiering: degraded`. Deletion policy unaffected. |
| Kafka unavailable | Producers/consumers retry with backoff and log; controller marks status `degraded`, publishes nothing; on recovery it republishes the last approved table only if still valid, else default. |
| `predictions.json` missing, stale (older than K rounds) or schema-invalid | Default class for all cells. |
| Training/prediction subprocess fails | Keep the previous approved table if its validation is still within age limit; otherwise default. |
| Monitor/PCDD down (no heartbeat on `ikafka.drift`) | Controller treats drift state as unknown → default. |
| Producer cannot read `ikafka.policy` | Uses the last table for at most K rounds, then default. |

## 6. Benchmark layout

To give all four configurations an **identical workload**, one producer run fans each event out to four
namespaces (`b1.`, `b2.`, `b3.`, `pcdd.`), each with its own class topics, consumers and controller
state. Storage is measured per namespace. Details in [experiments.md](experiments.md).

## 7. Technology choices (verified 2026-12-20)

| Need | Choice | Why |
|---|---|---|
| Broker | Apache Kafka **4.4.0** (`apache/kafka` image), KRaft single node | Latest release on Maven Central; KRaft removes ZooKeeper. |
| Tiered storage | Aiven `tiered-storage-for-apache-kafka` **1.2.1** (core + filesystem backend), mounted into the broker | Apache Kafka ships no production RemoteStorageManager; this one is Apache-2.0 and maintained. Used by the AHCT extension ([tiering.md](tiering.md)). |
| Go client + admin | **franz-go** v1.22.x + `kadm` | Pure Go (no cgo/librdkafka, easy on Intel Mac), full admin API (configs, log dirs, offsets). `kadm` currently declares Go 1.26; M1 pins a matching toolchain. |
| Analytics | Python 3.11+, NumPy, SciPy (`signal.find_peaks`), pandas, pyarrow | Standard, CPU-only. |
| Model | **LightGBM 4.x** (4.7.0 on PyPI) | As in the paper; fast on CPU. |
| Drift | ADWIN implemented in Go (~200 lines), cross-checked against **river 0.27** `drift.ADWIN` on shared fixtures | Runs inside the monitor on the live stream; river gives an independent reference. |
| Metadata storage | Kafka topics + Parquet files | PostgreSQL not needed: the metadata is append-only logs that the monitor already consumes. |
| Observability | slog JSON logs + `/metrics`; Prometheus/Grafana optional compose profile | Keep the default stack light. |
| Not used | Kubernetes, Redis, cloud services | No requirement for them. |
