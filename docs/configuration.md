# Configuration guide

There are three kinds of configuration files.

| File | Read by | Purpose |
|---|---|---|
| `configs/dev.yaml`, `configs/faithful.yaml` | `cmd/producer`, `cmd/consumer`, `cmd/ikafka -config` | Kafka connection, the stand-alone tools' topic and clock settings |
| `experiments/configs/*.yaml` | `cmd/ikafka -bench` | One experiment: clock, controller, PCDD, AHCT parameters and the namespaces under test |
| `experiments/workloads/*.yaml` | `cmd/ikafka -workload` | Consumer groups, their revisit rules per phase, and ground-truth change points |

## Shared config (`configs/*.yaml`)

Kafka brokers default to `localhost:9092`. Environment variables override the
file: `IKAFKA_KAFKA_BROKERS`, `IKAFKA_KAFKA_CLIENT_ID`,
`IKAFKA_TIME_SLOT_SECONDS`, `IKAFKA_PRODUCER_RATE_PER_SECOND`,
`IKAFKA_PRODUCER_SEED`, `IKAFKA_TOPICS_PREFIX`, `IKAFKA_LOG_LEVEL`.
`IKAFKA_REMOTE_DIR` points the storage sampler at the cold-tier directory
(default `.data/remote`).

## Experiment config (`experiments/configs/*.yaml`)

Every key is optional; defaults come from `bench.DefaultConfig()`
(`internal/bench/config.go`).

| Key | Default | Meaning |
|---|---|---|
| `slot_seconds` | 5 | Length of a slot (the paper's minute) |
| `slots_per_round` | 5 | Slots per round (K) |
| `rate_per_second` | 4 | Events per second per event type |
| `request_offset_fraction` | 0.1 | Requests are issued this far into a slot |
| `segment_ms` | 1000 | segment.ms of class and tiered topics |
| `default_retention_ms` | 86 400 000 | Default class (24 h, the paper's baseline) |
| `default_hot_slots` | 5 | Hot window of the default class with AHCT |
| `classes_slots` | [1,2,3,4,5,8,12,16,24] | Retention-class ladder |
| `margin_slots` | 1 | Safety margin added to every prediction (paper: one slot) |
| `label_horizon_rounds` | 4 | H: labels are final this many rounds after production |
| `gate_threshold` | 0.90 | Minimum safe-coverage per group |
| `min_val_relevant` | 20 | Minimum revisited validation events per group |
| `retrain_every_rounds` | 3 | Scheduled retraining period |
| `train_window_rounds` | 6 | Training window (most recent final rounds) |
| `min_train_rounds` | 3 | Minimum training rounds before a first model |
| `val_rounds` | 2 | Validation rounds (after the training window) |
| `prediction_max_age_rounds` | 6 | Older models are not used |
| `adwin_delta` | 0.002 | ADWIN confidence |
| `adwin_min_effect` | 0.1 | Minimum mean shift for an ADWIN cut to count |
| `adwin_grace_rounds` | 2 | No ADWIN alarms right after a new reference |
| `novelty_tolerance` | 0.5 | Novelty alarm if lookback > ref max × (1 + tol) + 1 slot |
| `post_drift_rounds` | 3 | Training rounds needed after a drift alarm |
| `cooldown_rounds` | 1 | No alarms right after an episode is resolved |
| `hot_quantile` | 0.9 | AHCT revisit-age quantile |
| `hot_min_samples` | 20 | AHCT: fewer samples → no tiering for that class |
| `python` | `.venv/bin/python` | Interpreter for the trainer subprocess |
| `access_log` | false | Write every access record (large) |
| `status_addr` | `127.0.0.1:8088` | Status HTTP server; `""` disables it (required for parallel runs) |

### Namespaces

```yaml
namespaces:
  - {name: b2, kind: static, retention_ms: 86400000}          # static, explicit ms
  - {name: b1-3, kind: static, retention_slots: 3}            # static, in slots
  - {name: b4, kind: static, retention_ms: 86400000, tiered: true, hot_slots: 5}
  - {name: b3, kind: adaptive}                                # iKafka-style
  - {name: p, kind: adaptive, pcdd: true, pcdd_novelty: true} # + PCDD
  - {name: t, kind: adaptive, pcdd: true, pcdd_novelty: true, tiered: true, adaptive_tier: true}
```

Validation rejects inconsistent combinations (for example `adaptive_tier`
without `tiered`, `pcdd_novelty` without `pcdd`).

## Workload file (`experiments/workloads/*.yaml`)

```yaml
name: d3_sudden
rounds: 32
groups:
  - name: recovery
    phases:
      - {from_round: 1,  rule: {kind: window, slots: [3], lookback: 1}}
      - {from_round: 16, rule: {kind: window, slots: [3], lookback: 15, every_n_rounds: 3}}
change_points:
  - {round: 16, group: recovery, kind: sudden}
```

Rule kinds:

* `since_round_start`: at slot j (each listed slot; default every slot), read
  slots 1..j−1 of the current round (the paper's full revisit).
* `window`: at each listed slot (default: every slot), read the last
  `lookback` slots (can cross rounds); optional `keys` (event types),
  `rounds` with `round_cycle` (intermittent rounds), `every_n_rounds` (active
  when (round − 1) mod n = 0).
* `random`: with `probability` per slot, read a random lookback between
  `lookback_min` and `lookback_max` (seeded).

A phase with no rule makes the group idle. `change_points` are used only by
the analysis to score detection.
