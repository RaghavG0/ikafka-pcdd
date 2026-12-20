# ikafka-pcdd

Adaptive event retention for Apache Kafka, inspired by **iKafka** (Wang et al., IEEE EDGE 2025,
[DOI 10.1109/EDGE67623.2025.00013](https://doi.org/10.1109/EDGE67623.2025.00013)), plus one
engineering extensions: **Proactive Consumer-Pattern Drift Detection (PCDD)** and **Adaptive Hot/Cold
Tiering (AHCT)**.

> **Status: Milestone 1 (infrastructure).** Kafka runs locally with tiered storage, and a basic Go
> producer/consumer works end to end. No retention prediction exists yet. Nothing below is a result.

## What it will do

1. Go producers stream simulated air-quality events (CO, NO₂, O₃, PM10, PM2.5, SO₂, VOCs) into Kafka.
2. Go consumers reproduce the paper's four historical-revisit patterns (full, certain-part, regular,
   certain-key) with explicit access logging.
3. A monitor turns access logs into retention-time labels (last access − production time).
4. Python detects periodicity (FFT + peak detection) and trains a LightGBM retention model.
5. A Go controller maps predictions to fixed **retention-class topics** (Kafka has no per-message TTL),
   applies a safety margin, and falls back to a conservative default when predictions are unreliable.
6. PCDD watches consumer behaviour with ADWIN and switches to the safe default *before* stale
   predictions cause deletions, then retrains and revalidates.
7. AHCT uses Kafka tiered storage to decide, per retention class, how long events stay on the broker's
   disk (hot) before moving to cheaper remote storage (cold), based on when consumers actually revisit
   them.

## Design documents

* [Paper analysis](docs/paper_analysis.md): what iKafka does, what it leaves ambiguous, what we can reproduce
* [Architecture](docs/architecture.md): components, Kafka retention semantics, policy mapping
* [Methodology](docs/methodology.md): labels, features, FFT, LightGBM, metrics
* [PCDD extension](docs/innovation.md)
* [Adaptive hot/cold tiering extension](docs/tiering.md)
* [Experiment design](docs/experiments.md)
* [Implementation plan](docs/implementation_plan.md) · [Progress](docs/progress.md)

## Stack

Go 1.26 (franz-go v1.22, kadm) · Apache Kafka 4.4.0 (KRaft, Docker Compose) · Aiven tiered-storage
plugin 1.2.1 (filesystem backend as the cold tier) · Python (NumPy, SciPy, LightGBM, river; from
Milestone 4)

## Quick start

Prerequisites: Docker with Compose v2, Go >= 1.21 (the Go 1.26 toolchain named in `go.mod` is
downloaded automatically), `make`. About 1.5 GB of RAM for the broker.

```bash
make up                 # build the broker image (downloads the plugin, checks SHA-256), start, wait for healthy
make test               # unit tests, no Kafka needed
make test-integration   # live tests: produce/consume, offsets, topic configs, deleted offsets, tiered round trip
make produce            # 20 events per variable into ikafka.events.default
make consume-range      # read offsets 0..10 directly (the backtracking primitive)
make consume-rt         # real-time consumer group
make down               # stop, keep data   (make clean deletes broker and cold-tier data)
```

Configuration: `configs/dev.yaml` (15 s slots, scaled) and `configs/faithful.yaml` (60 s slots, as in
the paper). Any value can be overridden with `IKAFKA_*` environment variables, e.g.
`IKAFKA_KAFKA_BROKERS=host:9092`, `IKAFKA_PRODUCER_SEED=7`, `IKAFKA_TIME_SLOT_SECONDS=30`.

## Layout

```
cmd/producer, cmd/consumer     binaries (monitor and controller arrive in Milestones 3 and 6)
internal/config                YAML + env configuration and validation
internal/event                 event schema and the round/slot clock
internal/kafka                 client, readiness, topic admin, log-start / local-log-start offsets
internal/producer              deterministic air-quality generator and producer loop
internal/consumer              exact-range reads (backtracking) and group consumption
infra/kafka/Dockerfile         apache/kafka:4.4.0 + tiered-storage plugin
tests/integration              live-broker tests (build tag `integration`)
docs/                          design documents
```
