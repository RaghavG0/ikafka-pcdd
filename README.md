# ikafka-pcdd

Adaptive event retention for Apache Kafka, inspired by **iKafka** (Wang et al., IEEE EDGE 2025,
[DOI 10.1109/EDGE67623.2025.00013](https://doi.org/10.1109/EDGE67623.2025.00013)), plus one
engineering extensions: **Proactive Consumer-Pattern Drift Detection (PCDD)** and **Adaptive Hot/Cold
Tiering (AHCT)**.

> **Status: Milestone 0 (design).** No application code exists yet. Nothing below is a result.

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

## Stack (planned)

Go (franz-go/kadm) · Apache Kafka 4.x (KRaft, Docker Compose) · Python (NumPy, SciPy, LightGBM, river)
