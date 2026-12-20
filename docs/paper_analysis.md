# Paper analysis: iKafka (IEEE EDGE 2025)

> Y. Wang, A. Saleh, N. H. Motlagh, L. Lovén, P. K. Donta, S. Tarkoma, S. Dustdar.
> *iKafka: Intelligent Storage Management for Adaptive Event Streaming in Kafka.*
> IEEE International Conference on Edge Computing and Communications (EDGE), 2025.
> DOI: [10.1109/EDGE67623.2025.00013](https://doi.org/10.1109/EDGE67623.2025.00013) ·
> PDF: <https://dsg.tuwien.ac.at/team/sd/papers/EDGE_2025_S_Dustdar_iKafka.pdf>

**How this analysis was produced.** The PDF was read section by section (introduction, research
gap, methodology, experiments, results, discussion, limitations, figure and table captions) through a
text-extraction tool. Figures were only available through their captions and surrounding text, and
superscripts were lost in extraction (e.g. `3 × 104` is almost certainly `3 × 10^4`). Where a value
below depends on such a reconstruction, it is marked *(reconstructed)*. Everything marked **[Paper]**
is stated by the authors; everything marked **[Ours]** is our interpretation or engineering decision.

---

## 1. Research problem

Kafka stores every topic partition as an append-only log and deletes old log **segments** according to
static, operator-chosen limits (`retention.ms`, `retention.bytes`). Consumers frequently need to
*revisit* historical events (crash recovery, replay after downstream data loss, analysts pulling a past
window). A static limit is chosen blind to these revisit patterns. **[Paper]**

iKafka asks: can we learn *how long each kind of event will actually be needed* from the observed
consumer behaviour, and retain data only for that long?

## 2. Why static retention is insufficient **[Paper]**

* **Too short** → events are deleted before a consumer revisits them (QoS violation: failed replay).
* **Too long** → storage (and, at the edge, memory/disk on constrained devices) is wasted on events
  nobody will read again; cost grows with retention × throughput.
* A single limit cannot fit heterogeneous consumers: one group re-reads everything, another re-reads
  only a key, another only the last minute.

## 3. Research questions **[Paper]**

* **RQ1** How can a model such as LightGBM predict revisit patterns, and how should predictions drive
  dynamic retention policies?
* **RQ2** What is the trade-off between retaining events for future access and resource cost, and how
  can QoS be preserved?
* **RQ3** How can adaptive data retrieval be integrated into streaming platforms to reduce latency and
  improve reliability without large infrastructure cost?

Stated contributions: (i) monitor and analyse periodic consumer behaviour from consumer logs;
(ii) predict access patterns with LightGBM; (iii) estimate near-optimal retention to control memory;
(iv) evaluate on a real-time air-quality use case against default Kafka retention, gating predictions on
accuracy.

## 4. Existing approaches and their limitations **[Paper]**

The paper has no standalone related-work section; prior work is discussed in the introduction and
research-gap discussion:

* Kafka default retention: static time/size thresholds (problem above).
* Classic pub/sub: weak reliability, message expiry and subscription management; streaming platforms
  (Kafka, Pulsar, Kinesis) add persistent, replayable logs but bring configuration/maintenance cost.
* Kafka-ML (Chaves et al., federated learning in Kafka) and Calderon et al. (edge/streaming/cloud
  performance evaluation): neither addresses resource limits or retention policy.

**[Ours]** The related-work coverage is thin. We will not claim anything about the broader literature
(e.g. tiered storage, KIP-405, cache-admission or TTL-prediction work) beyond noting it exists.

## 5. Proposed iKafka architecture **[Paper]**

The paper describes a *pipeline* (Fig. 2, "iKafka system event log retention process") rather than
named services:

1. **Log collection** – gather consumer logs over a period.
2. **Offset frequency analysis** – count how often each offset in a partition is read.
3. **Periodicity detection** – FFT + peak detection on the consumption time windows.
4. **Retention-time calculation** – per message (definition in §7).
5. **Prediction** – LightGBM regression of retention time.
6. **Topic assignment** – messages are grouped into topics by predicted retention; each topic's
   retention is set slightly above the maximum prediction in that group.
7. **Accuracy gate** – if accuracy > 90 %, apply predicted retention; else use Kafka's default policy.
8. **Buffer-full handling** – "when the buffer is full, messages with the highest prediction accuracy
   are prioritized for deletion, if necessary."

**[Ours]** We map these stages onto four Go/Python components (monitor, analyser/trainer,
predictor, policy controller); see [architecture.md](architecture.md). Stage 8 is under-specified
(Kafka cannot delete individual messages; see §17) and is **not** reproduced.

## 6. Consumer monitoring and historical backtracking **[Paper]**

* All consumers read **the same partition**, so offsets are comparable across consumers.
* A **real-time consumer** records, for every minute, the beginning and ending offset, and all offsets
  for each variable (e.g. PM2.5).
* **Backtracking consumers** (each its own consumer group and process) use those recorded offsets to
  fetch historical messages from the partition.
* Every consumer records message content (production timestamp, round, minute, variable, value), the
  fetched offset and a received timestamp.
* A backtracking access is identified by matching the fetched offset with one already read by the
  real-time consumer.

Motivating backtracking cases: consumer crash/restart (sensor fault, hardware failure, network jitter);
records lost downstream while Kafka still holds them; analysts pulling a historical window.

**[Ours]** This is explicit *access instrumentation*, not committed-offset inspection. Committed
offsets only show a group's high-water progress; they cannot show that a group seeked backwards and
re-read offsets 100–250. We keep this principle (every consumer emits an access record per event it
actually reads), as the brief also requires.

## 7. Retention-time definition **[Paper]**

> retention time = timestamp of the consumer's **last** message consumption − timestamp of the
> producer's **initial** message production.

No equation is given. Because timestamps are fractional, the authors compute **the mean retention per
time sequence (minute)** and **round up** ("if we round up all retention times, the longest retention
time in the first minute is 4 minutes").

**[Ours]** Formalisation we will implement, for event *e* and consumer group *g*:

```
R_g(e) = max{ t_access(g, e) } − t_produce(e)          (0 if g never reads e after its real-time read)
R(e)   = max_g R_g(e)                                   (a topic must satisfy every group)
```

Open points the paper does not settle (documented, not invented): whether the real-time read counts
as an access (we count it, so a never-revisited event has R ≈ consumer lag ≈ 0); whether R is computed
per group or across groups (Fig. 5/6 are per consumer, so per group; the topic policy needs the max).

## 8. FFT and peak-detection methodology **[Paper]**

* "We apply the Fast Fourier Transform (FFT) to analyze the time windows of each consumer's
  consumption pattern."
* Fig. 3 shows idealised periodic retention-time series for the four consumers over ~40 minutes.
* Table I (columns: Consumer, FFT (s), Peak detection (s)):

| Consumer | FFT (s) | Peak detection (s) |
|---|---|---|
| 1 Full | 294.14 | 300 |
| 2 Certain-part | 294.14 | 300 |
| 3 Regular | 294.14 | 60 |
| 4 Certain-key | 294.14 | 300 |

**Not stated:** the exact input signal, sampling interval, window length, detrending/windowing, the
peak-detection algorithm or thresholds, or the library used. The paper also does not explain why FFT
gives 294.14 s for all consumers while peak detection gives 60 s for Consumer 3.

**[Ours]** The likely explanation is FFT bin quantisation: an FFT over a series of length *T* can only
represent periods *T/k*, so a ~300 s cycle in a ~50 min run lands on a nearby bin, and a strong
low-frequency round structure can dominate the 60 s component. We will (a) state our own input signal
precisely, (b) report both the raw FFT dominant period and the peak-detection period, and (c) refine
with a significance test instead of trusting the largest bin. How the detected period feeds the model
is also unstated; see §9.

## 9. LightGBM training methodology **[Paper]**

* Task: regression of retention time.
* **Features:** time sequence (minute) and variable type (CO, PM2.5, ...).
* **Target:** retention time.
* **Split:** 70 % train / 30 % test (randomness/chronology not stated).
* Library: LightGBM (Ke et al., 2017). **Not stated:** version, hyperparameters, sample counts per
  model, seeds, whether one model per consumer.
* Each variable type has 10^4 random measurements *(reconstructed)*; producers send 10,000 messages per
  minute in the memory test.

**[Ours] Observations.**
* With only `(minute-in-round, variable)` as features, the model is essentially a learned lookup table
  over 5 × 7 cells. That works when patterns are perfectly periodic and fails for intermittent rounds
  (which the paper itself shows, §13).
* A random 70/30 split over events from the same periodic rounds lets the model see the same
  `(minute, variable)` cells in train and test. This is not leakage of the label, but it makes the test
  set nearly identical to training. We will use a **chronological** split by round.
* The paper does not say how periodicity output is used by LightGBM. The natural link is that the
  detected period defines the *round length*, and hence the "time sequence" feature. We keep the
  paper's fixed-minute feature as the **faithful baseline** and treat the period-derived phase feature
  as a separately reported adaptation.

## 10. Retention categorisation and topic/partition policy **[Paper]**

* Messages are routed to topics by predicted retention; a topic's retention = max prediction in the
  group, set "slightly higher" (example: predictions of 20 and 50 min → 1 h topic).
* Experiment: five topics with retention 1–5 min; +1 min margin added to each value.
  * Consumer 1: first-minute max 4 min → 5-min topic; minute 2 → 4-min topic; minute 5 → 1-min topic.
  * Consumers 2 and 3: relevant messages → 2-min topic, the rest → 1-min topic.
* Broker: `log.retention.check.interval.ms` = 1 min; `log.segment.ms` = 3 × 10^4 (30 s)
  *(reconstructed)*; `log.segment.bytes` = 2^23 (8 MiB) *(reconstructed)*.
* Default baseline: topic with 24 h retention.

**[Ours]** Important consequence: routing happens **at production time**, so the producer must know
the prediction for an event before it is written. This is feasible only because the features
(minute-in-round, variable) are known at production time. Our design keeps that property.

## 11. Prediction-accuracy validation and fallback **[Paper]**

* "If accuracy exceeds 90 %, the predicted retention is used; otherwise Kafka's default policy."
  Thresholds of 95 %+ (finance, healthcare) or 80–85 % (tolerant domains) are suggested.
* Fig. 7 accuracies: C1 0.99, C2 1.00, C3 1.00, **C4 0.87**.
* For C4: "approximately 13 % of the data being retrieved again after the predicted retention time
  expires."
* Intermittent experiment reports **R²** (Fig. 8): 0.12, 0.42, 0.37, 0.88, and "the model's accuracy
  did not reach 90 %".

**Ambiguity (critical).** The paper never defines "accuracy" for a regression model. Two readings are
consistent with the text:

1. **Safe-coverage rate** – fraction of events whose (rounded-up) predicted retention ≥ actual
   retention. Supported by the C4 sentence: 0.87 accuracy ↔ ~13 % of data read after its predicted
   expiry.
2. **Tolerance accuracy** – fraction of predictions within some tolerance of the actual value (e.g.
   same rounded minute).

The paper switches to R² for the intermittent experiment, so "accuracy" is clearly **not** R² in
Fig. 7. **[Ours]** Our operational safeguard is reading 1 (safe-coverage on a chronologically held-out
round), because it directly measures the QoS risk. We also report tolerance accuracy (±1 slot), MAE,
RMSE and R², and we never call our safeguard "the paper's accuracy".

## 12. Experimental setup **[Paper]**

| Item | Value |
|---|---|
| Producers | 7 (one per variable: CO, NO₂, O₃, PM10, PM2.5, SO₂, VOCs), parallel processes |
| Consumers | 1 real-time + 4 backtracking, each its own group/process |
| Partitions | 1 implied ("all five consumers read from the same partition") |
| Brokers | not stated; "the broker" (singular) |
| Kafka version, hardware | not stated |
| Rate | 10,000 msgs/min per producer (memory experiment) |
| Round | 5-minute cycle; 10 rounds main experiment; 9 rounds intermittent |
| Baseline | 24 h retention topic; producers pause 2 min after each round |

**[Ours]** The brief lists six variables (CO, PM2.5, PM10, NO₂, SO₂, O₃). The paper has seven
(adds VOCs). We will use the paper's seven, configurable.

## 13. Consumer scenarios **[Paper, Table II]**

| # | Scenario | Behaviour (each minute of a 5-min round) |
|---|---|---|
| 1 | Full retention | Re-read **all** logs since the start of the round |
| 2 | Certain-part retention | Re-read a specific window when an error/task occurs (example: minute 2 re-read at minute 3) |
| 3 | Regular retention | Re-read **the previous minute** |
| 4 | Certain-key retention | Re-read **only PM2.5** since the start of the round |

Intermittent variant (activity only in some rounds): C1 rounds 1,3,5,7; C2 rounds 1,3,4,5,7; C3 rounds
1,2,3,4,7,8,9; C4 every round 1–9 (PM2.5 of the preceding minute).

## 14. Results **[Paper]**

* Accuracy (Fig. 7): 0.99 / 1.00 / 1.00 / 0.87 → C4 falls back to default.
* Intermittent (Fig. 8–10): R² 0.12 / 0.42 / 0.37 / 0.88; the model predicts non-zero retention where
  zero was expected, and sometimes zero where data was needed (premature-deletion risk). Mean
  retention in intermittent vs consistent setup ≈ 40 % / 50 % / 70 % / 90 %.
* **Storage (Fig. 11, ~70 min):** default policy uses **2.47×** (C1), **5.51×** (C2), **4.60×** (C3)
  the broker "memory" of the model-based policy, measured **at peak**. C4 is excluded (below
  threshold).

**[Ours] How to read the 5.51×.**
* It is a ratio against a **24 h** retention baseline during a ~70 min run, so the baseline never
  deletes anything. The ratio is mostly "data produced during the run" ÷ "data retained for ≤ 5 min",
  and scales with run length. It is not a general storage-saving factor.
* It is for a single consumer pattern (certain-part), in isolation, under ideal periodicity.
* "Memory" is not defined as RAM vs on-disk log size; given the setup it is most likely log size.

We will report our own ratios against both a 24 h-equivalent baseline and a tuned static baseline, and
we will not quote 5.51× as our result.

## 15. Limitations and assumptions **[Paper]**

* No defence against adversarial/poisoned access patterns (falls back to default).
* Topics are organised by theme, not retention; splitting by retention can waste memory.
* Fails on irregular access patterns (Fig. 10).
* C4's lower accuracy attributed to producer timestamps varying within a minute across 7 parallel
  producers.
* Centralised prediction may bottleneck at scale.
* Assumes periodic access; simulated consumers with predefined behaviour; domain-agnostic claim
  untested.
* Future work: sub-topics per lifecycle, AI-driven compression, edge-offloaded prediction,
  LLM summarisation, tracking predicted-vs-actual deviation and access restriction for adversarial
  cases, many-publisher evaluation.

**[Ours] Additional issues we noticed.**
* Accuracy is undefined (§11); hyperparameters and seeds absent → not exactly reproducible.
* No drift handling: the gate only re-checks accuracy on finalised labels, which arrive late (§16).
* Changing a topic's `retention.ms` downward also applies to data already in the topic (§17); the
  paper does not discuss this.
* Single partition, single broker; no throughput/latency measurements.

## 16. What we can reproduce faithfully

| Paper element | Our reproduction |
|---|---|
| Air-quality producers, 7 variables, configurable rate | Yes (Go) |
| One real-time + four backtracking consumers, separate groups | Yes (Go, franz-go) |
| Four scenarios incl. intermittent variant | Yes (config-driven schedules) |
| Offset-based backtracking on a shared partition layout | Yes (offset index + seek) |
| Explicit access logging, retention-time label (last access − production) | Yes |
| Mean per time sequence, round up | Yes (as the faithful label aggregation) |
| FFT + peak detection on consumption series | Yes (NumPy/SciPy), input signal documented |
| LightGBM with features {time sequence, variable} | Yes (faithful baseline) |
| Retention-class topics with +1 slot margin | Yes |
| 90 % gate with default fallback | Yes, with our documented metric |
| Memory/storage comparison vs 24 h default | Yes, measured as on-disk log bytes via Admin API |

## 17. What must be simplified or changed, and why

1. **"Accuracy"** – replaced by an explicitly defined safe-coverage metric (§11).
2. **Chronological split** instead of an unspecified 70/30 split, to avoid evaluating on near-copies.
3. **Buffer-full deletion by highest prediction accuracy** – not implementable on stock Kafka (no
   per-message deletion). Not reproduced; documented.
4. **Retention granularity.** Kafka deletes whole *closed segments* whose newest timestamp is older
   than `retention.ms`. Records therefore live from `retention.ms` up to roughly
   `retention.ms + segment.ms + retention.check.interval + file.delete.delay.ms`. Deletion is late,
   never early, *for a fixed `retention.ms`*. We will measure the actual expiry lag.
5. **Shortening `retention.ms` is retroactive.** Lowering a topic's retention immediately makes
   already-stored records eligible. Our controller therefore uses **fixed retention-class topics and
   changes routing**, and only lengthens topic retention in place (see architecture.md).
6. **Time scale.** A 5-minute round × many rounds is slow. We keep 60 s slots as the faithful profile
   and add a scaled profile (e.g. 15 s slots) for development, labelled as such.
7. **Segment settings.** Kafka 4.x enforces `segment.bytes ≥ 1 MiB` (KIP-1030), so the paper's 8 MiB
   reconstructed value is fine; `segment.ms` may still be small in 4.x (its 1-minute minimum is planned
   for 5.0), which the scaled profile relies on.
8. **Single partition** for the faithful experiment; multi-partition is an engineering extension
   later, not part of the reproduction claim.
