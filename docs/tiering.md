# Extension 2: Adaptive Hot/Cold Tiering (AHCT)

Status: **designed after the Milestone 0 review, implemented in Milestone 8** (see §7 for what differs). Requested by the project owner as a
second extension, alongside [PCDD](innovation.md). Like PCDD, this is an engineering extension, not a
claim of novel research: Kafka tiered storage (KIP-405) and access-based tiering are established ideas.
What is ours is driving Kafka's hot/cold boundary per retention class from the observed revisit
behaviour, and combining it with the iKafka deletion policy and the PCDD fallback.

## 1. Motivation

iKafka has two choices for every event: keep it (on the broker's local disk) or delete it. That makes
the safety fallback expensive: whenever predictions are unreliable or PCDD sees drift, everything goes
to the long default class and fills the broker's disk.

Kafka 4.x has a third option. With tiered storage, closed log segments are copied to a remote store
(object storage, or a filesystem in our setup) and removed from local disk after `local.retention.ms`,
while consumers can still read them, just more slowly, until `retention.ms`. So each event's lifecycle
becomes:

```
produce ──▶ HOT (broker disk, fast reads) ──▶ COLD (remote store, slower reads) ──▶ deleted
            └──── local.retention.ms ────┘
            └──────────────────── retention.ms ───────────────────────────┘
```

**Question AHCT answers:** for each retention class, *how long should data stay hot*, given how
consumers actually revisit it?

## 2. Kafka tiered-storage facts that constrain the design

Verified against the Kafka 4.3/4.4 docs and the Aiven plugin docs (Dec 2026):

| Fact | Consequence |
|---|---|
| Enabled per topic with `remote.storage.enable=true`; `local.retention.ms` ≤ `retention.ms` (−2 = same as `retention.ms`). | The hot window is a **topic-level** knob, like retention. Same class-topic mapping as iKafka. |
| Only **non-active (closed)** segments are uploaded; upload can be delayed by `remote.copy.lag.ms/bytes`; a local segment is removed only after it was uploaded. | Data is hot for at least one segment duration plus the upload lag. Short `segment.ms` matters; we measure the real hot→cold lag. |
| Reads below the local log start offset are served from the remote store transparently. | No consumer changes; cold reads show up as higher fetch latency. |
| `local.retention.ms` is a dynamic topic config. **Lowering it only moves data to cold earlier; nothing is lost.** | Unlike `retention.ms`, the hot window can be changed *in place* through the Admin API, up or down, safely. |
| Not supported for compacted topics; Apache Kafka ships no production RemoteStorageManager. | Our class topics are delete-only. We use the Aiven open-source plugin (v1.2.1, Apache-2.0) with its filesystem backend; S3/MinIO is a configuration change, not a code change. |
| Aiven plugin CI runs integration tests on its Kafka 4.1 baseline and compile/unit tests on 3.8–4.4. | Milestone 1 must prove an upload → local delete → remote read round trip on our Kafka 4.4.0 broker. If it fails, we pin the broker to the plugin's 4.1 baseline and document why. |

## 3. Policy

For each retention class topic `k` (the iKafka classes, plus `default`):

* `retention.ms(k)` — **unchanged from iKafka**: fixed per class, deletion horizon.
* `local.retention.ms(k)` — **new, adaptive**: the hot window, set by the controller through
  `IncrementalAlterConfigs`.

### 3.1 Hot-window estimate

For every cell `c = (slot, event_type)` routed to class `k`, the monitor provides the finalised
revisit-age samples `a = accessed_at − produced_at` over the training window (all groups). Then:

```
hot(c)  = Q_q(a | c)                                 # q-quantile of revisit ages, default q = 0.90
hot(k)  = max_{c routed to k} hot(c) + m_hot          # m_hot = 1 slot margin
hot(k)  = clamp(hot(k), h_min, retention.ms(k))       # h_min = 1 segment duration
```

Interpretation: at least `q` of revisits are served from hot storage; the remaining revisits are still
served (from cold) because deletion still follows `retention.ms`. Cells with too few samples
(`< n_min`, default 20) use `hot = retention.ms(k)` (no tiering), which is the conservative choice for
latency.

**Why a quantile, not the LightGBM prediction:** the LightGBM target is the *last* access (a deletion
bound). Hot placement should follow *where most accesses fall*, which is a different quantity. A
quantile of the empirical revisit-age distribution per cell is simple, explainable and needs no second
model. A LightGBM quantile-regression variant (`objective="quantile"`) is possible later but is not
planned.

### 3.2 Cost-aware variant (reported, not default)

Pick `q` per class by minimising a simple cost index over the training window:

```
cost(q) = c_hot · hot_byte_seconds(q) + c_cold · cold_byte_seconds(q) + c_miss · cold_reads(q)
```

with illustrative unit costs documented in the experiment config. Reported as a sensitivity analysis
only, because real costs depend on the deployment.

### 3.3 Interaction with iKafka and PCDD

| State | Deletion (`retention.ms`) | Hot window (`local.retention.ms`) |
|---|---|---|
| Adaptive (gate passed, no drift) | iKafka class from LightGBM + margin | AHCT quantile per class |
| Gate failed (accuracy fallback) | `default` class (24 h) | `default` class hot window = `h_default` (1 round), rest cold |
| PCDD drift / cold start | `default` class | `h_default`; reference quantiles are stale, so no per-cell estimate |

The key effect to test: with AHCT, the **conservative fallback stops being expensive in local disk**,
because the long-lived default data is mostly cold. This makes PCDD's "fall back early" cheaper.

### 3.4 Safety rules

* AHCT never changes `retention.ms` and never deletes anything; it only decides where data lives.
* A hot-window change is applied at most once per round per class, logged in the audit log with the
  quantile inputs.
* If tiered storage is unavailable (plugin error, remote store unwritable), the controller sets
  `local.retention.ms = −2` (all hot) for affected classes and reports `tiering: degraded` in `/status`.

## 4. Metrics (added to methodology.md §8)

| Metric | Definition | Source |
|---|---|---|
| Hot bytes (time-avg, peak) | local on-disk partition bytes of data topics | `DescribeLogDirs` |
| Cold bytes (time-avg, peak) | bytes under the remote-store directory for the namespace | filesystem walk of the bind mount |
| Cold-read fraction | revisit reads whose offset was below the local log start offset at read time ÷ all revisit reads | consumers record local log start offset via `ListOffsets` |
| Read latency hot vs cold | p50/p95 fetch latency split by tier | consumers |
| Hot→cold lag | time from segment close to local deletion after upload | log-start-offset polling |
| Cost index | §3.2 formula with documented unit costs | derived |

## 5. Experiments

Added configurations (see experiments.md):

* **B4 static tiering:** `default` class only, fixed hot window (swept: 1, 2, 5 rounds), i.e. what an
  operator would do with plain Kafka tiered storage.
* **T full system:** iKafka + PCDD + AHCT.

Hypotheses (to test): T keeps premature losses at PCDD's level while using less hot storage than P and
B3 during fallback periods; B4 needs a longer static hot window than T to reach the same cold-read
fraction.

## 6. Limitations

* The filesystem "remote" store lives on the same machine, so cold-read latency is lower than real
  object storage would be. We report it as measured and do not extrapolate to S3.
* Tiering granularity is the segment, exactly like retention.
* Topic-level hot windows: cells with very different access ages that share a class get the maximum.

## 7. Implementation notes (Milestone 8)

What was built (`internal/policy/tiering.go`) and where it differs from the
design above:

* Hot windows are recomputed at slot 1 of every round from the revisit ages
  of rounds `[round − H − train_window, round − 1]` for the cells currently
  routed to each class. A changed value is applied with
  `IncrementalAlterConfigs` (`local.retention.ms` only) and audited with the
  sample counts.
* The default class uses the fixed `default_hot_slots` (5 slots = 1 round),
  set at topic creation.
* **Degraded mode differs from §3.4:** if the alter call fails (broker
  unreachable), AHCT records the error and marks itself `degraded`; the
  previous hot window stays in force. It does not try to set `−2`, because
  that would need the same unreachable broker. Retention routing is never
  affected (unit test `TestAHCTKafkaDownDegradesWithoutChangingRouting`).
* Live test (`go test -tags integration -run AHCT ./internal/policy/`): 30
  revisits at age 6 s on a cell routed to the 8-slot class set that class's
  `local.retention.ms` to 15 000 (q90 = 6 s → 2 slots + 1 margin), left
  `retention.ms` at 40 000 and the default class at 25 000.
* Cold bytes are measured by walking the plugin's directory. The layout,
  observed on Kafka 4.4 with plugin 1.2.1, is
  `<root>/<topic>-<topic id>/<partition>/<offset>-<uuid>.{log,indexes,rsm-manifest}`
  (unit test `TestRemoteBytesMatchesNamespacePrefix`).
* Cold reads are counted per request (offset below the local log start
  offset at read time); hot vs cold latency is split by whether a request
  touched the cold tier.
* Not implemented: the cost-aware variant (§3.2), a B4 hot-window sweep (B4
  uses one fixed window of 5 slots), and a separate hot→cold lag
  measurement.

