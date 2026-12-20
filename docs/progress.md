# Progress record

| Milestone | Status | Commit | Notes |
|---|---|---|---|
| 0 Research analysis and design | done, reviewed | d9db135 | Paper read via text extraction (figures by caption only). AHCT design added on review (d3cce3e). |
| 1 Skeleton and Kafka infrastructure | done, reviewed | 3f8115a | Kafka 4.4.0 KRaft + tiered storage; 20 unit + 5 integration tests pass. |
| 2 Workloads and consumer scenarios | done | c2cd213 | Declarative workloads (paper + D1-D5), offset index, backtracking, access/miss logging, experiment runner. |
| 3 Monitoring and features | done | 7745713 | Go monitor (labels with censoring, request series, revisit ages), Python F0/F1 features with leakage check. |
| 4 FFT periodicity | done | 43d73d8 | Correct on the paper workload; fails on 9-round intermittent cycles with 20 rounds (documented). |
| 5 LightGBM pipeline | done | 833bfba | Coverage 1.0 on the paper workload; 0.675 / 0.744 on intermittent / random access (gate rejects). |
| 6 Retention controller | done | ec32603 | Class topics + routing, gate, fallbacks, audit log; Kafka deletes 2.1–4.1 s late, never early. |
| 7 PCDD | done | a4ed74c | Bug found in the first live run (pre-drift model closed the episode) and fixed. |
| 8 AHCT tiering | done | 1159a85 | Hot windows via local.retention.ms; live test on Kafka 4.4. |
| 9 Benchmarks | done | see git log | 7 workloads × 3 seeds × 10 configurations; harness scheduler fixed so controllers cannot delay requests. |
| 10 Documentation | done | see git log | README, architecture rewrite, results, limitations, configuration, experiment guide, interview preparation. |

## Known gaps after Milestone 0

* The paper's "accuracy" is undefined; our gate uses safe-coverage (docs/paper_analysis.md §11).
* Segment settings `3 × 10^4` ms and `2^23` bytes are reconstructed from extracted text.
* Resolved in M1: `apache/kafka:4.4.0` works; `kadm` v1.20.1 needs Go 1.26 (auto-downloaded toolchain).

## Notes from Milestone 1

* Tiered storage on Kafka 4.4.0 with the Aiven plugin 1.2.1 works end to end in our test (upload,
  local deletion, cold read), although the plugin's own integration tests target Kafka 4.1.
* In the tiering smoke test the whole log moved to the cold tier (local log start = log end), because
  with `segment.ms=5000` the active segment also rolls and becomes eligible. Expected for a 1 s hot
  window; the hot/cold lag is measured properly in Milestone 8.
* The broker prints three `[cds]` JVM warnings at start-up (class-data-sharing archive mismatch). They
  come from the JVM inside the image, do not affect Kafka, and are ignored.

## Notes from Milestones 2–10

* M4: the first periodicity version binned requests at 1 s and found a 5 s "period" for every group
  (the slot grid, since requests start at slot boundaries). Binning per slot fixed it.
* M5: the offline evaluation first used a 1-round tail cut, which left right-censored labels in the
  test set; it now drops H = 4 rounds.
* M6: the reduction against 24 h is limited by the warm-up (rounds before the first model stay in the
  24 h default class); reported as such, plus a "footprint after warm-up" metric.
* M7: the first end-to-end run showed a pre-drift model (training already running when the alarm
  fired) closing the drift episode. Fixed: only a model trained from the alarm round on can close it.
* M8: degraded mode records errors and keeps the previous hot window instead of forcing −2 (the broker
  is unreachable in that case anyway).
* M9: the first benchmark attempt ran controllers inside the slot scheduler; training snapshots made
  requests up to 3 s late. Controllers now run concurrently; all 21 runs were repeated (max lateness
  0.22 s). The sandbox's 20 000 open-file limit for the broker could not be raised, so 1 s segments
  are only used where expiry or tiering needs them.
* M10: `ml/inference/` (an empty placeholder from M1) was removed; inference is part of
  `ml/training/train.py`, which writes `predictions.json`.
