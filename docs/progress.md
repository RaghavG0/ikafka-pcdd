# Progress record

| Milestone | Status | Commit | Notes |
|---|---|---|---|
| 0 Research analysis and design | done, reviewed | d9db135 | Paper read via text extraction (figures by caption only). AHCT design added on review. |
| 1 Skeleton and Kafka infrastructure | done | 3f8115a | Kafka 4.4.0 KRaft + tiered storage; 20 unit + 5 integration tests pass. |
| 2 Workloads and consumer scenarios | done | see git log | Declarative workloads (paper + D1-D5), offset index, backtracking, access/miss logging, experiment runner. |
| 3 Monitoring and features | done | see git log | Go monitor (labels with censoring, request series, revisit ages), Python F0/F1 features with leakage check. |
| 4 FFT periodicity | not started | | |
| 5 LightGBM pipeline | not started | | |
| 6 Retention controller | not started | | |
| 7 PCDD | not started | | |
| 8 AHCT tiering | not started | | |
| 9 Benchmarks | not started | | |
| 10 Documentation | not started | | |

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
