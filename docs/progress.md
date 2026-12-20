# Progress record

| Milestone | Status | Commit | Notes |
|---|---|---|---|
| 0 Research analysis and design | done, reviewed | d9db135 | Paper read via text extraction (figures by caption only). AHCT design added on review. |
| 1 Skeleton and Kafka infrastructure | not started | | |
| 2 Workloads and consumer scenarios | not started | | |
| 3 Monitoring and features | not started | | |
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
* Kafka 4.4.0 image tag and franz-go/kadm Go toolchain requirement to be verified in Milestone 1.
