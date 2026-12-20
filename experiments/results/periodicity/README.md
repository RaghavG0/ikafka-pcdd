# Periodicity detection results (Milestone 4)

Measured on three observation runs (accelerated profile: slot 5 s, 5 slots per
round, 20 rounds, seed 42, one static 24 h namespace `b2`). The raw runs are
not committed (`experiments/runs/` is gitignored); regenerate them with:

```bash
make up
go run ./cmd/ikafka -bench experiments/configs/observe.yaml -workload experiments/workloads/w_paper.yaml     -rounds 20 -out experiments/runs/observe
go run ./cmd/ikafka -bench experiments/configs/observe.yaml -workload experiments/workloads/w_paper_int.yaml -rounds 20 -out experiments/runs/observe
go run ./cmd/ikafka -bench experiments/configs/observe.yaml -workload experiments/workloads/d4_irregular.yaml -rounds 20 -out experiments/runs/observe
.venv/bin/python -m ml.periodicity.analyze --run-dir experiments/runs/observe/<run-id> --out experiments/results/periodicity/<workload>
```

Run IDs used here: `r1797773188-w-paper-s42`, `r1797773189-w-paper-int-s42`,
`r1797773190-d4-irregular-s42`.

The detector only sees request timestamps (binned per slot) and the label
series. The "configured" column is read from the workload file after
detection, for reporting only.

## Results

| workload | group | configured | detected (FFT, requests) | verdict |
|---|---|---|---|---|
| w_paper | full | 25 s | 25.0 s, p = 0.005 | correct |
| w_paper | certain_part | 25 s | 25.0 s, p = 0.005 | correct |
| w_paper | certain_key | 25 s | 25.0 s, p = 0.005 | correct |
| w_paper | regular | every slot | constant rate (every bin) | correct |
| w_paper_int | full | 225 s (9-round cycle) | 12.5 s | **wrong** |
| w_paper_int | certain_part | 225 s | not significant (p = 0.015) | **missed** |
| w_paper_int | regular | 225 s | 14.0 s | **wrong** |
| w_paper_int | certain_key | every slot | constant rate | correct |
| d4_irregular | adhoc (random) | none | not significant (p = 0.05) | correct rejection |
| d4_irregular | regular | every slot | constant rate | correct |

Per-group tables with the time-domain peak estimate and the retention-series
period are in `<workload>/periodicity.md`; plots in `<workload>/<group>.png`.

## Failures and why

* **Intermittent rounds (w_paper_int).** The true period is a 9-round cycle
  (225 s); 20 rounds cover only 2.2 cycles, and within each cycle the activity
  pattern is irregular (for example rounds 1, 3, 5, 7). The spectrum is then
  dominated by within-round structure and the detector reports 12.5–14 s. The
  time-domain peak estimate for `regular` (192.5 s) is closer but still wrong.
  More cycles would be needed; this is a limitation of FFT on short windows,
  not something we tuned away.
* **Slot-grid artefact (fixed).** The first version binned requests at 1 s.
  Requests are only issued at slot starts, so every group, including the
  random `adhoc` group, showed a significant 5 s period. Binning at slot
  resolution removes that artefact; groups active in every slot are now
  reported as `constant_every_bin` instead of a spurious FFT period.
* **Retention-series column.** The paper's Fig. 3 signal (mean retention per
  production slot) is near-constant for `regular` and `certain_key`, so the
  FFT period in that column (for example 18.2 s) is noise; no significance test
  is applied to it and it is not used by the controller.
* **adhoc p-value.** The random group's p = 0.05 is above our alpha (0.01)
  but not by a wide margin; with other seeds it could cross. Treat the
  periodic flag as a feature for the model, not as ground truth.

The periodicity result is used as a feature and as the phase length for PCDD
reference profiles; the controller never depends on it being correct
(retention classes come from the LightGBM prediction plus the gate).
