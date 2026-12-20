# PCDD checks (Milestone 7)

## ADWIN against river (`go test -v -run TestADWINMatchesRiver ./internal/drift/`)

Fixtures generated with river 0.27 `drift.ADWIN(delta=0.002)` by
`ml/tools/make_adwin_fixtures.py` (`internal/drift/testdata/adwin_river.json`).
First detection index, Go vs river:

| stream | seed 1 | seed 2 | seed 3 |
|---|---|---|---|
| stable | none / none | none / none | none / none |
| sudden shift at 1000 | 1057 / 1061 | 1056 / 1057 | 1046 / 1046 |
| gradual ramp from 1000 | 1057 / 1069 | 1021 / 1030 | 972 / 975 |
| gaussian shift at 1000 | 1095 / 1099 | 1096 / 1099 | 1095 / 1096 |

The Go version cuts on every sample (`Clock = 1`); river checks every 32
samples, which explains why river is never earlier.

## PCDD unit scenarios (`go test -v ./internal/drift/`)

| test | result |
|---|---|
| stable certain-part pattern, 70 monitored rounds, with and without novelty | no alarm |
| sudden change at round 16, novelty on | alarm in round 16 |
| dense change, ADWIN only | alarm 10 rounds after the change |
| sparse change (once every 3 rounds), ADWIN only | no alarm in the first 4 rounds after the change (the test only asserts this; documented limitation) |
| unseen consumer group | alarm on its first request |
| no model yet | always allowed (the controller is on default anyway) |

## End-to-end: `experiments/configs/smoke_pcdd.yaml`, `d3_sudden`, 30 rounds, seed 42

The `recovery` group re-reads the previous slot every round until round 15;
from round 16 it re-reads the last 15 slots every third round.

### First run: bug found

Run `r1797774083-d3-sudden-s42` (before the fix). PCDD (`p`) raised a novelty
alarm at round 16, slot 3, and fell back at slot 4. In round 17 a retrain that
had started *before* the alarm (round 16, slot 1, trained on rounds up to 9)
finished, passed the gate on old behaviour, and closed the drift episode. The
change hit again in round 19 and was detected again. Result: `p` lost 2688
requested events, `b3` 3948.

**Fix** (`internal/policy/adaptive.go`, `applyPending`): while a drift episode
is open, only a model whose training window starts at or after the alarm round
can close it; others are recorded as `drift_pending` in the audit log and
ignored. Unit test: `TestOnlyPostDriftModelResolvesEpisode`.

### Second run (with the fix): `r1797774909-d3-sudden-s42`

| config | lost events (misses) | retrieval success | slots fully on default / total | retrains |
|---|---|---|---|---|
| B2 static 24 h | 0 | 1.0000 | – | – |
| B3 adaptive (no drift detection) | 3990 | 0.8807 | 50 / 150 | 7 |
| PA PCDD, ADWIN only | 3997 | 0.8805 | 50 / 150 | 7 |
| P PCDD with novelty | **1925** | **0.9425** | 122 / 150 | 9 |

* `p`: novelty alarm at round 16, slot 3 (lookback 75.5 s against a reference
  maximum of about 5 s); fallback from slot 4. The model that was in training
  when the alarm fired was rejected (`drift_pending`, trained from round 4).
  Post-drift retrains ran every round from round 25 (first round with 3
  post-drift training rounds plus 2 validation rounds final). None passed the
  gate: the recovery group's safe-coverage was 0.5–0.8 because F0 features
  cannot express "every third round". So `p` stayed on the default class until
  the end, which is the safe outcome.
* `b3` and `pa`: the gate only noticed the change at round 20, when the first
  labels of the new behaviour became final (H = 4 rounds), and then pinned all
  cells to the default class.
* `pa` (ADWIN only) never alarmed: the change is sparse (one request every
  third round), the case the unit test documents.
* The 1925 events that `p` still lost come from the first changed request
  (round 16, slot 3): PCDD reacts to the change, it cannot predict it.

Single seed. The benchmark repeats this with three seeds (`experiments/results/bench`).
