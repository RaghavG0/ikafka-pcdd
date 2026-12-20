import json

import numpy as np
import pandas as pd

from ml.evaluation.metrics import promised_s, regression_metrics
from ml.training import train as T


def make_labels(path, rounds=14, slot_s=5.0):
    rows = []
    for r in range(1, rounds + 1):
        for s in range(1, 6):
            for t in T.TYPES:
                for i in range(3):
                    lab = (5 - s) * slot_s - i if s < 5 else 0.0  # "full" pattern
                    rows.append(dict(group="full", event_id=f"{t}-{r}-{s}-{i}", event_type=t, round=r, slot=s,
                                     produced_at_ns=0, label_s=max(lab, 0.0), revisited=int(lab > 0), missed=0))
    pd.DataFrame(rows).to_csv(path, index=False)


def run(tmp_path, **kw):
    lab = tmp_path / "labels.csv"
    make_labels(lab)
    args = ["--labels", str(lab), "--out-dir", str(tmp_path / "out"), "--current-round", "14",
            "--horizon-rounds", "2", "--seed", "7"]
    for k, v in kw.items():
        args += [f"--{k.replace('_', '-')}", str(v)]
    code = T.main(args)
    return code, json.load(open(tmp_path / "out" / "predictions.json"))


def test_metrics_definitions():
    m = regression_metrics([10, 0, 20], [9, 0, 6], slot_s=5, margin_slots=1)
    # promised: ceil(9/5)+1=3 slots=15>=10 ok; 0+1=5>=0 ok; ceil(6/5)+1=3 slots=15<20 unsafe
    assert m["safe_coverage"] == 2 / 3
    assert abs(m["mae_s"] - (1 + 0 + 14) / 3) < 1e-9
    assert list(promised_s([0, 4.9, 5.0], 5, 1)) == [5, 10, 10]
    assert regression_metrics([], [], slot_s=5, margin_slots=1) == {"n": 0}


def test_chronological_split_and_contract(tmp_path):
    code, p = run(tmp_path)
    assert code == 0 and p["status"] == "ok"
    # current 14, horizon 2 -> last final 11; val 10-11; train 4-9
    assert p["validated_on_rounds"] == [10, 11]
    assert p["trained_on_rounds"] == [4, 9]
    g = p["groups"]["full"]
    assert len(g["cells"]) == 5 * 7
    preds = {(c["slot"], c["type"]): c["pred_s"] for c in g["cells"]}
    assert preds[(1, "CO")] > preds[(4, "CO")] > preds[(5, "CO")]
    assert g["metrics"]["safe_coverage"] >= 0.9
    assert {"slot": 1, "type": "CO"} in g["interest"]


def test_deterministic(tmp_path):
    _, a = run(tmp_path)
    _, b = run(tmp_path)
    assert a["groups"]["full"]["cells"] == b["groups"]["full"]["cells"]


def test_insufficient_data(tmp_path):
    lab = tmp_path / "labels.csv"
    make_labels(lab, rounds=4)
    code = T.main(["--labels", str(lab), "--out-dir", str(tmp_path / "o"), "--current-round", "5",
                   "--horizon-rounds", "2"])
    assert code == 3
    assert json.load(open(tmp_path / "o" / "predictions.json"))["status"] == "insufficient_data"


def test_f1_runs_without_leakage(tmp_path):
    code, p = run(tmp_path, features="F1")
    assert code == 0 and p["feature_set"] == "F1"
