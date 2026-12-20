"""Train per-group LightGBM retention models and export the controller contract.

    python -m ml.training.train --labels labels.csv --requests requests.csv --out-dir DIR \
        --current-round 12 --horizon-rounds 4 --slot-seconds 5 --slots-per-round 5

Data split (chronological, no shuffling):
    final rounds  = rounds <= current_round - 1 - horizon_rounds   (labels can no longer change)
    validation    = the last `val_rounds` final rounds
    training      = up to `train_window` final rounds before validation, not before --since-round
The model validated on the validation rounds is the one exported.

Exit codes: 0 ok, 3 not enough final rounds (predictions.json still written with status).
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone

import lightgbm as lgb
import numpy as np
import pandas as pd

from ml.evaluation.metrics import regression_metrics
from ml.periodicity.fft import detect_period, request_series
from ml.preprocessing import features as F

TYPES = ["CO", "NO2", "O3", "PM10", "PM2.5", "SO2", "VOC"]


def lgbm_params(seed: int) -> dict:
    return dict(objective="regression", n_estimators=200, learning_rate=0.05, num_leaves=15,
                min_child_samples=5, random_state=seed, deterministic=True, force_row_wise=True,
                n_jobs=1, verbose=-1)


def design(df: pd.DataFrame, feature_set: str, history: pd.DataFrame | None, horizon: int) -> pd.DataFrame:
    if feature_set == "F0":
        x = F.f0(df)
    else:
        x = F.f1(df, history, horizon)
        F.assert_no_leakage(x, df, horizon)
    x["event_type"] = pd.Categorical(x["event_type"].astype(str), categories=TYPES)
    x["slot"] = x["slot"].astype(int)
    return x


def train(args) -> dict:
    t_start = time.perf_counter()
    labels = pd.read_csv(args.labels)
    reqs = pd.read_csv(args.requests) if args.requests and os.path.exists(args.requests) else None
    last_final = args.current_round - 1 - args.horizon_rounds
    val_from = last_final - args.val_rounds + 1
    train_to = val_from - 1
    train_from = max(args.since_round, train_to - args.train_window + 1, 1)
    out = {
        "schema_version": 1, "status": "ok",
        "model_id": f"lgbm-{args.features}-r{args.current_round}-seed{args.seed}",
        "created_at": datetime.now(timezone.utc).isoformat(),
        "current_round": args.current_round, "trained_on_rounds": [train_from, train_to],
        "validated_on_rounds": [val_from, last_final], "slot_seconds": args.slot_seconds,
        "slots_per_round": args.slots_per_round, "margin_slots": args.margin_slots,
        "feature_set": args.features, "seed": args.seed, "groups": {},
        "versions": {"lightgbm": lgb.__version__, "numpy": np.__version__, "pandas": pd.__version__},
    }
    if train_to - train_from + 1 < args.min_train_rounds or val_from < 1:
        out["status"] = "insufficient_data"
        return out
    groups = args.groups.split(",") if args.groups else sorted(labels["group"].unique())
    S, K = args.slot_seconds, args.slots_per_round
    for g in groups:
        gd = labels[labels.group == g]
        tr = gd[(gd["round"] >= train_from) & (gd["round"] <= train_to)]
        va = gd[(gd["round"] >= val_from) & (gd["round"] <= last_final)]
        if len(tr) == 0 or len(va) == 0:
            out["groups"][g] = {"status": "no_data"}
            continue
        hist = gd[gd["round"] <= last_final]
        t0 = time.perf_counter()
        model = lgb.LGBMRegressor(**lgbm_params(args.seed))
        model.fit(design(tr, args.features, hist, args.horizon_rounds), tr["label_s"])
        fit_s = time.perf_counter() - t0
        pv = np.maximum(model.predict(design(va, args.features, hist, args.horizon_rounds)), 0)
        rel = va["revisited"].astype(bool).to_numpy()
        m_all = regression_metrics(va["label_s"], pv, slot_s=S, margin_slots=args.margin_slots)
        m_rel = regression_metrics(va["label_s"][rel], pv[rel], slot_s=S, margin_slots=args.margin_slots)

        # Cell table for the upcoming round(s): every (slot, type).
        cells = pd.DataFrame([(g, args.current_round, s, t) for s in range(1, K + 1) for t in TYPES],
                             columns=["group", "round", "slot", "event_type"])
        t1 = time.perf_counter()
        cp = np.maximum(model.predict(design(cells, args.features, hist, args.horizon_rounds)), 0)
        infer_ms = (time.perf_counter() - t1) * 1000
        seen = gd[(gd["round"] >= train_from) & (gd["round"] <= last_final) & gd["revisited"].astype(bool)]
        interest = sorted({(int(s), str(t)) for s, t in zip(seen["slot"], seen["event_type"])})

        period = None
        if reqs is not None:
            gr = reqs[(reqs.group == g) & (reqs["round"] >= train_from) & (reqs["round"] <= last_final)]
            if len(gr) > 0:
                t_lo = int(gr["issued_at_ns"].min())
                t_lo -= t_lo % int(S * 1e9)
                span = (last_final - train_from + 1) * K * S
                x = request_series(gr["issued_at_ns"], t_lo, t_lo + int(span * 1e9), S)  # slot bins (see analyze.py)
                period = detect_period(x, S, seed=args.seed).to_dict()
        if args.save_models:
            model.booster_.save_model(os.path.join(args.out_dir, f"model_{g}.txt"))
        out["groups"][g] = {
            "status": "ok", "metrics": m_rel if m_rel.get("n", 0) > 0 else m_all,
            "metrics_all_events": m_all, "metrics_revisited": m_rel,
            "fit_s": fit_s, "inference_ms_cells": infer_ms, "n_train": int(len(tr)),
            "period": period, "interest": [{"slot": s, "type": t} for s, t in interest],
            "cells": [{"slot": int(s), "type": str(t), "pred_s": float(p)}
                      for s, t, p in zip(cells["slot"], cells["event_type"], cp)],
        }
    out["train_time_s"] = time.perf_counter() - t_start
    return out


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--labels", required=True)
    ap.add_argument("--requests")
    ap.add_argument("--out-dir", required=True)
    ap.add_argument("--current-round", type=int, required=True)
    ap.add_argument("--horizon-rounds", type=int, default=4)
    ap.add_argument("--train-window", type=int, default=6)
    ap.add_argument("--min-train-rounds", type=int, default=3)
    ap.add_argument("--val-rounds", type=int, default=2)
    ap.add_argument("--since-round", type=int, default=1)
    ap.add_argument("--slot-seconds", type=float, default=5.0)
    ap.add_argument("--slots-per-round", type=int, default=5)
    ap.add_argument("--margin-slots", type=int, default=1)
    ap.add_argument("--features", choices=["F0", "F1"], default="F0")
    ap.add_argument("--groups", default="")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--save-models", action="store_true")
    a = ap.parse_args(argv)
    os.makedirs(a.out_dir, exist_ok=True)
    res = train(a)
    tmp = os.path.join(a.out_dir, "predictions.json.tmp")
    with open(tmp, "w") as f:
        json.dump(res, f, indent=1)
    os.replace(tmp, os.path.join(a.out_dir, "predictions.json"))  # atomic for the Go reader
    return 0 if res["status"] == "ok" else 3


if __name__ == "__main__":
    sys.exit(main())
