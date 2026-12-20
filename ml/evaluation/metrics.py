"""Regression and safety metrics for retention prediction.

safe_coverage is our operational version of the paper's undefined "accuracy":
the share of events whose promised retention (ceil(pred/slot) + margin slots)
is at least their actual retention, i.e. that would not have been deleted
before their last access. See docs/paper_analysis.md section 11.
"""
from __future__ import annotations

import numpy as np


def promised_s(pred_s, slot_s: float, margin_slots: int) -> np.ndarray:
    p = np.maximum(np.asarray(pred_s, dtype=float), 0.0)
    return (np.ceil(p / slot_s - 1e-9) + margin_slots) * slot_s


def regression_metrics(y, pred, *, slot_s: float, margin_slots: int) -> dict:
    y = np.asarray(y, dtype=float)
    pred = np.asarray(pred, dtype=float)
    n = len(y)
    if n == 0:
        return {"n": 0}
    err = pred - y
    ss_tot = float(np.sum((y - y.mean()) ** 2))
    r2 = None if ss_tot == 0 else float(1 - np.sum(err ** 2) / ss_tot)
    safe = promised_s(pred, slot_s, margin_slots) >= y - 1e-9
    tol = np.abs(np.ceil(np.maximum(pred, 0) / slot_s - 1e-9) - np.ceil(y / slot_s - 1e-9)) <= 1
    q = np.quantile(err, [0.05, 0.5, 0.95])
    return {
        "n": int(n),
        "mae_s": float(np.mean(np.abs(err))),
        "rmse_s": float(np.sqrt(np.mean(err ** 2))),
        "r2": r2,
        "safe_coverage": float(safe.mean()),
        "under_rate": float(1 - safe.mean()),
        "tolerance_acc": float(tol.mean()),
        "err_q05_s": float(q[0]), "err_q50_s": float(q[1]), "err_q95_s": float(q[2]),
    }
