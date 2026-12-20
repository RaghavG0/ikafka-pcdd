"""Feature extraction for retention-time prediction.

Inputs are the monitor's labels (one row per event x group):
    group, event_id, event_type, round, slot, produced_at_ns, label_s, revisited, missed

Feature sets
------------
F0 (faithful to the paper): slot (time sequence in round) and event_type.
F1 (extension, reported separately): F0 + lagged per-cell retention from earlier
    *finalised* rounds and the group's revisit volume in the last finalised round.

Leakage rule: a row for production round r may only use labels from rounds
<= r - 1 - horizon_rounds, i.e. rounds whose labels were final before round r
started. `assert_no_leakage` checks this.
"""
from __future__ import annotations

import math

import numpy as np
import pandas as pd

F0 = ["slot", "event_type"]
F1_EXTRA = ["lag1_mean_s", "lag2_mean_s", "lag3_mean_s", "prev_revisits"]


def load_labels(path: str) -> pd.DataFrame:
    df = pd.read_csv(path)
    df["event_type"] = df["event_type"].astype("category")
    df["revisited"] = df["revisited"].astype(bool)
    df["missed"] = df["missed"].astype(bool)
    return df


def finalised(df: pd.DataFrame, current_round: int, horizon_rounds: int) -> pd.DataFrame:
    """Rows whose labels were final at the start of `current_round`."""
    return df[df["round"] <= current_round - 1 - horizon_rounds]


def cell_table(df: pd.DataFrame, slot_seconds: float) -> pd.DataFrame:
    """Paper aggregation: mean retention per (group, round, slot, type), rounded up to slots."""
    t = (df.groupby(["group", "round", "slot", "event_type"], observed=True)["label_s"]
           .mean().reset_index(name="mean_label_s"))
    t["mean_label_slots_ceil"] = np.ceil(t["mean_label_s"] / slot_seconds).astype(int)
    return t


def f0(df: pd.DataFrame) -> pd.DataFrame:
    x = df[F0].copy()
    x["event_type"] = x["event_type"].astype("category")
    return x


def f1(df: pd.DataFrame, history: pd.DataFrame, horizon_rounds: int) -> pd.DataFrame:
    """F1 features for rows in `df`, computed only from `history` rows that were
    final before each row's round started (round <= r - 1 - horizon)."""
    cells = (history.groupby(["group", "round", "slot", "event_type"], observed=True)["label_s"]
                    .mean().rename("m").reset_index())
    revs = (history[history["revisited"].astype(bool)].groupby(["group", "round"])["event_id"].count()
                   .rename("n").reset_index())
    cell_map = {(g, r, s, str(t)): m for g, r, s, t, m in cells.itertuples(index=False)}
    rev_map = {(g, r): n for g, r, n in revs.itertuples(index=False)}
    out = f0(df)
    last_final = df["round"] - 1 - horizon_rounds
    for k in (1, 2, 3):
        src = last_final - (k - 1)
        out[f"lag{k}_mean_s"] = [
            cell_map.get((g, int(r), int(s), str(t)), np.nan)
            for g, r, s, t in zip(df["group"], src, df["slot"], df["event_type"])
        ]
    out["prev_revisits"] = [rev_map.get((g, int(r)), 0) for g, r in zip(df["group"], last_final)]
    out.attrs["source_rounds_max"] = (last_final).to_numpy()
    return out


def assert_no_leakage(features: pd.DataFrame, rows: pd.DataFrame, horizon_rounds: int) -> None:
    """Raise if any F1 feature was derived from a round not yet final."""
    if "source_rounds_max" not in features.attrs:
        return
    src = np.asarray(features.attrs["source_rounds_max"])
    limit = rows["round"].to_numpy() - 1 - horizon_rounds
    if np.any(src > limit):
        raise AssertionError("feature uses labels that were not final at prediction time")


def ceil_slots(seconds: np.ndarray | float, slot_seconds: float):
    return np.ceil(np.asarray(seconds) / slot_seconds - 1e-9)


def safe_slots(pred_s: float, slot_seconds: float, margin_slots: int) -> int:
    """Retention promised for a prediction: ceil(pred / slot) + margin, at least 1 slot."""
    return max(1, int(math.ceil(max(pred_s, 0.0) / slot_seconds - 1e-9)) + margin_slots)
