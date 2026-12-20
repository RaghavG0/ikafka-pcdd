import numpy as np
import pandas as pd
import pytest

from ml.preprocessing import features as F


def synth(rounds=8, slot_s=5.0):
    rows = []
    for g in ("full", "key"):
        for r in range(1, rounds + 1):
            for s in range(1, 6):
                for t in ("CO", "PM2.5"):
                    lab = (5 - s) * slot_s if (g == "full" or t == "PM2.5") else 0.0
                    rows.append(dict(group=g, event_id=f"{t}-{r}-{s}", event_type=t, round=r, slot=s,
                                     produced_at_ns=0, label_s=lab, revisited=lab > 1, missed=False))
    df = pd.DataFrame(rows)
    df["event_type"] = df["event_type"].astype("category")
    return df


def test_finalised_respects_horizon():
    df = synth()
    out = F.finalised(df, current_round=7, horizon_rounds=2)
    assert out["round"].max() == 4


def test_cell_table_rounds_up():
    df = synth()
    df.loc[0, "label_s"] = 19.0  # full, r1, s1, CO: (19+...)/1
    t = F.cell_table(df, 5.0)
    row = t[(t.group == "full") & (t["round"] == 1) & (t.slot == 1) & (t.event_type == "CO")].iloc[0]
    assert row.mean_label_slots_ceil == 4  # ceil(19/5)


def test_f1_uses_only_final_rounds():
    df = synth()
    target = df[df["round"] == 8]
    hist = df[df["round"] <= 8 - 1 - 2]
    x = F.f1(target, hist, horizon_rounds=2)
    F.assert_no_leakage(x, target, 2)
    # lag1 comes from round 5 = 8-1-2.
    r = target.reset_index(drop=True)
    i = r.index[(r.group == "full") & (r.slot == 1) & (r.event_type == "CO")][0]
    assert x["lag1_mean_s"].iloc[i] == pytest.approx(20.0)


def test_leakage_detected():
    df = synth()
    target = df[df["round"] == 8]
    x = F.f1(target, df, horizon_rounds=2)
    x.attrs["source_rounds_max"] = target["round"].to_numpy()  # pretend we used round 8 itself
    with pytest.raises(AssertionError):
        F.assert_no_leakage(x, target, 2)


def test_safe_slots():
    assert F.safe_slots(0.0, 5.0, 1) == 1
    assert F.safe_slots(10.0, 5.0, 1) == 3
    assert F.safe_slots(10.1, 5.0, 1) == 4
    assert F.safe_slots(-3, 5.0, 0) == 1
