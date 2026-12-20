"""Offline evaluation of the retention model on a recorded run.

    python -m ml.evaluation.evaluate --run-dir experiments/runs/observe/<id> --out experiments/results/model/<name>

Chronological split: train on rounds [1, T-v-1], test on the last v complete
rounds before the censored tail (the final `--drop-tail` rounds are dropped
because accesses stop when the run ends). Reports F0 (paper features) and F1
(extension) separately, per group, with regression and safety metrics, and
draws actual vs predicted heatmaps (paper Fig. 5/6 analogue) and the error
distribution.
"""
from __future__ import annotations

import argparse
import json
import os
import time

import matplotlib
import numpy as np
import pandas as pd

matplotlib.use("Agg")
import lightgbm as lgb  # noqa: E402
import matplotlib.pyplot as plt  # noqa: E402

from ml.evaluation.metrics import regression_metrics  # noqa: E402
from ml.training.train import TYPES, design, lgbm_params  # noqa: E402


def evaluate(run_dir, out, test_rounds=3, drop_tail=4, horizon=1, seed=42, margin=1):
    """Chronological split: the last `test_rounds` usable rounds are the test
    set. The final `drop_tail` rounds are dropped because their labels are
    right-censored (the run ended before late revisits could happen); the
    default equals the controller's label horizon H = 4 rounds."""
    os.makedirs(out, exist_ok=True)
    meta = json.load(open(os.path.join(run_dir, "config.json")))
    S, K = meta["config"]["SlotSeconds"], meta["config"]["SlotsPerRound"]
    df = pd.read_csv(os.path.join(run_dir, "labels.csv"))
    last = df["round"].max() - drop_tail
    df = df[df["round"] <= last]
    test_from = last - test_rounds + 1
    res = {"workload": meta["workload"]["Name"], "rounds_used": int(last), "test_rounds": [int(test_from), int(last)],
           "slot_seconds": S, "groups": {}}
    err_all = {}
    for g, gd in df.groupby("group"):
        tr, te = gd[gd["round"] < test_from], gd[gd["round"] >= test_from]
        res["groups"][g] = {}
        for fs in ("F0", "F1"):
            hist = gd  # F1 lags are computed per row from rounds <= r-1-horizon only
            t0 = time.perf_counter()
            m = lgb.LGBMRegressor(**lgbm_params(seed)).fit(design(tr, fs, hist, horizon), tr["label_s"])
            fit_s = time.perf_counter() - t0
            xt = design(te, fs, hist, horizon)
            t1 = time.perf_counter()
            p = np.maximum(m.predict(xt), 0)
            infer_us = (time.perf_counter() - t1) / max(len(te), 1) * 1e6
            rel = te["revisited"].astype(bool).to_numpy()
            res["groups"][g][fs] = {
                "all": regression_metrics(te["label_s"], p, slot_s=S, margin_slots=margin),
                "revisited": regression_metrics(te["label_s"][rel], p[rel], slot_s=S, margin_slots=margin),
                "fit_s": fit_s, "inference_us_per_row": infer_us, "n_train": int(len(tr)),
            }
            if fs == "F0":
                err_all[g] = p - te["label_s"].to_numpy()
                te = te.assign(pred=p)
                fig, ax = plt.subplots(1, 2, figsize=(9, 3.2))
                for a, col, title in ((ax[0], "label_s", "actual"), (ax[1], "pred", "predicted (F0)")):
                    h = te.pivot_table(index="event_type", columns="slot", values=col, aggfunc="mean") / S
                    im = a.imshow(h.to_numpy(), aspect="auto", cmap="viridis", vmin=0, vmax=K)
                    a.set_yticks(range(len(h.index)), h.index)
                    a.set_xticks(range(len(h.columns)), h.columns)
                    a.set_xlabel("time sequence (slot)")
                    a.set_title(f"{g}: {title} retention (slots)")
                fig.colorbar(im, ax=ax, shrink=0.8)
                fig.savefig(os.path.join(out, f"heatmap_{g}.png"), dpi=110, bbox_inches="tight")
                plt.close(fig)
    fig, ax = plt.subplots(figsize=(7, 3.5))
    for g, e in err_all.items():
        ax.hist(e / S, bins=40, histtype="step", label=g)
    ax.set_xlabel("prediction error (slots), F0")
    ax.set_ylabel("events")
    ax.legend(fontsize=8)
    fig.savefig(os.path.join(out, "error_distribution.png"), dpi=110, bbox_inches="tight")
    plt.close(fig)
    json.dump(res, open(os.path.join(out, "evaluation.json"), "w"), indent=2)
    lines = [f"Test rounds {res['test_rounds'][0]}-{res['test_rounds'][1]} (chronological), slot {S} s.", "",
             "| group | features | MAE (s) | RMSE (s) | R² | safe-coverage (revisited) | n revisited | tolerance acc | n test | fit (s) | inference (µs/row) |",
             "|---|---|---|---|---|---|---|---|---|---|---|"]
    f = lambda v: "n/a" if v is None else f"{v:.3f}"
    for g, d in res["groups"].items():
        for fs, m in d.items():
            a, r = m["all"], m["revisited"]
            lines.append(f"| {g} | {fs} | {a['mae_s']:.2f} | {a['rmse_s']:.2f} | {f(a['r2'])} | "
                         f"{f(r.get('safe_coverage'))} | {r['n']} | {a['tolerance_acc']:.3f} | {a['n']} | "
                         f"{m['fit_s']:.3f} | {m['inference_us_per_row']:.1f} |")
    open(os.path.join(out, "evaluation.md"), "w").write("\n".join(lines) + "\n")
    return res


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-dir", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--test-rounds", type=int, default=3)
    ap.add_argument("--drop-tail", type=int, default=4)
    a = ap.parse_args()
    r = evaluate(a.run_dir, a.out, a.test_rounds, a.drop_tail)
    print(open(os.path.join(a.out, "evaluation.md")).read())


if __name__ == "__main__":
    main()
