"""Analyse the periodicity of every consumer group in a run directory.

    python -m ml.periodicity.analyze --run-dir experiments/runs/<id> --out experiments/results/periodicity/<name>

Writes periodicity.json, periodicity.md and one PNG per group. The configured
workload period is read **only** in `expected_period`, after detection, to
report agreement; the detector never sees it.
"""
from __future__ import annotations

import argparse
import json
import os

import matplotlib
import numpy as np
import pandas as pd

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

from ml.periodicity.fft import _spectrum, detect_period, request_series, retention_series  # noqa: E402


def expected_period(workload: dict, group: str, slot_s: float, k: int) -> float | None:
    """Ground truth for reporting only: the dominant period implied by the first rule."""
    for g in workload.get("Groups") or []:
        if g["Name"] != group:
            continue
        rule = (g["Phases"][0] or {}).get("Rule")
        if not rule:
            return None
        if rule["Kind"] == "random":
            return None
        slots = rule.get("Slots") or []
        every = rule.get("EveryNRounds") or 1
        if rule["Kind"] == "window" and not slots and not rule.get("Rounds"):
            return slot_s  # fires every slot
        cycle = rule.get("RoundCycle") or 0
        if rule.get("Rounds") and cycle:
            return cycle * k * slot_s
        return every * k * slot_s
    return None


def analyse(run_dir: str, out: str, bin_fraction: float = 1.0, seed: int = 0) -> dict:
    """Request series are binned at slot resolution by default. Requests are
    only issued at slot starts, so sub-slot bins would show the slot grid as a
    (trivial) 1-slot period for every group, including random ones."""
    os.makedirs(out, exist_ok=True)
    meta = json.load(open(os.path.join(run_dir, "config.json")))
    cfg, wl = meta["config"], meta["workload"]
    slot_s, k = cfg["SlotSeconds"], cfg["SlotsPerRound"]
    req = pd.read_csv(os.path.join(run_dir, "requests.csv"))
    labels = pd.read_csv(os.path.join(run_dir, "labels.csv"))
    ns0 = req["ns"].iloc[0]
    req = req[req["ns"] == ns0]
    t0, t1 = req["issued_at_ns"].min(), req["issued_at_ns"].max()
    t0 = t0 - (t0 % int(slot_s * 1e9))
    results = {}
    for group, gr in req.groupby("group"):
        bin_s = slot_s * bin_fraction
        x = request_series(gr["issued_at_ns"], int(t0), int(t1) + int(slot_s * 1e9), bin_s)
        r_req = detect_period(x, bin_s, seed=seed)
        lab = labels[(labels.group == group)]
        lab = lab[lab["round"] < lab["round"].max()]  # last round censored
        y = retention_series(lab, k)
        r_ret = detect_period(y, slot_s, seed=seed)
        exp = expected_period(wl, group, slot_s, k)
        results[group] = {"requests": r_req.to_dict(), "retention": r_ret.to_dict(), "expected_s": exp}

        fig, ax = plt.subplots(3, 1, figsize=(9, 7))
        tt = np.arange(len(x)) * bin_s
        ax[0].plot(tt, x, lw=0.8)
        ax[0].set_title(f"{group}: revisit requests per {bin_s:.1f}s bin")
        f, p = _spectrum(x, bin_s)
        m = f > 0
        ax[1].semilogx(1 / f[m], p[m], lw=0.8)
        ax[1].invert_xaxis()
        if r_req.period_fft_s:
            ax[1].axvline(r_req.period_fft_s, color="C3", ls="--", label=f"detected {r_req.period_fft_s:.1f}s")
        if exp:
            ax[1].axvline(exp, color="C2", ls=":", label=f"configured {exp:.1f}s")
        ax[1].set_xlabel("period (s)")
        ax[1].set_title("power spectrum")
        ax[1].legend(fontsize=8)
        ax[2].plot(np.arange(len(y)) * slot_s, y, lw=0.8)
        ax[2].set_title("mean retention per production slot (paper Fig. 3 signal)")
        ax[2].set_xlabel("time (s)")
        fig.tight_layout()
        fig.savefig(os.path.join(out, f"{group}.png"), dpi=110)
        plt.close(fig)

    json.dump(results, open(os.path.join(out, "periodicity.json"), "w"), indent=2)
    lines = ["| group | configured (s) | FFT on requests (s) | peaks on requests (s) | periodic | p | FFT on retention (s) | peaks on retention (s) |",
             "|---|---|---|---|---|---|---|---|"]
    fmt = lambda v: "–" if v is None else f"{v:.1f}"
    for g, r in results.items():
        q, t = r["requests"], r["retention"]
        pv = "–" if q["p_value"] is None else f"{q['p_value']:.3f}"
        lines.append(f"| {g} | {fmt(r['expected_s'])} | {fmt(q['period_fft_s'])} | {fmt(q['period_peaks_s'])} | "
                     f"{q['periodic']} ({q['reason']}) | {pv} | {fmt(t['period_fft_s'])} | {fmt(t['period_peaks_s'])} |")
    open(os.path.join(out, "periodicity.md"), "w").write("\n".join(lines) + "\n")
    return results


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-dir", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--seed", type=int, default=0)
    ap.add_argument("--bin-fraction", type=float, default=1.0, help="request bin width as a fraction of the slot")
    a = ap.parse_args()
    res = analyse(a.run_dir, a.out, bin_fraction=a.bin_fraction, seed=a.seed)
    print(json.dumps(res, indent=2))


if __name__ == "__main__":
    main()
