"""Aggregate benchmark runs into tables and plots (Milestone 9).

    .venv/bin/python experiments/analysis/analyze_bench.py --runs experiments/runs/bench --out experiments/results/bench

Every number written here is computed from files the runs produced
(summary.json, storage.csv, requests.csv, clock.json, config.json). Nothing
is typed in by hand. Runs that did not finish (no summary.json) are listed
as incomplete and skipped.
"""
from __future__ import annotations

import argparse
import glob
import json
import os

import matplotlib
import numpy as np
import pandas as pd

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

# Categorical slots from the dataviz reference palette (light mode), fixed
# order, assigned by namespace identity (never by rank).
COLORS = {"b2": "#257de0", "b3": "#f47230", "p": "#00b894", "t": "#6a4ce2", "b1-1": "#ec4647"}
TEXT, TEXT2, GRID = "#191919", "#666666", "#e5e5e5"
ORDER = ["b1-1", "b1-2", "b1-3", "b1-5", "b2", "b3", "pa", "p", "b4", "t"]
ADAPTIVE = {"b3", "pa", "p", "t"}
DETECT_WINDOW_ROUNDS = 8
ROUND_S = [25.0]  # set per run in per_run_rows (slot seconds x slots per round)  # a change counts as detected if an alarm follows within this many rounds


def load_run(d: str) -> dict | None:
    if not os.path.exists(os.path.join(d, "summary.json")):
        return None
    cfg = json.load(open(os.path.join(d, "config.json")))
    summ = json.load(open(os.path.join(d, "summary.json")))
    st = pd.read_csv(os.path.join(d, "storage.csv"))
    req = pd.read_csv(os.path.join(d, "requests.csv"))
    S, K = cfg["config"]["SlotSeconds"], cfg["config"]["SlotsPerRound"]
    cpath = os.path.join(d, "clock.json")
    if os.path.exists(cpath):
        start = json.load(open(cpath))["start_ns"]
    else:  # older runs: recover the clock start from request times
        r0 = req.iloc[0]
        start = int(r0.issued_at_ns - (((r0["round"] - 1) * K + r0.slot - 1) * S + 0.1 * S) * 1e9)
    st["round"] = np.floor((st.t_ns - start) / 1e9 / (S * K)).astype(int) + 1
    off = cfg["config"].get("RequestOffsetFraction", 0.1)
    sched = start + (((req["round"] - 1) * K + req.slot - 1) * S + off * S) * 1e9
    late = (req.issued_at_ns - sched) / 1e9  # how late the harness issued each request (s)
    return {"dir": d, "cfg": cfg, "summary": {r["namespace"]: r for r in summ}, "storage": st, "requests": req,
            "S": S, "K": K, "workload": cfg["workload"]["Name"], "seed": cfg["seed"],
            "rounds": cfg["workload"]["Rounds"], "change_points": cfg["workload"].get("ChangePoints") or [],
            "late_p99_s": float(late.quantile(0.99)), "late_max_s": float(late.max())}


def storage_stats(st: pd.DataFrame, ns: str, lo: int, hi: int) -> dict:
    s = st[(st.ns == ns) & (st["round"] >= lo) & (st["round"] <= hi)]
    if s.empty:
        return {}
    tot = s.local_bytes + s.remote_bytes
    x = (s.t_ns - s.t_ns.min()) / 1e9
    span = x.max() if len(s) > 1 else 0
    slope = float(np.polyfit(x, tot, 1)[0]) if span > 0 else np.nan  # bytes per second
    return {"growth_mib_per_round": slope * ROUND_S[0] / 2**20,
            "local_mean": s.local_bytes.mean(), "local_peak": s.local_bytes.max(),
            "remote_mean": s.remote_bytes.mean(), "total_mean": tot.mean(), "total_peak": tot.max()}


def drift_metrics(run: dict, ns: str) -> dict:
    status = run["summary"][ns].get("status") or {}
    pc = status.get("pcdd")
    if not pc:
        return {}
    alarms = pc.get("alarms") or []
    K = run["K"]
    cps = run["change_points"]
    out = {"alarms": len(alarms), "fallback_slots": pc.get("fallback_slots", 0)}
    first_cp = min((c["Round"] for c in cps), default=None)
    out["false_alarms"] = sum(1 for a in alarms if first_cp is None or a["round"] < first_cp)
    if cps:
        cp = cps[0]
        out["detected"] = any(cp["Round"] <= a["round"] < cp["Round"] + DETECT_WINDOW_ROUNDS for a in alarms)
        after = [a for a in alarms if a["round"] >= cp["Round"]]
        if after:
            a = min(after, key=lambda a: (a["round"], a["slot"]))
            out["delay_slots"] = (a["round"] - cp["Round"]) * K + (a["slot"] - 1)
            out["first_signal"] = a["signal"]
        res = [r for r in (pc.get("resolved_rounds") or []) if r >= cp["Round"]]
        if res:
            out["recovery_rounds"] = res[0] - cp["Round"]
    return out


def miss_split(run: dict, ns: str) -> dict:
    r = run["requests"]
    r = r[r.ns == ns]
    cps = run["change_points"]
    cp = cps[0]["Round"] if cps else None
    out = {}
    if cp:
        pre, post = r[r["round"] < cp], r[r["round"] >= cp]
        out["misses_pre_cp"] = int(pre.misses.sum())
        out["misses_post_cp"] = int(post.misses.sum())
        out["success_post_cp"] = float(post.hits.sum() / post.requested.sum()) if post.requested.sum() else np.nan
    return out


def per_run_rows(run: dict, steady_from: int) -> list[dict]:
    rows = []
    ROUND_S[0] = run["S"] * run["K"]
    hi = run["rounds"]
    b2 = storage_stats(run["storage"], "b2", steady_from, hi)
    b2_all = storage_stats(run["storage"], "b2", 1, hi)
    for ns, res in run["summary"].items():
        stat = res.get("status") or {}
        row = {"workload": run["workload"], "seed": run["seed"], "ns": ns,
               "retrieval_success": res["retrieval_success"], "misses": res["misses"],
               "requested": res["requested_events"], "cold_hits": res.get("cold_hits", 0),
               "p50_ms": res["latency_p50_ms"], "p95_ms": res["latency_p95_ms"],
               "request_late_p99_s": run["late_p99_s"], "request_late_max_s": run["late_max_s"]}
        s = storage_stats(run["storage"], ns, steady_from, hi)
        sa = storage_stats(run["storage"], ns, 1, hi)
        if s:
            row.update({f"steady_{k}": v for k, v in s.items()})
            row["hot_reduction_vs_b2"] = b2["local_mean"] / s["local_mean"] if s["local_mean"] else np.nan
            row["total_reduction_vs_b2"] = b2["total_mean"] / s["total_mean"] if s["total_mean"] else np.nan
            row["peak_hot_reduction_vs_b2"] = b2["local_peak"] / s["local_peak"] if s["local_peak"] else np.nan
            row["whole_run_hot_reduction_vs_b2"] = b2_all["local_mean"] / sa["local_mean"] if sa["local_mean"] else np.nan
        # Footprint without the warm-up: everything produced before the first
        # model sits in the 24 h default class for the rest of the run. For
        # untiered adaptive namespaces subtract the local bytes present when
        # the first model-based routing was published.
        nst = run["storage"][(run["storage"].ns == ns) & (run["storage"]["round"] >= steady_from)
                             & (run["storage"]["round"] <= hi)]
        if ns in ADAPTIVE and not (stat.get("tiering") or ns == "t"):
            t0 = first_model_ns(run, ns)
            if t0 is not None:
                allst = run["storage"][run["storage"].ns == ns]
                base = allst[allst.t_ns <= t0].local_bytes
                if len(base):
                    row["post_warmup_mib"] = float((nst.local_bytes - base.iloc[-1]).mean() / 2**20)
        elif ns not in ADAPTIVE and not nst.empty and ns not in ("b4",):
            row["post_warmup_mib"] = float(nst.local_bytes.mean() / 2**20) if ns != "b2" else np.nan
        if ns in ADAPTIVE:
            row.update({"retrains": stat.get("retrains"), "policy_changes": stat.get("policy_changes"),
                        "slots_full_fallback": stat.get("slots_full_fallback"),
                        "slots_total": stat.get("slots_total"), "slots_any_default": stat.get("slots_any_default")})
            tt = stat.get("train_times_s") or []
            row["train_time_mean_s"] = float(np.mean(tt)) if tt else np.nan
            if "tiering" in stat:
                row["tier_changes"] = stat["tiering"].get("changes")
                row["tier_errors"] = stat["tiering"].get("errors")
        rq = run["requests"][run["requests"].ns == ns]
        if "cold" in rq.columns and (rq.cold > 0).any():
            row["p95_ms_cold_requests"] = float(rq[rq.cold > 0].latency_ms.quantile(0.95))
            row["p95_ms_hot_requests"] = float(rq[rq.cold == 0].latency_ms.quantile(0.95))
            row["cold_request_share"] = float((rq.cold > 0).mean())
        row.update(drift_metrics(run, ns))
        row.update(miss_split(run, ns))
        rows.append(row)
    return rows


def first_model_ns(run: dict, ns: str):
    path = os.path.join(run["dir"], ns, "audit.jsonl")
    if not os.path.exists(path):
        return None
    for line in open(path):
        rec = json.loads(line)
        if rec.get("event") == "policy" and rec.get("reason") == "model":
            return int(pd.Timestamp(rec["t"]).value)
    return None


def fmt(m, s, digits=2):
    if pd.isna(m):
        return "–"
    if pd.isna(s) or s == 0:
        return f"{m:.{digits}f}"
    return f"{m:.{digits}f} ± {s:.{digits}f}"


def tables(df: pd.DataFrame, out: str) -> str:
    lines = []
    g = df.groupby(["workload", "ns"])
    num = [c for c in df.columns if c not in ("workload", "ns") and pd.api.types.is_numeric_dtype(df[c])]
    agg = g[num].agg(["mean", "std"])
    n = g.size()
    for wl in sorted(df.workload.unique()):
        lines += [f"### {wl}", "", f"Seeds: {sorted(df[df.workload == wl].seed.unique().tolist())}", "",
                  "| config | hot storage reduction vs B2 (steady) | total storage reduction vs B2 | peak hot reduction | storage growth (MiB/round, steady) | footprint after warm-up (MiB) | retrieval success | misses | p95 latency (ms) | cold hits | retrains | fallback slots / total |",
                  "|---|---|---|---|---|---|---|---|---|---|---|---|"]
        for ns in ORDER:
            if (wl, ns) not in agg.index:
                continue
            a = agg.loc[(wl, ns)]
            get = lambda c: (a[(c, "mean")], a[(c, "std")]) if (c, "mean") in a.index else (np.nan, np.nan)
            fb = get("slots_full_fallback")
            tot = get("slots_total")
            fbs = "–" if pd.isna(fb[0]) else f"{fb[0]:.0f} / {tot[0]:.0f}"
            lines.append(f"| {ns} | {fmt(*get('hot_reduction_vs_b2'))}× | {fmt(*get('total_reduction_vs_b2'))}× | "
                         f"{fmt(*get('peak_hot_reduction_vs_b2'))}× | {fmt(*get('steady_growth_mib_per_round'), 3)} | {fmt(*get('post_warmup_mib'), 3)} | {fmt(*get('retrieval_success'), 4)} | "
                         f"{fmt(*get('misses'), 0)} | {fmt(*get('p95_ms'), 1)} | {fmt(*get('cold_hits'), 0)} | "
                         f"{fmt(*get('retrains'), 1)} | {fbs} |")
        w = df[df.workload == wl]
        lines.append(f"\nRuns per config: {int(n.loc[wl].max())}. Request issue lateness (harness timing): "
                     f"p99 ≤ {w.request_late_p99_s.max():.3f} s, max {w.request_late_max_s.max():.3f} s.\n")
        tier = df[(df.workload == wl) & df.ns.isin(["b2", "p", "b4", "t"])]
        if not tier.empty:
            lines += ["| config | hot MiB (mean, steady) | cold MiB (mean, steady) | requests touching cold | p95 latency hot-only requests (ms) | p95 latency requests with cold reads (ms) | hot-window changes |",
                      "|---|---|---|---|---|---|---|"]
            for ns in ["b2", "p", "b4", "t"]:
                r = tier[tier.ns == ns]
                if r.empty:
                    continue
                col = lambda c: r[c] if c in r else pd.Series([np.nan] * len(r))
                h, c = col("steady_local_mean") / 2**20, col("steady_remote_mean") / 2**20
                cs = col("cold_request_share")
                lines.append(f"| {ns} | {fmt(h.mean(), h.std())} | {fmt(c.mean(), c.std())} | "
                             f"{fmt(cs.mean(), cs.std(), 3)} | {fmt(col('p95_ms_hot_requests').mean(), col('p95_ms_hot_requests').std(), 1)} | "
                             f"{fmt(col('p95_ms_cold_requests').mean(), col('p95_ms_cold_requests').std(), 1)} | "
                             f"{fmt(col('tier_changes').mean(), col('tier_changes').std(), 1)} |")
            lines.append("")
        sub = df[(df.workload == wl) & df.ns.isin(["b3", "pa", "p", "t"])]
        if "detected" in sub.columns and sub["detected"].notna().any() or ("false_alarms" in sub.columns and sub.false_alarms.notna().any()):
            lines += ["| config | detected within 3 rounds | delay to first alarm after change (slots) | first signal | false alarms (before change) | recovery (rounds) | misses before / after change | success after change |",
                      "|---|---|---|---|---|---|---|---|"]
            for ns in ["b3", "pa", "p", "t"]:
                r = sub[sub.ns == ns]
                if r.empty:
                    continue
                det = r["detected"] if "detected" in r else pd.Series(dtype=object)
                dets = "–" if det.isna().all() else f"{int(det.fillna(False).sum())}/{len(r)}"
                dl = r["delay_slots"] if "delay_slots" in r else pd.Series(dtype=float)
                sig = ", ".join(sorted(set(r["first_signal"].dropna()))) if "first_signal" in r else ""
                fa = r["false_alarms"] if "false_alarms" in r else pd.Series(dtype=float)
                rec = r["recovery_rounds"] if "recovery_rounds" in r else pd.Series(dtype=float)
                pre = r["misses_pre_cp"] if "misses_pre_cp" in r else pd.Series(dtype=float)
                post = r["misses_post_cp"] if "misses_post_cp" in r else pd.Series(dtype=float)
                sp = r["success_post_cp"] if "success_post_cp" in r else pd.Series(dtype=float)
                lines.append(f"| {ns} | {dets if ns != 'b3' else 'n/a (no detector)'} | {fmt(dl.mean(), dl.std(), 1)} | {sig or '–'} | "
                             f"{fmt(fa.mean(), fa.std(), 1) if ns != 'b3' else 'n/a'} | {fmt(rec.mean(), rec.std(), 1)} | "
                             f"{fmt(pre.mean(), pre.std(), 0)} / {fmt(post.mean(), post.std(), 0)} | {fmt(sp.mean(), sp.std(), 4)} |")
            lines.append("")
    md = "\n".join(lines)
    open(os.path.join(out, "tables.md"), "w").write(md + "\n")
    return md


def style(ax):
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    for s in ("left", "bottom"):
        ax.spines[s].set_color(GRID)
    ax.tick_params(colors=TEXT2, labelsize=8)
    ax.grid(axis="y", color=GRID, lw=0.6)
    ax.set_axisbelow(True)


def plot_storage(run: dict, out: str):
    st = run["storage"]
    fig, ax = plt.subplots(figsize=(8, 3.6))
    ends = []
    for ns in ["b2", "b3", "p", "t"]:
        s = st[st.ns == ns]
        if s.empty:
            continue
        x = (s.t_ns - st.t_ns.min()) / 1e9 / (run["S"] * run["K"])
        y = (s.local_bytes / 2**20).clip(lower=0.01)  # log axis: empty topics shown at the floor
        ax.plot(x, y, lw=2, color=COLORS[ns], label=ns)
        ends.append((ns, x.iloc[-1], y.iloc[-1]))
    for cp in run["change_points"]:
        ax.axvline(cp["Round"] - 1, color=TEXT2, ls=":", lw=1)
        ax.text(cp["Round"] - 1, ax.get_ylim()[1] * 0.95, f" change ({cp['Group']})", color=TEXT2, fontsize=8, va="top")
    style(ax)
    ax.set_xlabel("rounds since start", color=TEXT2, fontsize=9)
    ax.set_ylabel("hot (local) storage, MiB", color=TEXT2, fontsize=9)
    ax.set_yscale("log")
    ax.set_ylim(bottom=0.01)
    ax.legend(frameon=False, fontsize=8, labelcolor=TEXT, ncol=4, loc="upper left")
    ax.set_title(f"{run['workload']} (seed {run['seed']}): hot storage over time", color=TEXT, fontsize=10, loc="left")
    fig.tight_layout()
    fig.savefig(os.path.join(out, f"storage_{run['workload']}.png"), dpi=200)
    plt.close(fig)


def plot_tradeoff(df: pd.DataFrame, out: str):
    """Storage reduction vs retrieval success, one small panel per workload."""
    wls = sorted(df.workload.unique())
    cols = min(4, len(wls))
    rows = int(np.ceil(len(wls) / cols))
    fig, axes = plt.subplots(rows, cols, figsize=(3.2 * cols, 2.9 * rows), squeeze=False)
    for ax, wl in zip(axes.flat, wls):
        m = df[df.workload == wl].groupby("ns")[["hot_reduction_vs_b2", "retrieval_success"]].mean()
        for ns in ["b1-1", "b2", "b3", "p", "t"]:
            if ns not in m.index:
                continue
            x, y = m.loc[ns, "hot_reduction_vs_b2"], m.loc[ns, "retrieval_success"]
            ax.scatter([x], [y], s=40, color=COLORS[ns], edgecolor="white", linewidth=1.5, zorder=3)
            off = {"p": (4, -11), "b2": (-4, 5)}.get(ns, (4, 4))
            ax.annotate(ns, (x, y), xytext=off, textcoords="offset points", fontsize=8, color=TEXT,
                        ha="right" if ns == "b2" else "left")
        style(ax)
        ax.set_xscale("log")
        ax.set_title(wl, color=TEXT, fontsize=9, loc="left")
        ax.set_xlabel("hot storage reduction vs B2 (×, log)", color=TEXT2, fontsize=8)
        ax.set_ylabel("retrieval success", color=TEXT2, fontsize=8)
    for ax in list(axes.flat)[len(wls):]:
        ax.axis("off")
    fig.tight_layout()
    fig.savefig(os.path.join(out, "tradeoff.png"), dpi=200)
    plt.close(fig)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--runs", default="experiments/runs/bench")
    ap.add_argument("--out", default="experiments/results/bench")
    ap.add_argument("--steady-from", type=int, default=12,
                    help="first round of the steady-state storage window (after the first model can exist)")
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    rows, incomplete, runs = [], [], []
    for d in sorted(glob.glob(os.path.join(a.runs, "r*"))):
        run = load_run(d)
        if run is None:
            incomplete.append(os.path.basename(d))
            continue
        runs.append(run)
        rows += per_run_rows(run, a.steady_from)
    if not rows:
        raise SystemExit("no finished runs found")
    df = pd.DataFrame(rows)
    df.to_csv(os.path.join(a.out, "per_run.csv"), index=False)
    md = tables(df, a.out)
    seen = set()
    for run in runs:  # one storage plot per workload (lowest seed)
        if run["workload"] in seen:
            continue
        seen.add(run["workload"])
        plot_storage(run, a.out)
    plot_tradeoff(df, a.out)
    json.dump({"runs": [os.path.basename(r["dir"]) for r in runs], "incomplete": incomplete,
               "steady_from_round": a.steady_from}, open(os.path.join(a.out, "runs.json"), "w"), indent=2)
    print(md)
    if incomplete:
        print("incomplete runs skipped:", incomplete)


if __name__ == "__main__":
    main()
