"""Generate seeded streams and river's ADWIN detection points, used by the Go
ADWIN tests as an independent reference (internal/drift/testdata)."""
import json
import sys

import numpy as np
from river import drift


def stream(kind, seed):
    rng = np.random.default_rng(seed)
    if kind == "stable":
        return rng.binomial(1, 0.2, 2000).astype(float).tolist()
    if kind == "sudden":
        return np.concatenate([rng.binomial(1, 0.2, 1000), rng.binomial(1, 0.6, 1000)]).astype(float).tolist()
    if kind == "gradual":
        p = np.concatenate([np.full(800, 0.2), np.linspace(0.2, 0.7, 400), np.full(800, 0.7)])
        return rng.binomial(1, p).astype(float).tolist()
    if kind == "gaussian_shift":
        return np.clip(np.concatenate([rng.normal(0.3, 0.05, 1000), rng.normal(0.4, 0.05, 1000)]), 0, 1).tolist()
    raise ValueError(kind)


def river_points(xs, delta):
    d = drift.ADWIN(delta=delta, clock=1, min_window_length=5, grace_period=10)
    pts = []
    for i, x in enumerate(xs):
        d.update(x)
        if d.drift_detected:
            pts.append(i)
    return pts


out = []
for kind in ("stable", "sudden", "gradual", "gaussian_shift"):
    for seed in (1, 2, 3):
        xs = stream(kind, seed)
        out.append({"kind": kind, "seed": seed, "delta": 0.002, "values": xs, "river": river_points(xs, 0.002)})
json.dump(out, open(sys.argv[1], "w"))
print({(o["kind"], o["seed"]): o["river"][:5] for o in out})
