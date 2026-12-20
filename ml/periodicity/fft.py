"""Periodicity detection with FFT and peak detection.

The detector only sees observed data (request timestamps or retention series);
it never reads workload configuration.

Method (docs/methodology.md section 5):
1. Reject series that are too short or nearly empty.
2. Remove the mean, apply a Hann window, rfft, power spectrum.
3. Keep periods that fit at least twice in the window; find spectral peaks
   with scipy.signal.find_peaks (prominence relative to the max).
4. Candidate periods = spectral peaks with power >= rel_power * max power.
   Pulse trains put most power on harmonics, so the strongest bin is often a
   divisor of the true period. Each candidate is checked with the
   autocorrelation at its lag, and the shortest candidate whose ACF is within
   acf_tol of the best candidate's ACF is chosen ("FFT proposes, ACF
   verifies", as in AUTOPERIOD, Vlachos et al., SDM 2005).
5. Refine with parabolic interpolation; significance of the strongest spectral
   peak from a seeded shuffle test.
6. Time-domain peak detection: median spacing between peaks of the series.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass

import numpy as np
from scipy.signal import find_peaks


@dataclass
class PeriodResult:
    periodic: bool
    reason: str
    period_fft_s: float | None = None
    period_peaks_s: float | None = None
    power_ratio: float | None = None
    p_value: float | None = None
    n: int = 0

    def to_dict(self):
        return asdict(self)


def _spectrum(x: np.ndarray, dt: float):
    n = len(x)
    y = (x - x.mean()) * np.hanning(n)
    power = np.abs(np.fft.rfft(y)) ** 2
    freqs = np.fft.rfftfreq(n, dt)
    return freqs, power


def _valid(freqs: np.ndarray, window_s: float, min_cycles: float):
    return (freqs > 0) & (freqs >= min_cycles / window_s)


def acf(x: np.ndarray, lag: int) -> float:
    x = np.asarray(x, dtype=float) - np.mean(x)
    den = float(np.dot(x, x))
    if lag <= 0 or lag >= len(x) or den == 0:
        return 0.0
    return float(np.dot(x[:-lag], x[lag:]) / den)


def detect_period(x, dt: float, *, min_cycles: float = 2.0, prominence: float = 0.01,
                  rel_power: float = 0.01, acf_tol: float = 0.8, n_shuffles: int = 200, alpha: float = 0.01,
                  seed: int = 0) -> PeriodResult:
    x = np.asarray(x, dtype=float)
    n = len(x)
    if n < 16:
        return PeriodResult(False, "insufficient_data", n=n)
    if np.count_nonzero(x - np.median(x)) < 3:
        # A constant non-zero rate means "active in every bin": periodic at
        # the bin width, which FFT cannot express (no oscillation).
        if np.median(x) > 0:
            return PeriodResult(True, "constant_every_bin", period_fft_s=None, period_peaks_s=dt, n=n)
        return PeriodResult(False, "flat_or_sparse", n=n)
    window_s = n * dt
    freqs, power = _spectrum(x, dt)
    valid = _valid(freqs, window_s, min_cycles)
    if valid.sum() < 3:
        return PeriodResult(False, "insufficient_data", n=n)
    pv = power[valid]
    fv = freqs[valid]
    peaks, _ = find_peaks(np.concatenate([[0.0], pv, [0.0]]), prominence=prominence * pv.max())
    peaks = peaks - 1
    peaks = peaks[(peaks >= 0) & (peaks < len(pv))]
    if len(peaks) == 0:
        peaks = np.array([int(np.argmax(pv))])
    strong = peaks[pv[peaks] >= rel_power * pv[peaks].max()]
    lags = np.maximum(1, np.round(1.0 / fv[strong] / dt).astype(int))
    acfs = np.array([acf(x, int(l)) for l in lags])
    best = acfs.max()
    ok = strong[acfs >= acf_tol * best] if best > 0 else strong[[int(np.argmax(pv[strong]))]]
    k = int(ok[np.argmax(fv[ok])])  # shortest verified period

    # Parabolic interpolation on neighbouring bins (in the valid sub-array).
    f_star = fv[k]
    if 0 < k < len(pv) - 1:
        a, b, c = pv[k - 1], pv[k], pv[k + 1]
        denom = a - 2 * b + c
        if denom != 0:
            delta = 0.5 * (a - c) / denom
            df = fv[1] - fv[0]
            f_star = fv[k] + float(np.clip(delta, -0.5, 0.5)) * df
    peak_power = pv[k]
    power_ratio = float(peak_power / pv.sum())

    # Significance of periodic structure: the strongest spectral peak against
    # the strongest peak of shuffled copies (shuffling destroys periodicity).
    stat = pv.max()
    rng = np.random.default_rng(seed)
    exceed = 0
    for _ in range(n_shuffles):
        _, ps = _spectrum(rng.permutation(x), dt)
        if ps[valid].max() >= stat:
            exceed += 1
    p_value = (exceed + 1) / (n_shuffles + 1)

    period_peaks = time_domain_period(x, dt)
    periodic = p_value < alpha
    return PeriodResult(periodic, "ok" if periodic else "not_significant",
                        period_fft_s=float(1.0 / f_star), period_peaks_s=period_peaks,
                        power_ratio=power_ratio, p_value=float(p_value), n=n)


def time_domain_period(x, dt: float) -> float | None:
    """Median spacing between local maxima above the series mean."""
    x = np.asarray(x, dtype=float)
    if len(x) < 4 or np.ptp(x) == 0:
        return None
    pk, _ = find_peaks(np.concatenate([[x.min() - 1], x, [x.min() - 1]]),
                       height=x.mean() + 0.5 * x.std(), plateau_size=1)
    pk = pk - 1
    if len(pk) < 3:
        return None
    return float(np.median(np.diff(pk)) * dt)


def request_series(issued_at_ns, t0_ns: int, t1_ns: int, bin_s: float) -> np.ndarray:
    """Counts of revisit requests per time bin over [t0, t1)."""
    nb = int(np.ceil((t1_ns - t0_ns) / 1e9 / bin_s))
    idx = np.floor((np.asarray(issued_at_ns, dtype=np.int64) - t0_ns) / 1e9 / bin_s).astype(int)
    idx = idx[(idx >= 0) & (idx < nb)]
    return np.bincount(idx, minlength=nb).astype(float)


def retention_series(labels, slots_per_round: int) -> np.ndarray:
    """Paper Fig. 3 signal: mean retention per production slot, in global slot order."""
    g = (labels["round"] - 1) * slots_per_round + (labels["slot"] - 1)
    s = labels.assign(g=g).groupby("g")["label_s"].mean()
    full = np.zeros(int(s.index.max()) + 1)
    full[s.index.to_numpy()] = s.to_numpy()
    return full
