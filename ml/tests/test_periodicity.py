import numpy as np

from ml.periodicity.fft import detect_period, request_series, time_domain_period


def pulse_train(period_bins, n, offsets=(0,)):
    x = np.zeros(n)
    for o in offsets:
        x[o::period_bins] = 1
    return x


def test_pulse_train_fundamental():
    # one request per 25 s round, 1 s bins, 400 s observed
    r = detect_period(pulse_train(25, 400, offsets=(10,)), 1.0)
    assert r.periodic and abs(r.period_fft_s - 25) < 1.5


def test_full_pattern_has_round_period_not_slot_period():
    # requests in slots 2..5 of a 5-slot round (5 s slots), none in slot 1
    x = pulse_train(25, 500, offsets=(5, 10, 15, 20))
    r = detect_period(x, 1.0)
    assert r.periodic and abs(r.period_fft_s - 25) < 1.5


def test_every_slot_pattern():
    r = detect_period(pulse_train(5, 400, offsets=(1,)), 1.0)
    assert r.periodic and abs(r.period_fft_s - 5) < 0.5


def test_sinusoid():
    t = np.arange(600)
    r = detect_period(np.sin(2 * np.pi * t / 60) + 1, 1.0)
    assert r.periodic and abs(r.period_fft_s - 60) < 2


def test_white_noise_rejected():
    rng = np.random.default_rng(1)
    r = detect_period(rng.poisson(0.3, 400).astype(float), 1.0, seed=3)
    assert not r.periodic


def test_short_and_flat_series():
    assert detect_period(np.ones(10), 1.0).reason == "insufficient_data"
    assert detect_period(np.zeros(100), 1.0).reason == "flat_or_sparse"
    r = detect_period(np.full(100, 3.0), 5.0)
    assert r.periodic and r.reason == "constant_every_bin" and r.period_peaks_s == 5.0


def test_time_domain_period():
    assert abs(time_domain_period(pulse_train(10, 200, (3,)), 2.0) - 20.0) < 1e-9
    assert time_domain_period(np.zeros(50), 1.0) is None


def test_request_series_binning():
    t0 = 1_000_000_000_000
    x = request_series([t0, t0 + 500_000_000, t0 + 2_100_000_000, t0 - 1], t0, t0 + 3_000_000_000, 1.0)
    assert list(x) == [2, 0, 1]
