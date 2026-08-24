from nexum.stats import zscore_update

ALPHA = 0.1


def run_series(values, alpha=ALPHA):
    mean, var, n = 0.0, 0.0, 0
    zs = []
    for x in values:
        z, mean, var, n = zscore_update(mean, var, n, x, alpha)
        zs.append(z)
    return zs, mean, var, n


def test_spike_after_steady_baseline_scores_high():
    zs, *_ = run_series([10.0] * 30 + [100.0])
    assert zs[-1] > 5.0


def test_steady_stream_stays_low_after_warmup():
    zs, *_ = run_series([10.0, 12.0, 8.0, 11.0, 9.0] * 10)
    assert all(abs(z) < 2.0 for z in zs[10:])


def test_first_observation_is_not_a_burst():
    z, mean, _var, n = zscore_update(0.0, 0.0, 0, 500.0, ALPHA)
    assert z == 0.0
    assert mean == 500.0
    assert n == 1


def test_constant_baseline_does_not_divide_by_zero():
    zs, *_ = run_series([10.0] * 50)
    assert all(abs(z) < 1.0 for z in zs)


def test_baseline_adapts_to_new_normal():
    # after a sustained shift, the same value stops looking like a burst
    zs, *_ = run_series([10.0] * 30 + [100.0] * 60)
    assert abs(zs[-1]) < 2.0
