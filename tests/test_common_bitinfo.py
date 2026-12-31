import numpy as np

from planetary_datasets.common.bitinfo import (
    bitinformation,
    drop_artificial_tail,
    free_entropy,
    keepbits,
    keepbits_from_information,
    signed_exponent,
)


def _smooth(points: int) -> np.ndarray:
    x = np.linspace(0, 20, points)
    y = np.linspace(0, 3, 100)[:, None]
    return (np.sin(x) * np.cos(y) + 2).astype(np.float32)


def test_free_entropy_falls_with_more_pairs():
    assert free_entropy(100) > free_entropy(10_000) > free_entropy(1_000_000) > 0


def test_signed_exponent_keeps_sign_and_mantissa():
    values = np.array([0.75, 1.5, -3.0, 6.0e-6], dtype=np.float32)
    raw = values.view(np.uint32)
    signed = signed_exponent(values)
    assert np.array_equal(signed & np.uint32(0x807FFFFF), raw & np.uint32(0x807FFFFF))
    # 0.75 = 1.5 * 2**-1: exponent magnitude 1, exponent sign set.
    assert signed[0] >> 23 & 0xFF == 0b1000_0001
    # 1.5 = 1.5 * 2**0: exponent zero.
    assert signed[1] >> 23 & 0xFF == 0


def test_keepbits_from_information_counts_mantissa_bits():
    info = np.zeros(32)
    info[1:9] = 1.0  # exponent
    info[9:14] = 1.0  # five mantissa bits
    assert keepbits_from_information(info, level=0.99) == 5
    assert keepbits_from_information(np.zeros(32)) == 0


def test_finer_sampling_holds_more_bits():
    coarse, fine = keepbits(_smooth(200)), keepbits(_smooth(20_000))
    assert fine > coarse


def test_noise_carries_no_mantissa_information():
    rng = np.random.default_rng(0)
    smooth = _smooth(20_000)
    noisy = smooth + rng.normal(0, 1e-2, smooth.shape).astype(np.float32)
    # Noise of 1e-2 on values near 2 leaves about seven meaningful mantissa bits.
    assert keepbits(noisy) <= 7 < keepbits(smooth)
    info = bitinformation(noisy)
    assert info[9 + 10 : 9 + 14].sum() == 0.0


def test_floor_and_non_finite_values():
    field = _smooth(200)
    field[:, ::7] = np.nan
    assert keepbits(field, floor=7) >= 7
    assert keepbits(np.full((4, 4), np.nan, dtype=np.float32), floor=7) == 7


def test_correlated_trailing_bits_are_not_information():
    # GRIB-packed fields carry trailing bits that agree between neighbours without saying
    # anything about the field; here the last five bits follow a slowly varying pattern.
    rng = np.random.default_rng(1)
    smooth = _smooth(2_000) + rng.normal(0, 1e-3, (100, 2_000)).astype(np.float32)
    pattern = (np.arange(2_000) // 40 % 32).astype(np.uint32)
    bits = (smooth.view(np.uint32) & np.uint32(0xFFFFFFE0)) | pattern
    tailed = bits.view(np.float32)
    assert keepbits(tailed, tail_tolerance=0) == 23
    assert keepbits(tailed) == keepbits(smooth) < 12


def test_drop_artificial_tail_cuts_at_the_gap():
    info = np.zeros(32)
    info[9:14] = [0.9, 0.5, 0.2, 1e-4, 0.0]
    info[28:32] = 0.5
    cut = drop_artificial_tail(info, tail_tolerance=1e-3)
    assert cut[9:12].tolist() == [0.9, 0.5, 0.2]
    assert cut[12:].sum() == 0.0


def test_uniform_areas_do_not_count_as_information():
    field = _smooth(2_000)
    floored = field.copy()
    floored[:, :1_400] = np.float32(1e-25)
    assert keepbits(floored, skip_equal=False) == 23
    assert keepbits(floored) <= keepbits(field) + 1
