"""The blockwise EPS AVHRR reader gives the same bits as satpy's whole-orbit one.

A synthetic EPS product is written in the record layout satpy's own reader tests use, with
a plausible swath (dateline crossing, polar latitudes) so the splines see realistic input,
and read once through satpy as shipped and once through :func:`use_blockwise_reader`.
"""

from __future__ import annotations

import pathlib

import numpy as np
import pandas as pd
import pytest
import xarray as xr

pytest.importorskip("satpy")
pytest.importorskip("geotiepoints")

from satpy._config import get_config_path  # noqa: E402
from satpy.readers import eps_l1b  # noqa: E402

from planetary_datasets.providers.polar import MetopAvhrrProvider, metop_avhrr  # noqa: E402

GRH = np.dtype(
    [
        ("record_class", "|i1"),
        ("INSTRUMENT_GROUP", "|i1"),
        ("RECORD_SUBCLASS", "|i1"),
        ("RECORD_SUBCLASS_VERSION", "|i1"),
        ("RECORD_SIZE", ">u4"),
        ("RECORD_START_TIME", "S6"),
        ("RECORD_STOP_TIME", "S6"),
    ]
)

STRUCTURE = [
    ("mphr", 0),
    ("sphr", 0),
    ("geadr", 1),
    ("giadr", 1),
    ("giadr", 2),
    ("veadr", 1),
]

#: Column of each 20 km tie point, as ``geotiepoints.metop20kmto1km`` places them.
TIE_COLS = np.array([0] + list(range(4, 2048, 20)) + [2047])


def _record(form, key, count: int) -> np.ndarray:
    the_dtype = form.dtype(key)
    rec = np.zeros(count, np.dtype(GRH.descr + the_dtype.descr))
    rec["record_class"] = eps_l1b.record_class.index(key[0])
    rec["RECORD_SUBCLASS"] = key[1]
    rec["RECORD_SIZE"] = the_dtype.itemsize + GRH.itemsize
    return rec


def _header(name: str, value) -> bytes:
    return f"{name:<30}= {value}\n".encode("ascii")


def write_orbit(
    directory: pathlib.Path,
    lines: int,
    start: str = "2024-04-10T16:03:03",
    minutes: float = 101,
    seed: int = 0,
) -> str:
    """Write a synthetic AVHRR EPS orbit of ``lines`` scan lines and return its path."""
    form = eps_l1b.XMLFormat(get_config_path("eps_avhrrl1b_6.5.xml"))
    rng = np.random.default_rng(seed)
    sections = {key: _record(form, key, 1) for key in STRUCTURE if key in form.scales}
    sections[("mphr", 0)]["TOTAL_MDR"] = _header("TOTAL_MDR", lines)
    sections[("mphr", 0)]["SPACECRAFT_ID"] = _header("SPACECRAFT_ID", "M01")
    sections[("mphr", 0)]["INSTRUMENT_ID"] = _header("INSTRUMENT_ID", "AVHR")
    sections[("sphr", 0)]["EARTH_VIEWS_PER_SCANLINE"] = _header("EARTH_VIEWS_PER_SCANLINE", 2048)
    sections[("sphr", 0)]["NAV_SAMPLE_RATE"] = _header("NAV_SAMPLE_RATE", 20)
    giadr = sections[("giadr", 1)]
    for channel, irradiance in (("CH1", 1390), ("CH2", 2330), ("CH3A", 340)):
        giadr[f"{channel}_SOLAR_FILTERED_IRRADIANCE"] = irradiance
    for channel, (wavenumber, c1, c2) in {
        "CH3B": (268_000, 192_000, 998_000),
        "CH4": (928_000, 47_000, 999_000),
        "CH5": (839_000, 30_000, 999_700),
    }.items():
        giadr[f"{channel}_CENTRAL_WAVENUMBER"] = wavenumber
        giadr[f"{channel}_CONSTANT1"] = c1
        giadr[f"{channel}_CONSTANT2_SLOPE"] = c2

    mdr = _record(form, ("mdr", 2), lines)
    # A near-polar ascending pass: along-track latitude from -85 to 85 degrees, a swath
    # +-55 degrees of longitude wide at high latitudes, centred near the dateline.
    along = np.linspace(-85, 85, lines)[:, None]
    across = (TIE_COLS[None, :] - 1023.5) / 1023.5
    lat = along + 3 * across**2 + rng.normal(0, 1e-3, (lines, TIE_COLS.size))
    widen = np.maximum(np.cos(np.deg2rad(lat)), 0.35)
    lon = 170 + 0.005 * np.arange(lines)[:, None] + across * 20 / widen
    lon = (lon + 180) % 360 - 180
    location = np.round(np.stack([lat, lon], axis=-1) * 1e4).astype(">i4")
    mdr["EARTH_LOCATION_FIRST"] = location[:, 0]
    mdr["EARTH_LOCATIONS"] = location[:, 1:-1]
    mdr["EARTH_LOCATION_LAST"] = location[:, -1]
    grid = np.zeros_like(lat)
    angles = np.stack(
        [
            grid + np.clip(30 + np.abs(along) + 10 * across, 0, 179.9),
            grid + np.abs(across) * 68,
            grid + ((along * 2 + 40 * across + 180) % 360) - 180,
            grid + np.where(across < 0, -100.0, 80.0),
        ],
        axis=-1,
    )
    angles = np.round(angles * 100).astype(">i2")
    mdr["ANGULAR_RELATIONS_FIRST"] = angles[:, 0]
    mdr["ANGULAR_RELATIONS"] = angles[:, 1:-1]
    mdr["ANGULAR_RELATIONS_LAST"] = angles[:, -1]
    radiances = rng.integers(1, 12000, (lines, 5, 2048), dtype=np.int16)
    mdr["SCENE_RADIANCES"] = radiances
    mdr["FRAME_INDICATOR"] = np.where(np.arange(lines) % 700 < 350, 2**16, 0)
    mdr["CLOUD_INFORMATION"] = rng.integers(0, 2**16, (lines, 2048), dtype=np.uint16)

    begin = pd.Timestamp(start)
    end = begin + pd.Timedelta(minutes=minutes)
    stamp = "%Y%m%d%H%M%S"
    name = (
        f"AVHR_xxx_1B_M01_{begin.strftime(stamp)}Z_{end.strftime(stamp)}Z_N_O_"
        f"{end.strftime(stamp)}Z.nat"
    )
    path = directory / name
    with open(path, "wb") as fh:
        for rec in sections.values():
            rec.tofile(fh)
        mdr.tofile(fh)
    return str(path)


def shipped_reader(mp: pytest.MonkeyPatch) -> None:
    """Undo :func:`use_blockwise_reader` within ``mp`` and give the shipped reader back."""
    metop_avhrr.use_blockwise_reader()
    for method, shipped in metop_avhrr._SATPY.items():
        mp.setattr(eps_l1b.EPSAVHRRFile, method, shipped)
    mp.setattr(metop_avhrr, "use_blockwise_reader", lambda: None)


def assert_bit_identical(ours: xr.Dataset, theirs: xr.Dataset) -> None:
    """Same variables in the same order, with the same attributes, dtypes and bits."""
    assert list(ours.variables) == list(theirs.variables)
    assert ours.attrs == theirs.attrs
    for name in theirs.variables:
        a, b = ours[name], theirs[name]
        assert a.dims == b.dims and a.dtype == b.dtype, name
        assert a.attrs == b.attrs, name
        a, b = a.values, b.values
        if a.dtype.kind == "f":
            view = np.dtype(f"u{a.dtype.itemsize}")
            np.testing.assert_array_equal(a.view(view), b.view(view), err_msg=str(name))
        else:
            np.testing.assert_array_equal(a, b, err_msg=str(name))


class FakeHandler:
    """The parts of ``EPSAVHRRFile`` that ``_interpolate`` reads."""

    def __init__(self, lines: int, rate: int = 20, pixels: int = 2048):  # noqa: D107
        self.scanlines, self.pixels, self.rate = lines, pixels, rate

    def __getitem__(self, key):
        assert key == "NAV_SAMPLE_RATE"
        return self.rate


@pytest.mark.parametrize("lines", [1, 2047, 2049, 5000])
def test_blockwise_interpolation_is_bit_identical(lines):
    """Same bits, dask names and chunks as satpy, with one task per block of lines."""
    metop_avhrr.use_blockwise_reader()
    rng = np.random.default_rng(lines)
    lats = np.linspace(-89.9, 89.9, lines)[:, None] + rng.normal(0, 0.5, (lines, TIE_COLS.size))
    lons = rng.uniform(-180, 180, (lines, 1)) + np.linspace(-30, 30, TIE_COLS.size)[None, :]
    lons = (lons + 180) % 360 - 180
    handler = FakeHandler(lines)
    for pair in (
        (lons, lats),
        (rng.uniform(-180, 180, lats.shape), rng.uniform(-90, 90, lats.shape)),
    ):
        shipped = metop_avhrr._SATPY["_interpolate"](handler, *pair)
        got = metop_avhrr.blockwise_interpolate(handler, *pair)
        assert [g.name for g in got] == [e.name for e in shipped]
        assert [g.chunks for g in got] == [e.chunks for e in shipped]
        graph = dict(got[0].__dask_graph__())
        blocks = [
            k for k in graph if "_interpolate_rows" in str(k[0] if isinstance(k, tuple) else k)
        ]
        assert len(blocks) == -(-lines // metop_avhrr.INTERP_ROWS)
        assert not any("_interpolate_20km_to_1km" in str(k) for k in graph)
        expected = [x.compute() for x in shipped]
        for g, e in zip(got, expected):
            assert g.dtype == e.dtype and g.shape == e.shape == (lines, 2048)
            np.testing.assert_array_equal(g.compute().view("u8"), e.view("u8"))


def test_other_sample_rates_still_raise():
    """Products satpy cannot expand still raise satpy's error."""
    metop_avhrr.use_blockwise_reader()
    with pytest.raises(NotImplementedError):
        metop_avhrr.blockwise_interpolate(
            FakeHandler(10, rate=40), np.zeros((10, 52)), np.zeros((10, 52))
        )


@pytest.fixture
def orbit_file(tmp_path_factory):  # noqa: D103
    return write_orbit(tmp_path_factory.mktemp("orbit"), lines=2500)


@pytest.fixture
def shipped_granule(orbit_file, local_config):  # noqa: D103
    with pytest.MonkeyPatch.context() as mp:
        shipped_reader(mp)
        return MetopAvhrrProvider(config=local_config).process_granule(orbit_file)


def test_process_granule_is_bit_identical(orbit_file, shipped_granule, local_config, monkeypatch):
    """A whole orbit through satpy: several interpolation blocks, ending on a partial one."""
    monkeypatch.setattr(metop_avhrr, "INTERP_ROWS", 1000)
    ours = MetopAvhrrProvider(config=local_config).process_granule(orbit_file)
    assert ours.sizes["y"] == 2500
    assert np.isfinite(ours["latitude"]).all() and np.isfinite(ours["4"]).any()
    assert_bit_identical(ours, shipped_granule)


def test_padded_spill_matches_the_padded_orbit(shipped_granule, local_config, tmp_path):
    """Padding one array at a time while spilling gives what ``align`` then spill gave."""
    provider = MetopAvhrrProvider(config=local_config)
    provider.swath_shape = {"y": 2600, "x": 2048}
    expected = provider.align(shipped_granule)
    spilled = metop_avhrr.spill_swath(
        shipped_granule, tmp_path / "s.zarr", pad_to=provider.swath_shape
    )
    assert spilled["4"].chunks is not None and spilled.sizes["y"] == 2600
    assert_bit_identical(spilled, expected)
    assert spilled.encoding == expected.encoding
    for name in expected.variables:
        ours, theirs = (
            {k: v for k, v in d[name].encoding.items() if k != "preferred_chunks"}
            for d in (spilled, expected)
        )
        assert ours == theirs, name


def test_orbits_far_outside_the_window_are_not_read(tmp_path, local_config, monkeypatch):
    """Orbits centred well outside the window are skipped by name, before satpy reads them."""
    provider = MetopAvhrrProvider(config=local_config)
    it = pd.Timestamp("2024-04-10T16:00")
    names = {
        "inside": "AVHR_xxx_1B_M01_20240410160303Z_20240410174503Z_N_O_20240410174503Z.nat",
        "straddles": "AVHR_xxx_1B_M03_20240410191500Z_20240410205500Z_N_O_20240410205500Z.nat",
        "before": "AVHR_xxx_1B_M01_20240410140303Z_20240410154503Z_N_O_20240410154503Z.nat",
        "unparsed": "something_else.nat",
    }
    read = []
    monkeypatch.setattr(provider, "iter_natives", lambda files, temp_dir=None: iter(names.values()))

    def fail(name):
        read.append(name)
        raise RuntimeError("not a real orbit")

    monkeypatch.setattr(provider, "process_granule", fail)
    provider.process([], it, temp_dir=tmp_path)
    # "straddles" is centred at 20:05, inside the margin: restrict_to_window decides on it.
    assert read == [names["inside"], names["straddles"], names["unparsed"]]
    assert metop_avhrr.native_mid_time(names["inside"]) == pd.Timestamp("2024-04-10T16:54:03")


def test_partition_is_bit_identical_to_the_shipped_path(tmp_path, local_config):
    """Two orbits of different lengths, read, padded, spilled and concatenated."""
    it = pd.Timestamp("2024-04-10T16:00")
    files = [
        write_orbit(tmp_path, lines=700, start="2024-04-10T16:03:03", seed=1),
        write_orbit(tmp_path, lines=650, start="2024-04-10T17:45:10", seed=2),
    ]
    provider = MetopAvhrrProvider(config=local_config)
    provider.swath_shape = {"y": 760, "x": 2048}
    provider.iter_natives = lambda archives, temp_dir=None: iter(archives)

    with pytest.MonkeyPatch.context() as mp:
        shipped_reader(mp)
        aligned = [provider.align(provider.process_granule(f)) for f in files]
    expected = provider.restrict_to_window(provider.concat_granules(aligned), it)
    expected = expected.chunk({"time": 1, "y": -1, "x": -1})

    ours = provider.process(files, it, temp_dir=tmp_path / "work")
    assert ours.sizes == expected.sizes and ours.sizes["time"] == 2
    assert_bit_identical(ours, expected)
