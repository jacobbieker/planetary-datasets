"""GOES point products (winds, lightning) materialised into one store per satellite."""

from __future__ import annotations

import datetime as dt
import os
import pathlib

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets import memory
from planetary_datasets.providers import goes_l2_points as gp

DAY = dt.date(2026, 10, 27)
NOW = dt.datetime(2026, 11, 2)


def _folder(root, prefix, when):
    folder = root / prefix / f"{when:%Y}" / f"{when.timetuple().tm_yday:03d}" / f"{when:%H}"
    folder.mkdir(parents=True, exist_ok=True)
    return folder


def _stamp(when):
    return when.strftime("%Y%j%H%M%S") + "0"


def glm_file(root, when, events, groups, flashes, energy_scale=1.9024e-17):
    """A GLM LCFA file: three lists, times as offsets from the file's start."""
    start = pd.Timestamp(when)
    since = f"seconds since {start:%Y-%m-%d %H:%M:%S.000}"
    offset = {"scale_factor": np.float32(0.0003814756), "add_offset": np.float32(-5.0)}
    ds = xr.Dataset(
        {
            "event_energy": (
                ("number_of_events",),
                np.arange(events, dtype="int16"),
                {"scale_factor": np.float32(energy_scale), "add_offset": np.float32(2.85e-16)},
            ),
            "event_lat": (
                ("number_of_events",),
                np.full(events, 1000, "int16"),
                {"scale_factor": np.float32(0.00203128), "add_offset": np.float32(-66.56)},
            ),
            "event_time_offset": (
                ("number_of_events",),
                np.arange(events, dtype="int16") * 100,
                {**offset, "units": since},
            ),
            "event_parent_group_id": (("number_of_events",), np.zeros(events, "int32")),
            "group_lat": (("number_of_groups",), np.linspace(10, 20, groups).astype("float32")),
            "flash_area": (
                ("number_of_flashes",),
                np.ones(flashes, "int16"),
                {"scale_factor": np.float32(152601.86), "add_offset": np.float32(0.0)},
            ),
            "event_count": ((), np.int32(events)),
            "product_time": (
                (),
                np.float64((start - gp.J2000).total_seconds()),
                {"units": "seconds since 2000-01-01 12:00:00"},
            ),
        },
        attrs={"time_coverage_start": f"{start:%Y-%m-%dT%H:%M:%S.0Z}", "orbital_slot": "GOES-East"},
    )
    name = f"OR_GLM-L2-LCFA_G19_s{_stamp(when)}_e{_stamp(when)}_c{_stamp(when)}.nc"
    path = _folder(root, "GLM-L2-LCFA", when) / name
    encoding = {v: {"_FillValue": None} for v in ds.variables}
    ds.to_netcdf(path, engine="h5netcdf", encoding=encoding)
    return path


def dmw_file(root, when, n, band=14, sector="F", extra=False, stripped=False):
    """A derived-motion-wind file: one list of winds plus per-file statistics."""
    measures = ("nMeasures",)
    variables = {
        "wind_speed": (measures, np.linspace(1, 40, n).astype("float32"), {"units": "m s-1"}),
        "lat": (measures, np.linspace(-60, 60, n), {"units": "degrees_north"}),
        "lon": (measures, np.linspace(-120, -30, n), {"units": "degrees_east"}),
        "time": (
            measures,
            np.full(n, (pd.Timestamp(when) - gp.J2000).total_seconds()),
            {"units": "seconds since 2000-01-01 12:00:00"},
        ),
        "DQF": (measures, np.zeros(n, "int8")),
        "mean_wind_speed": ((), np.float32(12.5), {"units": "m s-1"}),
        "atmospheric_layer_pressure": (("atmospheric_layer",), np.array([300, 500, 700], "f4")),
    }
    if extra:
        variables["pressure"] = (measures, np.full(n, 500.0, "float32"), {"units": "hPa"})
    if stripped:
        variables = {k: v[:2] for k, v in variables.items()}
    ds = xr.Dataset(variables)
    prefix = "ABI-L2-DMWF" if sector == "F" else f"ABI-L2-DMW{sector[0]}"
    name = f"OR_ABI-L2-DMW{sector}-M6C{band:02d}_G19_s{_stamp(when)}_e{_stamp(when)}_c1.nc"
    path = _folder(root, prefix, when) / name
    ds.to_netcdf(path, engine="h5netcdf", encoding={v: {"_FillValue": None} for v in ds.variables})
    return path


@pytest.fixture
def archive(tmp_path):
    import obstore

    root = tmp_path / "noaa-goes19"
    root.mkdir()
    return root, obstore.store.LocalStore(str(root))


def store(config):
    return config.icechunk_repo(gp.store_prefix(19)).readonly_session("main").store


def test_groups_are_named_by_product_sector_and_band():
    assert gp.group_of("x/OR_GLM-L2-LCFA_G19_s20263001200000_e1_c1.nc") == "glm_lcfa"
    assert gp.group_of("x/OR_ABI-L2-DMWF-M6C14_G19_s2026300120020_e1_c1.nc") == "dmw_f_c14"
    assert gp.group_of("x/OR_ABI-L2-DMWVM1-M6C08_G19_s2026300120020_e1_c1.nc") == "dmwv_m1_c08"
    assert gp.group_of("x/OR_ABI-L2-ACMF-M6_G19_s2026300120020_e1_c1.nc") is None
    assert gp.partitions_of(DAY, "GLM") == [f"{DAY}T00", f"{DAY}T06", f"{DAY}T12", f"{DAY}T18"]
    assert gp.partition_of("x/OR_GLM-L2-LCFA_G19_s20263001400000_e1.nc", DAY, "GLM") == f"{DAY}T12"


def test_lightning_lists_append_with_their_files_and_times(archive, local_config):
    root, src = archive
    first = dt.datetime(2026, 10, 27, 12, 0, 0)
    second = first + dt.timedelta(seconds=20)
    glm_file(root, first, events=5, groups=3, flashes=2)
    glm_file(root, second, events=4, groups=2, flashes=0)
    written = gp.run_prefix(19, "GLM-L2-LCFA", local_config, now=NOW, store=src)
    assert written == 2
    assert gp.run_prefix(19, "GLM-L2-LCFA", local_config, now=NOW, store=src) == 0, "ledgered"

    tree = xr.open_datatree(store(local_config), engine="zarr", consolidated=False)
    assert "glm_lcfa" in tree.children and "layout" in tree.attrs
    ds = xr.open_zarr(store(local_config), group="glm_lcfa", consolidated=False)
    assert {d: ds.sizes[d] for d in ("event", "group", "flash", "file")} == {
        "event": 9,
        "group": 5,
        "flash": 2,
        "file": 2,
    }
    assert ds["event_file_index"].values.tolist() == [0] * 5 + [1] * 4
    assert ds["flash_file_index"].values.tolist() == [0, 0]
    # Packed values decode as the files do.
    np.testing.assert_allclose(ds["event_lat"].values, 1000 * 0.00203128 - 66.56, rtol=1e-6)
    raw = xr.open_zarr(
        store(local_config),
        group="glm_lcfa",
        consolidated=False,
        mask_and_scale=False,
        decode_times=False,
        decode_timedelta=False,
    )
    assert raw["event_energy"].dtype == np.int16
    assert raw["event_energy"].values.tolist() == [0, 1, 2, 3, 4, 0, 1, 2, 3]
    # Each event's time is its own file's start plus its offset.
    refs = pd.DatetimeIndex(ds["time_offset_reference"].values)
    assert list(refs) == [pd.Timestamp(first), pd.Timestamp(second)]
    assert raw["event_time_offset"].attrs["units"] == "s"
    offsets = raw["event_time_offset"].values * np.float32(0.0003814756) + np.float32(-5.0)
    when = refs[ds["event_file_index"].values] + pd.to_timedelta(offsets, unit="s")
    assert when[5] == pd.Timestamp(second) + pd.to_timedelta(np.float32(-5.0), unit="s")
    assert ds["file_name"].values[1].startswith("OR_GLM-L2-LCFA_G19_s2026300120020")


def test_winds_by_band_with_a_field_missing_from_some_files(archive, local_config):
    root, src = archive
    first = dt.datetime(2026, 10, 27, 12)
    dmw_file(root, first, n=3)
    dmw_file(root, first + dt.timedelta(minutes=10), n=2, extra=True)
    dmw_file(root, first, n=4, band=7)
    gp.run_prefix(19, "ABI-L2-DMWF", local_config, now=NOW, store=src)
    tree = xr.open_datatree(store(local_config), engine="zarr", consolidated=False)
    assert {"dmw_f_c14", "dmw_f_c07"} <= set(tree.children)
    ds = xr.open_zarr(store(local_config), group="dmw_f_c14", consolidated=False)
    assert ds.sizes["wind"] == 5 and ds.sizes["file"] == 2
    assert {"latitude", "longitude", "data_quality_flag"} <= set(ds.data_vars)
    assert ds["time"].dtype.kind == "M" and pd.Timestamp(ds["time"].values[0]) == first
    assert np.isnan(ds["pressure"].values[:3]).all() and (ds["pressure"].values[3:] == 500).all()
    assert ds["mean_wind_speed"].dims == ("file",)
    np.testing.assert_array_equal(ds["latitude"].values[:3], np.linspace(-60, 60, 3))


def test_a_changed_packing_starts_a_generation_instead_of_mixing(archive, local_config):
    root, src = archive
    glm_file(root, dt.datetime(2026, 10, 27, 0), events=2, groups=1, flashes=1)
    gp.run_prefix(19, "GLM-L2-LCFA", local_config, now=NOW, store=src)
    repo = local_config.icechunk_repo(gp.store_prefix(19))

    def write(when, partition, **packing):
        path = glm_file(root, when, events=2, groups=1, flashes=1, **packing)
        return gp.write_partition(repo, "glm_lcfa", partition, [(path.name, path.read_bytes())])

    # Repacked: a new generation named for its first partition, nothing mixed.
    assert write(dt.datetime(2026, 10, 27, 7), f"{DAY}T06", energy_scale=3e-17) == 1
    generation = f"glm_lcfa_{DAY:%d%m%Y}"
    assert gp.generations_of(repo, "glm_lcfa") == ["glm_lcfa", generation]
    # Each later partition joins the generation it is packed like.
    write(dt.datetime(2026, 10, 27, 13), f"{DAY}T12")
    write(dt.datetime(2026, 10, 27, 19), f"{DAY}T18", energy_scale=3e-17)
    base = xr.open_zarr(store(local_config), group="glm_lcfa", consolidated=False)
    repacked = xr.open_zarr(store(local_config), group=generation, consolidated=False)
    assert base.sizes["file"] == 2 and repacked.sizes["file"] == 2
    assert repacked["event_file_index"].values.tolist() == [0, 0, 1, 1]
    assert gp.written_partitions(repo, "glm_lcfa") >= {f"{DAY}T06", f"{DAY}T12", f"{DAY}T18"}


def test_a_partition_repacked_partway_is_written_as_runs(archive, local_config):
    """Files before and after a repack within one partition each go where they belong."""
    root, src = archive
    glm_file(root, dt.datetime(2026, 10, 27, 0), events=2, groups=1, flashes=1)
    gp.run_prefix(19, "GLM-L2-LCFA", local_config, now=NOW, store=src)
    glm_file(root, dt.datetime(2026, 10, 27, 12), events=2, groups=1, flashes=1)
    glm_file(root, dt.datetime(2026, 10, 27, 13), events=3, groups=1, flashes=1, energy_scale=3e-17)
    assert gp.run_prefix(19, "GLM-L2-LCFA", local_config, now=NOW, store=src) == 2
    assert gp.run_prefix(19, "GLM-L2-LCFA", local_config, now=NOW, store=src) == 0, "ledgered"

    repo = local_config.icechunk_repo(gp.store_prefix(19))
    generation = f"glm_lcfa_{DAY:%d%m%Y}"
    assert gp.generations_of(repo, "glm_lcfa") == ["glm_lcfa", generation]
    base = xr.open_zarr(store(local_config), group="glm_lcfa", consolidated=False)
    repacked = xr.open_zarr(store(local_config), group=generation, consolidated=False)
    assert base.sizes["file"] == 2 and repacked.sizes["file"] == 1
    assert repacked.sizes["event"] == 3
    assert gp.written_partitions(repo, "glm_lcfa") >= {f"{DAY}T12#1", f"{DAY}T12"}


def test_a_repacked_partition_interrupted_between_runs_resumes(archive, local_config, monkeypatch):
    """The runs already in are not written twice; the partition counts once all are."""
    root, src = archive
    glm_file(root, dt.datetime(2026, 10, 27, 12), events=2, groups=1, flashes=1)
    glm_file(root, dt.datetime(2026, 10, 27, 13), events=3, groups=1, flashes=1, energy_scale=3e-17)
    append = gp.multidim.append_partition
    calls = []

    def fail_second(repo, ds, partition, **kwargs):
        calls.append(partition)
        if len(calls) == 2:
            raise ConnectionError("lost the store")
        return append(repo, ds, partition, **kwargs)

    monkeypatch.setattr(gp.multidim, "append_partition", fail_second)
    # The lane logs a failed partition and goes on to the next.
    gp.run_prefix(19, "GLM-L2-LCFA", local_config, now=NOW, store=src)
    repo = local_config.icechunk_repo(gp.store_prefix(19))
    done = gp.written_partitions(repo, "glm_lcfa")
    assert f"{DAY}T12#1" in done and f"{DAY}T12" not in done

    monkeypatch.setattr(gp.multidim, "append_partition", append)
    assert gp.run_prefix(19, "GLM-L2-LCFA", local_config, now=NOW, store=src) == 2
    assert f"{DAY}T12" in gp.written_partitions(repo, "glm_lcfa")
    base = xr.open_zarr(store(local_config), group="glm_lcfa", consolidated=False)
    assert base.sizes["file"] == 1, "the first run is not written twice"


def test_mesoscale_and_glm_are_not_confused_with_gridded_products():
    assert pathlib.Path(gp.store_prefix(16)).name == "goes16_l2_points.icechunk"
    assert gp.family_of("dmwv_m2_c08") == "DMWV" and gp.family_of("glm_lcfa") == "GLM"


def test_a_large_partition_is_parsed_in_worker_processes(archive, local_config):
    root, src = archive
    start = dt.datetime(2026, 10, 27, 18)
    for i in range(12):
        glm_file(root, start + dt.timedelta(seconds=20 * i), events=3, groups=2, flashes=1)
    assert gp.run_prefix(19, "GLM-L2-LCFA", local_config, now=NOW, store=src) == 12
    ds = xr.open_zarr(store(local_config), group="glm_lcfa", consolidated=False)
    assert ds.sizes["file"] == 12 and ds.sizes["event"] == 36
    assert ds["event_file_index"].values.tolist() == [i for i in range(12) for _ in range(3)]


def _dies_on_bad(item):
    """A reader whose worker is killed by the file ``bad`` (as a segfault in HDF5 would)."""
    if item[0] == "bad":
        os._exit(1)
    return item[0]


def _always_dies(item):
    os._exit(1)


@pytest.fixture
def real_pool(monkeypatch):
    monkeypatch.setattr(gp, "PARSE_WORKERS", 2)
    monkeypatch.setattr(gp, "_PARSER", None)
    yield
    if gp._PARSER is not None:
        gp._PARSER.shutdown(wait=False, cancel_futures=True)


def test_a_file_that_always_kills_its_worker_is_left_out(monkeypatch, real_pool):
    monkeypatch.setattr(gp, "_read_safely", _dies_on_bad)
    keys = [f"k{i}" for i in range(40)]
    keys[17] = "bad"
    results = gp._parse([(k, b"") for k in keys])
    assert results == [gp.CRASHED if k == "bad" else k for k in keys]
    # The broken pool was replaced, so later partitions parse as before.
    fine = [(k, b"") for k in keys if k != "bad"]
    assert gp._parse(fine) == [k for k, _ in fine]


def test_a_pool_that_always_breaks_fails_no_partition(monkeypatch, real_pool):
    monkeypatch.setattr(gp, "_read_safely", _always_dies)
    keys = [f"k{i}" for i in range(12)]
    assert gp._parse([(k, b"") for k in keys]) == [gp.CRASHED] * 12


def _first_item(item):
    return item[0]


def test_a_pool_that_breaks_during_submission_cannot_loop(monkeypatch, real_pool):
    """Jobs never submitted count as lost, so recovery reaches one file per process."""
    from concurrent.futures.process import BrokenProcessPool

    class BreaksOnSubmit:
        def submit(self, *args, **kwargs):
            raise BrokenProcessPool("a worker died while jobs were being submitted")

    monkeypatch.setattr(gp, "_parser", lambda: BreaksOnSubmit())
    monkeypatch.setattr(gp, "_discard_parser", lambda pool: None)
    monkeypatch.setattr(gp, "_read_safely", _first_item)
    keys = [f"k{i}" for i in range(20)]
    assert gp._parse([(k, b"") for k in keys]) == keys


def _dies_on_marked(item):
    if item[1] == b"BAD":
        os._exit(1)
    return gp.read_file(item[1], item[0])


def test_a_partition_writes_without_the_file_that_crashes(
    archive, local_config, monkeypatch, real_pool
):
    root, _ = archive
    start = dt.datetime(2026, 10, 27, 0)
    files = [
        glm_file(root, start + dt.timedelta(seconds=20 * i), events=2, groups=1, flashes=1)
        for i in range(12)
    ]
    bodies = [(f.name, f.read_bytes()) for f in files]
    bodies[5] = (bodies[5][0], b"BAD")
    monkeypatch.setattr(gp, "_read_safely", _dies_on_marked)
    repo = local_config.icechunk_repo(gp.store_prefix(19))
    gp.ensure_root(repo, 19)
    assert gp.write_partition(repo, "glm_lcfa", f"{DAY}T00", bodies) == 11
    assert f"{DAY}T00" in gp.written_partitions(repo, "glm_lcfa")
    ds = xr.open_zarr(store(local_config), group="glm_lcfa", consolidated=False)
    assert ds.sizes["file"] == 11
    assert bodies[5][0] not in ds["file_name"].values


def _wind_file(units):
    attrs = {} if units is None else {"units": units}
    return {"latitude": (("wind",), np.array([1.0, 2.0]), attrs)}


def test_a_file_omitting_units_still_combines_and_keeps_them():
    """One GOES-18 DMW file on 2024-09-04 had latitude without units; values are unpacked."""
    ds = gp.combine([_wind_file(None), _wind_file("degrees_north")], first_file=0)
    assert ds["latitude"].attrs["units"] == "degrees_north"
    assert ds.sizes["wind"] == 4
    gp.check_packing(ds, {"latitude": {"units": "degrees_north"}}, "dmw_c_c10")


def test_units_that_disagree_are_still_refused():
    files = [_wind_file("degrees_north"), _wind_file("radians")]
    with pytest.raises(gp.PackingChanged):
        gp.combine(files, first_file=0)


def test_runs_take_the_first_units_stated_as_combine_does():
    """A file omitting units joins any run; two units stated later split it in two."""
    none, metres, kilometres = _wind_file(None), _wind_file("m"), _wind_file("km")
    runs = gp.packing_runs([none, metres, kilometres])
    assert [len(r) for r in runs] == [2, 1]
    for run in runs:
        gp.combine(run, 0)


def test_a_file_published_without_any_attributes_is_left_out(archive, local_config):
    """One GOES-18 DMW file on 2024-09-04 carried no attributes at all, _Unsigned included."""
    root, src = archive
    first = dt.datetime(2026, 10, 27, 12)
    dmw_file(root, first, n=3)
    dmw_file(root, first + dt.timedelta(minutes=10), n=2, stripped=True)
    dmw_file(root, first + dt.timedelta(minutes=20), n=4)
    assert gp.run_prefix(19, "ABI-L2-DMWF", local_config, now=NOW, store=src) == 2
    ds = xr.open_zarr(store(local_config), group="dmw_f_c14", consolidated=False)
    assert ds.sizes["file"] == 2 and ds.sizes["wind"] == 7
    assert gp.run_prefix(19, "ABI-L2-DMWF", local_config, now=NOW, store=src) == 0


def test_a_follow_lane_gives_back_its_parsers_and_heap_between_passes(
    archive, local_config, monkeypatch, real_pool
):
    """Regression: an idle --follow lane kept its eight parser processes and ~4 GB of
    freed heap for the hour between passes; the store handle cached up to 15 million
    chunk references. The pool must be stopped between passes (and start again for the
    next), the heap trimmed, and the handle opened with a bounded cache."""
    root, src = archive
    start = dt.datetime(2026, 10, 27, 18)
    for i in range(12):
        glm_file(root, start + dt.timedelta(seconds=20 * i), events=3, groups=2, flashes=1)
    opened = []
    real_open = type(local_config).icechunk_repo
    monkeypatch.setattr(
        type(local_config),
        "icechunk_repo",
        lambda self, prefix, config=None: opened.append(config) or real_open(self, prefix, config),
    )
    assert gp.run_prefix(19, "GLM-L2-LCFA", local_config, now=NOW, store=src) == 12
    assert opened and all(
        c is not None and c.caching.num_chunk_refs == gp.CACHED_CHUNK_REFS for c in opened
    )
    assert gp.CACHED_CHUNK_REFS <= 2_000_000

    pool = gp._PARSER
    assert pool is not None  # 12 files is more than one parse job
    trims = []
    monkeypatch.setattr(
        memory.ctypes, "CDLL", lambda name: type("libc", (), {"malloc_trim": trims.append})
    )
    gp.release_between_passes()
    assert gp._PARSER is None and trims == [0]
    with pytest.raises(RuntimeError):
        pool.submit(int)  # shut down, its processes gone
    # The next pass starts a fresh pool.
    later = dt.datetime(2026, 10, 28, 18)
    for i in range(12):
        glm_file(root, later + dt.timedelta(seconds=20 * i), events=3, groups=2, flashes=1)
    assert gp.run_prefix(19, "GLM-L2-LCFA", local_config, now=NOW, store=src) == 12
    assert gp._PARSER is not None and gp._PARSER is not pool


def _glm_partitions(root, days=2):
    """Two six-hour GLM partitions a day, two files each."""
    for d in range(days):
        for hour in (0, 12):
            start = dt.datetime(2026, 10, 27 + d, hour)
            for i in range(2):
                glm_file(root, start + dt.timedelta(seconds=20 * i), events=2, groups=1, flashes=1)


def test_freed_heap_is_released_after_every_partition(archive, local_config, monkeypatch):
    """Regression: a lane kept each partition's freed heap and crept to ~20 GB.

    The points lanes skip BaseProvider.run_range and its per-partition trim. A partition
    that fails is released too.
    """
    root, src = archive
    _glm_partitions(root)
    calls = []
    monkeypatch.setattr(gp, "release_freed_memory", lambda *a, **k: calls.append(k))
    write = gp.write_partition

    def fail_one(repo, group, partition, bodies, **kwargs):
        if partition == f"{DAY}T12":
            raise ConnectionError("lost the store")
        return write(repo, group, partition, bodies, **kwargs)

    monkeypatch.setattr(gp, "write_partition", fail_one)
    assert gp.run_prefix(19, "GLM-L2-LCFA", local_config, now=NOW, store=src) == 6
    assert calls == [{"log": False}] * 4


def test_the_lane_does_not_hold_a_partitions_bodies_while_writing(
    archive, local_config, monkeypatch
):
    """The downloaded files are emptied once parsed, before the partition is written."""
    root, src = archive
    _glm_partitions(root, days=1)
    held = []
    append = gp.multidim.append_partition
    seen = {}
    real_write = gp.write_partition

    def spy_write(repo, group, partition, bodies, **kwargs):
        seen["bodies"] = bodies
        return real_write(repo, group, partition, bodies, **kwargs)

    def spy_append(repo, ds, partition, **kwargs):
        held.append(len(seen["bodies"]))
        return append(repo, ds, partition, **kwargs)

    monkeypatch.setattr(gp, "write_partition", spy_write)
    monkeypatch.setattr(gp.multidim, "append_partition", spy_append)
    assert gp.run_prefix(19, "GLM-L2-LCFA", local_config, now=NOW, store=src) == 4
    assert held == [0, 0], "bodies emptied once parsed"


def test_write_partition_keeps_the_callers_bodies_by_default(archive, local_config):
    """Only the lane asks for its bodies to be emptied."""
    root, _ = archive
    path = glm_file(root, dt.datetime(2026, 10, 27, 0), events=2, groups=1, flashes=1)
    repo = local_config.icechunk_repo(gp.store_prefix(19))
    gp.ensure_root(repo, 19)
    bodies = [(path.name, path.read_bytes())]
    assert gp.write_partition(repo, "glm_lcfa", f"{DAY}T00", bodies) == 1
    assert len(bodies) == 1


def test_parser_processes_are_recycled(real_pool):
    """Workers are replaced after PARSER_TASKS jobs, not kept with their largest heap."""
    pool = gp._parser()
    assert pool._max_tasks_per_child == gp.PARSER_TASKS
    assert pool._mp_context.get_start_method() != "fork"


def test_parser_context_avoids_fork(monkeypatch):
    """max_tasks_per_child refuses fork, so forkserver is used where fork is the default."""
    import multiprocessing

    monkeypatch.setattr(multiprocessing, "get_context", _FakeContexts())
    assert gp._parser_context().get_start_method() == "forkserver"


class _FakeContexts:
    """``multiprocessing.get_context`` where the default start method is fork."""

    def __call__(self, method=None):
        name = method or "fork"
        return type("Context", (), {"get_start_method": lambda self: name})()


def _dmw_parsed(**changes):
    attrs = {"scale_factor": np.float32(0.5), "add_offset": np.float32(0.0)}
    parsed = {
        "speed": (("wind",), np.arange(3, dtype="int16"), dict(attrs)),
        "flag": (("wind", "bit"), np.zeros((3, 2), "int8"), {}),
        "name": (("file", "char"), np.array([["ab"]], dtype=object), {}),
        "label": (("file",), np.array(["x"]), {}),
        "lat": (("wind",), np.array([1.0, 2.0, 3.0]), {}),
    }
    parsed.update(changes)
    return parsed


def test_combined_attrs_are_those_of_combine():
    """The packing check before combining sees exactly the variables combine makes."""
    cases = [
        [_dmw_parsed()],
        [_dmw_parsed(lat=(("wind",), np.array([1.0, 2.0, 3.0]), {"units": "deg"})), _dmw_parsed()],
        [
            _dmw_parsed(),
            _dmw_parsed(
                flag=(("wind", "bit"), np.zeros((3, 4), "int8"), {}),
                name=(("file", "char"), np.array([["a", "b", "c"]], dtype=object), {}),
                label=(("file",), np.array([b"yy"]), {}),
                extra=(("wind",), np.ones(3, "float32"), {"units": "hPa"}),
            ),
        ],
        [
            {k: v for k, v in _dmw_parsed().items() if k != "speed"},
            _dmw_parsed(speed=(("wind",), np.arange(3, dtype="int32"), {})),
        ],
    ]
    for files in cases:
        ds = gp.combine(files, first_file=3)
        expected = [(n, v.dtype, v.attrs) for n, v in ds.variables.items()]
        assert gp._combined_attrs(files) == expected


def _old_target(repo, group, partition, parsed):
    """_target as it was: combine for every generation tried."""
    generations = gp.generations_of(repo, group)
    for name in generations:
        ds = gp.combine(parsed, gp.stored_files(repo, name))
        try:
            gp.check_packing(ds, gp.stored_packing(repo, name), name)
        except gp.PackingChanged:
            continue
        return name, ds
    name = gp._generation_name(group, partition)
    return name, gp.combine(parsed, gp.stored_files(repo, name))


def test_a_partition_is_combined_once_into_the_same_dataset(archive, local_config, monkeypatch):
    """A partition is combined once, into what combining per generation gave.

    GOES-19 GLM has a second generation: a partition packed like it was combined twice,
    two copies held, before the first generation was rejected.
    """
    root, src = archive
    glm_file(root, dt.datetime(2026, 10, 27, 0), events=2, groups=1, flashes=1)
    glm_file(root, dt.datetime(2026, 10, 27, 7), events=2, groups=1, flashes=1, energy_scale=3e-17)
    gp.run_prefix(19, "GLM-L2-LCFA", local_config, now=NOW, store=src)
    repo = local_config.icechunk_repo(gp.store_prefix(19))
    assert len(gp.generations_of(repo, "glm_lcfa")) == 2
    for when, scale in [(13, 1.9024e-17), (19, 3e-17), (20, 5e-17)]:
        path = glm_file(
            root, dt.datetime(2026, 10, 28, when), events=3, groups=2, flashes=1, energy_scale=scale
        )
        parsed = [gp.read_file(path.read_bytes(), path.name)]
        partition = f"2026-10-28T{when - when % 6:02d}"
        expected_name, expected = _old_target(repo, "glm_lcfa", partition, parsed)
        combined = []
        real = gp.combine
        monkeypatch.setattr(gp, "combine", lambda *a: combined.append(1) or real(*a))
        name, ds = gp._target(repo, "glm_lcfa", partition, parsed)
        monkeypatch.setattr(gp, "combine", real)
        assert combined == [1]
        assert name == expected_name, "matched, matched second, new generation"
        xr.testing.assert_identical(ds, expected)
        for var in ds.variables:
            assert ds[var].dtype == expected[var].dtype
