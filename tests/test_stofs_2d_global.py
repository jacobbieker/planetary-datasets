"""Offline tests for the STOFS-2D-Global virtual stores, on tiny files shaped like NOAA's."""

from __future__ import annotations

import datetime
import json

import icechunk
import numpy as np
import pytest
import xarray as xr
import zarr

from planetary_datasets.providers.virtualized import stofs_2d_global as s2

NODES = 12
STATIONS = 3
DAY = datetime.date(2026, 12, 26)


def _mesh(rng) -> dict:
    return {
        "x": (("node",), rng.uniform(-180, 180, NODES)),
        "y": (("node",), rng.uniform(-80, 80, NODES)),
        "depth": (("node",), rng.uniform(0, 5000, NODES)),
        "element": (("nfaces", "nvertex"), rng.integers(1, NODES, (5, 3)).astype("int32")),
    }


def fake_fields(path, init: np.datetime64, seed: int, steps: int = 4, netcdf3=False) -> None:
    """A ``fields.*`` file: hourly ``zeta`` on the mesh, from the nowcast start."""
    rng = np.random.default_rng(seed)
    times = init - np.timedelta64(1, "h") + np.arange(steps) * np.timedelta64(1, "h")
    zeta = rng.normal(0, 1, (steps, NODES))
    zeta[:, 0] = -99999.0
    ds = xr.Dataset(
        {"zeta": (("time", "node"), zeta), **_mesh(np.random.default_rng(0))},
        coords={"time": times},
    )
    ds.time.encoding.update({"units": "seconds since 2026-05-26 12:00:00"})
    if netcdf3:
        ds.to_netcdf(path, format="NETCDF3_CLASSIC", unlimited_dims=["time"])
    else:
        ds.to_netcdf(path, encoding={"zeta": {"zlib": True, "chunksizes": (1, NODES // 2)}})


def fake_points(path, init: np.datetime64, seed: int, names=("A", "B", "C")) -> None:
    """A ``points.*`` file: 6-minute ``zeta`` at the stations (classic netCDF, as NOAA's)."""
    rng = np.random.default_rng(seed)
    steps = 5
    times = init + np.arange(steps) * np.timedelta64(6, "m")
    chars = np.array([list(n.ljust(8)) for n in names], dtype="S1")
    ds = xr.Dataset(
        {
            "zeta": (("time", "station"), rng.normal(0, 1, (steps, STATIONS))),
            "station_name": (("station", "namelen"), chars),
            "x": (("station",), np.arange(STATIONS, dtype="f8")),
            "y": (("station",), np.arange(STATIONS, dtype="f8") + 10),
        },
        coords={"time": times},
    )
    ds.to_netcdf(path, format="NETCDF3_CLASSIC", unlimited_dims=["time"])


def fake_max(path, seed: int) -> None:
    """A ``fields.cwl.maxele`` file: per-node maxima, plus a time axis NOAA also writes."""
    rng = np.random.default_rng(seed)
    ds = xr.Dataset(
        {
            "zeta_max": (("node",), rng.normal(0, 1, NODES)),
            "time_of_zeta_max": (("node",), rng.uniform(0, 1e5, NODES)),
            **_mesh(np.random.default_rng(0)),
        },
        coords={"time": [np.datetime64("2026-12-26T00:00", "ns")]},
    )
    ds.to_netcdf(path)


@pytest.fixture
def source(tmp_path):
    """A local bucket of two cycles, with its registry and a store over it."""
    from obspec_utils.registry import ObjectStoreRegistry
    from obstore.store import LocalStore

    src = tmp_path / "src"
    src.mkdir()
    registry = ObjectStoreRegistry({f"file://{src}": LocalStore(str(src))})
    config = icechunk.RepositoryConfig.default()
    config.set_virtual_chunk_container(
        icechunk.VirtualChunkContainer(f"file://{src}/", icechunk.local_filesystem_store(str(src)))
    )
    creds = icechunk.containers_credentials(
        {f"file://{src}/": icechunk.credentials.LocalFileSystemAccess}
    )
    return src, registry, config, creds


def _reader(local_config, prefix, config, creds):
    repo = icechunk.Repository.open(
        local_config.icechunk_storage(prefix), config=config, authorize_virtual_chunk_access=creds
    )
    return repo.readonly_session("main").store


def test_fields_append_in_order_and_match_source(source, local_config):
    """Cycles append once each, oldest first; values and valid times come through unchanged."""
    src, registry, config, creds = source
    inits = [s2.init_time(DAY, c) for c in ("00", "06", "12")]
    urls = []
    for i, init in enumerate(inits):
        path = src / f"c{i}.fields.cwl.nc"
        fake_fields(path, init, i)
        urls.append(f"file://{path}")
    repo = local_config.icechunk_repo("test/stofs.icechunk", config=config)
    version = s2.Version("t", "stofs_2d_glo", DAY, None, NODES, s2.single("fields.cwl"), "test")

    cycles = [(t, (u,)) for t, u in zip(inits, urls)]
    assert s2.write_mesh(repo, version, urls[0], registry)
    assert not s2.write_mesh(repo, version, urls[0], registry)
    assert s2.append_cycles(repo, version, "fields.cwl", cycles[:2], registry, workers=1) == 2
    assert s2.append_cycles(repo, version, "fields.cwl", cycles, registry, workers=1) == 1
    assert s2.append_cycles(repo, version, "fields.cwl", cycles, registry, workers=1) == 0

    store = _reader(local_config, "test/stofs.icechunk", config, creds)
    got = xr.open_zarr(store, group="fields_cwl/e1", consolidated=False)
    assert list(got.init_time.values) == inits
    assert dict(got.zeta.sizes) == {"init_time": 3, "step": 4, "node": NODES}
    structure = json.loads(got.attrs["structure"])
    assert structure["zeta"]["chunks"] == [1, NODES // 2]
    for i, url in enumerate(urls):
        want = xr.open_dataset(url.removeprefix("file://"), mask_and_scale=False)
        np.testing.assert_array_equal(got.zeta.isel(init_time=i).values, want.zeta.values)
        np.testing.assert_array_equal(got.valid_time.isel(init_time=i).values, want.time.values)
    assert (got.zeta.isel(node=0).values == -99999.0).all()
    mesh = xr.open_zarr(store, group="mesh", consolidated=False)
    want = xr.open_dataset(urls[0].removeprefix("file://"))
    np.testing.assert_array_equal(mesh.x.values, want.x.values)
    np.testing.assert_array_equal(mesh.element.values, want.element.values)


def test_classic_netcdf_points_and_a_new_station_table_starts_an_encoding(source, local_config):
    """Classic-netCDF station series reference per record; a new station table gets e2."""
    src, registry, config, creds = source
    inits = [s2.init_time(DAY, c) for c in ("00", "06")]
    urls = []
    for i, init in enumerate(inits):
        path = src / f"c{i}.points.cwl.nc"
        fake_points(path, init, i)
        urls.append(f"file://{path}")
    repo = local_config.icechunk_repo("test/stofs_p.icechunk", config=config)
    version = s2.Version("t", "stofs_2d_glo", DAY, None, NODES, s2.single("points.cwl"), "test")

    cycles = [(t, (u,)) for t, u in zip(inits, urls)]
    assert s2.append_cycles(repo, version, "points.cwl", cycles[:1], registry, workers=1) == 1
    assert s2.append_cycles(repo, version, "points.cwl", cycles, registry, workers=1) == 1
    moved = src / "c2.points.cwl.nc"
    fake_points(moved, s2.init_time(DAY, "12"), 2, names=("A", "B", "D"))
    later = [(s2.init_time(DAY, "12"), (f"file://{moved}",))]
    assert s2.append_cycles(repo, version, "points.cwl", later, registry, workers=1) == 1

    store = _reader(local_config, "test/stofs_p.icechunk", config, creds)
    (p1, got), (p2, moved_ds) = s2.open_parts(store, "points.cwl")
    assert (p1, p2) == ("points_cwl/e1", "points_cwl/e2")
    assert list(got.station_name.values) == ["A", "B", "C"]
    assert list(moved_ds.station_name.values) == ["A", "B", "D"]
    assert {"station_name", "station_x", "station_y", "valid_time"} <= set(got.coords)
    for i, url in enumerate(urls):
        want = xr.open_dataset(url.removeprefix("file://"), mask_and_scale=False)
        np.testing.assert_array_equal(got.zeta.isel(init_time=i).values, want.zeta.values)
    want = xr.open_dataset(moved, mask_and_scale=False)
    np.testing.assert_array_equal(moved_ds.zeta.isel(init_time=0).values, want.zeta.values)


def test_changed_cycles_start_new_encodings_and_gaps_are_recorded(source, local_config):
    """No cycle is dropped: other output counts or encodings each get their own group."""
    src, registry, config, creds = source
    version = s2.Version("t", "stofs_2d_glo", DAY, None, NODES, s2.single("fields.cwl"), "test")
    repo = local_config.icechunk_repo("test/stofs_s.icechunk", config=config)
    first, short, other, again = (src / f"{n}.nc" for n in "abcd")
    fake_fields(first, s2.init_time(DAY, "00"), 0)
    fake_fields(short, s2.init_time(DAY, "06"), 1, steps=3)
    fake_fields(other, s2.init_time(DAY, "12"), 2, netcdf3=True)
    fake_fields(again, s2.init_time(DAY, "18"), 3, netcdf3=True)
    cycles = [
        (s2.init_time(DAY, c), (f"file://{p}",))
        for c, p in zip(("00", "06", "12", "18"), (first, short, other, again))
    ]
    gap = [{"init_time": "2026-12-26T09:00", "missing": ["fields.cwl"]}]
    assert (
        s2.append_cycles(repo, version, "fields.cwl", cycles, registry, workers=1, incomplete=gap)
        == 4
    )
    store = _reader(local_config, "test/stofs_s.icechunk", config, creds)
    parts = s2.open_parts(store, "fields.cwl")
    assert [p for p, _ in parts] == ["fields_cwl/e1", "fields_cwl/e2", "fields_cwl/e3"]
    assert [ds.sizes["init_time"] for _, ds in parts] == [1, 1, 2]
    assert [ds.sizes["step"] for _, ds in parts] == [4, 3, 4]
    for (_, ds), paths in zip(parts, ([first], [short], [other, again])):
        for i, path in enumerate(paths):
            want = xr.open_dataset(path, mask_and_scale=False)
            np.testing.assert_array_equal(ds.zeta.isel(init_time=i).values, want.zeta.values)
    root = zarr.open_group(store, path="fields_cwl", mode="r")
    assert json.loads(root.attrs["skipped_cycles"]) == gap
    assert [e["first_init_time"] for e in json.loads(root.attrs["encodings"])] == [
        "2026-12-26T00:00",
        "2026-12-26T06:00",
        "2026-12-26T12:00",
    ]
    wrong = s2.Version("t", "stofs_2d_glo", DAY, None, NODES + 1, s2.single("fields.cwl"), "t")
    repo2 = local_config.icechunk_repo("test/stofs_w.icechunk", config=config)
    with pytest.raises(s2.StructureMismatch, match="nodes"):
        s2.append_cycles(repo2, wrong, "fields.cwl", cycles[:1], registry, workers=1)


def test_nowcast_and_forecast_files_make_one_cycle(source, local_config):
    """A kind split over two files is one cycle, its outputs joined in time order."""
    src, registry, config, creds = source
    kinds = (("fields.cwl.vel", ("fields.cwl.vel.nowcast", "fields.cwl.vel.forecast")),)
    version = s2.Version("t", "estofs", DAY, None, NODES, kinds, "test")
    repo = local_config.icechunk_repo("test/stofs_v.icechunk", config=config)
    init = s2.init_time(DAY, "00")
    now, fore = src / "now.nc", src / "fore.nc"
    fake_fields(now, init, 0, steps=2)
    fake_fields(fore, init + np.timedelta64(1, "h"), 1, steps=3)
    cycles = [(init, (f"file://{now}", f"file://{fore}"))]
    assert s2.append_cycles(repo, version, "fields.cwl.vel", cycles, registry, workers=1) == 1
    store = _reader(local_config, "test/stofs_v.icechunk", config, creds)
    got = xr.open_zarr(store, group="fields_cwl_vel/e1", consolidated=False)
    want = xr.concat([xr.open_dataset(p, mask_and_scale=False) for p in (now, fore)], "time")
    np.testing.assert_array_equal(got.zeta.isel(init_time=0).values, want.zeta.values)
    np.testing.assert_array_equal(got.valid_time.isel(init_time=0).values, want.time.values)


def test_maxima_have_no_step_axis(source, local_config):
    """Per-cycle maxima are ``(init_time, node)``."""
    src, registry, config, creds = source
    kinds = s2.single("fields.cwl.maxele")
    version = s2.Version("t", "stofs_2d_glo", DAY, None, NODES, kinds, "test")
    repo = local_config.icechunk_repo("test/stofs_m.icechunk", config=config)
    path = src / "m.nc"
    fake_max(path, 0)
    cycles = [(s2.init_time(DAY, "00"), (f"file://{path}",))]
    assert s2.append_cycles(repo, version, "fields.cwl.maxele", cycles, registry, workers=1) == 1
    store = _reader(local_config, "test/stofs_m.icechunk", config, creds)
    got = xr.open_zarr(store, group="fields_cwl_maxele/e1", consolidated=False)
    assert dict(got.zeta_max.sizes) == {"init_time": 1, "node": NODES}
    want = xr.open_dataset(path, mask_and_scale=False)
    np.testing.assert_array_equal(got.zeta_max.isel(init_time=0).values, want.zeta_max.values)


def test_list_cycles_and_versions():
    """Listing keeps the version's kinds and cycles; versions do not overlap."""
    version = s2.version_named("estofs_global_v2")

    class FS:
        def ls(self, path, detail=False):
            if path.endswith("estofs.20220101"):
                return [
                    f"{path}/estofs.t06z.fields.cwl.nc",
                    f"{path}/estofs.t00z.fields.cwl.nc",
                    f"{path}/estofs.t00z.fields.cwl.vel.forecast.nc",
                    f"{path}/estofs.t00z.fields.cwl.vel.nowcast.nc",
                    f"{path}/estofs.t06z.fields.cwl.vel.nowcast.nc",
                    f"{path}/estofs.t00z.points.cwl.nc",
                    f"{path}/estofs.t00z.conus.east.cwl.grib2",
                ]
            raise FileNotFoundError(path)

    day = datetime.date(2022, 1, 1)
    out, partial = s2.list_cycles(version, day, datetime.date(2022, 1, 2), fs=FS())
    assert [t for t, _ in out["fields.cwl"]] == [s2.init_time(day, "00"), s2.init_time(day, "06")]
    assert len(out["points.cwl"]) == 1 and out["fields.htp"] == []
    (vel,) = out["fields.cwl.vel"]
    assert [u.rsplit(".", 2)[-2] for u in vel[1]] == ["nowcast", "forecast"]
    assert partial["fields.cwl.vel"] == [
        {"init_time": "2022-01-01T06:00", "missing": ["fields.cwl.vel.forecast"]}
    ]
    for prefix in ("estofs", "stofs_2d_glo"):
        same = [v for v in s2.VERSIONS if v.prefix == prefix]
        for older, newer in zip(same, same[1:]):
            assert s2.init_time(older.last, older.last_cycle) < s2.init_time(
                newer.first, newer.first_cycle
            )
    v1, v2 = s2.version_named("stofs_2d_global_v1"), s2.version_named("stofs_2d_global_v2")
    switch = datetime.date(2024, 5, 14)
    assert v1.holds(s2.init_time(switch, "06")) and not v1.holds(s2.init_time(switch, "12"))
    assert v2.holds(s2.init_time(switch, "12")) and not v2.holds(s2.init_time(switch, "06"))
    assert len({v.store_prefix for v in s2.VERSIONS}) == len(s2.VERSIONS)
    assert all(v.store_prefix.startswith("bkr/marine/") for v in s2.VERSIONS)
