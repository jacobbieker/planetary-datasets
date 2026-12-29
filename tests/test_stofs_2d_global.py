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
        attrs={"runid": "STOFS 2D GLOBAL v5.6.5     ! 24 CHARACTER RUN IDENTIFICATION"},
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
    _store_mesh(repo, version, src, registry)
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
    assert json.loads(root.attrs["skipped_cycles"]) == [{**gap[0], "reason": "incomplete"}]
    again_gap = s2.append_cycles(
        repo, version, "fields.cwl", cycles, registry, workers=1, incomplete=gap + gap
    )
    assert again_gap == 0
    store = _reader(local_config, "test/stofs_s.icechunk", config, creds)
    root = zarr.open_group(store, path="fields_cwl", mode="r")
    assert len(json.loads(root.attrs["skipped_cycles"])) == 1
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
    _store_mesh(repo, version, src, registry)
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
    _store_mesh(repo, version, src, registry)
    path = src / "m.nc"
    fake_max(path, 0)
    cycles = [(s2.init_time(DAY, "00"), (f"file://{path}",))]
    assert s2.append_cycles(repo, version, "fields.cwl.maxele", cycles, registry, workers=1) == 1
    store = _reader(local_config, "test/stofs_m.icechunk", config, creds)
    got = xr.open_zarr(store, group="fields_cwl_maxele/e1", consolidated=False)
    assert dict(got.zeta_max.sizes) == {"init_time": 1, "node": NODES}
    want = xr.open_dataset(path, mask_and_scale=False)
    np.testing.assert_array_equal(got.zeta_max.isel(init_time=0).values, want.zeta_max.values)
    assert got.source_time.isel(init_time=0).values.tolist() == want.time.values.tolist()
    assert got.model_run_id.values.tolist() == ["STOFS 2D GLOBAL v5.6.5"]


def test_list_cycles_and_versions():
    """Listing keeps the version's kinds and cycles; versions do not overlap."""
    version = s2.version_named("estofs_global_v2")

    class FS:
        def ls(self, path, detail=False):
            if path.endswith("estofs.20220101"):
                return [
                    {"name": f"{path}/rerun", "type": "directory"},
                    f"{path}/estofs.t00z.mystery.txt",
                    f"{path}/estofs.t00z.points.cwl.shef",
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
    listing = s2.list_cycles(version, day, datetime.date(2022, 1, 2), fs=FS())
    out, partial = listing.complete, listing.partial
    assert listing.ledger == [
        {
            "day": "2022-01-01",
            "key": "s3://noaa-gestofs-pds/estofs.20220101/estofs.t00z.mystery.txt",
            "reason": "unknown_kind",
        },
        {"day": "2022-01-02", "reason": "missing_day"},
    ]
    assert listing.excluded["2022-01-01"] == {"rerun": 1, "shef": 1, "regional_grib2": 1}
    assert [t for t, _ in out["fields.cwl"]] == [s2.init_time(day, "00"), s2.init_time(day, "06")]
    assert len(out["points.cwl"]) == 1 and out["fields.htp"] == []
    (vel,) = out["fields.cwl.vel"]
    assert [u.rsplit(".", 2)[-2] for u in vel[1]] == ["nowcast", "forecast"]
    assert partial["fields.cwl.vel"] == [
        {
            "init_time": "2022-01-01T06:00",
            "missing": ["fields.cwl.vel.forecast"],
            "present": [
                "s3://noaa-gestofs-pds/estofs.20220101/estofs.t06z.fields.cwl.vel.nowcast.nc"
            ],
        }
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


def _version(kinds=("fields.cwl",), nodes=NODES):
    return s2.Version("t", "stofs_2d_glo", DAY, None, nodes, s2.single(*kinds), "test")


def _store_mesh(repo, version, src, registry) -> None:
    """Write the fakes' shared mesh, which ``fields`` appends compare every cycle against."""
    path = src / "mesh_source.nc"
    fake_fields(path, s2.init_time(DAY, "00"), 0)
    assert s2.write_mesh(repo, version, f"file://{path}", registry)


def _cycle_files(src, hours, kind="fields.cwl", maker=None):
    """Source files named as the bucket's keys, one per hour of ``DAY``."""
    version = _version((kind,))
    cycles = []
    for i, hour in enumerate(hours):
        init = np.datetime64(f"{DAY.isoformat()}T{hour:02d}:00", "ns")
        path = src / version.key(DAY, f"{hour:02d}", kind)
        path.parent.mkdir(exist_ok=True)
        (maker or fake_fields)(path, init, i)
        cycles.append((init, (f"file://{path}",)))
    return cycles


def test_late_cycles_go_to_a_late_group_and_the_axis_is_never_reordered(source, local_config):
    """A cycle arriving after later ones is kept in ``late``, never inserted in the axis."""
    src, registry, config, creds = source
    version = _version()
    repo = local_config.icechunk_repo("test/stofs_l.icechunk", config=config)
    _store_mesh(repo, version, src, registry)
    c00, c06, c12, c18 = _cycle_files(src, (0, 6, 12, 18))
    assert s2.append_cycles(repo, version, "fields.cwl", [c12, c18], registry, workers=1) == 2
    assert s2.append_cycles(repo, version, "fields.cwl", [c06, c12, c18], registry, 1) == 1
    assert s2.append_cycles(repo, version, "fields.cwl", [c06, c12], registry, workers=1) == 0
    assert s2.append_cycles(repo, version, "fields.cwl", [c00], registry, workers=1) == 1
    assert s2.append_cycles(repo, version, "fields.cwl", [c00, c06], registry, workers=1) == 0
    store = _reader(local_config, "test/stofs_l.icechunk", config, creds)
    ((_, main),) = s2.open_parts(store, "fields.cwl")
    (p1, late1), (p2, late2) = s2.open_parts(store, "fields.cwl", late=True)
    assert (p1, p2) == ("fields_cwl/late/e1", "fields_cwl/late/e2")
    assert list(main.init_time.values) == [c12[0], c18[0]]
    assert list(late1.init_time.values) == [c06[0]]
    assert list(late2.init_time.values) == [c00[0]]
    root = zarr.open_group(store, path="fields_cwl", mode="r")
    assert "skipped_cycles" not in root.attrs
    for got, cycle in ((late1, c06), (late2, c00)):
        want = xr.open_dataset(cycle[1][0].removeprefix("file://"), mask_and_scale=False)
        np.testing.assert_array_equal(got.zeta.isel(init_time=0).values, want.zeta.values)


def test_lost_race_raises_conflict_and_keeps_nothing(source, local_config, monkeypatch):
    """Another writer committing first makes the append fail whole; a rerun completes it."""
    src, registry, config, creds = source
    version = _version()
    repo = local_config.icechunk_repo("test/stofs_r.icechunk", config=config)
    _store_mesh(repo, version, src, registry)
    c00, c06 = _cycle_files(src, (0, 6))
    assert s2.append_cycles(repo, version, "fields.cwl", [c00], registry, workers=1) == 1
    real = s2._append_runs
    raced = []

    def racing(session, *args, **kwargs):
        if not raced:
            raced.append(1)
            assert s2.append_cycles(repo, version, "fields.cwl", [c06], registry, 1) == 1
        return real(session, *args, **kwargs)

    monkeypatch.setattr(s2, "_append_runs", racing)
    with pytest.raises(icechunk.ConflictError):
        s2.append_cycles(repo, version, "fields.cwl", [c00, c06], registry, workers=1)
    monkeypatch.setattr(s2, "_append_runs", real)
    store = _reader(local_config, "test/stofs_r.icechunk", config, creds)
    got = xr.open_zarr(store, group="fields_cwl/e1", consolidated=False)
    assert list(got.init_time.values) == [c00[0], c06[0]]
    assert s2.append_cycles(repo, version, "fields.cwl", [c00, c06], registry, workers=1) == 0


def test_version_guard_and_station_positions(source, local_config):
    """Cycles outside the version are refused; moved stations start a new encoding."""
    src, registry, config, creds = source
    version = _version(("points.cwl",))
    repo = local_config.icechunk_repo("test/stofs_g.icechunk", config=config)
    early = s2.Version(
        "t",
        "stofs_2d_glo",
        DAY + datetime.timedelta(1),
        None,
        NODES,
        s2.single("points.cwl"),
        "test",
    )
    c00, c06 = _cycle_files(src, (0, 6), "points.cwl", fake_points)
    with pytest.raises(s2.StructureMismatch, match="outside"):
        s2.append_cycles(repo, early, "points.cwl", [c00], registry, workers=1)
    assert s2.append_cycles(repo, version, "points.cwl", [c00], registry, workers=1) == 1
    path = c06[1][0].removeprefix("file://")
    moved = xr.open_dataset(path).load()
    moved["x"] = moved["x"] + 0.5
    moved.to_netcdf(path + ".tmp", format="NETCDF3_CLASSIC", unlimited_dims=["time"])
    import os

    os.replace(path + ".tmp", path)
    assert s2.append_cycles(repo, version, "points.cwl", [c06], registry, workers=1) == 1
    store = _reader(local_config, "test/stofs_g.icechunk", config, creds)
    parts = s2.open_parts(store, "points.cwl")
    assert [p for p, _ in parts] == ["points_cwl/e1", "points_cwl/e2"]
    assert parts[1][1].station_x.values.tolist() == [0.5, 1.5, 2.5]
    with pytest.raises(ValueError, match="station_x"):
        s2.join_parts([ds for _, ds in parts], "points.cwl")


def test_retries_only_transient_errors(monkeypatch):
    """404s fail at once; timeouts and throttling are retried."""
    monkeypatch.setattr("time.sleep", lambda _: None)
    calls = []

    def missing():
        calls.append(1)
        raise FileNotFoundError("404 Not Found")

    with pytest.raises(FileNotFoundError):
        s2._with_retries(missing)
    assert len(calls) == 1

    def flaky():
        calls.append(1)
        if len(calls) < 4:
            raise OSError("503 Service Unavailable: SlowDown")
        return "ok"

    assert s2._with_retries(flaky) == "ok" and len(calls) == 4
    assert s2.is_transient(TimeoutError("read timed out"))
    assert not s2.is_transient(OSError("HTTP 404: NoSuchKey"))
    assert not s2.is_transient(ValueError("bad data"))
    assert not s2.is_transient(icechunk.ConflictError.__new__(icechunk.ConflictError))


def test_join_parts_checks_stations_and_order():
    """Joined groups must share stations and run strictly forward in time."""
    inits = [s2.init_time(DAY, c) for c in ("00", "06", "12")]

    def part(times, x=(0.0, 1.0)):
        return xr.Dataset(
            {"zeta": (("init_time", "step", "station"), np.zeros((len(times), 2, 2)))},
            coords={"init_time": times, "station_x": (("station",), list(x))},
        )

    joined = s2.join_parts([part(inits[:1]), part(inits[1:])], "points.cwl")
    assert list(joined.init_time.values) == inits
    with pytest.raises(ValueError, match="station_x"):
        s2.join_parts([part(inits[:1]), part(inits[1:], x=(0.0, 2.0))], "points.cwl")
    with pytest.raises(ValueError, match="increasing"):
        s2.join_parts([part(inits[1:]), part(inits[:1])], "points.cwl")


def _compact_file(path, compact: str) -> None:
    """A fields file whose variable ``compact`` is stored compact, as HDF5 allows."""
    fake_fields(path, s2.init_time(DAY, "00"), 0)
    _compact_any(path, compact)


def _compact_any(path, compact: str) -> None:
    """Rewrite variable ``compact`` of an HDF5 file with the compact layout."""
    import h5py

    with h5py.File(path, "r+") as f:
        values = f[compact][...]
        attrs = dict(f[compact].attrs)
        del f[compact]
        plist = h5py.h5p.create(h5py.h5p.DATASET_CREATE)
        plist.set_layout(h5py.h5d.COMPACT)
        space = h5py.h5s.create_simple(values.shape)
        h5py.h5d.create(f.id, compact.encode(), h5py.h5t.py_create(values.dtype), space, plist)
        f[compact][...] = values
        for k, v in attrs.items():
            if k not in ("DIMENSION_LIST",):
                f[compact].attrs[k] = v


def test_compact_datasets_are_loaded_or_refused(source, local_config):
    """A compact mesh variable is loaded into the store; a compact data variable is refused."""
    src, registry, config, creds = source
    version = _version()
    mesh_file, data_file = src / "mesh.nc", src / "data.nc"
    _compact_file(mesh_file, "depth")
    _compact_file(data_file, "zeta")
    assert s2.compact_datasets(f"file://{mesh_file}") == ["depth"]
    repo = local_config.icechunk_repo("test/stofs_c.icechunk", config=config)
    assert s2.write_mesh(repo, version, f"file://{mesh_file}", registry)
    store = _reader(local_config, "test/stofs_c.icechunk", config, creds)
    mesh = xr.open_zarr(store, group="mesh", consolidated=False)
    import h5py

    with h5py.File(mesh_file) as f:
        np.testing.assert_array_equal(mesh.depth.values, f["depth"][...])
    cycle = [(s2.init_time(DAY, "00"), (f"file://{data_file}",))]
    with pytest.raises(s2.CompactDataset, match="zeta"):
        s2.append_cycles(repo, version, "fields.cwl", cycle, registry, workers=1)
    other = s2.Version("t", "stofs_2d_glo", DAY, None, NODES, s2.single("fields.cwl"), "t")
    moved = src / "moved.nc"
    fake_fields(moved, s2.init_time(DAY, "00"), 0)
    with h5py.File(moved, "r+") as f:
        f["x"][0] = f["x"][0] + 1
    with pytest.raises(s2.StructureMismatch, match="differ"):
        s2.write_mesh(repo, other, f"file://{moved}", registry)


def test_verify_passes_on_the_source_and_catches_a_changed_value(source, local_config):
    """``verify`` reads mesh, values, times and stations back; a changed value fails it."""
    src, registry, config, creds = source
    kinds = ("fields.cwl", "points.cwl")
    version = _version(kinds)
    repo = local_config.icechunk_repo("test/stofs_vf.icechunk", config=config)
    fields = _cycle_files(src, (0, 6))
    points = _cycle_files(src, (0, 6), "points.cwl", fake_points)
    assert s2.write_mesh(repo, version, fields[0][1][0], registry)
    s2.append_cycles(repo, version, "fields.cwl", fields, registry, workers=1)
    s2.append_cycles(repo, version, "points.cwl", points, registry, workers=1)
    store = _reader(local_config, "test/stofs_vf.icechunk", config, creds)
    rows = s2.verify(store, version, samples=2, width=NODES, source_root=f"file://{src}/")
    checked = {r["var"] for r in rows}
    assert {"x", "depth", "element", "zeta", "valid_time", "station_name", "station_x"} <= checked

    writer = icechunk.Repository.open(
        local_config.icechunk_storage("test/stofs_vf.icechunk"),
        config=config,
        authorize_virtual_chunk_access=creds,
    )
    session = writer.writable_session("main")
    array = zarr.open_array(session.store, path="fields_cwl/e1/zeta", mode="r+")
    original = array[0]
    array[0] = original + 1.0
    session.commit("corrupt one cycle")
    store = _reader(local_config, "test/stofs_vf.icechunk", config, creds)
    rows = s2.readback(store, version, samples=2, width=NODES, source_root=f"file://{src}/")
    bad = [r for r in rows if r["max_abs_diff"] != 0]
    assert bad and all(r["group"] == "fields_cwl/e1" and r["var"] == "zeta" for r in bad)
    with pytest.raises(s2.VerifyFailed):
        s2.verify(store, version, samples=2, width=NODES, source_root=f"file://{src}/")

    session = writer.writable_session("main")
    array = zarr.open_array(session.store, path="fields_cwl/e1/zeta", mode="r+")
    array[0] = original
    array[1] = np.nan
    session.commit("a cycle lost in the store")
    store = _reader(local_config, "test/stofs_vf.icechunk", config, creds)
    rows = s2.readback(store, version, samples=2, width=NODES, source_root=f"file://{src}/")
    bad = [r for r in rows if r["max_abs_diff"] != 0]
    assert [(r["var"], r["init_time"], r["max_abs_diff"]) for r in bad] == [
        ("zeta", "2026-12-26T06:00", float("inf"))
    ]


def test_mesh_comes_from_the_first_file_with_the_whole_mesh(source, local_config):
    """A file with node positions only (ESTOFS v2's fields.cwl) is passed over."""
    src, registry, config, creds = source
    version = _version()
    bare, full = src / "bare.nc", src / "full.nc"
    fake_fields(full, s2.init_time(DAY, "00"), 0)
    xr.open_dataset(full).drop_vars(["depth", "element"]).to_netcdf(bare)
    repo = local_config.icechunk_repo("test/stofs_mf.icechunk", config=config)
    with pytest.raises(s2.StructureMismatch, match="holds the mesh"):
        s2.write_mesh(repo, version, [f"file://{bare}"], registry)
    assert s2.write_mesh(repo, version, [f"file://{bare}", f"file://{full}"], registry)
    store = _reader(local_config, "test/stofs_mf.icechunk", config, creds)
    mesh = xr.open_zarr(store, group="mesh", consolidated=False)
    assert mesh.attrs["mesh_source"] == f"file://{full}"
    assert {"x", "y", "depth", "element"} <= set(mesh.variables)


def test_a_moved_mesh_under_the_same_node_count_is_refused(source, local_config):
    """A new encoding whose node positions differ from the stored mesh is not appended."""
    import h5py

    src, registry, config, creds = source
    version = _version()
    repo = local_config.icechunk_repo("test/stofs_mm.icechunk", config=config)
    c00, c06 = _cycle_files(src, (0, 6))
    assert s2.write_mesh(repo, version, c00[1][0], registry)
    assert s2.append_cycles(repo, version, "fields.cwl", [c00], registry, workers=1) == 1
    path = c06[1][0].removeprefix("file://")
    fake_fields(path, c06[0], 1, steps=3)
    with h5py.File(path, "r+") as f:
        f["x"][0] = f["x"][0] + 1.0
    with pytest.raises(s2.StructureMismatch, match="node positions"):
        s2.append_cycles(repo, version, "fields.cwl", [c06], registry, workers=1)


def test_compact_station_positions_are_refused(source, local_config):
    """Station x/y are read through VirtualiZarr, so a compact copy is refused."""
    src, registry, config, creds = source
    version = _version(("points.cwl",))
    classic, hdf5 = src / "p.nc", src / "p4.nc"
    fake_points(classic, s2.init_time(DAY, "00"), 0)
    xr.open_dataset(classic).load().to_netcdf(hdf5)
    _compact_any(hdf5, "x")
    assert s2.compact_datasets(f"file://{hdf5}") == ["x"]
    repo = local_config.icechunk_repo("test/stofs_cp.icechunk", config=config)
    cycle = [(s2.init_time(DAY, "00"), (f"file://{hdf5}",))]
    with pytest.raises(s2.CompactDataset, match="x"):
        s2.append_cycles(repo, version, "points.cwl", cycle, registry, workers=1)
    assert s2._never_read("fields.cwl") >= {"x", "y"} and not s2._never_read("points.cwl")


def test_a_compact_dataset_mid_encoding_is_caught_per_cycle(source, local_config):
    """A cycle whose data variable turns compact is refused even within one encoding."""
    src, registry, config, creds = source
    version = _version()
    repo = local_config.icechunk_repo("test/stofs_cc.icechunk", config=config)
    _store_mesh(repo, version, src, registry)
    c00, c06 = _cycle_files(src, (0, 6))
    assert s2.append_cycles(repo, version, "fields.cwl", [c00], registry, workers=1) == 1
    _compact_any(c06[1][0].removeprefix("file://"), "zeta")
    with pytest.raises(s2.CompactDataset, match="zeta"):
        s2.append_cycles(repo, version, "fields.cwl", [c06], registry, workers=1)


def test_a_mesh_moving_within_an_encoding_is_refused(source, local_config):
    """Every fields cycle's first and last node positions are compared with the mesh."""
    import h5py

    src, registry, config, creds = source
    version = _version()
    repo = local_config.icechunk_repo("test/stofs_mw.icechunk", config=config)
    c00, c06 = _cycle_files(src, (0, 6))
    assert s2.write_mesh(repo, version, c00[1][0], registry)
    assert s2.append_cycles(repo, version, "fields.cwl", [c00], registry, workers=1) == 1
    with h5py.File(c06[1][0].removeprefix("file://"), "r+") as f:
        f["x"][NODES - 1] = f["x"][NODES - 1] + 1.0
    with pytest.raises(s2.StructureMismatch, match="node positions"):
        s2.append_cycles(repo, version, "fields.cwl", [c06], registry, workers=1)


def test_diff_counts_nan_against_a_value_as_a_mismatch():
    """A NaN in the store where the source has a value fails the comparison."""
    assert s2._diff(np.array([1.0, np.nan]), np.array([1.0, np.nan])) == 0
    assert s2._diff(np.array([1.0, np.nan]), np.array([1.0, 2.0])) == float("inf")
    assert s2._diff(np.array([1.0, 2.0]), np.array([1.0, np.nan])) == float("inf")
    assert s2._diff(np.array([1.0, 2.5]), np.array([1.0, 2.0])) == 0.5


def test_a_file_without_time_is_refused_clearly():
    """A non-maximum file with no time variable raises a clear error."""
    ds = xr.Dataset({"zeta": (("node",), np.zeros(3))})
    with pytest.raises(s2.StructureMismatch, match="no time"):
        s2.cycle_dataset(ds, "fields.cwl", s2.init_time(DAY, "00"))


def test_a_source_changed_after_the_write_fails_to_read(source, local_config):
    """References carry the write time as their checksum; a newer source object raises."""
    import os
    import time

    src, registry, config, creds = source
    version = _version()
    repo = local_config.icechunk_repo("test/stofs_ck.icechunk", config=config)
    _store_mesh(repo, version, src, registry)
    (c00,) = _cycle_files(src, (0,))
    assert s2.append_cycles(repo, version, "fields.cwl", [c00], registry, workers=1) == 1
    store = _reader(local_config, "test/stofs_ck.icechunk", config, creds)
    got = xr.open_zarr(store, group="fields_cwl/e1", consolidated=False)
    assert np.isfinite(got.zeta.values).any()
    later = time.time() + 120
    os.utime(c00[1][0].removeprefix("file://"), (later, later))
    store = _reader(local_config, "test/stofs_ck.icechunk", config, creds)
    got = xr.open_zarr(store, group="fields_cwl/e1", consolidated=False)
    with pytest.raises(Exception, match="checksum"):
        got.zeta.values


def test_a_source_changed_between_listing_and_writing_fails_to_read(source, local_config):
    """With ``listed_at``, a file modified after the listing but before the write is caught."""
    import datetime
    import os
    import time

    src, registry, config, creds = source
    version = _version()
    repo = local_config.icechunk_repo("test/stofs_ck2.icechunk", config=config)
    _store_mesh(repo, version, src, registry)
    (c00,) = _cycle_files(src, (0,))
    now = time.time()
    listed_at = datetime.datetime.fromtimestamp(int(now) - 60, datetime.timezone.utc)
    changed = now - 30  # after the listing, before the write
    os.utime(c00[1][0].removeprefix("file://"), (changed, changed))
    written = s2.append_cycles(
        repo, version, "fields.cwl", [c00], registry, workers=1, listed_at=listed_at
    )
    assert written == 1
    store = _reader(local_config, "test/stofs_ck2.icechunk", config, creds)
    got = xr.open_zarr(store, group="fields_cwl/e1", consolidated=False)
    with pytest.raises(Exception, match="checksum"):
        got.zeta.values


def test_verify_compares_fill_values_raw(source, local_config):
    """Fill values read back as the source's raw values, not as NaN against a value."""
    src, registry, config, creds = source
    version = _version()

    def filled(path, init, seed):
        fake_fields(path, init, seed)
        ds = xr.load_dataset(path)
        ds.to_netcdf(path, encoding={"zeta": {"_FillValue": -99999.0}})

    repo = local_config.icechunk_repo("test/stofs_fill.icechunk", config=config)
    fields = _cycle_files(src, (0, 6), maker=filled)
    assert s2.write_mesh(repo, version, fields[0][1][0], registry)
    s2.append_cycles(repo, version, "fields.cwl", fields, registry, workers=1)
    store = _reader(local_config, "test/stofs_fill.icechunk", config, creds)
    got = xr.open_zarr(store, group="fields_cwl/e1", consolidated=False)
    assert np.isnan(got.zeta.isel(node=0).values).all()
    rows = s2.verify(store, version, samples=2, width=NODES, source_root=f"file://{src}/")
    assert "zeta" in {r["var"] for r in rows}


def test_station_positions_turning_compact_in_a_later_cycle_are_refused(source, local_config):
    """The compact check runs on every cycle, so loaded x/y gone compact later is caught."""
    src, registry, config, creds = source
    version = _version(("points.cwl",))
    cycles = []
    for i, hour in enumerate((0, 6)):
        classic, hdf5 = src / f"p{hour}.nc", src / f"p{hour}_4.nc"
        fake_points(classic, s2.init_time(DAY, f"{hour:02d}"), i)
        ds = xr.open_dataset(classic).load()
        # stations on the meridian: compact x read as zeros would not even change the
        # station digest, so only the per-cycle compact check can catch it
        ds["x"][:] = 0.0
        ds.to_netcdf(hdf5)
        cycles.append((s2.init_time(DAY, f"{hour:02d}"), (f"file://{hdf5}",)))
    repo = local_config.icechunk_repo("test/stofs_cl.icechunk", config=config)
    assert s2.append_cycles(repo, version, "points.cwl", cycles[:1], registry, workers=1) == 1
    _compact_any(cycles[1][1][0].removeprefix("file://"), "x")
    with pytest.raises(s2.CompactDataset, match="x"):
        s2.append_cycles(repo, version, "points.cwl", cycles, registry, workers=1)


def test_a_moved_middle_of_the_mesh_is_refused(source, local_config, monkeypatch):
    """The per-cycle mesh sample reaches past the ends of the node axis."""
    import h5py

    monkeypatch.setattr(s2, "MESH_SAMPLE", 1)
    monkeypatch.setattr(s2, "MESH_WINDOWS", 1)
    monkeypatch.setattr(s2, "MESH_WINDOW", NODES - 2)  # always covers nodes 2 .. NODES - 3
    src, registry, config, creds = source
    version = _version()
    repo = local_config.icechunk_repo("test/stofs_mm.icechunk", config=config)
    c00, c06 = _cycle_files(src, (0, 6))
    assert s2.write_mesh(repo, version, c00[1][0], registry)
    assert s2.append_cycles(repo, version, "fields.cwl", [c00], registry, workers=1) == 1
    with h5py.File(c06[1][0].removeprefix("file://"), "r+") as f:
        f["x"][NODES // 2] = f["x"][NODES // 2] + 1.0
    with pytest.raises(s2.StructureMismatch, match="node positions"):
        s2.append_cycles(repo, version, "fields.cwl", [c06], registry, workers=1)


def test_fields_without_a_stored_mesh_are_refused(source, local_config):
    """Without a stored mesh there is nothing to check node positions against."""
    src, registry, config, creds = source
    version = _version()
    repo = local_config.icechunk_repo("test/stofs_nm.icechunk", config=config)
    (c00,) = _cycle_files(src, (0,))
    with pytest.raises(s2.StructureMismatch, match="no stored mesh"):
        s2.append_cycles(repo, version, "fields.cwl", [c00], registry, workers=1)


def test_listing_time_covers_the_newest_listed_object():
    """An object newer than the stamp (published while listing) raises the checksum time."""
    version = s2.version_named("estofs_global_v2")
    newest = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(seconds=40)

    class FS:
        def ls(self, path, detail=False):
            if path.endswith("estofs.20220101"):
                return [
                    {"name": f"{path}/estofs.t00z.fields.cwl.nc", "LastModified": newest},
                    {"name": f"{path}/estofs.t00z.points.cwl.nc", "LastModified": newest},
                ]
            raise FileNotFoundError(path)

    day = datetime.date(2022, 1, 1)
    listing = s2.list_cycles(version, day, day, fs=FS())
    assert listing.listed_at >= newest and listing.listed_at.microsecond == 0
