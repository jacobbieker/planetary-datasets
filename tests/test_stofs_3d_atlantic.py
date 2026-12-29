"""Offline tests for the STOFS-3D-Atlantic virtual stores, on tiny files shaped like NOAA's."""

from __future__ import annotations

import datetime
import json

import h5py
import icechunk
import numpy as np
import pytest
import xarray as xr
import zarr

from planetary_datasets.providers.virtualized import stofs_3d_atlantic as s3

NODES = 12
LAYERS = 4
STATIONS = 3
DAY = datetime.date(2026, 12, 20)
KEY = "STOFS-3D-Atl/stofs_3d_atl.{day}/stofs_3d_atl.t12z.{name}"


def day_of(offset: int) -> datetime.date:
    """The day ``offset`` days after the first test day."""
    return DAY + datetime.timedelta(days=offset)


def fake_mesh(rng, faces: int = 5) -> dict:
    """Grid variables as SCHISM writes them."""
    return {
        "SCHISM_hgrid_node_x": (("nSCHISM_hgrid_node",), rng.uniform(-90, -60, NODES)),
        "SCHISM_hgrid_node_y": (("nSCHISM_hgrid_node",), rng.uniform(20, 45, NODES)),
        "depth": (("nSCHISM_hgrid_node",), rng.uniform(0, 500, NODES).astype("f4")),
        "SCHISM_hgrid_face_nodes": (
            ("nSCHISM_hgrid_face", "nMaxSCHISM_hgrid_face_nodes"),
            rng.integers(1, NODES, (faces, 4)).astype("int32"),
        ),
    }


def times(offset: int, start_hour: int, steps: int) -> np.ndarray:
    """Output times: hourly from ``start_hour`` after the previous day's 12z."""
    base = np.datetime64(f"{day_of(offset).isoformat()}T12:00", "ns") - np.timedelta64(24, "h")
    return base + (start_hour + np.arange(steps)) * np.timedelta64(1, "h")


def fake_field(path, offset: int, start: int, steps: int, seed: int, chunks=(1, 6, 2)) -> None:
    """A 3-D field file piece (``temperature``) on the fake mesh, gzip HDF5."""
    rng = np.random.default_rng(seed)
    data = rng.normal(10, 3, (steps, NODES, LAYERS)).astype("f4")
    ds = xr.Dataset(
        {
            "temperature": (("time", "nSCHISM_hgrid_node", "nSCHISM_vgrid_layers"), data),
            **fake_mesh(np.random.default_rng(0)),
        },
        coords={"time": times(offset, start, steps)},
    )
    ds.time.encoding.update({"units": f"seconds since {day_of(offset - 1)} 12:00:00"})
    ds.to_netcdf(
        path, encoding={"temperature": {"zlib": True, "chunksizes": chunks}}, engine="netcdf4"
    )


def fake_points(path, offset: int, seed: int, names=("A", "B", "C"), steps: int = 5) -> None:
    """A ``points.*`` file: station series with an HDF5 station table."""
    rng = np.random.default_rng(seed)
    chars = np.array([list(n.ljust(8)) for n in names], dtype="S1")
    chars[0] = list("A" * 8)
    ds = xr.Dataset(
        {
            "zeta": (("time", "station"), rng.normal(0, 1, (steps, STATIONS))),
            "station_name": (("station", "namelen"), chars),
            "x": (("station",), np.arange(STATIONS, dtype="f8") - 70),
            "y": (("station",), np.arange(STATIONS, dtype="f8") + 30),
        },
        coords={"time": times(offset, 0, steps)},
    )
    ds.time.encoding.update({"units": f"seconds since {day_of(offset - 1)} 12:00:00"})
    ds.to_netcdf(path, engine="netcdf4")


def fake_profile(
    path, offset: int, start: int, steps: int, seed: int, layers: int = LAYERS
) -> None:
    """A classic-netCDF station profile (``station.profile``)."""
    rng = np.random.default_rng(seed)
    chars = np.array([list(n.ljust(8)) for n in ("A", "B", "C")], dtype="S1")
    ds = xr.Dataset(
        {
            "temperature": (
                ("time", "station", "siglay"),
                rng.normal(0, 1, (steps, STATIONS, layers)).astype("f4"),
            ),
            "station_name": (("station", "namelen"), chars),
            "lon": (("station",), np.arange(STATIONS, dtype="f4") - 70),
            "lat": (("station",), np.arange(STATIONS, dtype="f4") + 30),
            "depth": (("station",), np.arange(STATIONS, dtype="f4") + 5),
        },
        coords={"time": times(offset, start, steps)},
    )
    ds.time.encoding.update({"units": f"seconds since {day_of(offset - 1)} 12:00:00"})
    ds.to_netcdf(path, format="NETCDF3_CLASSIC", unlimited_dims=["time"])


def fake_max(path, offset: int, seed: int) -> None:
    """A ``fields.cwl.maxele`` file: per-node maxima and its two-time window."""
    rng = np.random.default_rng(seed)
    ds = xr.Dataset(
        {
            "zeta_max": (("node",), rng.normal(0, 1, NODES).astype("f4")),
            "x": (("node",), rng.uniform(-90, -60, NODES)),
            "y": (("node",), rng.uniform(20, 45, NODES)),
            "depth": (("node",), rng.uniform(0, 500, NODES).astype("f4")),
        },
        coords={"time": times(offset, 1, 2)},
    )
    ds.time.encoding.update({"units": f"seconds since {day_of(offset - 1)} 12:00:00"})
    ds.to_netcdf(path, engine="netcdf4")


def version_of(*kinds: s3.Kind, nodes: int = NODES, last=None) -> s3.Version:
    """A test version over ``kinds``."""
    return s3.Version("t", DAY, last, nodes, LAYERS, kinds, "test model")


TEMPERATURE = s3.Kind("fields.temperature", ("fields.temperature_a.nc", "fields.temperature_b.nc"))


@pytest.fixture
def source(tmp_path):
    """A local bucket, with its registry and the repository config reading it."""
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


def put(src, offset: int, name: str):
    """Path of source file ``name`` of the cycle at day offset ``offset`` (folder created)."""
    path = src / KEY.format(day=day_of(offset).strftime("%Y%m%d"), name=name)
    path.parent.mkdir(parents=True, exist_ok=True)
    return path


def cycle_field(src, offset: int, seed: int | None = None, chunks=(1, 6, 2)):
    """Write both pieces of a 3-D cycle; returns ``(init_time, (url, url))``."""
    urls = []
    for k, name in enumerate(TEMPERATURE.files):
        path = put(src, offset, name)
        fake_field(path, offset, k * 2, 2, (seed if seed is not None else offset) + k, chunks)
        urls.append(f"file://{path}")
    return s3.init_time(day_of(offset)), tuple(urls)


def _reader(local_config, prefix, config, creds):
    repo = icechunk.Repository.open(
        local_config.icechunk_storage(prefix), config=config, authorize_virtual_chunk_access=creds
    )
    return repo.readonly_session("main").store


def test_fields_join_pieces_and_match_source(source, local_config):
    """Pieces of one cycle join along step; values, valid times and the mesh match the files."""
    src, registry, config, creds = source
    version = version_of(TEMPERATURE)
    cycles = [cycle_field(src, k) for k in range(3)]
    repo = local_config.icechunk_repo("t/s3d.icechunk", config=config)

    assert s3.write_mesh(repo, version, cycles[0][1][0], registry, kind="fields.temperature")
    assert not s3.write_mesh(repo, version, cycles[1][1][0], registry, kind="fields.temperature")
    assert s3.append_cycles(repo, version, "fields.temperature", cycles[:2], registry, 1) == 2
    assert s3.append_cycles(repo, version, "fields.temperature", cycles, registry, 1) == 1
    assert s3.append_cycles(repo, version, "fields.temperature", cycles, registry, 1) == 0

    store = _reader(local_config, "t/s3d.icechunk", config, creds)
    got = xr.open_zarr(store, group="fields_temperature/e1", consolidated=False)
    assert dict(got.temperature.sizes) == {
        "init_time": 3,
        "step": 4,
        "node": NODES,
        "layer": LAYERS,
    }
    assert list(got.init_time.values) == [c[0] for c in cycles]
    assert json.loads(got.attrs["structure"])["temperature"]["chunks"] == [1, 6, 2]
    for i, (_, urls) in enumerate(cycles):
        want = xr.concat(
            [xr.open_dataset(u.removeprefix("file://"), mask_and_scale=False) for u in urls],
            "time",
        )
        np.testing.assert_array_equal(got.temperature.isel(init_time=i).values, want.temperature)
        np.testing.assert_array_equal(got.valid_time.isel(init_time=i).values, want.time.values)
    assert got.valid_time.encoding["_FillValue"] == np.iinfo("int64").min
    mesh = xr.open_zarr(store, group="mesh", consolidated=False)
    want = xr.open_dataset(cycles[0][1][0].removeprefix("file://"))
    np.testing.assert_array_equal(mesh.SCHISM_hgrid_node_x.values, want.SCHISM_hgrid_node_x)
    assert mesh.SCHISM_hgrid_face_nodes.dims == ("face", "face_vertex")


def test_mesh_mismatch_node_count_and_outside_version_raise(source, local_config):
    """A different grid, node count or a cycle outside the version is refused."""
    src, registry, config, creds = source
    version = version_of(TEMPERATURE)
    cycles = [cycle_field(src, k) for k in range(2)]
    repo = local_config.icechunk_repo("t/s3d_m.icechunk", config=config)
    s3.write_mesh(repo, version, cycles[0][1][0], registry, kind="fields.temperature")

    other = put(src, 5, "x.nc")
    fake_field(other, 5, 0, 2, 1)
    changed = xr.open_dataset(other).load()
    changed["SCHISM_hgrid_node_x"] = changed["SCHISM_hgrid_node_x"] + 1.0
    other2 = put(src, 6, "x.nc")
    changed.to_netcdf(other2)
    with pytest.raises(ValueError, match="grid differs"):
        s3.write_mesh(repo, version, f"file://{other2}", registry, kind="fields.temperature")

    wrong = version_of(TEMPERATURE, nodes=NODES + 1)
    repo2 = local_config.icechunk_repo("t/s3d_n.icechunk", config=config)
    with pytest.raises(ValueError, match="nodes"):
        s3.append_cycles(repo2, wrong, "fields.temperature", cycles[:1], registry, 1)
    early = version_of(TEMPERATURE, last=day_of(0))
    with pytest.raises(ValueError, match="outside"):
        s3.append_cycles(repo2, early, "fields.temperature", cycles, registry, 1)


def test_changed_encoding_starts_a_group_and_late_cycles_never_reorder(source, local_config):
    """New chunking starts e2; a cycle behind the tail goes to ``late`` in its own commit."""
    src, registry, config, creds = source
    version = version_of(TEMPERATURE)
    repo = local_config.icechunk_repo("t/s3d_e.icechunk", config=config)
    c0, c1, c2, c3 = (cycle_field(src, k) for k in range(4))
    c2 = cycle_field(src, 2, chunks=(1, 12, 4))
    assert s3.append_cycles(repo, version, "fields.temperature", [c0, c3], registry, 1) == 2
    before = len(list(repo.ancestry(branch="main")))
    assert s3.append_cycles(repo, version, "fields.temperature", [c0, c1, c2, c3], registry, 1) == 2
    assert len(list(repo.ancestry(branch="main"))) == before + 1
    assert s3.append_cycles(repo, version, "fields.temperature", [c1, c2], registry, 1) == 0

    store = _reader(local_config, "t/s3d_e.icechunk", config, creds)
    parts = s3.open_parts(store, "fields.temperature")
    assert [p for p, _ in parts] == [
        "fields_temperature/e1",
        "fields_temperature/late/e1",
        "fields_temperature/late/e2",
    ]
    main = parts[0][1]
    assert list(main.init_time.values) == [c0[0], c3[0]]
    assert [list(ds.init_time.values) for _, ds in parts[1:]] == [[c1[0]], [c2[0]]]
    assert json.loads(parts[2][1].attrs["structure"])["temperature"]["chunks"] == [1, 12, 4]
    joined = s3.join_parts([ds for _, ds in parts])
    assert list(joined.init_time.values) == [c[0] for c in (c0, c1, c2, c3)]
    assert (np.diff(joined.init_time.values).astype("i8") > 0).all()
    with pytest.raises(ValueError, match="strictly increasing"):
        s3.join_parts([main, main])

    c4 = cycle_field(src, 4, chunks=(1, 12, 4))
    s3.append_cycles(repo, version, "fields.temperature", [c4], registry, 1)
    store = _reader(local_config, "t/s3d_e.icechunk", config, creds)
    root = zarr.open_group(store, path="fields_temperature", mode="r")
    assert [e["group"] for e in json.loads(root.attrs["encodings"])] == ["e1", "e2"]


def test_points_profiles_stations_skips_and_maxima(source, local_config):
    """Station tables per encoding, one skip entry per cycle, classic netCDF, maxima axes."""
    src, registry, config, creds = source
    points = s3.Kind("points.cwl", ("points.cwl.nc",))
    profile = s3.Kind("station.profile", ("ncast.station.profile.nc", "fcast.station.profile.nc"))
    maxima = s3.Kind("fields.cwl.maxele", ("fields.cwl.maxele.nc",))
    version = version_of(points, profile, maxima)
    repo = local_config.icechunk_repo("t/s3d_p.icechunk", config=config)

    def points_cycle(offset, names=("A", "B", "C")):
        path = put(src, offset, "points.cwl.nc")
        fake_points(path, offset, offset, names)
        return s3.init_time(day_of(offset)), (f"file://{path}",)

    p = [points_cycle(0), points_cycle(1), points_cycle(2, ("A", "B", "D"))]
    gap = [{"init_time": "2026-12-23T12:00", "reason": "file missing", "missing": ["x"]}]
    assert s3.append_cycles(repo, version, "points.cwl", p, registry, 1, skipped=gap) == 3
    assert s3.append_cycles(repo, version, "points.cwl", [], registry, 1, skipped=gap) == 0
    again = [{**gap[0], "reason": "file missing again"}]
    s3.append_cycles(repo, version, "points.cwl", [], registry, 1, skipped=again)

    profiles = []
    for k in range(2):
        urls = []
        for name, start, steps in (("ncast", 0, 2), ("fcast", 2, 3)):
            path = put(src, k, f"{name}.station.profile.nc")
            fake_profile(path, k, start, steps, k)
            urls.append(f"file://{path}")
        profiles.append((s3.init_time(day_of(k)), tuple(urls)))
    assert s3.append_cycles(repo, version, "station.profile", profiles, registry, 1) == 2
    path = put(src, 0, "fields.cwl.maxele.nc")
    fake_max(path, 0, 0)
    maxc = [(s3.init_time(day_of(0)), (f"file://{path}",))]
    assert s3.append_cycles(repo, version, "fields.cwl.maxele", maxc, registry, 1) == 1

    store = _reader(local_config, "t/s3d_p.icechunk", config, creds)
    (p1, e1), (p2, e2) = s3.open_parts(store, "points.cwl")
    assert (p1, p2) == ("points_cwl/e1", "points_cwl/e2")
    assert list(e1.station_name.values) == ["AAAAAAAA", "B", "C"]
    assert list(e2.station_name.values) == ["AAAAAAAA", "B", "D"]
    root = zarr.open_group(store, path="points_cwl", mode="r")
    (entry,) = json.loads(root.attrs["skipped_cycles"])
    assert entry["reason"] == "file missing again"
    assert [p["reason"] for p in entry["previous"]] == ["file missing"]
    with pytest.raises(ValueError, match="station tables differ"):
        s3.join_parts([e1, e2], "points.cwl")
    for i, (_, urls) in enumerate(p[:2]):
        want = xr.open_dataset(urls[0].removeprefix("file://"), mask_and_scale=False)
        np.testing.assert_array_equal(e1.zeta.isel(init_time=i).values, want.zeta.values)

    ((_, prof),) = s3.open_parts(store, "station.profile")
    assert dict(prof.temperature.sizes) == {
        "init_time": 2,
        "step": 5,
        "station": STATIONS,
        "layer": LAYERS,
    }
    assert {"station_depth", "valid_time"} <= set(prof.coords)
    ((_, top),) = s3.open_parts(store, "fields.cwl.maxele")
    assert dict(top.zeta_max.sizes) == {"init_time": 1, "node": NODES}
    assert dict(top.window_time.sizes) == {"init_time": 1, "bound": 2}


def _populate(source, local_config, name):
    src, registry, config, creds = source
    points = s3.Kind("points.cwl", ("points.cwl.nc",))
    version = version_of(TEMPERATURE, points)
    repo = local_config.icechunk_repo(name, config=config)
    cycles = [cycle_field(src, k) for k in range(2)]
    s3.write_mesh(repo, version, cycles[0][1][0], registry, kind="fields.temperature")
    s3.append_cycles(repo, version, "fields.temperature", cycles, registry, 1)
    pts = []
    for k in range(2):
        path = put(src, k, "points.cwl.nc")
        fake_points(path, k, k)
        pts.append((s3.init_time(day_of(k)), (f"file://{path}",)))
    s3.append_cycles(repo, version, "points.cwl", pts, registry, 1)
    return version, _reader(local_config, name, config, creds), src


def test_readback_zero_difference_and_detects_corruption(source, local_config, monkeypatch):
    """Readback covers values, valid_time, stations and the mesh; a bad value is flagged."""
    version, store, src = _populate(source, local_config, "t/s3d_r.icechunk")

    def url(key):
        return f"file://{src}/{key}"

    records = s3.readback(store, version, samples=2, width=8, source_url=url)
    summary = s3.summarize(records)
    assert summary["differences"] == 0 and summary["max_abs_diff"] == 0
    seen = {r["var"] for r in records}
    assert {"temperature", "zeta", "valid_time", "stations", "SCHISM_hgrid_node_x"} <= seen
    assert {r["group"] for r in records} >= {"fields_temperature/e1", "points_cwl/e1", "mesh"}

    real = s3._read_direct
    monkeypatch.setattr(
        s3,
        "_read_direct",
        lambda u, v, i: (lambda r: (r[0], None if r[1] is None else r[1] + 1.0))(real(u, v, i)),
    )
    bad = s3.readback(store, version, samples=1, width=8, source_url=url)
    flagged = {r["var"] for r in bad if r["max_abs_diff"] > 0}
    assert {"temperature", "zeta", "SCHISM_hgrid_node_x"} <= flagged
    monkeypatch.setattr(s3, "_read_direct", real)

    real_time = s3._read_time
    monkeypatch.setattr(s3, "_read_time", lambda u: real_time(u) + np.timedelta64(1, "s"))
    odd = s3.readback(store, version, samples=1, width=8, source_url=url)
    assert any(r["var"] == "valid_time" and r["max_abs_diff"] > 0 for r in odd)
    monkeypatch.setattr(s3, "_read_time", real_time)

    real_names = s3.station_table
    calls = []

    def shifted(ds):
        table = real_names(ds)
        calls.append(1)
        return table.assign(station_x=table.station_x + len(calls) % 2)

    monkeypatch.setattr(s3, "station_table", shifted)
    moved = s3.readback(store, version, samples=1, width=8, source_url=url, kinds=["points.cwl"])
    assert any(r["var"] == "stations" and r["max_abs_diff"] > 0 for r in moved)


def test_list_cycles_versions_and_kinds():
    """Listing records missing days, skipped cycles and unknown files; versions tile time."""
    v2 = s3.version_named("stofs_3d_atlantic_v3")
    day = datetime.date(2026, 12, 20)
    folder = f"{s3.BUCKET}/{s3.ROOT}/stofs_3d_atl.20261220"
    names = [
        f"stofs_3d_atl.t12z.{f}"
        for k in v2.kinds
        for f in k.files
        if k.name not in ("points.cwl", "points.autoval.cwl")
    ]
    names += ["schout_adcirc_20261220.nc", "stofs_3d_atl.t12z.conus.east.f001.grib2"]
    names += ["stofs_3d_atl.t12z.points.autoval.cwl.nc.pid1.ncks.tmp", "x.t12z.other.nc"]

    class FS:
        def ls(self, path, detail=False):
            if path == folder:
                return [f"{path}/{n}" for n in names]
            raise FileNotFoundError(path)

    listing = s3.list_cycles(v2, day, day + datetime.timedelta(days=1), fs=FS())
    assert listing.missing_days == ["2026-12-21"]
    assert len(listing.complete["fields.temperature"]) == 1
    assert len(listing.complete["fields.verticalVelocity"]) == 1
    (gap,) = listing.skipped["points.cwl"]
    assert gap["init_time"] == "2026-12-20T12:00" and gap["missing"] == ["points.cwl.nc"]
    assert listing.skipped["points.autoval.cwl"][0]["reason"] == "optional file absent"
    assert "points.autoval.cwl.nc.pid1.ncks.tmp" in listing.unknown
    assert all("schout" not in k for k in listing.unknown)

    old = datetime.date(2026, 8, 1)
    pre = s3.list_cycles(v2, old, old, fs=type("F", (), {"ls": lambda s, p, detail=False: []})())
    assert pre.skipped["fields.diffusivity"] == []

    for older, newer in zip(s3.VERSIONS, s3.VERSIONS[1:]):
        assert (newer.first - older.last).days == 1 and older.nodes != newer.nodes
        assert s3.init_time(older.last) < s3.init_time(newer.first)
    v1 = s3.VERSIONS[0]
    assert "fields.diffusivity" not in s3.version_named("stofs_3d_atlantic_v2").kind_names
    assert (
        len(v2.kind("fields.temperature").files) == 10
        and len(v1.kind("fields.temperature").files) == 3
    )
    assert len({v.store_prefix for v in s3.VERSIONS}) == 3
    assert all(v.store_prefix.startswith("bkr/marine/") for v in s3.VERSIONS)
    assert s3.group_name("fields.cwl.maxele") == "fields_cwl_maxele"


def test_retries_fail_fast_and_compact_datasets(tmp_path, monkeypatch):
    """Only transient errors retry; 404 and conflicts raise at once; compact data is found."""
    from obstore.exceptions import GenericError, NotFoundError

    monkeypatch.setattr(s3.time, "sleep", lambda s: None)
    calls = []

    def flaky():
        calls.append(1)
        if len(calls) < 3:
            raise GenericError("HTTP error: 503 Service Unavailable")
        return "ok"

    assert s3._with_retries(flaky) == "ok" and len(calls) == 3
    for exc in (NotFoundError("404 not found"), ValueError("x")):
        count = []

        def fail(exc=exc):
            count.append(1)
            raise exc

        with pytest.raises(type(exc)):
            s3._with_retries(fail)
        assert len(count) == 1
    assert not s3._retryable(icechunk.ConflictError.__new__(icechunk.ConflictError))
    assert not s3._retryable(GenericError("HTTP error: 404 not found"))
    assert s3._retryable(GenericError("request timed out"))
    assert s3._retryable(GenericError("HTTP 429 slow down"))

    path = tmp_path / "compact.h5"
    with h5py.File(path, "w") as f:
        plist = h5py.h5p.create(h5py.h5p.DATASET_CREATE)
        plist.set_layout(h5py.h5d.COMPACT)
        space = h5py.h5s.create_simple((8,))
        h5py.h5d.create(f.id, b"small", h5py.h5t.IEEE_F64LE, space, plist)
        f.create_dataset("plain", data=np.arange(8.0))
    from obspec_utils.registry import ObjectStoreRegistry
    from obstore.store import LocalStore

    registry = ObjectStoreRegistry({f"file://{tmp_path}": LocalStore(str(tmp_path))})
    assert s3.compact_datasets(f"file://{path}", registry) == {"small": 64}
    monkeypatch.setattr(s3, "COMPACT_LIMIT", 8)
    with pytest.raises(ValueError, match="too large"):
        s3.open_file(f"file://{path}", "fields.x", registry)


def test_range_file_reads_like_the_file(tmp_path):
    """The block-cached reader returns the same bytes as the file, across blocks."""
    from obstore.store import LocalStore

    data = np.random.default_rng(0).bytes(5000)
    (tmp_path / "f.bin").write_bytes(data)
    reader = s3.RangeFile(LocalStore(str(tmp_path)), "f.bin", block=1024)
    assert reader.read(10) == data[:10]
    reader.seek(1000)
    assert reader.read(100) == data[1000:1100]
    reader.seek(-20, 2)
    assert reader.read() == data[-20:]
    reader.seek(0)
    buffer = bytearray(3000)
    assert reader.readinto(buffer) == 3000 and bytes(buffer) == data[:3000]


def test_a_source_changed_after_the_write_fails_to_read(source, local_config):
    """References carry the listing time as their checksum; a newer source object raises."""
    import os
    import time

    src, registry, config, creds = source
    version = version_of(TEMPERATURE)
    repo = local_config.icechunk_repo("t/s3d_ck.icechunk", config=config)
    cycle = cycle_field(src, 0)
    time.sleep(1.1)
    listed = datetime.datetime.now(datetime.timezone.utc).replace(microsecond=0)
    assert (
        s3.append_cycles(
            repo, version, "fields.temperature", [cycle], registry, 1, [], None, listed
        )
        == 1
    )
    store = _reader(local_config, "t/s3d_ck.icechunk", config, creds)
    got = xr.open_zarr(store, group="fields_temperature/e1", consolidated=False)
    assert np.isfinite(got.temperature.values).any()
    later = time.time() + 120
    for url in cycle[1]:
        os.utime(url.removeprefix("file://"), (later, later))
    store = _reader(local_config, "t/s3d_ck.icechunk", config, creds)
    got = xr.open_zarr(store, group="fields_temperature/e1", consolidated=False)
    with pytest.raises(Exception, match="checksum"):
        got.temperature.values


def test_readback_compares_fill_values_raw(source, local_config):
    """A source fill value reads back as itself, not as NaN against a number."""
    src, registry, config, creds = source
    version = version_of(TEMPERATURE)
    repo = local_config.icechunk_repo("t/s3d_fill.icechunk", config=config)
    cycle = cycle_field(src, 0)
    for url in cycle[1]:
        path = url.removeprefix("file://")
        ds = xr.load_dataset(path, mask_and_scale=False)
        ds.temperature.attrs.pop("_FillValue", None)
        ds.temperature[:, 0, 0] = -99999.0
        ds.to_netcdf(
            path,
            encoding={
                "temperature": {"_FillValue": -99999.0, "zlib": True, "chunksizes": (1, 6, 2)}
            },
        )
    s3.write_mesh(repo, version, cycle[1][0], registry, kind="fields.temperature")
    s3.append_cycles(repo, version, "fields.temperature", [cycle], registry, 1)
    store = _reader(local_config, "t/s3d_fill.icechunk", config, creds)
    got = xr.open_zarr(store, group="fields_temperature/e1", consolidated=False)
    assert np.isnan(got.temperature.isel(node=0, layer=0).values).all()
    records = s3.readback(
        store, version, samples=1, width=NODES, source_url=lambda key: f"file://{src}/{key}"
    )
    assert s3.summarize(records)["differences"] == 0
    assert "temperature" in {r["var"] for r in records}


def test_diff_treats_nan_against_a_number_as_infinite():
    """A NaN on one side only is a difference; NaN on both sides, and equal numbers, are not."""
    assert s3._diff([1.0, np.nan], [1.0, 2.0]) == float("inf")
    assert s3._diff([1.0, 2.0], [1.0, np.nan]) == float("inf")
    assert s3._diff([1.0, np.nan], [1.0, np.nan]) == 0.0
    assert s3._diff([1.0, 2.5], [1.0, 2.0]) == 0.5
    assert s3._diff([1.0], [1.0, 2.0]) == float("inf")


def test_readback_flags_a_nan_where_the_source_has_a_number(source, local_config, monkeypatch):
    """The readback fails when the source read returns NaN against stored numbers."""
    version, store, src = _populate(source, local_config, "t/s3d_nan.icechunk")
    real = s3._read_direct

    def nan_source(url, var, index):
        n, values = real(url, var, index)
        if values is not None and var == "temperature":
            values = np.full(np.shape(values), np.nan)
        return n, values

    monkeypatch.setattr(s3, "_read_direct", nan_source)
    records = s3.readback(
        store, version, samples=1, width=8, source_url=lambda k: f"file://{src}/{k}"
    )
    assert any(r["var"] == "temperature" and r["max_abs_diff"] == float("inf") for r in records)


def test_profile_layer_count_is_guarded(source, local_config):
    """A station profile with other than the version's layer count is refused."""
    src, registry, config, creds = source
    profile = s3.Kind("station.profile", ("ncast.station.profile.nc",))
    version = version_of(profile)
    repo = local_config.icechunk_repo("t/s3d_layers.icechunk", config=config)
    path = put(src, 0, "ncast.station.profile.nc")
    fake_profile(path, 0, 0, 2, 0, layers=LAYERS + 1)
    cycle = [(s3.init_time(day_of(0)), (f"file://{path}",))]
    with pytest.raises(ValueError, match="layers"):
        s3.append_cycles(repo, version, "station.profile", cycle, registry, 1)


def test_a_skipped_cycle_written_later_is_marked_resolved_not_deleted(source, local_config):
    """The entry stays in ``skipped_cycles`` and gains ``resolved_by`` once the cycle is held."""
    src, registry, config, creds = source
    points = s3.Kind("points.cwl", ("points.cwl.nc",))
    version = version_of(points)
    repo = local_config.icechunk_repo("t/s3d_res.icechunk", config=config)

    def cycle(offset):
        path = put(src, offset, "points.cwl.nc")
        fake_points(path, offset, offset)
        return s3.init_time(day_of(offset)), (f"file://{path}",)

    gap = [
        {"init_time": "2026-12-21T12:00", "reason": "file missing", "missing": ["points.cwl.nc"]}
    ]
    c0, c1, c2 = cycle(0), cycle(1), cycle(2)
    s3.append_cycles(repo, version, "points.cwl", [c0, c2], registry, 1, skipped=gap)
    s3.append_cycles(repo, version, "points.cwl", [c0, c2], registry, 1, skipped=gap)
    assert s3.append_cycles(repo, version, "points.cwl", [c1], registry, 1) == 1
    store = _reader(local_config, "t/s3d_res.icechunk", config, creds)
    root = zarr.open_group(store, path="points_cwl", mode="r")
    (entry,) = json.loads(root.attrs["skipped_cycles"])
    assert entry["init_time"] == "2026-12-21T12:00" and entry["reason"] == "file missing"
    assert entry["resolved_by"]["init_time"] == "2026-12-21T12:00"
    assert "late" in [p.split("/")[1] for p, _ in s3.open_parts(store, "points.cwl") if "/" in p]


def test_resume_goes_back_for_a_kind_that_never_succeeded(source, local_config):
    """An empty required kind pulls the resume day back; an empty optional kind does not."""
    src, registry, config, creds = source
    points = s3.Kind("points.cwl", ("points.cwl.nc",))
    optional = s3.Kind("points.autoval.cwl", ("points.autoval.cwl.nc",), optional=True)
    version = version_of(TEMPERATURE, points, optional)
    repo = local_config.icechunk_repo("t/s3d_resume.icechunk", config=config)
    cycle = cycle_field(src, 3)
    s3.append_cycles(repo, version, "fields.temperature", [cycle], registry, 1)
    assert s3.resume_day(repo, version) == version.first
    forward = day_of(3)
    assert s3.resume_day(repo, version, first_start=forward) == forward
    only = version_of(TEMPERATURE, optional)
    assert s3.resume_day(repo, only) == day_of(3)


def test_compact_datasets_load_with_their_real_values(tmp_path):
    """VirtualiZarr loads a compact dataset as zeros; ``open_file`` returns the real values."""
    from obspec_utils.registry import ObjectStoreRegistry
    from obstore.store import LocalStore

    path = tmp_path / "compact.h5"
    with h5py.File(path, "w") as f:
        f.create_dataset("node", data=np.arange(6.0))
        f["node"].make_scale("node")
        plist = h5py.h5p.create(h5py.h5p.DATASET_CREATE)
        plist.set_layout(h5py.h5d.COMPACT)
        space = h5py.h5s.create_simple((6,))
        did = h5py.h5d.create(f.id, b"depth", h5py.h5t.IEEE_F64LE, space, plist)
        did.write(h5py.h5s.ALL, h5py.h5s.ALL, np.arange(6.0) + 10)
        f["depth"].dims[0].attach_scale(f["node"])
    registry = ObjectStoreRegistry({f"file://{tmp_path}": LocalStore(str(tmp_path))})
    ds = s3.open_file(f"file://{path}", "fields.x", registry)
    np.testing.assert_array_equal(ds["depth"].values, np.arange(6.0) + 10)


def test_source_clients_have_timeouts_and_listing_retries(monkeypatch):
    """The s3fs listing and the HTTPS filesystem carry timeouts; a 503 listing is retried."""
    import fsspec
    import s3fs
    from obstore.exceptions import GenericError

    monkeypatch.setattr(s3.time, "sleep", lambda s: None)
    seen = {}
    calls = []

    class FakeS3:
        def __init__(self, **kwargs):
            seen.update(kwargs)

        def ls(self, path, detail=False):
            calls.append(path)
            if len(calls) < 3:
                raise GenericError("HTTP error: 503 Service Unavailable")
            raise FileNotFoundError(path)

    monkeypatch.setattr(s3fs, "S3FileSystem", FakeS3)
    version = version_of(TEMPERATURE)
    day = DAY
    listing = s3.list_cycles(version, day, day)
    assert (
        seen["config_kwargs"]["connect_timeout"] > 0 and seen["config_kwargs"]["read_timeout"] > 0
    )
    assert seen["config_kwargs"]["retries"]["max_attempts"] > 1
    assert len(calls) == 3 and listing.missing_days == [day.isoformat()]

    got = {}
    monkeypatch.setattr(fsspec, "filesystem", lambda *a, **kw: got.update(kw) or object())
    monkeypatch.setattr(s3, "_FS", None)
    s3._source_fs()
    timeout = got["client_kwargs"]["timeout"]
    assert timeout.connect and timeout.sock_read


def test_permanent_errors_are_not_retried():
    """A truncated file or corrupt header fails at once instead of being retried."""
    assert not s3._retryable(OSError("truncated file: eof"))
    assert not s3._retryable(OSError("unexpected EOF while reading"))
    assert s3._retryable(OSError("connection reset by peer"))


def test_listing_time_is_rounded_up_to_the_next_whole_second(monkeypatch):
    """A file written in the listing's own second must not fail its checksum read."""
    import s3fs

    class FakeS3:
        def __init__(self, **kwargs):
            pass

        def ls(self, path, detail=False):
            raise FileNotFoundError(path)

    monkeypatch.setattr(s3fs, "S3FileSystem", FakeS3)
    before = datetime.datetime.now(datetime.timezone.utc)
    listing = s3.list_cycles(version_of(TEMPERATURE), DAY, DAY)
    assert listing.listed_at.microsecond == 0
    assert listing.listed_at > before


def test_listing_time_covers_the_newest_listed_object():
    """An object newer than the stamp (published while listing) raises the checksum time."""
    v3 = s3.version_named("stofs_3d_atlantic_v3")
    day = datetime.date(2026, 12, 20)
    folder = f"{s3.BUCKET}/{s3.ROOT}/stofs_3d_atl.20261220"
    newest = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(seconds=40)
    names = [f"stofs_3d_atl.t12z.{f}" for k in v3.kinds for f in k.files]

    class FS:
        def ls(self, path, detail=False):
            if path == folder:
                return [{"name": f"{path}/{n}", "LastModified": newest} for n in names]
            raise FileNotFoundError(path)

    listing = s3.list_cycles(v3, day, day, fs=FS())
    assert listing.listed_at >= newest and listing.listed_at.microsecond == 0
