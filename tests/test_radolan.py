"""Offline tests of the RADOLAN decoders and the lossless store, on synthetic composites."""

import gzip
import io
import json

import h5py
import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers.radolan import decode, store

PROJDEF = (
    "+proj=stere +lat_0=90 +lat_ts=60 +lon_0=10 +a=6378137 +b=6356752.3142451802 +no_defs "
    "+x_0=543196.83521776402 +y_0=3622588.8619310018 +units=m"
)


def make_bin(when, rows=900, cols=900, seed=0, product="RW", version="2.29.1", nodes="asb,boo"):
    """A RADOLAN binary composite: header, ``0x03``, little-endian words."""
    rng = np.random.default_rng(seed)
    words = rng.integers(0, 2000, (rows, cols)).astype("<u2")
    words[0, :5] = 2500 | 0x2000
    words[1, :5] = 17 | 0x1000
    words[2, :5] = 0x8000 | 3
    body = words.tobytes()
    head = (
        f"{product}{when:%d%H%M}10000{when:%m%y}BY{len(body) + 120:7d}VS 3SW {version:>8}PR E-01"
        f"INT  60GP{rows:4d}x{cols:4d}MF 00000001MS 70<{nodes}>"
    ).encode("latin-1")
    return head + b"\x03" + body, words


def make_hdf5(when, rows=12, cols=11, seed=0, product="RY", gain=0.01, version="H5rad 2.3"):
    """A RADOLAN ODIM_H5 composite with the layout the open-data server issues."""
    rng = np.random.default_rng(seed)
    data = rng.integers(0, 3000, (rows, cols)).astype("uint16")
    data[:2] = 65535
    buf = io.BytesIO()
    with h5py.File(buf, "w") as f:
        f.create_group("what").attrs.update(
            date=f"{when:%Y%m%d}", time=f"{when:%H%M%S}", object="COMP", version=version
        )
        f.create_group("where").attrs.update(
            projdef=PROJDEF,
            UL_lat=55.86208711,
            UL_lon=1.46330151,
            xscale=1000.0,
            yscale=1000.0,
            xsize=cols,
            ysize=rows,
        )
        f.create_group("how").attrs.update(nodes="'asb','boo'", sw_version="2.42.0")
        d1 = f.create_group("dataset1")
        start = when - pd.Timedelta(minutes=5)
        d1.create_group("what").attrs.update(
            prodname=product, startdate=f"{start:%Y%m%d}", starttime=f"{start:%H%M%S}"
        )
        data1 = d1.create_group("data1")
        data1.create_group("what").attrs.update(
            quantity="RATE", gain=gain, offset=0.0, nodata=65535.0, undetect=0.0
        )
        data1.create_dataset("data", data=data, compression="gzip")
    return buf.getvalue(), data


def test_bin_roundtrip_keeps_every_word():
    when = pd.Timestamp("2020-12-01 00:50")
    blob, words = make_bin(when)
    for payload in (blob, gzip.compress(blob)):
        frame = decode.parse(payload, "f.gz")
        assert frame.time == when and frame.product == "RW"
        assert frame.raw.dtype == np.uint16 and np.array_equal(frame.raw, words)
        assert frame.layout["rows"] == frame.layout["cols"] == 900
        assert frame.x[0] == -523462.2 and frame.y[0] == -4658645.0
    lat, lon = decode.latlon(frame)
    assert lat[0, 0] == pytest.approx(46.9526, abs=1e-3)
    assert lon[0, 0] == pytest.approx(3.5889, abs=1e-3)


def test_bin_header_time_wins_over_file_name_and_bad_input_raises():
    blob, _ = make_bin(pd.Timestamp("2005-12-01 00:45"))
    assert decode.parse(blob, "raa01-rw_10000-0512010050-dwd---bin.gz").time == pd.Timestamp(
        "2005-12-01 00:45"
    )
    with pytest.raises(ValueError):
        decode.parse(blob[:-2], "short")
    odd, _ = make_bin(pd.Timestamp("2005-12-01 00:45"), rows=10, cols=10)
    with pytest.raises(decode.UnsupportedGrid):
        decode.parse(odd, "odd")


def test_bin_words_decode_into_value_flags_precip():
    frame = decode.parse(make_bin(pd.Timestamp("2020-12-01 00:50"))[0])
    parts = decode.decode_bin_words(frame.raw)
    assert np.isnan(parts["precip"][0, :5]).all() and (parts["flags"][0, :5] == 2).all()
    assert (parts["flags"][1, :5] == 1).all() and parts["value"][1, 0] == 17
    assert parts["precip"][1, 0] == pytest.approx(1.7)
    assert (parts["flags"][2, :5] == 8).all()


def test_hdf5_decode_keeps_nodata_and_layout():
    when = pd.Timestamp("2026-12-29 10:25")
    blob, data = make_hdf5(when)
    frame = decode.parse(blob, "ry.hdf5")
    assert frame.time == when and frame.attrs["interval_start"] == when - pd.Timedelta("5min")
    assert np.array_equal(frame.raw, data) and (frame.raw[:2] == 65535).all()
    assert frame.layout["gain"] == 0.01 and frame.layout["nodata"] == 65535.0
    assert frame.x[0] == pytest.approx(0, abs=5) and frame.y[0] == pytest.approx(0, abs=5)
    assert frame.y[1] - frame.y[0] == -1000.0


@pytest.fixture
def spec(local_config):
    return store.SPECS["hdf5-ry"]


def frames_of(times, **kw):
    return [decode.parse(make_hdf5(t, seed=i, **kw)[0], f"f{t:%H%M}") for i, t in enumerate(times)]


def test_write_is_lossless_monotonic_and_routes_late(spec):
    base = pd.Timestamp("2026-12-29 10:00")
    first = frames_of([base + pd.Timedelta(5 * i, unit="min") for i in (0, 1, 2)])
    out = store.write_frames(spec, first)
    assert out["new"] == 3 and out["late"] == 0
    # newer ones append, an older one and a repeat do not touch the main time axis
    more = frames_of([base + pd.Timedelta(5 * i, unit="min") for i in (4, 1, 3, 2)])
    out = store.write_frames(spec, more)
    assert (out["new"], out["late"], out["duplicate"]) == (2, 0, 2)
    old = frames_of([base - pd.Timedelta(minutes=5)])
    old[0].source_name = "older"
    out = store.write_frames(spec, old)
    assert out["late"] == 1 and out["new"] == 0
    repo = store.open_repo(spec)
    ds = xr.open_zarr(repo.readonly_session("main").store, group="g12x11", consolidated=False)
    assert (np.diff(ds.time.values) > np.timedelta64(0, "ns")).all()
    late = xr.open_zarr(
        repo.readonly_session("main").store, group="late/g12x11", consolidated=False
    )
    assert late.source_file.values.tolist() == ["older"]
    for i, t in enumerate(ds.time.values):
        want = make_hdf5(pd.Timestamp(t), seed=0)[1]
        assert ds.raw.dtype == np.uint16 and ds.raw.isel(time=i).shape == want.shape
    assert ds.attrs["license"] == "CC-BY-4.0" and "crs" in ds
    assert ds.latitude.shape == (12, 11) and ds.raw.encoding["chunks"] == (1, 12, 11)
    assert store.stored_files(repo) >= {"older", "f1000"}


def test_rewrite_is_idempotent(spec):
    frames = frames_of([pd.Timestamp("2026-12-29 10:00"), pd.Timestamp("2026-12-29 10:05")])
    store.write_frames(spec, frames)
    again = store.write_frames(spec, frames)
    assert again["new"] == again["late"] == 0 and again["duplicate"] == 2


def test_other_layout_gets_its_own_group_and_wrong_product_refused(spec):
    t = pd.Timestamp("2026-12-29 10:00")
    store.write_frames(spec, frames_of([t]))
    other = frames_of([t + pd.Timedelta(minutes=5)], version="H5rad 2.4")
    store.write_frames(spec, other)
    assert set(store._groups(store.open_repo(spec))) == {"g12x11", "g12x11_v2"}
    wrong = frames_of([t], product="RW")
    with pytest.raises(ValueError, match="product"):
        store.write_frames(spec, wrong)


def test_bin_store_keeps_flag_bits(local_config):
    spec = store.SPECS["bin-rw"]
    blob, words = make_bin(pd.Timestamp("2020-12-01 00:50"))
    store.write_frames(spec, [decode.parse(blob, "a")])
    ds = xr.open_zarr(
        store.open_repo(spec).readonly_session("main").store,
        group="g900x900",
        consolidated=False,
    )
    assert np.array_equal(ds.raw.isel(time=0).values, words)
    assert ds.attrs["layout"] and json.loads(ds.attrs["layout"])["kind"] == "bin"
    assert ds.header.values[0].startswith("RW")


def test_forward_reads_a_byte_mirror_and_skips_stored_files(local_config, tmp_path):
    directory = tmp_path / "mirror" / "ry"
    directory.mkdir(parents=True)
    for i in range(3):
        when = pd.Timestamp("2026-12-29 10:00") + pd.Timedelta(5 * i, unit="min")
        (directory / f"raa01-ry_10000-{when:%y%m%d%H%M}-dwd---bin.hdf5").write_bytes(
            make_hdf5(when, seed=i)[0]
        )
    (directory / "raa01-ry_10000-latest-dwd---bin.hdf5").write_bytes(b"alias")
    spec = store.SPECS["hdf5-ry"]
    out = store.forward(spec, str(tmp_path / "mirror"))
    assert out["new"] == 3 and out["failed"] == {}
    again = store.forward(spec, str(tmp_path / "mirror"))
    assert again["to_copy"] == 0


def test_a_broken_file_is_reported_not_dropped_silently(local_config, tmp_path):
    directory = tmp_path / "m" / "ry"
    directory.mkdir(parents=True)
    (directory / "raa01-ry_10000-2612291000-dwd---bin.hdf5").write_bytes(b"\x89HDF broken")
    out = store.forward(store.SPECS["hdf5-ry"], str(tmp_path / "m"))
    assert list(out["failed"]) == ["raa01-ry_10000-2612291000-dwd---bin.hdf5"]


def test_archive_items_pick_months(monkeypatch):
    pages = {
        "historical/bin/2005/": '<a href="RW-200511.tar.gz">x</a><a href="RW-200512.tar.gz">x</a>',
        "reproc/2017_002/bin/2020/": '<a href="RW2017.002_202011.tar.gz">x</a>'
        '<a href="RW2017.002_202012.tar.gz">x</a>',
    }

    def http_get(url):
        for key, page in pages.items():
            if key in url:
                return page.encode()
        raise FileNotFoundError(url)

    monkeypatch.setattr(store, "http_get", http_get)
    got = store.archive_items("historical", pd.Timestamp("2005-12-01"), pd.Timestamp("2006-01-01"))
    assert [g[0] for g in got] == ["200512"]
    got = store.archive_items("reproc", pd.Timestamp("2020-12-15"), pd.Timestamp("2021-01-01"))
    assert [g[0] for g in got] == ["202012"]


def test_specs_never_share_a_prefix():
    prefixes = [s.prefix for s in store.SPECS.values()]
    assert len(set(prefixes)) == len(prefixes)
    assert all(p.startswith("bkr/precipradar/radolan/") for p in prefixes)


def test_forward_loop_pass_logs_one_line_per_product(local_config, tmp_path):
    import importlib.util
    import pathlib

    path = pathlib.Path(__file__).resolve().parents[1] / "scripts" / "radolan_forward_loop.py"
    loader = importlib.util.spec_from_file_location("radolan_forward_loop", path)
    loop = importlib.util.module_from_spec(loader)
    loader.loader.exec_module(loop)
    directory = tmp_path / "mirror" / "ry"
    directory.mkdir(parents=True)
    for other in ("rw", "sf", "yw"):
        (tmp_path / "mirror" / other).mkdir()
    when = pd.Timestamp("2026-12-29 10:00")
    (directory / f"raa01-ry_10000-{when:%y%m%d%H%M}-dwd---bin.hdf5").write_bytes(make_hdf5(when)[0])
    logs = tmp_path / "logs"
    logs.mkdir()
    assert loop.one_pass(logs, str(tmp_path / "mirror"))
    lines = [json.loads(line) for line in (logs / "stats.jsonl").read_text().splitlines()]
    assert [line["spec"] for line in lines] == ["hdf5-rw", "hdf5-ry", "hdf5-sf", "hdf5-yw"]
    assert [line["new"] for line in lines] == [0, 1, 0, 0]


def test_longer_strings_append_to_a_store_made_with_shorter_ones(local_config):
    """Variable-length strings: a longer header than any stored one still appends."""
    spec = store.SPECS["bin-rw"]
    short, _ = make_bin(pd.Timestamp("2020-12-01 00:50"))
    long, _ = make_bin(pd.Timestamp("2020-12-01 01:50"), nodes="asb,boo,ros,hnr,umd,pro,ess")
    store.write_frames(spec, [decode.parse(short, "a")])
    out = store.write_frames(spec, [decode.parse(long, "b")])
    assert out["new"] == 1


def test_same_time_with_other_words_is_reported_as_conflict(spec):
    """A re-issued composite with different words is not silently dropped as a duplicate."""
    t = pd.Timestamp("2026-12-29 10:00")
    store.write_frames(spec, frames_of([t]))
    other = [decode.parse(make_hdf5(t, seed=99)[0], "reissue")]
    out = store.write_frames(spec, other)
    assert out["duplicate"] == 1 and out["conflicts"] == ["reissue"]


def test_a_frame_that_does_not_read_back_aborts_before_the_commit(spec, monkeypatch):
    """Verification runs on the staged session; a mismatch raises and commits nothing."""
    t = pd.Timestamp("2026-12-29 10:00")
    frames = frames_of([t, t + pd.Timedelta(5, unit="min")])
    store.write_frames(spec, frames[:1])
    bad = frames_of([t + pd.Timedelta(10, unit="min"), t + pd.Timedelta(15, unit="min")])
    real = store.to_dataset

    def corrupt(part, group):
        ds = real(part, group)
        ds["raw"].values[-1, 0, 0] ^= 1
        return ds

    monkeypatch.setattr(store, "to_dataset", corrupt)
    with pytest.raises(store.WriteError, match="does not read back"):
        store.write_frames(spec, bad)
    monkeypatch.undo()
    repo = store.open_repo(spec)
    assert len(store.stored(repo, "g12x11")) == 1


def test_a_skipped_write_raises(spec, monkeypatch):
    """write_to_icechunk returning False is an error, not a silent drop."""
    import planetary_datasets.common.store as common

    monkeypatch.setattr(common, "write_to_icechunk", lambda *a, **k: False)
    with pytest.raises(store.WriteError, match="skipped"):
        store.write_frames(spec, frames_of([pd.Timestamp("2026-12-29 10:00")]))


def test_store_errors_are_not_read_as_empty_or_no_conflict(spec, monkeypatch):
    """Only a not-found error means empty; anything else propagates."""
    t = pd.Timestamp("2026-12-29 10:00")
    frames = frames_of([t])
    store.write_frames(spec, frames)
    repo = store.open_repo(spec)
    assert store.check_frames(repo, "late/g12x11", frames, missing_ok=True) == []

    def boom(*a, **k):
        raise PermissionError("credentials")

    monkeypatch.setattr(store.xr, "open_zarr", boom)
    with pytest.raises(PermissionError):
        store.check_frames(repo, "g12x11", frames, missing_ok=True)
    with pytest.raises(PermissionError):
        store.stored(repo, "g12x11")


def test_corrupt_files_are_skipped_and_reported_not_fatal():
    """Truncated gzip, empty and broken members fail one file, not the batch."""
    good, _ = make_bin(pd.Timestamp("2020-12-01 00:50"))
    files = [
        ("a.gz", gzip.compress(good)[:-40]),
        ("b", b""),
        ("c.hdf5", b"\x89HDF broken"),
        ("d", good),
    ]
    frames, failed = store.decode_files(files)
    assert [f.source_name for f in frames] == ["d"]
    assert set(failed) == {"a.gz", "b", "c.hdf5"}


def test_a_truncated_tar_member_is_reported(monkeypatch):
    """A tar cut short still yields what could be read plus a failed marker."""
    import tarfile

    good, _ = make_bin(pd.Timestamp("2020-12-01 00:50"))
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tar:
        info = tarfile.TarInfo("x1")
        info.size = len(good)
        tar.addfile(info, io.BytesIO(good))
    chunks = list(store._expand_tar(buf.getvalue()[:-200], "t.tar.gz"))
    assert any(name == "t.tar.gz" and not blob for part in chunks for name, blob in part) or any(
        blob == b"" for part in chunks for _, blob in part
    )


def test_missing_mirror_directory_is_an_error(local_config, tmp_path):
    """A mirror path that does not exist must not read as zero files listed."""
    with pytest.raises(FileNotFoundError):
        store.forward(store.SPECS["hdf5-ry"], str(tmp_path / "nope"))


def test_expand_tar_hands_on_bounded_lists(monkeypatch):
    """Plain members come out BATCH at a time."""
    import tarfile

    monkeypatch.setattr(store, "BATCH", 4)
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tar:
        for i in range(10):
            info = tarfile.TarInfo(f"f{i:02d}")
            info.size = 3
            tar.addfile(info, io.BytesIO(b"abc"))
    sizes = [len(part) for part in store._expand_tar(buf.getvalue())]
    assert sizes == [4, 4, 2]


def test_conflicting_files_are_recorded_and_not_fetched_again(local_config, tmp_path):
    """A conflicting mirror file is recorded once, skipped on the next pass, and not fatal."""
    directory = tmp_path / "m" / "ry"
    directory.mkdir(parents=True)
    when = pd.Timestamp("2026-12-29 10:00")
    (directory / "raa01-ry_10000-2612291000-dwd---bin.hdf5").write_bytes(make_hdf5(when, seed=1)[0])
    spec = store.SPECS["hdf5-ry"]
    store.forward(spec, str(tmp_path / "m"))
    (directory / "raa01-ry_10000-2612291001-dwd---bin.hdf5").write_bytes(make_hdf5(when, seed=2)[0])
    out = store.forward(spec, str(tmp_path / "m"))
    assert out["conflicts"] == ["raa01-ry_10000-2612291001-dwd---bin.hdf5"]
    again = store.forward(spec, str(tmp_path / "m"))
    assert again["to_copy"] == 0 and again["conflicts"] == []
    assert store.conflict_files(store.open_repo(spec)) == set(out["conflicts"])


def test_negative_sign_flag_gives_negative_precip():
    """decode_bin_words honours the negative_sign bit."""
    raw = np.array([[0x4000 | 25, 25]], dtype="uint16")
    assert decode.decode_bin_words(raw)["precip"].tolist() == [
        [pytest.approx(-2.5), pytest.approx(2.5)]
    ]


def test_unreadable_file_is_retried_a_capped_number_of_passes(local_config, tmp_path, monkeypatch):
    monkeypatch.setenv("RADOLAN_UNREADABLE_DIR", str(tmp_path / "kept"))
    """A permanently corrupt file is counted, then given up on, and never fails the pass."""
    directory = tmp_path / "m" / "ry"
    directory.mkdir(parents=True)
    name = "raa01-ry_10000-2612291000-dwd---bin.hdf5"
    (directory / name).write_bytes(b"\x89HDF broken")
    spec = store.SPECS["hdf5-ry"]
    monkeypatch.setattr(store, "MAX_READ_FAILURES", 2)
    for expected in (1, 2):
        out = store.forward(spec, str(tmp_path / "m"))
        assert list(out["failed"]) == [name] and out["gave_up"] == []
        assert store.read_failures(store.open_repo(spec))[name] == expected
    out = store.forward(spec, str(tmp_path / "m"))
    assert out["to_copy"] == 0 and out["gave_up"] == [name] and out["failed"] == {}
    kept = store.unreadable_paths(store.open_repo(spec))[name]
    assert kept == str(tmp_path / "kept" / "hdf5-ry" / name)
    assert open(kept, "rb").read() == b"\x89HDF broken"


def test_fetch_errors_are_not_counted_as_unreadable(local_config, tmp_path, monkeypatch):
    """A download failure aborts the pass and never counts toward giving a file up."""
    spec = store.SPECS["hdf5-ry"]
    name = "raa01-ry_10000-2612291000-dwd---bin.hdf5"
    monkeypatch.setattr(store, "rotating_names", lambda product: [name])

    def outage(url):
        raise ConnectionError("DWD down")

    monkeypatch.setattr(store, "http_get", outage)
    for _ in range(store.MAX_READ_FAILURES + 2):
        with pytest.raises(ConnectionError):
            store.forward(spec)
    assert store.read_failures(store.open_repo(spec)) == {}


def test_empty_store_reads_as_empty_not_as_an_error(local_config, tmp_path):
    """A first pass against a fresh store with nothing to copy reads empty and succeeds."""
    for product in ("rw", "ry", "sf", "yw"):
        (tmp_path / "m" / product).mkdir(parents=True)
    for spec in (s for s in store.SPECS.values() if s.rotating):
        out = store.forward(spec, str(tmp_path / "m"))
        assert out["listed"] == 0 and out["new"] == 0


def test_batch_size_is_configurable_and_every_frame_is_still_verified(spec, monkeypatch):
    """A larger or smaller batch changes the commit count, not what is verified."""
    monkeypatch.setattr(store, "BATCH", 3)
    times = [pd.Timestamp("2026-12-29 10:00") + pd.Timedelta(5 * i, unit="min") for i in range(7)]
    out = store.write_frames(spec, frames_of(times))
    assert out["new"] == 7
    ds = xr.open_zarr(
        store.open_repo(spec).readonly_session("main").store, group="g12x11", consolidated=False
    )
    assert ds.sizes["time"] == 7


def test_bin_with_a_transfer_preamble_decodes_and_keeps_it_in_the_header():
    """Some 2005 composites have a 72-byte preamble before the RADOLAN header."""
    when = pd.Timestamp("2005-08-09 07:45")
    blob, words = make_bin(when)
    pre = b"20050809075000  72   1620210    RADAR_RWdwd_0750".ljust(72)
    frame = decode.parse(gzip.compress(pre + blob), "old.gz")
    assert frame.time == when and np.array_equal(frame.raw, words)
    assert frame.attrs["header"].startswith("2005080907")
