"""The virtual OPERA single-radar stores, against small ODIM files laid out like the buckets."""

import datetime
import pathlib

import h5py
import numpy as np
import pytest
import zarr

from planetary_datasets.providers.virtualized import opera as o
from planetary_datasets.providers.virtualized import opera_radar as r

DAY1 = datetime.date(2026, 12, 27)
DAY2 = datetime.date(2026, 12, 28)
NOW = datetime.datetime(2026, 12, 29, 12, 0)


def write_odim(
    root: pathlib.Path,
    country: str,
    radar: str,
    obj: str,
    stamp: datetime.datetime,
    sweeps: list[tuple[str, int, int]],
    quantities: list[str],
    seed: int,
    chunks: tuple[int, int] | None = None,
    shuffle: bool = False,
    gain: float = 0.5,
) -> dict:
    """Write one ODIM file; ``sweeps`` is ``(elevation, nrays, nbins)``. Returns its raw data."""
    rng = np.random.default_rng(seed)
    elevations = "_".join(e for e, _, _ in sweeps)
    key = (
        f"{stamp:%Y/%m/%d}/{country}/{radar}/{obj}/{radar}@{stamp:%Y%m%dT%H%M}@"
        f"{elevations}@{'_'.join(quantities)}.h5"
    )
    path = root / o.bucket_of(stamp.date()) / key
    path.parent.mkdir(parents=True, exist_ok=True)
    truth = {}
    with h5py.File(path, "w") as h5:
        h5.create_group("what").attrs.update(
            {"object": obj.encode(), "date": f"{stamp:%Y%m%d}".encode()}
        )
        h5.create_group("where").attrs.update({"lat": 50.0, "lon": 5.0, "height": 100.0})
        for i, (elev, nrays, nbins) in enumerate(sweeps, 1):
            ds = h5.create_group(f"dataset{i}")
            ds.create_group("where").attrs.update(
                {
                    "elangle": float(elev) + 0.01,
                    "nrays": nrays,
                    "nbins": nbins,
                    "rscale": 500.0,
                    "rstart": 0.0,
                    "a1gate": 7 * i,
                }
            )
            start = stamp + datetime.timedelta(seconds=30 * i)
            ds.create_group("what").attrs.update(
                {
                    "startdate": f"{start:%Y%m%d}".encode(),
                    "starttime": f"{start:%H%M%S}".encode(),
                    "enddate": f"{start:%Y%m%d}".encode(),
                    "endtime": f"{start:%H%M%S}".encode(),
                }
            )
            for j, q in enumerate(quantities, 1):
                raw = rng.integers(0, 256, (nrays, nbins), dtype=np.uint8)
                g = ds.create_group(f"data{j}")
                g.create_dataset(
                    "data",
                    data=raw,
                    chunks=chunks or (nrays, nbins),
                    compression="gzip",
                    compression_opts=6,
                    shuffle=shuffle,
                )
                g.create_group("what").attrs.update(
                    {
                        "quantity": q.encode(),
                        "gain": gain,
                        "offset": -32.0,
                        "nodata": 255.0,
                        "undetect": 0.0,
                    }
                )
                truth[(elev, q)] = raw
    return truth


@pytest.fixture
def bucket(tmp_path):
    """Two days of one PVOL radar (two sweeps) and one German-style radar (a file a moment)."""
    root = tmp_path / "buckets"
    truth = {}
    seed = 0
    for day in (DAY1, DAY2):
        for minute in (0, 5, 10):
            stamp = datetime.datetime.combine(day, datetime.time(12, minute))
            seed += 1
            if not (day == DAY1 and minute == 5):  # a missing volume
                truth[("bejab", stamp)] = write_odim(
                    root,
                    "BE",
                    "bejab",
                    "PVOL",
                    stamp,
                    [("0.5", 360, 300), ("1.5", 360, 200)],
                    ["DBZH", "VRADH"],
                    seed,
                    chunks=(90, 100),
                    gain=0.5 + minute / 100,
                )
            for q in ("DBZH", "VRADH"):
                seed += 1
                truth[("deasb", stamp, q)] = write_odim(
                    root,
                    "BE",
                    "deasb",
                    "SCAN",
                    stamp,
                    [("0.5", 360, 250)],
                    [q],
                    seed,
                    shuffle=q == "VRADH",
                )
    # Not single-radar data.
    (root / o.bucket_of(DAY1) / f"{DAY1:%Y/%m/%d}/Unknown").mkdir(parents=True)
    return o.Source.local(str(root)), root, truth


@pytest.fixture
def repo(bucket, local_config):
    """An empty local country store opened for writing."""
    source, *_ = bucket
    return r.open_writer("BE", source)


def run(repo, source, start=DAY1, end=DAY2, now=NOW):
    """One pass over the test country."""
    return r.run_pass(repo, source, "BE", start, end, now=now)


def test_listing_parses_keys(bucket):
    """Listing finds the files of a country with their radars and elevations."""
    source, *_ = bucket
    files = r.list_day(source, DAY1, "BE")
    assert {f.radar for f in files} == {"bejab", "deasb"}
    assert [f.elevations for f in files if f.radar == "bejab"][0] == ("0.5", "1.5")
    assert r.list_day(source, DAY1, "DE") == []


def test_sweeps_read_back_exactly(bucket, repo):
    """Raw and decoded values read back exactly; moments of separate files share a row."""
    source, _, truth = bucket
    stats = run(repo, source)
    assert (stats.refused, stats.late, stats.duplicates) == (0, 0, 0)
    ds = r.open_sweep(repo, "bejab", "1.5", decode=False)
    stamps = sorted(t for k, t, *rest in truth if k == "bejab")
    np.testing.assert_array_equal(ds.time.values, np.array(stamps, dtype="datetime64[ns]"))
    for i, stamp in enumerate(stamps):
        for q in ("DBZH", "VRADH"):
            np.testing.assert_array_equal(
                ds[q].isel(time=i).values, truth[("bejab", stamp)][("1.5", q)]
            )
    decoded = r.open_sweep(repo, "bejab", "1.5")
    raw = truth[("bejab", stamps[-1])][("1.5", "DBZH")]
    gain = 0.5 + stamps[-1].minute / 100
    expected = np.where((raw == 255) | (raw == 0), np.nan, raw * gain - 32.0)
    np.testing.assert_allclose(decoded.DBZH.isel(time=-1).values, expected)
    assert (decoded.DBZH_undetect.isel(time=-1).values == (raw == 0)).all()
    assert decoded.a1gate.values[0] == 14 and decoded.elangle.values[0] == pytest.approx(1.51)
    assert decoded.range.values[0] == 250.0 and decoded.azimuth.values[-1] == 359.5

    de = r.open_sweep(repo, "deasb", "0.5", decode=False)
    assert de.sizes["time"] == 6 and set(de.attrs["moments"]) == {"DBZH", "VRADH"}
    stamp = datetime.datetime.combine(DAY2, datetime.time(12, 10))
    np.testing.assert_array_equal(
        de.VRADH.isel(time=-1).values, truth[("deasb", stamp, "VRADH")][("0.5", "VRADH")]
    )


def test_a_new_geometry_goes_to_a_new_generation(bucket, repo):
    """A sweep with other rays or bins goes to ``<sweep>~2``; a new moment joins its group."""
    source, root, _ = bucket
    stamp = datetime.datetime.combine(DAY2, datetime.time(12, 20))
    write_odim(root, "BE", "bejab", "PVOL", stamp, [("0.5", 720, 300)], ["DBZH"], 99)
    stamp = datetime.datetime.combine(DAY2, datetime.time(12, 25))
    write_odim(
        root, "BE", "bejab", "PVOL", stamp, [("0.5", 360, 300)], ["ZDR"], 98, chunks=(90, 100)
    )
    run(repo, source)
    store = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert store["bejab/0.5~2"]["DBZH"].shape == (1, 720, 300)
    first = r.open_sweep(repo, "bejab", "0.5", decode=False)
    assert "ZDR" in first and first.sizes["time"] == 6
    assert (first.ZDR.isel(time=0).values == 255).all()  # nodata before the moment appeared


def test_a_rerun_resumes(bucket, repo):
    """A rerun resumes from listed_through and appends only new rows."""
    source, *_ = bucket
    run(repo, source, end=DAY1)
    again = run(repo, source, end=DAY1)
    assert (again.rows, again.commits) == (0, 0)
    more = run(repo, source)
    assert (more.files, more.skipped) == (9, 8) and r.open_sweep(repo, "bejab", "0.5").sizes[
        "time"
    ] == 5


def test_young_files_wait_and_late_files_are_skipped(bucket, repo):
    """Files younger than the settle time wait; a file behind its radar's newest is skipped."""
    source, root, _ = bucket
    now = datetime.datetime.combine(DAY2, datetime.time(15, 7))
    run(repo, source, now=now)
    assert r.open_sweep(repo, "deasb", "0.5").sizes["time"] == 5  # 12:10 on DAY2 waits
    run(repo, source)
    assert r.open_sweep(repo, "deasb", "0.5").sizes["time"] == 6
    write_odim(
        root,
        "BE",
        "deasb",
        "SCAN",
        datetime.datetime.combine(DAY2, datetime.time(11)),
        [("0.5", 360, 250)],
        ["DBZH"],
        5,
    )
    session = repo.writable_session("main")
    result = r.reference_day(session, zarr.open_group(session.store, mode="a"), source, DAY2, "BE")
    assert result.skipped >= 1 and result.rows == 0  # behind the radar's newest: not appended


def test_unreferenceable_datasets_are_refused(bucket, repo):
    """A dataset with an unsupported filter is refused and recorded; the rest is written."""
    source, root, _ = bucket
    stamp = datetime.datetime.combine(DAY2, datetime.time(12, 30))
    key = f"{stamp:%Y/%m/%d}/BE/bejab/PVOL/bejab@{stamp:%Y%m%dT%H%M}@0.5@DBZH.h5"
    path = root / o.bucket_of(DAY2) / key
    with h5py.File(path, "w") as h5:
        g = h5.create_group("dataset1")
        g.create_group("where").attrs.update({"elangle": 0.5, "nrays": 360, "nbins": 300})
        g.create_group("what")
        d = g.create_group("data1")
        d.create_dataset(
            "data", data=np.zeros((360, 300), np.uint8), chunks=(360, 300), compression="lzf"
        )
        d.create_group("what").attrs["quantity"] = b"DBZH"
    stats = run(repo, source)
    assert stats.refused == 1
    refused = zarr.open_group(repo.readonly_session("main").store, mode="r").attrs["refused"]
    assert any("filters" in v for v in refused.values())


def test_command_line_writes_a_local_store(bucket, local_config):
    """The command line writes a country store from a source directory."""
    _, root, _ = bucket
    args = [
        "--countries",
        "be",
        "--source-dir",
        str(root),
        "--start",
        DAY1.isoformat(),
        "--end",
        DAY2.isoformat(),
        "--settle-hours",
        "0",
    ]
    assert r.main(args) == 0
    repo = r.open_writer("BE", o.Source.local(str(root)))
    assert r.open_sweep(repo, "deasb", "0.5").sizes["time"] == 6


@pytest.fixture
def deny(monkeypatch):
    """Answer 403 for the keys put in the returned set, as EUMETSAT does; counts every get."""
    from obstore.exceptions import PermissionDeniedError

    denied: set[str] = set()
    gets: list[str] = []
    real = r._get

    async def get(source, file):
        gets.append(file.key)
        if any(file.key.startswith(d) for d in denied):
            raise PermissionDeniedError(f"403 Forbidden: AccessDenied for {file.key}")
        return await real(source, file)

    monkeypatch.setattr(r, "_get", get)
    return denied, gets


def _ledger(repo):
    return dict(zarr.open_group(repo.readonly_session("main").store, mode="r").attrs["forbidden"])


def test_a_forbidden_day_is_skipped_whole_and_ledgered(bucket, repo, deny):
    """A day whose files all answer 403 is skipped after a few probes; the next is written."""
    source, *_ = bucket
    denied, gets = deny
    denied.add(f"{DAY1:%Y/%m/%d}/")
    stats = run(repo, source)
    assert (stats.forbidden, stats.forbidden_days) == (8, 1)
    assert sum(k.startswith(f"{DAY1:%Y/%m/%d}/") for k in gets) <= r.PROBE_FILES
    assert r.open_sweep(repo, "bejab", "0.5").sizes["time"] == 3  # DAY2 only
    assert _ledger(repo) == {DAY1.isoformat(): {"files": 8, "listed": 8, "checked": "2026-12-29"}}


def test_forbidden_files_of_a_readable_day_are_skipped(bucket, repo, deny):
    """Single forbidden files are skipped and counted; the rest of the day is written."""
    source, *_ = bucket
    denied, _ = deny
    denied.add(f"{DAY2:%Y/%m/%d}/BE/deasb/SCAN/deasb@{DAY2:%Y%m%d}T1205@0.5@VRADH")
    stats = run(repo, source)
    assert (stats.forbidden, stats.forbidden_days) == (1, 1)
    de = r.open_sweep(repo, "deasb", "0.5")
    assert de.sizes["time"] == 6 and int(de.VRADH.isel(time=4).isnull().all()) == 1
    assert _ledger(repo)[DAY2.isoformat()]["files"] == 1


def test_network_errors_still_fail(bucket, repo, monkeypatch):
    """A file that keeps failing for another reason than 403 still stops the pass."""
    source, *_ = bucket

    async def get(source, file):
        raise OSError("connection reset")

    async def no_wait(seconds):
        return None

    monkeypatch.setattr(r, "_get", get)
    monkeypatch.setattr(r.asyncio, "sleep", no_wait)
    with pytest.raises(RuntimeError, match="unreadable"):
        run(repo, source)


def test_a_ledgered_day_is_tried_again_and_filled_in(bucket, repo, deny):
    """Following, a ledgered day is tried weekly; once readable its rows are appended."""
    source, _, truth = bucket
    denied, _ = deny
    denied.add(f"{DAY1:%Y/%m/%d}/")
    run(repo, source)
    week = datetime.timedelta(days=7)
    soon = r.run_pass(repo, source, "BE", DAY1, DAY2, now=NOW + week / 2, recheck=week)
    assert soon.refilled == 0 and DAY1.isoformat() in _ledger(repo)  # not due yet
    later = NOW + week + datetime.timedelta(days=1)
    still = r.run_pass(repo, source, "BE", DAY1, DAY2, now=later, recheck=week)
    assert still.refilled == 0 and _ledger(repo)[DAY1.isoformat()]["checked"] == "2027-01-06"
    denied.clear()
    again = later + week
    stats = r.run_pass(repo, source, "BE", DAY1, DAY2, now=again, recheck=week)
    assert stats.refilled > 0 and _ledger(repo) == {}
    ds = r.open_sweep(repo, "bejab", "1.5", decode=False)
    stamps = sorted(t for k, t, *rest in truth if k == "bejab")
    np.testing.assert_array_equal(ds.time.values, np.array(stamps, dtype="datetime64[ns]"))
    for i, stamp in enumerate(stamps):
        np.testing.assert_array_equal(
            ds.DBZH.isel(time=i).values, truth[("bejab", stamp)][("1.5", "DBZH")]
        )
    assert r.open_sweep(repo, "deasb", "0.5").sizes["time"] == 6
    # Neither a later pass nor another recheck appends anything again.
    more = r.run_pass(repo, source, "BE", DAY1, DAY2, now=again + 2 * week, recheck=week)
    assert (more.rows, more.refilled) == (0, 0)
