"""QFED references: tiny local netCDF4 files stand in for NCCS, no network."""

from __future__ import annotations

import datetime as dt
import json
import pathlib
import threading
import time

import h5py
import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers.virtualized import earthdata_virtual as ev
from planetary_datasets.providers.virtualized import qfed
from planetary_datasets.providers.virtualized.earthdata_virtual import virtual_dataset

NY, NX = 4, 6


def write_file(path: pathlib.Path, day: dt.date, seed: float) -> None:
    """A file shaped like QFED's: fill 1e20, attributes, lat, lon, minutes since the day at noon."""
    with h5py.File(path, "w") as f:
        lat = f.create_dataset("lat", data=np.linspace(-1.5, 1.5, NY))
        lon = f.create_dataset("lon", data=np.linspace(0.0, 5.0, NX))
        t = f.create_dataset("time", data=np.array([0], dtype="int32"))
        t.attrs["units"] = f"minutes since {day:%Y-%m-%d} 12:00:00"
        lat.attrs["units"] = "degrees_north"
        lon.attrs["units"] = "degrees_east"
        for scale, name in ((t, "time"), (lat, "lat"), (lon, "lon")):
            scale.make_scale(name)
        for name in ("biomass", "biomass_gl"):
            data = np.full((1, NY, NX), seed, dtype="float32")
            data[0, 0, 0] = 1e20
            d = f.create_dataset(
                name, data=data, chunks=(1, 2, 3), compression="gzip", fillvalue=np.float32(1e20)
            )
            d.attrs["_FillValue"] = np.float32(1e20)
            d.attrs["long_name"] = f"{name} emissions"
            d.attrs["units"] = "kg s-1 m-2"
            d.attrs["scale_factor"] = np.float32(1.0)
            d.attrs["add_offset"] = np.float32(0.0)
            for axis, scale in enumerate((t, lat, lon)):
                d.dims[axis].attach_scale(scale)


@pytest.fixture
def source(tmp_path):
    """Local copies of 17 files for each requested day; the provider's opener reads them."""
    state = {"calls": [], "peak": 0, "running": 0, "lock": threading.Lock()}

    def make(*days: dt.date) -> None:
        for day in days:
            for i, species in enumerate(qfed.SPECIES):
                path = tmp_path / pathlib.Path(qfed.file_url(species, day)).name
                write_file(path, day, float(i))

    def opener(url: str) -> xr.Dataset:
        with state["lock"]:
            state["running"] += 1
            state["peak"] = max(state["peak"], state["running"])
        time.sleep(0.01)
        try:
            state["calls"].append(url)
            path = tmp_path / url.rsplit("/", 1)[1]
            ds = virtual_dataset(path, loadable_variables=["lat", "lon", "time"])
            return ds.vz.rename_paths(lambda p, url=url: url)
        finally:
            with state["lock"]:
                state["running"] -= 1

    state["make"], state["opener"] = make, opener
    return state


def listing(days_by_root: dict[str, list[dt.date]], partial: dict | None = None):
    """A lister returning the files of the given days (all species unless ``partial``)."""
    partial = partial or {}

    def lister(root: str, year: int, month: int) -> list[str]:
        names = []
        for day in days_by_root.get(root, []):
            if (day.year, day.month) == (year, month):
                species = partial.get(day, qfed.SPECIES)
                names += [f"qfed2.emis_{s}.061.{day:%Y%m%d}.nc4" for s in species]
        return names

    return lister


ROLLING_DAYS = [dt.date(2026, 1, 3), dt.date(2026, 1, 4)]
TODAY = dt.date(2026, 1, 5)


@pytest.fixture
def provider(local_config, source):
    """A provider reading the local files, in a local store."""
    days = [dt.date(2025, 12, 30), dt.date(2025, 12, 31)]
    source["make"](*days, *ROLLING_DAYS)
    lister = listing({qfed.ARCHIVE: days, qfed.ROLLING: ROLLING_DAYS})
    return qfed.QfedProvider(config=local_config, opener=source["opener"], lister=lister)


def stored(provider) -> xr.Dataset:
    """The store as written (not decoded)."""
    return xr.open_zarr(
        provider.get_icechunk_repo().readonly_session("main").store,
        consolidated=False,
        mask_and_scale=False,
    )


def test_a_day_is_one_step_of_species_prefixed_variables(provider):
    """Seventeen files become one step; variables are named <species>_<variable>."""
    assert provider.run_days([pd.Timestamp("2025-12-30")]) == 1
    ds = stored(provider)
    assert ds.sizes["time"] == 1 and ds.time.values[0] == np.datetime64("2025-12-30T12:00", "ns")
    assert len(ds.data_vars) == 2 * len(qfed.SPECIES) + 1  # plus available
    assert ds["available"].values.tolist() == [True]
    assert {"bc_biomass", "so2_biomass_gl"} <= set(ds.data_vars)
    assert ds["bc_biomass"].dims == ("time", "lat", "lon")


def test_references_point_at_nccs_and_a_rerun_opens_nothing(provider, source):
    """Chunks are the NCCS files; a stored day is skipped before any file is opened."""
    provider.run_days([pd.Timestamp("2025-12-30")])
    locations = set(
        provider.get_icechunk_repo().readonly_session("main").all_virtual_chunk_locations()
    )
    assert locations and all(loc.startswith(f"{qfed.ARCHIVE}/Y2025/M12/") for loc in locations)
    before = len(source["calls"])
    assert provider.run_days([pd.Timestamp("2025-12-30")]) == 0
    assert len(source["calls"]) == before


def test_connections_are_capped(provider, source, monkeypatch):
    """Files of several days open at once but never more than CONNECTIONS together."""
    monkeypatch.setattr(qfed, "CONNECTIONS", 4)
    provider.run_days([pd.Timestamp("2025-12-30"), pd.Timestamp("2025-12-31")])
    assert 1 < source["peak"] <= 4


def test_an_archive_day_without_a_listing_raises(provider):
    """A day inside the archive's range with no files is an error, never "not published"."""
    with pytest.raises(RuntimeError, match="lists 0 of 17"):
        provider.run_days([pd.Timestamp("2025-12-29")])


def test_a_day_beyond_the_archive_is_left_to_the_rolling_path(provider):
    """Archive references stop at the archive's last listed day."""
    assert provider.run_days([pd.Timestamp("2026-01-03")]) == 0


def test_a_partial_archive_day_raises(local_config, source):
    """Some of the 17 files missing in the archive is an error, not a skipped day."""
    day = dt.date(2025, 12, 30)
    lister = listing({qfed.ARCHIVE: [day]}, partial={day: qfed.SPECIES[:5]})
    p = qfed.QfedProvider(config=local_config, opener=source["opener"], lister=lister)
    with pytest.raises(RuntimeError, match="lists 5 of 17"):
        p.run_days([pd.Timestamp(day)])


def test_archive_days_must_follow_each_other(provider):
    """The axis is dense: a day after a hole is refused."""
    provider.run_days([pd.Timestamp("2025-12-30")])
    provider._listings[(qfed.ARCHIVE, 2026, 1)] = {dt.date(2026, 1, 2): set(qfed.SPECIES)}
    with pytest.raises(ev.GranuleRefused, match="hole"):
        provider.run_days([pd.Timestamp("2026-01-02")])


class Page:
    """A canned HTTP reply."""

    def __init__(self, status, text):
        """Hold the status and body."""
        self.status_code, self.text, self.headers = status, text, {}

    def raise_for_status(self):
        """Raise on an error status."""
        if self.status_code >= 400:
            raise OSError(self.status_code)


def listing_page(*names):
    """A directory listing page naming ``names``."""
    links = "".join(f'<a href="{n}">{n}</a>' for n in names)
    return Page(200, f'<a href="?C=N&amp;O=A">Name</a>{links}')


def test_list_month_raises_on_404_and_on_a_page_that_is_not_a_listing(local_config):
    """Only a real listing counts; a 404 or an error page is never "no files"."""
    p = qfed.QfedProvider(config=local_config)
    replies = iter([Page(404, ""), Page(200, "<html>maintenance</html>"), listing_page()])

    class Session:
        def get(self, url, timeout):
            return next(replies)

    p._http = Session()
    with pytest.raises(FileNotFoundError):
        p.list_month(qfed.ARCHIVE, 2026, 10)
    with pytest.raises(RuntimeError, match="not a directory listing"):
        p.list_month(qfed.ARCHIVE, 2026, 10)
    assert p.list_month(qfed.ARCHIVE, 2026, 10) == []  # a genuinely empty listing


def test_list_month_honours_retry_after(local_config):
    """429 is retried after the server's Retry-After (jittered upwards)."""
    pauses = []
    p = qfed.QfedProvider(config=local_config, sleep=pauses.append)
    busy = Page(429, "")
    busy.headers = {"Retry-After": "30"}
    replies = iter([busy, listing_page("qfed2.emis_bc.061.20260103.nc4")])

    class Session:
        def get(self, url, timeout):
            return next(replies)

    p._http = Session()
    assert p.list_month(qfed.ROLLING, 2026, 1) == ["qfed2.emis_bc.061.20260103.nc4"]
    assert 30 <= pauses[0] <= 45


def serve_locally(monkeypatch, source_dir: pathlib.Path):
    """Make ``requests.get`` serve the local files by name."""
    import requests

    class Reply:
        status_code = 200

        def __init__(self, path):
            self.data = path.read_bytes()
            self.headers = {"Content-Length": str(len(self.data))}

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def raise_for_status(self):
            pass

        def iter_content(self, size):
            yield self.data

    monkeypatch.setattr(
        requests, "get", lambda url, **kw: Reply(source_dir / url.rsplit("/", 1)[1])
    )


def test_a_rolling_day_is_identical_to_a_reference_day(provider, tmp_path, monkeypatch):
    """Same variables, dtype, fill, attributes, encoding, chunks and coordinates; same values."""
    serve_locally(monkeypatch, tmp_path)
    provider.run_days([pd.Timestamp("2025-12-30"), pd.Timestamp("2025-12-31")])
    provider.copy_rolling(tmp_path / "raw", TODAY)
    provider.run_rolling(tmp_path / "raw", today=TODAY)
    ds = stored(provider)
    assert ds.sizes["time"] == 6  # two archive, two filled gap days, two rolling
    for name in ds.data_vars:
        if name == "available":
            continue
        assert ds[name].dtype == np.float32
        assert ds[name].encoding["chunks"] == (1, 2, 3)
    reference = ds.isel(time=1)
    rolling = ds.isel(time=-1)
    assert set(reference.data_vars) == set(rolling.data_vars)
    for name in ds.data_vars:
        assert reference[name].attrs == rolling[name].attrs, name
        assert reference[name].encoding == rolling[name].encoding, name
    assert ds["bc_biomass"].attrs["long_name"] == "biomass emissions"
    seed = np.float32(qfed.SPECIES.index("bc"))
    last = ds["bc_biomass"].isel(time=-1).values
    assert last[0, 0] == np.float32(1e20) and (last.ravel()[1:] == seed).all()
    assert ds["lat"].attrs.get("units") == "degrees_north"


def test_copying_always_happens_but_committing_waits_for_the_archive(
    provider, tmp_path, monkeypatch
):
    """With the archive not yet in the store the raw files are kept and nothing is written."""
    serve_locally(monkeypatch, tmp_path)
    raw = tmp_path / "raw"
    assert provider.run_rolling(raw, today=TODAY) == 0
    assert len((raw / "manifest.jsonl").read_text().splitlines()) == 2 * len(qfed.SPECIES)
    assert len(provider.stored_times()) == 0


def test_rolling_days_are_bytes_with_raw_copies_and_a_dense_axis(provider, tmp_path, monkeypatch):
    """Gap days are explicit fill with available False, the reason and observation date kept."""
    import hashlib

    serve_locally(monkeypatch, tmp_path)
    raw = tmp_path / "raw"
    provider.run_days([pd.Timestamp("2025-12-30"), pd.Timestamp("2025-12-31")])
    provider.copy_rolling(raw, TODAY)
    assert provider.run_rolling(raw, today=TODAY) == 2
    assert provider.run_rolling(raw, today=TODAY) == 0  # idempotent
    rows = [json.loads(line) for line in (raw / "manifest.jsonl").read_text().splitlines()]
    assert len(rows) == 2 * len(qfed.SPECIES)
    for row in rows:
        assert hashlib.sha256((raw / row["name"]).read_bytes()).hexdigest() == row["sha256"]
    ds = stored(provider)
    days = pd.to_datetime(ds.time.values).strftime("%Y-%m-%d").tolist()
    assert days == [
        "2025-12-30",
        "2025-12-31",
        "2026-01-01",
        "2026-01-02",
        "2026-01-03",
        "2026-01-04",
    ]
    assert ds["available"].values.tolist() == [True, True, False, False, True, True]
    assert (ds["bc_biomass"].isel(time=2).values == np.float32(1e20)).all()
    attrs = json.loads(ds.attrs[qfed.UNPUBLISHED_ATTR])
    assert list(attrs) == ["2026-01-01..2026-01-02"]
    assert "first retained day was 2026-01-03" in attrs["2026-01-01..2026-01-02"]
    assert "observed on 2026-01-05" in attrs["2026-01-01..2026-01-02"]


def test_attributes_survive_every_commit(provider, tmp_path, monkeypatch):
    """unpublished_ranges and the provider's attributes are still there after more commits."""
    serve_locally(monkeypatch, tmp_path)
    provider.run_days([pd.Timestamp("2025-12-30"), pd.Timestamp("2025-12-31")])
    provider.copy_rolling(tmp_path / "raw", TODAY)
    provider.run_rolling(tmp_path / "raw", today=TODAY)
    before = json.loads(provider.group_attrs()[qfed.UNPUBLISHED_ATTR])
    day = dt.date(2026, 1, 5)
    for i, species in enumerate(qfed.SPECIES):
        write_file(tmp_path / f"qfed2.emis_{species}.061.{day:%Y%m%d}.nc4", day, float(i))
    provider._listings.clear()
    provider._lister = listing(
        {
            qfed.ARCHIVE: [dt.date(2025, 12, 30), dt.date(2025, 12, 31)],
            qfed.ROLLING: [*ROLLING_DAYS, day],
        }
    )
    assert provider.run_rolling(tmp_path / "raw", today=dt.date(2026, 1, 6)) == 1
    attrs = provider.group_attrs()
    assert json.loads(attrs[qfed.UNPUBLISHED_ATTR]) == before
    assert attrs["title"] == qfed.QfedProvider.attrs["title"]


def test_a_tampered_raw_file_is_quarantined_then_deleted_after_a_good_refetch(
    provider, tmp_path, monkeypatch
):
    """A mismatch renames the file, refetches, and drops the quarantined copy once verified."""
    serve_locally(monkeypatch, tmp_path)
    raw = tmp_path / "raw"
    provider.run_days([pd.Timestamp("2025-12-30"), pd.Timestamp("2025-12-31")])
    provider.copy_rolling(raw, TODAY)
    victim = raw / "qfed2.emis_bc.061.20260103.nc4"
    victim.write_bytes(victim.read_bytes()[:-1] + b"X")  # same size, other bytes
    assert provider.run_rolling(raw, today=TODAY) == 2
    assert victim.read_bytes() == (tmp_path / victim.name).read_bytes()
    assert not list(raw.glob("*.corrupt-*"))
    assert not (raw / "upstream_changed.jsonl").exists()


def test_a_changed_upstream_file_keeps_the_quarantined_copy_and_is_logged(
    provider, tmp_path, monkeypatch
):
    """If the refetched SHA differs from the manifest's, both are kept and the change is noted."""
    serve_locally(monkeypatch, tmp_path)
    raw = tmp_path / "raw"
    provider.copy_rolling(raw, TODAY)
    name = "qfed2.emis_bc.061.20260103.nc4"
    write_file(tmp_path / name, dt.date(2026, 1, 3), 99.0)  # NCCS now serves a different file
    (raw / name).write_bytes(b"corrupt")
    provider.verified_paths(dt.date(2026, 1, 3), raw)
    kept = list(raw.glob(f"{name}.corrupt-*"))
    assert len(kept) == 1 and kept[0].read_bytes() == b"corrupt"
    entry = json.loads((raw / "upstream_changed.jsonl").read_text().splitlines()[0])
    assert entry["name"] == name and entry["old_sha256"] != entry["new_sha256"]


def test_a_file_without_a_manifest_row_is_never_deleted(provider, tmp_path, monkeypatch):
    """With no row to match, the quarantined copy is kept even after a good refetch."""
    serve_locally(monkeypatch, tmp_path)
    raw = tmp_path / "raw"
    provider.copy_rolling(raw, TODAY)
    name = "qfed2.emis_bc.061.20260103.nc4"
    rows = [line for line in (raw / "manifest.jsonl").read_text().splitlines() if name not in line]
    (raw / "manifest.jsonl").write_text("\n".join(rows) + "\n")
    provider.verified_paths(dt.date(2026, 1, 3), raw)
    assert len(list(raw.glob(f"{name}.corrupt-*"))) == 1
    assert (raw / name).read_bytes() == (tmp_path / name).read_bytes()


def test_a_file_nccs_no_longer_has_raises_and_the_quarantined_copy_stays(
    provider, tmp_path, monkeypatch
):
    """Nothing is lost when the refetch is impossible."""
    serve_locally(monkeypatch, tmp_path)
    provider._sleep = lambda seconds: None
    raw = tmp_path / "raw"
    provider.copy_rolling(raw, TODAY)
    name = "qfed2.emis_bc.061.20260104.nc4"
    (raw / name).write_bytes(b"junk")
    (tmp_path / name).unlink()
    with pytest.raises(FileNotFoundError):
        provider.verified_paths(dt.date(2026, 1, 4), raw)
    assert [p.read_bytes() for p in raw.glob(f"{name}.corrupt-*")] == [b"junk"]


def test_a_missing_content_length_is_retried_then_raises(provider, tmp_path, monkeypatch):
    """No Content-Length means the copy cannot be checked: retry, then a clear error."""
    import requests

    serve_locally(monkeypatch, tmp_path)
    inner = requests.get

    def no_length(url, **kw):
        reply = inner(url, **kw)
        reply.headers = {}
        return reply

    monkeypatch.setattr(requests, "get", no_length)
    provider._sleep = lambda seconds: None
    with pytest.raises(OSError, match="no Content-Length"):
        provider.fetch_raw(dt.date(2026, 1, 3), tmp_path / "raw")


def test_a_non_identity_scale_or_offset_is_refused(provider, tmp_path):
    """Appends cannot rescale, so a file with a real scale_factor is refused."""
    day = dt.date(2026, 1, 3)
    paths = []
    for i, species in enumerate(qfed.SPECIES):
        path = tmp_path / f"qfed2.emis_{species}.061.{day:%Y%m%d}.nc4"
        write_file(path, day, float(i))
        paths.append(path)
    with h5py.File(paths[0], "r+") as f:
        f["biomass"].attrs["scale_factor"] = np.float32(2.0)
    with pytest.raises(RuntimeError, match="scale_factor is not 1.0"):
        provider.local_dataset(paths)


def test_gap_days_must_follow_the_last_day(provider):
    """commit_gap checks the day after the store's last itself."""
    provider.run_days([pd.Timestamp("2025-12-30")])
    with pytest.raises(ev.GranuleRefused, match="start the day after"):
        provider.commit_gap([dt.date(2026, 1, 2)], "why")


def test_a_gap_day_that_is_published_later_is_rewritten_in_a_new_commit(
    provider, tmp_path, monkeypatch
):
    """The fill is replaced by the real day; ranges split and the revision is noted."""
    serve_locally(monkeypatch, tmp_path)
    raw = tmp_path / "raw"
    provider.run_days([pd.Timestamp("2025-12-30"), pd.Timestamp("2025-12-31")])
    provider.copy_rolling(raw, TODAY)
    provider.run_rolling(raw, today=TODAY)
    day = dt.date(2026, 1, 1)
    source_files = []
    for i, species in enumerate(qfed.SPECIES):
        path = tmp_path / f"qfed2.emis_{species}.061.{day:%Y%m%d}.nc4"
        write_file(path, day, float(i) + 0.5)
        source_files.append(path)
    provider._listings.clear()
    provider._lister = listing(
        {
            qfed.ARCHIVE: [dt.date(2025, 12, 30), dt.date(2025, 12, 31)],
            qfed.ROLLING: [day, *ROLLING_DAYS],
        }
    )
    commits = len(list(provider.get_icechunk_repo().ancestry(branch="main")))
    provider.run_rolling(raw, today=TODAY)
    assert len(list(provider.get_icechunk_repo().ancestry(branch="main"))) == commits + 1
    ds = stored(provider)
    assert ds["available"].values.tolist() == [True, True, True, False, True, True]
    assert float(ds["bc_biomass"].isel(time=2).values.ravel()[1]) == qfed.SPECIES.index("bc") + 0.5
    assert list(json.loads(ds.attrs[qfed.UNPUBLISHED_ATTR])) == ["2026-01-02..2026-01-02"]
    assert "2026-01-01" in json.loads(ds.attrs[qfed.REVISIONS_ATTR])[0]


def test_a_gap_day_now_in_the_archive_raises(provider, tmp_path, monkeypatch):
    """Archive references cannot be rewritten here: raise loudly, never skip."""
    serve_locally(monkeypatch, tmp_path)
    raw = tmp_path / "raw"
    provider.run_days([pd.Timestamp("2025-12-30"), pd.Timestamp("2025-12-31")])
    provider.copy_rolling(raw, TODAY)
    provider.run_rolling(raw, today=TODAY)
    provider._listings[(qfed.ARCHIVE, 2026, 1)] = {dt.date(2026, 1, 1): set(qfed.SPECIES)}
    with pytest.raises(RuntimeError, match="now published in the archive"):
        provider.run_rolling(raw, today=TODAY)


def test_gaps_are_not_filled_when_the_raw_manifest_was_missing(provider, tmp_path, monkeypatch):
    """Without the raw history the store is never filled up to the first retained day."""
    serve_locally(monkeypatch, tmp_path)
    provider.run_days([pd.Timestamp("2025-12-30"), pd.Timestamp("2025-12-31")])
    with pytest.raises(RuntimeError, match="raw manifest was missing"):
        provider.run_rolling(tmp_path / "raw", today=TODAY)
    assert provider.last_day() == dt.date(2025, 12, 31)


def test_a_partial_day_escalates_after_three_days_and_when_it_rolls_off(
    local_config, source, tmp_path, monkeypatch
):
    """Waiting is logged twice, then raises naming the day; a rolled-off partial day raises."""
    serve_locally(monkeypatch, tmp_path)
    source["make"](dt.date(2025, 12, 31), dt.date(2026, 1, 1), dt.date(2026, 1, 2))
    partial = {dt.date(2026, 1, 1): qfed.SPECIES[:5]}
    rolling = [dt.date(2026, 1, 1), dt.date(2026, 1, 2)]
    lister = listing({qfed.ARCHIVE: [dt.date(2025, 12, 31)], qfed.ROLLING: rolling}, partial)
    p = qfed.QfedProvider(config=local_config, opener=source["opener"], lister=lister)
    p.run_days([pd.Timestamp("2025-12-31")])
    raw = tmp_path / "raw"
    for offset in range(2):
        p._listings.clear()
        assert p.run_rolling(raw, today=TODAY + dt.timedelta(days=offset)) == 0
    p._listings.clear()
    with pytest.raises(RuntimeError, match="2026-01-01 has been incomplete on 3"):
        p.run_rolling(raw, today=TODAY + dt.timedelta(days=2))
    # the partial day rolls off: the listing now starts later
    p._listings.clear()
    p._lister = listing(
        {qfed.ARCHIVE: [dt.date(2025, 12, 31)], qfed.ROLLING: [dt.date(2026, 1, 2)]}
    )
    with pytest.raises(RuntimeError, match="rolled off"):
        p.run_rolling(raw, today=TODAY)


def test_a_partial_rolling_day_stops_the_run(local_config, source, tmp_path, monkeypatch):
    """The first incomplete day waits and nothing after it is written."""
    serve_locally(monkeypatch, tmp_path)
    source["make"](dt.date(2025, 12, 31), dt.date(2026, 1, 1), dt.date(2026, 1, 2))
    rolling = [dt.date(2026, 1, 1), dt.date(2026, 1, 2)]
    lister = listing(
        {qfed.ARCHIVE: [dt.date(2025, 12, 31)], qfed.ROLLING: rolling},
        partial={dt.date(2026, 1, 1): qfed.SPECIES[:5]},
    )
    p = qfed.QfedProvider(config=local_config, opener=source["opener"], lister=lister)
    p.run_days([pd.Timestamp("2025-12-31")])
    assert p.run_rolling(tmp_path / "raw", today=TODAY) == 0
    assert p.last_day() == dt.date(2025, 12, 31)


def test_a_missing_day_inside_the_rolling_range_raises(local_config, source, tmp_path, monkeypatch):
    """Not before the first retained day and not listed: missed by ingest, loudly."""
    serve_locally(monkeypatch, tmp_path)
    source["make"](dt.date(2025, 12, 31), dt.date(2026, 1, 1), dt.date(2026, 1, 3))
    lister = listing(
        {
            qfed.ARCHIVE: [dt.date(2025, 12, 31)],
            qfed.ROLLING: [dt.date(2026, 1, 1), dt.date(2026, 1, 3)],
        }
    )
    p = qfed.QfedProvider(config=local_config, opener=source["opener"], lister=lister)
    p.run_days([pd.Timestamp("2025-12-31")])
    with pytest.raises(RuntimeError, match="missed by ingest"):
        p.run_rolling(tmp_path / "raw", today=TODAY)
    assert p.last_day() == dt.date(2026, 1, 1)


def test_open_remote_backs_off_and_then_raises(local_config, monkeypatch):
    """Transfer errors are retried with growing pauses and then raised."""
    import virtualizarr as vz

    pauses = []
    p = qfed.QfedProvider(config=local_config, sleep=pauses.append)

    def boom(*args, **kwargs):
        raise OSError("slow down")

    monkeypatch.setattr(vz, "open_virtual_dataset", boom)
    monkeypatch.setattr("obstore.store.HTTPStore.from_url", lambda *a, **k: FakeHttp(b"x"))
    with pytest.raises(OSError, match="slow down"):
        p.open_remote(qfed.file_url("bc", dt.date(2025, 12, 30)))
    assert all(b <= p <= 1.5 * b for p, b in zip(pauses, (5, 10, 20))) and len(pauses) == 3


class FakeHttp:
    """A stand-in for ``HTTPStore`` that serves one body for any key."""

    def __init__(self, body: bytes, size: int | None = None):
        """Serve ``body``, reporting ``size`` (its length by default) in the metadata."""
        self.body, self.size = body, len(body) if size is None else size

    def get(self, key: str):
        """A reply with ``meta["size"]`` and ``bytes()``."""
        body, size = self.body, self.size

        class Reply:
            meta = {"size": size}

            def bytes(self):
                return body

        return Reply()


def write_nc4(directory: pathlib.Path) -> bytes:
    """A small compressed, chunked netCDF4-style file with the QFED variable names."""
    import h5py

    path = directory / "f.nc4"
    with h5py.File(path, "w") as f:
        scales = {
            "time": f.create_dataset("time", data=np.array([720.0])),
            "lat": f.create_dataset("lat", data=np.linspace(-89.95, 89.95, 40)),
            "lon": f.create_dataset("lon", data=np.linspace(-179.95, 179.95, 80)),
        }
        for name, scale in scales.items():
            scale.make_scale(name)
        for name in ("biomass", "biomass_gl", "biomass_xf"):
            data = f.create_dataset(
                name,
                data=np.random.default_rng(1).random((1, 40, 80), dtype="float32"),
                chunks=(1, 20, 40),
                compression="gzip",
            )
            for axis, scale in enumerate(scales.values()):
                data.dims[axis].attach_scale(scale)
    return path.read_bytes()


def test_the_memory_path_makes_the_same_references_as_a_plain_store(tmp_path, monkeypatch):
    """Same URL, same chunks: paths, offsets and lengths equal for every variable."""
    import virtualizarr as vz
    from obspec_utils.registry import ObjectStoreRegistry
    from obstore.store import LocalStore

    url = qfed.file_url("bc", dt.date(2025, 12, 30))
    key = url.removeprefix(qfed.HOST).lstrip("/")
    body = write_nc4(tmp_path)
    target = tmp_path / "served" / key
    target.parent.mkdir(parents=True)
    target.write_bytes(body)

    plain = vz.open_virtual_dataset(
        url,
        registry=ObjectStoreRegistry({qfed.HOST: LocalStore(str(tmp_path / "served"))}),
        parser=vz.parsers.HDFParser(),
        loadable_variables=["lat", "lon", "time"],
    )
    monkeypatch.setattr("obstore.store.HTTPStore.from_url", lambda *a, **k: FakeHttp(body))
    memory = qfed.QfedProvider().open_remote(url)
    assert set(plain.data_vars) == set(memory.data_vars) == {"biomass", "biomass_gl", "biomass_xf"}
    for name in plain.data_vars:
        assert plain[name].data.manifest.dict() == memory[name].data.manifest.dict()
        assert len(memory[name].data.manifest.dict()) == 4
        assert all(c["path"] == url for c in memory[name].data.manifest.dict().values())


def test_an_oversized_file_is_refused_before_it_is_parsed(local_config, monkeypatch):
    """A body over the cap raises naming the URL, without a retry or a parse."""
    import virtualizarr as vz

    url = qfed.file_url("bc", dt.date(2025, 12, 30))
    pauses = []

    def never(*args, **kwargs):
        raise AssertionError("parsed")

    monkeypatch.setattr(vz, "open_virtual_dataset", never)
    monkeypatch.setattr(
        "obstore.store.HTTPStore.from_url",
        lambda *a, **k: FakeHttp(b"x", size=qfed.MAX_FILE_BYTES + 1),
    )
    with pytest.raises(qfed.FileTooLarge, match="qfed2.emis_bc.061.20251230.nc4"):
        qfed.QfedProvider(config=local_config, sleep=pauses.append).open_remote(url)
    assert pauses == []


def test_the_fetch_sets_a_timeout(local_config, monkeypatch):
    """The HTTP client is built with an explicit timeout."""
    import virtualizarr as vz

    seen = {}

    def from_url(url, **kwargs):
        seen.update(kwargs)
        return FakeHttp(b"x")

    monkeypatch.setattr("obstore.store.HTTPStore.from_url", from_url)
    monkeypatch.setattr(vz, "open_virtual_dataset", lambda *a, **k: xr.Dataset())
    qfed.QfedProvider(config=local_config).open_remote(qfed.file_url("bc", dt.date(2025, 12, 30)))
    assert seen["client_options"] == {"timeout": qfed.TIMEOUT}
