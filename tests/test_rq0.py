"""Tests of the rq0 Level 1 radar references, on synthetic zips served from local files."""

import datetime as dt
import io
import zipfile
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import zarr
from test_odim_pvol import BASE, SWEEPS, build_volume

from planetary_datasets.providers.odim import pvol, rq0

SITE = "2"
DAY = BASE.date()


def _name(minute: int) -> str:
    stamp = BASE + dt.timedelta(minutes=minute)
    return f"{SITE}_{stamp:%Y%m%d_%H%M%S}.pvol.h5"


def _stamped(raw: bytes, minute: int) -> bytes:
    """The volume with the date and time of its own, 21 s after the nominal minute."""
    import h5py

    stamp = BASE + dt.timedelta(minutes=minute, seconds=21)
    buffer = io.BytesIO(raw)
    with h5py.File(buffer, "r+") as h5:
        h5["what"].attrs.update(
            {"date": f"{stamp:%Y%m%d}".encode(), "time": f"{stamp:%H%M%S}".encode()}
        )
    return buffer.getvalue()


def write_zip(
    root: Path, day: dt.date, minutes, stored: tuple = (), sweeps=SWEEPS, comment: bytes = b""
) -> dict:
    """The day's zip under ``root`` with a ``_file_list`` entry and one volume per minute."""
    path = (
        root / "fileServer" / "rq0" / SITE / str(day.year) / "vol" / f"{SITE}_{day:%Y%m%d}.pvol.zip"
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    written = {}
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.comment = comment
        archive.writestr("_file_list", "list\n")
        for minute in minutes:
            raw, codes = build_volume(minute, sweeps=sweeps, seed=minute)
            raw = _stamped(raw, minute)
            method = zipfile.ZIP_STORED if minute in stored else zipfile.ZIP_DEFLATED
            archive.writestr(zipfile.ZipInfo(_name(minute)), raw, compress_type=method)
            written[_name(minute)] = (raw, codes)
    return written


class LocalSource(rq0.Source):
    """Serves ``rq0.HOST`` from ``root``, with the catalogue and Range of the real server."""

    def __init__(self, root: Path, modified: str = "2099-06-16T19:45:48Z"):
        """Serve ``root``; zips are listed as modified at ``modified``."""
        super().__init__()
        self.root = root
        self.modified = modified
        self.requests = []

    def request(self, url, byte_range=None, method="GET"):
        """Answer like the server, from local files."""
        self.requests.append((url, byte_range))
        relative = url.removeprefix(rq0.HOST + "/")
        if relative.startswith("catalog/rq0/"):
            return self._catalog(relative.removeprefix("catalog/rq0/")), {}
        local = Path(url.removeprefix("file://")) if url.startswith("file://") else None
        data = (local or self.root / relative).read_bytes()
        if method == "HEAD":
            stamp = pd.Timestamp(self.modified).strftime("%a, %d %b %Y %H:%M:%S GMT")
            return b"", {"Content-Length": str(len(data)), "Last-Modified": stamp}
        if byte_range is None:
            return data, {}
        first, _, last = byte_range.partition("-")
        if not first:
            start, stop = max(len(data) - int(last), 0), len(data)
        else:
            start, stop = int(first), int(last) + 1
        return data[start:stop], {"Content-Range": f"bytes {start}-{stop - 1}/{len(data)}"}

    def _catalog(self, relative: str) -> bytes:
        if relative == "catalog.xml":
            return f'<catalogRef ID="rq0/{SITE}" name="{SITE}"/>'.encode()
        site, year, _, _ = relative.split("/")
        folder = self.root / "fileServer" / "rq0" / site / year / "vol"
        if not folder.is_dir():
            raise RuntimeError(f"{relative}: status 404")
        body = "".join(
            f'<dataset name="{p.name}" ID="x"><dataSize units="Gbytes">1</dataSize>'
            f'<date type="modified">{self.modified}</date></dataset>'
            for p in sorted(folder.glob("*.zip"))
        )
        return f"<catalog>{body}</catalog>".encode()


@pytest.fixture
def site_repo(tmp_path, monkeypatch):
    """An empty store over the local ``served`` directory, and that directory."""
    import icechunk

    root = tmp_path / "served"
    root.mkdir()
    base = f"file://{root}/fileServer/rq0/"
    monkeypatch.setattr(rq0, "SOURCE", base)
    rq0.register_codec()
    storage = icechunk.local_filesystem_storage(str(tmp_path / "site.icechunk"))
    config = icechunk.RepositoryConfig.default()
    config.set_virtual_chunk_container(
        icechunk.VirtualChunkContainer(
            base, icechunk.local_filesystem_store(str(root / "fileServer" / "rq0"))
        )
    )
    credentials = icechunk.containers_credentials({base: None})
    repo = icechunk.Repository.create(storage, config, authorize_virtual_chunk_access=credentials)
    return repo, root


def _open(repo):
    return zarr.open_group(repo.readonly_session("main").store, mode="r")


def test_directory_lists_entries_with_their_spans(tmp_path):
    """Every entry's span runs from its local header to the next, and inflates to the file."""
    written = write_zip(tmp_path, DAY, (0, 5, 10), stored=(5,))
    source = LocalSource(tmp_path)
    url = f"{rq0.SOURCE}{SITE}/2025/vol/{SITE}_20250615.pvol.zip"
    entries = rq0.read_directory(source, url)
    assert set(entries) == {"_file_list", *written}
    spans = sorted((e.offset, e.length) for e in entries.values())
    assert all(a + n == b for (a, n), (b, _) in zip(spans, spans[1:]))
    for name, (raw, _) in written.items():
        entry = entries[name]
        data, _ = source.request(url, f"{entry.offset}-{entry.offset + entry.length - 1}")
        assert rq0.inflate_entry(data) == raw and entry.size == len(raw)
    assert entries[_name(5)].method == 0 and entries[_name(0)].method == 8


def test_inflate_refuses_what_is_not_an_entry():
    """Bytes that are not a whole zip entry raise."""
    with pytest.raises(rq0.ZipError):
        rq0.inflate_entry(b"not a zip entry at all, not at all")
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("a", np.random.default_rng(0).bytes(5000))
    with pytest.raises(rq0.ZipError):
        rq0.inflate_entry(buffer.getvalue()[:500])


def test_listing_skips_entries_that_are_not_volumes(tmp_path):
    """The listing keeps volumes only and reads each zip's directory once."""
    write_zip(tmp_path, DAY, (0, 5))
    source = LocalSource(tmp_path)
    days = [DAY - dt.timedelta(days=1), DAY]
    rows = rq0.list_site_days(SITE, days, source)
    assert list(rows["time"]) == [BASE, BASE + dt.timedelta(minutes=5)]
    assert rows["key"][0] == f"{SITE}/2025/vol/{SITE}_20250615.pvol.zip#{_name(0)}"
    assert rq0.list_sites(source) == [SITE]


def test_store_reads_back_the_codes_through_the_zip_codec(site_repo):
    """Codes read through the virtual references equal the codes written, from one zip entry."""
    repo, root = site_repo
    written = write_zip(root, DAY, (0, 5, 10), stored=(5,))
    source = LocalSource(root)
    rows = rq0.list_site_days(SITE, [DAY], source)
    out = pvol.ingest_rows(
        rows,
        repo,
        rq0.SOURCE,
        source,
        rq0.fetch,
        batch_volumes=None,
        workers=2,
        indexer=rq0.index_row,
        writer=rq0.WRITE,
    )
    assert (out["volumes"], out["referenced"], out["sweeps"]) == (3, 3, 9)
    assert out["refs"] == 3 * 5
    group = _open(repo)
    for i, (raw, codes) in enumerate(written.values()):
        for (dataset, quantity), expected in codes.items():
            elangle, rscale = SWEEPS[int(dataset[7:]) - 1][:2]
            name = f"sweep_{elangle:05.2f}_{rscale:g}m"
            got = group[name][quantity][i]
            assert got.dtype == expected.dtype and np.array_equal(got, expected)
    codecs = group["sweep_00.30_500m"]["DBZH"].metadata.to_dict()["codecs"]
    assert list(codecs) == [
        {
            "name": rq0.CODEC,
            "configuration": {
                "quantity": "DBZH",
                "elangle": "00.30",
                "rscale": 500.0,
                "nrays": 40,
                "nbins": 50,
                "nth": 0,
            },
        }
    ]
    result = pvol.readback(repo, rows, source, rq0.fetch)
    assert result["mismatches"] == [] and result["quantities"] == 15


def test_virtual_chunks_point_at_the_zip_not_the_member(site_repo):
    """References name the zip file, and the zip is what Icechunk fetches."""
    repo, root = site_repo
    write_zip(root, DAY, (0,))
    source = LocalSource(root)
    rows = rq0.list_site_days(SITE, [DAY], source)
    pvol.ingest_rows(
        rows, repo, rq0.SOURCE, source, rq0.fetch, indexer=rq0.index_row, writer=rq0.WRITE
    )
    session = repo.readonly_session("main")
    location = zarr.open_group(session.store, mode="r")["sweep_00.30_500m"]["DBZH"]
    assert location.shape[0] == 1
    refs = session.all_virtual_chunk_locations()
    assert refs and all(r.endswith(f"{SITE}_20250615.pvol.zip") for r in refs)


def test_forward_commits_each_settled_day_and_records_the_licence(site_repo):
    """Zips modified under :data:`FORWARD_SETTLE` ago wait; each day is one commit."""
    repo, root = site_repo
    write_zip(root, DAY, (0, 5))
    write_zip(root, DAY + dt.timedelta(days=1), (24 * 60, 24 * 60 + 5))
    source = LocalSource(root, modified="2025-06-16T19:45:48Z")

    def commits():
        return [c.message for c in repo.ancestry(branch="main") if "volumes" in c.message]

    now = dt.datetime(2025, 6, 17, 0, 0, tzinfo=dt.timezone.utc)
    out = rq0.forward(SITE, repo=repo, now=now, source=source, start="2025-06-15", workers=2)
    assert out["volumes"] == 0 and commits() == []
    now = dt.datetime(2025, 6, 17, 2, 0, tzinfo=dt.timezone.utc)
    out = rq0.forward(SITE, repo=repo, now=now, source=source, start="2025-06-15", workers=2)
    assert out["volumes"] == 4 and len(commits()) == 2
    again = rq0.forward(SITE, repo=repo, now=now, source=source, workers=2)
    assert again["volumes"] == 0 and again["late"] == 0
    group = _open(repo)
    assert group["volumes/time"].shape == (4,)
    assert group.attrs["license"] == "CC-BY-4.0"
    assert "Bureau of Meteorology" in group.attrs["attribution"]
    assert "Level 2" in group.attrs["level"]
    assert group.attrs["radar_number"] == SITE
    assert rq0.read_directory is not None
    with pytest.raises(ValueError):
        rq0.forward(SITE, repo=repo, now=now, source=source, start="2025-06-14", workers=2)


def test_store_prefix_takes_only_radar_numbers():
    """Only radar numbers make a store prefix."""
    assert rq0.store_prefix("2") == "bkr/precipradar/rq0/2.icechunk"
    with pytest.raises(ValueError):
        rq0.store_prefix("../x")
    assert rq0.FORWARD_START == pd.Timestamp("2027-01-01")


def test_readback_can_check_a_subset_of_each_volume(site_repo):
    """A readback with ``per_volume`` compares only that many quantity-sweeps."""
    repo, root = site_repo
    write_zip(root, DAY, (0, 5))
    source = LocalSource(root)
    rows = rq0.list_site_days(SITE, [DAY], source)
    pvol.ingest_rows(
        rows, repo, rq0.SOURCE, source, rq0.fetch, indexer=rq0.index_row, writer=rq0.WRITE
    )
    result = pvol.readback(repo, rows, source, rq0.fetch, per_volume=3)
    assert result["mismatches"] == [] and result["quantities"] == 6


def test_a_damaged_entry_raises_instead_of_reading_as_fill(site_repo):
    """A flipped byte, a short entry or a swapped size fails the read, never returns fill."""
    repo, root = site_repo
    write_zip(root, DAY, (0,))
    source = LocalSource(root)
    rows = rq0.list_site_days(SITE, [DAY], source)
    pvol.ingest_rows(
        rows, repo, rq0.SOURCE, source, rq0.fetch, indexer=rq0.index_row, writer=rq0.WRITE
    )
    key = rows["key"][0]
    entry = rq0._entry(source, key)
    path = root / "fileServer" / "rq0" / key.partition("#")[0]
    good = path.read_bytes()
    span = good[entry.offset : entry.offset + entry.length]
    assert rq0.inflate_entry(span)
    for bad in (span[:-200], span[:300] + bytes([span[300] ^ 255]) + span[301:]):
        with pytest.raises(rq0.ZipError):
            rq0.inflate_entry(bad)
    header = bytearray(span)
    header[22:26] = (1).to_bytes(4, "little")
    with pytest.raises(rq0.ZipError):
        rq0.inflate_entry(bytes(header))
    path.write_bytes(
        good[: entry.offset + 400]
        + bytes([good[entry.offset + 400] ^ 255])
        + good[entry.offset + 401 :]
    )
    with pytest.raises(Exception, match="(?i)zip|deflate|crc|checksum"):
        _open(repo)["sweep_00.30_500m"]["DBZH"][0]


def test_workers_are_capped_and_early_days_need_a_local_store(monkeypatch):
    """More than 20 connections, or a shared store before the start, is refused."""
    with pytest.raises(ValueError):
        rq0.check_workers(rq0.MAX_WORKERS + 1)
    monkeypatch.delenv("ICECHUNK_LOCAL_PATH", raising=False)
    with pytest.raises(SystemExit):
        rq0.main(["--site", "2", "--start", "2026-11-01", "--end", "2026-11-02"])


def test_a_wrong_entry_name_is_refused_and_variants_match_their_shape(site_repo):
    """An entry other than the listed one raises; a codec with other nrays or nbins finds none."""
    repo, root = site_repo
    written = write_zip(root, DAY, (0, 5))
    source = LocalSource(root)
    rows = rq0.list_site_days(SITE, [DAY], source)
    entry = rq0._entry(source, rows["key"][1])
    path = root / "fileServer" / "rq0" / rows["key"][1].partition("#")[0]
    span = path.read_bytes()[entry.offset : entry.offset + entry.length]
    assert rq0.inflate_entry(span, _name(5))
    with pytest.raises(rq0.ZipError):
        rq0.inflate_entry(span, _name(0))
    raw = written[_name(0)][0]
    assert rq0.read_quantity(raw, "DBZH", "00.30", 500.0, 40, 50).shape == (40, 50)
    with pytest.raises(rq0.ZipError):
        rq0.read_quantity(raw, "DBZH", "00.30", 500.0, 40, 51)


def _ingest(repo, root, **kwargs):
    source = LocalSource(root)
    rows = rq0.list_site_days(SITE, [DAY], source)
    out = pvol.ingest_rows(
        rows, repo, rq0.SOURCE, source, rq0.fetch, indexer=rq0.index_row, writer=rq0.WRITE, **kwargs
    )
    return out, rows, source


def test_repeated_elevations_are_stored_in_occurrence_groups(site_repo):
    """Two sweeps at one elevation, exact or equal to 0.01 degrees, are both stored and read."""
    repo, root = site_repo
    sweeps = [
        (0.5, 500.0, 50, ("DBZH",), False),
        (0.5, 500.0, 50, ("DBZH",), False),
        (0.501, 500.0, 50, ("DBZH",), False),
        (0.51, 500.0, 50, ("DBZH",), False),
        (1.5, 500.0, 50, ("DBZH",), False),
    ]
    written = write_zip(root, DAY, (0, 5), sweeps=sweeps)
    out, rows, source = _ingest(repo, root)
    assert (out["volumes"], out["referenced"], out["sweeps"]) == (2, 2, 10)
    group = _open(repo)
    assert sorted(k for k in group.group_keys() if k.startswith("sweep")) == [
        "sweep_00.50_500m",
        "sweep_00.50_500m_n1",
        "sweep_00.50_500m_n2",
        "sweep_00.51_500m",
        "sweep_01.50_500m",
    ]
    for i, (_, codes) in enumerate(written.values()):
        for name, dataset in (
            ("sweep_00.50_500m", "dataset1"),
            ("sweep_00.50_500m_n1", "dataset2"),
            ("sweep_00.50_500m_n2", "dataset3"),
            ("sweep_00.51_500m", "dataset4"),
            ("sweep_01.50_500m", "dataset5"),
        ):
            assert np.array_equal(group[name]["DBZH"][i], codes[(dataset, "DBZH")])
    assert not any(rows["key"].isin(set(_open(repo)["volumes/problem"][:])))
    result = pvol.readback(repo, rows, source, rq0.fetch, number_sweeps=True)
    assert result["mismatches"] == [] and result["quantities"] == 10


def test_a_zip_comment_with_the_end_signature_does_not_fool_the_directory(tmp_path):
    """The end record is the one whose comment runs to the end of the file."""
    comment = b"junk PK\x05\x06" + bytes(18) + b" more"
    written = write_zip(tmp_path, DAY, (0, 5), comment=comment)
    url = f"{rq0.SOURCE}{SITE}/2025/vol/{SITE}_20250615.pvol.zip"
    entries = rq0.read_directory(LocalSource(tmp_path), url)
    assert set(entries) == {"_file_list", *written}


def test_a_central_directory_that_does_not_fit_is_refused(tmp_path):
    """A directory reaching past its end record, or entries outside the data, raise."""
    write_zip(tmp_path, DAY, (0,))
    path = tmp_path / "fileServer" / "rq0" / SITE / "2025" / "vol" / f"{SITE}_20250615.pvol.zip"
    raw = bytearray(path.read_bytes())
    at = raw.rfind(b"PK\x05\x06")
    raw[at + 12 : at + 16] = (10**6).to_bytes(4, "little")
    path.write_bytes(bytes(raw))
    url = f"{rq0.SOURCE}{SITE}/2025/vol/{SITE}_20250615.pvol.zip"
    with pytest.raises(rq0.ZipError):
        rq0.read_directory(LocalSource(tmp_path), url)


def test_a_zip_changed_since_the_listing_is_refused(tmp_path):
    """Last-Modified of the zip has to be the catalogue's date."""
    write_zip(tmp_path, DAY, (0,))
    source = LocalSource(tmp_path)
    source.modified = "2099-06-16T19:45:48Z"
    url = f"{rq0.SOURCE}{SITE}/2025/vol/{SITE}_20250615.pvol.zip"
    assert rq0.read_directory(source, url, pd.Timestamp("2099-06-16T19:45:48"))
    with pytest.raises(rq0.ZipError, match="Last-Modified"):
        rq0.read_directory(source, url, pd.Timestamp("2099-06-17T19:45:48"))


def test_a_range_answer_has_to_be_the_range_asked():
    """Wrong or missing Content-Range, or a short body, raises."""
    good = {"Content-Range": "bytes 10-19/100"}
    rq0.check_range("u", "10-19", good, 10)
    for headers, length in (({}, 10), ({"Content-Range": "bytes 0-9/100"}, 10), (good, 9)):
        with pytest.raises(RuntimeError):
            rq0.check_range("u", "10-19", headers, length)


def test_the_codec_refuses_an_entry_of_another_volume(site_repo):
    """An entry whose name or own time is not the volume's raises."""
    repo, root = site_repo
    written = write_zip(root, DAY, (0, 60))
    raw = written[_name(0)][0]
    assert rq0.read_quantity(raw, "DBZH", "00.30", 500.0, member=_name(0)).shape == (40, 50)
    with pytest.raises(rq0.ZipError, match="holds the volume"):
        rq0.read_quantity(raw, "DBZH", "00.30", 500.0, member=_name(60))
    with pytest.raises(rq0.ZipError, match="not a volume entry"):
        rq0.read_quantity(raw, "DBZH", "00.30", 500.0, member="_file_list")
    entry = b"PK\x03\x04" + bytes(22) + (5).to_bytes(2, "little") + bytes(2) + b"a.b.c"
    assert rq0.entry_name(entry) == "a.b.c"


def test_the_writer_claim_excludes_a_second_writer(site_repo):
    """While one writer holds the store another is refused."""
    repo, root = site_repo
    write_zip(root, DAY, (0,))
    pvol.claim_writer(repo, "backfill")
    with pytest.raises(pvol.WriterError):
        with rq0.writer_claim(repo):
            pass
    pvol.release_writer(repo, "backfill")
    with rq0.writer_claim(repo):
        held = _open(repo).attrs["writer"]
        assert held.startswith(f"{rq0.WRITER}@")
        with pytest.raises(pvol.WriterError):
            with rq0.writer_claim(repo):
                pass
    assert not _open(repo).attrs.get("writer")
    assert rq0.claim_name() != rq0.claim_name()


def test_main_indexes_only_settled_days_and_records_the_start(site_repo, monkeypatch):
    """The CLI leaves out a zip modified under the settle time and records the forward start."""
    repo, root = site_repo
    write_zip(root, DAY, (0, 5))
    source = LocalSource(root, modified=f"{dt.datetime.now(dt.timezone.utc):%Y-%m-%dT%H:%M:%SZ}")
    monkeypatch.setenv("ICECHUNK_LOCAL_PATH", "/unused")
    monkeypatch.setattr(rq0, "Source", lambda: source)
    monkeypatch.setattr(rq0, "open_site_repo", lambda site, create=True: repo)
    rq0.main(["--site", SITE, "--start", "2025-06-15", "--end", "2025-06-16"])
    assert "volumes" not in _open(repo) or _open(repo)["volumes"]["time"].shape == (0,)
    source.modified = "2025-06-16T19:45:48Z"
    source.zips.clear()
    source.catalogs.clear()
    rq0.main(["--site", SITE, "--start", "2025-06-15", "--end", "2025-06-16"])
    group = _open(repo)
    assert group["volumes"]["time"].shape == (2,)
    assert group.attrs["start"] == "2025-06-15T00:00:00Z"


def test_a_zip_older_than_the_relist_window_is_not_dropped(site_repo):
    """A catalogued zip with no volume in the store is listed again whatever its age."""
    repo, root = site_repo
    write_zip(root, DAY, (0, 5))
    write_zip(root, DAY + dt.timedelta(days=20), (20 * 24 * 60,))
    source = LocalSource(root, modified="2025-06-16T19:45:48Z")
    now = dt.datetime(2025, 7, 20, tzinfo=dt.timezone.utc)
    start = pd.Timestamp("2025-06-01")
    out = rq0.forward(SITE, repo=repo, now=now, source=source, start=start, workers=2)
    assert out["volumes"] == 3
    assert rq0.unrecorded_days(rq0.held_zips(repo), source, SITE, start, now.date()) == []
    write_zip(root, DAY + dt.timedelta(days=3), (3 * 24 * 60,))
    source.catalogs.clear()
    assert rq0.unrecorded_days(rq0.held_zips(repo), source, SITE, start, now.date()) == [
        DAY + dt.timedelta(3)
    ]
    again = rq0.forward(SITE, repo=repo, now=now, source=source, workers=2)
    assert again["late"] == 1


def test_a_key_with_a_hash_is_refused_without_a_locate_function(site_repo):
    """Only a source that says how to find the object may use composite keys."""
    repo, root = site_repo
    write_zip(root, DAY, (0,))
    source = LocalSource(root)
    rows = rq0.list_site_days(SITE, [DAY], source)
    with pytest.raises(ValueError, match="locate"):
        pvol.ingest_rows(
            rows,
            repo,
            rq0.SOURCE,
            source,
            rq0.fetch,
            indexer=rq0.index_row,
            writer=pvol.write_batch,
        )
    assert pvol._location("a/b.h5", None) == "a/b.h5"


def test_ord_merge_keeps_the_names_it_had(tmp_path):
    """Repeated elevations in an ORD scan are not numbered: group names stay as on main."""
    sweeps = [
        (0.5, 500.0, 50, ("DBZH",), False),
        (0.501, 500.0, 50, ("DBZH",), False),
        (0.504, 500.0, 50, ("DBZH",), False),
        (1.5, 500.0, 50, ("DBZH",), False),
    ]
    raw, _ = build_volume(0, sweeps=sweeps)
    index = pvol.index_volume(raw)
    merged = pvol.merge_volumes([("k", None, index)], series="0.5_1.5", tolerance=0.01)
    assert [s.base for s in merged.sweeps] == [
        "sweep_00.50_500m",
        "sweep_00.50_500m",
        "sweep_00.50_500m",
        "sweep_01.50_500m",
    ]
    assert [s.nth for s in merged.sweeps] == [0, 0, 0, 0]
    assert pvol.occurrence_numbers(merged.sweeps, [0.5, 0.5, 0.5, 1.5], 4) == [0, 1, 2, 0]
    pvol.number_occurrences(index.sweeps)
    assert [s.base for s in index.sweeps] == [
        "sweep_00.50_500m",
        "sweep_00.50_500m_n1",
        "sweep_00.50_500m_n2",
        "sweep_01.50_500m",
    ]
