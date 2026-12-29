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


def write_zip(root: Path, day: dt.date, minutes, stored: tuple = ()) -> dict:
    """The day's zip under ``root`` with a ``_file_list`` entry and one volume per minute."""
    path = (
        root / "fileServer" / "rq0" / SITE / str(day.year) / "vol" / f"{SITE}_{day:%Y%m%d}.pvol.zip"
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    written = {}
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("_file_list", "list\n")
        for minute in minutes:
            raw, codes = build_volume(minute, seed=minute)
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
            return b"", {"Content-Length": str(len(data))}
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
    pvol.ingest_rows(rows, repo, rq0.SOURCE, source, rq0.fetch, indexer=rq0.index_row)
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
    again = rq0.forward(SITE, repo=repo, now=now, source=source, start="2025-06-15", workers=2)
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
    pvol.ingest_rows(rows, repo, rq0.SOURCE, source, rq0.fetch, indexer=rq0.index_row)
    result = pvol.readback(repo, rows, source, rq0.fetch, per_volume=3)
    assert result["mismatches"] == [] and result["quantities"] == 6


def test_a_damaged_entry_raises_instead_of_reading_as_fill(site_repo):
    """A flipped byte, a short entry or a swapped size fails the read, never returns fill."""
    repo, root = site_repo
    write_zip(root, DAY, (0,))
    source = LocalSource(root)
    rows = rq0.list_site_days(SITE, [DAY], source)
    pvol.ingest_rows(rows, repo, rq0.SOURCE, source, rq0.fetch, indexer=rq0.index_row)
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
