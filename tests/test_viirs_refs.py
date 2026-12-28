"""VIIRS aerosol chunk references: ragged granules in day groups, nothing dropped, resume."""

import h5py
import icechunk
import numpy as np
import pandas as pd
import pytest
import zarr

from planetary_datasets.providers.virtualized import tropomi_refs, viirs_refs
from planetary_datasets.providers.virtualized.virtual_repo import open_virtual_repo

HOST = "https://data.laadsdaac.earthdatacloud.nasa.gov/prod-lads"
STREAM = "aerdb_noaa20"
GRANULES = (
    ("0030", "2018-01-05T00:30:00.000Z", 10, "2026181154749"),
    ("0036", "2018-01-05T00:36:00.000Z", 12, "2026181154750"),
    ("0030", "2018-01-05T00:30:00.000Z", 10, "2026200000000"),
)


def name(hhmm, production):
    """The LAADS file name of a Deep Blue NOAA-20 granule."""
    return f"AERDB_L2_VIIRS_NOAA20.A2018005.{hhmm}.021.{production}.nc"


def make_file(path, lines, seed):
    """A Deep Blue-like file: every variable at the root, with attached dimension scales."""
    rng = np.random.default_rng(seed)
    with h5py.File(path, "w") as handle:
        handle.attrs["LongName"] = "VIIRS Deep Blue"
        handle.attrs["orbit"] = "12"
        for dim, size in (("Idx_Atrack", lines), ("Idx_Xtrack", 4)):
            handle.create_dataset(dim, data=np.arange(size, dtype="int32"))
            handle[dim].make_scale(dim)
        for var in ("Latitude", "Aerosol_Optical_Thickness_550_Land"):
            data = rng.random((lines, 4)).astype("float32")
            data[0, 0] = np.nan
            made = handle.create_dataset(
                var, data=data, chunks=(lines // 2, 2), compression="gzip", fillvalue=-9999
            )
            made.attrs.update(_FillValue=np.float32(-9999), scale_factor=0.001, units="1")
            made.dims[0].attach_scale(handle["Idx_Atrack"])
            made.dims[1].attach_scale(handle["Idx_Xtrack"])


def entry(hhmm, start, production):
    """A CMR entry of a granule."""
    return {
        "title": name(hhmm, production),
        "time_start": start,
        "time_end": start,
        "links": [{"href": f"{HOST}/AERDB_L2_VIIRS_NOAA20/{name(hhmm, production)}"}],
    }


@pytest.fixture
def source(tmp_path):
    """The directory the files live in, the CMR entries and the file bytes by HTTPS link."""
    base = tmp_path / "src"
    entries, files = [], {}
    for i, (hhmm, start, lines, production) in enumerate(GRANULES):
        item = entry(hhmm, start, production)
        path = base / "prod-lads" / "AERDB_L2_VIIRS_NOAA20" / name(hhmm, production)
        path.parent.mkdir(parents=True, exist_ok=True)
        make_file(path, lines, i)
        entries.append(item)
        files[item["links"][0]["href"]] = path.read_bytes()
    return base, entries, files


def open_repo(local_config, base):
    """A virtual store whose chunks come from the local directory."""
    return open_virtual_repo(
        "test/viirs_refs.icechunk", virtual_buckets=f"file://{base}", config=local_config
    )


def run(repo, base, entries, files):
    """``append_day`` over the given entries, reading chunks from the local directory."""
    return viirs_refs.append_day(
        repo,
        STREAM,
        pd.Timestamp("2018-01-05"),
        fetch=files.__getitem__,
        entries=entries,
        workers=1,
        chunk_url=lambda url: url.replace(f"{HOST.rsplit('/', 1)[0]}/", f"file://{base}/"),
    )


def stored(repo):
    """The store's root group, read-only."""
    return zarr.open_group(repo.readonly_session("main").store, mode="r")


def by_key(files):
    """Granule bytes by the stored ``prod-lads/...`` source key."""
    return lambda key: files[f"{viirs_refs.HTTPS_HOSTS['prod-lads']}/{key}"]


def test_ragged_granules_are_day_groups_and_a_reprocessing_is_suffixed(local_config, source):
    """Differing lengths sit in per-granule groups named by start time."""
    base, entries, files = source
    repo = open_repo(local_config, base)
    assert run(repo, base, entries, files) == 3
    assert viirs_refs.stored_groups(repo, 4) == {
        "2018/01/05/0030",
        "2018/01/05/0036",
        "2018/01/05/0030_2026200000000",
    }
    root = stored(repo)
    assert root["2018/01/05/0030/Latitude"].shape == (10, 4)
    assert root["2018/01/05/0036/Latitude"].shape == (12, 4)
    node = root["2018/01/05/0036"]
    assert node.attrs["source_key"].startswith("prod-lads/AERDB_L2_VIIRS_NOAA20/")
    assert node.attrs["source_url"].startswith(HOST)
    assert node.attrs["start_time"] == "2018-01-05T00:36:00"
    assert node.attrs["file_attrs"]["orbit"] == "12"
    assert node.attrs["version"] == "2.1"
    assert "doi" in root.attrs
    assert "reading" in root.attrs


def test_a_rerun_writes_nothing_and_the_store_reads_back_equal(local_config, source):
    """Granules already stored are skipped by source key; verify matches h5py."""
    base, entries, files = source
    repo = open_repo(local_config, base)
    assert run(repo, base, entries[:2], files) == 2
    assert run(repo, base, entries[:2], files) == 0
    assert run(repo, base, entries, files) == 1
    result = tropomi_refs.verify(repo, 3, fetch=by_key(files), depth=4)
    assert result["mismatches"] == []
    assert result["sampled"] == 3
    attrs = stored(repo)["2018/01/05/0030/Latitude"].attrs
    assert attrs["scale_factor"] == 0.001
    assert attrs["units"] == "1"


def test_a_lost_commit_race_leaves_the_day_pending(local_config, source):
    """A commit that loses a race raises, commits nothing, and a rerun writes the day."""
    base, entries, files = source
    repo = open_repo(local_config, base)

    class Racing:
        """Another writer commits between the session opening and the commit."""

        def __getattr__(self, attr):
            return getattr(repo, attr)

        def writable_session(self, branch):
            mine = repo.writable_session(branch)
            rival = repo.writable_session(branch)
            zarr.open_group(rival.store, mode="a").attrs["rival"] = "x"
            rival.commit("rival")
            return mine

    with pytest.raises(icechunk.ConflictError):
        run(Racing(), base, entries, files)
    assert viirs_refs.stored_groups(repo, 4) == set()
    assert run(repo, base, entries, files) == 3


def test_the_granule_is_fetched_with_a_generic_user_agent(monkeypatch):
    """The LAADS request carries the explicit user agent and reads the whole file."""

    class Session:
        headers: dict = {}

    class Store:
        def __init__(self, url):
            self.url = url

        def _session(self):
            return Session

        def head(self, path):
            return {"size": 3}

        def get_range(self, path, *, start, end):
            return b"abc"[start:end]

    monkeypatch.setattr(viirs_refs, "EarthdataHttpStore", Store)
    monkeypatch.setattr(viirs_refs, "_STORES", {})
    href = f"{HOST}/AERDB_L2_VIIRS_NOAA20/{name('0030', '2026181154749')}"
    assert viirs_refs.fetch_laads(href) == b"abc"
    assert Session.headers["User-Agent"] == viirs_refs.USER_AGENT


def test_streams_cover_both_products_and_versions():
    """Deep Blue 2.1 and 2 and Dark Target are separate streams with their first days."""
    assert viirs_refs.STREAMS["aerdb_snpp_v2"][1] == "2"
    assert viirs_refs.STREAMS["aerdb_snpp"][2] == "2026-06-12"
    assert "aerdt_noaa21" in viirs_refs.STREAMS
    assert (
        viirs_refs.store_prefix("aerdb_noaa20") == "bkr/polar/viirs_aerdb_noaa20_virtual.icechunk"
    )


def test_the_token_is_read_from_a_file_or_the_environment_and_never_stored(
    local_config, tmp_path, monkeypatch
):
    """The reader puts the token in its own client headers only; the stored config has none."""
    import icechunk

    token = tmp_path / "token"
    token.write_text("secret-token\n")
    assert viirs_refs.read_token(token) == "secret-token"
    monkeypatch.setenv(viirs_refs.TOKEN_ENV, str(token))
    assert viirs_refs.read_token() == "secret-token"
    monkeypatch.delenv(viirs_refs.TOKEN_ENV)
    monkeypatch.setattr(viirs_refs, "DEFAULT_TOKEN_FILE", str(tmp_path / "absent"))
    with pytest.raises(FileNotFoundError) as error:
        viirs_refs.read_token()
    assert "secret-token" not in str(error.value)
    seen = {}
    real = icechunk.http_store
    monkeypatch.setattr(
        icechunk, "http_store", lambda **kwargs: seen.update(kwargs) or real(**kwargs)
    )
    viirs_refs.open_repo("aerdb_noaa20")
    reader = viirs_refs.open_reader("aerdb_noaa20", token)
    assert seen["headers"] == {"authorization": "Bearer secret-token"}
    assert reader is not None
    from planetary_datasets.config import get_config

    plain = icechunk.Repository.open(
        get_config().icechunk_storage(viirs_refs.store_prefix("aerdb_noaa20"))
    )
    assert "secret-token" not in str(plain.config)
