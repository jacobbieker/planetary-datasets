"""VIIRS aerosol chunk references: day-stacked shape classes, nothing dropped, resume."""

import json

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


def run(repo, base, entries, files, days=("2018-01-05",)):
    """``append_days`` over the given entries, reading chunks from the local directory."""
    return viirs_refs.append_days(
        repo,
        STREAM,
        [pd.Timestamp(d) for d in days],
        fetch=files.__getitem__,
        entries=lambda day: [e for e in entries if e["time_start"].startswith(f"{day:%Y-%m-%d}")],
        workers=1,
        chunk_url=lambda url: url.replace(f"{HOST.rsplit('/', 1)[0]}/", f"file://{base}/"),
    )


def stored(repo):
    """The store's root group, read-only."""
    return zarr.open_group(repo.readonly_session("main").store, mode="r")


def classes(repo, day="2018/01/05"):
    """``{class name: granule count}`` of a day."""
    return {name: g["granule_source_key"].shape[0] for name, g in stored(repo)[day].groups()}


def by_key(files):
    """Granule bytes by the stored ``prod-lads/...`` source key."""
    return lambda key: files[f"{viirs_refs.HTTPS_HOSTS['prod-lads']}/{key}"]


def test_ragged_granules_are_stacked_by_shape_and_a_reprocessing_is_a_granule(local_config, source):
    """Equal lengths share arrays on a granule dimension; a different length is its own class."""
    base, entries, files = source
    repo = open_repo(local_config, base)
    assert run(repo, base, entries, files) == 3
    found = classes(repo)
    assert sorted(found.values()) == [1, 2]
    root = stored(repo)
    ten = next(n for n, c in found.items() if c == 2)
    twelve = next(n for n, c in found.items() if c == 1)
    assert root[f"2018/01/05/{ten}/Latitude"].shape == (2, 10, 4)
    assert root[f"2018/01/05/{twelve}/Latitude"].shape == (1, 12, 4)
    node = root[f"2018/01/05/{ten}"]
    assert [str(k) for k in node["granule_production"][...]] == ["2026181154749", "2026200000000"]
    assert str(node["granule_source_key"][0]).startswith("prod-lads/AERDB_L2_VIIRS_NOAA20/")
    assert str(node["granule_source_url"][0]).startswith(HOST)
    assert json.loads(str(node["granule_file_attrs"][0]))["orbit"] == "12"
    assert str(node["granule_version"][0]) == "2.1"
    assert "doi" in root.attrs
    assert "reading" in root.attrs


def test_a_rerun_writes_nothing_and_the_store_reads_back_equal(local_config, source):
    """Granules already stored are skipped by source key; verify matches h5py."""
    base, entries, files = source
    repo = open_repo(local_config, base)
    assert run(repo, base, entries[:2], files) == 2
    assert run(repo, base, entries[:2], files) == 0
    assert run(repo, base, entries, files) == 1
    result = viirs_refs.verify(repo, 3, fetch=by_key(files))
    assert result["mismatches"] == []
    assert result["sampled"] >= 2
    klass = next(g for _, g in stored(repo)["2018/01/05"].groups() if g["Latitude"].shape[0] == 2)
    attrs = klass["Latitude"].attrs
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
    assert "layout" not in stored(repo).attrs and "2018" not in stored(repo)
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
    viirs_refs._store.cache_clear()
    href = f"{HOST}/AERDB_L2_VIIRS_NOAA20/{name('0030', '2026181154749')}"
    assert viirs_refs.fetch_laads(href) == b"abc"
    assert Session.headers["User-Agent"] == viirs_refs.USER_AGENT
    viirs_refs._store.cache_clear()


def test_streams_cover_both_products_and_versions():
    """Deep Blue 2.1 and 2 and Dark Target are separate streams with their first days."""
    assert viirs_refs.STREAMS["aerdb_snpp_v2"][1] == "2"
    assert viirs_refs.STREAMS["aerdb_snpp"][2] == "2026-06-12"
    assert "aerdt_noaa21" in viirs_refs.STREAMS
    assert (
        viirs_refs.store_prefix("aerdb_noaa20")
        == "bkr/polar/viirs_aerdb_noaa20_virtual_stacked.icechunk"
    )


def test_the_token_is_read_from_a_file_or_the_environment_and_never_stored(
    local_config, tmp_path, monkeypatch
):
    """The reader puts the token in its own client headers only; the stored config has none."""
    import icechunk

    token = tmp_path / "token"
    token.write_text("secret-token\n")
    token.chmod(0o600)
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


def test_the_token_file_must_be_private_and_non_empty(tmp_path):
    """A group/other-readable or empty token file is refused, naming the path only."""
    token = tmp_path / "token"
    token.write_text("secret-token")
    token.chmod(0o640)
    with pytest.raises(PermissionError) as error:
        viirs_refs.read_token(token)
    assert str(token) in str(error.value)
    assert "secret-token" not in str(error.value)
    token.chmod(0o600)
    assert viirs_refs.read_token(token) == "secret-token"
    token.write_text("  \n")
    with pytest.raises(ValueError) as error:
        viirs_refs.read_token(token)
    assert str(token) in str(error.value)


def spy_store_operations(monkeypatch, calls):
    """Record every key or prefix the Icechunk store is asked to read or list."""
    import icechunk

    for name in (
        "get",
        "exists",
        "list",
        "list_dir",
        "list_prefix",
        "get_partial_values",
        "getsize",
        "getsize_prefix",
    ):
        original = getattr(icechunk.IcechunkStore, name)

        def make(original=original, name=name):
            if name.startswith("list"):

                def wrapper(self, *args, **kwargs):
                    calls.append((name, args, kwargs))
                    return original(self, *args, **kwargs)
            else:

                async def wrapper(self, *args, **kwargs):
                    calls.append((name, args, kwargs))
                    return await original(self, *args, **kwargs)

            return wrapper

        monkeypatch.setattr(icechunk.IcechunkStore, name, make())


def test_a_day_does_not_read_the_attributes_of_other_days(local_config, source, monkeypatch):
    """A day lists only its own group: the cost does not grow with the store."""
    base, entries, files = source
    repo = open_repo(local_config, base)
    assert run(repo, base, entries, files) == 3
    later = [
        {**e, "time_start": e["time_start"].replace("-05T", "-06T")}
        | {"links": [{"href": e["links"][0]["href"].replace("A2018005", "A2018006")}]}
        for e in entries[:2]
    ]
    files = dict(files)
    for old, new in zip(entries[:2], later, strict=True):
        files[new["links"][0]["href"]] = files[old["links"][0]["href"]]
    calls = []
    spy_store_operations(monkeypatch, calls)
    written = run(repo, base, later, files, days=("2018-01-06",))
    assert written == 2
    assert calls
    assert not [c for c in calls if "2018/01/05" in str(c)]
    assert not [c for c in calls if c[0] == "list" and not c[1] and not c[2]]
    assert not [c for c in calls if c[0].startswith("list") and not (c[1] or c[2].get("prefix"))]


def test_authorization_is_not_forwarded_across_a_redirect_to_another_host(tmp_path):
    """SECURITY: the bearer header goes to the first host only, never to its redirect target."""
    import http.server
    import threading

    import icechunk

    payload = bytes(range(16))
    seen = {"a": [], "b": []}

    class Target(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            seen["b"].append({k.lower(): v for k, v in self.headers.items()})
            ranged = self.headers.get("Range", "")
            start, _, stop = ranged.removeprefix("bytes=").partition("-")
            body = payload[int(start or 0) : int(stop or len(payload) - 1) + 1]
            self.send_response(206)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Content-Range", f"bytes 0-{len(body) - 1}/{len(payload)}")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    target = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Target)

    class Origin(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            seen["a"].append({k.lower(): v for k, v in self.headers.items()})
            self.send_response(302)
            self.send_header("Location", f"http://localhost:{target.server_port}/data.bin")
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, *args):
            pass

    origin = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Origin)
    for server in (origin, target):
        threading.Thread(target=server.serve_forever, daemon=True).start()
    prefix = f"http://127.0.0.1:{origin.server_port}/"
    try:
        config = icechunk.RepositoryConfig.default()
        config.set_virtual_chunk_container(
            icechunk.VirtualChunkContainer(
                url_prefix=prefix,
                store=icechunk.http_store(headers={"authorization": "Bearer secret-token"}),
            )
        )
        credentials = icechunk.containers_credentials({prefix: icechunk.Credentials.HttpAccess()})
        repo = icechunk.Repository.create(
            icechunk.local_filesystem_storage(str(tmp_path / "redirect")),
            config,
            authorize_virtual_chunk_access=credentials,
        )
        session = repo.writable_session("main")
        root = zarr.open_group(session.store, mode="a")
        root.create_array(
            "a", shape=(16,), chunks=(16,), dtype="u1", compressors=None, filters=None
        )
        session.store.set_virtual_ref("a/c/0", f"{prefix}data.bin", offset=0, length=len(payload))
        session.commit("ref")
        values = zarr.open_group(repo.readonly_session("main").store, mode="r")["a"][:]
    finally:
        origin.shutdown()
        target.shutdown()
    assert bytes(values) == payload
    assert seen["a"][0].get("authorization") == "Bearer secret-token"
    assert seen["b"], "the redirect target was never reached"
    assert all("authorization" not in headers for headers in seen["b"])


def test_start_before_the_streams_first_day_is_refused_and_a_missing_start_defaults(
    monkeypatch,
):
    """--start before the first day exits with a message; no --start begins at the first day."""
    with pytest.raises(SystemExit) as refused:
        viirs_refs.main(["--stream", "aerdb_snpp", "--start", "2020-01-01", "--end", "2020-01-02"])
    assert "first day 2026-06-12" in str(refused.value)
    days = []
    monkeypatch.setattr(viirs_refs, "open_repo", lambda stream: None)
    monkeypatch.setattr(
        viirs_refs, "append_days", lambda repo, stream, batch, **kwargs: days.extend(batch) or 0
    )
    viirs_refs.main(["--stream", "aerdb_noaa20", "--end", "2018-01-06"])
    assert days == [pd.Timestamp("2018-01-05"), pd.Timestamp("2018-01-06")]


def test_a_missing_end_defaults_to_yesterday_utc(monkeypatch):
    """Without --end the range stops at yesterday (UTC), never today."""
    days = []
    monkeypatch.setattr(viirs_refs, "open_repo", lambda stream: None)
    monkeypatch.setattr(
        viirs_refs, "append_days", lambda repo, stream, batch, **kwargs: days.extend(batch) or 0
    )
    yesterday = pd.Timestamp.now("UTC").tz_localize(None).normalize() - pd.Timedelta(days=1)
    viirs_refs.main(
        ["--stream", "aerdb_noaa20", "--start", f"{yesterday - pd.Timedelta(days=1):%Y-%m-%d}"]
    )
    assert days == [yesterday - pd.Timedelta(days=1), yesterday]


def old_class_name(granule):
    """The class name the day-stacked code (#715) gave: attributes unfiltered, no split."""
    import hashlib
    import json

    parts = {"processor": "None"}
    for group, vds in granule.refs.items():
        for name, var in vds.variables.items():
            meta = var.data.metadata
            parts[f"{group}/{name}"] = [
                "ref",
                list(var.shape),
                str(var.dtype),
                list(meta.chunk_grid.chunk_shape),
                repr(meta.codecs),
                repr(meta.fill_value),
                [str(d) for d in var.dims],
                granule.array_attrs.get((group, name), {}),
            ]
    for (group, name), (values, dims, attrs) in granule.inline.items():
        parts[f"{group}/{name}"] = ["copy", list(values.shape), str(values.dtype), dims, attrs]
    digest = hashlib.sha1(json.dumps(parts, sort_keys=True, default=str).encode()).hexdigest()
    return f"c{digest[:10]}"


def test_day_scope_class_names_and_attributes_are_unchanged(local_config, source):
    """VIIRS keeps its class hashes and array attributes, histogram statistics included."""
    from planetary_datasets.providers.virtualized import stacked_refs

    base, entries, files = source
    path = base / "prod-lads" / "AERDB_L2_VIIRS_NOAA20" / name("0030", "2026181154749")
    with h5py.File(path, "r+") as handle:
        handle["Latitude"].attrs["number_of_overflow_values"] = np.int32(5)
    files = {
        k: path.read_bytes() if k.endswith("2026181154749.nc") else v for k, v in files.items()
    }
    granule = tropomi_refs.granule_groups(f"file://{path}", path.read_bytes())
    assert stacked_refs.class_name(granule)[0] == old_class_name(granule)
    repo = open_repo(local_config, base)
    assert run(repo, base, entries, files) == 3
    root = stored(repo)
    assert old_class_name(granule) in classes(repo)
    klass = root[f"2018/01/05/{old_class_name(granule)}"]
    assert klass["Latitude"].attrs["number_of_overflow_values"] == 5
    assert "granule_array_attrs" not in klass
    assert viirs_refs.verify(repo, 50, fetch=by_key(files))["mismatches"] == []


def test_references_carry_the_object_last_modified_when_asked(local_config, source, monkeypatch):
    """The checksum callable's value reaches every reference; none means no checksum."""
    import datetime as dt

    import icechunk

    base, entries, files = source
    seen = []
    original = icechunk.IcechunkStore.set_virtual_ref

    def spy(self, key, location, **kwargs):
        seen.append(kwargs.get("checksum"))
        return original(self, key, location, **kwargs)

    monkeypatch.setattr(icechunk.IcechunkStore, "set_virtual_ref", spy)
    stamp = dt.datetime(2018, 1, 5, 6, 0, tzinfo=dt.timezone.utc)
    repo = open_repo(local_config, base)
    written = viirs_refs.append_days(
        repo,
        STREAM,
        [pd.Timestamp("2018-01-05")],
        fetch=files.__getitem__,
        entries=lambda day: entries,
        workers=1,
        chunk_url=lambda url: url.replace(f"{HOST.rsplit('/', 1)[0]}/", f"file://{base}/"),
        checksum=lambda href: stamp,
    )
    assert written == 3
    assert seen and set(seen) == {stamp}


def test_the_store_says_checksums_are_recorded_but_not_enforced(local_config, source):
    """The root attributes tell a reader that HTTP containers do not enforce the checksum."""
    import icechunk

    base, entries, files = source
    repo = open_repo(local_config, base)
    run(repo, base, entries, files)
    note = stored(repo).attrs["checksum"]
    assert "not enforced for HTTP containers" in note and icechunk.__version__ in note


def test_a_404_is_not_retried_but_a_503_and_a_429_are():
    """Only transient errors are retried; a not-found or auth answer is final."""
    from planetary_datasets.common.earthdata import EarthdataHTTPError, EarthdataTransientError
    from planetary_datasets.providers.virtualized import stacked_refs

    for status in (401, 403, 404):
        calls = []

        def fail(status=status, calls=calls):
            calls.append(1)
            raise EarthdataHTTPError(status, "prod-lads/x.nc")

        with pytest.raises(EarthdataHTTPError):
            stacked_refs.retry(fail, sleep=lambda pause: None)
        assert calls == [1]
    assert stacked_refs.is_transient(EarthdataHTTPError(429, "p"))
    assert stacked_refs.is_transient(EarthdataTransientError("503 for p"))


def test_the_logged_failure_never_carries_a_token_or_a_signed_link(monkeypatch, tmp_path):
    """main() logs the error type and a redacted message: no bearer value, no query string."""
    from loguru import logger

    lines = []
    sink = logger.add(lines.append, level="ERROR")
    monkeypatch.setattr(viirs_refs, "open_repo", lambda stream: None)

    def boom(repo, stream, batch, **kwargs):
        raise RuntimeError(
            "GET https://cdn.example/f.nc?Signature=SECRETSIG failed, "
            "Authorization: Bearer TOKEN123"
        )

    monkeypatch.setattr(viirs_refs, "append_days", boom)
    monkeypatch.setattr(viirs_refs.stacked_refs.time, "sleep", lambda pause: None)
    with pytest.raises(SystemExit):
        viirs_refs.main(
            ["--stream", "aerdb_noaa20", "--start", "2018-01-05", "--end", "2018-01-05"]
        )
    logger.remove(sink)
    text = "".join(str(line) for line in lines)
    assert "failed" in text
    assert "SECRETSIG" not in text and "TOKEN123" not in text
