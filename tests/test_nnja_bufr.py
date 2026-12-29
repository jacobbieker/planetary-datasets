"""Offline tests of the NNJA BUFR index and reader.

The fixture ``tests/data/nnja_gpsro_sample.bin`` is an excerpt of a NOAA-NASA Joint Archive GPS
radio occultation dump (CC BY 4.0): its DX table messages and two data messages.
"""

from __future__ import annotations

import json
import pathlib

import numpy as np
import pandas as pd
import pytest

from planetary_datasets.providers.observations import nnja_bufr as nb
from planetary_datasets.providers.observations import nnja_bufr_decode as decode

SAMPLE = pathlib.Path(__file__).parent / "data" / "nnja_gpsro_sample.bin"
FEED = "gps/gpsro"
KEY = "observations/reanalysis/gps/gpsro/2020/01/bufr/gdas.20200101.t00z.gpsro.tm00.bufr_d"


@pytest.fixture(scope="module")
def blob() -> bytes:
    """The excerpt dump."""
    return SAMPLE.read_bytes()


def chunked(data: bytes, size: int):
    """Split ``data`` into chunks of ``size`` bytes."""
    return (data[i : i + size] for i in range(0, len(data), size))


def test_scan_finds_every_message_whatever_the_chunking(blob):
    """Scan finds every message whatever the chunking."""
    reference = [repr(h) for h, _ in decode.scan_messages([blob])]
    headers = [h for h, _ in decode.scan_messages([blob])]
    assert [h.offset for h in headers] == [0, 6784, 6864, 6920, 21200]
    assert [h.is_dx for h in headers] == [True, True, False, False, False]
    assert [h.subsets for h in headers] == [1, 0, 0, 1, 2]
    for size in (1, 7, 100, 4096, 1 << 20):
        assert [repr(h) for h, _ in decode.scan_messages(chunked(blob, size))] == reference


def test_header_fields(blob):
    """Header fields."""
    headers = [h for h, _ in decode.scan_messages([blob])]
    dx, data = headers[0], headers[3]
    assert (dx.edition, dx.category, dx.centre, dx.master_version) == (3, 11, 7, 13)
    assert pd.isna(dx.time)
    assert (data.edition, data.category, data.local_subcategory) == (4, 3, 10)
    assert data.time == pd.Timestamp("2019-12-31 21:00")
    assert not data.compressed and data.observed


def test_dx_messages_are_returned_whole_and_data_messages_are_not(blob):
    """Dx messages are returned whole and data messages are not."""
    kept = list(decode.scan_messages([blob]))
    assert kept[0][1] == blob[:6778]
    assert all(raw is None for h, raw in kept if not h.is_dx)


def test_truncated_stream_raises(blob):
    """Truncated stream raises."""
    with pytest.raises(decode.ScanError):
        list(decode.scan_messages([blob[: len(blob) - 100]]))


def test_not_bufr_raises():
    """Not bufr raises."""
    with pytest.raises(decode.ScanError):
        list(decode.scan_messages([b"x" * 100]))


def header(offset, length, **kwargs):
    """A message header with the given offset and length."""
    base = dict(
        offset=offset,
        length=length,
        edition=4,
        master_table=0,
        centre=7,
        subcentre=0,
        category=12,
        subcategory=255,
        local_subcategory=1,
        master_version=29,
        local_version=0,
        time=pd.Timestamp("2020-01-01 00:00"),
        subsets=3,
        compressed=True,
        observed=True,
        has_section2=False,
    )
    return decode.MessageHeader(**{**base, **kwargs})


def test_runs_merge_neighbours_across_padding_and_split_on_change():
    """Runs merge neighbours across padding and split on change."""
    headers = [
        header(0, 100),
        header(104, 100),
        header(208, 100),
        header(312, 100, time=pd.Timestamp("2020-01-01 01:00")),
        header(412, 100, category=13),
        header(600, 100, category=13),
    ]
    runs = list(nb.runs_of(headers))
    assert [(r["offset"], r["length"], r["n_messages"], r["n_subsets"]) for r in runs] == [
        (0, 308, 3, 9),
        (312, 100, 1, 3),
        (412, 100, 1, 3),
        (600, 100, 1, 3),
    ]


def test_runs_are_cut_at_the_size_cap():
    """Runs are cut at the size cap."""
    headers = [header(i * 100, 100) for i in range(10)]
    runs = list(nb.runs_of(headers, max_bytes=350))
    assert [r["n_messages"] for r in runs] == [3, 3, 3, 1]
    assert sum(r["length"] for r in runs) == 1000
    assert [r["offset"] for r in runs] == [0, 300, 600, 900]


def test_dx_tables_read_and_open_replications_are_inlined(blob):
    """Dx tables read and open replications are inlined."""
    dx = [blob[:6778], blob[6784:6860]]
    tables = decode.dx_tables(dx[:1])
    assert tables.sha1 == decode.dx_sha1(dx[:1])
    assert tables.table_b["063000"][0] == "BYTCNT"
    assert tables.table_b["005001"][0] == "CLATH"
    assert "360001" not in tables.table_d
    members = tables.table_d["361160"][1]
    assert "360001" not in members
    at = members.index("101000")
    assert members[at : at + 3] == ["101000", "031002", "352100"]


def test_decoding_uses_the_embedded_tables(blob):
    """Decoding uses the embedded tables."""
    messages = decode.split_messages(blob[6920:], 6920)
    tables = decode.dx_tables([blob[:6778]])
    frame = decode.decode_messages(decode.BufrDecoder(tables), messages)
    assert len(frame) == 3
    assert frame["offset"].tolist() == [6920, 21200, 21200]
    assert frame["subset"].tolist() == [0, 0, 1]
    first = frame.iloc[0]
    assert first["YEAR"] == 2019 and first["MNTH"] == 12 and first["HOUR"] == 21
    assert isinstance(first["CLATH"], list)
    assert all(-90 <= x <= 90 for x in first["CLATH"] if x is not None)
    assert decode.observation_time(frame).notna().all()


def test_to_dataset_stacks_equal_length_replications():
    """To dataset stacks equal length replications."""
    frame = pd.DataFrame({"A": [1, 2], "B": [[1.0, 2.0], [3.0, 4.0]], "C": [[1], [1, 2]]})
    ds = decode.to_dataset(frame)
    assert ds["B"].dims == ("subset", "B_n")
    assert ds["B"].shape == (2, 2)
    assert ds["C"].dims == ("subset",)


@pytest.fixture
def source(blob):
    """An in-memory bucket holding the excerpt under a gpsro key."""
    from obstore.store import MemoryStore

    store = MemoryStore()
    store.put(KEY, blob)
    return store


def other_dx_blob(blob: bytes) -> bytes:
    """The sample with one DX byte changed: same size, different tables."""
    out = bytearray(blob)
    marker = out.index(b"BYTES")
    out[marker : marker + 5] = b"BYTEX"
    return bytes(out)


def test_index_store_roundtrip(local_config, source, blob):
    """Index store roundtrip."""
    repo = nb.open_repo()
    counts = nb.index_feed(repo, source, FEED)
    assert counts["listed"] == 1 and counts["new"] == 1 and counts["rewritten"] == 0
    session = repo.readonly_session("main")
    files = nb.read_group(session, "files").to_dataframe()
    runs = nb.read_group(session, "runs").to_dataframe()
    assert files.loc[0, "n_messages"] == 5 and files.loc[0, "n_subsets"] == 3
    assert files.loc[0, "status"] == "ok" and files.loc[0, "n_runs"] == len(runs)
    assert runs.loc[runs.is_dx, "length"].sum() == 6860
    assert int(runs.offset.min()) == 0
    assert int((runs.offset + runs.length).max()) == 21200 + 22757
    # every run is a byte range of whole messages
    for row in runs.itertuples():
        pieces = decode.split_messages(blob[row.offset : row.offset + row.length], row.offset)
        assert len(pieces) == row.n_messages
        assert sum(h.subsets for h, _ in pieces) == row.n_subsets
    dx = nb.read_group(session, "dx_sets").to_dataframe()
    assert dx.loc[0, "sha1"] == decode.dx_sha1([blob[:6778], blob[6784:6860]])
    import zarr

    root = zarr.open_group(session.store, mode="r")
    structures = json.loads(root.attrs["structures"])
    assert list(structures[FEED][0]["types_first_seen"]) == ["3/255/10"]
    assert root.attrs["license"] == "CC-BY-4.0"


def test_reindexing_is_a_noop(local_config, source):
    """Reindexing is a noop."""
    repo = nb.open_repo()
    nb.index_feed(repo, source, FEED)
    snapshots = len(list(repo.ancestry(branch="main")))
    again = nb.index_feed(repo, source, FEED)
    assert again["new"] == 0 and again["rewritten"] == 0
    assert len(list(repo.ancestry(branch="main"))) == snapshots


def test_rewritten_object_is_appended_logged_and_gets_a_new_structure(local_config, source, blob):
    """Rewritten object is appended logged and gets a new structure."""
    import zarr

    repo = nb.open_repo()
    nb.index_feed(repo, source, FEED)
    source.put(KEY, other_dx_blob(blob))
    counts = nb.index_feed(repo, source, FEED)
    assert counts["rewritten"] == 1
    session = repo.readonly_session("main")
    files = nb.read_group(session, "files").to_dataframe()
    assert files.revision.tolist() == [0, 1]
    assert files.structure.tolist() == [0, 1]
    assert files.dx_sha1[0] != files.dx_sha1[1]
    root = zarr.open_group(session.store, mode="r")
    log = json.loads(root.attrs["revisions"])
    assert [entry["kind"] for entry in log] == ["created", "rewritten"]
    assert log[1]["key"] == KEY and log[1]["revision"] == 1
    assert len(json.loads(root.attrs["structures"])[FEED]) == 2


def test_vanished_object_is_logged_not_dropped(local_config, source):
    """Vanished object is logged not dropped."""
    import zarr
    from obstore.store import MemoryStore

    repo = nb.open_repo()
    nb.index_feed(repo, source, FEED)
    nb.index_feed(repo, MemoryStore(), FEED)
    session = repo.readonly_session("main")
    assert nb.read_group(session, "files").sizes["file"] == 1
    root = zarr.open_group(session.store, mode="r")
    assert json.loads(root.attrs["revisions"])[-1] == {
        "date": json.loads(root.attrs["revisions"])[-1]["date"],
        "kind": "vanished",
        "key": KEY,
        "revision": 0,
    }


def test_plan_objects_ignores_keys_outside_the_window():
    """Plan objects ignores keys outside the window."""
    held = pd.DataFrame(
        {
            "key": ["a", "b"],
            "etag": ["1", "1"],
            "size": [10, 10],
            "revision": [0, 0],
            "feed": ["f", "f"],
            "cycle": pd.to_datetime(["2020-01-01", "2021-01-01"]),
        }
    )
    listing = [
        nb.ObjectInfo("c", 5, "9", pd.Timestamp("2020-01-01"), "f", pd.Timestamp("2020-01-01 06"))
    ]
    new, rewritten, vanished = nb.plan_objects(held, listing, "f", "2020-01-01", "2020-01-02")
    assert [o.key for o in new] == ["c"] and not rewritten
    assert vanished == ["a"]


def test_read_matches_decoding_the_whole_file(local_config, source, blob):
    """Read matches decoding the whole file."""
    repo = nb.open_repo()
    nb.index_feed(repo, source, FEED)
    session = repo.readonly_session("main")
    got = nb.read(FEED, "2019-12-31T20", "2020-01-01T00", category=3, session=session, store=source)
    messages = [m for m in decode.split_messages(blob) if not m[0].is_dx and m[0].subsets]
    tables = decode.dx_tables([blob[:6778]])
    full = decode.decode_messages(decode.BufrDecoder(tables), messages)
    assert len(got) == len(full) == 3
    assert got["offset"].tolist() == full["offset"].tolist()
    for name in ("YEAR", "CLATH", "CLONH", "BYTCNT", "MEFR"):
        assert [
            np.array(x, dtype=float).tolist() if isinstance(x, list) else x for x in got[name]
        ] == [np.array(x, dtype=float).tolist() if isinstance(x, list) else x for x in full[name]]


def test_read_fetches_only_the_selected_ranges(local_config, source, blob):
    """Read fetches only the selected ranges."""
    repo = nb.open_repo()
    nb.index_feed(repo, source, FEED)
    session = repo.readonly_session("main")
    files, runs, dx = nb.select_runs(session, FEED, "2019-12-31T20", "2020-01-01T00", 3)
    assert runs.n_subsets.sum() == 3
    assert not runs.is_dx.any()
    assert len(dx) == 1
    none = nb.read(FEED, "2021-01-01", "2021-01-02", session=session, store=source)
    assert none.empty


def test_names_feeds_and_cycles():
    """Dump names with a cycle are dumps; READMEs and netCDF are not; feeds stop at the year."""
    root = "observations/reanalysis/"
    assert nb.feed_of(root + "conv/convbufr/adpsfc/1980/09/gdas.19800917.t06z.adpsfc.nr") == (
        "conv/convbufr/adpsfc"
    )
    assert nb.feed_of(root + "atms/atms/2020/01/bufr/gdas.20200101.t00z.atms.tm00.bufr_d") == (
        "atms/atms"
    )
    assert nb.feed_of(root + "atms/atms/README.md") is None
    for name in (
        "gdas.20180116.t18z.crisf4.tm00.bufr_d",
        "airs_disc_final.20020831.t00z.bufr",
        "sbuv_v87.19991015.00z.bufr",
    ):
        assert nb.is_dump_name(f"{root}x/y/2000/01/{name}"), name
    assert nb.cycle_of("a/gdas.20180116.t18z.crisf4") == pd.Timestamp("2018-01-16 18:00")
    assert nb.cycle_of("a/gdas.02601001.t00z.adpsfc") is None
    for key in ("a/README.md", "a/mls_20200101.t00z.nc", "a/gdas.20200101.t00z.parm"):
        assert not nb.is_dump_name(key), key


def test_feeds_are_unique_and_sorted():
    """The feed list has no repeats."""
    assert list(nb.FEEDS) == sorted(set(nb.FEEDS))


def test_read_can_limit_messages_per_run(local_config, source):
    """``max_messages`` decodes only the first messages of each run."""
    repo = nb.open_repo()
    nb.index_feed(repo, source, FEED)
    session = repo.readonly_session("main")
    one = nb.read(
        FEED,
        "2019-12-31T20",
        "2020-01-01T00",
        category=3,
        session=session,
        store=source,
        max_messages=1,
    )
    assert len(one) == 1


def test_blocked_dumps_with_record_markers_scan_like_plain_ones(blob):
    """Old dumps carry a 4-byte record marker around every message; headers are unchanged."""
    plain = [h for h, _ in decode.scan_messages([blob])]
    wrapped = bytearray()
    starts = []
    for header in plain:
        message = blob[header.offset : header.end]
        wrapped += len(message).to_bytes(4, "big")
        starts.append(len(wrapped))
        wrapped += message + len(message).to_bytes(4, "big")
    found = [h for h, _ in decode.scan_messages(chunked(bytes(wrapped), 1000))]
    assert [h.offset for h in found] == starts
    assert [h.length for h in found] == [h.length for h in plain]
    runs = list(nb.runs_of(found))
    assert sum(r["n_messages"] for r in runs) == len(plain)


def test_structure_is_the_dx_content_and_types_are_added_to_it():
    """A new type in an existing structure is recorded, not a new structure."""
    state: dict = {}
    info = nb.ObjectInfo("k", 1, "e", pd.Timestamp("2020-01-01"), FEED, pd.Timestamp("2020-01-01"))
    first = nb.ScanResult(dx_sets=[{"sha1": "aa"}], types=["3/255/10"])
    second = nb.ScanResult(dx_sets=[{"sha1": "aa"}], types=["3/255/10", "3/5/1"])
    third = nb.ScanResult(dx_sets=[{"sha1": "bb"}], types=["3/255/10"])
    assert nb.structure_id(state, FEED, info, first) == 0
    assert nb.structure_id(state, FEED, info, second) == 0
    assert nb.structure_id(state, FEED, info, third) == 1
    assert nb.structure_id(state, FEED, info, nb.ScanResult()) == -1
    assert set(state[FEED][0]["types_first_seen"]) == {"3/255/10", "3/5/1"}


def test_several_commits_with_different_dates_keep_every_row(local_config, blob):
    """Rows of earlier commits survive later ones (times of different eras, NaT included)."""
    from obstore.store import MemoryStore

    keys = [
        "observations/reanalysis/gps/gpsro/1998/10/bufr/gdas.19981026.t00z.gpsro.tm00.bufr_d",
        "observations/reanalysis/gps/gpsro/2010/01/bufr/gdas.20100101.t06z.gpsro.tm00.bufr_d",
        "observations/reanalysis/gps/gpsro/2020/01/bufr/gdas.20200101.t12z.gpsro.tm00.bufr_d",
    ]
    store = MemoryStore()
    for key in keys:
        store.put(key, blob)
    repo = nb.open_repo()
    for key in keys:
        cycle = nb.cycle_of(key)
        nb.index_feed(repo, store, FEED, cycle, cycle)
    session = repo.readonly_session("main")
    files = nb.read_group(session, "files").to_dataframe()
    runs = nb.read_group(session, "runs").to_dataframe()
    assert len(files) == 3 and files.n_runs.tolist() == [3, 3, 3]
    assert files.run_start.tolist() == [0, 3, 6]
    assert runs.file.tolist() == [0] * 3 + [1] * 3 + [2] * 3
    assert runs.time_min.dropna().dt.year.tolist() == [2020, 2019] * 3
    assert runs.is_dx.tolist() == [True, False, False] * 3


def set_length(data: bytes, offset: int, length: int) -> bytes:
    """Return ``data`` with the section-0 length of the message at ``offset`` replaced."""
    return data[: offset + 4] + length.to_bytes(3, "big") + data[offset + 7 :]


@pytest.mark.parametrize("length", [0, 4, 7])
def test_impossible_message_length_raises_instead_of_looping(blob, length):
    """Impossible message length raises instead of looping."""
    with pytest.raises(decode.ScanError, match="impossible length"):
        list(decode.scan_messages([set_length(blob, 6864, length)]))


def test_wrong_length_of_a_data_message_is_caught_by_the_end_marker(blob):
    """A length that is wrong by 4 bytes used to be accepted silently for data messages."""
    with pytest.raises(decode.ScanError, match="7777"):
        list(decode.scan_messages([set_length(blob, 6864, 52)]))
    with pytest.raises(decode.ScanError, match="7777"):
        list(decode.scan_messages([set_length(blob, 6864, 60)]))


@pytest.mark.parametrize("cut", [12, 20, 38])
def test_short_tail_is_a_scan_error_and_the_dump_is_truncated(blob, cut):
    """Short tail is a scan error and the dump is truncated."""
    data = blob[: 6864 + cut]
    with pytest.raises(decode.ScanError):
        list(decode.scan_messages([data]))
    result = nb.scan_stream([data])
    assert result.status.startswith("truncated")
    assert result.n_messages == 2


def indexed_sample(source):
    """Index the sample and return the repository and the ``runs`` frame."""
    repo = nb.open_repo()
    nb.index_feed(repo, source, FEED)
    runs = nb.read_group(repo.readonly_session("main"), "runs").to_dataframe()
    return repo, runs[~runs.is_dx & (runs.n_subsets > 0)]


def test_runs_within_three_hours_are_selected_and_untimed_runs_always(local_config, source):
    """Runs within three hours are selected and untimed runs always."""
    repo, runs = indexed_sample(source)
    when = runs.time_max.max()
    session = repo.readonly_session("main")
    after = when + pd.Timedelta(hours=2, minutes=30)
    _, selected, _ = nb.select_runs(session, FEED, after, after + pd.Timedelta(minutes=10))
    assert len(selected) == len(runs)
    late = when + pd.Timedelta(hours=3, minutes=30)
    _, selected, _ = nb.select_runs(session, FEED, late, late + pd.Timedelta(minutes=10))
    assert len(selected) == 0


def test_runs_without_time_are_kept(local_config, source):
    """Runs without time are kept."""
    info = nb.list_feed(source, FEED)[0]
    scan = nb.scan_stream([source.get(KEY).bytes()])
    for run in scan.runs:
        run["time_min"] = run["time_max"] = pd.NaT
    repo = nb.open_repo()
    nb.commit_batch(repo, [(info, scan, 0)], [], "untimed")
    session = repo.readonly_session("main")
    _, selected, _ = nb.select_runs(session, FEED, info.cycle, info.cycle + pd.Timedelta("1h"))
    assert len(selected) == sum(not r["is_dx"] and r["n_subsets"] > 0 for r in scan.runs)
    assert len(selected) > 0


def test_rows_without_observation_time_are_not_returned(local_config, source, monkeypatch):
    """Rows without observation time are not returned."""
    repo, runs = indexed_sample(source)
    window = (runs.time_min.min() - pd.Timedelta("1h"), runs.time_max.max() + pd.Timedelta("1h"))
    session = repo.readonly_session("main")
    assert len(nb.read(FEED, *window, session=session, store=source)) > 0
    monkeypatch.setattr(
        decode,
        "observation_time",
        lambda frame: pd.Series(pd.NaT, index=frame.index, dtype="datetime64[ns]"),
    )
    assert len(nb.read(FEED, *window, session=session, store=source)) == 0


def test_runs_without_dx_tables_are_skipped_not_a_key_error(source):
    """Runs without dx tables are skipped not a key error."""
    runs = pd.DataFrame({"dx_set": [-1], "offset": [21200], "length": [22757]})
    info = pd.Series({"key": KEY, "cycle": pd.Timestamp("2020-01-01")})
    assert nb.read_runs(source, info, runs, pd.DataFrame()).empty


def test_vanished_is_logged_once(local_config, source):
    """Vanished is logged once."""
    import zarr
    from obstore.store import MemoryStore

    repo = nb.open_repo()
    nb.index_feed(repo, source, FEED)
    for _ in range(3):
        nb.index_feed(repo, MemoryStore(), FEED)
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    kinds = [e["kind"] for e in json.loads(root.attrs["revisions"])]
    assert kinds.count("vanished") == 1


def test_skipped_names_go_to_the_ledger_once(local_config, source):
    """Skipped names go to the ledger once."""
    import zarr

    base = "observations/reanalysis/gps/gpsro/2020/01/bufr/"
    source.put(base + "README.txt", b"x")
    source.put(base + "gdas.20200101.t06z.gpsro.nc", b"x")
    source.put("observations/reanalysis/gps/other/2020/01/bufr/gdas.20200101.t00z.x.bufr", b"x")
    repo = nb.open_repo()
    counts = nb.index_feed(repo, source, FEED)
    again = nb.index_feed(repo, source, FEED)
    assert counts["skipped"] == 2 and again["skipped"] == 2
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    ledger = json.loads(root.attrs["ledger"])
    reasons = sorted(e["reason"] for e in ledger if e["kind"] == "skipped")
    assert reasons == ["no_cycle_in_name", "not_bufr_suffix"]


def test_truncated_dumps_get_a_ledger_entry_and_a_report_count(local_config, blob):
    """Truncated dumps get a ledger entry and a report count."""
    import zarr
    from obstore.store import MemoryStore

    store = MemoryStore()
    store.put(KEY, blob[:30000])
    repo = nb.open_repo()
    counts = nb.index_feed(repo, store, FEED)
    assert counts["unreadable"] == 1
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    (entry,) = json.loads(root.attrs["ledger"])
    assert entry["kind"] == "truncated" and entry["key"] == KEY and entry["rescan"] is True


def test_rescan_plans_held_unreadable_dumps_again():
    """Rescan plans held unreadable dumps again."""
    cycle = pd.Timestamp("2020-01-01")
    held = pd.DataFrame(
        {
            "key": ["a"],
            "etag": ["1"],
            "size": [10],
            "revision": [0],
            "feed": ["f"],
            "cycle": [cycle],
            "status": ["truncated: cut"],
        }
    )
    listing = [nb.ObjectInfo("a", 10, "1", cycle, "f", cycle)]
    assert nb.plan_objects(held, listing, "f")[1] == []
    (planned,) = nb.plan_objects(held, listing, "f", rescan=True)[1]
    assert planned[0].key == "a"


def test_unchanged_input_makes_no_commit_even_with_ledger_entries(local_config, source):
    """No-op runs must not add commits, also when skipped names are listed every time."""
    source.put("observations/reanalysis/gps/gpsro/2020/01/bufr/README.txt", b"x")
    repo = nb.open_repo()
    nb.index_feed(repo, source, FEED)
    nb.index_feed(repo, source, FEED)
    head = repo.lookup_branch("main")
    for _ in range(2):
        nb.index_feed(repo, source, FEED)
    assert repo.lookup_branch("main") == head


def test_dump_that_stays_truncated_is_rescanned_once(local_config, blob):
    """A rescan that ends in the same status is not repeated on every run."""
    import zarr
    from obstore.store import MemoryStore

    store = MemoryStore()
    store.put(KEY, blob[:30000])
    repo = nb.open_repo()
    nb.index_feed(repo, store, FEED)
    for _ in range(3):
        nb.index_feed(repo, store, FEED, rescan=True)
    session = repo.readonly_session("main")
    assert nb.read_group(session, "files").sizes["file"] == 2
    root = zarr.open_group(session.store, mode="r")
    assert len(json.loads(root.attrs["ledger"])) == 2


def test_bad_length_or_marker_is_corrupt_not_truncated(local_config):
    """Corrupt dumps get their own status and ledger kind."""
    import zarr
    from obstore.store import MemoryStore

    data = set_length(SAMPLE.read_bytes(), 6864, 52)
    result = nb.scan_stream([data])
    assert result.status.startswith("corrupt")
    assert nb.scan_stream([SAMPLE.read_bytes()[:30000]]).status.startswith("truncated")
    store = MemoryStore()
    store.put(KEY, data)
    repo = nb.open_repo()
    assert nb.index_feed(repo, store, FEED)["unreadable"] == 1
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    (entry,) = json.loads(root.attrs["ledger"])
    assert entry["kind"] == "corrupt" and entry["rescan"] is True


def test_an_unknown_edition_is_corrupt_not_truncated():
    """A message of an unsupported BUFR edition after valid ones is corrupt."""
    for edition in (1, 9):
        data = bytearray(SAMPLE.read_bytes())
        assert data[6864:6868] == b"BUFR"
        data[6864 + 7] = edition
        with pytest.raises(decode.CorruptError, match="edition"):
            list(decode.scan_messages([bytes(data)]))
        assert nb.scan_stream([bytes(data)]).status.startswith("corrupt")


def _bit_readers(data: bytes) -> list:
    """Every pybufrkit bit reader this install can build, plus its default."""
    from pybufrkit import bitops

    readers = [bitops.get_bit_reader(data)]
    for name in ("BitStringBitReader", "BitString5BitReader", "PythonBitReader"):
        try:
            readers.append(getattr(bitops, name)(data))
        except Exception:  # noqa: BLE001 - absent, or not for this bitstring version
            continue
    return readers


def test_advance_to_moves_every_bit_reader_forward():
    """The subset skip uses only pybufrkit's public reader calls, whatever the backend."""
    readers = _bit_readers(bytes(range(16)))
    assert len(readers) >= 2
    for reader in readers:
        reader.read_uint(3)
        decode._advance_to(reader, 3 + 8 * 2 + 5)
        assert reader.get_pos() == 24 and reader.read_uint(8) == 3, type(reader).__name__
        with pytest.raises(decode.CorruptError, match="byte count"):
            decode._advance_to(reader, 8)
