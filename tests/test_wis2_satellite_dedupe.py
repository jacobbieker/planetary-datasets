"""The array-based copy choice against the implementations it replaced, row for row.

``_earliest_copies_before`` is ``_earliest_copies`` as it was before the preallocated,
uint32-arrival rewrite; ``_radiance_copies_before`` is ``write_group``'s pandas table
choice (most valid channels, then the first copy; first arrival per identity). Both run on
the same randomized spools as the new code, with repeats, NaT arrivals, stored identities,
empty files and arrivals outside uint32's range.
"""

from __future__ import annotations

import threading
import time
from collections import Counter

import numpy as np
import pandas as pd
import pytest

from planetary_datasets.providers.observations import wis2_satellite as sat


def _earliest_copies_before(paths, stored, group, counts):
    ids, arrivals = [], []
    for path in paths:
        with np.load(path, allow_pickle=True) as data:
            ids.append(data["observation_identity"].astype("int64"))
            arrivals.append(data["arrival_time"].astype("datetime64[s]").astype("int64"))
    if not ids:
        return None
    offsets = np.cumsum([0, *(a.size for a in ids)])
    identity, arrived = np.concatenate(ids), np.concatenate(arrivals)
    del ids, arrivals
    counts[f"{group}_decoded"] += int(identity.size)
    arrived[arrived == np.iinfo("int64").min] = np.iinfo("int64").max
    known = np.sort(np.fromiter(stored, dtype="int64", count=len(stored))) if stored else None
    bucket = (identity & (sat.DEDUPE_BUCKETS - 1)).astype("uint8")
    by_bucket = np.argsort(bucket, kind="stable")
    bounds = np.cumsum([0, *np.bincount(bucket, minlength=sat.DEDUPE_BUCKETS)])
    chosen = []
    for b in range(sat.DEDUPE_BUCKETS):
        index = by_bucket[bounds[b] : bounds[b + 1]]
        ident = identity[index]
        if known is not None and known.size:
            at = np.minimum(np.searchsorted(known, ident), known.size - 1)
            new = known[at] != ident
            index, ident = index[new], ident[new]
        order = np.lexsort((index, arrived[index], ident))
        first = np.ones(order.size, dtype=bool)
        first[1:] = ident[order][1:] != ident[order][:-1]
        chosen.append(index[order[first]])
    rows = np.sort(np.concatenate(chosen))
    counts[f"{group}_duplicates"] += counts[f"{group}_decoded"] - int(rows.size)
    files = np.searchsorted(offsets, rows, side="right") - 1
    keep = {}
    for index in np.unique(files):
        mine = rows[files == index]
        keep[int(index)] = (mine - offsets[index]).astype("int32")
    return keep


def _radiance_copies_before(paths, stored, group, counts):
    keys = []
    for index, path in enumerate(paths):
        with np.load(path, allow_pickle=True) as data:
            ids, valid = data["observation_identity"], data["valid_channels"]
            arrived = data["arrival_time"]
        keys.append(
            pd.DataFrame(
                {
                    "id": ids,
                    "valid": valid,
                    "arrival": arrived,
                    "file": index,
                    "row": np.arange(ids.size),
                }
            )
        )
    if not keys:
        return None
    table = pd.concat(keys, ignore_index=True)
    counts[f"{group}_decoded"] += len(table)
    table = table[~table["id"].isin(stored)]
    first_arrival = table.groupby("id")["arrival"].min()
    table = table.sort_values(["id", "valid"], ascending=[True, False]).drop_duplicates("id")
    counts[f"{group}_duplicates"] += counts[f"{group}_decoded"] - len(table)
    keep = {file: np.sort(rows["row"].to_numpy()) for file, rows in table.groupby("file")}
    firsts = {}
    for file, rows in keep.items():
        with np.load(paths[file], allow_pickle=True) as data:
            identity = data["observation_identity"][rows]
        values = first_arrival.reindex(identity).to_numpy()
        firsts[file] = np.asarray(values, dtype="datetime64[s]")
    return keep, firsts


def _spools(tmp_path, seed, files=12, ancient=False, channels=False):
    """Random spools in the archiver's own format, and identities as if already stored."""
    rng = np.random.default_rng(seed)
    pool = int(rng.integers(50, 6000))
    paths = []
    for index in range(files):
        size = int(rng.choice([0, 1, int(rng.integers(0, 4000))], p=[0.1, 0.1, 0.8]))
        ids = rng.integers(-pool, pool, size) * 7919  # many copies, negative too
        if rng.random() < 0.3:
            ids = ids + rng.integers(-(2**62), 2**62)  # large identities, every low bit
        start = np.datetime64("2026-11-01T06:00", "s")
        if ancient and index % 3 == 0:
            start = np.datetime64("1950-01-01T00:00", "s")  # before 1970: widens to int64
        if rng.random() < 0.5:
            seconds = np.full(size, start + np.timedelta64(int(rng.integers(0, 600)), "s"))
        else:
            seconds = start + rng.integers(0, 600, size).astype("timedelta64[s]")
        seconds[rng.random(size) < rng.choice([0.0, 0.05, 1.0])] = np.datetime64("NaT", "s")
        arrays = {"observation_identity": ids, "arrival_time": seconds, "time": seconds}
        if channels:
            arrays["valid_channels"] = rng.integers(0, 6, size)
        path = tmp_path / f"{seed}_{index}.npz"
        sat._save_spool(path, arrays)
        paths.append(str(path))
    stored = {int(i) * 7919 for i in rng.integers(-pool, pool, int(rng.integers(0, 400)))}
    return paths, stored


def _same(keep, expected):
    """Two choices keep the same files and rows."""
    assert keep.keys() == expected.keys()
    for index, rows in expected.items():
        assert keep[index].tolist() == rows.tolist()


@pytest.mark.parametrize("seed", range(40))
@pytest.mark.parametrize("ancient", [False, True])
def test_earliest_copies_match_the_previous_choice(tmp_path, seed, ancient):
    """Product groups: the same rows, in the same order, and the same counts."""
    paths, stored = _spools(tmp_path, seed, ancient=ancient)
    before, after = Counter(), Counter()
    expected = _earliest_copies_before(paths, stored, "g", before)
    as_array = np.array(sorted(stored), dtype="int64")
    keep = sat._earliest_copies(paths, sat._identity_array(as_array), "g", after)
    _same(keep, expected)
    assert all(rows.dtype == np.int32 for rows in keep.values())
    assert after == before
    # A set is still accepted.
    _same(sat._earliest_copies(paths, stored, "g", Counter()), expected)


@pytest.mark.parametrize("seed", range(40))
@pytest.mark.parametrize("ancient", [False, True])
def test_radiance_copies_match_the_pandas_table(tmp_path, seed, ancient):
    """Radiance groups: the same rows and first arrivals as the pandas table chose."""
    paths, stored = _spools(tmp_path, seed, ancient=ancient, channels=True)
    before, after = Counter(), Counter()
    expected, expected_firsts = _radiance_copies_before(paths, stored, "g", before)
    keep, firsts = sat._most_channels_copies(paths, sat._identity_array(stored), "g", after)
    _same(keep, expected)
    assert firsts.keys() == expected_firsts.keys()
    for index, values in expected_firsts.items():
        assert firsts[index].dtype == np.dtype("datetime64[s]")
        np.testing.assert_array_equal(firsts[index], values)
    assert after == before


def test_no_paths_is_none():
    """Nothing decoded gives None, as before."""
    assert sat._earliest_copies([], np.empty(0, "int64"), "g", Counter()) is None
    assert sat._most_channels_copies([], None, "g", Counter()) is None


def test_rows_are_read_from_the_header(tmp_path):
    """Row counts come from the npy header, zstd spool or plain savez."""
    path = tmp_path / "a.npz"
    sat._save_spool(path, {"observation_identity": np.arange(1234)})
    assert sat._spooled_rows(str(path)) == 1234
    np.savez(tmp_path / "b.npz", observation_identity=np.arange(7))
    assert sat._spooled_rows(str(tmp_path / "b.npz")) == 7


def test_identity_arrays_are_sorted_and_unique():
    """Stored identities become a sorted, unique int64 array."""
    out = sat._identity_array({5, -3, 9})
    assert out.dtype == np.int64 and out.tolist() == [-3, 5, 9]
    assert sat._identity_array(np.array([4, 4, -1])).tolist() == [-1, 4]
    assert sat._identity_array(None).size == 0


def test_the_gate_holds_rows_over_budget_until_others_finish():
    """A second group over the budget waits; one alone over it still runs."""
    gate = sat._DedupeGate(100)
    order = []
    entered = threading.Event()

    def big():
        with gate.rows(80):
            entered.set()
            time.sleep(0.2)
            order.append("big done")

    def second():
        entered.wait()
        with gate.rows(80):
            order.append("second in")

    threads = [threading.Thread(target=big), threading.Thread(target=second)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert order == ["big done", "second in"]
    with gate.rows(1000):  # over the budget alone still runs
        assert gate.running == 1000
    assert gate.running == 0
