"""Tests of the ORD per-site PVOL references, on synthetic partial volumes written with h5py."""

import datetime as dt

import numpy as np
import pandas as pd
import pytest
import zarr
from test_odim_pvol import BASE, Fetcher, build_volume, site_repo  # noqa: F401

from planetary_datasets.providers.odim import ord_pvol, pvol

ELEVATIONS = ("0.3", "0.7")


def _sweeps(quantities, elevations=ELEVATIONS):
    return [(float(e), 500.0, 40, tuple(quantities), False) for e in elevations]


def _key(minute: int, quantities, elevations=ELEVATIONS) -> str:
    stamp = BASE + dt.timedelta(minutes=minute)
    return (
        f"{stamp:%Y/%m/%d}/BE/behel/PVOL/behel@{stamp:%Y%m%dT%H%M}@"
        f"{'_'.join(elevations)}@{'_'.join(quantities)}.h5"
    )


def _file(root, minute: int, quantities, elevations=ELEVATIONS, seed: int = 0) -> dict:
    """Write one file of a partial volume; return its listing row and codes."""
    raw, codes = build_volume(
        minute, sweeps=_sweeps(quantities, elevations), seed=seed, nrays=40
    )
    key = _key(minute, quantities, elevations)
    (root / key).parent.mkdir(parents=True, exist_ok=True)
    (root / key).write_bytes(raw)
    modified = pd.Timestamp.now(tz="UTC").tz_localize(None).floor("s") + pd.Timedelta("1h")
    return {
        "row": {
            "key": key,
            "time": ord_pvol.parse_key(key)[0],
            "size": len(raw),
            "last_modified": modified,
        },
        "codes": codes,
    }


def _rows(*files) -> pd.DataFrame:
    frame = pd.DataFrame([f["row"] for f in files])
    return frame.sort_values(["time", "key"]).reset_index(drop=True)


@pytest.fixture
def ingest(site_repo, monkeypatch):  # noqa: F811
    repo, root = site_repo
    monkeypatch.setattr(ord_pvol, "SOURCE", f"file://{root}/")

    def run(rows, **kw):
        return ord_pvol.ingest(
            rows, repo, None, Fetcher(root), start=pd.Timestamp(BASE), **kw
        )

    return repo, root, run


def _open(repo):
    return zarr.open_group(repo.readonly_session("main").store, mode="r")


def test_two_files_of_a_volume_are_one_time_axis_position(ingest):
    """DBZH and TH files of one nominal time share a position and read back bit for bit."""
    repo, root, run = ingest
    files = [_file(root, m, (q,), seed=m) for m in (0, 5) for q in ("DBZH", "TH")]
    rows = _rows(*files)
    out = run(rows)
    assert (out["volumes"], out["referenced"], out["sweeps"]) == (2, 2, 4)
    group = _open(repo)
    assert group["sweep_00.30_500m/time"].shape == (2,)
    assert group["sweep_00.30_500m"].attrs["layout"]["exact_quantities"]
    for m, f in zip((0, 0, 5, 5), files, strict=True):
        for (dataset, q), codes in f["codes"].items():
            elangle = float(ELEVATIONS[int(dataset[7:]) - 1])
            stored = group[f"sweep_{elangle:05.2f}_500m"][q][m // 5]
            assert stored.tobytes() == codes.tobytes()
    volumes = ord_pvol.group_rows(rows)
    assert list(volumes["key"].str.count(r"\|")) == [1, 1]
    result = pvol.readback(repo, volumes, None, Fetcher(root))
    assert result["mismatches"] == [] and result["volumes"] == 2 and result["quantities"] == 8
    assert pvol._held_keys(repo) == set(rows["key"])


def test_a_volume_with_another_quantity_set_gets_a_variant_group(ingest):
    """A time with only the DBZH file never shares an axis with DBZH+TH volumes."""
    repo, root, run = ingest
    files = [
        _file(root, 0, ("DBZH",)),
        _file(root, 0, ("TH",)),
        _file(root, 5, ("DBZH",)),
        _file(root, 10, ("DBZH",)),
        _file(root, 10, ("TH",)),
    ]
    out = run(_rows(*files))
    assert out["referenced"] == 3
    group = _open(repo)
    assert list(group["sweep_00.30_500m/volume_time"][:] - 1) == [
        int((BASE + dt.timedelta(minutes=m)).replace(tzinfo=dt.timezone.utc).timestamp()) - 1
        for m in (0, 10)
    ]
    assert group["sweep_00.30_500m_v2/time"].shape == (1,)
    assert set(group["sweep_00.30_500m_v2"].attrs["layout"]["quantities"]) == {"DBZH"}


def test_two_scans_at_one_time_get_their_own_groups(ingest):
    """A reflectivity and a Doppler scan at one nominal time never share a time axis."""
    repo, root, run = ingest
    doppler = ("0.7", "1.5")
    files = [
        _file(root, m, ("DBZH",), seed=m) for m in (0, 5)
    ] + [_file(root, m, ("VRAD",), elevations=doppler, seed=m + 1) for m in (0, 5)]
    rows = _rows(*files)
    out = run(rows)
    assert (out["volumes"], out["referenced"], out["late"]) == (4, 4, 0)
    group = _open(repo)
    assert group["sweep_00.30_500m/time"].shape == (2,)
    assert group["sweep_00.70_500m/time"].shape == (2,)
    assert group["sweep_00.70_500m_v2/time"].shape == (2,)
    assert group["sweep_00.70_500m"].attrs["layout"]["series"] == "0.3_0.7"
    assert group["sweep_00.70_500m_v2"].attrs["layout"]["series"] == "0.7_1.5"
    assert list(group["sweep_00.70_500m_v2"].attrs["elevations"]) == [0.7, 1.5]
    assert len(pvol.late_volumes(repo)) == 0
    volumes = ord_pvol.group_rows(rows)
    result = pvol.readback(repo, volumes, None, Fetcher(root))
    assert result["mismatches"] == [] and result["volumes"] == 4
    assert result["quantities"] > 0
    assert run(rows)["volumes"] == 0
    later = _file(root, 10, ("VRAD",), elevations=doppler)
    assert run(_rows(*files, later))["referenced"] == 1


def test_a_file_after_its_volume_was_written_is_late_once(ingest):
    """The TH file that arrives after the volume was indexed goes to /late, once."""
    repo, root, run = ingest
    dbzh = [_file(root, m, ("DBZH",)) for m in (0, 5)]
    run(_rows(*dbzh))
    th = _file(root, 5, ("TH",))
    out = run(_rows(*dbzh, th))
    assert out["late"] == 1 and out["volumes"] == 0
    assert list(pvol.late_volumes(repo)["key"]) == [th["row"]["key"]]
    assert run(_rows(*dbzh, th))["late"] == 0
    assert _open(repo)["sweep_00.30_500m/time"].shape == (2,)


def test_a_quantity_in_two_files_is_a_problem(ingest):
    """Two files of a volume that both hold DBZH are recorded, not referenced."""
    repo, root, run = ingest
    a = _file(root, 0, ("DBZH",))
    key_b = a["row"]["key"].replace("@DBZH.h5", "@DBZH_TH.h5")
    raw, _ = build_volume(0, sweeps=_sweeps(("DBZH", "TH")), nrays=40)
    (root / key_b).write_bytes(raw)
    b = {"row": {**a["row"], "key": key_b, "size": len(raw)}, "codes": {}}
    out = run(_rows(a, b))
    assert (out["volumes"], out["referenced"]) == (1, 0)
    volumes = _open(repo)["volumes"]
    assert "already in another file" in str(volumes["problem"][0])


def test_keys_and_prefixes():
    key = _key(0, ("DBZH", "TH"))
    assert ord_pvol.parse_key(key)[1:] == ("0.3_0.7", "DBZH_TH")
    assert ord_pvol.parse_key(key.replace("/PVOL/", "/SCAN/")) is None
    assert ord_pvol.parse_key(key.replace("2025/06/15", "2025/06/16")) is None
    assert ord_pvol.store_prefix("NL", "nldhl") == "bkr/precipradar/ord/pvol/NL/nldhl.icechunk"
    with pytest.raises(ValueError):
        ord_pvol.store_prefix("nl", "nldhl")


def test_forward_indexes_settled_days_after_the_start(ingest, monkeypatch):
    repo, root, run = ingest
    minutes = (0, 5, 24 * 60, 24 * 60 + 5)
    rows = _rows(*[_file(root, m, (q,)) for m in minutes for q in ("DBZH", "TH")])
    monkeypatch.setattr(ord_pvol, "FORWARD_START", pd.Timestamp(BASE))

    def lister(country, site, days, store):
        return rows[rows["time"].dt.date.isin(days)]

    now = dt.datetime(2025, 6, 16, 12, tzinfo=dt.timezone.utc)
    out = ord_pvol.forward(
        "BE", "behel", repo=repo, now=now, store=object(), lister=lister,
        fetcher=Fetcher(root), start=pd.Timestamp(BASE),
    )
    assert (out["volumes"], out["referenced"]) == (2, 2)
    assert _open(repo).attrs["writer"] == ord_pvol.WRITER
    again = ord_pvol.forward(
        "BE", "behel", repo=repo, now=now, store=object(), lister=lister,
        fetcher=Fetcher(root), start=pd.Timestamp(BASE),
    )
    assert again["volumes"] == 0
    assert np.all(_open(repo)["volumes/sweeps"][:] == 2)


def test_a_read_failed_volume_joins_its_own_scans_axis_on_retry(ingest):
    """Retried files compare with their scan's newest volume, not the global newest."""
    repo, root, run = ingest
    doppler = ("0.7", "1.5")
    a = [_file(root, m, ("DBZH",), seed=m) for m in (0, 5, 10)]
    b = [_file(root, m, ("VRAD",), elevations=doppler, seed=m + 1) for m in (0, 5)]
    rows = _rows(*a, *b)

    class Flaky(Fetcher):
        broken = True

        def __call__(self, key, store):
            if self.broken and "@VRAD" in key and "T0005" in key:
                raise OSError("down")
            return super().__call__(key, store)

    flaky = Flaky(root)
    out = ord_pvol.ingest(
        rows, repo, None, flaky, start=pd.Timestamp(BASE), read_tries=1
    )
    assert out["read_failed"] == 1 and out["referenced"] == 4
    flaky.broken = False
    again = ord_pvol.ingest(
        rows, repo, None, flaky, start=pd.Timestamp(BASE), retry_read_failed=True
    )
    assert again["referenced"] == 1 and again["late"] == 0
    assert _open(repo)["sweep_00.70_500m_v2/time"].shape == (2,)
    assert len(pvol.late_volumes(repo)) == 0
    result = pvol.readback(repo, ord_pvol.group_rows(rows), None, flaky)
    assert result["mismatches"] == [] and result["quantities"] > 0


def test_elevation_sets_are_canonical():
    one = _key(0, ("DBZH",), ("0.3", "0.5", "1.0"))
    other = _key(0, ("DBZH",), ("1.0", "0.50", "0.3"))
    assert ord_pvol.key_elevations(one) == ord_pvol.key_elevations(other) == "0.3_0.5_1"
    rows = pd.DataFrame(
        [
            {"key": k, "time": ord_pvol.parse_key(k)[0], "size": 1, "last_modified": BASE}
            for k in (one, other.replace("@DBZH", "@TH"))
        ]
    )
    volumes = ord_pvol.group_rows(rows)
    assert len(volumes) == 1 and list(volumes["series"]) == ["0.3_0.5_1"]


def test_too_many_variants_fails_loudly_and_writes_nothing(ingest, monkeypatch):
    """A sweep with no variant slot left raises; the files stay unreferenced and retryable."""
    repo, root, run = ingest
    monkeypatch.setattr(pvol, "MAX_SERIES_VARIANTS", 1)
    files = [_file(root, 0, ("DBZH",)), _file(root, 5, ("DBZH", "TH"))]
    rows = _rows(*files)
    with pytest.raises(pvol.VariantLimitError):
        run(rows)
    assert pvol.last_volume(repo) is None
    monkeypatch.setattr(pvol, "MAX_SERIES_VARIANTS", 8)
    out = run(rows)
    assert (out["volumes"], out["referenced"]) == (2, 2)


def test_a_store_without_a_series_column_is_refused(ingest):
    """A store written by the one-file-per-volume path cannot take partial volumes."""
    repo, root, run = ingest
    rows = _rows(_file(root, 0, ("DBZH",)))
    pvol.ingest_rows(
        rows, repo, ord_pvol.SOURCE, None, Fetcher(root), start=pd.Timestamp(BASE)
    )
    with pytest.raises(ValueError, match="no series column"):
        run(_rows(_file(root, 5, ("DBZH",))))


def test_jittering_elevations_are_one_nominal_scan(ingest):
    """Measured elevations that wobble within the tolerance share one series and groups."""
    repo, root, run = ingest
    wobble = [("0.46", "1.5"), ("0.49", "1.47"), ("0.45", "1.6"), ("0.5", "1.52")]
    files = [
        _file(root, m, ("DBZH",), elevations=wobble[i], seed=m) for i, m in enumerate((0, 5, 10, 15))
    ]
    rows = _rows(*files)
    out = run(rows)
    assert (out["volumes"], out["referenced"]) == (4, 4)
    book = ord_pvol.ScanBook.load(repo)
    assert book.sets == [[0.5, 1.5]]
    group = _open(repo)
    assert group["sweep_00.50_500m/time"].shape == (4,)
    assert group["sweep_01.50_500m/time"].shape == (4,)
    assert sorted(float(x) for x in group["sweep_00.50_500m/elangle"][:]) == [0.45, 0.46, 0.49, 0.5]
    volumes = ord_pvol.group_rows(rows, book)
    assert set(volumes["series"]) == {"0.5_1.5"}
    result = pvol.readback(repo, volumes, None, Fetcher(root))
    assert result["mismatches"] == [] and result["quantities"] > 0


def test_distinct_scans_stay_distinct_and_a_new_scan_is_recorded(ingest):
    """Scans that differ beyond the tolerance, or in count, are never merged."""
    repo, root, run = ingest
    a, b, c = ("0.5", "1.0"), ("0.5", "2.0"), ("0.5", "1.0", "2.0")
    files = [
        _file(root, 0, ("DBZH",), elevations=a),
        _file(root, 5, ("DBZH",), elevations=b),
        _file(root, 10, ("DBZH",), elevations=c),
        _file(root, 15, ("DBZH",), elevations=("0.55", "1.1")),
    ]
    run(_rows(*files))
    book = ord_pvol.ScanBook.load(repo)
    assert book.sets == [[0.5, 1.0], [0.5, 2.0], [0.5, 1.0, 2.0]]
    volumes = ord_pvol.group_rows(_rows(*files), book)
    assert list(volumes["series"]) == ["0.5_1", "0.5_2", "0.5_1_2", "0.5_1"]
    new = _file(root, 20, ("DBZH",), elevations=("0.5", "3.0"))
    run(_rows(*files, new))
    assert ord_pvol.ScanBook.load(repo).sets[-1] == [0.5, 3.0]
    assert len(ord_pvol.ScanBook.load(repo).sets) == 4
    assert _open(repo).attrs["scan_tolerance"] == ord_pvol.TOLERANCE


def test_a_radar_in_the_refused_list_is_not_indexed():
    with pytest.raises(ord_pvol.UnsupportedSite, match="hubud"):
        ord_pvol.forward("HU", "hubud", repo=object(), store=object())


def test_forward_continues_a_backfilled_store_with_an_earlier_start(ingest):
    """A store backfilled from before the forward start is continued, not refused."""
    repo, root, run = ingest
    rows = _rows(*[_file(root, m, ("DBZH",)) for m in (0, 5, 24 * 60, 24 * 60 + 5)])
    run(rows[rows["time"] < pd.Timestamp(BASE) + pd.Timedelta("1D")])

    def lister(country, site, days, store):
        return rows[rows["time"].dt.date.isin(days)]

    now = dt.datetime(2025, 6, 17, 12, tzinfo=dt.timezone.utc)
    out = ord_pvol.forward(
        "BE", "behel", repo=repo, now=now, store=object(), lister=lister, fetcher=Fetcher(root)
    )
    assert out["referenced"] == 2
    assert _open(repo).attrs["start"].startswith("2025-06-15")


def test_a_held_file_keeps_its_scan_when_a_nearer_scan_appears(ingest):
    """Reclassifying a held file would change its series: it never happens."""
    repo, root, run = ingest
    first = [
        _file(root, 0, ("DBZH",), elevations=("0.5", "1.0")),
        _file(root, 5, ("DBZH",), elevations=("0.5", "1.15"), seed=1),
    ]
    run(_rows(*first))
    nearer = _file(root, 10, ("DBZH",), elevations=("0.5", "1.25"), seed=2)
    rows = _rows(*first, nearer)
    out = run(rows)
    assert out["referenced"] == 1
    book = ord_pvol.ScanBook.load(repo)
    assert book.sets == [[0.5, 1.0], [0.5, 1.2]]
    key = first[1]["row"]["key"]
    assert book.match(key) == "0.5_1" and book.sets[1] == [0.5, 1.2]
    volumes = ord_pvol.group_rows(rows, book)
    assert list(volumes["series"]) == ["0.5_1", "0.5_1", "0.5_1.2"]
    again = run(rows)
    assert again["volumes"] == 0 and again["referenced"] == 0
    result = pvol.readback(repo, volumes, None, Fetcher(root))
    assert result["mismatches"] == [] and result["quantities"] > 0


def test_no_scan_is_made_for_a_file_that_cannot_be_indexed(ingest):
    """Files before the start create no scan."""
    repo, root, run = ingest
    old = _file(root, -60, ("DBZH",), elevations=("0.5", "9.0"))
    new = _file(root, 0, ("DBZH",), elevations=("0.5", "1.0"))
    run(_rows(old, new))
    assert ord_pvol.ScanBook.load(repo).sets == [[0.5, 1.0]]


def test_a_store_with_volumes_and_no_scan_sets_is_refused(ingest):
    repo, root, run = ingest
    run(_rows(_file(root, 0, ("DBZH",))))
    session = repo.writable_session("main")
    group = zarr.open_group(session.store, mode="a")
    del group.attrs["scan_sets"]
    session.commit("drop scans")
    with pytest.raises(ValueError, match="scan_sets"):
        run(_rows(_file(root, 5, ("DBZH",))))


def test_saving_scans_keeps_what_another_writer_recorded(ingest):
    repo, root, run = ingest
    a, b = ord_pvol.ScanBook.load(repo), ord_pvol.ScanBook.load(repo)
    a.series(_key(0, ("DBZH",), ("0.5", "1.0")))
    a.save(repo)
    b.series(_key(0, ("DBZH",), ("0.5", "2.0")))
    b.save(repo)
    assert ord_pvol.ScanBook.load(repo).sets == [[0.5, 1.0], [0.5, 2.0]]


def test_sweeps_are_matched_by_nominal_elevation_and_none_is_dropped(ingest):
    """Files whose measured elevations differ still merge, and repeated elevations stay."""
    repo, root, run = ingest
    a = _file(root, 0, ("DBZH",), elevations=("0.46", "0.46", "1.5"))
    b = _file(root, 0, ("VRAD",), elevations=("0.52", "0.52", "1.47"), seed=3)
    out = run(_rows(a, b))
    assert (out["volumes"], out["referenced"], out["sweeps"]) == (1, 1, 3)
    group = _open(repo)
    assert group["sweep_00.50_500m/time"].shape == (2,)
    assert group["sweep_01.50_500m/time"].shape == (1,)
    assert "DBZH" in group["sweep_00.50_500m"] and "VRAD" in group["sweep_00.50_500m"]


def _backfill_script():
    import importlib.util
    import pathlib

    path = pathlib.Path(__file__).resolve().parents[1] / "scripts" / "ord_pvol_backfill.py"
    spec = importlib.util.spec_from_file_location("ord_pvol_backfill", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_writer_claim_release_failure_never_hides_the_original_error(site_repo, monkeypatch):
    repo, _ = site_repo

    def broken(repo, name):
        raise OSError("release failed")

    monkeypatch.setattr(pvol, "release_writer", broken)
    with pytest.raises(ValueError, match="the block"):
        with pvol.writer_claim(repo, "w"):
            raise ValueError("the block")
    monkeypatch.undo()
    with pvol.writer_claim(repo, "w"):
        assert _open(repo).attrs["writer"] == "w"
    assert _open(repo).attrs["writer"] == ""


def test_write_batch_skips_held_volumes_and_refuses_partly_held_ones(ingest):
    from types import SimpleNamespace

    repo, root, run = ingest
    files = [_file(root, 0, ("DBZH",)), _file(root, 0, ("TH",))]
    run(_rows(*files))
    keys = [f["row"]["key"] for f in files]

    def item(key, minute):
        row = SimpleNamespace(
            key=key,
            time=pd.Timestamp(BASE) + pd.Timedelta(minutes=minute),
            size=1,
            last_modified=pd.Timestamp(BASE),
            series="0.3_0.7",
        )
        return pvol.Indexed(row, None, "problem")

    out = pvol.write_batch(repo, [item(pvol.KEY_SEP.join(keys), 5)], ord_pvol.SOURCE, "dup")
    assert out["volumes"] == 0
    with pytest.raises(ValueError, match="already in the store"):
        pvol.write_batch(
            repo, [item(pvol.KEY_SEP.join([keys[0], "new.h5"]), 10)], ord_pvol.SOURCE, "part"
        )


def test_ingest_leaves_read_failed_and_late_files_out_of_the_scans(ingest):
    repo, root, run = ingest
    base = [_file(root, m, ("DBZH",), seed=m) for m in (0, 10)]
    run(_rows(*base))
    failed = _file(root, 15, ("DBZH",), elevations=("0.5", "7.0"))
    pvol.record_read_failures(repo, [(pd.Series(failed["row"]).to_frame().T.itertuples().__next__(), "x")], 1)
    late = _file(root, 5, ("DBZH",), elevations=("0.3", "0.7"), seed=9)
    out = run(_rows(*base, failed, late))
    assert out["late"] == 1
    assert ord_pvol.ScanBook.load(repo).sets == [[0.3, 0.7]]


def test_merge_with_no_tolerance_needs_an_exact_nominal_match():
    raw, _ = build_volume(0, sweeps=_sweeps(("DBZH",)), nrays=40)
    index = pvol.index_volume(raw)
    merged = pvol.merge_volumes([("a.h5", None, index)], "0.3_0.7")
    assert [s.nominal for s in merged.sweeps] == [0.3, 0.7]
    with pytest.raises(pvol.VolumeError, match="not within"):
        pvol.merge_volumes([("a.h5", None, pvol.index_volume(raw))], "0.31_0.7")


def test_backfill_radars_are_the_union_over_days_and_receipts_are_per_radar(
    ingest, tmp_path, monkeypatch
):
    script = _backfill_script()
    days = {
        "2025/06/15/": ["BE", "HU"],
        "2025/06/16/": ["NL", "xx"],
        "2025/06/15/BE/": ["behel"],
        "2025/06/15/HU/": ["hubud", "hupog"],
        "2025/06/16/NL/": ["nldhl"],
    }
    monkeypatch.setattr(ord_pvol, "_prefixes", lambda store, prefix: days.get(prefix, []))
    start, end = pd.Timestamp("2025-06-15"), pd.Timestamp("2025-06-17")
    assert script.radars(start, end, object()) == [("BE", "behel"), ("HU", "hupog"), ("NL", "nldhl")]

    seen = []
    monkeypatch.setattr(script, "radars", lambda s, e, store: [("BE", "behel"), ("NL", "nldhl")])
    monkeypatch.setattr(ord_pvol, "source_store", object)
    monkeypatch.setattr(ord_pvol, "list_site_days", lambda *a: pd.DataFrame({"size": [3]}))
    monkeypatch.setattr(
        script, "do_radar", lambda c, s, *a: seen.append((c, s)) or {"radar": f"{c}/{s}"}
    )
    for shard in (0, 1):
        monkeypatch.setattr(
            "sys.argv", ["x", str(shard), "2", str(tmp_path), "2025-06-15", "2025-06-17"]
        )
        script.main()
    names = sorted(p.name for p in (tmp_path / "receipts").iterdir())
    assert names == ["BE-behel.json", "NL-nldhl.json"] and sorted(seen) == [
        ("BE", "behel"),
        ("NL", "nldhl"),
    ]


def test_do_radar_reads_back_only_stored_volumes_and_a_radar_with_none_gets_a_receipt(
    ingest, monkeypatch
):
    repo, root, run = ingest
    script = _backfill_script()
    files = [_file(root, m, (q,), seed=m) for m in (0, 5) for q in ("DBZH", "TH")]
    rows = _rows(*files)
    monkeypatch.setattr(ord_pvol, "open_site_repo", lambda c, s: repo)
    monkeypatch.setattr(ord_pvol, "list_site_days", lambda *a: rows)
    monkeypatch.setattr(script, "manifest_bytes", lambda c, s: 123)
    receipt = script.do_radar(
        "BE", "behel", pd.Timestamp(BASE), pd.Timestamp(BASE) + pd.Timedelta("1D"), None,
        Fetcher(root),
    )
    assert (receipt["volumes"], receipt["referenced"], receipt["problems"]) == (2, 2, 0)
    assert receipt["readback"]["quantities"] > 0 and receipt["readback"]["mismatches"] == []
    first = receipt["first_day_readback"]
    assert first["day"] == "2025-06-15" and first["quantities"] > 0 and first["mismatches"] == []
    assert receipt["manifest_bytes"] == 123

    # a radar whose files are all before the store's start writes no volume: a receipt, not an error
    other = ord_pvol.open_site_repo
    early = pd.Timestamp(BASE) + pd.Timedelta("1D")
    monkeypatch.setattr(
        ord_pvol, "list_site_days", lambda *a: rows.assign(time=rows["time"] - pd.Timedelta("2D"))
    )
    del other
    fresh = _fresh_repo(root.parent)
    monkeypatch.setattr(ord_pvol, "open_site_repo", lambda c, s: fresh)
    monkeypatch.setattr(ord_pvol, "store_start", lambda repo: early)
    got = script.do_radar(
        "BE", "behel", early - pd.Timedelta("3D"), early, None, Fetcher(root)
    )
    assert got["volumes"] == 0 and "note" in got


def _fresh_repo(tmp_path):
    import icechunk

    storage = icechunk.local_filesystem_storage(str(tmp_path / "other.icechunk"))
    config = icechunk.RepositoryConfig.default()
    config.set_virtual_chunk_container(
        icechunk.VirtualChunkContainer(
            f"file://{tmp_path}/objects/", icechunk.local_filesystem_store(str(tmp_path / "objects"))
        )
    )
    credentials = icechunk.containers_credentials({f"file://{tmp_path}/objects/": None})
    return icechunk.Repository.create(storage, config, authorize_virtual_chunk_access=credentials)


def test_backfill_end_is_clamped_to_the_last_settled_day(tmp_path, monkeypatch):
    script = _backfill_script()
    ends = []
    monkeypatch.setattr(script, "radars", lambda s, e, store: [("BE", "behel")])
    monkeypatch.setattr(ord_pvol, "source_store", object)
    monkeypatch.setattr(ord_pvol, "list_site_days", lambda *a: pd.DataFrame({"size": [1]}))
    monkeypatch.setattr(
        script, "do_radar", lambda c, s, start, end, *a: ends.append(end) or {"radar": "x"}
    )
    monkeypatch.setattr("sys.argv", ["x", "0", "1", str(tmp_path), "2025-06-15", "2099-01-01"])
    script.main()
    now = pd.Timestamp.now(tz="UTC").tz_localize(None)
    assert ends[0] in {(now - ord_pvol.FORWARD_SETTLE).floor("D"), (now - ord_pvol.FORWARD_SETTLE - pd.Timedelta("1min")).floor("D")}


def test_a_failed_first_day_readback_stops_the_radar_and_marks_it_failed(ingest, monkeypatch):
    repo, root, run = ingest
    script = _backfill_script()
    files = [_file(root, m, ("DBZH",), seed=m) for m in (0, 5)]
    later = [_file(root, m + 1440, ("DBZH",), seed=m) for m in (0, 5)]
    rows = _rows(*files, *later)
    monkeypatch.setattr(ord_pvol, "open_site_repo", lambda c, s: repo)
    monkeypatch.setattr(ord_pvol, "list_site_days", lambda *a: rows)
    monkeypatch.setattr(script, "manifest_bytes", lambda c, s: 0)
    calls = []
    real = ord_pvol.ingest

    def ingest_days(*args, **kwargs):
        calls.append(1)
        return real(*args, **kwargs)

    monkeypatch.setattr(ord_pvol, "ingest", ingest_days)
    monkeypatch.setattr(
        script, "sample_readback",
        lambda *a: {"volumes": 1, "quantities": 1, "mismatches": ["x"]},
    )
    receipt = script.do_radar(
        "BE", "behel", pd.Timestamp(BASE), pd.Timestamp(BASE) + pd.Timedelta("3D"), None,
        Fetcher(root),
    )
    assert "failed" in receipt and len(calls) == 1
    assert zarr.open_group(repo.readonly_session("main").store, mode="r").attrs["writer"] == ""
