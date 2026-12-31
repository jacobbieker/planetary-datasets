"""Tests of the ODIM_H5 polar volume references, on synthetic volumes written with h5py."""

import calendar
import datetime as dt
import io

import h5py
import numpy as np
import pandas as pd
import pytest
import zarr

from planetary_datasets.providers.odim import fmi, pvol

BASE = dt.datetime(2025, 6, 15)
#: (elangle, rscale, nbins, quantities, shuffle) of each dataset.
SWEEPS = [
    (0.3, 500.0, 50, ("DBZH", "VRADH"), False),
    (0.7, 500.0, 37, ("DBZH", "VRADH"), True),
    (0.4, 125.0, 64, ("DBZH",), False),
]


def build_volume(
    minute: int,
    sweeps=SWEEPS,
    seed: int = 0,
    nrays: int = 40,
    gain=0.01,
    layout: str = "chunked",
    dtype: str = "uint16",
    version: bytes = b"H5rad 2.3",
):
    """An ODIM_H5 PVOL file and the codes written, keyed by ``(dataset, quantity)``.

    ``layout`` is ``chunked`` (20x20, deflate), ``contiguous`` or ``compact``; a float
    ``dtype`` writes NaN fill values.
    """
    rng = np.random.default_rng(seed)
    buffer = io.BytesIO()
    written = {}
    start = BASE + dt.timedelta(minutes=minute)
    with h5py.File(buffer, "w") as h5:
        h5.create_group("what").attrs.update(
            {"object": b"PVOL", "version": version, "source": b"NOD:fitst"}
        )
        h5.create_group("where").attrs.update({"lat": 60.9, "lon": 27.1, "height": 139.0})
        for n, (elangle, rscale, nbins, quantities, shuffle) in enumerate(sweeps, 1):
            group = h5.create_group(f"dataset{n}")
            group.create_group("where").attrs.update(
                {
                    "elangle": elangle,
                    "rscale": rscale,
                    "rstart": 0.0,
                    "nbins": nbins,
                    "nrays": nrays,
                    "a1gate": n,
                }
            )
            sweep_start = start + dt.timedelta(seconds=20 * n)
            sweep_end = sweep_start + dt.timedelta(seconds=15)
            group.create_group("what").attrs.update(
                {
                    "startdate": sweep_start.strftime("%Y%m%d").encode(),
                    "starttime": sweep_start.strftime("%H%M%S").encode(),
                    "enddate": sweep_end.strftime("%Y%m%d").encode(),
                    "endtime": sweep_end.strftime("%H%M%S").encode(),
                }
            )
            azimuths = np.arange(nrays) * 360.0 / nrays
            group.create_group("how").attrs.update(
                {"startazA": azimuths, "stopazA": azimuths + 360.0 / nrays}
            )
            for m, quantity in enumerate(quantities, 1):
                data = group.create_group(f"data{m}")
                data.create_group("what").attrs.update(
                    {
                        "quantity": quantity.encode(),
                        "gain": gain,
                        "offset": -327.68,
                        "nodata": 65535.0,
                        "undetect": 0.0,
                    }
                )
                if np.dtype(dtype).kind == "f":
                    codes = rng.normal(size=(nrays, nbins)).astype(dtype)
                else:
                    codes = rng.integers(0, 65536, size=(nrays, nbins), dtype=dtype)
                codes[:, -3:] = 0
                _dataset(data, codes, layout, shuffle)
                written[(f"dataset{n}", quantity)] = codes
    return buffer.getvalue(), written


def _dataset(group, codes, layout: str, shuffle: bool):
    fill = np.nan if codes.dtype.kind == "f" else None
    if layout == "chunked":
        group.create_dataset(
            "data",
            data=codes,
            chunks=(20, 20),
            compression="gzip",
            shuffle=shuffle,
            fillvalue=fill,
        )
        return
    plist = h5py.h5p.create(h5py.h5p.DATASET_CREATE)
    plist.set_layout(h5py.h5d.COMPACT if layout == "compact" else h5py.h5d.CONTIGUOUS)
    space = h5py.h5s.create_simple(codes.shape)
    created = h5py.h5d.create(group.id, b"data", h5py.h5t.py_create(codes.dtype), space, dcpl=plist)
    created.write(h5py.h5s.ALL, h5py.h5s.ALL, np.ascontiguousarray(codes))


def _key(minute: int) -> str:
    stamp = BASE + dt.timedelta(minutes=minute)
    return f"{stamp:%Y/%m/%d}/fitst/{stamp:%Y%m%d%H%M}_fitst_PVOL.h5"


@pytest.fixture
def site_repo(tmp_path):
    import icechunk

    root = tmp_path / "objects"
    root.mkdir()
    storage = icechunk.local_filesystem_storage(str(tmp_path / "site.icechunk"))
    config = icechunk.RepositoryConfig.default()
    config.set_virtual_chunk_container(
        icechunk.VirtualChunkContainer(
            f"file://{root}/", icechunk.local_filesystem_store(str(root))
        )
    )
    credentials = icechunk.containers_credentials({f"file://{root}/": None})
    repo = icechunk.Repository.create(storage, config, authorize_virtual_chunk_access=credentials)
    return repo, root


class Fetcher:
    """Serves the objects written under the container root."""

    def __init__(self, root):
        self.root = root

    def __call__(self, key, store):
        return (self.root / key).read_bytes()


def _write(root, objects: dict) -> pd.DataFrame:
    rows = []
    for key, raw in objects.items():
        path = root / key
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(raw)
        modified = pd.Timestamp.now(tz="UTC").tz_localize(None).floor("s") + pd.Timedelta("1h")
        rows.append(
            {"key": key, "time": fmi.parse_key(key), "size": len(raw), "last_modified": modified}
        )
    return pd.DataFrame(rows).sort_values("time").reset_index(drop=True)


def _ingest(repo, root, objects, **kwargs):
    rows = _write(root, objects)
    out = pvol.ingest_rows(rows, repo, f"file://{root}/", None, Fetcher(root), **kwargs)
    return out, rows


def _open(repo):
    return zarr.open_group(repo.readonly_session("main").store, mode="r")


def test_index_finds_every_sweep_and_chunk():
    """Every dataset is a sweep, every quantity has every chunk of its grid."""
    raw, _ = build_volume(0)
    index = pvol.index_volume(raw)
    assert [s.base for s in index.sweeps] == [
        "sweep_00.30_500m",
        "sweep_00.70_500m",
        "sweep_00.40_125m",
    ]
    first = index.sweeps[0].quantities["DBZH"]
    assert first.chunks == (20, 20) and first.dtype == "<u2"
    assert len(first.refs) == 2 * 3
    assert index.sweeps[1].quantities["DBZH"].filters[0][0] == pvol.SHUFFLE
    assert index.sweeps[0].start == calendar.timegm((2025, 6, 15, 0, 0, 20))
    assert index.sweeps[0].end - index.sweeps[0].start == 15


def test_store_reads_back_the_written_codes_bit_for_bit(site_repo):
    """Codes read through the virtual references equal the codes written."""
    repo, root = site_repo
    volumes = {_key(5 * i): build_volume(5 * i, seed=i) for i in range(3)}
    out, rows = _ingest(repo, root, {k: v[0] for k, v in volumes.items()})
    assert (out["volumes"], out["referenced"], out["sweeps"]) == (3, 3, 9)
    group = _open(repo)
    for i, (_, written) in enumerate(volumes.values()):
        for (dataset, quantity), codes in written.items():
            elangle, rscale = SWEEPS[int(dataset[7:]) - 1][:2]
            name = f"sweep_{elangle:05.2f}_{rscale:g}m"
            got = group[name][quantity][i]
            assert got.dtype == codes.dtype and np.array_equal(got, codes)
    result = pvol.readback(repo, rows, None, Fetcher(root))
    assert result["mismatches"] == [] and result["quantities"] == 15
    assert list(group["volumes/odim_version"][:]) == ["H5rad 2.3"] * 3


def test_physical_masks_nodata_undetect_and_missing_quantities(site_repo):
    """Physical values are NaN for nodata/undetect codes and absent quantities."""
    repo, root = site_repo
    sweeps = [(0.3, 500.0, 50, ("DBZH",), False)]
    first = build_volume(0, sweeps=sweeps)[0]
    second, written = build_volume(5, sweeps=[(0.3, 500.0, 50, ("DBZH", "ZDR"), False)])
    _ingest(repo, root, {_key(0): first, _key(5): second})
    group = _open(repo)["sweep_00.30_500m"]
    assert np.isnan(pvol.physical(group, "ZDR", 0)).all()
    values = pvol.physical(group, "ZDR", 1)
    codes = written[("dataset1", "ZDR")]
    assert np.isnan(values[codes == 0]).all()
    keep = (codes != 0) & (codes != 65535)
    np.testing.assert_allclose(values[keep], codes[keep] * 0.01 - 327.68)


def test_a_layout_change_gets_a_variant_group(site_repo):
    """A sweep with other gates or chunk filters is filed in ``_v2``, not mixed."""
    repo, root = site_repo
    _ingest(repo, root, {_key(0): build_volume(0, sweeps=SWEEPS[:1])[0]})
    wider = [(0.3, 500.0, 60, ("DBZH", "VRADH"), False)]
    _ingest(repo, root, {_key(5): build_volume(5, sweeps=wider)[0]})
    shuffled = [(0.3, 500.0, 50, ("DBZH", "VRADH"), True)]
    _ingest(repo, root, {_key(10): build_volume(10, sweeps=shuffled)[0]})
    _ingest(repo, root, {_key(15): build_volume(15, sweeps=SWEEPS[:1])[0]})
    group = _open(repo)
    assert group["sweep_00.30_500m"]["time"].shape == (2,)
    assert group["sweep_00.30_500m_v2"].attrs["layout"]["nbins"] == 60
    assert group["sweep_00.30_500m_v3"]["DBZH"].shape == (1, 40, 50)


def test_an_odim_version_change_gets_a_variant_group(site_repo):
    """A sweep from a new ODIM version is filed in ``_v2``; one axis never mixes versions."""
    repo, root = site_repo
    _ingest(repo, root, {_key(0): build_volume(0, sweeps=SWEEPS[:1])[0]})
    _ingest(repo, root, {_key(5): build_volume(5, sweeps=SWEEPS[:1], version=b"H5rad 2.4")[0]})
    group = _open(repo)
    assert group["sweep_00.30_500m"].attrs["layout"]["odim_version"] == "H5rad 2.3"
    assert group["sweep_00.30_500m_v2"].attrs["layout"]["odim_version"] == "H5rad 2.4"
    assert group["sweep_00.30_500m"]["time"].shape == group["sweep_00.30_500m_v2"]["time"].shape


def test_late_and_unstarted_volumes(site_repo):
    """Volumes before the start are dropped, behind the newest go to /late."""
    repo, root = site_repo
    objects = {_key(minute): build_volume(minute)[0] for minute in (0, 5, 10)}
    rows = _write(root, objects)
    kwargs = {"source": f"file://{root}/", "store": None, "fetcher": Fetcher(root)}
    start = "2025-06-15 00:01"
    out = pvol.ingest_rows(rows[rows["key"] != _key(5)], repo, start=start, **kwargs)
    assert (out["volumes"], out["before_start"]) == (1, 1)
    out = pvol.ingest_rows(rows[rows["key"] == _key(5)], repo, start=start, **kwargs)
    assert (out["volumes"], out["late"]) == (0, 1)
    assert list(pvol.late_volumes(repo)["key"]) == [_key(5)]
    assert _open(repo).attrs["start"] == "2025-06-15T00:01:00Z"
    before = repo.lookup_branch("main")
    with pytest.raises(ValueError, match="starts at"):
        pvol.ingest_rows(rows, repo, start="2025-06-14", **kwargs)
    assert repo.lookup_branch("main") == before


def test_a_start_read_back_from_the_store_resumes_the_ingest(site_repo):
    """The recorded start is text ending in Z; passing it back (a resumed backfill) works."""
    repo, root = site_repo
    objects = {_key(minute): build_volume(minute)[0] for minute in (0, 5, 10)}
    rows = _write(root, objects)
    kwargs = {"source": f"file://{root}/", "store": None, "fetcher": Fetcher(root)}
    pvol.ingest_rows(rows[rows["key"] == _key(0)], repo, start="2025-06-15 00:00", **kwargs)
    held = _open(repo).attrs["start"]
    assert held.endswith("Z")
    out = pvol.ingest_rows(rows[rows["key"] != _key(0)], repo, start=pd.Timestamp(held), **kwargs)
    assert (out["volumes"], out["before_start"]) == (2, 0)


def test_a_store_with_volumes_and_no_start_is_refused(site_repo):
    """A pilot store never adopts the forward start."""
    repo, root = site_repo
    _ingest(repo, root, {_key(0): build_volume(0)[0]})
    before = repo.lookup_branch("main")
    with pytest.raises(ValueError, match="records no start"):
        fmi.forward("fitst", repo=repo, lister=None, start="2025-06-15")
    assert repo.lookup_branch("main") == before


def test_a_broken_volume_is_recorded_not_referenced(site_repo):
    """An unreadable file is a /volumes row with its problem and no sweeps."""
    repo, root = site_repo
    out, _ = _ingest(repo, root, {_key(0): b"not hdf5", _key(5): build_volume(5)[0]})
    assert (out["volumes"], out["referenced"]) == (2, 1)
    group = _open(repo)
    assert "index failed" in str(group["volumes/problem"][0])
    assert list(group["volumes/sweeps"][:]) == [0, 3]


def test_a_sweep_not_after_its_group_skips_the_volume(site_repo):
    """A volume whose sweep would go back in its group's time is not referenced."""
    repo, root = site_repo
    _ingest(repo, root, {_key(10): build_volume(10)[0]})
    raw = build_volume(0)[0]
    key = _key(15)
    out, _ = _ingest(repo, root, {key: raw})
    assert out["referenced"] == 0
    assert "not after" in str(_open(repo)["volumes/problem"][-1])


def test_keys_and_sites():
    """Only PVOL keys of a five-letter radar on their own day are volumes."""
    assert fmi.parse_key(_key(5)) == pd.Timestamp("2025-06-15 00:05")
    assert fmi.parse_key("2025/06/15/fitst/202506160005_fitst_PVOL.h5") is None
    assert fmi.parse_key("2025/06/15/fitst/202506150005_fiother_PVOL.h5") is None
    assert fmi.store_prefix("fianj") == "bkr/precipradar/fmi_pvol/fianj.icechunk"
    with pytest.raises(ValueError):
        fmi.store_prefix("../x")


def test_the_asset_is_defined():
    """The Dagster asset loads, tagged manual, under precipradar."""
    from dags.assets import fmi_pvol

    keys = {key.to_user_string() for key in fmi_pvol.fmi_pvol.keys}
    assert keys == {"precipradar/fmi_pvol"}


def test_forward_commits_each_settled_day_once(site_repo, monkeypatch):
    """Only days that ended an hour ago are indexed, one commit per day."""
    repo, root = site_repo
    monkeypatch.setattr(fmi, "SOURCE", f"file://{root}/")
    minutes = (0, 5, 24 * 60, 24 * 60 + 5, 48 * 60)
    rows = _write(root, {_key(m): build_volume(m)[0] for m in minutes})

    def lister(site, days, store):
        return rows

    def commits():
        return [c.message for c in repo.ancestry(branch="main") if "volumes" in c.message]

    before = len(commits())
    now = dt.datetime(2025, 6, 17, 0, 30, tzinfo=dt.timezone.utc)
    out = fmi.forward(
        "fitst",
        repo=repo,
        now=now,
        store=object(),
        lister=lister,
        fetcher=Fetcher(root),
        start="2025-06-15",
    )
    assert out["volumes"] == 2
    assert len(commits()) - before == 1
    now = dt.datetime(2025, 6, 17, 1, 30, tzinfo=dt.timezone.utc)
    out = fmi.forward(
        "fitst",
        repo=repo,
        now=now,
        store=object(),
        lister=lister,
        fetcher=Fetcher(root),
        start="2025-06-15",
    )
    assert out["volumes"] == 2
    group = _open(repo)
    assert group["volumes/time"].shape == (4,)
    assert group.attrs["read_cost"] == fmi.READ_COST
    assert group.attrs["license"] == "CC-BY-4.0"


def test_a_short_or_failed_read_raises_and_commits_nothing(site_repo):
    """A read that fails or is short is retried by a rerun, never recorded as a problem.

    Only its tries are logged (``read_try``); no volume or reference is written.
    """
    repo, root = site_repo
    rows = _write(root, {_key(0): build_volume(0)[0]})
    rows.loc[0, "size"] += 1
    before = repo.lookup_branch("main")
    with pytest.raises(pvol.ReadError, match="listing says"):
        pvol.ingest_rows(rows, repo, f"file://{root}/", None, Fetcher(root))

    def failing(key, store):
        raise OSError("connection reset")

    rows.loc[0, "size"] -= 1
    with pytest.raises(pvol.ReadError, match="connection reset"):
        pvol.ingest_rows(rows, repo, f"file://{root}/", None, failing)
    assert repo.lookup_branch("main") != before
    assert pvol.skip_counts(repo) == {"read_try": 1}
    assert "volumes" not in zarr.open_group(repo.readonly_session("main").store, mode="r")
    out = pvol.ingest_rows(rows, repo, f"file://{root}/", None, Fetcher(root))
    assert out["referenced"] == 1


def test_problems_and_before_start_go_to_the_skip_ledger_and_can_be_retried(site_repo):
    """Skips are logged per key with their reason; retry_problems reads problems again."""
    repo, root = site_repo
    objects = {_key(0): build_volume(0)[0], _key(5): b"not hdf5", _key(10): build_volume(10)[0]}
    rows = _write(root, objects)
    kwargs = {"source": f"file://{root}/", "store": None, "fetcher": Fetcher(root)}
    start = "2025-06-15 00:01"
    out = pvol.ingest_rows(rows, repo, start=start, **kwargs)
    assert (out["referenced"], out["before_start"]) == (1, 1)
    pvol.ingest_rows(rows, repo, start=start, **kwargs)
    table = pvol.skipped(repo)
    assert pvol.skip_counts(repo) == {"before_start": 1, "problem": 1}
    assert len(table[table["kind"] == "before_start"]) == 1
    assert "index failed" in table[table["kind"] == "problem"]["reason"].iloc[0]
    (root / _key(5)).write_bytes(build_volume(5)[0])
    rows = _write(root, {**objects, _key(5): build_volume(5)[0]})
    out = pvol.ingest_rows(rows, repo, start=start, retry_problems=True, **kwargs)
    assert out["retry"] == {"retried": 1, "still_failing": 0, "now_index": 1}
    assert list(pvol.late_volumes(repo)["key"]) == [_key(5)]
    assert pvol.skip_counts(repo)["retried"] == 1
    counts = (len(pvol.late_volumes(repo)), len(pvol.skipped(repo)))
    before = repo.lookup_branch("main")
    out = pvol.ingest_rows(rows, repo, start=start, retry_problems=True, **kwargs)
    assert out["retry"] == {"retried": 0, "still_failing": 0, "now_index": 0}
    assert (len(pvol.late_volumes(repo)), len(pvol.skipped(repo))) == counts
    assert repo.lookup_branch("main") == before


def test_a_problem_that_still_fails_is_logged_once_per_reason(site_repo):
    """Retrying a still-broken volume logs one retry_failed row and never writes /late."""
    repo, root = site_repo
    objects = {_key(0): build_volume(0)[0], _key(5): b"not hdf5", _key(10): build_volume(10)[0]}
    rows = _write(root, objects)
    kwargs = {"source": f"file://{root}/", "store": None, "fetcher": Fetcher(root)}
    pvol.ingest_rows(rows, repo, **kwargs)
    for _ in range(3):
        out = pvol.ingest_rows(rows, repo, retry_problems=True, **kwargs)
        assert out["retry"]["still_failing"] == 1
    table = pvol.skipped(repo)
    assert len(table[table["kind"] == "retry_failed"]) == 1
    assert pvol.late_volumes(repo).empty


def test_contiguous_data_reads_back_bit_for_bit_and_compact_is_refused(site_repo):
    """Contiguous datasets are one reference each; compact storage cannot be referenced."""
    repo, root = site_repo
    raw, written = build_volume(0, sweeps=SWEEPS[:1], layout="contiguous")
    index = pvol.index_volume(raw)
    assert index.sweeps[0].quantities["DBZH"].chunks == (40, 50)
    out, rows = _ingest(repo, root, {_key(0): raw})
    assert out["refs"] == 2
    group = _open(repo)["sweep_00.30_500m"]
    assert np.array_equal(group["DBZH"][0], written[("dataset1", "DBZH")])
    assert pvol.readback(repo, rows, None, Fetcher(root))["mismatches"] == []
    with pytest.raises(pvol.VolumeError, match="compact"):
        pvol.index_volume(build_volume(5, sweeps=SWEEPS[:1], layout="compact")[0])


def test_nan_fill_values_keep_one_group(site_repo):
    """Float data with NaN fill values matches its own layout, so no variant is made."""
    repo, root = site_repo
    objects = {_key(m): build_volume(m, sweeps=SWEEPS[:1], dtype="float32")[0] for m in (0, 5)}
    _ingest(repo, root, objects)
    group = _open(repo)
    assert "sweep_00.30_500m_v2" not in group
    assert group["sweep_00.30_500m"]["DBZH"].shape[0] == 2
    assert np.isnan(group["sweep_00.30_500m"]["DBZH"].fill_value)


def test_forward_relists_recent_days_so_late_files_are_recorded(site_repo, monkeypatch):
    """A file uploaded for an indexed day after it was indexed reaches /late."""
    repo, root = site_repo
    monkeypatch.setattr(fmi, "SOURCE", f"file://{root}/")
    first = {_key(m): build_volume(m)[0] for m in (0, 24 * 60)}
    listed = _write(root, first)
    kwargs = {"repo": repo, "store": object(), "fetcher": Fetcher(root), "start": "2025-06-15"}
    now = dt.datetime(2025, 6, 17, 1, 30, tzinfo=dt.timezone.utc)
    fmi.forward("fitst", now=now, lister=lambda site, days, store: listed, **kwargs)
    late = _write(root, {**first, _key(5): build_volume(5)[0]})
    seen = []

    def lister(site, days, store):
        seen.extend(days)
        return late

    fmi.forward("fitst", now=now + dt.timedelta(days=1), lister=lister, **kwargs)
    assert min(seen) == dt.date(2025, 6, 15)
    assert list(pvol.late_volumes(repo)["key"]) == [_key(5)]


def test_a_group_from_before_layout_versions_keeps_its_axis(site_repo):
    """A held layout without ``odim_version`` matches, is stamped, then versions split."""
    repo, root = site_repo
    _ingest(repo, root, {_key(0): build_volume(0, sweeps=SWEEPS[:1])[0]})
    session = repo.writable_session("main")
    group = zarr.open_group(session.store, mode="a")["sweep_00.30_500m"]
    legacy = dict(group.attrs["layout"])
    legacy.pop("odim_version")
    group.attrs["layout"] = legacy
    session.commit("a layout from before odim_version")
    _ingest(repo, root, {_key(5): build_volume(5, sweeps=SWEEPS[:1])[0]})
    group = _open(repo)["sweep_00.30_500m"]
    assert group["time"].shape == (2,)
    assert group.attrs["layout"]["odim_version"] == "H5rad 2.3"
    assert "sweep_00.30_500m_v2" not in _open(repo)
    _ingest(repo, root, {_key(10): build_volume(10, sweeps=SWEEPS[:1], version=b"H5rad 2.4")[0]})
    assert _open(repo)["sweep_00.30_500m_v2"]["time"].shape == (1,)


def test_a_second_writer_is_refused(site_repo):
    """The writer attribute admits one named writer at a time."""
    repo, _ = site_repo
    pvol.claim_writer(repo, "backfill")
    pvol.claim_writer(repo, "backfill")
    with pytest.raises(pvol.WriterError, match="backfill"):
        pvol.claim_writer(repo, "forward")
    pvol.release_writer(repo, "forward")
    assert _open(repo).attrs["writer"] == "backfill"
    with pytest.raises(pvol.WriterError):
        pvol.claim_writer(repo, "forward")
    pvol.release_writer(repo, "backfill")
    pvol.claim_writer(repo, "forward")
