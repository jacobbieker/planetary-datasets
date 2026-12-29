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
    volumes, extras = ord_pvol.group_rows(rows)
    assert len(extras) == 0 and list(volumes["key"].str.count(r"\|")) == [1, 1]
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


def test_another_elevation_set_at_one_time_goes_to_late(ingest):
    """Files of a second elevation set at the same nominal time are never on the axis."""
    repo, root, run = ingest
    files = [
        _file(root, 0, ("DBZH",)),
        _file(root, 0, ("DBZH",), elevations=("0.3",)),
        _file(root, 5, ("DBZH",)),
    ]
    out = run(_rows(*files))
    assert (out["volumes"], out["referenced"], out["late"]) == (2, 2, 1)
    late = pvol.late_volumes(repo)
    assert list(late["key"]) == [files[1]["row"]["key"]] or list(late["key"]) == [
        f["row"]["key"] for f in files if "@0.3@" in f["row"]["key"]
    ]
    assert pvol.EXTRA_REASON in list(late["reason"])
    again = run(_rows(*files))
    assert again["volumes"] == 0 and len(pvol.late_volumes(repo)) == 1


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
