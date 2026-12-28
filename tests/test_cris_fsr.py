"""CrIS FSR reference stores, against tiny synthetic granules on the local disk."""

from __future__ import annotations

import datetime as dt
import pathlib

import numpy as np
import pytest
import xarray as xr

from planetary_datasets.providers.virtualized import cris_fsr as c

SIZES = {
    "scan": 2,
    "for": 3,
    "fov": 2,
    "band": 3,
    "pair": 2,
    "xyz": 3,
    "wn_lw": 5,
    "wn_mw": 6,
    "wn_sw": 4,
}
DAY = dt.date(2026, 12, 20)


@pytest.fixture(autouse=True)
def tiny_granules(monkeypatch):
    for name, size in SIZES.items():
        monkeypatch.setitem(c.DIM_SIZES, name, size)


def _write(f, group, arrays, rng, dtypes):
    for name, dims in arrays.items():
        shape = tuple(SIZES[d] for d in dims)
        dtype = np.dtype(dtypes.get(name, "float32"))
        data = (rng.random(shape) * 100).astype(dtype)
        f.create_dataset(
            f"{group}/{name}",
            data=data,
            chunks=shape,
            compression="gzip",
            shuffle=True,
            fillvalue=-999.3 if dtype.kind == "f" else 0,
        )


def granule(
    root: pathlib.Path,
    start: str,
    orbit: int = 1,
    created: str = "20261221000000000000",
    seed: int = 0,
    geo: bool = True,
    sdr: bool = True,
    dtypes: dict | None = None,
    skip: str | None = None,
):
    """One SDR and one GEO granule laid out like NOAA's; returns the SDR values."""
    import h5py

    day = start[:8]
    stop = f"{int(start[8:]) + 50:07d}"
    out = {}
    for product, prefix, group, arrays, make in (
        ("CrIS-FS-SDR", "SCRIF", c.SDR_GROUP, c.SDR_ARRAYS, sdr),
        ("CrIS-SDR-GEO", "GCRSO", c.GEO_GROUP, c.GEO_ARRAYS, geo),
    ):
        if not make:
            continue
        folder = root / product / f"{day[:4]}/{day[4:6]}/{day[6:8]}"
        folder.mkdir(parents=True, exist_ok=True)
        name = f"{prefix}_j02_d{day}_t{start[8:]}_e{stop}_b{orbit:05d}_c{created}_oeac_ops.h5"
        rng = np.random.default_rng(seed)
        with h5py.File(folder / name, "w") as f:
            _write(f, group, {k: v for k, v in arrays.items() if k != skip}, rng, dtypes or {})
            if product == "CrIS-FS-SDR":
                meta = f.create_dataset(c.SDR_META, data=np.zeros(1, "uint8"))
                meta.attrs["N_Granule_ID"] = np.array([[b"J02000000000001"]])
                meta.attrs["N_Granule_Version"] = np.array([[b"A1"]])
                meta.attrs["N_Algorithm_Version"] = np.array([[b"2.O.000.005"]])
                meta.attrs["N_Software_Version"] = np.array([[b"I2.3.17.00"]])
                meta.attrs["N_Instrument_Flight_SW_Version"] = np.array([[7]], dtype="int32")
                meta.attrs["Ascending/Descending_Indicator"] = np.array([[1]], dtype="uint8")
                meta.attrs["N_Number_Of_Scans"] = np.array([[4]], dtype="int32")
                meta.attrs["N_Percent_Missing_Data"] = np.array([[0.5]], dtype="float32")
                meta.attrs["N_Percent_Erroneous_Data"] = np.array([[0.0]], dtype="float32")
                meta.attrs["N_Quality_Summary_Values"] = np.array([[0], [100], [99]], "int32")
        out[prefix] = name
    return out


def reread(path_root: pathlib.Path, product: str, day: dt.date, name: str, group: str):
    import h5py

    with h5py.File(path_root / product / f"{day:%Y/%m/%d}" / name) as f:
        return {k: f[group][k][()] for k in f[group]}


@pytest.fixture
def archive(tmp_path, local_config, monkeypatch):
    """A local stand-in for the n21 bucket, and a store that can reference it."""
    import icechunk
    import obstore

    root = tmp_path / "bucket"
    root.mkdir()
    url = f"file://{root}"
    monkeypatch.setattr(c, "source", lambda satellite: (url, obstore.store.LocalStore(str(root))))

    def open_store(config, satellite, create=True):
        cfg = icechunk.RepositoryConfig()
        cfg.set_virtual_chunk_container(
            icechunk.VirtualChunkContainer(f"{url}/", icechunk.local_filesystem_store(str(root)))
        )
        creds = icechunk.containers_credentials(
            {f"{url}/": icechunk.credentials.LocalFileSystemAccess}
        )
        return icechunk.Repository.open_or_create(
            config.icechunk_storage(c.store_prefix(satellite)),
            cfg,
            authorize_virtual_chunk_access=creds,
        )

    monkeypatch.setattr(c, "open_store", open_store)
    return root


def read(local_config):
    repo = c.open_store(local_config, "n21")
    return repo, xr.open_zarr(
        repo.readonly_session("main").store, consolidated=False, mask_and_scale=False
    )


def test_store_names_and_layout_tables_are_consistent():
    assert c.store_prefix("n20") == "bkr/polar/jpss_cris_fsr_n20.icechunk"
    assert set(c.SDR_ARRAYS) & set(c.GEO_ARRAYS) == set()
    assert set(c.WAVENUMBERS) == {d for d in c.DIM_SIZES if d.startswith("wn_")}


def test_pairing_newest_reprocessing_and_unpaired_granules(archive):
    import obstore

    granule(archive, "202612200000000", created="20261221000000000000")
    second = granule(archive, "202612200000000", created="20261222000000000000")
    granule(archive, "202612200000100", orbit=1, geo=False)
    granule(archive, "202612200000200", sdr=False)
    granule(archive, "202612200000400")
    paired, unpaired = c.day_granules(obstore.store.LocalStore(str(archive)), DAY)
    assert [p[0] for p in paired] == ["202612200000000", "202612200000400"]
    assert paired[0][1].endswith(second["SCRIF"])
    assert len(unpaired["sdr_without_geo"]) == 1 and len(unpaired["geo_without_sdr"]) == 1


def test_placeholder_days_are_not_available(archive):
    import obstore

    granule(archive, "202612200000000")
    (archive / "CrIS-FS-SDR/1958/01/01").mkdir(parents=True)
    (
        archive / "CrIS-FS-SDR/1958/01/01/SCRIF_j02_d19580101_t0000000_e0000300_b00001_c1_ops.h5"
    ).write_bytes(b"x")
    store = obstore.store.LocalStore(str(archive))
    assert c.available_days(store) == [DAY]
    assert c.placeholder_days(store) == ["1958-01-01"]


def test_days_read_back_bit_for_bit_in_order_and_are_not_rewritten(archive, local_config):
    one = granule(archive, "202612200000000", seed=1)
    two = granule(archive, "202612200000100", seed=2)
    granule(archive, "202612210000000", seed=3)
    granule(archive, "202612200000200", geo=False)
    now = dt.datetime(2026, 12, 25)
    assert c.run("n21", local_config, end=DAY, now=now) == 2
    assert c.run("n21", local_config, end=DAY, now=now) == 0
    assert c.run("n21", local_config, now=now) == 1
    repo, ds = read(local_config)
    assert c.written_days(repo) == ["2026-12-20", "2026-12-21"]
    assert ds.sizes["granule"] == 3
    assert (np.diff(ds["granule"].values.astype("int64")) > 0).all()
    for i, names in enumerate((one, two)):
        sdr = reread(archive, "CrIS-FS-SDR", DAY, names["SCRIF"], c.SDR_GROUP)
        geo = reread(archive, "CrIS-SDR-GEO", DAY, names["GCRSO"], c.GEO_GROUP)
        for var, values in {**sdr, **geo}.items():
            np.testing.assert_array_equal(ds[var].values[i], values, err_msg=var)
    assert ds["ES_RealLW"].dims == ("granule", "scan", "for", "fov", "wn_lw")
    assert ds["wn_lw"].values[0] == pytest.approx(648.75)
    assert ds["wn_sw"].values[-1] == pytest.approx(2551.25)
    assert ds["granule_version"].values[0] == "A1"
    assert ds["quality_summary"].values[0].tolist() == [0, 100, 99]
    assert ds["percent_missing"].values[0] == pytest.approx(0.5)
    assert ds["sdr_name"].values[0] == one["SCRIF"]
    root = ds.attrs
    assert list(root["unpaired_granules"]) == ["2026-12-20"]
    assert root["unpaired_granules"]["2026-12-20"]["sdr_without_geo"]["count"] == 1
    assert root["license"].startswith("NOAA data disseminated through NODD")
    revisions = root["revisions"]
    assert len(revisions) == 1 and set(revisions[0]) == {"date", "snapshot_before", "change"}


def test_an_older_day_cannot_be_appended_behind_the_store(archive, local_config):
    granule(archive, "202612210000000")
    granule(archive, "202612200000000")
    c.write_day("n21", dt.date(2026, 12, 21), local_config)
    with pytest.raises(RuntimeError, match="not after"):
        c.write_day("n21", DAY, local_config)


def test_a_changed_structure_is_refused_and_leaves_the_store_unchanged(archive, local_config):
    granule(archive, "202612200000000")
    granule(archive, "202612200000100", dtypes={"ES_RealLW": "float64"})
    with pytest.raises(c.FormatChanged, match="differs"):
        c.write_day("n21", DAY, local_config)
    assert c.written_days(c.open_store(local_config, "n21")) == []


def test_a_day_whose_layout_differs_from_the_stores_is_refused(archive, local_config):
    granule(archive, "202612200000000")
    granule(archive, "202612210000000", dtypes={"QF3_CRISSDR": "int16"})
    c.write_day("n21", DAY, local_config)
    with pytest.raises(c.FormatChanged, match="differs"):
        c.write_day("n21", dt.date(2026, 12, 21), local_config)
    repo, ds = read(local_config)
    assert c.written_days(repo) == ["2026-12-20"] and ds.sizes["granule"] == 1


def test_a_missing_array_is_a_format_change(archive, local_config):
    granule(archive, "202612200000000", skip="ES_NEdNSW")
    with pytest.raises(c.FormatChanged, match="missing"):
        c.write_day("n21", DAY, local_config)


def test_an_unreadable_granule_is_left_out_and_recorded(archive, local_config):
    granule(archive, "202612200000000")
    bad = granule(archive, "202612200000100")
    (archive / "CrIS-FS-SDR/2026/12/20" / bad["SCRIF"]).write_bytes(b"not hdf5")
    c.write_day("n21", DAY, local_config)
    _, ds = read(local_config)
    assert ds.sizes["granule"] == 1
    assert bad["SCRIF"] in ds.attrs["left_out_granules"]["2026-12-20"][0]
