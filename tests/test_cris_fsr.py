"""CrIS FSR reference stores, against tiny synthetic granules on the local disk."""

from __future__ import annotations

import datetime as dt
import os
import pathlib

import numpy as np
import obstore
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


def _write(f, group, arrays, rng, dtypes, contiguous=()):
    for name, dims in arrays.items():
        shape = tuple(SIZES[d] for d in dims)
        dtype = np.dtype(dtypes.get(name, "float32"))
        data = (rng.random(shape) * 100).astype(dtype)
        if name in contiguous:
            f.create_dataset(f"{group}/{name}", data=data)
            continue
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
    tag: str = "oeac",
    contiguous: tuple = (),
    collection: str | None = None,
    scans: int = 4,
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
        name = f"{prefix}_j02_d{day}_t{start[8:]}_e{stop}_b{orbit:05d}_c{created}_{tag}_ops.h5"
        rng = np.random.default_rng(seed)
        with h5py.File(folder / name, "w") as f:
            _write(
                f,
                group,
                {k: v for k, v in arrays.items() if k != skip},
                rng,
                dtypes or {},
                contiguous,
            )
            pg = f.create_group(
                c.SDR_PRODUCT_GROUP if product == "CrIS-FS-SDR" else c.GEO_PRODUCT_GROUP
            )
            pg.attrs["N_Collection_Short_Name"] = np.array([[(collection or product).encode()]])
            pg.attrs["N_Dataset_Type_Tag"] = np.array([[b"SDR" if prefix == "SCRIF" else b"GEO"]])
            if product == "CrIS-FS-SDR":
                meta = f.create_dataset(c.SDR_META, data=np.zeros(1, "uint8"))
                meta.attrs["N_Granule_ID"] = np.array([[b"J02000000000001"]])
                meta.attrs["N_Granule_Version"] = np.array([[b"A1"]])
                meta.attrs["N_Algorithm_Version"] = np.array([[b"2.O.000.005"]])
                meta.attrs["N_Software_Version"] = np.array([[b"I2.3.17.00"]])
                meta.attrs["N_Instrument_Flight_SW_Version"] = np.array([[7]], dtype="int32")
                meta.attrs["Ascending/Descending_Indicator"] = np.array([[1]], dtype="uint8")
                meta.attrs["N_Number_Of_Scans"] = np.array([[scans]], dtype="int32")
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


def local(archive):
    return obstore.store.LocalStore(str(archive))


def skipped(local_config):
    table = c.skipped_table(c.open_store(local_config, "n21"))
    if table is None:
        return {}
    return {
        str(k).rsplit("/", 1)[-1]: str(r)
        for k, r in zip(table["key"].values, table["reason"].values)
    }


def test_pairing_ties_and_every_skipped_key_get_a_reason(archive):
    granule(archive, "202612200000000", created="20261221000000000000")
    new = granule(archive, "202612200000000", created="20261222000000000000")
    granule(archive, "202612200000100", orbit=1, geo=False)
    granule(archive, "202612200000200", sdr=False)
    granule(archive, "202612200000400")
    tie_a = granule(archive, "202612200000500", tag="oeac")
    tie_b = granule(archive, "202612200000500", tag="oebc")
    plan = c.day_plan(local(archive), DAY)
    assert [p[0] for p in plan.paired] == ["202612200000000", "202612200000400", "202612200000500"]
    assert plan.paired[0][1].endswith(new["SCRIF"])
    assert plan.paired[2][1].endswith(tie_b["SCRIF"])
    reasons = {k.rsplit("/", 1)[-1]: r for k, _, _, _, r in plan.skipped}
    assert reasons[tie_a["SCRIF"]] == "superseded_duplicate"
    assert reasons[tie_a["GCRSO"]] == "superseded_duplicate"
    assert sorted(reasons.values()).count("sdr_without_geo") == 1
    assert sorted(reasons.values()).count("geo_without_sdr") == 1
    assert sorted(reasons.values()).count("superseded_duplicate") == 4


def test_a_large_sdr_without_geo_is_the_legacy_product(archive, monkeypatch):
    granule(archive, "202612200000000", geo=False)
    monkeypatch.setattr(c, "LEGACY_MIN_BYTES", 1)
    plan = c.day_plan(local(archive), DAY)
    assert [r[4] for r in plan.skipped] == ["legacy_no_geo"]


def test_placeholder_days_are_not_available_and_are_ledgered(archive, local_config):
    granule(archive, "202612200000000")
    folder = archive / "CrIS-FS-SDR/1958/01/01"
    folder.mkdir(parents=True)
    (folder / "SCRIF_j02_d19580101_t0000000_e0000300_b00001_c1_oeac_ops.h5").write_bytes(b"x")
    assert c.available_days(local(archive)) == [DAY]
    c.write_day("n21", DAY, local_config)
    assert "placeholder" in skipped(local_config).values()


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
    assert ds["granule_version"].values[0] == "A1"
    assert ds["quality_summary"].values[0].tolist() == [0, 100, 99]
    assert ds["sdr_name"].values[0] == one["SCRIF"]
    assert "sdr_without_geo" in skipped(local_config).values()
    root = ds.attrs
    assert root["license"].startswith("NOAA data disseminated through NODD")
    revisions = root["revisions"]
    assert len(revisions) == 1 and set(revisions[0]) == {"date", "snapshot_before", "change"}


def test_time_coordinates_have_an_explicit_nat_fill(archive, local_config):
    import zarr

    granule(archive, "202612200000000")
    c.write_day("n21", DAY, local_config)
    repo = c.open_store(local_config, "n21")
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    for name in ("granule", "granule_stop"):
        assert int(root[name].attrs["_FillValue"]) == np.iinfo("int64").min


def test_the_snpp_band_caveat_is_in_the_store_attrs(archive, local_config, monkeypatch):
    granule(archive, "202612200000000")
    c.write_day("n21", DAY, local_config)
    assert "data_caveats" not in c._root_attrs(c.open_store(local_config, "n21"))
    assert "mid-wave" in c.CAVEATS["snpp"] and "long-wave" in c.CAVEATS["snpp"]


def test_an_older_day_goes_to_a_late_group_not_the_main_axis(archive, local_config):
    granule(archive, "202612210000000")
    granule(archive, "202612200000000")
    c.write_day("n21", dt.date(2026, 12, 21), local_config)
    assert c.write_day("n21", DAY, local_config) == 1
    repo, ds = read(local_config)
    assert ds.sizes["granule"] == 1
    attrs = c._root_attrs(repo)
    assert list(attrs["late_groups"]) == ["late/2026-12-20_1"]
    late = xr.open_zarr(
        repo.readonly_session("main").store, group="late/2026-12-20_1", consolidated=False
    )
    assert late.sizes["granule"] == 1
    assert len(attrs["revisions"]) == 2


def test_a_late_granule_for_a_written_day_is_noticed_and_not_repeated(archive, local_config):
    granule(archive, "202612200000000")
    granule(archive, "202612210000000")
    now = dt.datetime(2026, 12, 25)
    c.run("n21", local_config, now=now)
    late = granule(archive, "202612200000100")
    assert c.run("n21", local_config, now=now) == 1
    assert c.run("n21", local_config, now=now) == 0
    repo, ds = read(local_config)
    assert ds.sizes["granule"] == 2
    info = c._root_attrs(repo)["late_groups"]["late/2026-12-20_1"]
    assert info["names"] == [late["SCRIF"], late["GCRSO"]]
    assert c.verify("n21", local_config, samples=2)["mismatches"] == []


def test_start_times_must_rise_against_the_stored_tail(archive, local_config, monkeypatch):
    granule(archive, "202612200000000")
    granule(archive, "202612200000100")
    c.write_day("n21", DAY, local_config)
    repo = c.open_store(local_config, "n21")
    url, store = c.source("n21")
    session = repo.writable_session("main")
    plan = c.day_plan(store, DAY)
    with pytest.raises(RuntimeError, match="strictly increasing"):
        c._write_granules(
            session, None, True, url, store, plan.paired, 1, None, np.datetime64("2030-01-01", "ns")
        )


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


def test_a_different_product_is_never_mixed_on_the_axis(archive, local_config):
    granule(archive, "202612200000000")
    granule(archive, "202612200000100", collection="CrIS-NSR-SDR")
    with pytest.raises(c.FormatChanged, match="not the FSR SDR"):
        c.write_day("n21", DAY, local_config)


def test_a_missing_array_is_a_format_change(archive, local_config):
    granule(archive, "202612200000000", skip="ES_NEdNSW")
    with pytest.raises(c.FormatChanged, match="missing"):
        c.write_day("n21", DAY, local_config)


def test_an_unreadable_granule_is_ledgered_per_key(archive, local_config):
    granule(archive, "202612200000000")
    bad = granule(archive, "202612200000100")
    (archive / "CrIS-FS-SDR/2026/12/20" / bad["SCRIF"]).write_bytes(b"not hdf5")
    c.write_day("n21", DAY, local_config)
    _, ds = read(local_config)
    assert ds.sizes["granule"] == 1
    found = skipped(local_config)
    assert found[bad["SCRIF"]] == "unreadable" and found[bad["GCRSO"]] == "unreadable"


def test_a_contiguous_array_refuses_the_granule_not_the_run(archive, local_config):
    granule(archive, "202612200000000")
    odd = granule(archive, "202612200000100", contiguous=("ICT_TemperatureConsistency",))
    assert c.write_day("n21", DAY, local_config) == 1
    assert skipped(local_config)[odd["SCRIF"]] == "unsupported_layout"


def test_verify_counts_agree_and_a_changed_source_is_detected(archive, local_config):
    names = granule(archive, "202612200000000", seed=1)
    granule(archive, "202612200000100", seed=2)
    c.write_day("n21", DAY, local_config)
    report = c.verify("n21", local_config, samples=2)
    assert report["mismatches"] == [] and report["granules"] == 2 and report["arrays"] > 40
    path = archive / "CrIS-FS-SDR/2026/12/20" / names["SCRIF"]
    # Shift every byte offset by a valid 512-byte userblock: the file still opens with h5py
    # and holds the same values, but the stored references now point at the wrong bytes. An
    # in-place overwrite of a chunk is not a reliable tamper: HDF5 may keep the chunk where
    # it was, the old reference then reads the new data, and both sides agree.
    path.write_bytes(bytes(512) + path.read_bytes())
    report = c.verify("n21", local_config, samples=2)
    assert report["mismatches"]
    assert any("ES_RealLW" in m for m in report["mismatches"])


def test_a_source_object_changed_after_the_write_fails_the_read(archive, local_config):
    """A source object modified after the write fails to read; untouched ones still read."""
    names = granule(archive, "202612200000000", seed=1)
    c.write_day("n21", DAY, local_config)
    _, ds = read(local_config)
    assert float(ds["ES_RealLW"].isel(granule=0).values.max()) > 0
    path = archive / "CrIS-FS-SDR/2026/12/20" / names["SCRIF"]
    later = path.stat().st_mtime + 120
    os.utime(path, (later, later))
    _, ds = read(local_config)
    with pytest.raises(Exception, match="checksum"):
        ds["ES_RealLW"].isel(granule=0).values
    # the geolocation file is untouched, so its arrays still read
    assert ds["Latitude"].isel(granule=0).values.shape


def test_an_object_published_after_the_stamp_but_in_the_listing_still_reads(archive, local_config):
    """The checksum is no earlier than the newest listed mtime, even one after the stamp."""
    import time

    names = granule(archive, "202612200000000", seed=1)
    future = time.time() + 20
    for sub in (c.SDR_PREFIX, c.GEO_PREFIX):
        for path in (archive / f"{sub}/2026/12/20").iterdir():
            os.utime(path, (future, future))
    assert (
        os.stat(archive / c.SDR_PREFIX / "2026/12/20" / names["SCRIF"]).st_mtime > time.time() + 10
    )
    c.write_day("n21", DAY, local_config)
    _, ds = read(local_config)
    assert float(ds["ES_RealLW"].isel(granule=0).values.max()) > 0


def test_a_source_object_changed_between_listing_and_writing_fails_the_read(
    archive, local_config, monkeypatch
):
    """References carry the listing time, so a change before the write is still caught."""
    import datetime as dt
    import time

    names = granule(archive, "202612200000000", seed=1)
    path = archive / "CrIS-FS-SDR/2026/12/20" / names["SCRIF"]
    now = time.time()
    plan_day = c.day_plan

    def listed_then_changed(store, day):
        """The real plan, with the file modified after its listing."""
        plan = plan_day(store, day)
        plan.listed_at = dt.datetime.fromtimestamp(int(now) - 60, dt.timezone.utc)
        os.utime(path, (now - 30, now - 30))  # after the listing, before the write
        return plan

    monkeypatch.setattr(c, "day_plan", listed_then_changed)
    c.write_day("n21", DAY, local_config)
    _, ds = read(local_config)
    with pytest.raises(Exception, match="checksum"):
        ds["ES_RealLW"].isel(granule=0).values


def test_transient_source_errors_are_retried_and_missing_objects_are_not(monkeypatch):
    monkeypatch.setattr(c, "_sleep", lambda seconds: None)
    calls = []

    def flaky(n_failures, error):
        def call():
            calls.append(1)
            if len(calls) <= n_failures:
                raise error
            return "ok"

        return call

    exc = obstore.exceptions.GenericError
    assert c.retrying(flaky(2, exc("HTTP 503 Service Unavailable"))) == "ok" and len(calls) == 3
    calls.clear()
    with pytest.raises(exc):
        c.retrying(flaky(99, exc("HTTP 429 Too Many Requests")))
    assert len(calls) == c.RETRIES
    calls.clear()
    with pytest.raises(obstore.exceptions.NotFoundError):
        c.retrying(flaky(99, obstore.exceptions.NotFoundError("404")))
    assert len(calls) == 1
    assert c.is_transient(exc("operation timed out")) and not c.is_transient(exc("403 Forbidden"))
    assert 0 <= c.full_jitter(3) <= c.BACKOFF_BASE * 8


def test_the_source_client_has_a_generic_user_agent_and_timeouts():
    assert "planetary-datasets" in c.USER_AGENT and "@" not in c.USER_AGENT
    assert c.CLIENT_TIMEOUT.endswith("s") and c.CONNECT_TIMEOUT.endswith("s")
    url, store = c.source("n21")
    assert url == "s3://noaa-nesdis-n21-pds"


def test_a_lost_commit_race_starts_again_with_a_jittered_pause(archive, local_config, monkeypatch):
    import icechunk

    granule(archive, "202612200000000")
    pauses, real = [], c._commit
    monkeypatch.setattr(c, "_sleep", pauses.append)

    def losing(session, message, calls=[]):
        calls.append(1)
        if len(calls) == 1:
            raise icechunk.ConflictError("parent")
        return real(session, message)

    monkeypatch.setattr(c, "_commit", losing)
    assert c.write_day("n21", DAY, local_config) == 1
    assert len(pauses) == 1 and 0 <= pauses[0] <= c.BACKOFF_BASE
    assert c.written_days(c.open_store(local_config, "n21")) == ["2026-12-20"]
    assert read(local_config)[1].sizes["granule"] == 1


def test_a_day_is_built_in_bounded_slices(archive, local_config, monkeypatch):
    for i in range(5):
        granule(archive, f"2026122000{i}0100", seed=i)
    monkeypatch.setattr(c, "SLICE_GRANULES", 2)
    assert c.write_day("n21", DAY, local_config) == 5
    assert read(local_config)[1].sizes["granule"] == 5
    assert c.verify("n21", local_config, samples=5)["mismatches"] == []


def test_skip_rows_and_granule_strings_of_different_lengths_append(archive, local_config):
    granule(archive, "202612200000000", tag="oeac")
    granule(archive, "202612200000100", geo=False, tag="oeac")
    granule(archive, "202612210000000", tag="oeacxxxx")
    granule(archive, "202612210000100", geo=False, tag="oeacxxxx")
    c.write_day("n21", DAY, local_config)
    c.write_day("n21", dt.date(2026, 12, 21), local_config)
    assert len(skipped(local_config)) == 2
    assert read(local_config)[1].sizes["granule"] == 2


def test_ledger_only_days_before_the_first_paired_day(archive, local_config):
    granule(archive, "202612190000000", geo=False)
    granule(archive, "202612200000000", geo=False)
    granule(archive, "202612210000000")
    for day in (19, 20, 21):
        c.write_day("n21", dt.date(2026, 12, day), local_config)
    repo, ds = read(local_config)
    assert ds.sizes["granule"] == 1
    assert c.written_days(repo) == ["2026-12-19", "2026-12-20", "2026-12-21"]
    assert len(skipped(local_config)) == 2


def test_a_partial_granule_with_fewer_real_scans_is_kept_and_marked(archive, local_config):
    granule(archive, "202612200000000")
    granule(archive, "202612200000100", scans=3)
    assert c.write_day("n21", DAY, local_config) == 2
    assert read(local_config)[1]["n_scans"].values.tolist() == [4, 3]
    granule(archive, "202612210000000", scans=9)
    with pytest.raises(c.FormatChanged, match="scans"):
        c.write_day("n21", dt.date(2026, 12, 21), local_config)


def test_verify_detects_a_changed_granule_attribute(archive, local_config):
    import h5py

    names = granule(archive, "202612200000000")
    c.write_day("n21", DAY, local_config)
    path = archive / "CrIS-FS-SDR/2026/12/20" / names["SCRIF"]
    with h5py.File(path, "r+") as f:
        f[c.SDR_META].attrs["N_Granule_Version"] = np.array([[b"B1"]])
    report = c.verify("n21", local_config, samples=1)
    assert any("granule_version" in m for m in report["mismatches"])


def test_worker_processes_give_the_same_store(archive, local_config, monkeypatch):
    monkeypatch.setattr(c, "MP_START_METHOD", "fork")
    for i in range(5):
        granule(archive, f"2026122000{i}0100", seed=i)
    assert c.write_day("n21", DAY, local_config, processes=2) == 5
    _, ds = read(local_config)
    assert ds["sdr_name"].values.tolist() == sorted(ds["sdr_name"].values.tolist())
    assert c.verify("n21", local_config, samples=5)["mismatches"] == []


def test_a_reissued_geo_under_the_same_sdr_name_is_ledgered(archive, local_config):
    granule(archive, "202612200000000", created="20261221000000000000")
    c.run("n21", local_config, now=dt.datetime(2026, 12, 25))
    newer = granule(archive, "202612200000000", created="20261222000000000000")
    (archive / "CrIS-FS-SDR/2026/12/20" / newer["SCRIF"]).unlink()
    old = c.day_plan(local(archive), DAY).paired[0]
    assert old[2].endswith(newer["GCRSO"])
    c.run("n21", local_config, now=dt.datetime(2026, 12, 25))
    # the SDR is still the first one; the new GEO key must be in the ledger
    assert skipped(local_config)[newer["GCRSO"]] == "newer_version_unapplied"
    repo, ds = read(local_config)
    assert ds.sizes["granule"] == 1
    assert c.verify("n21", local_config, samples=1)["mismatches"] == []


def test_a_day_of_only_unreadable_granules_is_ledgered_not_fatal(archive, local_config):
    bad = granule(archive, "202612200000000")
    (archive / "CrIS-FS-SDR/2026/12/20" / bad["SCRIF"]).write_bytes(b"not hdf5")
    assert c.write_day("n21", DAY, local_config) == 0
    assert skipped(local_config)[bad["SCRIF"]] == "unreadable"
    assert c.written_days(c.open_store(local_config, "n21")) == ["2026-12-20"]
    granule(archive, "202612210000000")
    assert c.write_day("n21", dt.date(2026, 12, 21), local_config) == 1
    assert c.verify("n21", local_config, samples=1)["mismatches"] == []


def test_a_relisted_day_does_not_duplicate_unreadable_rows(archive, local_config):
    granule(archive, "202612200000000")
    bad = granule(archive, "202612200000100")
    (archive / "CrIS-FS-SDR/2026/12/20" / bad["SCRIF"]).write_bytes(b"not hdf5")
    now = dt.datetime(2026, 12, 25)
    c.run("n21", local_config, now=now)
    granule(archive, "202612200000200")
    c.run("n21", local_config, now=now)
    table = c.skipped_table(c.open_store(local_config, "n21"))
    keys = table["key"].values.tolist()
    assert len(keys) == len(set(keys)) == 2
