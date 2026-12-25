"""GOES ABI L2 virtual stores, against tiny synthetic granules on the local disk."""

from __future__ import annotations

import datetime as dt
import pathlib

import numpy as np
import pandas as pd
import pytest
import xarray as xr
import zarr

from planetary_datasets.providers.virtualized import goes_l2 as g

DAY = dt.date(2026, 10, 29)


def granule(
    root: pathlib.Path,
    product: str,
    when: dt.datetime,
    *,
    rows: int = 8,
    chunk_rows: int = 2,
    shuffle: bool = True,
    seed: int = 0,
    name: str = "TPW",
    channel: int | None = None,
    x0: float = -0.1,
    bounds_coordinate: bool = False,
    power: bool = False,
) -> pathlib.Path:
    """One file laid out like NOAA's: a scalar t, a chunked zlib grid, small metadata.

    A mesoscale ``product`` (``TPWM1``) goes under the shared ``ABI-L2-TPWM`` prefix.
    """
    code = f"M6C{channel:02d}" if channel else "M6"
    stamp = when.strftime("%Y%j%H%M%S") + "0"
    prefix = product[:-1] if product[-2:] in ("M1", "M2") else product
    folder = (
        root / f"ABI-L2-{prefix}" / f"{when:%Y}" / f"{when.timetuple().tm_yday:03d}" / f"{when:%H}"
    )
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"OR_ABI-L2-{product}-{code}_G19_s{stamp}_e{stamp}_c{stamp}.nc"
    rng = np.random.default_rng(seed)
    ds = xr.Dataset(
        {
            name: (("y", "x"), rng.integers(0, 60000, (rows, 6)).astype("uint16")),
            "time_bounds": (("number_of_time_bounds",), np.array([0.0, 600.0])),
        },
        coords={
            "t": np.datetime64(when, "ns"),
            "y": np.linspace(0.1, -0.1, rows).astype("float32"),
            "x": np.linspace(x0, x0 + 0.2, 6).astype("float32"),
            "x_image": np.float32(x0 + 0.1),
        },
    )
    ds[name].attrs.update(long_name="Total Precipitable Water", units="mm")
    encoding = {
        name: {
            "chunksizes": (chunk_rows, 6),
            "zlib": True,
            "shuffle": shuffle,
            "_FillValue": 65535,
        },
        "t": {"units": "seconds since 2000-01-01 12:00:00"},
    }
    if power:
        # As the fire product's Power: unpacked float32 with a -9 fill.
        values = np.full((rows, 6), -9.0, dtype="float32")
        values[0, 0] = 273.9
        ds["Power"] = (("y", "x"), values)
        ds["Power"].attrs.update(units="MW")
        encoding["Power"] = {
            "chunksizes": (chunk_rows, 6),
            "zlib": True,
            "_FillValue": np.float32(-9.0),
        }
    ds.to_netcdf(path, engine="netcdf4", encoding=encoding)
    if bounds_coordinate:
        import h5py

        # As NOAA's later files: the dimension scale lacks netCDF's ``_Netcdf4Dimid``.
        with h5py.File(path, "a") as h:
            del h["number_of_time_bounds"].attrs["_Netcdf4Dimid"]
    return path


@pytest.fixture
def archive(tmp_path, local_config, monkeypatch):
    """A local stand-in for s3://noaa-goes19, and stores that can reference it."""
    import icechunk
    import obstore

    root = tmp_path / "noaa-goes19"
    root.mkdir()
    url = f"file://{root}"
    monkeypatch.setattr(g, "source", lambda product: (url, obstore.store.LocalStore(str(root))))

    def open_store(prefix, product, config, create=True):
        storage_path = pathlib.Path(config.store_path(prefix))
        if not create and not storage_path.is_dir():
            raise FileNotFoundError(prefix)
        cfg = icechunk.RepositoryConfig.default()
        cfg.set_virtual_chunk_container(
            icechunk.VirtualChunkContainer(f"{url}/", icechunk.local_filesystem_store(str(root)))
        )
        creds = icechunk.containers_credentials(
            {f"{url}/": icechunk.credentials.LocalFileSystemAccess}
        )
        storage = config.icechunk_storage(prefix)
        if not create:
            return icechunk.Repository.open(storage, authorize_virtual_chunk_access=creds)
        return icechunk.Repository.open_or_create(
            storage, cfg, authorize_virtual_chunk_access=creds
        )

    monkeypatch.setattr(g, "open_store", open_store)
    return root


@pytest.fixture(autouse=True)
def unreadable_dir(tmp_path, monkeypatch):
    """Keep the unreadable-file ledgers out of the working directory."""
    path = tmp_path / "unreadable"
    monkeypatch.setattr(g, "UNREADABLE_DIR", path)
    return path


def read(product, config, prefix=None):
    repo = g.open_store(prefix or product.store_prefix, product, config, create=False)
    return xr.open_zarr(repo.readonly_session("main").store, consolidated=False)


def test_products_cover_gridded_full_disk_and_conus_with_cmip_by_channel():
    listing = [
        "ABI-L1b-RadF",
        "ABI-L2-ACMF",
        "ABI-L2-ACMM",
        "ABI-L2-CMIPC",
        "ABI-L2-DMWF",
        "ABI-L2-ACHA2KMF",
        "GLM-L2-LCFA",
    ]
    products = g.products_from_listing(19, listing)
    names = {p.name for p in products}
    assert {
        "goes19_l2_acm_f",
        "goes19_l2_acha2km_f",
        "goes19_l2_cmip_c_c01",
        "goes19_l2_cmip_c_c16",
    } <= names
    assert not any("dmw" in n or "_m" in n.rsplit("_", 1)[-1] for n in names)
    assert len(products) == 2 + 16
    cmip = g.Product(19, "CMIP", "F", 13)
    assert cmip.store_prefix == "bkr/geo/virtualized/goes19_l2/cmip_f_c13.icechunk"
    assert cmip.wants("ABI-L2-CMIPF/2026/302/00/OR_ABI-L2-CMIPF-M6C13_G19_s2026302000020_e.nc")
    assert not cmip.wants("ABI-L2-CMIPF/2026/302/00/OR_ABI-L2-CMIPF-M6C01_G19_s2026302000020_e.nc")


def test_days_go_recent_first_then_oldest_first():
    days = [DAY - dt.timedelta(days=n) for n in range(12)]
    ordered = g.order_days(days, DAY, recent=3)
    assert ordered[:4] == [DAY, DAY - dt.timedelta(1), DAY - dt.timedelta(2), DAY - dt.timedelta(3)]
    assert ordered[4:] == sorted(ordered[4:])


def test_newest_first_orders_every_day_newest_first():
    days = [DAY - dt.timedelta(days=n) for n in range(12)]
    ordered = g.order_days(days, DAY, recent=10**6)
    assert ordered == sorted(days, reverse=True)


def test_a_day_is_referenced_once_and_reads_back_bit_for_bit(archive, local_config):
    start = dt.datetime.combine(DAY, dt.time())
    paths = [
        granule(archive, "TPWF", start + dt.timedelta(minutes=10 * i), seed=i) for i in range(3)
    ]
    product = g.Product(19, "TPW", "F")
    now = dt.datetime.combine(DAY + dt.timedelta(days=2), dt.time())
    assert g.run_product(product, local_config, now=now) == 3
    assert g.run_product(product, local_config, now=now) == 0, "the ledger stops a rewrite"
    ds = read(product, local_config)
    assert ds.sizes["t"] == 3 and ds.attrs[g.LEDGER_ATTR] == [DAY.isoformat()]
    raw = xr.open_zarr(
        g.open_store(product.store_prefix, product, local_config, create=False)
        .readonly_session("main")
        .store,
        consolidated=False,
        mask_and_scale=False,
    )
    for i, path in enumerate(paths):
        with xr.open_dataset(path, mask_and_scale=False) as src:
            np.testing.assert_array_equal(raw["TPW"].isel(t=i).values, src["TPW"].values)
    assert ds["TPW"].attrs["long_name"] == "Total Precipitable Water"
    assert pd.Timestamp(ds["t"].values[0]) == pd.Timestamp(start)


def test_a_changed_layout_starts_a_dated_generation_and_the_old_one_is_found_again(
    archive, local_config
):
    product = g.Product(19, "TPW", "F")
    first = dt.datetime.combine(DAY, dt.time())
    later_day = DAY + dt.timedelta(days=1)
    granule(archive, "TPWF", first)
    granule(archive, "TPWF", dt.datetime.combine(later_day, dt.time()), chunk_rows=4)
    now = dt.datetime.combine(DAY + dt.timedelta(days=5), dt.time())
    assert g.run_product(product, local_config, now=now) == 2
    stores = g.generations(local_config, product.store_prefix)
    assert len(stores) == 2 and stores[1].startswith("bkr/geo/virtualized/goes19_l2/tpw_f_")
    assert [read(product, local_config, p).sizes["t"] for p in stores] == [1, 1]
    chunks = {p: read(product, local_config, p)["TPW"].encoding["chunks"][1] for p in stores}
    assert sorted(chunks.values()) == [2, 4], "one layout per store"
    # Another day in the 2-row layout finds that store again; no third store appears.
    granule(archive, "TPWF", dt.datetime.combine(DAY - dt.timedelta(days=1), dt.time()))
    assert g.run_product(product, local_config, now=now) == 1
    two_row = next(p for p, c in chunks.items() if c == 2)
    assert read(product, local_config, two_row).sizes["t"] == 2
    assert len(g.generations(local_config, product.store_prefix)) == 2


def test_a_file_missing_the_grid_variable_is_left_out(archive, local_config):
    start = dt.datetime.combine(DAY, dt.time())
    granule(archive, "TPWF", start)
    granule(archive, "TPWF", start + dt.timedelta(minutes=10))
    granule(archive, "TPWF", start + dt.timedelta(minutes=20), name="OTHER")
    product = g.Product(19, "TPW", "F")
    now = dt.datetime.combine(DAY + dt.timedelta(days=2), dt.time())
    assert g.run_product(product, local_config, now=now) == 2


def test_a_damaged_file_is_recorded_and_never_opened_again(archive, local_config, monkeypatch):
    import virtualizarr

    start = dt.datetime.combine(DAY, dt.time())
    granule(archive, "TPWF", start)
    bad = granule(archive, "TPWF", start + dt.timedelta(minutes=10))
    bad.write_bytes(b"not an HDF5 file" * 64)
    granule(archive, "TPWF", start + dt.timedelta(minutes=20), seed=2)
    product = g.Product(19, "TPW", "F")
    now = dt.datetime.combine(DAY + dt.timedelta(days=2), dt.time())
    assert g.run_product(product, local_config, now=now) == 2
    assert {u.rsplit("/", 1)[-1] for u in g.known_unreadable(product)} == {bad.name}

    opened = []
    real_open, real_mf = virtualizarr.open_virtual_dataset, virtualizarr.open_virtual_mfdataset
    monkeypatch.setattr(
        virtualizarr,
        "open_virtual_dataset",
        lambda url, **kw: opened.append(url) or real_open(url, **kw),
    )
    monkeypatch.setattr(
        virtualizarr,
        "open_virtual_mfdataset",
        lambda urls, **kw: opened.extend(urls) or real_mf(urls, **kw),
    )
    keys = [str(p.relative_to(archive)) for p in sorted(archive.rglob("*.nc"))]
    datasets, dropped = g.open_day(keys, product)
    assert sum(ds.sizes["t"] for ds in datasets) == 2 and dropped == 1
    assert opened and not any(u.endswith(bad.name) for u in opened)


def test_a_file_that_failed_once_but_is_intact_is_kept_and_not_recorded(
    archive, local_config, monkeypatch
):
    import virtualizarr

    start = dt.datetime.combine(DAY, dt.time())
    paths = [
        granule(archive, "TPWF", start + dt.timedelta(minutes=10 * i), seed=i) for i in range(3)
    ]
    flaky = paths[1].name
    real_open, real_mf = virtualizarr.open_virtual_dataset, virtualizarr.open_virtual_mfdataset
    failed = []

    def open_once_failing(url, **kw):
        if url.endswith(flaky) and not failed:
            failed.append(url)
            raise OSError("connection reset")
        return real_open(url, **kw)

    calls = []

    def mf_first_call_fails(urls, **kw):
        calls.append(urls)
        if len(calls) == 1:
            raise ValueError("force the per-file path")
        return real_mf(urls, **kw)

    monkeypatch.setattr(virtualizarr, "open_virtual_dataset", open_once_failing)
    monkeypatch.setattr(virtualizarr, "open_virtual_mfdataset", mf_first_call_fails)
    product = g.Product(19, "TPW", "F")
    now = dt.datetime.combine(DAY + dt.timedelta(days=2), dt.time())
    assert g.run_product(product, local_config, now=now) == 3
    assert failed and g.known_unreadable(product) == set()


def test_files_that_cannot_be_fetched_are_not_recorded(archive, local_config, monkeypatch):
    """Without the bytes, damage is not established: nothing is recorded."""
    from planetary_datasets.common import download

    start = dt.datetime.combine(DAY, dt.time())
    for i in range(2):
        granule(archive, "TPWF", start + dt.timedelta(minutes=10 * i)).write_bytes(b"x" * 512)
    monkeypatch.setattr(download, "download_one", lambda *a, **kw: None)
    product = g.Product(19, "TPW", "F")
    now = dt.datetime.combine(DAY + dt.timedelta(days=2), dt.time())
    assert g.run_product(product, local_config, now=now) == 0
    assert g.known_unreadable(product) == set()


def test_a_damaged_file_is_recorded_as_soon_as_its_probe_fails(archive, local_config, monkeypatch):
    """The ledger entry is on disk before any other file of the day is opened."""
    import virtualizarr

    start = dt.datetime.combine(DAY, dt.time())
    bad = granule(archive, "TPWF", start)
    bad.write_bytes(b"not an HDF5 file" * 64)
    granule(archive, "TPWF", start + dt.timedelta(minutes=10))
    product = g.Product(19, "TPW", "F")
    real_open = virtualizarr.open_virtual_dataset
    recorded_before = []

    def spy(url, **kw):
        if not url.endswith(bad.name):
            recorded_before.append(bool(g.known_unreadable(product)))
        return real_open(url, **kw)

    monkeypatch.setattr(virtualizarr, "open_virtual_dataset", spy)
    now = dt.datetime.combine(DAY + dt.timedelta(days=2), dt.time())
    assert g.run_product(product, local_config, now=now) == 1
    assert recorded_before and all(recorded_before)


def test_checking_each_file_screens_its_bytes_before_the_parser_opens_it(
    archive, local_config, monkeypatch
):
    """A damaged file can crash the parser outright, so it is screened first."""
    import virtualizarr

    start = dt.datetime.combine(DAY, dt.time())
    granule(archive, "TPWF", start)
    bad = granule(archive, "TPWF", start + dt.timedelta(minutes=10))
    bad.write_bytes(b"not an HDF5 file" * 64)
    granule(archive, "TPWF", start + dt.timedelta(minutes=20), seed=2)
    real_open = virtualizarr.open_virtual_dataset
    real_mf = virtualizarr.open_virtual_mfdataset
    calls = []

    def mf_first_call_fails(urls, **kw):
        calls.append(urls)
        if len(calls) == 1:
            raise ValueError("force the per-file path")
        return real_mf(urls, **kw)

    def open_refusing_the_damaged_file(url, **kw):
        assert not url.endswith(bad.name), "the parser opened a damaged file"
        return real_open(url, **kw)

    monkeypatch.setattr(virtualizarr, "open_virtual_mfdataset", mf_first_call_fails)
    monkeypatch.setattr(virtualizarr, "open_virtual_dataset", open_refusing_the_damaged_file)
    keys = [str(p.relative_to(archive)) for p in sorted(archive.rglob("*.nc"))]
    datasets, dropped = g.open_day(keys, g.Product(19, "TPW", "F"))
    assert sum(ds.sizes["t"] for ds in datasets) == 2 and dropped == 1
    assert {u.rsplit("/", 1)[-1] for u in g.known_unreadable(g.Product(19, "TPW", "F"))} == {
        bad.name
    }


def test_the_day_being_combined_is_marked_until_the_combine_returns(
    archive, local_config, monkeypatch
):
    """A crash inside the combine leaves the marker behind; a clean day leaves none."""
    import virtualizarr

    start = dt.datetime.combine(DAY, dt.time())
    for i in range(2):
        granule(archive, "TPWF", start + dt.timedelta(minutes=10 * i), seed=i)
    product = g.Product(19, "TPW", "F")
    keys = day_keys(archive, DAY)
    marker = g._combining_marker(product, keys[0])
    real_mf = virtualizarr.open_virtual_mfdataset
    seen = []

    def spy(urls, **kw):
        seen.append(marker.is_file())
        return real_mf(urls, **kw)

    monkeypatch.setattr(virtualizarr, "open_virtual_mfdataset", spy)
    datasets, _ = g.open_day(keys, product)
    assert sum(ds.sizes["t"] for ds in datasets) == 2
    assert seen == [True]
    assert not marker.exists()


def day_keys(archive: pathlib.Path, day: dt.date) -> list[str]:
    """The archive's keys for one day, as ``day_files`` lists them."""
    folder = f"/{day:%Y}/{day.timetuple().tm_yday:03d}/"
    keys = (str(p.relative_to(archive)) for p in sorted(archive.rglob("*.nc")))
    return [k for k in keys if folder in f"/{k}"]


def crashed_on(product, keys):
    """Leave the day's marker as a process that died combining it would."""
    marker = g._combining_marker(product, keys[0])
    marker.parent.mkdir(parents=True, exist_ok=True)
    marker.touch()
    return marker


def refuse_to_parse(monkeypatch, *names) -> list[str]:
    """Record the parser opening a file named in ``names``, for the test to assert on.

    Recorded rather than raised: ``open_day`` catches a parser's errors, so an assertion
    raised here could pass unnoticed.
    """
    import virtualizarr

    real_open, real_mf = virtualizarr.open_virtual_dataset, virtualizarr.open_virtual_mfdataset
    opened: list[str] = []

    def open_refusing(url, **kw):
        if url.endswith(names):
            opened.append(url)
            raise OSError("the parser opened a damaged file")
        return real_open(url, **kw)

    def mf_refusing(urls, **kw):
        opened.extend(u for u in urls if u.endswith(names))
        return real_mf(urls, **kw)

    monkeypatch.setattr(virtualizarr, "open_virtual_dataset", open_refusing)
    monkeypatch.setattr(virtualizarr, "open_virtual_mfdataset", mf_refusing)
    return opened


def test_a_day_that_crashed_the_process_is_checked_file_by_file(archive, local_config, monkeypatch):
    """After a crash mid-combine, the day's files are screened before the parser opens any."""
    start = dt.datetime.combine(DAY, dt.time())
    granule(archive, "TPWF", start)
    bad = granule(archive, "TPWF", start + dt.timedelta(minutes=10))
    bad.write_bytes(b"not an HDF5 file" * 64)
    granule(archive, "TPWF", start + dt.timedelta(minutes=20), seed=2)
    product = g.Product(19, "TPW", "F")
    keys = day_keys(archive, DAY)
    marker = crashed_on(product, keys)
    opened = refuse_to_parse(monkeypatch, bad.name)
    datasets, dropped = g.open_day(keys, product)
    assert opened == []
    assert sum(ds.sizes["t"] for ds in datasets) == 2 and dropped == 1
    assert {u.rsplit("/", 1)[-1] for u in g.known_unreadable(product)} == {bad.name}
    assert not marker.exists()


def test_a_crashed_day_is_known_after_its_first_file_enters_the_ledger(
    archive, local_config, monkeypatch
):
    """The marker names the day, not a file that the ledger may later leave out."""
    start = dt.datetime.combine(DAY, dt.time())
    first = granule(archive, "TPWF", start)
    bad = granule(archive, "TPWF", start + dt.timedelta(minutes=10))
    bad.write_bytes(b"not an HDF5 file" * 64)
    granule(archive, "TPWF", start + dt.timedelta(minutes=20), seed=2)
    product = g.Product(19, "TPW", "F")
    keys = day_keys(archive, DAY)
    marker = crashed_on(product, keys)
    g._record_unreadable(product, f"file://{archive}/{keys[0]}", "recorded before the crash")
    opened = refuse_to_parse(monkeypatch, bad.name, first.name)
    datasets, dropped = g.open_day(keys, product)
    assert opened == []
    assert sum(ds.sizes["t"] for ds in datasets) == 1 and dropped == 2
    assert not marker.exists()


def test_a_day_whose_screened_pass_fails_stays_marked(archive, local_config, monkeypatch):
    """A combine that raises falls back to screening; if that fails, the day stays marked."""
    import virtualizarr

    start = dt.datetime.combine(DAY, dt.time())
    for i in range(2):
        granule(archive, "TPWF", start + dt.timedelta(minutes=10 * i), seed=i)
    product = g.Product(19, "TPW", "F")
    keys = day_keys(archive, DAY)

    def mf_fails(urls, **kw):
        raise ValueError("does not combine")

    def cannot_check(url):
        raise RuntimeError("could not download")

    monkeypatch.setattr(virtualizarr, "open_virtual_mfdataset", mf_fails)
    monkeypatch.setattr(g, "_damage", cannot_check)
    with pytest.raises(RuntimeError, match="could not check"):
        g.open_day(keys, product)
    assert g._combining_marker(product, keys[0]).exists()


def test_combining_another_day_keeps_a_crashed_days_marker(archive, local_config, monkeypatch):
    """Each day has its own marker: another day's unchecked combine leaves it alone."""
    product = g.Product(19, "TPW", "F")
    other = DAY - dt.timedelta(days=1)
    for day in (DAY, other):
        start = dt.datetime.combine(day, dt.time())
        granule(archive, "TPWF", start)
        granule(archive, "TPWF", start + dt.timedelta(minutes=10), seed=1)
    marker = crashed_on(product, day_keys(archive, DAY))
    datasets, _ = g.open_day(day_keys(archive, other), product)
    assert sum(ds.sizes["t"] for ds in datasets) == 2
    assert marker.exists()


def test_a_crashed_day_with_every_file_damaged_has_nothing_to_write(
    archive, local_config, monkeypatch
):
    """Screening leaves nothing readable: an empty day, and the marker is cleared."""
    start = dt.datetime.combine(DAY, dt.time())
    for i in range(2):
        granule(archive, "TPWF", start + dt.timedelta(minutes=10 * i)).write_bytes(b"x" * 512)
    product = g.Product(19, "TPW", "F")
    keys = day_keys(archive, DAY)
    marker = crashed_on(product, keys)
    assert g.open_day(keys, product) == ([], 2)
    assert not marker.exists()


@pytest.mark.parametrize("problem", ["missing", "dimensioned"])
def test_a_file_without_a_scalar_time_is_left_out_not_the_whole_day(archive, local_config, problem):
    start = dt.datetime.combine(DAY, dt.time())
    granule(archive, "TPWF", start)
    odd = granule(archive, "TPWF", start + dt.timedelta(minutes=10), seed=1)
    with xr.open_dataset(odd) as ds:
        stripped = ds.drop_vars("t").load()
    if problem == "dimensioned":
        when = np.datetime64(start + dt.timedelta(minutes=10), "ns")
        stripped = stripped.assign_coords(t=("n", [when, when]))
    stripped.to_netcdf(odd, engine="netcdf4")
    granule(archive, "TPWF", start + dt.timedelta(minutes=20), seed=2)
    product = g.Product(19, "TPW", "F")
    now = dt.datetime.combine(DAY + dt.timedelta(days=2), dt.time())
    assert g.run_product(product, local_config, now=now) == 2
    assert g.known_unreadable(product) == set(), "an intact file is not ledgered"


def test_cloud_optical_depth_and_particle_size_get_their_own_stores():
    listing = ["ABI-L2-CODF", "ABI-L2-CODC", "ABI-L2-CPSF", "ABI-L2-CPSC", "ABI-L2-CPSM"]
    products = g.products_from_listing(18, listing)
    assert {p.store_prefix for p in products} == {
        f"bkr/geo/virtualized/goes18_l2/{code}_{sector}.icechunk"
        for code in ("cod", "cps")
        for sector in ("f", "c")
    }
    cps = g.Product(18, "CPS", "C")
    assert cps.source_prefix == "ABI-L2-CPSC" and cps.files_per_day == 288
    assert cps.wants("ABI-L2-CPSC/2026/300/12/OR_ABI-L2-CPSC-M6_G18_s20263001201172_e.nc")


def test_mesoscale_sectors_are_split_by_sector_and_year():
    listing = ["ABI-L2-ACMF", "ABI-L2-ACMM", "ABI-L2-CMIPM", "ABI-L2-DMWM"]
    products = g.products_from_listing(19, listing, sectors=g.MESO_SECTORS)
    assert {p.sector for p in products} == {"M1", "M2"}
    assert len(products) == 2 + 2 * 16, "ACM and CMIP by channel, both sectors; no winds"
    acm = g.Product(19, "ACM", "M1", year=2026)
    assert acm.store_prefix == "bkr/geo/virtualized/goes19_l2_meso/acm_m1_2026.icechunk"
    assert acm.source_prefix == "ABI-L2-ACMM" and acm.files_per_day == 1440
    assert acm.wants("ABI-L2-ACMM/2026/300/12/OR_ABI-L2-ACMM1-M6_G19_s20263001200278_e.nc")
    assert not acm.wants("ABI-L2-ACMM/2026/300/12/OR_ABI-L2-ACMM2-M6_G19_s20263001200278_e.nc")
    cmip = g.Product(19, "CMIP", "M2", 13, year=2026)
    assert cmip.wants("ABI-L2-CMIPM/2026/300/12/OR_ABI-L2-CMIPM2-M6C13_G19_s2026300120_e.nc")
    assert not cmip.wants("ABI-L2-CMIPM/2026/300/12/OR_ABI-L2-CMIPM1-M6C13_G19_s2026300120_e.nc")


def test_a_moving_mesoscale_box_stays_in_one_store_with_its_own_positions(archive, local_config):
    """The box moves between days; each time keeps the x/y it was scanned at."""
    product = g.Product(19, "TPW", "M1", year=DAY.year)
    first = dt.datetime.combine(DAY, dt.time())
    second = dt.datetime.combine(DAY + dt.timedelta(days=1), dt.time())
    paths = [
        granule(archive, "TPWM1", first, seed=1, x0=-0.1),
        granule(archive, "TPWM1", first + dt.timedelta(minutes=1), seed=2, x0=-0.1),
        granule(archive, "TPWM1", second, seed=3, x0=0.05),
    ]
    granule(archive, "TPWM2", first, seed=4, x0=0.3)
    now = dt.datetime.combine(DAY + dt.timedelta(days=5), dt.time())
    assert g.run_product(product, local_config, now=now) == 3
    assert g.generations(local_config, product.store_prefix) == [product.store_prefix]
    stored = read(product, local_config)
    assert stored.sizes["t"] == 3 and "x" not in stored.indexes
    assert stored["x_scan_angle"].dims == ("t", "x")
    ds = stored.sortby("t")  # written recent-first
    for i, path in enumerate(paths):
        with xr.open_dataset(path) as src:
            np.testing.assert_array_equal(ds["x_scan_angle"].isel(t=i).values, src["x"].values)
            np.testing.assert_array_equal(ds["TPW"].isel(t=i).values, src["TPW"].values)
    np.testing.assert_allclose(ds["x_image"].values, [0.0, 0.0, 0.15], atol=1e-6)


def test_a_day_whose_chunking_changes_midway_writes_every_file(archive, local_config):
    """GOES-18 changed chunk shapes mid-day while commissioning; no file may be lost."""
    product = g.Product(19, "TPW", "F")
    start = dt.datetime.combine(DAY, dt.time())
    granule(archive, "TPWF", start)
    granule(archive, "TPWF", start + dt.timedelta(minutes=10))
    granule(archive, "TPWF", start + dt.timedelta(minutes=20), chunk_rows=4)
    now = dt.datetime.combine(DAY + dt.timedelta(days=2), dt.time())
    assert g.run_product(product, local_config, now=now) == 3
    stores = g.generations(local_config, product.store_prefix)
    assert sorted(read(product, local_config, p).sizes["t"] for p in stores) == [1, 2]
    assert g.run_product(product, local_config, now=now) == 0, "the day is recorded done"


def test_a_day_mixing_compression_filters_writes_every_file(archive, local_config):
    """GOES-16 files of one day mix shuffle on and off; references cannot concatenate them."""
    product = g.Product(19, "TPW", "F")
    start = dt.datetime.combine(DAY, dt.time())
    granule(archive, "TPWF", start)
    granule(archive, "TPWF", start + dt.timedelta(minutes=10), shuffle=False)
    now = dt.datetime.combine(DAY + dt.timedelta(days=2), dt.time())
    assert g.run_product(product, local_config, now=now) == 2
    stores = g.generations(local_config, product.store_prefix)
    assert sorted(read(product, local_config, p).sizes["t"] for p in stores) == [1, 1]


def test_a_day_whose_grid_shifts_midway_writes_every_file(archive, local_config):
    """GOES-16 CONUS moved in x part way through 2023-06-01; the two grids cannot align."""
    product = g.Product(19, "TPW", "F")
    start = dt.datetime.combine(DAY, dt.time())
    granule(archive, "TPWF", start)
    granule(archive, "TPWF", start + dt.timedelta(minutes=10))
    granule(archive, "TPWF", start + dt.timedelta(minutes=20), x0=-0.05)
    now = dt.datetime.combine(DAY + dt.timedelta(days=2), dt.time())
    assert g.run_product(product, local_config, now=now) == 3
    stores = g.generations(local_config, product.store_prefix)
    assert sorted(read(product, local_config, p).sizes["t"] for p in stores) == [1, 2]
    xs = sorted(float(read(product, local_config, p)["x"][0]) for p in stores)
    assert xs == pytest.approx([-0.1, -0.05])


def test_a_grid_shift_is_never_reindexed_to_the_union_grid(archive, local_config, monkeypatch):
    """Regression: goes17_l2 OOM-killed at ~70 GB on 2026-12-01/02.

    An outer join reindexed a day's chunk-aligned grids to their union, and VirtualiZarr
    built the missing-element mask for that at full element size.
    """
    from virtualizarr.manifests import array_api

    masks = []
    real = array_api._missing_element_mask

    def recording(marr):
        masks.append(marr.shape)
        return real(marr)

    monkeypatch.setattr(array_api, "_missing_element_mask", recording)
    product = g.Product(19, "TPW", "F")
    start = dt.datetime.combine(DAY, dt.time())
    granule(archive, "TPWF", start)
    granule(archive, "TPWF", start + dt.timedelta(minutes=10))
    # Shifted by exactly one chunk of x, so the grids line up with chunk boundaries and
    # VirtualiZarr would reindex to the 12-wide union rather than refuse.
    granule(archive, "TPWF", start + dt.timedelta(minutes=20), x0=0.14)
    now = dt.datetime.combine(DAY + dt.timedelta(days=2), dt.time())
    assert g.run_product(product, local_config, now=now) == 3
    assert masks == []
    stores = g.generations(local_config, product.store_prefix)
    assert sorted(read(product, local_config, p).sizes["t"] for p in stores) == [1, 2]
    assert {read(product, local_config, p).sizes["x"] for p in stores} == {6}


def test_a_day_whose_small_variables_change_midway_writes_every_file(archive, local_config):
    """GOES-16 ACHA M1 from 2023-12-04 18:51 reads ``number_of_time_bounds`` as a variable."""
    product = g.Product(19, "TPW", "M1", year=DAY.year)
    start = dt.datetime.combine(DAY, dt.time())
    granule(archive, "TPWM1", start)
    granule(archive, "TPWM1", start + dt.timedelta(minutes=10))
    granule(archive, "TPWM1", start + dt.timedelta(minutes=20), bounds_coordinate=True)
    now = dt.datetime.combine(DAY + dt.timedelta(days=2), dt.time())
    assert g.run_product(product, local_config, now=now) == 3
    stores = g.generations(local_config, product.store_prefix)
    sizes = []
    for prefix in stores:
        repo = g.open_store(prefix, product, local_config, create=False)
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
        sizes.append(group["TPW"].shape[0])
    assert sorted(sizes) == [1, 2]


def test_a_day_whose_second_group_fails_is_retried_without_repeating_the_first(
    archive, local_config, monkeypatch
):
    """The day enters the ledger with its last group; a retry skips the groups already in."""
    product = g.Product(19, "TPW", "F")
    start = dt.datetime.combine(DAY, dt.time())
    granule(archive, "TPWF", start)
    granule(archive, "TPWF", start + dt.timedelta(minutes=10))
    granule(archive, "TPWF", start + dt.timedelta(minutes=20), chunk_rows=4)
    now = dt.datetime.combine(DAY + dt.timedelta(days=2), dt.time())
    original = g._write_layout
    failures = [1]

    def flaky(*args, final=True, **kwargs):
        if final and failures:
            failures.pop()
            raise ConnectionError("commit failed")
        return original(*args, final=final, **kwargs)

    monkeypatch.setattr(g, "_write_layout", flaky)
    # The first group commits; the failure of the last fails the day, counted as none.
    assert g.run_product(product, local_config, now=now) == 0
    assert DAY.isoformat() not in g.written_days(product, local_config)
    assert g.run_product(product, local_config, now=now) == 1, "only the group that failed"
    assert DAY.isoformat() in g.written_days(product, local_config)
    stores = g.generations(local_config, product.store_prefix)
    assert sorted(read(product, local_config, p).sizes["t"] for p in stores) == [1, 2]
    assert g.run_product(product, local_config, now=now) == 0, "the day is recorded done"


def test_a_virtual_float_keeps_its_fill_value_and_opens_masked(archive, local_config):
    """The fire product's Power is float32 with a -9 fill; it must open and mask."""
    start = dt.datetime.combine(DAY, dt.time())
    granule(archive, "FDCF", start, power=True)
    product = g.Product(19, "FDC", "F")
    now = dt.datetime.combine(DAY + dt.timedelta(days=2), dt.time())
    assert g.run_product(product, local_config, now=now) == 1
    power = read(product, local_config)["Power"].isel(t=0).values
    assert power[0, 0] == np.float32(273.9)
    assert np.isnan(power).sum() == power.size - 1


def test_skipped_products_are_left_to_their_own_lane(monkeypatch):
    listing = ["ABI-L2-ACMF", "ABI-L2-FDCC", "ABI-L2-FDCF", "ABI-L2-TPWF"]
    monkeypatch.setattr(g, "source", lambda product: ("s3://x", None))
    monkeypatch.setattr(g, "_children", lambda store, prefix: listing)
    kept = {p.code for p in g.list_products(19, ("F", "C"), None, ["FDC"])}
    assert kept == {"ACM", "TPW"}
    only = g.list_products(19, ("F", "C"), ["FDC"])
    assert {(p.code, p.sector) for p in only} == {("FDC", "F"), ("FDC", "C")}


def test_follow_releases_freed_memory_before_sleeping(monkeypatch):
    """A following lane hands the pass's freed heap back before its hour's sleep."""
    calls = []
    monkeypatch.setattr(g, "get_config", lambda: None)
    monkeypatch.setattr(g, "list_products", lambda *a: [])
    monkeypatch.setattr(g, "release_freed_memory", lambda what: calls.append(what))

    def sleep(seconds):
        calls.append("sleep")
        raise StopIteration

    monkeypatch.setattr(g.time, "sleep", sleep)
    with pytest.raises(StopIteration):
        g.main(["--satellite", "19", "--follow"])
    assert calls == ["goes19 L2", "sleep"]
