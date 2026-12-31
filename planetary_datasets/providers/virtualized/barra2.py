"""BoM BARRA2 regional reanalysis as virtual Icechunk stores.

Source: ``s3://bom-opendata-climate/BARRA2`` (ap-southeast-2, anonymous), the Bureau of
Meteorology Atmospheric high-resolution Regional Reanalysis for Australia, version 2 (4D-Var
with ACCESS/UM and JULES), 1979 to the present. BARRA-C2 is the 4.4 km convection-permitting
reanalysis on the ``AUST-04`` domain (1018 x 1298), nested in BARRA-R2 (``AUST-11``, 12 km)
and ERA5. Files are chunked NetCDF-4, one per variable and month (``<var>_<domain>_ERA5_
historical_hres_BOM_<model>_v1_<freq>_<YYYYMM>-<YYYYMM>.nc``) under
``output/reanalysis/<domain>/BOM/ERA5/historical/hres/<model>/v1/<freq>/<var>/<version>/``.

Store: VirtualiZarr references to the files by byte range (no data copied), one store per
product and frequency, e.g. ``bkr/ifs/virtualized/barra2_c2_1hr.icechunk``, with one group per
variable, each ``(time, lat, lon)`` and appended oldest month first. A month later than the
group's last time is appended; months already stored are skipped, so ``time`` is unique and
increasing, and a month older than the group's newest goes to ``late/<variable>``. Packed
variables differ in ``add_offset`` from month to month, so a group keeps the integers and
``scale_factor`` and ``add_offset`` as arrays along ``time``; :func:`decode` unpacks them.
Group and store attributes carry the domain, model, frequency, the source version directory,
the CC BY 4.0 licence and the citation. The newest ``v<date>`` directory of a variable is used;
a store is not mixed across versions (a different version of an already stored variable is
refused). One writer per store (root attribute claim), held for the run; the run ends with a
readback of the first, middle and last month against the source files.

Licence: CC BY 4.0 (README.txt and license.txt in the bucket's BARRA2 folder). Cite both
Bureau of Meteorology (2023), doi:10.25914/1X6G-2V48, and Su et al. (2025), doi:10.1071/ES25032.
The data are a research product that has not been fully evaluated (README, "Conditions of use").

    python -m planetary_datasets.providers.virtualized.barra2 --product c2 --freq 1hr \
        --variables tas pr --start 2025-01 --end 2025-12
"""

from __future__ import annotations

import argparse
import re
import sys
import warnings
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import timedelta
from typing import Callable, Sequence

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.providers.virtualized.aiwp_mlwp import _stored_group as stored_group
from planetary_datasets.providers.virtualized.aiwp_mlwp import with_retries

BUCKET = "bom-opendata-climate"
REGION = "ap-southeast-2"
ROOT = "BARRA2/output/reanalysis"
STORE_BASE = "bkr/ifs/virtualized"
#: Product key -> (domain, model).
PRODUCTS = {"c2": ("AUST-04", "BARRA-C2")}
FREQUENCIES = ("20min", "1hr", "3hr", "day", "mon")
LICENSE = "CC BY 4.0, https://creativecommons.org/licenses/by/4.0/ (BARRA2/license.txt)"
CITATION = (
    "Bureau of Meteorology (2023): Bureau of Meteorology Atmospheric high-resolution Regional "
    "Reanalysis for Australia - Version 2 (BARRA2), NCI Australia, doi:10.25914/1X6G-2V48; "
    "Su, C.-H. et al. (2025): The Australian regional atmospheric reanalysis system, version 2 "
    "- BARRA2. Journal of Southern Hemisphere Earth Systems Science, 75, ES25032, "
    "doi:10.1071/ES25032"
)
LOADABLE = ["time", "lat", "lon", "height", "crs"]
LATE = "late"
_NAME = re.compile(r"_(?P<start>\d{6})-(?P<end>\d{6})\.nc$")


class VersionChanged(RuntimeError):
    """Raised when a stored variable's source version differs from the newest in the bucket."""


@dataclass(frozen=True)
class Month:
    """One source file: variable, month (first day) and S3 URL."""

    variable: str
    month: pd.Timestamp
    url: str
    version: str


def store_prefix(product: str, freq: str) -> str:
    """Store prefix of a product and frequency, e.g. ``bkr/ifs/virtualized/barra2_c2_1hr.icechunk``."""
    return f"{STORE_BASE}/barra2_{product}_{freq}.icechunk"


def source_dir(product: str, freq: str) -> str:
    """Bucket key prefix of a product's frequency folder."""
    domain, model = PRODUCTS[product]
    return f"{ROOT}/{domain}/BOM/ERA5/historical/hres/{model}/v1/{freq}"


def _filesystem():
    import s3fs

    return s3fs.S3FileSystem(
        anon=True,
        client_kwargs={"region_name": REGION},
        config_kwargs={
            "connect_timeout": 30,
            "read_timeout": 600,
            "retries": {"max_attempts": 8, "mode": "adaptive"},
        },
    )


def _s3_store(bucket: str = BUCKET):
    """Anonymous S3 store with request timeouts and retries."""
    from obstore.store import S3Store

    return S3Store(
        bucket,
        region=REGION,
        skip_signature=True,
        client_options={"timeout": timedelta(minutes=10)},
        retry_config={
            "max_retries": 8,
            "backoff": {
                "init_backoff": timedelta(seconds=1),
                "max_backoff": timedelta(seconds=60),
                "base": 2,
            },
            "retry_timeout": timedelta(minutes=20),
        },
    )


def make_registry(store=None, bucket: str = BUCKET):
    """Object-store registry for the anonymous bucket (or ``store``, in tests)."""
    from obspec_utils.registry import ObjectStoreRegistry

    return ObjectStoreRegistry({f"s3://{bucket}/": store or _s3_store(bucket)})


def list_variables(product: str, freq: str, fs=None) -> list[str]:
    """Variable folders of a product's frequency."""
    fs = fs or _filesystem()
    base = f"{BUCKET}/{source_dir(product, freq)}"
    keys = with_retries(lambda: fs.ls(base, detail=False), f"listing {base}")
    return sorted(k.rstrip("/").rsplit("/", 1)[-1] for k in keys)


def list_months(
    product: str,
    freq: str,
    variable: str,
    start: pd.Timestamp,
    end: pd.Timestamp,
    fs=None,
    problems: list[str] | None = None,
) -> list[Month]:
    """Monthly files of ``variable`` in ``[start, end]`` from its newest version folder.

    Only files of exactly one month (``YYYYMM-YYYYMM`` with equal ends) are returned. A file
    that is not one, and a month missing between the first and last one found, are appended
    to ``problems`` (and logged) so that a gap is visible and a run can exit non-zero.
    """
    problems = [] if problems is None else problems
    fs = fs or _filesystem()
    base = f"{BUCKET}/{source_dir(product, freq)}/{variable}"
    versions = with_retries(lambda: fs.ls(base, detail=False), f"listing {base}")
    versions = sorted(v.rstrip("/").rsplit("/", 1)[-1] for v in versions)
    versions = [v for v in versions if re.fullmatch(r"v\d{8}", v)]
    if not versions:
        return []
    version = versions[-1]
    keys = with_retries(lambda: fs.ls(f"{base}/{version}", detail=False), f"listing {base}")
    out = []
    for key in keys:
        found = _NAME.search(key)
        if not found or found["start"] != found["end"]:
            problems.append(f"{variable}: unexpected file name {key.rsplit('/', 1)[-1]}")
            continue
        month = pd.Timestamp(f"{found['start'][:4]}-{found['start'][4:]}-01")
        if start <= month <= end:
            out.append(Month(variable, month, f"s3://{key}", version))
    out.sort(key=lambda m: m.month)
    if out:
        expected = pd.date_range(out[0].month, out[-1].month, freq="MS")
        gone = sorted(set(expected) - {m.month for m in out})
        if gone:
            problems.append(f"{variable}: missing months {[f'{m:%Y-%m}' for m in gone]}")
    for line in problems:
        logger.warning(line)
    return out


def open_one(month: Month, registry) -> xr.Dataset:
    """Virtual dataset of one file; coordinates are loaded, the data stay references."""
    from virtualizarr import open_virtual_dataset
    from virtualizarr.parsers import HDFParser

    ds = open_virtual_dataset(
        month.url, registry=registry, parser=HDFParser(), loadable_variables=LOADABLE
    )
    attrs = ds[month.variable].attrs
    # Packing differs from file to file (each month has its own add_offset), so it cannot be
    # one attribute of the stacked variable: keep it per time step, always, so that months
    # with and without packing stack.
    factors = {
        key: np.full(ds.sizes["time"], float(np.atleast_1d(attrs.pop(key, default))[0]), "f8")
        for key, default in (("scale_factor", 1.0), ("add_offset", 0.0))
    }
    return ds.assign({key: ("time", values) for key, values in factors.items()})


def decode(ds: xr.Dataset, variable: str) -> xr.DataArray:
    """The unpacked ``variable`` of a group: ``raw * scale_factor + add_offset`` in float64.

    A group's variable keeps the files' integers, and ``scale_factor`` and ``add_offset`` as
    arrays along ``time`` (they change from month to month; 1 and 0 for an unpacked
    variable). Values equal to ``_FillValue`` or ``missing_value`` become NaN.
    """
    raw = ds[variable]
    out = raw.astype("f8") * ds["scale_factor"].astype("f8") + ds["add_offset"].astype("f8")
    for key in ("_FillValue", "missing_value"):
        fill = raw.attrs.get(key, raw.encoding.get(key))
        if fill is not None:
            out = out.where(raw != np.atleast_1d(fill)[0])
    out.attrs = {k: v for k, v in raw.attrs.items() if k not in {"_FillValue", "missing_value"}}
    return out


def _group_attrs(product: str, freq: str, variable: str, version: str) -> dict:
    domain, model = PRODUCTS[product]
    return {
        "title": f"BARRA2 {model} reanalysis {variable}, {freq}",
        "domain": domain,
        "model": model,
        "frequency": freq,
        "source": f"s3://{BUCKET}/{source_dir(product, freq)}/{variable}/{version}/",
        "source_version": version,
        "license": LICENSE,
        "attribution": CITATION,
        "virtual_source": f"chunks reference s3://{BUCKET}/ by byte range; no data copied",
    }


def build_virtual_dataset(
    months: Sequence[Month],
    registry,
    product: str,
    freq: str,
    workers: int = 4,
    pause: float | None = None,
) -> xr.Dataset:
    """The files of one variable stacked on ``time``.

    Raises:
        Exception: the last failure of a file that would not open after the retries.
    """

    def attempt(month: Month):
        def once():
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                return open_one(month, registry)

        return with_retries(once, f"opening {month.url}", pause)

    with ThreadPoolExecutor(workers) as pool:
        parts = list(pool.map(attempt, months))
    ds = xr.concat(
        parts,
        dim="time",
        coords="minimal",
        data_vars="minimal",
        compat="override",
        combine_attrs="drop_conflicts",
    ).sortby("time")
    from planetary_datasets.providers.virtualized.patmosx_cdr import _safe_attrs

    for node in (ds, *ds.variables.values()):
        safe = _safe_attrs(node.attrs)
        node.attrs.clear()
        node.attrs.update(safe)
    keep = {k: v for k, v in ds.attrs.items() if k in {"Conventions", "references", "activity_id"}}
    ds.attrs = {**keep, **_group_attrs(product, freq, months[0].variable, months[0].version)}
    return ds


def _stamp_root(session, product: str, freq: str) -> None:
    """Record the domain, licence and citation on the store's root group."""
    import zarr

    domain, model = PRODUCTS[product]
    root = zarr.open_group(session.store, mode="a")
    root.attrs.update(
        {
            "domain": domain,
            "model": model,
            "frequency": freq,
            "license": LICENSE,
            "attribution": CITATION,
        }
    )


def _append(
    repo,
    product: str,
    freq: str,
    months: Sequence[Month],
    registry,
    workers: int,
    pause: float | None,
) -> dict:
    """Append the months not yet stored (newer to ``<var>``, older to ``late/<var>``).

    The caller holds the writer claim. A file that will not open raises before any commit of
    this call, so no newer month is written past it.
    """
    out = {"appended": 0, "late": 0}
    if not months:
        return out
    variable = months[0].variable
    session = repo.writable_session("main")
    main_ds = stored_group(session, variable)
    late_ds = stored_group(session, f"{LATE}/{variable}")
    stored_version = None if main_ds is None else main_ds.attrs.get("source_version")
    if stored_version and stored_version != months[0].version:
        raise VersionChanged(f"{variable}: stored {stored_version}, bucket {months[0].version}")
    main_times = np.array([], dtype="datetime64[ns]") if main_ds is None else main_ds.time.values
    late_times = np.array([], dtype="datetime64[ns]") if late_ds is None else late_ds.time.values
    seen = set(np.datetime64(t, "M") for t in (*main_times, *late_times))
    todo = [m for m in months if np.datetime64(m.month, "M") not in seen]
    newest = np.datetime64(main_times.max(), "M") if len(main_times) else None
    fresh = [m for m in todo if newest is None or np.datetime64(m.month, "M") > newest]
    late = [m for m in todo if m not in fresh]
    built = [
        (build_virtual_dataset(batch, registry, product, freq, workers, pause), path, key)
        for batch, path, key in (
            (fresh, variable, "appended"),
            (late, f"{LATE}/{variable}", "late"),
        )
        if batch
    ]
    for ds, path, key in built:
        session = repo.writable_session("main")
        existing = stored_group(session, path) is not None
        ds.vz.to_icechunk(session.store, group=path, **({"append_dim": "time"} if existing else {}))
        _stamp_root(session, product, freq)
        first, last = ds.time.values[[0, -1]]
        session.commit(f"barra2 {product} {freq} {path}: {first}..{last} (virtual)")
        out[key] = int(ds.sizes["time"])
    return out


def readback(repo, product: str, freq: str, files: dict[str, list[Month]], opener: Callable) -> int:
    """Check each variable's stored times and values against the source files.

    For every variable of ``files`` the first, middle and last month stored in ``<var>`` or
    ``late/<var>`` is compared at its first, middle and last time step with
    ``opener(month)[variable]`` (the file opened directly). ``time`` must be unique and, in the
    main group, increasing.

    Returns:
        The number of files compared.

    Raises:
        AssertionError: on a missing month, a bad order or a differing value.
    """
    session = repo.readonly_session("main")
    checked = 0
    for variable, months in files.items():
        done = 0
        for path in (variable, f"{LATE}/{variable}"):
            ds = stored_group(session, path)
            if ds is None:
                continue
            index = ds.indexes["time"]
            assert index.is_unique, f"{path}: time repeats"
            if path == variable:
                assert index.is_monotonic_increasing, f"{path}: time not increasing"
            rows = {
                m.month: np.nonzero(
                    (index >= m.month) & (index < m.month + pd.offsets.MonthBegin())
                )[0]
                for m in months
            }
            here = [m for m in months if len(rows[m.month])]
            if not here:
                continue
            picks = {m.month: m for m in (here[0], here[len(here) // 2], here[-1])}
            for month in picks.values():
                want = with_retries(lambda: opener(month)[variable], f"opening {month.url}")
                lo = int(rows[month.month][0])
                n = want.sizes["time"]
                assert len(rows[month.month]) == n, f"{path}: {month.month:%Y-%m} has other length"
                # The source decodes in float32 for 16-bit data with float32 factors, ours
                # in float64: compare at the coarser of the two precisions.
                rtol = 8 * np.finfo(np.result_type(want.dtype, np.float32)).eps
                for step in sorted({0, n // 2, n - 1}):
                    got = with_retries(
                        lambda: decode(ds.isel(time=lo + step), variable).values,
                        f"reading {path}",
                    )
                    expect = with_retries(
                        lambda: want.isel(time=step).values, f"reading {month.url}"
                    )
                    np.testing.assert_allclose(got, expect, rtol=rtol, atol=0)
                done += 1
        assert done or not months, f"{variable}: none of the files is stored"
        checked += done
    return checked


def run(
    repo,
    product: str,
    freq: str,
    files: dict[str, list[Month]],
    registry,
    opener: Callable,
    batch: int = 12,
    workers: int = 4,
    pause: float | None = None,
    name: str | None = None,
) -> dict:
    """Append ``files`` (``{variable: months}``) under one writer claim, then read back.

    Returns:
        ``{"appended": n, "late": n, "checked": n}``.

    Raises:
        AssertionError: when the readback disagrees with the source files.
    """
    from planetary_datasets.providers.odim.pvol import unique_writer, writer_claim

    total = {"appended": 0, "late": 0}
    with writer_claim(repo, name or unique_writer("barra2")):
        for variable, months in files.items():
            for i in range(0, len(months), batch):
                got = _append(repo, product, freq, months[i : i + batch], registry, workers, pause)
                total["appended"] += got["appended"]
                total["late"] += got["late"]
            logger.info(f"{variable}: {total}")
        total["checked"] = readback(repo, product, freq, files, opener)
        logger.info(f"readback ok: {total}")
    return total


def open_source(month: Month, fs=None) -> xr.Dataset:
    """The source file opened directly (not through the references), for comparison."""
    if month.url.startswith("file://"):
        return xr.open_dataset(month.url.removeprefix("file://"))
    fs = fs or _filesystem()
    return xr.open_dataset(fs.open(month.url.removeprefix("s3://"), "rb"), engine="h5netcdf")


def _reader_config():
    """Repository config registering the anonymous BoM bucket as a virtual chunk container."""
    import icechunk

    config = icechunk.RepositoryConfig.default()
    config.set_virtual_chunk_container(
        icechunk.VirtualChunkContainer(
            f"s3://{BUCKET}/", icechunk.s3_store(region=REGION, anonymous=True)
        )
    )
    return config


def open_variable(
    product: str, freq: str, variable: str, late: bool = False, prefix: str | None = None
) -> xr.Dataset:
    """Open one variable of a store lazily and anonymously; reads go to the BoM bucket."""
    import icechunk

    storage = icechunk.s3_storage(
        bucket="us-west-2.opendata.source.coop",
        prefix=prefix or store_prefix(product, freq),
        region="us-west-2",
        anonymous=True,
    )
    repo = icechunk.Repository.open(
        storage,
        config=_reader_config(),
        authorize_virtual_chunk_access=icechunk.containers_credentials(
            {f"s3://{BUCKET}/": icechunk.s3_anonymous_credentials()}
        ),
    )
    path = f"{LATE}/{variable}" if late else variable
    return xr.open_zarr(repo.readonly_session("main").store, group=path, consolidated=False)


def main(argv=None) -> int:
    """Append the months of ``--start``..``--end`` of each variable, then read them back."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--product", choices=sorted(PRODUCTS), default="c2")
    parser.add_argument("--freq", choices=FREQUENCIES, default="1hr")
    parser.add_argument("--variables", nargs="+", help="default: every variable of the product")
    parser.add_argument("--start", type=pd.Timestamp, required=True, help="YYYY-MM")
    parser.add_argument("--end", type=pd.Timestamp, required=True, help="YYYY-MM")
    parser.add_argument("--batch", type=int, default=12, help="months per commit")
    parser.add_argument("--workers", type=int, default=4)
    args = parser.parse_args(argv)
    from planetary_datasets.providers.virtualized.virtual_repo import open_virtual_repo

    fs = _filesystem()
    names = args.variables or list_variables(args.product, args.freq, fs)
    problems: list[str] = []
    files = {
        v: list_months(args.product, args.freq, v, args.start, args.end, fs, problems)
        for v in names
    }
    repo = open_virtual_repo(
        store_prefix(args.product, args.freq),
        virtual_buckets=f"s3://{BUCKET}",
        split_size=744,
        split_dim="time",
        source_region=REGION,
    )
    run(
        repo,
        args.product,
        args.freq,
        files,
        make_registry(),
        lambda month: open_source(month, fs),
        args.batch,
        args.workers,
    )
    if problems:
        logger.error(f"{len(problems)} listing problem(s), e.g. {problems[0]}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
