"""ECCC Canadian Surface Reanalysis (CaSR) v3.2 as one virtual Icechunk store.

Source: ``https://hpfx.collab.science.gc.ca/~scar700/rcas-casr/data/CaSRv3.2/netcdf/``
(login-free HTTPS), the hourly 0.09 degree (about 10 km) surface and precipitation reanalysis
of Environment and Climate Change Canada on a 778 x 706 rotated latitude-longitude grid over
North America, 1968-2024 (v3.2; the back-extension to 1968 is public since June 2026). There
is one chunked NetCDF-4 file per day, ``<YYYYMMDD>12.nc`` (700 MB), holding the 24 hourly
steps from 13:00 UTC of that day to 12:00 UTC of the next, 38 float32 variables (analysis and
forecast surface, 1.5 m, 10 m and lowest-model-level fields) chunked one time step per chunk.

Store: VirtualiZarr references to the files by byte range (no data copied),
``bkr/ifs/virtualized/casr_v32_1hr.icechunk``. All 38 variables share ``(time, rlat, rlon)``,
and every file holds all of them, so one group ``casr`` holds all variables: a file is opened
once (not 38 times) and the grid coordinates are stored once. A day later than the group's
newest time is appended in order, a day already stored is skipped, so ``time`` is unique and
increasing, and a day older than the newest goes to ``late/casr``. The files carry no packing
today; should a day be packed, the integers stay raw and ``scale_factor`` and ``add_offset``
are arrays along ``time`` (and ``variable``; 1 and 0 when unpacked), which :func:`decode`
applies, masking ``_FillValue`` and ``missing_value``. Root and group attributes carry the
domain, version, licence and citations. One writer per store (root attribute claim) is held for
the whole run, which ends with a readback of the first, middle and last file at their first,
middle and last time step against the source files opened directly.

Licence: Open Government Licence - Canada, https://open.canada.ca/en/open-government-licence-canada.
The files' own ``licence`` attribute names it; ECCC's CaSR web pages state no licence, and
PAVICS (https://pavics-sdi.readthedocs.io/en/latest/notebooks/CaSR_basic.html) lists the same.
Cite (https://hpfx.collab.science.gc.ca/~scar700/rcas-casr/quick_links.html): Gasset et al.
(2021), doi:10.5194/hess-25-4917-2021 for CaSR; Khedhaouiria et al. (2026),
doi:10.5194/egusphere-2026-620 for v3.2 (preprint), and Gasset et al. (2026, in preparation).

    python -m planetary_datasets.providers.virtualized.casr_v32 --start 2024-01-01 \
        --end 2024-01-31
"""

from __future__ import annotations

import argparse
import base64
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

HOST = "https://hpfx.collab.science.gc.ca"
SOURCE_DIR = f"{HOST}/~scar700/rcas-casr/data/CaSRv3.2/netcdf/"
STORE_PREFIX = "bkr/ifs/virtualized/casr_v32_1hr.icechunk"
GROUP = "casr"
LATE = "late"
LICENSE = (
    "Open Government Licence - Canada, https://open.canada.ca/en/open-government-licence-canada "
    "(named in the files' licence attribute; not stated on ECCC's CaSR pages, listed by PAVICS)"
)
CITATION = (
    "Gasset, N. et al. (2021): A 10 km North American precipitation and land surface "
    "reanalysis based on the GEM atmospheric model. Hydrol. Earth Syst. Sci., 25, 4917-4945, "
    "doi:10.5194/hess-25-4917-2021; Khedhaouiria, D. et al. (2026): The Canadian Surface "
    "Reanalysis (CaSR) v3.2 precipitation dataset: A 45-year high-resolution analysis for "
    "North America (1968-2024), preprint, doi:10.5194/egusphere-2026-620; Gasset, N. et al. "
    "(2026): Canadian Surface Reanalysis (CaSR) v3.2: ECCC hourly 0.1 degree surface and "
    "precipitation reanalysis across North America, in preparation"
)
LICENCE_URL = "https://open.canada.ca/en/open-government-licence-canada"
#: The 38 data variables every daily file holds, 1.5 m / 10 m / lowest-level, analysis and forecast.
EXPECTED_VARIABLES = (
    "CaSR_v3.2_A_CFIA_SFC CaSR_v3.2_A_PR0_SFC CaSR_v3.2_A_PR24_SFC CaSR_v3.2_A_TD_1.5m "
    "CaSR_v3.2_A_TT_1.5m CaSR_v3.2_P_FB_SFC CaSR_v3.2_P_FI_SFC CaSR_v3.2_P_FR0_SFC "
    "CaSR_v3.2_P_GZ_09975 CaSR_v3.2_P_GZ_SFC CaSR_v3.2_P_HR_09975 CaSR_v3.2_P_HR_1.5m "
    "CaSR_v3.2_P_HU_09975 CaSR_v3.2_P_HU_1.5m CaSR_v3.2_P_P0_SFC CaSR_v3.2_P_PE0_SFC "
    "CaSR_v3.2_P_PN_SFC CaSR_v3.2_P_PR0_SFC CaSR_v3.2_P_RN0_SFC CaSR_v3.2_P_SD_LAND "
    "CaSR_v3.2_P_SN0_SFC CaSR_v3.2_P_SWE_LAND CaSR_v3.2_P_TD_09975 CaSR_v3.2_P_TD_1.5m "
    "CaSR_v3.2_P_TT_09975 CaSR_v3.2_P_TT_1.5m CaSR_v3.2_P_UUC_09975 CaSR_v3.2_P_UUC_10m "
    "CaSR_v3.2_P_UU_09975 CaSR_v3.2_P_UU_10m CaSR_v3.2_P_UVC_09975 CaSR_v3.2_P_UVC_10m "
    "CaSR_v3.2_P_VVC_09975 CaSR_v3.2_P_VVC_10m CaSR_v3.2_P_VV_09975 CaSR_v3.2_P_VV_10m "
    "CaSR_v3.2_P_WDC_09975 CaSR_v3.2_P_WDC_10m"
).split()
LOADABLE = ["time", "rlat", "rlon", "lat", "lon"]
#: Hours after 00:00 UTC of the file's date at which its first time step is valid.
FIRST_STEP = pd.Timedelta(13, "h")
_NAME = re.compile(r"^(?P<day>\d{8})12\.nc$")


@dataclass(frozen=True)
class Day:
    """One source file: the date in its name (``YYYYMMDD12.nc``) and its URL."""

    day: pd.Timestamp
    url: str

    @property
    def start(self) -> pd.Timestamp:
        """Valid time of the file's first step."""
        return self.day + FIRST_STEP


def parse_name(name: str) -> pd.Timestamp | None:
    """Date of a ``YYYYMMDD12.nc`` file name, or None when it is not one."""
    found = _NAME.match(name)
    if not found:
        return None
    try:
        return pd.Timestamp(found["day"])
    except ValueError:
        return None


def _http_get(url: str) -> str:
    import requests

    reply = requests.get(url, timeout=120, headers={"User-Agent": "planetary-datasets"})
    reply.raise_for_status()
    return reply.text


def list_days(
    start: pd.Timestamp,
    end: pd.Timestamp,
    fetch: Callable[[str], str] = _http_get,
    problems: list[str] | None = None,
    base: str = SOURCE_DIR,
) -> list[Day]:
    """Daily files whose date is in ``[start, end]``, from the directory index at ``base``.

    A ``.nc`` file with an unexpected name, and a day missing between the first and last one
    found, are appended to ``problems`` (and logged), so a run can exit non-zero.
    """
    problems = [] if problems is None else problems
    page = with_retries(lambda: fetch(base), f"listing {base}")
    out = []
    for name in sorted(set(re.findall(r'href="([^"?/][^"]*\.nc)"', page))):
        day = parse_name(name)
        if day is None:
            problems.append(f"unexpected file name {name}")
        elif start <= day <= end:
            out.append(Day(day, f"{base}{name}"))
    out.sort(key=lambda d: d.day)
    if out:
        gone = sorted(set(pd.date_range(out[0].day, out[-1].day)) - {d.day for d in out})
        if gone:
            problems.append(f"missing days {[f'{d:%Y-%m-%d}' for d in gone]}")
    for line in problems:
        logger.warning(line)
    return out


def _http_store(base: str = HOST):
    """HTTPS store with request timeouts and retries."""
    from obstore.store import HTTPStore

    return HTTPStore.from_url(
        base,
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


def make_registry(store=None, base: str = HOST):
    """Object-store registry for the source server (or ``store``, in tests)."""
    from obspec_utils.registry import ObjectStoreRegistry

    return ObjectStoreRegistry({f"{base}/": store or _http_store(base)})


class SourceChanged(RuntimeError):
    """Raised when a file's licence or variable set is not the one the store records."""


def check_source(ds: xr.Dataset, url: str) -> None:
    """Fail unless the file's own ``licence`` names :data:`LICENCE_URL` and it has every variable.

    The store's root ``license`` is a constant, so a file that says anything else must stop
    the run rather than be written under it.

    Raises:
        SourceChanged: on a missing or different licence attribute, or a missing variable.
    """
    licence = ds.attrs.get("licence")
    if not isinstance(licence, str) or LICENCE_URL not in licence:
        raise SourceChanged(f"{url}: licence attribute {licence!r} does not name {LICENCE_URL}")
    missing = sorted(set(EXPECTED_VARIABLES) - set(ds.data_vars))
    if missing:
        raise SourceChanged(f"{url}: missing variables {missing}")


def _clean_fill(attrs: dict) -> None:
    """Turn a base64 ``_FillValue`` (how the HDF parser shows a double) into a number."""
    fill = attrs.get("_FillValue")
    if isinstance(fill, str):
        attrs["_FillValue"] = float(np.frombuffer(base64.b64decode(fill), "<f8")[0])


def open_one(day: Day, registry) -> xr.Dataset:
    """Virtual dataset of one file; coordinates are loaded, the data stay references.

    ``scale_factor`` and ``add_offset`` (``time`` x ``variable``) hold each variable's packing
    in this file, 1 and 0 when it has none.
    """
    from virtualizarr import open_virtual_dataset
    from virtualizarr.parsers import HDFParser

    ds = open_virtual_dataset(
        day.url, registry=registry, parser=HDFParser(), loadable_variables=LOADABLE
    )
    first = pd.Timestamp(ds.time.values[0])
    if first != day.start:
        raise ValueError(f"{day.url}: first time {first}, expected {day.start} from its name")
    names = [v for v in ds.data_vars if "time" in ds[v].dims]
    factors = np.empty((2, ds.sizes["time"], len(names)), "f8")
    for j, name in enumerate(names):
        attrs = ds[name].attrs
        _clean_fill(attrs)
        for i, (key, default) in enumerate((("scale_factor", 1.0), ("add_offset", 0.0))):
            factors[i, :, j] = float(np.atleast_1d(attrs.pop(key, default))[0])
    ds = ds.assign_coords(variable=("variable", np.array(names, dtype=object)))
    return ds.assign(
        scale_factor=(("time", "variable"), factors[0]),
        add_offset=(("time", "variable"), factors[1]),
    )


def decode(ds: xr.Dataset, variable: str) -> xr.DataArray:
    """The unpacked ``variable`` of the group: ``raw * scale_factor + add_offset`` in float64.

    Values equal to ``_FillValue`` or ``missing_value`` become NaN.
    """
    raw = ds[variable]
    scale = ds["scale_factor"].sel(variable=variable, drop=True).astype("f8")
    offset = ds["add_offset"].sel(variable=variable, drop=True).astype("f8")
    out = raw.astype("f8") * scale + offset
    for key in ("_FillValue", "missing_value"):
        fill = raw.attrs.get(key, raw.encoding.get(key))
        if fill is not None and not isinstance(fill, str):
            out = out.where(raw != raw.dtype.type(np.atleast_1d(fill)[0]))
    out.attrs = {k: v for k, v in raw.attrs.items() if k not in {"_FillValue", "missing_value"}}
    return out


def _group_attrs() -> dict:
    return {
        "title": "ECCC Canadian Surface Reanalysis (CaSR) v3.2, hourly",
        "domain": "North America, rotated latitude-longitude 778 x 706, about 0.09 degrees",
        "version": "CaSR v3.2",
        "source": SOURCE_DIR,
        "license": LICENSE,
        "attribution": CITATION,
        "virtual_source": f"chunks reference {HOST}/ by byte range; no data copied",
    }


def build_virtual_dataset(
    days: Sequence[Day], registry, workers: int = 4, pause: float | None = None
) -> xr.Dataset:
    """The files stacked on ``time``.

    Raises:
        Exception: the last failure of a file that would not open after the retries.
    """

    def attempt(day: Day):
        def once():
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                return open_one(day, registry)

        ds = with_retries(once, f"opening {day.url}", pause)
        check_source(ds, day.url)
        return ds

    with ThreadPoolExecutor(workers) as pool:
        parts = list(pool.map(attempt, days))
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
    keep = {k: v for k, v in ds.attrs.items() if k in {"Conventions", "institution", "contact"}}
    source_licence = ds.attrs.get("licence")
    ds.attrs = {**keep, **_group_attrs()}
    if source_licence:
        ds.attrs["source_licence"] = source_licence
    return ds


def _stamp_root(session) -> None:
    """Record the domain, version, licence and citation on the store's root group."""
    import zarr

    root = zarr.open_group(session.store, mode="a")
    root.attrs.update(
        {
            "domain": _group_attrs()["domain"],
            "version": "CaSR v3.2",
            "frequency": "1hr",
            "license": LICENSE,
            "attribution": CITATION,
        }
    )


def _append(repo, days: Sequence[Day], registry, workers: int, pause: float | None) -> dict:
    """Append the days not yet stored (newer to ``casr``, older to ``late/casr``).

    The caller holds the writer claim. A file that will not open raises before any commit of
    this call, so no newer day is written past it.
    """
    out = {"appended": 0, "late": 0}
    if not days:
        return out
    session = repo.writable_session("main")
    main_ds = stored_group(session, GROUP)
    late_ds = stored_group(session, f"{LATE}/{GROUP}")
    main_times = np.array([], dtype="datetime64[ns]") if main_ds is None else main_ds.time.values
    late_times = np.array([], dtype="datetime64[ns]") if late_ds is None else late_ds.time.values
    seen = {pd.Timestamp(t) for t in (*main_times, *late_times)}
    todo = [d for d in days if d.start not in seen]
    newest = pd.Timestamp(main_times.max()) if len(main_times) else None
    fresh = [d for d in todo if newest is None or d.start > newest]
    late = [d for d in todo if d not in fresh]
    built = [
        (build_virtual_dataset(batch, registry, workers, pause), path, key)
        for batch, path, key in (
            (fresh, GROUP, "appended"),
            (late, f"{LATE}/{GROUP}", "late"),
        )
        if batch
    ]
    for ds, path, key in built:
        session = repo.writable_session("main")
        existing = stored_group(session, path) is not None
        ds.vz.to_icechunk(session.store, group=path, **({"append_dim": "time"} if existing else {}))
        _stamp_root(session)
        first, last = ds.time.values[[0, -1]]
        session.commit(f"casr v3.2 {path}: {first}..{last} (virtual)")
        out[key] = int(ds.sizes["time"])
    return out


def readback(repo, days: Sequence[Day], opener: Callable) -> int:
    """Check the stored times and values of the first, middle and last file against the files.

    Each of the three is compared, for every variable, at its first, middle and last time step
    with ``opener(day)`` (the file opened directly), in whichever of ``casr`` and ``late/casr``
    holds it. ``time`` must be unique and, in ``casr``, increasing.

    Returns:
        The number of files compared.

    Raises:
        AssertionError: on a missing day, a bad order or a differing value.
    """
    session = repo.readonly_session("main")
    checked = 0
    for path in (GROUP, f"{LATE}/{GROUP}"):
        ds = stored_group(session, path)
        if ds is None:
            continue
        index = ds.indexes["time"]
        assert index.is_unique, f"{path}: time repeats"
        if path == GROUP:
            assert index.is_monotonic_increasing, f"{path}: time not increasing"
        rows = {
            d.day: np.nonzero((index >= d.start) & (index < d.start + pd.Timedelta(1, "D")))[0]
            for d in days
        }
        here = [d for d in days if len(rows[d.day])]
        if not here:
            continue
        for day in {d.day: d for d in (here[0], here[len(here) // 2], here[-1])}.values():
            want = with_retries(lambda: opener(day), f"opening {day.url}")
            lo = int(rows[day.day][0])
            n = want.sizes["time"]
            assert len(rows[day.day]) == n, f"{path}: {day.day:%Y-%m-%d} has other length"
            for variable in sorted(v for v in want.data_vars if "time" in want[v].dims):
                rtol = 8 * np.finfo(np.result_type(want[variable].dtype, np.float32)).eps
                for step in sorted({0, n // 2, n - 1}):
                    got = with_retries(
                        lambda: decode(ds.isel(time=lo + step), variable).values,
                        f"reading {path} {variable}",
                    )
                    expect = with_retries(
                        lambda: want[variable].isel(time=step).values,
                        f"reading {day.url} {variable}",
                    )
                    np.testing.assert_allclose(got, expect, rtol=rtol, atol=0)
            checked += 1
    assert checked or not days, "none of the files is stored"
    return checked


def run(
    repo,
    days: Sequence[Day],
    registry,
    opener: Callable,
    batch: int = 31,
    workers: int = 4,
    pause: float | None = None,
    name: str | None = None,
) -> dict:
    """Append ``days`` under one writer claim, then read back.

    Returns:
        ``{"appended": n, "late": n, "checked": n}``.

    Raises:
        AssertionError: when the readback disagrees with the source files.
    """
    from planetary_datasets.providers.odim.pvol import unique_writer, writer_claim

    total = {"appended": 0, "late": 0}
    with writer_claim(repo, name or unique_writer("casr_v32")):
        for i in range(0, len(days), batch):
            got = _append(repo, days[i : i + batch], registry, workers, pause)
            total["appended"] += got["appended"]
            total["late"] += got["late"]
            logger.info(f"{days[min(i + batch, len(days)) - 1].day:%Y-%m-%d}: {total}")
        total["checked"] = readback(repo, days, opener)
        logger.info(f"readback ok: {total}")
    return total


def open_source(day: Day) -> xr.Dataset:
    """The source file opened directly (not through the references), for comparison."""
    if day.url.startswith("file://"):
        return xr.open_dataset(day.url.removeprefix("file://"))
    import fsspec

    import aiohttp

    fs = fsspec.filesystem(
        "https",
        block_size=8 * 2**20,
        client_kwargs={"timeout": aiohttp.ClientTimeout(total=600, connect=30)},
    )
    handle = fs.open(day.url, "rb")
    return xr.open_dataset(handle, engine="h5netcdf")


def _reader_config():
    """Repository config registering the source server as a virtual chunk container."""
    import icechunk

    config = icechunk.RepositoryConfig.default()
    config.set_virtual_chunk_container(
        icechunk.VirtualChunkContainer(f"{HOST}/", icechunk.http_store())
    )
    return config


def open_casr(prefix: str | None = None, late: bool = False) -> xr.Dataset:
    """Open the group of the store lazily and anonymously; reads go to the ECCC server."""
    import icechunk

    storage = icechunk.s3_storage(
        bucket="us-west-2.opendata.source.coop",
        prefix=prefix or STORE_PREFIX,
        region="us-west-2",
        anonymous=True,
    )
    repo = icechunk.Repository.open(
        storage,
        config=_reader_config(),
        authorize_virtual_chunk_access=icechunk.containers_credentials(
            {f"{HOST}/": icechunk.Credentials.HttpAccess()}
        ),
    )
    path = f"{LATE}/{GROUP}" if late else GROUP
    return xr.open_zarr(repo.readonly_session("main").store, group=path, consolidated=False)


def main(argv=None) -> int:
    """Append the days of ``--start``..``--end``, then read them back."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--start", type=pd.Timestamp, required=True, help="YYYY-MM-DD")
    parser.add_argument("--end", type=pd.Timestamp, required=True, help="YYYY-MM-DD")
    parser.add_argument("--batch", type=int, default=31, help="days per commit")
    parser.add_argument("--workers", type=int, default=4)
    args = parser.parse_args(argv)
    from planetary_datasets.providers.virtualized.virtual_repo import open_virtual_repo

    problems: list[str] = []
    days = list_days(args.start, args.end, problems=problems)
    repo = open_virtual_repo(
        STORE_PREFIX, virtual_buckets=f"{HOST}/", split_size=744, split_dim="time"
    )
    run(repo, days, make_registry(), open_source, args.batch, args.workers)
    if problems:
        logger.error(f"{len(problems)} listing problem(s), e.g. {problems[0]}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
