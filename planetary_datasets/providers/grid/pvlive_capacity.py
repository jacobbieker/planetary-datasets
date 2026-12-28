"""Sheffield Solar PV_Live capacity releases: GB solar PV installed capacity by GSP and LLSOA.

Roughly every quarter Sheffield Solar publishes a "capacity release" next to PV_Live: GB DC PV
installed capacity by grid supply point (GSP), by GSP and install month, by GSP, month and
system size class, and by LLSOA (lower-layer super output area) with and without the install
month. Each release is a dated snapshot that restates earlier months, and later releases use
newer GSP geometries, so every release is kept as its own Zarr group of one store,
``release_<YYYYMMDD>/gsp`` and ``release_<YYYYMMDD>/llsoa``, each with its own axes and a
length-one ``release`` dimension. Nothing is rewritten when a new release appears.

Only aggregates are stored. The partially aggregated NESO sitelist that some releases also carry
lists large (over 25 MWp) embedded units one by one and is deliberately not read.

Size classes (``system_size``): ``0 to <= 4 kWp``, ``4 to <= 10 kWp``, ``10 to <= 50 kWp``,
``50 kWp to <= 1 MWp``, ``1 to <= 5 MWp``, ``5 to <= 25 MWp``, ``> 25 MWp`` and ``unknown``.
GSP names are the NESO GSP group names (``|`` joins GSPs that PV_Live treats as one).

Licence: PV_Live by Sheffield Solar is CC BY 4.0 (https://api.pvlive.uk/tandc) with the
disclaimer "This is live research ... the estimate may be inaccurate. This site may change, move
or disappear without notice.". Like the PV_Live outturn store this is an **opt-in research
dataset**: no default schedule, kept out of default readers.

Environment: none; the release index and files are anonymous.
"""

from __future__ import annotations

import gzip
import io
import json
import pathlib
import re
import urllib.error
import urllib.request

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common.download import PERMANENT_ERRORS, with_retries
from planetary_datasets.common.store import holds_data

INDEX_URL = "https://api.pvlive.uk/capacity"
SOURCE_URL = "https://api.pvlive.uk/capacity"
LICENSE_URL = "https://api.pvlive.uk/tandc"
LICENSE_TEXT = (
    "PV_Live by Sheffield Solar is licensed under CC BY 4.0 "
    "(http://creativecommons.org/licenses/by/4.0/). Disclaimer: This is live research. "
    "Sheffield Solar is developing the live PV data feeds, methodology, software, presentation "
    "etc and as such the estimate may be inaccurate. This site may change, move or disappear "
    "without notice. (Sheffield Solar PV_Live Terms & Conditions, https://api.pvlive.uk/tandc)"
)
ATTRIBUTION = (
    "PV_Live capacity data by Sheffield Solar, University of Sheffield "
    "(https://api.pvlive.uk/capacity), CC BY 4.0"
)
CAVEAT = (
    "Research opt-in dataset: the provider describes PV_Live as live research whose estimates "
    "may be inaccurate and whose service may change or disappear; not part of default readers "
    "or schedules."
)
STORE_PREFIX = "bkr/obs/grid/pvlive_capacity.icechunk"
USER_AGENT = "planetary-datasets (pvlive-capacity)"
TIMEOUT = 300.0

RELEASE = re.compile(r"^\d{8}$")
#: File-name suffix after ``capacity_by_`` (and any GSP-geometry date) -> table.
TABLES = {
    "GSP": "gsp",
    "GSP_and_month": "gsp_month",
    "GSP_and_month_and_system_size": "gsp_month_size",
    "llsoa": "llsoa",
    "llsoa_and_month": "llsoa_month",
}
FILE = re.compile(
    r"capacity_by_(?:(?P<geometry>\d{8})_)?(?P<table>GSP_and_month_and_system_size|GSP_and_month|GSP|llsoa_and_month|llsoa)\.csv\.gz$"
)
#: Header spellings across releases -> the stored name.
RENAME = {
    "gsps": "gsp",
    "lsoa11cd": "llsoa",
    "dc_capacity_mwp": "dc_capacity_mwp",
    "system_count": "system_count",
    "sm_count": "sm_count",
    "cumul_capacity_mwp": "cumul_capacity_mwp",
}
UNITS = {
    "dc_capacity_mwp": "MWp",
    "cumul_capacity_mwp": "MWp",
    "system_count": "1",
    "sm_count": "1",
}
LONG_NAMES = {
    "dc_capacity_mwp": "DC capacity installed",
    "cumul_capacity_mwp": "cumulative DC capacity installed up to and including the month",
    "system_count": "number of PV systems installed",
    "sm_count": "number of installed systems with a smart meter",
}


def get_bytes(url: str, timeout: float = TIMEOUT) -> bytes:
    """Fetch ``url``; a 4xx raises, other failures are retried."""

    def attempt() -> bytes:
        request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                return response.read()
        except urllib.error.HTTPError as exc:
            if exc.code in (401, 403, 404, 410):
                raise FileNotFoundError(f"{url}: HTTP {exc.code}") from exc
            raise

    errors: list[BaseException] = []

    def permanent(exc: BaseException) -> bool:
        if isinstance(exc, PERMANENT_ERRORS):
            errors.append(exc)
            return True
        return False

    data = with_retries(attempt, url, retries=4, backoff=5.0, is_permanent=permanent)
    if errors:
        raise errors[0]
    if data is None:  # pragma: no cover - permanent errors are re-raised above
        raise FileNotFoundError(url)
    return data


def parse_index(text: str) -> dict[str, dict[str, str]]:
    """The release index the capacity endpoint serves as JSON: ``{release: {file name: url}}``.

    Raises:
        ValueError: The body is not a JSON object or holds no ``YYYYMMDD`` release keys.
    """
    try:
        index = json.loads(text)
    except json.JSONDecodeError as exc:
        raise ValueError(f"the capacity endpoint did not return JSON: {exc}") from exc
    releases = (
        {r: files for r, files in index.items() if RELEASE.match(r) and isinstance(files, dict)}
        if isinstance(index, dict)
        else {}
    )
    if not releases:
        raise ValueError("no YYYYMMDD release keys in the capacity index")
    return releases


def classify(files: dict[str, str]) -> dict[str, dict]:
    """Group a release's files by table, keeping the newest GSP geometry for GSP tables.

    The sitelist files are ignored. Returns ``{table: {"url": ..., "geometry": ...}}``.
    """
    found: dict[str, dict] = {}
    for name, url in files.items():
        match = FILE.search(name)
        if match is None or "sitelist" in name:
            continue
        table = TABLES[match["table"]]
        geometry = match["geometry"]
        old = found.get(table)
        if old is None or (geometry or "") > (old["geometry"] or ""):
            found[table] = {"url": url, "geometry": geometry}
    return found


def read_csv(data: bytes) -> pd.DataFrame:
    """One capacity CSV with its headers normalised across releases."""
    df = pd.read_csv(io.BytesIO(gzip.decompress(data)))
    df.columns = [RENAME.get(c.lower(), c.lower()) for c in df.columns]
    if {"install_month", "system_size"} <= set(df.columns) and not df["install_month"].astype(
        str
    ).str.match(r"^\d{4}-\d{2}").all():
        # The 2023 releases head the size table ``install_month,system_size`` over rows that
        # hold the size class first.
        df = df.rename(columns={"install_month": "system_size", "system_size": "install_month"})
    for key in ("gsp", "llsoa"):
        if key in df:
            df = df.dropna(subset=[key])
    if "system_size" in df:
        # Some releases leave the unknown class blank rather than naming it.
        df["system_size"] = df["system_size"].fillna("unknown").astype(str)
    return df


def _months(frames: list[pd.DataFrame]) -> pd.DatetimeIndex:
    """The monthly axis spanning every frame that has an ``install_month`` column."""
    stamps = [pd.to_datetime(f["install_month"]) for f in frames if "install_month" in f]
    return pd.date_range(min(s.min() for s in stamps), max(s.max() for s in stamps), freq="MS")


def _dense(
    df: pd.DataFrame,
    key: str,
    keys: list[str],
    months: pd.DatetimeIndex,
    size: list[str] | None = None,
) -> dict[str, np.ndarray]:
    """Pivot a long table to ``(key, month[, size])`` float32 arrays, NaN where absent."""
    out: dict[str, np.ndarray] = {}
    month_index = months.get_indexer(pd.to_datetime(df["install_month"]))
    key_index = pd.Index(keys).get_indexer(df[key])
    identity = [key, "install_month", *(["system_size"] if size else [])]
    if df.duplicated(identity).any():
        raise ValueError(f"duplicate {identity} rows in the capacity table")
    keep = (month_index >= 0) & (key_index >= 0)
    shape = (len(keys), len(months)) + ((len(size),) if size else ())
    if size:
        size_index = pd.Index(size).get_indexer(df["system_size"])
        keep &= size_index >= 0
    for column in ("dc_capacity_mwp", "system_count", "sm_count", "cumul_capacity_mwp"):
        if column not in df:
            continue
        array = np.full(shape, np.nan, dtype="float32")
        index = (key_index[keep], month_index[keep]) + ((size_index[keep],) if size else ())
        array[index] = df[column].to_numpy(dtype="float32")[keep]
        out[column] = array
    return out


def build_gsp(
    tables: dict[str, pd.DataFrame], release: pd.Timestamp, geometry: str | None
) -> xr.Dataset:
    """The GSP group of one release: totals, by month, and by month and size class."""
    total = tables["gsp"]
    gsps = sorted(set(total["gsp"]) | {g for t in tables.values() if "gsp" in t for g in t["gsp"]})
    data: dict[str, tuple] = {}
    for column in ("dc_capacity_mwp", "system_count", "sm_count"):
        if column in total:
            values = total.set_index("gsp")[column].reindex(gsps).to_numpy("float32")
            data[f"{column}_total"] = (
                ("release", "gsp"),
                values[None, :],
                _attrs(column, "all months"),
            )
    coords: dict = {"release": [release], "gsp": np.array(gsps, dtype=object)}
    monthly = [t for k, t in tables.items() if k in ("gsp_month", "gsp_month_size")]
    if monthly:
        months = _months(monthly)
        coords["month"] = months.to_numpy(dtype="datetime64[ns]")
    if "gsp_month" in tables:
        for column, values in _dense(tables["gsp_month"], "gsp", gsps, months).items():
            data[f"{column}_month"] = (
                ("release", "gsp", "month"),
                values[None],
                _attrs(column, "by install month"),
            )
    if "gsp_month_size" in tables:
        sizes = sorted(tables["gsp_month_size"]["system_size"].unique())
        coords["system_size"] = np.array(sizes, dtype=object)
        for column, values in _dense(tables["gsp_month_size"], "gsp", gsps, months, sizes).items():
            data[f"{column}_month_size"] = (
                ("release", "gsp", "month", "system_size"),
                values[None],
                _attrs(column, "by install month and system size class"),
            )
    return xr.Dataset(data, coords=coords, attrs=_global_attrs(release, geometry, "gsp"))


def build_llsoa(tables: dict[str, pd.DataFrame], release: pd.Timestamp) -> xr.Dataset:
    """The LLSOA group of one release: totals and, when published, by install month."""
    total = tables["llsoa"]
    keys = sorted(
        set(total["llsoa"])
        | (set(tables["llsoa_month"]["llsoa"]) if "llsoa_month" in tables else set())
    )
    data: dict[str, tuple] = {}
    for column in ("dc_capacity_mwp", "system_count", "sm_count"):
        if column in total:
            values = total.set_index("llsoa")[column].reindex(keys).to_numpy("float32")
            data[f"{column}_total"] = (
                ("release", "llsoa"),
                values[None, :],
                _attrs(column, "all months"),
            )
    coords: dict = {"release": [release], "llsoa": np.array(keys, dtype=object)}
    if "llsoa_month" in tables:
        months = _months([tables["llsoa_month"]])
        coords["month"] = months.to_numpy(dtype="datetime64[ns]")
        for column, values in _dense(tables["llsoa_month"], "llsoa", keys, months).items():
            data[f"{column}_month"] = (
                ("release", "llsoa", "month"),
                values[None],
                _attrs(column, "by install month"),
            )
    return xr.Dataset(data, coords=coords, attrs=_global_attrs(release, None, "llsoa"))


def _attrs(column: str, scope: str) -> dict:
    return {"units": UNITS[column], "long_name": f"{LONG_NAMES[column]} ({scope})"}


def _global_attrs(release: pd.Timestamp, geometry: str | None, level: str) -> dict:
    attrs = {
        "title": f"PV_Live GB PV capacity by {level.upper()}, release {release:%Y-%m-%d}",
        "source": "University of Sheffield, Sheffield Solar PV_Live capacity releases",
        "source_url": SOURCE_URL,
        "license": LICENSE_TEXT,
        "license_url": LICENSE_URL,
        "attribution": ATTRIBUTION,
        "citation": ATTRIBUTION,
        "research_opt_in": "true",
        "caveat": CAVEAT,
        "release": f"{release:%Y-%m-%d}",
        "revisions": "each release restates earlier months; releases sit side by side as groups",
        "sitelist": "the partially aggregated sitelist of large embedded units is not read",
        "month_convention": "month is the first day of the install month",
    }
    if geometry:
        attrs["gsp_geometry"] = f"{geometry[:4]}-{geometry[4:6]}-{geometry[6:]}"
    return attrs


class PVLiveCapacityProvider(BaseProvider):
    """One capacity release per partition; each lands in its own groups of the store."""

    name = "grid-pvlive-capacity"
    store_prefix = STORE_PREFIX
    append_dim = "release"
    alignment_coords = ()
    guard_memory = False
    names_in_writer = True

    #: ``gsp`` or ``llsoa``: which half of the release this instance writes.
    level = "gsp"

    def __init__(self, config=None, level: str = "gsp"):
        """Build the provider for one level (``gsp`` or ``llsoa``)."""
        super().__init__(config=config)
        if level not in ("gsp", "llsoa"):
            raise ValueError(f"level must be 'gsp' or 'llsoa', not {level!r}")
        self.level = level
        self.name = f"grid-pvlive-capacity-{level}"

    def group_for(self, it) -> str:
        """Zarr group for the release dated ``it``."""
        return f"release_{pd.Timestamp(it):%Y%m%d}/{self.level}"

    def missing_timesteps(self, desired):
        """Releases of ``desired`` whose group is not yet in the store."""
        session = self.get_icechunk_repo().readonly_session("main")
        return [
            t
            for t in desired
            if not holds_data(self.get_icechunk_repo(), self.group_for(t), session=session)
        ]

    def releases(self) -> dict[str, dict[str, str]]:
        """The published release index."""
        return parse_index(get_bytes(INDEX_URL).decode("utf-8", "replace"))

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> list[str]:
        """Download the release's files for this level into ``temp_dir``; [] if unknown."""
        key = f"{pd.Timestamp(it):%Y%m%d}"
        files = self.releases().get(key)
        if not files:
            logger.info(f"{self.name}: no release {key}")
            return []
        wanted = {t: f for t, f in classify(files).items() if t.startswith(self.level)}
        if self.level not in wanted:
            logger.info(f"{self.name}: release {key} has no {self.level} table")
            return []
        paths = []
        for table, info in wanted.items():
            dest = pathlib.Path(temp_dir) / f"{key}__{table}__{info['geometry'] or ''}.csv.gz"
            dest.write_bytes(get_bytes(info["url"]))
            paths.append(str(dest))
        return paths

    def process(
        self, input_files, it, temp_dir: pathlib.Path | None = None, **kwargs
    ) -> xr.Dataset:
        """Assemble the release's group."""
        self.group = self.group_for(it)
        tables, geometry = {}, None
        for path in map(pathlib.Path, input_files):
            _, table, geom = path.name.removesuffix(".csv.gz").split("__")
            tables[table] = read_csv(path.read_bytes())
            geometry = geom or geometry
        release = pd.Timestamp(pd.Timestamp(it).date())
        if self.level == "gsp":
            return build_gsp(tables, release, geometry)
        return build_llsoa(tables, release)

    def write_to_icechunk(self, repo, processed):
        """Write the release into its group (set by :meth:`process`)."""
        from planetary_datasets.common.store import write_to_icechunk

        return write_to_icechunk(
            repo,
            processed,
            append_dim=self.append_dim,
            message=f"{self.name}: release {processed['release'].values[0]}",
            alignment_coords=self.alignment_coords,
            group=self.group,
        )
