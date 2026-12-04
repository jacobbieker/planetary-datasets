"""PSMSL monthly and annual mean sea level, copied from the published zip files.

The Permanent Service for Mean Sea Level (https://psmsl.org) publishes its whole holding
as three zip files, rebuilt from its database every few weeks:

* :data:`RLR_MONTHLY_URL`: Revised Local Reference (RLR) monthly means, the series fit
  for trend analysis (~1,650 stations).
* :data:`RLR_ANNUAL_URL`: RLR annual means of the same stations.
* :data:`METRIC_MONTHLY_URL`: the "metric" monthly means as the authorities supplied
  them (~2,500 stations). Not reduced to a common datum, so not for trends; the zip says
  so in its ``WARNING`` file.

Each zip holds ``filelist.txt`` (one line per station: ``id; lat; lon; name; coastline
code; station code; flag``), ``data/<id>.rlrdata`` (or ``.metdata``) and documentation
in ``docu/<id>.txt`` and ``docu/<id>_auth.txt``. A monthly data line is::

    1807.0417;  6905; 0;010

the middle of the month as a decimal year, the mean in mm (``-99999`` when missing), the
number of missing days, and a three-digit flag (``001`` flagged for attention, ``010`` a
mean-tide-level value in an MSL record, ``011`` both). An annual line is
``1807;  6970;N;010``, where the third field is ``Y`` when a month (or more than 30 days)
is missing from the year.

Layout. One store, :data:`STORE_PREFIX`, with a group per product
(:data:`GROUPS`), each laid out like
:mod:`~planetary_datasets.providers.observations.openaq`:

* ``observation``: one row per station and period: ``time`` (start of the month or
  year, UTC), ``station_index`` (row on ``station``), ``sea_level`` (mm, as published),
  the missing-days count (monthly) or the incomplete-year flag (annual), and ``flag``
  (bit 0 flagged for attention, bit 1 MTL value). Periods with no value (``-99999``) are
  dropped. Rows are ordered by time, then station.
* ``station``: one row per station: ``station_id``, ``station_name``, ``latitude``,
  ``longitude``, ``coastline_code``, ``station_code``, ``flag_for_attention`` and the
  station's ``documentation`` and ``authority_documentation`` text, which is where any
  station-specific terms of use are stated.
* ``day``: one row per period: ``day_date`` (the period's start), ``day_start`` and
  ``day_count``, so :func:`open_psmsl` reads only the periods asked for.

The holding is small (about 0.8 million monthly RLR values) and is written whole, once.
Each group's ledger names the release it holds, the "extracted from database" date in the
zip. A later release is not merged into a group that holds an earlier one: values of
earlier months are revised between releases, so a group is rebuilt to take a new release
(delete it, then run the asset again).
"""

from __future__ import annotations

import io
import pathlib
import zipfile
from typing import Dict, List, Tuple

import icechunk
import numpy as np
import pandas as pd
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common import multidim
from planetary_datasets.common.download import download_one
from planetary_datasets.providers.observations._points import naive_utc

STORE_PREFIX = "bkr/obs/psmsl.icechunk"
BASE_URL = "https://psmsl.org/data/obtaining"
RLR_MONTHLY_URL = f"{BASE_URL}/rlr.monthly.data/rlr_monthly.zip"
RLR_ANNUAL_URL = f"{BASE_URL}/rlr.annual.data/rlr_annual.zip"
METRIC_MONTHLY_URL = f"{BASE_URL}/met.monthly.data/met_monthly.zip"

#: Group name to (zip URL, cadence).
GROUPS: Dict[str, Tuple[str, str]] = {
    "rlr_monthly": (RLR_MONTHLY_URL, "monthly"),
    "rlr_annual": (RLR_ANNUAL_URL, "annual"),
    "metric_monthly": (METRIC_MONTHLY_URL, "monthly"),
}
#: Mean value of a period with no data.
MISSING = -99999
#: Bits of ``flag``.
FLAG_ATTENTION = 1
FLAG_MTL = 2

STATION_COLUMNS = (
    "station_id",
    "latitude",
    "longitude",
    "station_name",
    "coastline_code",
    "station_code",
    "flag_for_attention",
)

DESCRIPTIONS: Dict[str, Dict[str, str]] = {
    "time": {"long_name": "start of the averaging period (calendar month or year), UTC"},
    "station_index": {"long_name": "row of this value's station on the station dimension"},
    "sea_level": {
        "units": "mm",
        "long_name": "mean sea level over the period, above the station's datum",
        "comment": "RLR groups: Revised Local Reference datum, ~7000 mm below MSL. "
        "metric_monthly: the authority's datum, not continuous in time.",
    },
    "missing_days": {"long_name": "days missing from the monthly mean, as published"},
    "incomplete_year": {
        "long_name": "1 if a month, or more than 30 days, is missing from the annual mean"
    },
    "flag": {
        "long_name": "PSMSL value flags",
        "flag_masks": "1 2",
        "flag_meanings": "flagged_for_attention mean_tide_level_value",
    },
    "station_id": {"long_name": "PSMSL station id"},
    "station_name": {"long_name": "PSMSL station name"},
    "latitude": {"units": "degrees_north"},
    "longitude": {"units": "degrees_east"},
    "coastline_code": {"long_name": "PSMSL coastline code"},
    "station_code": {"long_name": "PSMSL station code within the coastline"},
    "flag_for_attention": {
        "long_name": "1 if the station's documentation should be consulted before use"
    },
    "documentation": {"long_name": "PSMSL station documentation (docu/<id>.txt)"},
    "authority_documentation": {
        "long_name": "supplying authority's documentation (docu/<id>_auth.txt)"
    },
    "day_date": {"long_name": "start of the period of this index row's values"},
    "day_start": {"long_name": "first row of this period on the observation dimension"},
    "day_count": {"long_name": "rows of this period on the observation dimension"},
}

STORE_ATTRS = {
    "title": "PSMSL monthly and annual mean sea level from tide gauges",
    "source": BASE_URL,
    "institution": "Permanent Service for Mean Sea Level (PSMSL), National Oceanography Centre",
    "references": (
        "Holgate et al. (2013), New Data Systems and Products at the Permanent Service "
        "for Mean Sea Level, J. Coastal Res. 29(3), 493-504, "
        "doi:10.2112/JCOASTRES-D-12-00175.1; Permanent Service for Mean Sea Level "
        "(PSMSL), <year>, 'Tide Gauge Data', Retrieved <extracted date> from "
        "http://www.psmsl.org/data/obtaining/"
    ),
    "license": (
        "Provided free of charge by the PSMSL; cite Holgate et al. (2013) and the data "
        "set with its extraction date. Some suppliers keep copyright of their stations "
        "(e.g. SANHO for the South African gauges: permission must be requested); see "
        "each station's documentation variable."
    ),
}


def decimal_year_to_month(values: np.ndarray) -> np.ndarray:
    """Month starts from PSMSL's mid-month decimal years (``1807.0417`` is January)."""
    values = np.asarray(values, dtype="float64")
    years = np.floor(values).astype("int64")
    months = np.floor((values - years) * 12).astype("int64")
    stamps = (years - 1970) * 12 + months
    return stamps.astype("datetime64[M]").astype("datetime64[ns]")


def parse_flag(texts: pd.Series) -> np.ndarray:
    """``flag`` bits from the three-digit flags: ``001`` attention, ``010`` MTL."""
    texts = texts.astype(str).str.strip().str.zfill(3)
    attention = (texts.str[2] == "1").to_numpy()
    mtl = (texts.str[1] == "1").to_numpy()
    return (attention * FLAG_ATTENTION + mtl * FLAG_MTL).astype("uint8")


def read_data(raw: bytes, cadence: str) -> pd.DataFrame:
    """One station's data file.

    Args:
        raw: The file's bytes.
        cadence: ``"monthly"`` or ``"annual"``.

    Returns:
        ``time``, ``sea_level`` (int32 mm) and, monthly, ``missing_days`` (int16) or,
        annual, ``incomplete_year`` (uint8), and ``flag`` (uint8); periods without a value
        dropped.
    """
    frame = pd.read_csv(
        io.BytesIO(raw),
        sep=";",
        header=None,
        names=["when", "sea_level", "third", "flag"],
        dtype={"when": "float64", "sea_level": "int64", "third": str, "flag": str},
        skipinitialspace=True,
    )
    frame = frame[frame["sea_level"] != MISSING]
    out = pd.DataFrame({"sea_level": frame["sea_level"].to_numpy("int32")})
    if cadence == "monthly":
        out.insert(0, "time", decimal_year_to_month(frame["when"].to_numpy()))
        out["missing_days"] = pd.to_numeric(frame["third"].str.strip()).to_numpy("int16")
    else:
        years = frame["when"].to_numpy("int64")
        out.insert(0, "time", ((years - 1970).astype("datetime64[Y]")).astype("datetime64[ns]"))
        out["incomplete_year"] = (frame["third"].str.strip() == "Y").to_numpy("uint8")
    out["flag"] = parse_flag(frame["flag"])
    return out


def read_filelist(raw: bytes) -> pd.DataFrame:
    """``filelist.txt`` as the station table, in file order."""
    frame = pd.read_csv(
        io.BytesIO(raw),
        sep=";",
        header=None,
        names=list(STATION_COLUMNS),
        dtype=str,
        skipinitialspace=True,
    )
    frame = frame.apply(lambda c: c.str.strip())
    return pd.DataFrame(
        {
            "station_id": frame["station_id"].astype("int32"),
            "latitude": frame["latitude"].astype("float64"),
            "longitude": frame["longitude"].astype("float64"),
            "station_name": frame["station_name"],
            "coastline_code": frame["coastline_code"],
            "station_code": frame["station_code"],
            "flag_for_attention": (frame["flag_for_attention"] == "Y").astype("uint8"),
        }
    )


def read_zip(path: str | pathlib.Path, cadence: str) -> Tuple[str, pd.DataFrame, pd.DataFrame]:
    """A PSMSL zip as its release date, station table and values.

    Returns:
        The "extracted from database" date (``YYYY-MM-DD``), the stations (with their
        documentation) and every value, with ``station_index`` the station's row, ordered by
        time, then station.
    """
    with zipfile.ZipFile(path) as archive:
        names = {pathlib.PurePosixPath(n).name: n for n in archive.namelist()}
        # Members by path below the zip's top directory: "data/1.rlrdata".
        members = {n.split("/", 1)[1]: n for n in archive.namelist() if "/" in n}
        extracted = archive.read(names["extracted_from_database"]).decode().strip()
        release = pd.Timestamp(extracted).strftime("%Y-%m-%d")
        stations = read_filelist(archive.read(names["filelist.txt"]))

        def text(key: str) -> str:
            member = members.get(key)
            if member is None:
                return ""
            return archive.read(member).decode("utf-8", errors="replace").strip()

        stations["documentation"] = [text(f"docu/{i}.txt") for i in stations["station_id"]]
        stations["authority_documentation"] = [
            text(f"docu/{i}_auth.txt") for i in stations["station_id"]
        ]
        frames = []
        for index, station in enumerate(stations["station_id"]):
            key = next(
                (k for k in (f"data/{station}.rlrdata", f"data/{station}.metdata") if k in members),
                None,
            )
            if key is None:
                logger.warning(f"psmsl: station {station} has no data file in {path}")
                continue
            rows = read_data(archive.read(members[key]), cadence)
            rows.insert(1, "station_index", np.full(len(rows), index, dtype="int32"))
            frames.append(rows)
    values = pd.concat(frames, ignore_index=True)
    values = values.sort_values(["time", "station_index"], kind="stable").reset_index(drop=True)
    return release, stations, values


def to_dataset(stations: pd.DataFrame, values: pd.DataFrame, release: str) -> xr.Dataset:
    """A product in the store's layout: ``observation``, ``station`` and ``day``."""
    obs = "observation"
    times = values["time"].to_numpy("datetime64[ns]")
    dates, first, counts = np.unique(times, return_index=True, return_counts=True)
    data = {name: (obs, values[name].to_numpy()) for name in values.columns}
    for column in stations.columns:
        series = stations[column]
        data[column] = ("station", series.to_numpy(str if series.dtype == object else None))
    data.update(
        day_date=("day", dates),
        day_start=("day", first.astype("int64")),
        day_count=("day", counts.astype("int64")),
    )
    ds = xr.Dataset(data)
    for name, attrs in DESCRIPTIONS.items():
        if name in ds:
            ds[name].attrs.update(attrs)
    ds.attrs.update(STORE_ATTRS, release=release)
    return ds


class PSMSLProvider(BaseProvider):
    """The whole PSMSL holding, every group, into ``bkr/obs/psmsl.icechunk``.

    The partition timestamp is ignored: a run takes whatever release PSMSL serves now.

    Args:
        config: The configuration; defaults to the process-wide one.
        groups: The groups to write; defaults to every one in :data:`GROUPS`.
    """

    name = "psmsl"
    append_dim = "observation"
    store_prefix = STORE_PREFIX
    #: Written by :func:`multidim.append_partition`, under the names it gives them.
    names_in_writer = True

    def __init__(self, config=None, groups: List[str] | None = None):
        """A provider writing ``groups``."""
        super().__init__(config=config)
        self.groups = list(groups) if groups is not None else list(GROUPS)

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Every desired timestamp until each group holds a release, then none."""
        repo = self.get_icechunk_repo()
        if all(multidim.ledger(repo, group) for group in self.groups):
            return []
        return list(desired)

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the zips of the groups not written yet.

        Raises:
            RuntimeError: A zip could not be downloaded.
        """
        repo = self.get_icechunk_repo()
        temp_dir = pathlib.Path(temp_dir or self.config.data_dir / "psmsl")
        paths = []
        for group in self.groups:
            if multidim.ledger(repo, group):
                continue
            url = GROUPS[group][0]
            dest = temp_dir / f"{group}.zip"
            if download_one(url, dest, retries=5, backoff=10.0, overwrite=True) is None:
                raise RuntimeError(f"psmsl: could not download {url}")
            paths.append(str(dest))
        return paths

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Name each zip by its group; they are read one at a time when written."""
        return xr.Dataset(attrs={"psmsl_inputs": [str(p) for p in input_files]})

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Write each downloaded group whole, with its release in the ledger.

        Returns:
            True if any group was written.
        """
        wrote = False
        for path in processed.attrs["psmsl_inputs"]:
            group = pathlib.Path(path).stem
            release, stations, values = read_zip(path, GROUPS[group][1])
            held = multidim.ledger(repo, group)
            if held:
                logger.warning(
                    f"psmsl: {group} holds release {sorted(held)}; delete the group to "
                    f"take release {release}"
                )
                continue
            logger.info(
                f"psmsl: {group} release {release}: {len(values)} value(s) from "
                f"{len(stations)} station(s)"
            )
            ds = to_dataset(stations, values, release)
            wrote |= multidim.append_partition(
                repo, ds, release, label=f"psmsl/{group}", group=group
            )
        return wrote


def open_psmsl(
    start,
    end,
    group: str = "rlr_monthly",
    bbox: tuple[float, float, float, float] | None = None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """Values of periods starting between two times, with their stations, as one table.

    Only the periods asked for are read, through the ``day`` index.

    Args:
        start: First period start, UTC, inclusive.
        end: Last period start, UTC, exclusive.
        group: One of :data:`GROUPS`.
        bbox: Keep only stations inside ``(west, south, east, north)``, degrees.
        repo: The store; defaults to :data:`STORE_PREFIX` under the configured bucket.

    Returns:
        A dataset on ``observation`` with the group's values and each value's
        ``station_id``, ``station_name``, ``latitude``, ``longitude`` and
        ``flag_for_attention``, ordered by time, then station.
    """
    if repo is None:
        from planetary_datasets.config import get_config

        repo = get_config().icechunk_repo(STORE_PREFIX)
    start, end = naive_utc(pd.Timestamp(start)), naive_utc(pd.Timestamp(end))
    session = repo.readonly_session("main")
    node = zarr.open_group(session.store, path=group, mode="r")
    store = xr.open_zarr(session.store, group=group, consolidated=False)
    days = store["day_date"].values
    wanted = (days >= np.datetime64(start, "ns")) & (days < np.datetime64(end, "ns"))
    first = np.asarray(node["day_start"][:])[wanted]
    count = np.asarray(node["day_count"][:])[wanted]
    rows = np.concatenate(
        [np.arange(a, a + n, dtype="int64") for a, n in zip(first, count)]
        or [np.array([], "int64")]
    )
    names = [n for n, v in store.data_vars.items() if v.dims == ("observation",)]
    obs = store[names]
    obs = obs.isel(observation=rows).load() if rows.size else obs.isel(observation=slice(0, 0))
    stations = store[
        ["station_id", "station_name", "latitude", "longitude", "flag_for_attention"]
    ].load()
    index = obs["station_index"].values.astype("int64")
    if bbox is not None:
        west, south, east, north = bbox
        lat, lon = stations["latitude"].values[index], stations["longitude"].values[index]
        keep = (lat >= south) & (lat <= north) & (lon >= west) & (lon <= east)
        obs = obs.isel(observation=np.flatnonzero(keep))
        index = index[keep]
    attrs = stations.isel(station=index).rename(station="observation")
    return xr.merge([obs.drop_vars("station_index"), attrs], combine_attrs="override")


__all__ = [
    "GROUPS",
    "PSMSLProvider",
    "STORE_PREFIX",
    "decimal_year_to_month",
    "open_psmsl",
    "parse_flag",
    "read_data",
    "read_filelist",
    "read_zip",
    "to_dataset",
]
