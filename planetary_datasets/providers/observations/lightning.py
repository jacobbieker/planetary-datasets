r"""Ground-based lightning detection networks whose data may be redistributed.

One store per network, each copied as published:

=========================================  ==========  =====================================
store                                      from        what
=========================================  ==========  =====================================
``bkr/obs/lightning_dmi.icechunk``         2002-06-30  DMI (Denmark): located strokes, CC BY 4.0
``bkr/obs/lightning_smhi.icechunk``        2012-01-01  SMHI (Sweden): located strokes with the
                                                       full ALDF solution, CC BY 4.0
``bkr/obs/lightning_fmi.icechunk``         1998-01-01  FMI (Finland): located strokes, CC BY 4.0
``bkr/obs/lightning_nldn_tiles.icechunk``  1987-01-01  NOAA NCEI summary of the Vaisala NLDN:
                                                       daily cloud-to-ground flashes per 0.1°
                                                       tile (the raw strokes are not public)
``bkr/obs/lightning_eccc.icechunk``        live        ECCC (Canada, CLDN): total flash
                                                       density on a 0.0335° x 0.023° grid,
                                                       every 10 minutes; the server keeps
                                                       about 30 days, so only from the lane's
                                                       start
=========================================  ==========  =====================================

The stroke and tile stores are lists: rows appended along ``stroke`` (``tile``), each with
its ``time``, ``latitude`` and ``longitude``, one partition (a UTC day; a month for the
tiles) per commit, recorded in the store's ledger. The ECCC grid is appended along
``time``.

Satellite lightning is elsewhere: GOES GLM in
:mod:`planetary_datasets.providers.goes_l2_points` and the MTG Lightning Imager in
:mod:`planetary_datasets.providers.eumetsat.mtg_li`. Networks without an open licence
(WWLLN, Blitzortung, ENTLN, GLD360, EUCLID, ATDnet, the raw NLDN, KNMI's) are not copied.
"""

from __future__ import annotations

import io
import json
import pathlib
import re
import time
from typing import Any, Dict, List

import icechunk
import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common import multidim
from planetary_datasets.common.download import read_bytes
from planetary_datasets.providers.observations._points import naive_utc

STROKE_DIM = "stroke"
TILE_DIM = "tile"

DMI_URL = "https://opendataapi.dmi.dk/v2/lightningdata/collections/observation/items"
#: Rows per DMI page. A busy day is a few thousand; paging follows ``next`` regardless.
DMI_PAGE = 100_000
SMHI_URL = (
    "https://opendata-download-lightning.smhi.se/api/version/latest/"
    "year/{year}/month/{month}/day/{day}/data.json"
)
FMI_URL = (
    "https://opendata.fmi.fi/wfs?service=WFS&version=2.0.0&request=getFeature"
    "&storedquery_id=fmi::observations::lightning::multipointcoverage"
    "&starttime={start}&endtime={end}"
)
#: FMI now and then answers a day that has strokes with none; an empty day is asked for
#: this many times, this many seconds apart, before it is believed.
FMI_EMPTY_TRIES = 3
FMI_EMPTY_PAUSE = 10.0
NLDN_URL = "s3://noaa-swdi-pds/nldn-tiles-{stamp}.csv"
#: The first month NCEI publishes as a file of its own; earlier ones are in yearly files.
NLDN_FIRST_MONTHLY = pd.Timestamp("2021-01-01")
ECCC_URL = "https://dd.weather.gc.ca/{day}/WXO-DD/lightning/{stamp}_MSC_Lightning_2.5km.tif"
#: How far back the ECCC server keeps files; older partitions are not asked for.
ECCC_RETENTION = pd.Timedelta(days=30)

STROKE_TYPES = {
    "flag_values": [0, 1, 2],
    "flag_meanings": "cloud_to_ground_negative cloud_to_ground_positive cloud_to_cloud",
}


class LightningSourceError(RuntimeError):
    """A network's archive answered with something other than data or its absence."""


def _get(url: str, **kwargs) -> bytes | None:
    """The body at ``url``; None when it does not exist (404)."""
    return read_bytes(url, retries=5, backoff=5.0, **kwargs)


def _rows_dataset(frame: pd.DataFrame, dim: str, attrs: Dict[str, Dict[str, Any]]) -> xr.Dataset:
    """``frame``'s columns as variables along ``dim``, ordered by time."""
    frame = frame.sort_values("time", kind="stable").reset_index(drop=True)
    return xr.Dataset(
        {name: ((dim,), frame[name].to_numpy(), attrs.get(name, {})) for name in frame.columns}
    )


# ----------------------------------------------------------------------------- parsers


def parse_dmi(pages: List[bytes]) -> pd.DataFrame:
    """DMI GeoJSON pages as one row per stroke."""
    rows = []
    for page in pages:
        for feature in json.loads(page).get("features", []):
            lon, lat = feature["geometry"]["coordinates"][:2]
            p = feature["properties"]
            rows.append(
                (
                    p["observed"],
                    lat,
                    lon,
                    p.get("type"),
                    p.get("amp"),
                    p.get("strokes"),
                    p.get("sensors") or "",
                    p.get("created"),
                )
            )
    frame = pd.DataFrame(
        rows,
        columns=[
            "time",
            "latitude",
            "longitude",
            "stroke_type",
            "peak_current",
            "strokes",
            "sensors",
            "created",
        ],
    )
    out = pd.DataFrame(
        {
            "time": _utc(frame["time"]),
            "latitude": frame["latitude"].astype("float64"),
            "longitude": frame["longitude"].astype("float64"),
            "stroke_type": frame["stroke_type"].fillna(-1).astype("int8"),
            "peak_current": frame["peak_current"].astype("float32"),
            "strokes": frame["strokes"].fillna(-1).astype("int16"),
            "number_of_sensors": frame["sensors"].map(_count_sensors).astype("int16"),
            "sensors": frame["sensors"].astype(str).to_numpy(dtype=object),
            "created": _utc(frame["created"]),
        }
    )
    return out


def _count_sensors(sensors: str) -> int:
    return len([s for s in str(sensors).split(",") if s.strip()])


def _utc(values: pd.Series) -> pd.Series:
    stamps = pd.to_datetime(values, utc=True, format="ISO8601")
    return stamps.dt.tz_localize(None).astype("datetime64[ns]")


#: SMHI's per-stroke fields after the time parts, and the dtypes they are stored in.
SMHI_FIELDS = {
    "lat": ("latitude", "float64"),
    "lon": ("longitude", "float64"),
    "peakCurrent": ("peak_current", "float32"),
    "multiplicity": ("multiplicity", "int16"),
    "numberOfSensors": ("number_of_sensors", "int16"),
    "degreesOfFreedom": ("degrees_of_freedom", "int16"),
    "ellipseAngle": ("ellipse_angle", "float32"),
    "semiMajorAxis": ("semi_major_axis", "float32"),
    "semiMinorAxis": ("semi_minor_axis", "float32"),
    "chiSquareValue": ("chi_square", "float32"),
    "riseTime": ("rise_time", "float32"),
    "peakToZeroTime": ("peak_to_zero_time", "float32"),
    "maxRateOfRise": ("max_rate_of_rise", "float32"),
    "cloudIndicator": ("cloud_indicator", "int8"),
    "angleIndicator": ("angle_indicator", "int8"),
    "signalIndicator": ("signal_indicator", "int8"),
    "timingIndicator": ("timing_indicator", "int8"),
    "version": ("version", "int8"),
}
_TIME_PARTS = ("year", "month", "day", "hours", "minutes", "seconds", "nanoseconds")


def parse_smhi(raw: bytes) -> pd.DataFrame:
    """An SMHI day file as one row per stroke, times to the nanosecond."""
    frame = pd.DataFrame(json.loads(raw).get("values", []))
    columns = ["time"] + [name for name, _ in SMHI_FIELDS.values()]
    if frame.empty:
        return pd.DataFrame({c: pd.Series(dtype=_smhi_dtype(c)) for c in columns})
    missing = [p for p in _TIME_PARTS if p not in frame]
    if missing:
        raise LightningSourceError(f"SMHI rows lack {missing}")
    seconds = pd.to_datetime(
        frame[["year", "month", "day", "hours", "minutes", "seconds"]].rename(
            columns={"hours": "hour", "minutes": "minute", "seconds": "second"}
        )
    )
    out = pd.DataFrame({"time": seconds + pd.to_timedelta(frame["nanoseconds"], unit="ns")})
    for source, (name, dtype) in SMHI_FIELDS.items():
        values = frame[source] if source in frame else np.nan
        if np.dtype(dtype).kind == "i":
            out[name] = pd.Series(values, index=frame.index).fillna(-1).astype(dtype)
        else:
            out[name] = pd.Series(values, index=frame.index).astype(dtype)
    out["time"] = out["time"].astype("datetime64[ns]")
    return out


def _smhi_dtype(column: str) -> str:
    if column == "time":
        return "datetime64[ns]"
    return next(dtype for name, dtype in SMHI_FIELDS.values() if name == column)


FMI_FIELDS = {
    "multiplicity": "int16",
    "peak_current": "float32",
    "cloud_indicator": "int8",
    "ellipse_major": "float32",
}


def parse_fmi(raw: bytes) -> pd.DataFrame:
    """An FMI WFS multipoint coverage as one row per stroke.

    Raises:
        LightningSourceError: The service answered with an exception report, or its
            fields are not the ones expected.
    """
    text = raw.decode("utf-8", "replace")
    if "ExceptionReport" in text:
        reasons = re.findall(r"<ExceptionText>([^<]*)</ExceptionText>", text)
        raise LightningSourceError(f"FMI: {'; '.join(reasons)}")
    names = re.findall(r'<swe:field name="([^"]+)"', text)
    positions = re.search(r"<gmlcov:positions>(.*?)</gmlcov:positions>", text, re.S)
    values = re.search(
        r"<gml:doubleOrNilReasonTupleList>(.*?)</gml:doubleOrNilReasonTupleList>", text, re.S
    )
    columns = ["time", "latitude", "longitude", *FMI_FIELDS]
    if positions is None or values is None:
        return pd.DataFrame({c: pd.Series(dtype=_fmi_dtype(c)) for c in columns})
    if names != list(FMI_FIELDS):
        raise LightningSourceError(f"FMI fields are {names}, expected {list(FMI_FIELDS)}")
    where = np.array(positions.group(1).split(), dtype="float64").reshape(-1, 3)
    data = np.array(
        [np.nan if v == "NaN" else float(v) for v in values.group(1).split()], dtype="float64"
    ).reshape(-1, len(FMI_FIELDS))
    if len(where) != len(data):
        raise LightningSourceError(f"FMI: {len(where)} positions for {len(data)} value rows")
    out = pd.DataFrame(
        {
            "time": pd.to_datetime(where[:, 2].astype("int64"), unit="s").astype("datetime64[ns]"),
            "latitude": where[:, 0],
            "longitude": where[:, 1],
        }
    )
    for i, (name, dtype) in enumerate(FMI_FIELDS.items()):
        column = pd.Series(data[:, i])
        out[name] = column.fillna(-1).astype(dtype) if np.dtype(dtype).kind == "i" else column
        out[name] = out[name].astype(dtype)
    return out


def _fmi_dtype(column: str) -> str:
    if column == "time":
        return "datetime64[ns]"
    return FMI_FIELDS.get(column, "float64")


def parse_nldn(raw: bytes) -> pd.DataFrame:
    """An NCEI NLDN tile summary as one row per day and tile."""
    frame = pd.read_csv(
        io.BytesIO(raw),
        comment="#",
        header=None,
        names=["day", "longitude", "latitude", "total_count"],
        dtype={"day": str},
    )
    frame = frame[frame["day"].str.fullmatch(r"\d{8}")]
    return pd.DataFrame(
        {
            "time": pd.to_datetime(frame["day"], format="%Y%m%d").astype("datetime64[ns]"),
            "latitude": frame["latitude"].astype("float32"),
            "longitude": frame["longitude"].astype("float32"),
            "total_count": frame["total_count"].astype("int32"),
        }
    ).reset_index(drop=True)


# ----------------------------------------------------------------------------- lists


class LightningListProvider(BaseProvider):
    """A network's rows of one partition appended to its store, with its ledger entry.

    Subclasses set :attr:`first`, :attr:`period` and :attr:`settle` and implement
    :meth:`read`.
    """

    append_dim = STROKE_DIM
    #: Written by :func:`multidim.append_partition`, under the names given here.
    names_in_writer = True
    first: str
    #: ``"D"`` (UTC days) or ``"MS"`` (months).
    period: str = "D"
    settle: pd.Timedelta = pd.Timedelta(hours=6)
    attrs: Dict[str, Dict[str, Any]] = {}
    title: str = ""

    def label(self, it) -> str:
        """The ledger name of the partition starting at ``it``."""
        return f"{naive_utc(it):%Y-%m}" if self.period == "MS" else f"{naive_utc(it):%Y-%m-%d}"

    def window(self, it) -> tuple[pd.Timestamp, pd.Timestamp]:
        """The partition's ``[start, end)``."""
        start = naive_utc(it).normalize()
        if self.period == "MS":
            start = start.replace(day=1)
            return start, start + pd.offsets.MonthBegin(1)
        return start, start + pd.Timedelta(days=1)

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Partitions not in the ledger."""
        done = multidim.ledger(self.get_icechunk_repo())
        return [it for it in desired if self.label(it) not in done]

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The partition's label once it has settled; nothing is downloaded here."""
        start, end = self.window(it)
        if end <= pd.Timestamp(self.first):
            return []
        now = pd.Timestamp.now(tz="UTC").tz_localize(None)
        if end + self.settle > now:
            logger.debug(f"{self.name}: {self.label(it)} has not settled yet")
            return []
        return [self.label(it)]

    def read(self, start: pd.Timestamp, end: pd.Timestamp) -> pd.DataFrame:
        """The rows of ``[start, end)``, with ``time``, ``latitude`` and ``longitude``."""
        raise NotImplementedError

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """The partition's rows along :attr:`append_dim`, rows outside it dropped."""
        start, end = self.window(it)
        frame = self.read(start, end)
        outside = (frame["time"] < start) | (frame["time"] >= end)
        if outside.any():
            logger.debug(f"{self.name}: {int(outside.sum())} row(s) outside {self.label(it)}")
            frame = frame[~outside]
        ds = _rows_dataset(frame, self.append_dim, self.attrs)
        ds.attrs["lightning_partition"] = self.label(it)
        logger.info(f"{self.name}: {len(frame):,} row(s) for {self.label(it)}")
        return ds

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append the rows with the ledger entry; ledger a partition with none.

        A partition with no rows before the store holds any is not recorded, as there is
        no store to record it in yet; it is read again next time, which costs one request.
        """
        label = processed.attrs["lightning_partition"]
        if processed.sizes.get(self.append_dim, 0) == 0:
            if multidim.ledger(repo):
                multidim.mark_written(repo, label, label=self.name)
            return False
        # Attributes are written when the store is created, and not after.
        ds = processed.copy()
        ds.attrs = {"title": self.title, "source": self.source_description()}
        return multidim.append_partition(
            repo, ds, label, label=self.name, keep_dtypes=list(ds.data_vars)
        )

    def source_description(self) -> str:
        """Where the rows come from, for the store's attributes."""
        return ""


class DmiLightningProvider(LightningListProvider):
    """DMI's located strokes over Denmark and around, a UTC day at a time."""

    name = "lightning_dmi"
    store_prefix = "bkr/obs/lightning_dmi.icechunk"
    first = "2002-06-30"
    title = "DMI lightning: located strokes over Denmark and the surrounding area"
    attrs = {
        "latitude": {"units": "degrees_north"},
        "longitude": {"units": "degrees_east"},
        "stroke_type": {"long_name": "type of stroke", **STROKE_TYPES},
        "peak_current": {"units": "kA", "long_name": "peak current, signed"},
        "strokes": {"long_name": "number of strokes"},
        "number_of_sensors": {"long_name": "sensors that detected it"},
        "sensors": {"long_name": "ids of the sensors that detected it, comma-separated"},
        "created": {"long_name": "when DMI recorded it"},
    }

    def source_description(self) -> str:
        """The API and licence."""
        return f"{DMI_URL} (CC BY 4.0, Danish Meteorological Institute)"

    def read(self, start, end) -> pd.DataFrame:
        """Every page of the day's strokes."""
        stamp = "%Y-%m-%dT%H:%M:%SZ"
        url = f"{DMI_URL}?datetime={start:{stamp}}/{end - pd.Timedelta(seconds=1):{stamp}}"
        url += f"&limit={DMI_PAGE}"
        pages = []
        while url:
            raw = _get(url)
            if raw is None:
                raise LightningSourceError(f"DMI: no answer for {url}")
            pages.append(raw)
            page = json.loads(raw)
            url = None
            if page.get("numberReturned", 0) > 0:
                url = next((x["href"] for x in page.get("links", []) if x["rel"] == "next"), None)
        return parse_dmi(pages)


class SmhiLightningProvider(LightningListProvider):
    """SMHI's located strokes over Sweden and around, a UTC day at a time."""

    name = "lightning_smhi"
    store_prefix = "bkr/obs/lightning_smhi.icechunk"
    first = "2012-01-01"
    title = "SMHI lightning: located strokes over Sweden and the surrounding area"
    attrs = {
        "latitude": {"units": "degrees_north"},
        "longitude": {"units": "degrees_east"},
        "peak_current": {"units": "kA", "long_name": "peak current, signed"},
        "multiplicity": {"long_name": "strokes in the flash (0 for cloud discharges)"},
        "number_of_sensors": {"long_name": "sensors in the solution"},
        "degrees_of_freedom": {"long_name": "degrees of freedom of the solution"},
        "ellipse_angle": {"units": "degree", "long_name": "error ellipse orientation"},
        "semi_major_axis": {"units": "km", "long_name": "error ellipse semi-major axis"},
        "semi_minor_axis": {"units": "km", "long_name": "error ellipse semi-minor axis"},
        "chi_square": {"long_name": "chi-square of the solution"},
        "rise_time": {"units": "us", "long_name": "waveform rise time"},
        "peak_to_zero_time": {"units": "us", "long_name": "waveform peak-to-zero time"},
        "max_rate_of_rise": {"units": "kA us-1", "long_name": "maximum rate of rise"},
        "cloud_indicator": {"long_name": "1 for a cloud discharge, 0 for cloud-to-ground"},
    }

    def source_description(self) -> str:
        """The API and licence."""
        return "https://opendata-download-lightning.smhi.se (CC BY 4.0, SMHI)"

    def read(self, start, end) -> pd.DataFrame:
        """The day's file; a day not in the archive has no rows."""
        raw = _get(SMHI_URL.format(year=start.year, month=start.month, day=start.day))
        return parse_smhi(raw) if raw is not None else parse_smhi(b"{}")


class FmiLightningProvider(LightningListProvider):
    """FMI's located strokes over Finland and around, a UTC day at a time."""

    name = "lightning_fmi"
    store_prefix = "bkr/obs/lightning_fmi.icechunk"
    first = "1998-01-01"
    title = "FMI lightning: located strokes over Finland and the surrounding area"
    attrs = {
        "latitude": {"units": "degrees_north"},
        "longitude": {"units": "degrees_east"},
        "multiplicity": {"long_name": "strokes in the flash"},
        "peak_current": {"units": "kA", "long_name": "peak current, signed"},
        "cloud_indicator": {"long_name": "1 for a cloud discharge, 0 for cloud-to-ground"},
        "ellipse_major": {"units": "km", "long_name": "error ellipse semi-major axis"},
    }

    def source_description(self) -> str:
        """The service and licence."""
        return "https://opendata.fmi.fi/wfs (CC BY 4.0, Finnish Meteorological Institute)"

    def read(self, start, end) -> pd.DataFrame:
        """The day's strokes from the WFS."""
        stamp = "%Y-%m-%dT%H:%M:%SZ"
        url = FMI_URL.format(start=f"{start:{stamp}}", end=f"{end:{stamp}}")
        for attempt in range(1, FMI_EMPTY_TRIES + 1):
            raw = _get(url)
            if raw is None:
                raise LightningSourceError(f"FMI: no answer for {url}")
            frame = parse_fmi(raw)
            if len(frame) or attempt == FMI_EMPTY_TRIES:
                break
            time.sleep(FMI_EMPTY_PAUSE)
        # The service's end time is inclusive.
        return frame[frame["time"] < end]


class NldnTilesProvider(LightningListProvider):
    """NCEI's daily NLDN cloud-to-ground flash counts per 0.1° tile, a month at a time."""

    name = "lightning_nldn_tiles"
    store_prefix = "bkr/obs/lightning_nldn_tiles.icechunk"
    append_dim = TILE_DIM
    first = "1987-01-01"
    period = "MS"
    #: NCEI adds a month's last days within about a week of its end.
    settle = pd.Timedelta(days=15)
    title = "NLDN lightning tiles: daily cloud-to-ground flashes per 0.1 degree tile"
    attrs = {
        "time": {"long_name": "UTC day"},
        "latitude": {"units": "degrees_north", "long_name": "tile centre"},
        "longitude": {"units": "degrees_east", "long_name": "tile centre"},
        "total_count": {"long_name": "cloud-to-ground flashes in the tile that day"},
    }

    def __init__(self, config=None):
        """A provider caching the last yearly file it read."""
        super().__init__(config=config)
        self._year: tuple[int, pd.DataFrame] | None = None

    def source_description(self) -> str:
        """The bucket, and whose network it is."""
        return (
            "s3://noaa-swdi-pds/nldn-tiles-*.csv, NOAA NCEI Severe Weather Data Inventory; "
            "lightning data from the Vaisala National Lightning Detection Network"
        )

    def read(self, start, end) -> pd.DataFrame:
        """The month's rows: from its own file from 2021, else from the year's."""
        if start >= NLDN_FIRST_MONTHLY:
            raw = _get(NLDN_URL.format(stamp=f"{start:%Y%m}"), storage_options={"anon": True})
            return parse_nldn(raw) if raw is not None else parse_nldn(b"")
        if self._year is None or self._year[0] != start.year:
            raw = _get(NLDN_URL.format(stamp=f"{start:%Y}"), storage_options={"anon": True})
            self._year = (start.year, parse_nldn(raw) if raw is not None else parse_nldn(b""))
        year = self._year[1]
        return year[(year["time"] >= start) & (year["time"] < end)]


# ----------------------------------------------------------------------------- ECCC grid


class EcccLightningProvider(BaseProvider):
    """ECCC's 10-minute total flash density grid over Canada, an hour at a time.

    The server keeps about 30 days, so a partition older than that is not asked for.
    """

    name = "lightning_eccc"
    store_prefix = "bkr/obs/lightning_eccc.icechunk"
    append_dim = "time"

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The hour's six file URLs, once the hour is over and while the server has them."""
        start = naive_utc(it).floor("h")
        now = pd.Timestamp.now(tz="UTC").tz_localize(None)
        if start + pd.Timedelta(minutes=70) > now or now - start > ECCC_RETENTION:
            return []
        return [
            ECCC_URL.format(day=f"{t:%Y%m%d}", stamp=f"{t:%Y%m%dT%H%MZ}")
            for t in pd.date_range(start, periods=6, freq="10min")
        ]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """The hour's grids along ``time``; a file the server lacks is left out.

        Raises:
            LightningSourceError: None of the hour's files exists.
        """
        grids = []
        for url in input_files:
            raw = _get(url)
            if raw is None:
                logger.warning(f"{self.name}: {url.rsplit('/', 1)[-1]} is not on the server")
                continue
            grids.append(read_eccc(raw, url.rsplit("/", 1)[-1]))
        if not grids:
            raise LightningSourceError(f"{self.name}: no file for {naive_utc(it):%Y-%m-%dT%H}")
        ds = xr.concat(grids, dim="time")
        ds.attrs = {
            "title": "ECCC MSC lightning: total flash density over Canada, 2.5 km, 10 minutes",
            "source": "https://dd.weather.gc.ca/ (ECCC Data Server End-Use Licence)",
        }
        return ds.chunk({"time": 6, "latitude": 917, "longitude": 1753})


_ECCC_STAMP = re.compile(r"(\d{8}T\d{4})Z_MSC_Lightning")


def read_eccc(raw: bytes, name: str) -> xr.Dataset:
    """One ECCC GeoTIFF as ``flash_density`` on ``latitude``/``longitude`` at its time."""
    import rioxarray

    found = _ECCC_STAMP.search(name)
    if found is None:
        raise LightningSourceError(f"{name}: no time in the name")
    when = pd.Timestamp(found.group(1))
    with rioxarray.open_rasterio(io.BytesIO(raw), masked=True) as src:
        grid = src.isel(band=0).load()
    da = xr.DataArray(
        grid.values.astype("float32")[np.newaxis],
        dims=("time", "latitude", "longitude"),
        coords={
            "time": [when.to_datetime64()],
            "latitude": grid["y"].values.astype("float64"),
            "longitude": grid["x"].values.astype("float64"),
        },
        attrs={
            "units": "km-2 min-1",
            "long_name": "lightning flash density, cloud-to-ground and intracloud",
        },
    )
    return da.to_dataset(name="flash_density")
