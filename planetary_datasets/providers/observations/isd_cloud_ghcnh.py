"""NOAA GHCNh cloud layers, ceiling and visibility, appended to the ``isd_cloud`` store.

GHCNh (Global Historical Climatology Network hourly) is NOAA/NCEI's successor to the ISD
archive; ``noaa-isd-pds`` stops at 2025-08. This provider appends GHCNh from 2025-09 into
the same ``bkr/obs/isd_cloud.icechunk`` store with the same variables, units and station
axis (the store's own), so the series continues unbroken.

Mapping (GHCNh documentation, "Sky Cover / Cloud Elements": these elements equal the ISD
``GA``/``GD``/``GF`` groups and the mandatory ceiling):

* ``sky_cover_N`` / ``sky_base_N``: ``sky_cover_layer_N`` / ``sky_cover_layer_baseht_N``;
  for reports that carry no discrete layers (US/Canada METAR) the summation layers
  ``sky_cover_summation_N`` / ``..._baseht_N`` (the ISD store holds those in ``GA`` too).
  The coverage code is the number after the colon (``BKN:07`` -> 7), oktas 0-8, 9 obscured,
  10 partial obscuration; only layers 1-4 exist in GHCNh (5-6 stay NaN).
* ``total_cover`` / ``opaque_cover``: first / second field of ``sky_condition``.
* ``ceiling``: ``ceiling_height`` (metres, 22000 unlimited); ``cavok``: 1 when its
  measurement code says ``Y`` or the report text (``REM``) contains CAVOK, else 0.
* ``visibility``: ``visibility`` in km, stored in metres (x1000, rounded).
* Quality codes 2, 3, 6, 7 (suspect/erroneous, legacy ISD codes) mask to NaN.
* Reports are binned to the UTC hour; the last report in the hour wins as a whole row.

Provenance: the ``source`` variable (uint8, fill 0) is 1 for every (time, station) cell
written from GHCNh and 0 elsewhere (NOAA ISD up to 2025-08-31). The dataset attributes
``ghcnh_*`` record the source, version note and appended range.

Station mapping: store station -> GHCNh id through the ICAO id (ISD ``isd-history.csv`` and
``ghcnh-station-list.csv``), within 10 km. When several ISD stations share an ICAO id the
one whose ISD record ends last (then the largest id) takes the GHCNh station; the others
get no GHCNh data. Stations without an ICAO match stay NaN.

Licence: NOAA public data (NCEI), attribution requested.
"""

from __future__ import annotations

import io
import pathlib
import threading
import time

import numpy as np
import pandas as pd
import requests
from loguru import logger

from planetary_datasets.providers.observations.base import (
    Station,
    existing_station_axis,
    partial_path,
)
from planetary_datasets.providers.observations.isd import ISD_HISTORY
from planetary_datasets.providers.observations.isd_cloud import (
    BAD_QUALITY,
    LICENSE,
    N_LAYERS,
    VARIABLES,
    ISDCloudProvider,
)

GHCNH = "https://www.ncei.noaa.gov/oa/global-historical-climatology-network/hourly"
STATION_LIST = f"{GHCNH}/doc/ghcnh-station-list.csv"
MAX_KM = 10.0
SOURCE = "source"
USER_AGENT = "planetary-datasets (isd_cloud GHCNh append)"
LAYERS = 4  # GHCNh reports up to four layers

_COLUMNS = [
    "DATE",
    "visibility",
    "visibility_Quality_Code",
    "ceiling_height",
    "ceiling_height_Measurement_Code",
    "ceiling_height_Quality_Code",
    "sky_condition",
    "sky_condition_Quality_Code",
    "REM",
    *(f"sky_cover_layer_{i}" for i in range(1, LAYERS + 1)),
    *(f"sky_cover_layer_baseht_{i}" for i in range(1, LAYERS + 1)),
    *(f"sky_cover_layer_{i}_Quality_Code" for i in range(1, LAYERS + 1)),
    *(f"sky_cover_summation_{i}" for i in range(1, LAYERS + 1)),
    *(f"sky_cover_summation_baseht_{i}" for i in range(1, LAYERS + 1)),
    *(f"sky_cover_summation_{i}_Quality_Code" for i in range(1, LAYERS + 1)),
]


def _num(values: pd.Series) -> pd.Series:
    return pd.to_numeric(values, errors="coerce")


def _bad(quality: pd.Series) -> pd.Series:
    """True where the (single character) quality code marks the value suspect or erroneous."""
    return quality.fillna("").str.strip().str[:1].isin(list(BAD_QUALITY))


def _layer_code(values: pd.Series, second: bool = False) -> pd.Series:
    """Coverage in oktas from ``FEW:02`` (layer) or ``BKN:07;07`` (summation) strings."""
    text = values.fillna("")
    if second:
        code = text.str.split(";").str[1]
    else:
        code = text.str.split(";").str[0].str.split(":").str[1]
    out = _num(code)
    return out.where(out <= 10)


def parse_ghcnh_text(text: str) -> pd.DataFrame:
    """Parse a GHCNh station-year ``.psv`` to the hourly ``isd_cloud`` frame plus ``source``."""
    raw = pd.read_csv(
        io.StringIO(text), sep="|", dtype=str, usecols=lambda c: c in _COLUMNS, low_memory=False
    )
    return parse_ghcnh(raw)


def parse_ghcnh_parquet(body: bytes) -> pd.DataFrame:
    """Parse a GHCNh station-year Parquet file (same columns as the ``.psv``)."""
    import pyarrow.parquet as pq

    names = pq.ParquetFile(io.BytesIO(body)).schema_arrow.names
    raw = pq.read_table(io.BytesIO(body), columns=[c for c in _COLUMNS if c in names]).to_pandas()
    return parse_ghcnh(raw.astype(object).where(raw.notna(), None))


def parse_ghcnh(raw: pd.DataFrame) -> pd.DataFrame:
    """GHCNh columns (strings) to the hourly ``isd_cloud`` frame plus ``source``."""
    if raw.empty:
        return pd.DataFrame(
            columns=[*VARIABLES, SOURCE], dtype="float64", index=pd.DatetimeIndex([], name="time")
        )
    for col in _COLUMNS:
        if col not in raw:
            raw[col] = np.nan
    stamp = pd.to_datetime(raw["DATE"], errors="coerce", utc=True).dt.tz_localize(None)
    raw = raw[stamp.notna()].assign(_t=stamp[stamp.notna()])
    raw = raw.sort_values("_t", kind="stable")
    raw = raw[~raw["_t"].dt.floor("h").duplicated(keep="last")]

    out = pd.DataFrame(index=pd.DatetimeIndex(raw["_t"].dt.floor("h"), name="time"))
    r = raw.reset_index(drop=True)
    has_layers = r["sky_cover_layer_1"].notna() | r["sky_cover_layer_2"].notna()
    for i in range(1, N_LAYERS + 1):
        if i > LAYERS:
            out[f"sky_cover_{i}"] = np.nan
            out[f"sky_base_{i}"] = np.nan
            continue
        layer = _layer_code(r[f"sky_cover_layer_{i}"]).where(
            ~_bad(r[f"sky_cover_layer_{i}_Quality_Code"])
        )
        layer_base = _num(r[f"sky_cover_layer_baseht_{i}"]).where(
            ~_bad(r[f"sky_cover_layer_{i}_Quality_Code"])
        )
        summ = r[f"sky_cover_summation_{i}"]
        summ_code = _layer_code(summ).fillna(_layer_code(summ, second=True))
        summ_bad = _bad(r[f"sky_cover_summation_{i}_Quality_Code"])
        summ_code = summ_code.where(~summ_bad)
        summ_base = _num(r[f"sky_cover_summation_baseht_{i}"]).where(~summ_bad)
        out[f"sky_cover_{i}"] = layer.where(has_layers, summ_code).to_numpy()
        out[f"sky_base_{i}"] = layer_base.where(has_layers, summ_base).to_numpy()

    cond = r["sky_condition"].fillna("").str.split(";", expand=True)
    cond = cond.reindex(columns=[0, 1, 2])
    cond_ok = ~_bad(r["sky_condition_Quality_Code"].fillna("").str.split(";").str[0])
    out["total_cover"] = _num(cond[0]).where(cond_ok).to_numpy()
    out["opaque_cover"] = _num(cond[1]).where(cond_ok).to_numpy()
    out["ceiling"] = (
        _num(r["ceiling_height"]).where(~_bad(r["ceiling_height_Quality_Code"])).to_numpy()
    )
    out["visibility"] = (
        (_num(r["visibility"]) * 1000.0).round().where(~_bad(r["visibility_Quality_Code"]))
    ).to_numpy()
    flag = r["ceiling_height_Measurement_Code"].fillna("").str.split(";").str[1]
    said = r["REM"].fillna("").str.contains(r"\bCAVOK\b", regex=True)
    out["cavok"] = ((flag.fillna("").str.strip() == "Y") | said).astype("float64").to_numpy()
    out[SOURCE] = 1.0
    return out[[*VARIABLES, SOURCE]]


def _haversine_km(lat1, lon1, lat2, lon2) -> float:
    p1, p2 = np.radians(lat1), np.radians(lat2)
    a = (
        np.sin((p2 - p1) / 2) ** 2
        + np.cos(p1) * np.cos(p2) * np.sin(np.radians(lon2 - lon1) / 2) ** 2
    )
    return float(12742.0 * np.arcsin(np.sqrt(a)))


def map_stations(history: pd.DataFrame, ghcnh: pd.DataFrame, ids: list[str]) -> dict[str, str]:
    """Store station id -> GHCNh station id, by ICAO within ``MAX_KM`` (see module docstring).

    Args:
        history: ``isd-history.csv`` frame (USAF, WBAN, ICAO, LAT, LON, END).
        ghcnh: ``ghcnh-station-list.csv`` frame (GHCN_ID, LATITUDE, LONGITUDE, ICAO).
        ids: The store's station axis (``USAF-WBAN``).

    Returns:
        Mapping for the stations that got a GHCNh station.
    """
    hist = history.dropna(subset=["USAF", "WBAN"]).copy()
    hist["id"] = hist["USAF"] + "-" + hist["WBAN"]
    hist = hist[hist["id"].isin(set(ids))].drop_duplicates("id")
    hist = hist[hist["ICAO"].fillna("").str.strip() != ""]
    gh = ghcnh[ghcnh["ICAO"].fillna("").str.strip() != ""].drop_duplicates("ICAO")
    by_icao = gh.set_index("ICAO")
    claim: dict[str, tuple[str, str]] = {}
    for sid, icao, lat, lon, end in zip(
        hist["id"],
        hist["ICAO"],
        _num(hist["LAT"]),
        _num(hist["LON"]),
        hist["END"].fillna("0"),
    ):
        if icao not in by_icao.index:
            continue
        row = by_icao.loc[icao]
        if pd.notna(lat) and pd.notna(lon):
            if _haversine_km(lat, lon, row["LATITUDE"], row["LONGITUDE"]) > MAX_KM:
                continue
        gid = row["GHCN_ID"]
        if gid not in claim or (str(end), sid) > claim[gid]:
            claim[gid] = (str(end), sid)
    return {sid: gid for gid, (_, sid) in claim.items()}


class ISDCloudGHCNhProvider(ISDCloudProvider):
    """Monthly GHCNh cloud/visibility cubes appended to the ``isd_cloud`` store.

    ``begin`` and ``end`` (UTC hours, inclusive) clip a partition's time grid, so the
    running month can be appended up to the last complete day and topped up later.
    """

    name = "isd_cloud_ghcnh"
    max_workers = 16

    def __init__(self, config=None, stations=None, begin=None, end=None, retries: int = 4):
        """Build the provider.

        Args:
            config: Optional configuration override.
            stations: Explicit stations; bypasses the store axis (tests).
            begin: First hour written (default the start of the partition).
            end: Last hour written (default the end of the partition).
            retries: Download attempts per station-year.
        """
        super().__init__(config=config, stations=stations)
        self.begin = pd.Timestamp(begin) if begin is not None else None
        self.end = pd.Timestamp(end) if end is not None else None
        self.retries = retries
        self._ghcn_ids: dict[str, str] | None = None
        self._failed: list[str] = []
        self._lock = threading.Lock()

    @property
    def cache_dir(self) -> pathlib.Path:
        """Root of the parsed station-year cache."""
        return self.config.data_dir / "isd_ghcnh"

    def all_stations(self) -> list[Station]:
        """The store's own station axis, with positions from the ISD history."""
        axis = existing_station_axis(self.get_icechunk_repo())
        if not axis:
            raise RuntimeError("isd_cloud store has no station axis; GHCNh only appends to it")
        from planetary_datasets.providers.observations.isd_cloud import read_cloud_roster

        by_id = {s.id: s for s in read_cloud_roster("global")}
        return [by_id.get(sid, Station(id=sid)) for sid in axis]

    def ghcn_ids(self) -> dict[str, str]:
        """Store station id -> GHCNh id, built once."""
        with self._lock:
            return self._build_ghcn_ids()

    def _build_ghcn_ids(self) -> dict[str, str]:
        if self._ghcn_ids is None:
            import fsspec

            with fsspec.open(ISD_HISTORY, "rb", anon=True) as handle:
                history = pd.read_csv(handle, dtype=str)
            listing = pd.read_csv(
                io.BytesIO(self._get(STATION_LIST)), dtype={"ICAO": str, "GHCN_ID": str}
            )
            ids = [s.id for s in self.station_list()]
            self._ghcn_ids = map_stations(history, listing, ids)
            logger.info(f"{self.name}: {len(self._ghcn_ids)}/{len(ids)} stations mapped to GHCNh")
        return self._ghcn_ids

    def _get(self, url: str) -> bytes:
        """GET with retries; 404 raises ``FileNotFoundError``."""
        for attempt in range(self.retries):
            try:
                resp = requests.get(url, headers={"User-Agent": USER_AGENT}, timeout=180)
                if resp.status_code == 404:
                    raise FileNotFoundError(url)
                resp.raise_for_status()
                return resp.content
            except FileNotFoundError:
                raise
            except requests.RequestException:
                if attempt + 1 == self.retries:
                    raise
                time.sleep(2**attempt * 3)
        raise RuntimeError("unreachable")

    def partition_times(self, it: pd.Timestamp) -> pd.DatetimeIndex:
        """The month's hours, clipped to ``begin``/``end``."""
        times = super().partition_times(it)
        if self.begin is not None:
            times = times[times >= self.begin]
        if self.end is not None:
            times = times[times <= self.end]
        return times

    def station_filename(self, station: Station, it: pd.Timestamp) -> str:
        """Parsed station-year file; the running year is keyed by today so it is refetched."""
        year = pd.Timestamp(it).year
        tag = f"-{pd.Timestamp.now('UTC'):%Y%m%d}" if year >= pd.Timestamp.now("UTC").year else ""
        return f"{station.safe_id}-{year}{tag}.ghcnh.parquet"

    def fetch_station(self, station, it, temp_dir) -> pathlib.Path | None:
        """Download the GHCNh station-year file once and cache its parsed hourly frame."""
        gid = self.ghcn_ids().get(station.id)
        if gid is None:
            return None
        try:
            return self._fetch_year(station, gid, it)
        except Exception:
            self._failed.append(station.id)
            raise

    def fetch(self, it, temp_dir=None, **kwargs):
        """Fetch the partition; any station failure fails it, so no month is written with holes."""
        self.ghcn_ids()
        self._failed = []
        paths = super().fetch(it, temp_dir=temp_dir, **kwargs)
        if self._failed:
            raise RuntimeError(f"{self.name}: {len(self._failed)} station(s) failed for {it}")
        return paths

    def _fetch_year(self, station, gid, it) -> pathlib.Path | None:
        """Download and cache one station-year (``None`` when GHCNh has no such file)."""
        year = pd.Timestamp(it).year
        parsed = self.cache_dir / str(year) / self.station_filename(station, it)
        if parsed.is_file() and parsed.stat().st_size > 0:
            return parsed
        try:
            body = self._get(f"{GHCNH}/access/by-year/{year}/parquet/GHCNh_{gid}_{year}.parquet")
        except FileNotFoundError:
            return None
        df = parse_ghcnh_parquet(body)
        parsed.parent.mkdir(parents=True, exist_ok=True)
        part = partial_path(parsed)
        df.to_parquet(part)
        part.replace(parsed)
        return parsed

    def read_station(self, path, station, it) -> pd.DataFrame | None:
        """Cut the cached year frame down to the partition's hours."""
        df = pd.read_parquet(path)
        times = self.partition_times(it)
        if df.empty or len(times) == 0:
            return None
        window = df.loc[(df.index >= times[0]) & (df.index <= times[-1])]
        return window if not window.empty else None

    variables = (*VARIABLES, SOURCE)

    def dataset_attrs(self) -> dict[str, str]:
        """Same attributes as the ISD writer; the GHCNh note is added by :meth:`annotate`."""
        return ISDCloudProvider.dataset_attrs(self)

    def finalise(self, ds, it):
        """Cast ``source`` to uint8 (0 where no GHCNh report)."""
        ds[SOURCE] = ds[SOURCE].fillna(0).astype("uint8")
        return ds

    def ensure_source(self) -> bool:
        """Create the ``source`` array (uint8, fill 0, no chunks written) if the store lacks it."""
        import zarr

        repo = self.get_icechunk_repo()
        session = repo.writable_session("main")
        group = zarr.open_group(session.store, mode="r+")
        if SOURCE in group:
            return False
        ref = group["cavok"]
        group.create_array(
            SOURCE,
            shape=ref.shape,
            chunks=ref.chunks,
            dtype="uint8",
            fill_value=0,
            dimension_names=("time", "station"),
            attributes={
                "long_name": "data source of the cell",
                "flag_values": [0, 1],
                "flag_meanings": "noaa_isd_or_no_report noaa_ghcnh",
            },
        )
        session.commit("Add per-cell source variable (0 NOAA ISD / no report, 1 NOAA GHCNh)")
        return True

    def run_partition(self, it: pd.Timestamp, check_present: bool = True) -> bool:
        """Ensure the ``source`` array exists, then write the partition."""
        self.ensure_source()
        return super().run_partition(it, check_present=check_present)

    def annotate(self, first: str, last: str) -> None:
        """Record the GHCNh source and appended range on the store's attributes."""
        import zarr

        repo = self.get_icechunk_repo()
        session = repo.writable_session("main")
        group = zarr.open_group(session.store, mode="r+")
        group.attrs.update(
            ghcnh_source=GHCNH + "/access/by-year/",
            ghcnh_range=f"{first} to {last} (UTC hours); earlier hours are NOAA ISD",
            ghcnh_note=(
                "From 2025-09 the series comes from NOAA NCEI GHCNh (successor to ISD): same "
                "variables and units; layers 5-6 absent in GHCNh; per-cell origin in `source`"
            ),
            license=LICENSE + "; GHCNh: NOAA NCEI public data, attribution requested",
        )
        session.commit("Record the GHCNh append in the dataset attributes")
