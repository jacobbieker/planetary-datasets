"""NOAA ISD METAR cloud layers, ceiling and visibility.

The ISD hourly archive (``noaa-isd-pds``) keeps the METAR/SPECI sky groups in the
"additional data" section of each fixed-width record: up to six sky-cover layers
(``GA1``-``GA6``: coverage in oktas, base height in metres), the sky-condition summary
(``GF1``: total and opaque cover) and, in the mandatory section, the ceiling and the
horizontal visibility. This provider writes just those fields, hourly, into a NEW store so
the existing station-cube layouts are never altered.

Station axis: ISD stations that carry an ICAO id (airports, the METAR sites) and have
reported since 2010. ``region="conus_europe"`` (default) keeps the box 24-72 N, 170 W-45 E
(North America, Europe, Greece/Turkey side); ``region="global"`` keeps every such station.
The axis is pinned to the store's own once the store exists.

Reports are binned to the UTC hour they fall in and the last one wins as a whole row, so
the layers of one report are never mixed with another's. Stations whose year file is
absent from the bucket stay NaN.

Variable semantics (ISD format document, quality codes 2, 3, 6 and 7 masked to NaN):

* ``sky_cover_N``: coverage code in oktas, 0 clear .. 8 overcast, 9 sky obscured, 10 partial
  obscuration. Layers are in report order (lowest first for METAR).
* ``sky_base_N``: base height of the layer, metres above ground.
* ``total_cover`` / ``opaque_cover``: ``GF1`` total and opaque sky cover, same code.
* ``ceiling``: ceiling height in metres, 22000 = unlimited.
* ``visibility``: horizontal visibility in metres.
* ``cavok``: 1 when the report states CAVOK, else 0.

Licence: NOAA public data (NODD / NCEI), open to the public, attribution requested.
"""

from __future__ import annotations

import gzip
import pathlib
import re

import numpy as np
import pandas as pd
from loguru import logger

from planetary_datasets.common.time import freq_to_timedelta
from planetary_datasets.providers.observations.base import (
    Station,
    existing_station_axis,
    partial_path,
)
from planetary_datasets.providers.observations.isd import (
    ELEVATION_MISSING,
    ISD_BUCKET,
    ISD_HISTORY,
    ISDProvider,
    _s3,
)

N_LAYERS = 6
VARIABLES = (
    *(f"sky_cover_{i}" for i in range(1, N_LAYERS + 1)),
    *(f"sky_base_{i}" for i in range(1, N_LAYERS + 1)),
    "total_cover",
    "opaque_cover",
    "ceiling",
    "visibility",
    "cavok",
)

#: Quality codes that mean suspect or erroneous (ISD format document).
BAD_QUALITY = frozenset("2367")

#: Roster entries need an ICAO id and a report on or after this date (isd-history END).
MIN_END = "20100101"
REGIONS = {
    "conus_europe": dict(lat=(24.0, 72.0), lon=(-170.0, 45.0)),
    "global": None,
}

LICENSE = (
    "NOAA data disseminated through NODD are open to the public and can be used as desired; "
    "attribution requested (NOAA/NCEI Integrated Surface Database)"
)

_GA = re.compile(r"GA([1-6])(\d\d)(.)([+-]\d{5})(.)\d\d.")
_GF = re.compile(r"GF1(\d\d)(\d\d)(.)")


def _ok(value: float, quality: str, missing: float) -> float:
    return np.nan if quality in BAD_QUALITY or value == missing else value


def parse_line(line: str) -> tuple[str, list[float]] | None:
    """One ISD record to ``(YYYYMMDDHHMM, values in VARIABLES order)``, or None if malformed."""
    if len(line) < 105:
        return None
    try:
        stamp = line[15:27]
        int(stamp)
        ceiling = _ok(float(line[70:75]), line[75], 99999.0)
        visibility = _ok(float(line[78:84]), line[84], 999999.0)
    except ValueError:
        return None
    cavok = 1.0 if line[77] == "Y" else 0.0

    cover = [np.nan] * N_LAYERS
    base = [np.nan] * N_LAYERS
    total = opaque = np.nan
    extra = line[105:]
    cut = extra.find("REM")
    if cut >= 0:
        extra = extra[:cut]
    for m in _GA.finditer(extra) if "GA" in extra else ():
        i = int(m.group(1)) - 1
        coverage = float(m.group(2))
        cover[i] = np.nan if m.group(3) in BAD_QUALITY or coverage == 99 else coverage
        height = float(m.group(4))
        base[i] = np.nan if m.group(5) in BAD_QUALITY or height == 99999 else height
    gf = _GF.search(extra)
    if gf and gf.group(3) not in BAD_QUALITY:
        total = np.nan if gf.group(1) == "99" else float(gf.group(1))
        opaque = np.nan if gf.group(2) == "99" else float(gf.group(2))
    return stamp, [*cover, *base, total, opaque, ceiling, visibility, cavok]


def parse_cloud_text(text: str) -> pd.DataFrame:
    """Parse a station-year ISD file to an hourly frame (last report in each hour wins)."""
    times: list[str] = []
    rows: list[list[float]] = []
    for line in text.splitlines():
        parsed = parse_line(line)
        if parsed is not None:
            times.append(parsed[0])
            rows.append(parsed[1])
    if not rows:
        return pd.DataFrame(columns=list(VARIABLES), dtype="float64")
    index = pd.to_datetime(pd.Series(times), format="%Y%m%d%H%M", errors="coerce")
    df = pd.DataFrame(rows, columns=list(VARIABLES), index=pd.DatetimeIndex(index))
    df = df[df.index.notna()]
    df = df.sort_index(kind="stable")
    hour = df.index.floor("h")
    df = df[~hour.duplicated(keep="last")]
    df.index = df.index.floor("h")
    return df


def read_cloud_roster(region: str = "conus_europe", history: str = ISD_HISTORY) -> list[Station]:
    """ISD stations with an ICAO id and recent reports, inside ``region``."""
    import fsspec

    box = REGIONS[region]
    with fsspec.open(history, "rb", anon=True) as handle:
        df = pd.read_csv(handle, dtype=str)
    return roster_from_history(df, box)


def roster_from_history(df: pd.DataFrame, box: dict | None) -> list[Station]:
    """Filter an ``isd-history.csv`` frame down to the cloud-report roster."""
    df = df.dropna(subset=["USAF", "WBAN", "ICAO"])
    df = df[df["ICAO"].str.strip() != ""]
    df = df[df["END"].fillna("0") >= MIN_END]
    lat = pd.to_numeric(df["LAT"], errors="coerce")
    lon = pd.to_numeric(df["LON"], errors="coerce")
    if box is not None:
        keep = lat.between(*box["lat"]) & lon.between(*box["lon"])
        df, lat, lon = df[keep], lat[keep], lon[keep]
    elev = pd.to_numeric(df["ELEV(M)"], errors="coerce").replace(ELEVATION_MISSING, np.nan)
    seen: dict[str, Station] = {}
    for usaf, wban, la, lo, el, name in zip(
        df["USAF"], df["WBAN"], lat, lon, elev, df["STATION NAME"]
    ):
        sid = f"{usaf}-{wban}"
        seen.setdefault(
            sid,
            Station(
                id=sid,
                latitude=la if pd.notna(la) else None,
                longitude=lo if pd.notna(lo) else None,
                elevation=el if pd.notna(el) else None,
                name=str(name) if pd.notna(name) else None,
            ),
        )
    return [seen[s] for s in sorted(seen)]


class ISDCloudProvider(ISDProvider):
    """Hourly METAR cloud layers, ceiling and visibility from ISD, monthly partitions."""

    name = "isd_cloud"
    store_prefix = "bkr/obs/isd_cloud.icechunk"
    variables = VARIABLES
    align_how = "last"
    max_workers = 8

    def __init__(self, config=None, stations=None, bucket: str = ISD_BUCKET, region="conus_europe"):
        """Build the provider.

        Args:
            config: Optional configuration override.
            stations: Explicit stations (ids or Station objects); bypasses roster and pin.
            bucket: Source bucket.
            region: ``conus_europe`` or ``global``; only used when the store has no axis yet.
        """
        super().__init__(config=config, stations=stations, bucket=bucket)
        self.region = region

    def all_stations(self) -> list[Station]:
        """Roster for the region, or the store's own axis once it exists."""
        roster = read_cloud_roster(self.region)
        axis = existing_station_axis(self.get_icechunk_repo())
        if axis:
            by_id = {s.id: s for s in roster}
            roster = [by_id.get(sid, Station(id=sid)) for sid in axis]
            logger.debug(f"{self.name}: pinned to the store's {len(axis)} station axis")
        return roster

    def dataset_attrs(self) -> dict[str, str]:
        """Provenance, licence and code tables."""
        attrs = super().dataset_attrs()
        attrs.update(
            title="NOAA ISD hourly METAR cloud layers, ceiling and visibility",
            license=LICENSE,
            source="NOAA NCEI Integrated Surface Database, s3://noaa-isd-pds/data/",
            source_url="https://www.ncei.noaa.gov/products/land-based-station/integrated-surface-database",
            attribution=(
                "NOAA Integrated Surface Database (ISD), accessed via "
                "https://registry.opendata.aws/noaa-isd; Smith, Lott and Vose (2011), "
                "BAMS 92, 704-708, doi:10.1175/2011BAMS3015.1. Subset and re-gridded by "
                "planetary-datasets; not original NOAA files."
            ),
            sky_cover_codes="oktas 0-8, 9 obscured, 10 partial obscuration; NaN missing",
            units="sky_base_*, ceiling, visibility in metres",
            quality_control="ISD quality codes 2, 3, 6, 7 masked to NaN",
            time_binning="last report in each UTC hour, whole row",
        )
        return attrs

    def station_filename(self, station: Station, it: pd.Timestamp) -> str:
        """Name of the parsed station-year cache file."""
        return f"{station.safe_id}-{pd.Timestamp(it).year}.cloud.parquet"

    def fetch_station(self, station, it, temp_dir) -> pathlib.Path | None:
        """Download the year file once and cache its parsed hourly frame as parquet."""
        year = pd.Timestamp(it).year
        parsed = self.cache_dir / str(year) / self.station_filename(station, it)
        if parsed.is_file() and parsed.stat().st_size > 0:
            return parsed
        key = self.year_key(station, year)
        if key not in self.year_keys(year):
            return None
        parsed.parent.mkdir(parents=True, exist_ok=True)
        with _s3().open(key, "rb") as src:
            raw = src.read()
        text = gzip.decompress(raw).decode("utf-8", errors="replace")
        df = parse_cloud_text(text)
        part = partial_path(parsed)
        df.rename_axis("time").to_parquet(part)
        part.replace(parsed)
        return parsed

    def read_station(self, path, station, it) -> pd.DataFrame | None:
        """Cut the cached year frame down to the partition month."""
        df = pd.read_parquet(path)
        if df.empty:
            return None
        times = self.partition_times(it)
        end = times[-1] + freq_to_timedelta(self.sample_freq)
        window = df.loc[(df.index >= times[0]) & (df.index < end)]
        return window if not window.empty else None
