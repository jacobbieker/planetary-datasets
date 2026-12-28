"""GHCN-hourly (GHCNh) station archive, filled one station block of one year at a time.

Target store: ``bkr/obs/ghcnh_stations.icechunk``, a dense ``(time, station)`` cube of the
NCEI GHCNh by-year parquet files (``hourly/access/by-year/<year>/parquet``). The whole
network is ~38,900 stations from 1718 to today, roughly a million station-year files, so
the store is laid out for a backfill that runs in any order (newest first) and can be
resumed:

* The hourly ``time`` axis and the station roster are written once, up front, for every
  hour from the first archive year to the end of the creation year. Data arrays are
  created empty (no chunks), so this costs only metadata.
* Data are then written into their slot with a region write, one *station block* (2048
  stations, one chunk wide) of one year per commit. The ``block_done`` array, written in
  the same commit as the data, records which (year, block) pairs are complete, so a
  restart skips them and a crash leaves no half-written block recorded.
* Nothing is appended and nothing needs sorting afterwards.

Variables keep NCEI's units (temperature and dew point in degC, pressure in hPa, wind in
m/s, visibility in km, precipitation in mm, cloud base and ceiling in m). Sub-hourly
reports are put on the hour by taking the last valid value of each variable in the
clock hour. A value whose quality code is suspect or erroneous (``2``, ``3``, ``6``,
``7``) is stored as NaN; the other codes are kept as valid.

Environment: none. Anonymous HTTP to NCEI.

Licence: NOAA NCEI open data (US Government work, no restrictions on use; attribution
requested). Source: https://www.ncei.noaa.gov/products/global-historical-climatology-network-hourly
"""

from __future__ import annotations

import io
import re
import time
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import requests
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common.store import build_encoding, has_committed_data

ARCHIVE = "https://www.ncei.noaa.gov/oa/global-historical-climatology-network"
STATION_LIST_URL = f"{ARCHIVE}/hourly/doc/ghcnh-station-list.csv"
PARQUET_URL = ARCHIVE + "/hourly/access/by-year/{year}/parquet/GHCNh_{station_id}_{year}.parquet"
USER_AGENT = "planetary-datasets (ghcnh_stations)"

FIRST_YEAR = 1718
#: Stations per station chunk, and per commit.
STATION_BLOCK = 2048
#: Variables written at once.
WRITE_THREADS = 6
#: Hours per time chunk.
TIME_CHUNK = 24
#: Quality codes that mark a value suspect or erroneous.
BAD_QUALITY = ("2", "3", "6", "7")

#: Plain numeric columns: stored name -> (source column, units).
NUMERIC = {
    "temperature": ("temperature", "degC"),
    "dew_point_temperature": ("dew_point_temperature", "degC"),
    "wet_bulb_temperature": ("wet_bulb_temperature", "degC"),
    "relative_humidity": ("relative_humidity", "%"),
    "station_level_pressure": ("station_level_pressure", "hPa"),
    "sea_level_pressure": ("sea_level_pressure", "hPa"),
    "altimeter": ("altimeter", "hPa"),
    "pressure_3hr_change": ("pressure_3hr_change", "hPa"),
    "wind_direction": ("wind_direction", "degree"),
    "wind_speed": ("wind_speed", "m s-1"),
    "wind_gust": ("wind_gust", "m s-1"),
    "visibility": ("visibility", "km"),
    "precipitation": ("precipitation", "mm"),
    "snow_depth": ("snow_depth", "mm"),
    "ceiling_height": ("ceiling_height", "m"),
}
N_LAYERS = 3
LAYER_VARIABLES = tuple(
    name for i in range(1, N_LAYERS + 1) for name in (f"sky_cover_{i}", f"sky_base_{i}")
)
VARIABLES = (*NUMERIC, "total_cover", *LAYER_VARIABLES)
UNITS = {
    **{name: unit for name, (_, unit) in NUMERIC.items()},
    "total_cover": "oktas",
    **{f"sky_cover_{i}": "oktas" for i in range(1, N_LAYERS + 1)},
    **{f"sky_base_{i}": "m" for i in range(1, N_LAYERS + 1)},
}
NOTES = {
    "wind_direction": "999 marks a variable direction",
    "ceiling_height": "22000 marks an unlimited ceiling",
    "total_cover": "first field of sky_condition; 9 sky obscured",
    "sky_cover_1": "layer coverage in oktas (9 obscured, 10 partial obscuration); discrete "
    "layers where reported, else the summation layers",
}

#: Columns read from each parquet file.
_BASE_COLUMNS = ("DATE", "sky_condition", "sky_condition_Quality_Code")
_SKY_COLUMNS = tuple(
    col
    for i in range(1, N_LAYERS + 1)
    for col in (
        f"sky_cover_layer_{i}",
        f"sky_cover_layer_baseht_{i}",
        f"sky_cover_layer_{i}_Quality_Code",
        f"sky_cover_summation_{i}",
        f"sky_cover_summation_baseht_{i}",
        f"sky_cover_summation_{i}_Quality_Code",
    )
)
_NUMERIC_COLUMNS = tuple(
    col for source, _ in NUMERIC.values() for col in (source, f"{source}_Quality_Code")
)
COLUMNS = (*_BASE_COLUMNS, *_SKY_COLUMNS, *_NUMERIC_COLUMNS)

ATTRS = {
    "title": "NOAA GHCN-hourly (GHCNh) station observations, hourly",
    "source": "NOAA NCEI Global Historical Climatology Network hourly (GHCNh), by-year parquet",
    "source_url": "https://www.ncei.noaa.gov/products/global-historical-climatology-network-hourly",
    "license": "NOAA NCEI open data, US Government work: no restrictions on use or redistribution",
    "attribution": "NOAA National Centers for Environmental Information, GHCNh",
    "processing": (
        "Last valid report of each variable in the UTC clock hour; values with quality code "
        "2, 3, 6 or 7 are NaN; NCEI units kept. Archive filled newest year first by region "
        "writes; block_done records completed (year, station block) pairs."
    ),
}


def _numeric(values: pd.Series) -> pd.Series:
    return pd.to_numeric(values, errors="coerce")


def _strings(values: pd.Series) -> pa.Array:
    return pa.array(values.astype(object), type=pa.string(), from_pandas=True)


def _is_bad(quality: pd.Series) -> pd.Series:
    """True where the leading quality code marks a value suspect or erroneous."""
    if quality.isna().all():
        return pd.Series(False, index=quality.index)
    head = pc.utf8_slice_codeunits(pc.utf8_trim_whitespace(_strings(quality)), 0, 1)
    flag = pc.fill_null(pc.is_in(head, value_set=pa.array(BAD_QUALITY)), False)
    return pd.Series(flag.to_numpy(zero_copy_only=False), index=quality.index)


def _coverage(values: pd.Series, second: bool = False) -> pd.Series:
    """Oktas from a ``FEW:02`` layer string, or the second field of ``BKN:07;07``."""
    if values.isna().all():
        return pd.Series(np.nan, index=values.index)
    pattern = r"^[^;:]*;(?P<c>\d+)" if second else r"^[^;:]*:(?P<c>\d+)"
    found = pc.struct_field(pc.extract_regex(_strings(values), pattern), "c")
    out = pd.Series(found.to_numpy(zero_copy_only=False), index=values.index)
    out = _numeric(out)
    return out.where(out <= 10)


def _leading_number(values: pd.Series) -> pd.Series:
    """The number before the first ``;`` of a ``04;;`` style field."""
    if values.isna().all():
        return pd.Series(np.nan, index=values.index)
    found = pc.struct_field(pc.extract_regex(_strings(values), r"^(?P<c>[^;]*)"), "c")
    return _numeric(pd.Series(found.to_numpy(zero_copy_only=False), index=values.index))


def parse_ghcnh(raw: pd.DataFrame) -> pd.DataFrame:
    """One station-year of GHCNh columns to an hourly frame of :data:`VARIABLES`.

    Args:
        raw: The parquet columns of :data:`COLUMNS` (missing ones are treated as empty).

    Returns:
        Float32 frame indexed by naive UTC hour (no duplicates). Empty when no valid time.
    """
    stamp = pd.to_datetime(raw["DATE"], errors="coerce", utc=True).dt.tz_localize(None)
    raw = raw[stamp.notna().to_numpy()].reset_index(drop=True)
    stamp = stamp[stamp.notna()].reset_index(drop=True)
    empty = pd.Series(np.nan, index=raw.index, dtype="float64")
    blank = pd.Series(None, index=raw.index, dtype="object")

    def col(name: str) -> pd.Series:
        return raw[name] if name in raw else blank

    out = pd.DataFrame(index=raw.index)
    for name, (source, _) in NUMERIC.items():
        if source not in raw:
            out[name] = empty
            continue
        out[name] = _numeric(raw[source]).where(~_is_bad(col(f"{source}_Quality_Code")))

    condition_ok = ~_is_bad(col("sky_condition_Quality_Code"))
    out["total_cover"] = _leading_number(col("sky_condition")).where(condition_ok)

    has_layers = col("sky_cover_layer_1").notna() & col("sky_cover_layer_1").ne("")
    for i in range(1, N_LAYERS + 1):
        layer_bad = _is_bad(col(f"sky_cover_layer_{i}_Quality_Code"))
        layer = _coverage(col(f"sky_cover_layer_{i}")).where(~layer_bad)
        layer_base = _numeric(col(f"sky_cover_layer_baseht_{i}")).where(~layer_bad)
        summation = col(f"sky_cover_summation_{i}")
        sum_bad = _is_bad(col(f"sky_cover_summation_{i}_Quality_Code"))
        sum_cover = _coverage(summation).fillna(_coverage(summation, second=True)).where(~sum_bad)
        sum_base = _numeric(col(f"sky_cover_summation_baseht_{i}")).where(~sum_bad)
        out[f"sky_cover_{i}"] = layer.where(has_layers, sum_cover)
        out[f"sky_base_{i}"] = layer_base.where(has_layers, sum_base)

    out = out[list(VARIABLES)].astype("float32")
    out.index = pd.DatetimeIndex(stamp.dt.floor("h"), name="time")
    out = out[out.notna().any(axis=1)]
    if out.empty:
        return out
    return out.groupby(level=0).last()


def read_roster(text: str | None = None) -> pd.DataFrame:
    """The GHCNh station list sorted by id (the station axis), one row per station."""
    if text is None:
        text = _get(STATION_LIST_URL).decode("utf-8", errors="replace")
    roster = pd.read_csv(io.StringIO(text), dtype=str, keep_default_na=False)
    roster = roster.drop_duplicates("GHCN_ID").sort_values("GHCN_ID").reset_index(drop=True)
    for column in ("LATITUDE", "LONGITUDE", "ELEVATION"):
        roster[column] = pd.to_numeric(roster[column], errors="coerce")
    return roster


def _get(url: str, retries: int = 6, params: dict | None = None) -> bytes:
    """GET with retries and backoff; a 404 raises ``FileNotFoundError``."""
    last: Exception | None = None
    for attempt in range(retries):
        try:
            response = requests.get(
                url, params=params, headers={"User-Agent": USER_AGENT}, timeout=180
            )
            if response.status_code == 404:
                raise FileNotFoundError(url)
            response.raise_for_status()
            return response.content
        except FileNotFoundError:
            raise
        except requests.RequestException as exc:
            last = exc
            time.sleep(min(2**attempt * 2, 120))
    raise RuntimeError(f"{retries} attempts failed for {url}: {last}")


def list_year(year: int) -> set[str]:
    """Station ids that have a parquet file for ``year``, from the NCEI bucket listing."""
    found: set[str] = set()
    token = None
    pattern = re.compile(rf"GHCNh_(.+)_{year}\.parquet")
    while True:
        params = {
            "list-type": "2",
            "prefix": f"hourly/access/by-year/{year}/parquet/",
            "max-keys": "1000",
        }
        if token:
            params["continuation-token"] = token
        body = _get(ARCHIVE + "/", params=params).decode("utf-8")
        for key in re.findall(r"<Key>([^<]+)</Key>", body):
            match = pattern.search(key)
            if match:
                found.add(match.group(1))
        match = re.search(r"<NextContinuationToken>([^<]+)</NextContinuationToken>", body)
        if not match:
            return found
        token = match.group(1)


def list_years() -> list[int]:
    """Years that have a by-year directory."""
    params = {"list-type": "2", "prefix": "hourly/access/by-year/", "delimiter": "/"}
    body = _get(ARCHIVE + "/", params=params).decode("utf-8")
    return sorted(int(y) for y in re.findall(r"by-year/(\d{4})/", body))


def read_station_year(station_id: str, year: int) -> pd.DataFrame | None:
    """Download and parse one station-year; ``None`` when NCEI has no such file.

    A file with no usable rows gives an empty frame.
    """
    import pyarrow.parquet as pq

    try:
        body = _get(PARQUET_URL.format(station_id=station_id, year=year))
    except FileNotFoundError:
        return None
    file = pq.ParquetFile(io.BytesIO(body))
    names = set(file.schema_arrow.names)
    table = file.read(columns=[c for c in COLUMNS if c in names])
    frame = parse_ghcnh(table.to_pandas())
    return frame


def _read_one(args: tuple[str, int]) -> pd.DataFrame | None:
    """Process-pool entry point for :func:`read_station_year`."""
    return read_station_year(*args)


class GHCNHourlyArchiveProvider(BaseProvider):
    """GHCNh hourly station observations, one partition per year, written by region.

    A partition is a calendar year (``it`` is any timestamp in it). :meth:`run_partition`
    walks the year's station blocks, skipping the ones ``block_done`` already marks, and
    commits each block with its flag. ``fetch`` and ``process`` work on one block.
    """

    name = "ghcnh_stations"
    store_prefix = "bkr/obs/ghcnh_stations.icechunk"
    append_dim = "time"
    max_workers = 12

    def __init__(
        self,
        config=None,
        first_year: int = FIRST_YEAR,
        last_year: int | None = None,
        blocks=None,
        processes: int = 0,
    ):
        """Build the provider.

        Args:
            config: Optional configuration override.
            first_year: First year on the time axis (only used when the store is created).
            last_year: Last year on the time axis (only used when creating; default this
                year).
            blocks: Only run these station blocks (pilots); default all.
            processes: Download and parse in this many worker processes (the parsing is
                CPU bound); 0 uses threads.
        """
        super().__init__(config=config)
        self.first_year = first_year
        self.last_year = last_year or pd.Timestamp.now("UTC").year
        self.processes = processes
        self._pool: ProcessPoolExecutor | None = None
        self.blocks = None if blocks is None else sorted(blocks)
        self._roster: pd.DataFrame | None = None
        self._listing: dict[int, set[str]] = {}

    @property
    def roster(self) -> pd.DataFrame:
        """The station list in station-axis order."""
        if self._roster is None:
            self._roster = read_roster()
        return self._roster

    def n_blocks(self) -> int:
        """Number of station blocks."""
        return -(-len(self.roster) // STATION_BLOCK)

    def block_stations(self, block: int) -> list[str]:
        """Station ids of one block."""
        low = block * STATION_BLOCK
        return self.roster["GHCN_ID"].iloc[low : low + STATION_BLOCK].tolist()

    def year_hours(self, year: int) -> pd.DatetimeIndex:
        """Every hour of ``year``."""
        return pd.date_range(f"{year}-01-01", f"{year + 1}-01-01", freq="h", inclusive="left")

    # -- store ------------------------------------------------------------------

    def create_store(self) -> bool:
        """Write the axes and the empty arrays, once. Returns False if the store exists."""
        import zarr

        repo = self.get_icechunk_repo()
        session = repo.writable_session("main")
        if has_committed_data(repo):
            return False
        roster = self.roster
        times = pd.date_range(
            f"{self.first_year}-01-01", f"{self.last_year + 1}-01-01", freq="h", inclusive="left"
        )
        years = np.arange(self.first_year, self.last_year + 1)
        shape = (len(times), len(roster))
        chunks = (TIME_CHUNK, STATION_BLOCK)
        coords = {
            "time": times,
            "station": np.array(roster["GHCN_ID"], dtype=object),
            "latitude": ("station", roster["LATITUDE"].to_numpy("float64")),
            "longitude": ("station", roster["LONGITUDE"].to_numpy("float64")),
            "elevation": ("station", roster["ELEVATION"].to_numpy("float64")),
            "station_name": ("station", np.array(roster["NAME"], dtype=object)),
            "icao": ("station", np.array(roster["ICAO"], dtype=object)),
            "wmo_id": ("station", np.array(roster["WMO_ID"], dtype=object)),
            "year": years,
            "station_block": np.arange(self.n_blocks()),
        }
        encoding = {"time": build_encoding(xr.Dataset(coords={"time": times}))["time"]}
        xr.Dataset(coords=coords, attrs=ATTRS).to_zarr(
            session.store, mode="w", consolidated=False, encoding=encoding
        )
        group = zarr.open_group(session.store, mode="r+")
        compressor = zarr.codecs.BloscCodec(cname="zstd", clevel=9, shuffle="bitshuffle")
        for name in VARIABLES:
            attrs = {"units": UNITS[name], "long_name": name.replace("_", " ")}
            if name in NOTES:
                attrs["note"] = NOTES[name]
            group.create_array(
                name,
                shape=shape,
                chunks=chunks,
                dtype="float32",
                fill_value=float("nan"),
                dimension_names=("time", "station"),
                compressors=compressor,
                attributes=attrs,
            )
        group.create_array(
            "block_done",
            shape=(len(years), self.n_blocks()),
            chunks=(len(years), 1),
            dtype="uint8",
            fill_value=0,
            dimension_names=("year", "station_block"),
            attributes={"long_name": "1 once the (year, station block) is written and committed"},
        )
        session.commit(
            f"Create the hourly time axis {times[0]} to {times[-1]} and the station roster"
        )
        logger.info(f"{self.name}: created store {shape} in {self.n_blocks()} station blocks")
        return True

    def done_blocks(self, year: int) -> set[int]:
        """Blocks of ``year`` already marked complete."""
        import zarr

        session = self.get_icechunk_repo().readonly_session("main")
        group = zarr.open_group(session.store, mode="r")
        row = year - self.first_year_in_store(group)
        return {int(b) for b in np.flatnonzero(group["block_done"][row, :])}

    @staticmethod
    def first_year_in_store(group) -> int:
        """First year on the store's ``year`` axis."""
        return int(group["year"][0])

    # -- provider contract --------------------------------------------------------

    def fetch(self, it: pd.Timestamp, temp_dir=None, block: int = 0, **kwargs) -> list[str]:
        """Station ids of ``block`` that have a file for the year of ``it``."""
        year = pd.Timestamp(it).year
        if year not in self._listing:
            self._listing[year] = list_year(year)
        have = self._listing[year]
        return [s for s in self.block_stations(block) if s in have]

    def process(self, input_files, it, temp_dir=None, block: int = 0, **kwargs) -> xr.Dataset:
        """Download and parse the listed stations into a ``(time, station)`` block."""
        year = pd.Timestamp(it).year
        times = self.year_hours(year)
        stations = self.block_stations(block)
        position = {s: i for i, s in enumerate(stations)}
        arrays = {
            name: np.full((len(times), len(stations)), np.nan, dtype="float32")
            for name in VARIABLES
        }

        def place(station_id: str, frame: pd.DataFrame | None) -> None:
            if frame is None:
                raise FileNotFoundError(f"{station_id} {year}: listed but not downloadable")
            if frame.empty:
                return
            frame = frame[(frame.index >= times[0]) & (frame.index <= times[-1])]
            rows = times.get_indexer(frame.index)
            keep = rows >= 0
            column = position[station_id]
            for name in VARIABLES:
                arrays[name][rows[keep], column] = frame[name].to_numpy()[keep]

        if self.processes:
            if self._pool is None:
                self._pool = ProcessPoolExecutor(self.processes)
            frames = self._pool.map(_read_one, [(s, year) for s in input_files], chunksize=2)
            for station_id, frame in zip(input_files, frames):
                place(station_id, frame)
        else:
            with ThreadPoolExecutor(self.max_workers) as pool:
                list(pool.map(lambda s: place(s, read_station_year(s, year)), input_files))
        return xr.Dataset(
            {name: (("time", "station"), arrays[name]) for name in VARIABLES},
            coords={"time": times, "station": np.array(stations, dtype=object)},
        )

    def run_partition(self, it: pd.Timestamp, check_present: bool = True) -> bool:
        """Write every station block of the year of ``it`` that is not done yet.

        Returns True if any block was written. A failed block raises and leaves the
        others committed; running the partition again resumes at the failed one.
        """
        import zarr

        self.create_store()
        year = pd.Timestamp(it).year
        done = self.done_blocks(year) if check_present else set()
        wrote = False
        for block in self.blocks if self.blocks is not None else range(self.n_blocks()):
            if block in done:
                continue
            started = time.time()
            stations = self.fetch(it, block=block)
            session = self.get_icechunk_repo().writable_session("main")
            group = zarr.open_group(session.store, mode="r+")
            if stations:
                ds = self.process(stations, it, block=block)
                parsed = time.time()
                self.write_block(group, ds, year, block)
                written = time.time()
                wrote = True
            row = year - self.first_year_in_store(group)
            group["block_done"][row, block] = 1
            session.commit(f"{self.name}: {year} block {block} ({len(stations)} stations)")
            took = f"{time.time() - started:.0f}s"
            if stations:
                took += f" (read {parsed - started:.0f}s, write {written - parsed:.0f}s)"
            logger.info(
                f"{self.name}: {year} block {block}/{self.n_blocks()}: "
                f"{len(stations)} stations in {took}"
            )
        return wrote

    def write_block(self, group, ds: xr.Dataset, year: int, block: int) -> None:
        """Region-write one processed block into its slot of the store."""
        first_year = self.first_year_in_store(group)
        first = int(
            (pd.Timestamp(f"{year}-01-01") - pd.Timestamp(f"{first_year}-01-01"))
            / pd.Timedelta(hours=1)
        )
        low = block * STATION_BLOCK

        def write(name: str) -> None:
            values = ds[name].values
            if not np.isnan(values).all():
                group[name][first : first + values.shape[0], low : low + values.shape[1]] = values

        with ThreadPoolExecutor(WRITE_THREADS) as pool:
            list(pool.map(write, VARIABLES))
