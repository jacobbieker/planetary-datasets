r"""FIRMS active-fire detections (MODIS, VIIRS, Landsat) in the shared fire layout.

NASA FIRMS distributes the MODIS (1 km) and VIIRS (375 m) active-fire products and, for
the USA and Canada, Landsat 8/9 (30 m) fire pixels. Each is copied into the detections
layout of :mod:`planetary_datasets.fire.schema`, one store per product, so they compare
directly with the GOES fire pixels and each other::

    bkr/obs/fire/detections/firms_modis.icechunk          Terra + Aqua, from 2000-11
    bkr/obs/fire/detections/firms_viirs_snpp.icechunk     Suomi NPP, from 2012-01
    bkr/obs/fire/detections/firms_viirs_noaa20.icechunk   NOAA-20, from 2018-04
    bkr/obs/fire/detections/firms_viirs_noaa21.icechunk   NOAA-21, from 2024-01
    bkr/obs/fire/detections/firms_landsat.icechunk        Landsat 8/9, USA and Canada

Each UTC day is one partition, recorded in the store's ledger. Days come from three
places, the first that has them:

1. **Yearly archives** (``data/country/zips/<product>_<year>_all_countries.zip``, no key
   needed): the standard-processing (science quality) record, per country, for MODIS,
   VIIRS S-NPP and NOAA-20 up to the last complete year. Fire pixels outside every
   country's boundary (open ocean) are not in them.
2. **Near-real-time files** (``data/active_fire/.../*_7d.csv``, no key): the last seven
   days, global, for every product; a day is written once the next has begun plus
   :data:`NRT_SETTLE`, and re-offered each pass until it leaves the window. The oldest
   date in a file is partial (the window is rolling) and never used.
3. **The FIRMS area API**, only if ``FIRMS_MAP_KEY`` is set: whole-world days for
   anything the two above miss (NOAA-21 and Landsat history, the current year before
   its archive appears), standard processing where FIRMS has it, else near-real-time.

A day once written is not replaced; ``src_nrt`` says which kind each row is.

Mapping to the shared variables:

* ``time`` is ``acq_date`` + ``acq_time`` (UTC; the granule's or scene's start).
* ``pixel_width_km``/``pixel_height_km`` are ``scan``/``track`` (MODIS, VIIRS); Landsat
  pixels are 0.03 km (its ``scan``/``track`` are not sizes).
* ``brightness_temperature`` is MODIS ``brightness`` (band 21/22) or VIIRS
  ``bright_ti4``; ``src_brightness_temperature_11um`` keeps MODIS ``bright_t31`` or VIIRS
  ``bright_ti5``. ``frp`` is ``frp`` (MW). Landsat has neither.
* ``confidence``: MODIS percent via :func:`schema.confidence_from_percent`
  (``confidence_native`` the percent); VIIRS ``l/n/h`` and Landsat ``low/medium/high`` as
  low/nominal/high (``confidence_native`` 0/1/2).
* ``platform`` from ``satellite``; ``day_night`` from ``daynight``.
* ``src_type`` is the archive's ``type`` (0 vegetation fire, 1 active volcano, 2 other
  static land source, 3 offshore), -1 where the source does not say (near-real-time);
  filter on it to leave out gas flares and volcanoes.

    python -m planetary_datasets.providers.fire.firms --follow
"""

from __future__ import annotations

import argparse
import dataclasses
import datetime as dt
import email.utils
import io
import pathlib
import sys
import tempfile
import time
import zipfile
from typing import Iterable, Sequence

import numpy as np
import pandas as pd
import requests
from loguru import logger

from planetary_datasets.common.download import download_one
from planetary_datasets.config import get_config
from planetary_datasets.fire import schema, store

BASE = "https://firms.modaps.eosdis.nasa.gov"
#: A near-real-time day is complete once the next day is this old.
NRT_SETTLE = dt.timedelta(hours=6)
#: Pause between FIRMS API requests (its limit is 5,000 transactions in 10 minutes).
API_PAUSE = 1.0
HTTP_TIMEOUT = 300


@dataclasses.dataclass(frozen=True)
class Product:
    """One FIRMS product and where its data comes from."""

    source: str  # store name in the detections layer
    instrument: str  # modis, viirs or landsat
    first_day: dt.date
    archive: str | None = None  # name in data/country/zips/<archive>_<year>_...
    nrt: tuple[str, ...] = ()  # paths under data/active_fire/
    api: tuple[str, ...] = ()  # FIRMS API source ids, preferred first


PRODUCTS = {
    p.source: p
    for p in (
        Product(
            "firms_modis",
            "modis",
            dt.date(2000, 11, 1),
            archive="modis",
            nrt=("modis-c6.1/csv/MODIS_C6_1_Global_7d.csv",),
            api=("MODIS_SP", "MODIS_NRT"),
        ),
        Product(
            "firms_viirs_snpp",
            "viirs",
            dt.date(2012, 1, 20),
            archive="viirs-snpp",
            nrt=("suomi-npp-viirs-c2/csv/SUOMI_VIIRS_C2_Global_7d.csv",),
            api=("VIIRS_SNPP_SP", "VIIRS_SNPP_NRT"),
        ),
        Product(
            "firms_viirs_noaa20",
            "viirs",
            dt.date(2018, 4, 1),
            archive="viirs-jpss1",
            nrt=("noaa-20-viirs-c2/csv/J1_VIIRS_C2_Global_7d.csv",),
            api=("VIIRS_NOAA20_SP", "VIIRS_NOAA20_NRT"),
        ),
        Product(
            "firms_viirs_noaa21",
            "viirs",
            dt.date(2024, 1, 17),
            nrt=("noaa-21-viirs-c2/csv/J2_VIIRS_C2_Global_7d.csv",),
            api=("VIIRS_NOAA21_NRT",),
        ),
        Product(
            "firms_landsat",
            "landsat",
            dt.date(2022, 6, 20),
            nrt=(
                "landsat/csv/LANDSAT_USA_contiguous_and_Hawaii_7d.csv",
                "landsat/csv/LANDSAT_Alaska_7d.csv",
                "landsat/csv/LANDSAT_Canada_7d.csv",
            ),
            api=("LANDSAT_NRT",),
        ),
    )
}

_PLATFORMS = {
    "terra": "terra",
    "t": "terra",
    "aqua": "aqua",
    "a": "aqua",
    "n": "suomi_npp",
    "npp": "suomi_npp",
    "suomi npp": "suomi_npp",
    "n20": "noaa_20",
    "1": "noaa_20",
    "noaa-20": "noaa_20",
    "n21": "noaa_21",
    "2": "noaa_21",
    "noaa-21": "noaa_21",
    "l8": "landsat_8",
    "l9": "landsat_9",
}
_CATEGORIES = {"l": 0, "low": 0, "n": 1, "nominal": 1, "medium": 1, "h": 2, "high": 2}
_COLUMNS = {
    "latitude": "float64",
    "longitude": "float64",
    "brightness": "float32",
    "bright_ti4": "float32",
    "bright_t31": "float32",
    "bright_ti5": "float32",
    "scan": "float32",
    "track": "float32",
    "frp": "float32",
    "acq_date": "str",
    "acq_time": "str",
    "satellite": "str",
    "confidence": "str",
    "version": "str",
    "daynight": "str",
    "type": "float32",
}


# ------------------------------------------------------------------------------ parse


def read_csv(body: bytes | io.IOBase | str) -> pd.DataFrame:
    """A FIRMS CSV (archive, near-real-time or API) with the columns it has, typed."""
    if isinstance(body, bytes):
        body = io.BytesIO(body)
    frame = pd.read_csv(
        body,
        dtype={k: v if v != "str" else "string" for k, v in _COLUMNS.items()},
        usecols=lambda c: c in _COLUMNS,
        keep_default_na=True,
    )
    return frame


def to_detections(raw: pd.DataFrame, product: Product) -> pd.DataFrame:
    """FIRMS rows as columns of :data:`schema.DETECTION_VARIABLES` (plus ``src_*``)."""
    n = len(raw)
    if not n:
        return pd.DataFrame(
            {
                "time": pd.Series([], dtype="datetime64[ns]"),
                "latitude": pd.Series([], dtype="float64"),
                "longitude": pd.Series([], dtype="float64"),
                "platform": pd.Series([], dtype="int8"),
            }
        )
    hhmm = raw["acq_time"].astype(str).str.zfill(4)
    when = pd.to_datetime(
        raw["acq_date"].astype(str) + " " + hhmm.str[:2] + ":" + hhmm.str[2:],
        format="%Y-%m-%d %H:%M",
    )
    satellites = raw["satellite"].astype(str).str.strip().str.lower()
    unknown = sorted(set(satellites) - set(_PLATFORMS))
    if unknown:
        raise ValueError(f"{product.source}: unknown satellite(s) {unknown}")
    platform = satellites.map(lambda s: schema.PLATFORMS[_PLATFORMS[s]]).astype("int8")
    out = {
        "time": when.to_numpy(dtype="datetime64[ns]"),
        "latitude": raw["latitude"].to_numpy("float64"),
        "longitude": raw["longitude"].to_numpy("float64"),
        "platform": platform.to_numpy(),
        "day_night": raw["daynight"]
        .astype(str)
        .str.upper()
        .map({"D": 1, "N": 0})
        .fillna(-1)
        .astype("int8")
        .to_numpy(),
    }
    confidence = raw["confidence"].astype(str).str.strip().str.lower()
    if product.instrument == "modis":
        percent = pd.to_numeric(confidence, errors="coerce").to_numpy("float64")
        out["confidence"] = schema.confidence_from_percent(np.nan_to_num(percent, nan=50))
        out["confidence_native"] = np.nan_to_num(percent, nan=-1).astype("int16")
    else:
        codes = confidence.map(_CATEGORIES)
        if codes.isna().any():
            bad = sorted(set(confidence[codes.isna()]))
            raise ValueError(f"{product.source}: unknown confidence value(s) {bad}")
        out["confidence"] = codes.to_numpy("int8")
        out["confidence_native"] = codes.to_numpy("int16")
    if product.instrument == "landsat":
        out["pixel_width_km"] = np.full(n, 0.03, dtype="float32")
        out["pixel_height_km"] = np.full(n, 0.03, dtype="float32")
    else:
        out["pixel_width_km"] = raw["scan"].to_numpy("float32")
        out["pixel_height_km"] = raw["track"].to_numpy("float32")
        out["frp"] = raw["frp"].to_numpy("float32")
        mir, tir = (
            ("brightness", "bright_t31")
            if product.instrument == "modis"
            else (
                "bright_ti4",
                "bright_ti5",
            )
        )
        out["brightness_temperature"] = raw[mir].to_numpy("float32")
        out["src_brightness_temperature_11um"] = raw[tir].to_numpy("float32")
    kind = raw["type"] if "type" in raw else pd.Series(np.nan, index=raw.index)
    out["src_type"] = kind.fillna(-1).to_numpy().astype("int8")
    version = raw["version"].astype(str) if "version" in raw else pd.Series("NRT", index=raw.index)
    nrt = version.str.upper().str.contains("NRT") | (product.instrument == "landsat")
    out["src_nrt"] = nrt.to_numpy().astype("int8")
    return pd.DataFrame(out)


# ------------------------------------------------------------------------------ write


def write_day(
    product: Product,
    day: dt.date,
    rows: pd.DataFrame,
    repo,
    origin: str,
    also: Sequence[dt.date] = (),
) -> int | None:
    """One day's detections (``rows`` from :func:`to_detections`); None if not written.

    With ``also``, ``rows`` cover those days too, and all are recorded in one commit.
    """
    ds = schema.detections_dataset(rows, product.source)
    ds["src_brightness_temperature_11um"] = ds.get(
        "src_brightness_temperature_11um",
        ds["brightness_temperature"] * np.float32("nan"),
    )
    ds["src_brightness_temperature_11um"].attrs.update(
        units="K", long_name="brightness temperature of the ~11 um channel"
    )
    for name, long_name in (
        (
            "src_type",
            "0 vegetation fire, 1 active volcano, 2 other static land source, "
            "3 offshore, -1 not given",
        ),
        ("src_nrt", "1 near-real-time processing, 0 standard processing"),
    ):
        if name not in ds:
            ds[name] = ("detection", np.full(ds.sizes["detection"], -1, dtype="int8"))
        ds[name].attrs.update(long_name=long_name)
    ds.attrs.update(
        title=f"FIRMS {product.source.removeprefix('firms_')} active-fire detections",
        source_product=origin,
        institution="NASA FIRMS (LANCE / Earthdata)",
    )
    extra = [d.isoformat() for d in also]
    if store.write(repo, ds, day.isoformat(), product.source, also=extra):
        span = f"{day} .. {max(also)}" if also else f"{day}"
        logger.info(f"{product.source} {span}: {ds.sizes['detection']:,} detection(s) ({origin})")
        return ds.sizes["detection"]
    return None


def write_days(
    product: Product,
    rows: pd.DataFrame,
    days: Iterable[dt.date],
    repo,
    done: set[str],
    origin: str,
) -> int:
    """Write the ``days`` not yet ``done`` from ``rows`` in one commit (no rows: no fires).

    One commit for all of them rewrites the store's last chunks once, not once a day: a
    year of daily appends left ~8 times the live data in superseded chunk versions.
    Days without rows are recorded only once the store has rows (see :func:`store.write`).
    """
    pending = sorted(d for d in days if d.isoformat() not in done)
    if not pending:
        return 0
    when = pd.DatetimeIndex(rows["time"]).normalize().date if len(rows) else np.array([])
    keep = np.isin(when, pending) if len(rows) else np.zeros(0, dtype=bool)
    written = write_day(product, pending[0], rows[keep], repo, origin, also=pending[1:])
    if written is None:
        return 0
    done.update(d.isoformat() for d in pending)
    return written


# ---------------------------------------------------------------------------- archive


def archive_url(product: Product, year: int) -> str:
    """The yearly archive zip of ``product``."""
    return f"{BASE}/data/country/zips/{product.archive}_{year}_all_countries.zip"


def archive_years(product: Product, today: dt.date, session=None) -> list[int]:
    """Years whose archive zip FIRMS has for ``product`` (none without an archive)."""
    if not product.archive:
        return []
    session = session or requests.Session()
    years = []
    for year in range(product.first_day.year, today.year + 1):
        response = session.head(archive_url(product, year), timeout=60, allow_redirects=True)
        if response.status_code == 200:
            years.append(year)
    return years


def spill_archive(path: pathlib.Path, product: Product, parts: pathlib.Path) -> dt.date | None:
    """Each country's rows of one yearly archive zip, as detections, into parquet files.

    A VIIRS year is ~25 million rows; held at once with pandas' working copies it needs
    ~7 GB, so the rows go to disk a country at a time and are read back a month at a
    time. Returns the last day with data (None if the archive is empty).
    """
    parts.mkdir(parents=True, exist_ok=True)
    last = None
    with zipfile.ZipFile(path) as zf:
        names = sorted(n for n in zf.namelist() if n.endswith(".csv"))
        for i, name in enumerate(names):
            with zf.open(name) as f:
                raw = read_csv(f)
            if not len(raw):
                continue
            rows = to_detections(raw, product)
            rows.to_parquet(parts / f"{i:04d}.parquet", index=False)
            day = pd.Timestamp(rows["time"].max()).date()
            last = day if last is None else max(last, day)
    return last


def read_spilled(parts: pathlib.Path, start: dt.date, end: dt.date) -> pd.DataFrame | None:
    """Spilled rows with ``start <= time < end``; None if nothing was spilled."""
    import pyarrow.dataset as pads

    files = sorted(parts.glob("*.parquet"))
    if not files:
        return None
    table = pads.dataset(files, format="parquet").to_table(
        filter=(pads.field("time") >= pd.Timestamp(start))
        & (pads.field("time") < pd.Timestamp(end))
    )
    return table.to_pandas()


def write_archive_year(
    product: Product, year: int, repo, done: set[str], temp_dir: pathlib.Path | None = None
) -> int:
    """One year of ``product``'s archive, a month at a time; detections written."""
    url = archive_url(product, year)
    with tempfile.TemporaryDirectory(dir=temp_dir, prefix="firms-") as tmp:
        path = download_one(url, pathlib.Path(tmp) / url.rsplit("/", 1)[1], timeout=HTTP_TIMEOUT)
        if path is None:
            raise RuntimeError(f"could not download {url}")
        parts = pathlib.Path(tmp) / "parts"
        last = spill_archive(path, product, parts)
        path.unlink()
        if last is None:
            logger.warning(f"{product.source} {year}: the archive holds no rows")
            return 0
        # The year's archive ends where its data ends (the current year's is partial).
        first = max(product.first_day, dt.date(year, 1, 1))
        total = 0
        for month in pd.date_range(first.replace(day=1), last, freq="MS").date:
            end = (pd.Timestamp(month) + pd.offsets.MonthBegin()).date()
            days = pd.date_range(max(month, first), min(end - dt.timedelta(days=1), last)).date
            if all(d.isoformat() in done for d in days):
                continue
            rows = read_spilled(parts, month, end)
            total += write_days(product, rows, days, repo, done, url)
        return total


# -------------------------------------------------------------------- near real time


def _covered(modified: dt.datetime) -> set[dt.date]:
    """Days a 7-day file updated at ``modified`` holds completely and that have settled.

    The oldest date in the window may be cut short, so it is never counted.
    """
    first = (modified - dt.timedelta(days=7)).date() + dt.timedelta(days=1)
    days = pd.date_range(first, modified.date()).date
    return {
        d
        for d in days
        if dt.datetime.combine(d, dt.time()) + dt.timedelta(days=1) + NRT_SETTLE <= modified
    }


def nrt_rows(
    product: Product, now: dt.datetime, session=None
) -> tuple[pd.DataFrame, list[dt.date]]:
    """The 7-day files' rows, and the days every one of the files covers completely.

    A file's window is set by when FIRMS last updated it (``Last-Modified``), not by its
    rows: a region may have no fires for days. A file without rows that has not been
    updated for a day is stale (S-NPP's after the satellite stopped), and covers nothing.
    """
    session = session or requests.Session()
    frames = []
    dates: set[dt.date] | None = None
    for path in product.nrt:
        response = session.get(f"{BASE}/data/active_fire/{path}", timeout=HTTP_TIMEOUT)
        response.raise_for_status()
        rows = to_detections(read_csv(response.content), product)
        frames.append(rows)
        header = response.headers.get("Last-Modified")
        modified = (
            email.utils.parsedate_to_datetime(header)
            .astimezone(dt.timezone.utc)
            .replace(tzinfo=None)
            if header
            else now
        )
        stale = now - modified > dt.timedelta(days=1)
        covered = set() if stale and rows.empty else _covered(min(modified, now))
        dates = covered if dates is None else dates & covered
    frames = [f for f in frames if len(f)] or frames[:1]
    return pd.concat(frames, ignore_index=True), sorted(dates or ())


def run_nrt(product: Product, repo, done: set[str], now: dt.datetime, session=None) -> int:
    """Write the near-real-time days that are complete and not yet written."""
    rows, dates = nrt_rows(product, now, session)
    return write_days(product, rows, dates, repo, done, f"{BASE}/data/active_fire/ (7d)")


# ------------------------------------------------------------------------------- API


def api_availability(key: str, session=None) -> dict[str, tuple[dt.date, dt.date]]:
    """First and last day the FIRMS API has for each source id."""
    session = session or requests.Session()
    response = session.get(f"{BASE}/api/data_availability/csv/{key}/all", timeout=60)
    response.raise_for_status()
    table = pd.read_csv(io.BytesIO(response.content))
    return {
        row.data_id: (pd.Timestamp(row.min_date).date(), pd.Timestamp(row.max_date).date())
        for row in table.itertuples()
    }


def api_day(key: str, source_id: str, day: dt.date, session=None) -> pd.DataFrame:
    """One whole-world day of a FIRMS API source, as raw rows."""
    session = session or requests.Session()
    url = f"{BASE}/api/area/csv/{key}/{source_id}/world/1/{day.isoformat()}"
    response = session.get(url, timeout=HTTP_TIMEOUT)
    response.raise_for_status()
    text = response.content
    if not text.lstrip().startswith(b"latitude"):
        raise RuntimeError(f"FIRMS API {source_id} {day}: {text[:200]!r}")
    return read_csv(text)


def api_plan(
    product: Product, available: dict, done: set[str], before: dt.date
) -> list[tuple[dt.date, str]]:
    """(day, API source) for each day before ``before`` not written, preferred source first."""
    plan = {}
    for source_id in reversed(product.api):  # the preferred source overrides
        if source_id not in available:
            continue
        first, last = available[source_id]
        first = max(first, product.first_day)
        for day in pd.date_range(first, min(last, before - dt.timedelta(days=1))).date:
            if day.isoformat() not in done:
                plan[day] = source_id
    return sorted(plan.items(), reverse=True)  # newest first


# ---------------------------------------------------------------------------- driver


def run(
    sources: Sequence[str],
    config=None,
    now: dt.datetime | None = None,
    max_archive_years: int | None = 1,
    max_api_days: int | None = 200,
) -> int:
    """One pass: near-real-time days, then a bounded amount of archive and API backfill.

    The backfill is bounded so a pass returns to the near-real-time files (seven days
    long) well before they roll on.
    """
    config = config or get_config()
    now = now or dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    session = requests.Session()
    key = config.credentials.firms_map_key
    available = None
    total = 0
    for source in sources:
        product = PRODUCTS[source]
        repo = store.repo("detections", product.source, config)
        done = store.written(repo)
        try:
            total += run_nrt(product, repo, done, now, session)
        except Exception as exc:  # noqa: BLE001 - the backfill still runs
            logger.exception(f"{source} near-real-time: {type(exc).__name__}: {exc}")
        years = [
            y
            for y in archive_years(product, now.date(), session)
            if any(
                d.isoformat() not in done
                for d in pd.date_range(
                    max(product.first_day, dt.date(y, 1, 1)), dt.date(y, 12, 31)
                ).date
                if d < now.date()
            )
        ]
        for year in years[:max_archive_years]:
            try:
                total += write_archive_year(product, year, repo, done, config.scratch_dir)
            except Exception as exc:  # noqa: BLE001 - one year must not stop the rest
                logger.exception(f"{source} {year}: {type(exc).__name__}: {exc}")
        if years[max_archive_years or len(years) :]:
            continue  # the API only fills what the archive cannot
        if not key or not product.api:
            continue
        if available is None:
            available = api_availability(key, session)
        oldest_nrt = (now - dt.timedelta(days=6)).date()
        plan = api_plan(product, available, done, oldest_nrt)
        for day, source_id in plan[:max_api_days]:
            try:
                raw = api_day(key, source_id, day, session)
                rows = to_detections(raw, product)
                written = write_day(product, day, rows, repo, f"{BASE}/api/area ({source_id})")
                if written is not None:
                    done.add(day.isoformat())
                    total += written
            except Exception as exc:  # noqa: BLE001 - one day must not stop the rest
                logger.exception(f"{source} {day} ({source_id}): {type(exc).__name__}: {exc}")
            time.sleep(API_PAUSE)
    if not key:
        logger.info("FIRMS_MAP_KEY is not set: NOAA-21, Landsat and current-year gaps wait")
    return total


def main(argv: Sequence[str] | None = None) -> int:
    """Command line: one pass, or ``--follow`` (hourly once the backlog is done)."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--sources", default=",".join(PRODUCTS))
    parser.add_argument("--follow", action="store_true")
    args = parser.parse_args(argv)
    sources = args.sources.split(",")
    unknown = sorted(set(sources) - set(PRODUCTS))
    if unknown:
        parser.error(f"unknown source(s) {unknown}; choose from {sorted(PRODUCTS)}")
    config = get_config()
    while True:
        written = run(sources, config)
        logger.info(f"firms: pass done, {written:,} detection(s)")
        if not args.follow:
            return 0
        if written:
            continue  # backlog left: go straight on
        for _ in range(6):  # an hour, saying so every ten minutes for the stall guard
            time.sleep(600)
            logger.info("firms: waiting for the next pass")


if __name__ == "__main__":
    sys.exit(main())
