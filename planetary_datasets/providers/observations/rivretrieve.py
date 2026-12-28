"""River-gauge discharge, stage and water temperature from national agencies, via RivRetrieve.

RivRetrieve (https://github.com/RivRetrieve/RivRetrieve, MIT; the Python package is
``rivretrieve``) wraps the public APIs and bulk archives of national hydrological
agencies behind one interface, with a station catalogue and the publishers' quality
annotations. This module copies its observations into one store, one provider at a time.

The MIT licence covers RivRetrieve's code only. The data stay under each agency's terms,
recorded in :data:`TERMS`. A provider whose terms forbid redistribution, are non-commercial,
need an account, or are not established is marked ``mirror=False`` and is refused here: read
it locally through ``rivretrieve`` instead. US NWIS is not here either; it has its own store
(``bkr/obs/hydrology/usgs_nwis_dv.icechunk``). ``rivretrieve`` needs Python 3.13 or later and
is imported only when a partition is processed.

Layout. One store, ``bkr/obs/hydrology/rivretrieve.icechunk``, with one group per quantity
(``discharge`` in m3/s, ``stage`` in m, ``temperature`` in degC), each flat with three
growing dimensions like the AirNow store:

* ``observation`` -- ``time``, ``series_index`` (row on ``series``), ``value`` (float64, in
  the group's unit) and ``quality``, the publisher's annotations of that value as
  ``name=value`` pairs joined by ``;`` (empty when the provider publishes none; the names
  are the provider's, see ``rivretrieve.annotations``).
* ``series`` -- one row per published series, written when first seen and never changed:
  provider, station, product, variant, frequency, statistic, the source unit and time zone,
  the station's name, water body, coordinates, CRS, drainage area (km2), elevation (m) and
  datum, the provider's licence and ``time_basis``.
* ``day`` -- ``day_date``, ``day_start`` and ``day_count`` for each day written.

Time. Instantaneous series (sub-daily, or of unstated frequency) are converted to UTC from
the zone the agency states. Daily and coarser series keep the agency's day label (midnight
of the local day it summarises), because converting it would shift the day;
``time_basis`` says which (``utc`` or ``day_label``) and ``time_zone`` is the stated zone.
Rows in an unknown zone are dropped and counted in the log.

Partitions. One provider, one month (sub-daily providers) or year (daily ones), recorded
in each group's ledger as ``<provider>/<period>``. A period is read once it ended
:data:`SETTLE` ago; agencies revise recent values, and the store never rewrites a period.
One writer per store: run providers one after another.
"""

from __future__ import annotations

import datetime
import pathlib
from dataclasses import dataclass
from typing import Dict, Iterable, List

import icechunk
import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common import multidim
from planetary_datasets.providers.observations._points import naive_utc
from planetary_datasets.providers.observations._series import (
    describe,
    open_series,
    series_dataset,
    stored_series,
)

STORE_PREFIX = "bkr/obs/hydrology/rivretrieve.icechunk"
#: Quantity groups of the store, with the unit RivRetrieve normalises each to.
GROUPS = {"discharge": "m3/s", "stage": "m", "temperature": "degC"}
#: Stations fetched per request batch, to bound memory.
STATION_BATCH = 200
#: How long after a period ends it is read.
SETTLE = pd.Timedelta(3, "D")
DAILY_OR_COARSER = ("P1D", "P1W", "P1M", "P1Y")

SERIES_COLUMNS = (
    "series_key",
    "provider_id",
    "station_id",
    "product_id",
    "variant",
    "frequency",
    "statistic",
    "source_unit",
    "time_zone",
    "time_basis",
    "station_name",
    "water_body_name",
    "latitude",
    "longitude",
    "crs",
    "drainage_area_km2",
    "elevation_m",
    "elevation_datum",
    "licence",
)
_SERIES_FLOATS = ("latitude", "longitude", "drainage_area_km2", "elevation_m")
OBS_COLUMNS = ("value", "quality")

STORE_ATTRS = {
    "title": "River-gauge observations from national agencies, via RivRetrieve",
    "source": "https://github.com/RivRetrieve/RivRetrieve",
    "licence": (
        "RivRetrieve code is MIT. Each series' data are under its provider's licence, in the "
        "series' 'licence' column; only providers that allow redistribution are copied."
    ),
}
DESCRIPTIONS: Dict[str, Dict[str, str]] = {
    "time": {"long_name": "observation time; UTC, or the local day label (see time_basis)"},
    "series_index": {"long_name": "row of this value's series on the series dimension"},
    "value": {"long_name": "observed value, in the unit of its group"},
    "quality": {"long_name": "publisher annotations of the value, name=value pairs joined by ;"},
    "latitude": {"units": "degrees_north"},
    "longitude": {"units": "degrees_east"},
    "drainage_area_km2": {"long_name": "gross catchment area", "units": "km2"},
    "elevation_m": {"long_name": "gauge elevation", "units": "m"},
}


@dataclass(frozen=True)
class Terms:
    """One provider's data terms, as RivRetrieve's provider page records them.

    Attributes:
        licence: Licence or terms name.
        url: Where the licence or terms are published.
        mirror: Whether this store may hold the data (redistribution allowed, not
            non-commercial, no account needed).
        window: ``"M"`` or ``"Y"``, the length of one partition.
        note: Why a provider is not mirrored, or a condition on it.
    """

    licence: str
    url: str
    mirror: bool
    window: str = "Y"
    note: str = ""


CC_BY = "https://creativecommons.org/licenses/by/4.0/"
CC0 = "https://creativecommons.org/publicdomain/zero/1.0/"
CC_BY_SA = "https://creativecommons.org/licenses/by-sa/4.0/"
OGL_UK = "https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/"
_DOCS = "https://github.com/RivRetrieve/RivRetrieve/blob/main/docs/providers/"


def _page(provider: str) -> str:
    return f"{_DOCS}{provider}.md"


#: Every RivRetrieve provider except ``usgs_nwis`` (own store), by data terms.
TERMS: Dict[str, Terms] = {
    "ar_ina": Terms("CC BY 4.0", CC_BY, True),
    "ar_snih": Terms(
        "SNIH open-data terms (redistribution allowed, attribution)",
        "https://snih.hidricosargentina.gob.ar/Terminos.aspx",
        True,
        note="attribute SIPH and contributing networks, with last-update date",
    ),
    "at_ehyd": Terms(
        "CC BY 4.0",
        CC_BY,
        True,
        note="portal terms forbid automated extraction outside its download endpoints",
    ),
    "au_bom": Terms("CC BY 4.0", CC_BY, True),
    "ba_fhmzbih": Terms("none stated", _page("ba_fhmzbih"), False, note="no reuse licence"),
    "be_wal": Terms(
        "SPW terms",
        _page("be_wal"),
        False,
        note="third-party redistribution needs prior SPW authorisation",
    ),
    "bg_nimh": Terms("NIMH Open Data Terms", _page("bg_nimh"), True, note="attribution"),
    "br_ana": Terms(
        "open data, free of restriction", _page("br_ana"), False, note="needs a registered account"
    ),
    "ca_eccc": Terms(
        "Open Government Licence - Canada",
        "https://open.canada.ca/en/open-government-licence-canada",
        True,
    ),
    "ch_foen": Terms(
        "FOEN terms (commercial and non-commercial use, attribution)", _page("ch_foen"), True
    ),
    "cl_dga": Terms(
        "MOP non-commercial reproduction with citation",
        _page("cl_dga"),
        False,
        note="non-commercial; commercial reuse unestablished",
    ),
    "co_ideam": Terms("CC BY-SA 4.0", CC_BY_SA, True, note="share-alike"),
    "cz_chmi": Terms("CC BY 4.0", CC_BY, True),
    "de_bayern": Terms("CC BY 4.0", CC_BY, True),
    "de_niwis": Terms(
        "per-station: DL-DE Zero/By 2.0, CC BY 4.0, CC BY-SA 3.0",
        "https://niwis-online.de/redaktion/seitenlink/NUTZUNGSBEDINGUNGEN",
        True,
        note="licence differs by station; ten gauges are share-alike",
    ),
    "de_pegelonline": Terms(
        "Datenlizenz Deutschland Zero 2.0", "https://www.govdata.de/dl-de/zero-2-0", True, "M"
    ),
    "de_rlp": Terms("CC BY 4.0", CC_BY, True),
    "dk_vanda": Terms("CC0 1.0", CC0, True),
    "ee_est": Terms("CC BY 4.0", CC_BY, True),
    "es_aca": Terms(
        "Llicencia oberta d'us d'informacio (Law 37/2007), attribution",
        _page("es_aca"),
        True,
        note="source, last-update date and no-alteration conditions",
    ),
    "es_cedex": Terms("Ley 37/2007 reuse, attribution to MITECO", _page("es_cedex"), True),
    "fi_syke": Terms("CC BY 4.0", CC_BY, True),
    "fr_hubeau": Terms(
        "Licence ouverte Etalab", "https://www.etalab.gouv.fr/licence-ouverte-open-licence/", True
    ),
    "fr_hydroportail": Terms(
        "not established", _page("fr_hydroportail"), False, note="no reuse licence established"
    ),
    "ie_opw": Terms("CC BY 4.0", CC_BY, True, note="OPW asks automated users to notify it"),
    "il_iwa": Terms("Data.Gov.il Open Data License, attribution", _page("il_iwa"), True),
    "is_imo": Terms("CC BY 4.0", CC_BY, True, "M"),
    "it_arpae": Terms("CC BY 4.0", CC_BY, True),
    "it_bolzano": Terms("CC0 1.0", CC0, True),
    "it_piemonte": Terms("CC BY 4.0", CC_BY, True),
    "it_sir": Terms("CC BY-SA 4.0", CC_BY_SA, True, note="share-alike"),
    "lt_lhmt": Terms("CC BY-SA 4.0", CC_BY_SA, True, note="share-alike"),
    "lv_lvgmc": Terms("CC0 1.0", CC0, True),
    "nl_rws": Terms("Public Domain Mark / CC0 1.0", CC0, True),
    "no_nve": Terms("NLOD", "https://data.norge.no/nlod/en/2.0", False, note="needs an API key"),
    "pe_senamhi": Terms(
        "user-responsibility notice only",
        _page("pe_senamhi"),
        False,
        note="no reuse licence; 1 request/s, no datacenter IPs",
    ),
    "pl_imgw": Terms(
        "IMGW-PIB data regulations",
        _page("pl_imgw"),
        False,
        note="conditional free use; business use needs an agreement",
    ),
    "se_smhi": Terms("CC BY 4.0 SE", "https://creativecommons.org/licenses/by/4.0/deed.sv", True),
    "si_arso": Terms("CC BY 4.0", CC_BY, True),
    "th_thaiwater": Terms(
        "none found", _page("th_thaiwater"), False, note="no licence or citation request found"
    ),
    "uk_ea": Terms("Open Government Licence v3", OGL_UK, True, "M"),
    "uk_nrfa": Terms(
        "NRFA click-through licence",
        _page("uk_nrfa"),
        False,
        note="30-day client cache limit",
    ),
}


def terms_for(provider: str) -> Terms:
    """The provider's terms.

    Raises:
        ValueError: The provider is unknown, or its terms do not allow it here.
    """
    if provider not in TERMS:
        raise ValueError(f"rivretrieve: no terms recorded for provider {provider!r}")
    terms = TERMS[provider]
    if not terms.mirror:
        raise ValueError(
            f"rivretrieve: {provider} is not mirrored ({terms.licence}; {terms.note}); "
            "read it locally with rivretrieve instead"
        )
    return terms


def period_bounds(label: str, window: str) -> tuple[pd.Timestamp, pd.Timestamp]:
    """First and last day (inclusive) of a partition label, ``YYYY`` or ``YYYY-MM``."""
    if window == "Y":
        first = pd.Timestamp(f"{label}-01-01")
        return first, first + pd.offsets.YearEnd(0)
    first = pd.Timestamp(f"{label}-01")
    return first, first + pd.offsets.MonthEnd(0)


def period_label(it: pd.Timestamp, window: str) -> str:
    """The partition label of the period holding ``it``."""
    return f"{naive_utc(it):%Y}" if window == "Y" else f"{naive_utc(it):%Y-%m}"


def _to_utc(frame, zone_col: str = "time_zone"):
    """UTC times of the rows of a polars frame, from the zone each row states.

    Returns:
        The frame with ``time`` in naive UTC; rows in an unknown zone are dropped.
    """
    import polars as pl

    parts = []
    dropped = 0
    for (zone,), part in frame.group_by([zone_col]):
        if zone in (None, "unknown"):
            dropped += part.height
            continue
        if zone[0] in "+-":
            hours, minutes = zone[1:].split(":")
            sign = -1 if zone[0] == "-" else 1
            delta = datetime.timedelta(hours=int(hours), minutes=int(minutes))
            part = part.with_columns((pl.col("time") - sign * delta).alias("time"))
        else:
            part = part.with_columns(
                pl.col("time")
                .dt.replace_time_zone(zone, ambiguous="earliest", non_existent="null")
                .dt.convert_time_zone("UTC")
                .dt.replace_time_zone(None)
            ).drop_nulls("time")
        parts.append(part)
    if dropped:
        logger.warning(f"rivretrieve: dropped {dropped} row(s) in an unknown time zone")
    return pl.concat(parts) if parts else frame.clear()


def _quality(frame) -> "pd.Series":
    """The publisher annotation columns of a result frame as one ``name=value;...`` string."""
    import polars as pl

    base = {
        "time",
        "time_zone",
        "station_id",
        "product_id",
        "series_id",
        "facts_id",
        "quantity",
        "source_unit",
        "unit",
        "value",
    }
    terms = []
    for name in frame.columns:
        if name in base:
            continue
        col = pl.col(name)
        if isinstance(frame.schema[name], pl.List):
            col = col.list.join(",")
        terms.append(
            pl.when(col.is_not_null()).then(pl.lit(f"{name}=") + col.cast(pl.Utf8)).otherwise(None)
        )
    if not terms:
        return pd.Series([""] * frame.height, dtype=object)
    joined = frame.select(pl.concat_str(terms, separator=";", ignore_nulls=True).alias("q"))["q"]
    return joined.to_pandas().fillna("").astype(object)


def station_batches(stations: List[str], size: int = STATION_BATCH) -> Iterable[List[str]]:
    """``stations`` in batches of at most ``size``."""
    for start in range(0, len(stations), size):
        yield stations[start : start + size]


def provider_rows(provider: str, start: pd.Timestamp, end: pd.Timestamp) -> pd.DataFrame:
    """Every observation of a provider between two days, as one frame.

    Args:
        provider: RivRetrieve provider id (see :data:`TERMS`).
        start: First day, inclusive.
        end: Last day, inclusive.

    Returns:
        One row per value, with ``time``, ``quantity``, ``value``, ``quality`` and the
        series' :data:`SERIES_COLUMNS`.
    """
    import polars as pl
    import rivretrieve as rr

    terms = terms_for(provider)
    selection = rr.find(provider=provider)
    inventory = rr.series(selection)
    stations = sorted(set(inventory["station_id"].to_list()))
    out = []
    for batch in station_batches(stations):
        part = rr.pick(selection, station=batch)
        result = rr.fetch(part, start=f"{start:%Y-%m-%d}", end=f"{end:%Y-%m-%d}")
        if result.data.height == 0:
            continue
        data = result.to_polars(annotations=True)
        data = data.filter(pl.col("quantity").is_in(list(GROUPS)))
        if data.height == 0:
            continue
        data = data.with_columns(pl.Series("quality", _quality(data).to_numpy(), dtype=pl.Utf8))
        info = (
            rr.series(result)
            .select("series_id", "variant", "frequency", "statistic")
            .unique("series_id")
        )
        meta = rr.metadata(part).select(
            "station_id",
            "station_name",
            "water_body_name",
            "latitude",
            "longitude",
            "crs",
            "drainage_area_km2",
            "elevation_m",
            "elevation_datum",
        )
        data = data.join(info, on="series_id", how="left").join(meta, on="station_id", how="left")
        day_label = pl.col("frequency").is_in(DAILY_OR_COARSER).fill_null(False)
        label_part = data.filter(day_label).with_columns(pl.lit("day_label").alias("time_basis"))
        utc_part = _to_utc(data.filter(~day_label)).with_columns(pl.lit("utc").alias("time_basis"))
        out.append(pl.concat([label_part, utc_part], how="vertical_relaxed"))
    if not out:
        return pd.DataFrame()
    frame = pl.concat(out, how="vertical_relaxed").to_pandas()
    frame["provider_id"] = provider
    frame["licence"] = terms.licence
    frame["series_key"] = (
        provider + "|" + frame["station_id"].astype(str) + "|" + frame["series_id"].astype(str)
    )
    return frame


def series_table(rows: pd.DataFrame) -> tuple[pd.DataFrame, np.ndarray]:
    """The distinct series of ``rows``, and each row's position in that table."""
    codes = rows.groupby("series_key", sort=False).ngroup().to_numpy()
    _, first = np.unique(codes, return_index=True)
    table = rows.iloc[first]
    out = {}
    for name in SERIES_COLUMNS:
        if name in _SERIES_FLOATS:
            out[name] = pd.to_numeric(table[name], errors="coerce").to_numpy("float64")
        else:
            out[name] = (
                table[name]
                .astype(object)
                .where(table[name].notna(), "")
                .astype(str)
                .to_numpy(object)
            )
    return pd.DataFrame(out), codes


def to_dataset(
    rows: pd.DataFrame, group: str, stored_keys: np.ndarray, start: int, first_write: bool
) -> xr.Dataset:
    """One partition's rows of a group in the store's layout.

    Args:
        rows: From :func:`provider_rows`, for the group's quantity.
        group: ``discharge``, ``stage`` or ``temperature``.
        stored_keys: ``series_key`` as stored in the group, in order.
        start: The group's length on ``observation``, where these rows will begin.
        first_write: Whether the group is new, so its attributes are set.

    Returns:
        Variables on ``observation``, on ``series`` (new series only) and on ``day``.
    """
    table, codes = series_table(rows)
    ds = series_dataset(
        rows, table, codes, stored_keys, start, OBS_COLUMNS, SERIES_COLUMNS, f"rivretrieve {group}"
    )
    if first_write:
        ds.attrs.update(STORE_ATTRS)
        ds.attrs["group"] = group
        ds.attrs["unit"] = GROUPS[group]
    return describe(ds, DESCRIPTIONS)


def _table_dataset(frame: pd.DataFrame, dim: str) -> dict:
    out = {}
    for name in frame.columns:
        column = frame[name]
        values = (
            column.to_numpy()
            if column.dtype.kind in "fiubM"
            else column.astype(str).to_numpy(object)
        )
        out[f"{dim}__{name}"] = (dim, values)
    return out


def _frame(ds: xr.Dataset, dim: str) -> pd.DataFrame:
    prefix = f"{dim}__"
    return pd.DataFrame(
        {name[len(prefix) :]: ds[name].values for name in ds.data_vars if name.startswith(prefix)}
    )


class RivRetrieveProvider(BaseProvider):
    """One RivRetrieve provider's gauges into ``bkr/obs/hydrology/rivretrieve.icechunk``."""

    append_dim = "observation"
    store_prefix = STORE_PREFIX
    names_in_writer = True
    guard_memory = False

    def __init__(self, provider: str, config=None):
        """A provider bound to one RivRetrieve provider id.

        Raises:
            ValueError: The provider's terms do not allow it in this store.
        """
        super().__init__(config=config)
        self.terms = terms_for(provider)
        self.provider = provider
        self.name = f"rivretrieve_{provider}"

    def partition(self, it: pd.Timestamp) -> str:
        """The ledger entry of the period holding ``it``."""
        return f"{self.provider}/{period_label(it, self.terms.window)}"

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Periods not yet in all three groups' ledgers, once per period."""
        repo = self.get_icechunk_repo()
        done = [multidim.ledger(repo, group) for group in GROUPS]
        seen, todo = set(), []
        for it in desired:
            part = self.partition(it)
            if part not in seen and any(part not in d for d in done):
                seen.add(part)
                todo.append(it)
        return todo

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """One token for the period once it has settled; ``process`` does the fetching."""
        label = period_label(it, self.terms.window)
        _, last = period_bounds(label, self.terms.window)
        if last + pd.Timedelta(1, "D") + SETTLE > pd.Timestamp.now("UTC").tz_localize(None):
            logger.debug(f"{self.name}: {label} has not settled yet")
            return []
        return [f"rivretrieve://{self.provider}/{label}"]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """The period's rows of every quantity, on one dimension per group."""
        label = period_label(it, self.terms.window)
        first, last = period_bounds(label, self.terms.window)
        rows = provider_rows(self.provider, first, last)
        data = {}
        counts = {}
        for group in GROUPS:
            part = rows[rows["quantity"] == group] if len(rows) else rows
            counts[group] = len(part)
            if len(part):
                data.update(_table_dataset(part.reset_index(drop=True), group))
        ds = xr.Dataset(data)
        ds.attrs["rivretrieve_partition"] = f"{self.provider}/{label}"
        logger.info(f"{self.name}: {label}: {counts}")
        return ds

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append each group's rows with its ledger entry; record a group with no rows.

        Returns:
            True if any rows were written.
        """
        partition = processed.attrs["rivretrieve_partition"]
        written = False
        for group in GROUPS:
            if group not in processed.dims:
                multidim.mark_written(repo, partition, label=self.name, group=group)
                continue
            rows = _frame(processed, group)
            stored_keys, start, exists = stored_series(repo, group)
            ds = to_dataset(rows, group, stored_keys, start, not exists)
            written |= multidim.append_partition(
                repo, ds, partition, label=self.name, group=group, keep_dtypes=("value",)
            )
        return written


def open_rivretrieve(
    start,
    end,
    quantity: str = "discharge",
    provider: str | Iterable[str] | None = None,
    bbox: tuple[float, float, float, float] | None = None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """Values between two times, with their series' attributes, as one table.

    Only the days that hold such times are read, through the ``day`` index.

    Args:
        start: First time, inclusive.
        end: Last time, exclusive.
        quantity: ``discharge``, ``stage`` or ``temperature``.
        provider: Keep only these RivRetrieve providers.
        bbox: Keep only series inside ``(west, south, east, north)``, degrees.
        repo: The store; defaults to :data:`STORE_PREFIX` under the configured bucket.

    Returns:
        A dataset on ``observation`` with ``time``, ``value``, ``quality`` and the series'
        attributes, ordered by time.
    """
    if quantity not in GROUPS:
        raise ValueError(f"quantity must be one of {sorted(GROUPS)}, not {quantity!r}")
    if repo is None:
        from planetary_datasets.config import get_config

        repo = get_config().icechunk_repo(STORE_PREFIX)
    select = {}
    if provider is not None:
        select["provider_id"] = [provider] if isinstance(provider, str) else list(provider)
    return open_series(
        repo,
        quantity,
        start,
        end,
        OBS_COLUMNS,
        [c for c in SERIES_COLUMNS if c != "series_key"],
        select=select,
        bbox=bbox,
        # A day label is the local day, up to 14 hours before its UTC day.
        lookback=pd.Timedelta(1, "D"),
    )


__all__ = [
    "GROUPS",
    "RivRetrieveProvider",
    "STORE_PREFIX",
    "TERMS",
    "Terms",
    "open_rivretrieve",
    "provider_rows",
    "terms_for",
]
