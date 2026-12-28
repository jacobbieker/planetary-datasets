"""What the agency perimeter copiers (NIFC, MTBS, CAL FIRE, NBAC, EFFIS) share.

Agency perimeter collections are tables of polygons that are corrected, replaced and
added to in place. Each copier turns a table into shared-layout rows
(:func:`planetary_datasets.fire.schema.perimeters_dataset`) with a ``src_version``
naming the row's version, then :func:`write_new` appends the versions the store lacks.
Copying again is therefore always safe, and a polygon replaced in the source keeps its
earlier versions in the store.

``fire_id`` is the fire's IRWIN id (the US incident id the agencies share) where a row
has one, upper case and without braces, so the same fire matches across sources.
"""

from __future__ import annotations

import datetime as dt
from typing import Callable, Sequence

import numpy as np
import pandas as pd
import requests
import shapely
import zarr
from loguru import logger

from planetary_datasets.common import arcgis
from planetary_datasets.common.store import STORE_READ_ERRORS
from planetary_datasets.fire import schema, store

ACRE_KM2 = 0.0040468564224
HECTARE_KM2 = 0.01
#: Rows written a commit, so a first copy of a large table is not one huge commit.
COMMIT_ROWS = 2000
_EARLIEST = pd.Timestamp("1900-01-01")


def column(frame: pd.DataFrame, name: str) -> pd.Series:
    """``frame[name]``, or all missing if the table has no such column."""
    if name in frame.columns:
        return frame[name]
    return pd.Series([None] * len(frame), index=frame.index, dtype=object)


def text(values) -> pd.Series:
    """Strings, stripped, with missing values (and the ``' '`` some tables use) empty."""
    values = pd.Series(values)
    return values.astype(object).where(values.notna(), "").astype(str).str.strip()


def irwin_ids(values) -> pd.Series:
    """IRWIN ids upper case and without braces; empty where missing."""
    return text(values).str.strip("{}").str.upper()


def fire_ids(irwin, other) -> pd.Series:
    """The IRWIN id where there is one, else the source's own id."""
    irwin = irwin_ids(irwin)
    return irwin.where(irwin != "", text(other))


def plausible(times, now: dt.datetime) -> np.ndarray:
    """Naive UTC times with those before 1900 or after ``now`` plus a day as NaT."""
    times = pd.Series(pd.to_datetime(times), dtype="datetime64[ns]")
    bad = (times < _EARLIEST) | (times > pd.Timestamp(now + dt.timedelta(days=1)))
    return times.mask(bad).to_numpy("datetime64[ns]")


def epoch_ms(values, now: dt.datetime) -> np.ndarray:
    """Milliseconds since 1970 (UTC, as ArcGIS gives dates) as :func:`plausible` times."""
    ms = pd.to_numeric(pd.Series(values), errors="coerce").to_numpy("float64")
    # Years like 0202 or 9999 would overflow nanoseconds, so drop them first. The cast is
    # done here: pandas' unit path once raised FloatingPointError on a valid layer.
    lo, hi = (pd.Timestamp(t).value // 1_000_000 for t in ("1900-01-01", "2200-01-01"))
    ok = (ms >= lo) & (ms < hi)
    times = np.full(len(ms), np.datetime64("NaT", "ms"))
    times[ok] = np.round(ms[ok]).astype("int64").astype("datetime64[ms]")
    return plausible(times, now)


def parse_times(values, fmt: str, now: dt.datetime, width: int | None = None) -> np.ndarray:
    """Date strings in ``fmt`` (the first ``width`` characters) as :func:`plausible` times."""
    strings = text(values)
    if width is not None:
        strings = strings.str[:width]
    return plausible(pd.to_datetime(strings, format=fmt, errors="coerce"), now)


def versions(frame: pd.DataFrame, prefix: str, *columns: str) -> pd.Series:
    """``src_version`` of each row: ``prefix`` and the given columns, joined by ``|``.

    Floats are written to six significant figures, so a value read back from a
    different format still names the same version.
    """
    parts = [pd.Series(prefix, index=frame.index)]
    for name in columns:
        values = column(frame, name)
        if pd.api.types.is_float_dtype(values):
            values = values.map(lambda v: "" if pd.isna(v) else f"{v:.6g}")
        parts.append(text(values))
    return pd.concat(parts, axis=1).agg("|".join, axis=1)


def stored_versions(repo) -> set[str]:
    """``src_version`` of every row the store holds."""
    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError, FileNotFoundError):
        return set()
    if "src_version" not in group:
        return set()
    return {str(v) for v in group["src_version"][:]}


#: Most a downloaded file may lack of its shapes before the copy is refused.
MAX_MISSING_SHAPES = 0.01


class MissingShapes(RuntimeError):
    """A downloaded layer lacks the shapes of too many rows (a damaged download)."""


def require_shapes(geometry: np.ndarray, source: str, limit: float = MAX_MISSING_SHAPES) -> None:
    """Raise :class:`MissingShapes` if more than ``limit`` of ``geometry`` is missing.

    A damaged download (EFFIS, 2026-12-16) read with its attributes intact and no shapes,
    and was ledgered as copied with nothing written; raising keeps it out of the ledger,
    so the next run downloads it again.
    """
    missing = int(np.sum(shapely.is_missing(geometry) | shapely.is_empty(geometry)))
    if len(geometry) and missing > limit * len(geometry):
        raise MissingShapes(f"{source}: {missing:,} of {len(geometry):,} rows have no shape")


def write_new(
    repo,
    rows: pd.DataFrame,
    shapes: Callable[[pd.DataFrame], Sequence],
    source: str,
    attrs: dict,
    have: set[str],
) -> int:
    """Append the rows whose ``src_version`` is not in ``have``; rows written.

    ``rows`` holds shared-layout columns (and ``src_version``) plus any private columns
    starting with ``_`` that ``shapes`` needs; ``shapes(part)`` returns one lon/lat
    polygon (or None) for each row of ``part``. Rows without a shape are skipped. Rows go
    in commits of :data:`COMMIT_ROWS`, and ``have`` grows with each commit, so an
    interrupted copy resumes where it stopped.
    """
    rows = rows[~rows["src_version"].isin(have)].drop_duplicates("src_version")
    written = 0
    for start in range(0, len(rows), COMMIT_ROWS):
        part = rows.iloc[start : start + COMMIT_ROWS]
        geoms = list(shapes(part))
        keep = np.array([g is not None and not g.is_empty for g in geoms], dtype=bool)
        if not keep.all():
            logger.debug(f"{source}: {int((~keep).sum())} row(s) without a shape skipped")
        part = part[keep]
        if part.empty:
            continue
        part = part.drop(columns=[c for c in part.columns if c.startswith("_")])
        ds = schema.perimeters_dataset(part, [g for g, k in zip(geoms, keep) if k], source)
        ds.attrs.update(attrs)
        if store.write(repo, ds, None, source):
            have.update(part["src_version"])
            written += len(part)
            logger.info(f"{source}: {written:,}/{len(rows):,} new row(s) written")
    return written


def copy_layer(
    repo,
    layer: str,
    rows: Callable[[pd.DataFrame], pd.DataFrame],
    source: str,
    attrs: dict,
    have: set[str],
    session: requests.Session | None = None,
) -> int:
    """Copy the row versions of an ArcGIS feature layer the store lacks; rows written.

    Every row's attributes are read (cheap), turned into shared-layout columns by
    ``rows`` (given the table with lower-case field names), and shapes are fetched only
    for the versions not in ``have``.
    """
    session = session or requests.Session()
    id_field, ids = arcgis.object_ids(layer, session=session)
    if not ids:
        return 0
    frame = arcgis.attributes(layer, ids, session=session)
    frame.columns = [c.lower() for c in frame.columns]
    table = rows(frame)
    table["_oid"] = frame[id_field.lower()].to_numpy("int64")
    new = int((~table["src_version"].isin(have)).sum())
    logger.info(f"{source}: {layer.split('/services/')[-1]} has {len(frame):,} row(s), {new:,} new")

    def shapes(part: pd.DataFrame) -> list:
        found: dict[int, object] = {}
        for batch in arcgis.shapes(layer, id_field, part["_oid"].tolist(), session=session):
            found.update(batch)
        return [found.get(int(oid)) for oid in part["_oid"]]

    return write_new(repo, table, shapes, source, attrs, have)
