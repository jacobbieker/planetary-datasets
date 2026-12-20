"""Catalog of the DWD ICON ``v1`` GRIB archives and their frozen store schemas.

DWD publishes ICON-Global (``icon``), ICON-ART (``icon-art``) and ICON-ART-EU
(``icon-art-eu``) on its open data server under the ``v1`` "path" layout::

    <model>/p/<PARAM>/r/<YYYY-MM-DDTHH:MM>/s/PT<HHH>H<MM>M.grib2
    <model>/p/<PARAM>/lvt1/<typeOfFirstFixedSurface>/lv1/<level>/r/<run>/s/PT<HHH>H00M.grib2
    <model>/p/<PARAM>/wvl1/<nm>/lvt1/<type>/lv1/<level>/r/<run>/s/PT<HHH>H00M.grib2

The ensembles (``icon-eps``, ``icon-art-eps``, ``icon-art-eu-eps``;
:data:`ENSEMBLE_MODELS`) add a member directory, ``.../r/<run>/e/<NN>/s/...``, and have
their own schemas. A field may have its own per-level lead times (``level_steps``):
ICON-ART-EPS publishes ``FI`` and ``RELHUM`` on most pressure levels at only some steps,
and on those levels not at all in the 06/18Z runs.

The live server (:data:`LIVE_ROOT`) keeps roughly the last day of runs. Source Cooperative
(:data:`ARCHIVE_ROOT`) holds a byte-for-byte mirror of it going back further, with gaps. The
mirror includes DWD's ``index.html`` listing pages and, in some trees, macOS ``._*`` files;
both are ignored.

This module answers two questions for the ICON v1 provider, without decoding any GRIB:

* For one init time, where do its files live and which source should be read
  (:func:`choose_source`, :func:`field_uri`)?
* Which fields make up a run, so every append to a store has the same variables, level axes
  and step axis (:func:`load_schema`, :meth:`ICONSchema.expected_fields`)?

The schemas are discovered from real reference runs by :func:`discover_schema` and frozen
as JSON in ``icon_v1_schemas/<model>.json``. Regenerate one with::

    python -m planetary_datasets.providers.icon_v1_catalog schema icon --source live

Each variable also records the precision it is stored at, ``float16`` or ``float32``, chosen
by sampling real fields (:func:`measure_precision`, :func:`classify_precision`) and kept
across rediscovery. Record or refresh it with::

    python -m planetary_datasets.providers.icon_v1_catalog precision icon icon-art icon-art-eu

Each model's grid eras are in :data:`ERAS`: ICON-ART and ICON-ART-EU moved to finer grids
with the 2026-10-06T00 run, and every run is described by its own era's schema
(:func:`era_for`, :func:`load_schema`). The old-grid schemas
(``icon-art_grid36.json``, ``icon-art-eu_grid51.json``) were discovered from the archive,
as the live server only has the current grid, from the three best-covered runs of each
cycle hour (:func:`rank_reference_runs`)::

    python -m planetary_datasets.providers.icon_v1_catalog schema icon-art-eu --era 51 \
        --source archive --allow-gaps
    python -m planetary_datasets.providers.icon_v1_catalog precision icon-art-eu --era 51 \
        --source archive

The committed current schemas come from the four runs on the live server, one per cycle hour. The
archive mirror often lacks whole parameters or levels of a run (ICON-Global especially),
which the discovery refuses as reference runs; the live server's finished runs are whole.
The cycle hours differ beyond the 00/12Z vs 06/18Z horizon: ICON-ART publishes ``RSTOM``
and ``ALHFL_BS`` at 00Z only. The step axis is the union over all variables, so it is longer
than ``T_2M``'s schedule where a field such as ``VMAX_10M`` stays hourly to the end.

Fields excluded from a schema:

* ``CLAT``/``CLON``: the cell-centre coordinates, kept apart as
  :attr:`ICONSchema.coordinate_params`.
* Fields not on the model's cell grid. ``ELAT``/``ELON`` (edge midpoints) and
  ``VLAT``/``VLON`` (vertices) are excluded by name; any other field is excluded when the
  GRIB2 grid section of its first file reports a ``numberOfDataPoints`` other than the
  model's cell count, or an unstructured-grid number other than the model's.
* Fields published under a layout :class:`FieldKey` cannot address: any directory beside
  ``r/``, ``lvt1/`` and ``wvl1/``.

The wavelength-resolved ICON-ART backscatter fields (``CEIL_BSC_DUST``, ``SAT_BSC_DUST``)
are published once per wavelength in nanometres under ``wvl1/<nm>/`` and are cataloged as
one variable per (param, level type, wavelength); see :attr:`FieldKey.wavelength`.
"""

from __future__ import annotations

import argparse
import dataclasses
import datetime as dt
import importlib.resources
import json
import pathlib
import re
import sys
import threading
import time
import urllib.parse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from functools import lru_cache
from html.parser import HTMLParser
from typing import Any, Callable, Collection, Iterable, Literal, Mapping, Sequence

import fsspec
import numpy as np
import pandas as pd
import requests
from loguru import logger

ARCHIVE_ROOT = "s3://us-west-2.opendata.source.coop/bkr/icon"
LIVE_ROOT = "https://opendata.dwd.de/weather/nwp/v1/m"
LIVE_RETENTION = pd.Timedelta(24, "h")

Source = Literal["archive", "live"]

#: Runs DWD publishes for these models.
CYCLE_HOURS: tuple[int, ...] = (0, 6, 12, 18)

#: 00Z and 12Z share a forecast horizon, as do 06Z and 18Z. A schema discovered without a
#: reference run for some hour copies that hour from its partner.
CYCLE_PARTNER: dict[int, int] = {0: 12, 12: 0, 6: 18, 18: 6}

#: Cell-centre coordinates. Every run carries them at step 0; they are not data variables.
COORDINATE_PARAMS: tuple[str, str] = ("CLAT", "CLON")

#: Coordinates of the edge and vertex grids, which never match the cell grid.
NON_CELL_GRID_PARAMS: frozenset[str] = frozenset({"ELAT", "ELON", "VLAT", "VLON"})

#: Version of the JSON layout written by :func:`discover_schema`.
SCHEMA_FORMAT_VERSION = 1

#: Upper bound on concurrent listing requests against either source.
MAX_LISTING_WORKERS = 8

#: How long :func:`cached_runs` reuses a listing before asking the source again.
LISTING_TTL: dict[str, pd.Timedelta] = {
    "archive": pd.Timedelta(15, "min"),
    "live": pd.Timedelta(5, "min"),
}

#: Slack on top of :data:`LIVE_RETENTION` before a run is assumed gone from the live server
#: without asking it. Files expire by age from publication, which trails the init time.
LIVE_SLACK = pd.Timedelta(6, "h")

_RUN_FORMAT = "%Y-%m-%dT%H:%M"
_RUN_NAME = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}$")
_STEP_NAME = re.compile(r"^PT(\d{3})H(\d{2})M\.grib2$")
_GRIB_HEADER_BYTES = 1024
_HTTP_TIMEOUT = 30.0
_HTTP_RETRIES = 3
_SCHEMA_DIR = "icon_v1_schemas"

#: Lists the children of a model-relative directory (``p/T_2M/r``). Returns raw names as
#: the source gives them; raises :class:`FileNotFoundError` if the directory does not exist.
Lister = Callable[[str], list[str]]

#: Returns the first bytes of a model-relative file.
HeaderReader = Callable[[str], bytes]


class ListingError(RuntimeError):
    """A source could not be listed, so a run's absence from it proves nothing."""


class IncompleteReferenceRun(ValueError):
    """A reference run given to :func:`discover_schema` is missing files."""


# ---------------------------------------------------------------------------------------
# Models and field addressing
# ---------------------------------------------------------------------------------------


@dataclasses.dataclass(frozen=True)
class ICONModelSpec:
    """Static facts about one ICON model's v1 tree.

    Attributes:
        model: Directory name under :data:`ARCHIVE_ROOT` and :data:`LIVE_ROOT`.
        n_cells: Number of cells on the model's icosahedral grid.
        grid_number: GRIB2 ``numberOfGridUsed`` of the cell grid.
        archive_start: First run in the Source Cooperative archive.
        members: Ensemble members, numbered 1 to ``members``; 0 for a deterministic model.
    """

    model: str
    n_cells: int
    grid_number: int
    archive_start: pd.Timestamp
    members: int = 0


@dataclasses.dataclass(frozen=True)
class ICONEra:
    """A span of runs one model published on one grid, with one frozen schema.

    Attributes:
        start: First run of the era, or None for an era with no known beginning.
        grid_number: GRIB2 ``numberOfGridUsed`` of the cell grid.
        n_cells: Cells on that grid.
        schema: Stem of the era's schema JSON in ``icon_v1_schemas/``.
    """

    start: pd.Timestamp | None
    grid_number: int
    n_cells: int
    schema: str


#: The grids each model has published on, oldest first. An era runs until the next one
#: starts. :data:`MODELS` describes the current, last era.
#:
#: ICON-ART and ICON-ART-EU moved to finer grids with the 2026-10-06T00 run: ICON-ART from
#: grid 36 (737,280 cells) to grid 39 (1,310,720), ICON-ART-EU from grid 51 (571,088) to
#: grid 61 (1,013,404). Read from the CLAT headers of the archived runs: 2026-10-05T18 is
#: the last on the old grids, 2026-10-06T00 the first on the new.
ERAS: dict[str, tuple[ICONEra, ...]] = {
    "icon": (ICONEra(None, 26, 2_949_120, "icon"),),
    "icon-art": (
        ICONEra(None, 36, 737_280, "icon-art_grid36"),
        ICONEra(pd.Timestamp("2026-10-06T00:00"), 39, 1_310_720, "icon-art"),
    ),
    "icon-art-eu": (
        ICONEra(None, 51, 571_088, "icon-art-eu_grid51"),
        ICONEra(pd.Timestamp("2026-10-06T00:00"), 61, 1_013_404, "icon-art-eu"),
    ),
}

#: First run of each model in the Source Cooperative archive.
ARCHIVE_STARTS: dict[str, pd.Timestamp] = {
    "icon": pd.Timestamp("2026-08-25T12:00"),
    "icon-art": pd.Timestamp("2025-09-30T18:00"),
    "icon-art-eu": pd.Timestamp("2025-09-30T18:00"),
}

#: Each model as it is now: its current era's grid, from :data:`ERAS`.
MODELS: dict[str, ICONModelSpec] = {
    model: ICONModelSpec(model, eras[-1].n_cells, eras[-1].grid_number, ARCHIVE_STARTS[model])
    for model, eras in ERAS.items()
}


#: The ensembles, published like the deterministic models with one more directory level,
#: ``r/<run>/e/<NN>/s/``, per member ``01``..``NN``. Kept apart from :data:`ERAS` and
#: :data:`MODELS`, which are the deterministic models only; :func:`model_spec` and
#: :func:`model_eras` cover both.
#:
#: Each has one era, the grid its runs are on since :data:`ENSEMBLE_REFERENCE_STARTS`,
#: with a schema discovered from those runs. ICON-ART-EPS and ICON-ART-EU-EPS were on the
#: old ICON-ART grids before 2026-10-06 (grid 36 and 51, as their archived CLAT headers
#: show); such runs are not a second era but are skipped, since they do not match the
#: schema (see :data:`ENSEMBLE_REFERENCE_STARTS`).
ENSEMBLE_ERAS: dict[str, tuple[ICONEra, ...]] = {
    "icon-eps": (ICONEra(None, 39, 1_310_720, "icon-eps"),),
    "icon-art-eps": (ICONEra(None, 39, 1_310_720, "icon-art-eps"),),
    "icon-art-eu-eps": (ICONEra(None, 61, 1_013_404, "icon-art-eu-eps"),),
}

#: Members of each ensemble.
ENSEMBLE_MEMBERS: dict[str, int] = {"icon-eps": 40, "icon-art-eps": 10, "icon-art-eu-eps": 10}

#: First run of each ensemble in the Source Cooperative archive.
ENSEMBLE_ARCHIVE_STARTS: dict[str, pd.Timestamp] = {
    "icon-eps": pd.Timestamp("2026-12-19T12:00"),
    "icon-art-eps": pd.Timestamp("2025-09-30T18:00"),
    "icon-art-eu-eps": pd.Timestamp("2025-09-30T18:00"),
}

#: First run each ensemble's schema was taken from. An archived run before it (ICON-ART-EPS
#: from 2025-09-30 to 2026-12-03, ICON-ART-EU-EPS from 2025-09-30 to 2025-11-11) may hold
#: other variables or levels, or be on another grid: it is written only if it matches the
#: schema exactly, and skipped otherwise (``ICONV1Provider.schema_mismatch``).
ENSEMBLE_REFERENCE_STARTS: dict[str, pd.Timestamp] = {
    model: pd.Timestamp("2026-12-19T12:00") for model in ENSEMBLE_ERAS
}

#: Each ensemble as it is now.
ENSEMBLE_MODELS: dict[str, ICONModelSpec] = {
    model: ICONModelSpec(
        model,
        eras[-1].n_cells,
        eras[-1].grid_number,
        ENSEMBLE_ARCHIVE_STARTS[model],
        ENSEMBLE_MEMBERS[model],
    )
    for model, eras in ENSEMBLE_ERAS.items()
}

_ALL_ERAS: dict[str, tuple[ICONEra, ...]] = {**ERAS, **ENSEMBLE_ERAS}
_ALL_MODELS: dict[str, ICONModelSpec] = {**MODELS, **ENSEMBLE_MODELS}


def model_spec(model: str) -> ICONModelSpec:
    """The spec of a deterministic or ensemble model.

    Raises:
        ValueError: If the model is unknown.
    """
    return _spec(model)


def model_eras(model: str) -> tuple[ICONEra, ...]:
    """The grid eras of a deterministic or ensemble model, oldest first.

    Raises:
        ValueError: If the model is unknown.
    """
    _spec(model)
    return _ALL_ERAS[model]


def members_of(model: str) -> int:
    """Ensemble members of ``model``; 0 for a deterministic model.

    Raises:
        ValueError: If the model is unknown.
    """
    return _spec(model).members


def current_era(model: str) -> ICONEra:
    """The era a model publishes on now.

    Raises:
        ValueError: If the model is unknown.
    """
    _spec(model)
    return _ALL_ERAS[model][-1]


def era_for(model: str, init_time: pd.Timestamp | str | dt.datetime) -> ICONEra:
    """The era a run of ``model`` belongs to.

    Args:
        model: Model name, a key of :data:`MODELS`.
        init_time: Model run.

    Raises:
        ValueError: If the model is unknown or ``init_time`` is not a model cycle.
    """
    _spec(model)
    run = _normalize_init_time(init_time)
    chosen = _ALL_ERAS[model][0]
    for era in _ALL_ERAS[model]:
        if era.start is None or run >= era.start:
            chosen = era
    return chosen


def era_by_grid(model: str, grid_number: int) -> ICONEra:
    """The era of ``model`` on grid ``grid_number``.

    Raises:
        ValueError: If the model never published on that grid.
    """
    _spec(model)
    for era in _ALL_ERAS[model]:
        if era.grid_number == grid_number:
            return era
    grids = [e.grid_number for e in _ALL_ERAS[model]]
    raise ValueError(f"{model} has no era on grid {grid_number}; its grids are {grids}")


def era_runs(model: str, era: ICONEra, runs: Iterable[pd.Timestamp]) -> list[pd.Timestamp]:
    """The runs of ``runs`` that belong to ``era``."""
    return [r for r in runs if era_for(model, r) == era]


@dataclasses.dataclass(frozen=True)
class FieldKey:
    """One GRIB file of a run: a parameter at one level and one forecast step.

    Attributes:
        param: DWD parameter name as in the path, e.g. ``T_2M``.
        level_type: ``typeOfFirstFixedSurface`` (100 pressure, 106 soil, 150 model level),
            or None for single-level fields.
        level: Level exactly as it appears in the path (``"85000"``, ``"0.01"``), or None.
        step: Forecast step in hours.
        wavelength: Wavelength in nanometres for the ``wvl1/<nm>/`` trees of the ICON-ART
            backscatter fields, or None for every other field.
        member: Ensemble member, from 1, for the ``e/<NN>/`` trees of the ensembles; None
            for a deterministic model.
    """

    param: str
    level_type: int | None
    level: str | None
    step: int
    wavelength: int | None = None
    member: int | None = None

    def __post_init__(self) -> None:
        """Reject keys that cannot name a file."""
        if (self.level_type is None) != (self.level is None):
            raise ValueError(f"level_type and level must both be set or both be None: {self}")
        if self.step < 0:
            raise ValueError(f"step must be non-negative: {self}")
        if self.wavelength is not None and self.wavelength <= 0:
            raise ValueError(f"wavelength must be positive: {self}")
        if self.member is not None and self.member <= 0:
            raise ValueError(f"member must be positive: {self}")


def _spec(model: str) -> ICONModelSpec:
    try:
        return _ALL_MODELS[model]
    except KeyError:
        raise ValueError(
            f"unknown ICON model {model!r}, expected one of {sorted(_ALL_MODELS)}"
        ) from None


def _normalize_init_time(init_time: pd.Timestamp | str | dt.datetime) -> pd.Timestamp:
    """Return ``init_time`` as a naive UTC timestamp, checking it is a model cycle."""
    ts = pd.Timestamp(init_time)
    if ts.tzinfo is not None:
        ts = ts.tz_convert("UTC").tz_localize(None)
    if ts.hour not in CYCLE_HOURS or ts != ts.floor("h"):
        raise ValueError(f"{init_time} is not an ICON cycle (00/06/12/18Z on the hour)")
    return ts


def _run_name(init_time: pd.Timestamp) -> str:
    return _normalize_init_time(init_time).strftime(_RUN_FORMAT)


def _field_dir(key: FieldKey) -> str:
    base = f"p/{key.param}"
    if key.wavelength is not None:
        base = f"{base}/wvl1/{key.wavelength}"
    if key.level_type is None:
        return base
    return f"{base}/lvt1/{key.level_type}/lv1/{key.level}"


def _member_dir(member: int | None) -> str:
    """The ``/e/<NN>`` of an ensemble member's files, or nothing."""
    return "" if member is None else f"/e/{member:02d}"


def field_path(model: str, key: FieldKey, init_time: pd.Timestamp) -> str:
    """Return the path of one field relative to the model directory.

    Args:
        model: Model name, a key of :data:`MODELS` or :data:`ENSEMBLE_MODELS`.
        key: Field to address. Its ``member`` must be set for an ensemble, and must not be
            for a deterministic model.
        init_time: Model run.

    Returns:
        ``p/<PARAM>[/wvl1/<nm>][/lvt1/<t>/lv1/<l>]/r/<YYYY-MM-DDTHH:MM>[/e/<NN>]/s/PT<HHH>H00M.grib2``.

    Raises:
        ValueError: If the model is unknown, ``init_time`` is not a model cycle, or the
            key's member does not fit the model.
    """
    members = _spec(model).members
    if (key.member is None) != (members == 0) or (key.member or 0) > members:
        raise ValueError(f"{model} has {members} members; {key} cannot address one of its files")
    return (
        f"{_field_dir(key)}/r/{_run_name(init_time)}{_member_dir(key.member)}"
        f"/s/PT{key.step:03d}H00M.grib2"
    )


def _model_uri(model: str, relative: str, source: Source) -> str:
    if source == "archive":
        return f"{ARCHIVE_ROOT}/{model}/{relative}"
    if source == "live":
        return f"{LIVE_ROOT}/{model}/{urllib.parse.quote(relative, safe='/')}"
    raise ValueError(f"source must be 'archive' or 'live', got {source!r}")


def field_uri(model: str, key: FieldKey, init_time: pd.Timestamp, source: Source) -> str:
    """Return the full URI of one field in ``source``.

    The archive is an S3 URI with the run's ``:`` literal; the live server needs it
    percent-encoded as ``%3A``.

    Args:
        model: Model name, a key of :data:`MODELS`.
        key: Field to address.
        init_time: Model run.
        source: ``"archive"`` or ``"live"``.

    Returns:
        A URI fsspec can open with :func:`storage_options`.
    """
    return _model_uri(model, field_path(model, key, init_time), source)


def storage_options(source: Source) -> dict:
    """Return the fsspec storage options for reading ``source``.

    Args:
        source: ``"archive"`` (anonymous S3) or ``"live"`` (plain HTTPS).

    Returns:
        Keyword arguments for ``fsspec.open``/``fsspec.filesystem``.
    """
    if source == "archive":
        return {"anon": True}
    if source == "live":
        return {}
    raise ValueError(f"source must be 'archive' or 'live', got {source!r}")


# ---------------------------------------------------------------------------------------
# Listing
# ---------------------------------------------------------------------------------------


class _AnchorParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.hrefs: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag == "a":
            for name, value in attrs:
                if name == "href" and value:
                    self.hrefs.append(value)


def parse_index_html(html: str) -> list[str]:
    """Return the entry names of a DWD (nginx autoindex) directory listing.

    Args:
        html: The listing page.

    Returns:
        Raw hrefs that point at direct children; parent, absolute and sorting links dropped.
    """
    parser = _AnchorParser()
    parser.feed(html)
    return [
        href
        for href in parser.hrefs
        if not href.startswith(("../", "/", "?", "#")) and "://" not in href
    ]


def clean_names(names: Iterable[str]) -> list[str]:
    """Reduce raw listing entries to the names of real children.

    Strips path prefixes and trailing slashes, decodes ``%3A`` and drops DWD's
    ``index.html`` pages, macOS ``._*`` resource forks and other dotfiles.

    Args:
        names: Entries as returned by a :data:`Lister`.

    Returns:
        Sorted, deduplicated child names.
    """
    out: set[str] = set()
    for raw in names:
        name = urllib.parse.unquote(raw.rstrip("/").rsplit("/", 1)[-1])
        if not name or name.startswith(".") or name.lower() in {"index.html", "index.htm"}:
            continue
        out.add(name)
    return sorted(out)


def archive_filesystem() -> fsspec.AbstractFileSystem:
    """The S3 filesystem the archive is listed through, with its listings cache off.

    s3fs keeps every listing it makes in ``dircache``, ``refresh=True`` or not, and never
    lets go of one. The provider lists every directory of each run it writes, so one
    backfill process accumulated about 15,500 entries (12 MiB, 31,000 Python objects) per
    ICON-ART-EU run and ten times that per ICON-Global run. Over a day RSS crept up by a
    gigabyte and garbage collection, which walks every live object, slowed each run to a
    third of its starting speed. Listings here are always fresh, so nothing is cached.
    """
    global _ARCHIVE_FS
    with _ARCHIVE_FS_LOCK:
        if _ARCHIVE_FS is None:
            # skip_instance_cache: fsspec's instance cache is keyed by thread, so every
            # thread that listed would otherwise build and keep its own client.
            _ARCHIVE_FS = fsspec.filesystem(
                "s3",
                **storage_options("archive"),
                use_listings_cache=False,
                skip_instance_cache=True,
            )
        return _ARCHIVE_FS


_ARCHIVE_FS: fsspec.AbstractFileSystem | None = None
_ARCHIVE_FS_LOCK = threading.Lock()


def _archive_lister(model: str) -> Lister:
    fs = archive_filesystem()
    root = ARCHIVE_ROOT.removeprefix("s3://") + f"/{model}"

    def ls(relative: str) -> list[str]:
        path = f"{root}/{relative}".rstrip("/")
        try:
            return list(fs.ls(path, detail=False))
        except FileNotFoundError:
            raise
        except (OSError, ValueError) as exc:
            raise ListingError(f"could not list {path}: {exc}") from exc

    return ls


_RETRY_STATUS = frozenset({408, 425, 429})
_http_local = threading.local()


def _session() -> requests.Session:
    """Return this thread's session, so listings reuse connections to the DWD server."""
    session = getattr(_http_local, "session", None)
    if session is None:
        session = requests.Session()
        _http_local.session = session
    return session


def _http_get(url: str, headers: Mapping[str, str] | None = None) -> requests.Response:
    """GET ``url``, retrying transport errors, throttling and 5xx responses.

    Raises:
        FileNotFoundError: On HTTP 404.
        ListingError: On any other failure, after the retries for transient ones.
    """
    last: Exception | None = None
    for attempt in range(1, _HTTP_RETRIES + 1):
        try:
            response = _session().get(url, headers=dict(headers or {}), timeout=_HTTP_TIMEOUT)
        except requests.RequestException as exc:
            last = exc
        else:
            status = response.status_code
            if status == 404:
                raise FileNotFoundError(url)
            if status < 400:
                return response
            if status < 500 and status not in _RETRY_STATUS:
                raise ListingError(f"GET {url} returned HTTP {status}")
            last = requests.HTTPError(f"HTTP {status} for {url}")
        if attempt < _HTTP_RETRIES:
            time.sleep(2 ** (attempt - 1))
    raise ListingError(f"GET {url} failed after {_HTTP_RETRIES} attempts: {last}")


def _live_lister(model: str) -> Lister:
    def ls(relative: str) -> list[str]:
        url = _model_uri(model, relative.strip("/"), "live").rstrip("/") + "/"
        return parse_index_html(_http_get(url).text)

    return ls


def get_lister(model: str, source: Source) -> Lister:
    """Return a :data:`Lister` for one model in one source.

    Args:
        model: Model name, a key of :data:`MODELS` or :data:`ENSEMBLE_MODELS`.
        source: ``"archive"`` or ``"live"``.
    """
    _spec(model)
    if source == "archive":
        return _archive_lister(model)
    if source == "live":
        return _live_lister(model)
    raise ValueError(f"source must be 'archive' or 'live', got {source!r}")


def _children(lister: Lister, relative: str) -> list[str]:
    """List ``relative`` with noise removed; a missing directory has no children."""
    try:
        return clean_names(lister(relative))
    except FileNotFoundError:
        return []


def _parse_run(name: str) -> pd.Timestamp | None:
    if not _RUN_NAME.match(name):
        return None
    try:
        return _normalize_init_time(pd.Timestamp(name))
    except ValueError:
        return None


def list_runs(
    model: str,
    source: Source,
    *,
    probe_param: str = "T_2M",
    lister: Lister | None = None,
) -> list[pd.Timestamp]:
    """List the runs one source holds for a model.

    A run is taken to exist when the probe parameter has a directory for it. That does not
    prove every file of the run is present; per-parameter run counts differ slightly.

    Args:
        model: Model name, a key of :data:`MODELS`.
        source: ``"archive"`` or ``"live"``.
        probe_param: Single-level parameter whose ``r/`` directory is listed.
        lister: Listing function to use instead of the network, for tests.

    Returns:
        Sorted, deduplicated init times.

    Raises:
        ListingError: If the source could not be listed.
    """
    lister = lister or get_lister(model, source)
    runs: set[pd.Timestamp] = set()
    for name in _children(lister, f"p/{probe_param}/r"):
        run = _parse_run(name)
        if run is None:
            logger.debug(f"ignoring unexpected run directory {name!r} in {model} {source}")
            continue
        runs.add(run)
    return sorted(runs)


_listing_cache: dict[tuple[str, str, str], tuple[float, tuple[pd.Timestamp, ...]]] = {}
_listing_lock = threading.Lock()


def _clock() -> float:
    """Monotonic seconds for the listing cache; a seam for tests."""
    return time.monotonic()


def cached_runs(
    model: str, source: Source, *, probe_param: str = "T_2M"
) -> tuple[pd.Timestamp, ...]:
    """Return :func:`list_runs`, reusing a listing younger than :data:`LISTING_TTL`.

    Args:
        model: Model name, a key of :data:`MODELS`.
        source: ``"archive"`` or ``"live"``.
        probe_param: Passed to :func:`list_runs`.

    Returns:
        Sorted init times.
    """
    key = (model, source, probe_param)
    ttl = LISTING_TTL[source].total_seconds()
    with _listing_lock:
        hit = _listing_cache.get(key)
        if hit is not None and _clock() - hit[0] < ttl:
            return hit[1]
    runs = tuple(list_runs(model, source, probe_param=probe_param))
    with _listing_lock:
        _listing_cache[key] = (_clock(), runs)
    return runs


def clear_listing_cache() -> None:
    """Forget every cached run listing."""
    with _listing_lock:
        _listing_cache.clear()


def choose_source(
    model: str,
    init_time: pd.Timestamp,
    *,
    now: pd.Timestamp | None = None,
    listings: Mapping[str, Iterable[pd.Timestamp]] | None = None,
    prefer_archive: bool = False,
) -> Source | None:
    """Decide where to read one run from.

    The live server is preferred for runs up to :data:`LIVE_RETENTION` old that it lists.
    Older runs come from the archive when it has them: DWD deletes files by age, so a run
    past the retention may still be listed live after its first files are gone. Such a run
    is read live only if the archive lacks it, and the live server is not asked at all about
    runs older than :data:`LIVE_RETENTION` plus :data:`LIVE_SLACK`. Listings come from
    :func:`cached_runs`, so a backfill over hundreds of runs lists each source once per
    :data:`LISTING_TTL`.

    Being listed means the run has started to appear, not that it is complete: DWD
    publishes a run over a few hours, and the archive mirror has gaps. Check the files of
    :meth:`ICONSchema.expected_fields` before treating a run as whole.

    Args:
        model: Model name, a key of :data:`MODELS`.
        init_time: Model run.
        now: Current time (naive UTC), for the live retention check. Defaults to now.
        listings: Run listings per source to use instead of querying, for tests. A source
            missing from the mapping is treated as holding no runs.
        prefer_archive: Read the run from the archive whenever the archive lists it, even
            while the live server still has it: for a host whose link to DWD is slow, with
            the archive mirror copying runs as DWD publishes them. Whether the mirror has
            finished the run is for the caller to check.

    Returns:
        ``"live"``, ``"archive"``, or None if neither source has the run.

    Raises:
        ListingError: If a source that could hold the run could not be listed and the
            other source does not have it.
    """
    _spec(model)
    init_time = _normalize_init_time(init_time)
    now = pd.Timestamp.now("UTC").tz_localize(None) if now is None else pd.Timestamp(now)
    if now.tzinfo is not None:
        now = now.tz_convert("UTC").tz_localize(None)
    if init_time > now:
        return None

    def runs(source: Source) -> Iterable[pd.Timestamp]:
        if listings is not None:
            return listings.get(source, ())
        return cached_runs(model, source)

    if prefer_archive:
        try:
            if init_time in set(runs("archive")):
                return "archive"
        except ListingError as exc:
            logger.warning(f"archive listing for {model} failed, trying the live server: {exc}")
    age = now - init_time
    failure: ListingError | None = None
    in_live = False
    if age <= LIVE_RETENTION + LIVE_SLACK:
        try:
            in_live = init_time in set(runs("live"))
        except ListingError as exc:
            logger.warning(f"live listing for {model} failed, trying the archive: {exc}")
            failure = exc
    if in_live and age <= LIVE_RETENTION:
        return "live"
    if init_time in set(runs("archive")):
        return "archive"
    if in_live:
        return "live"
    if failure is not None:
        raise failure
    return None


# ---------------------------------------------------------------------------------------
# Schema discovery
# ---------------------------------------------------------------------------------------


def parse_grib2_grid(header: bytes) -> tuple[int, int | None]:
    """Read the cell count and grid number from the start of a GRIB2 message.

    Args:
        header: At least the bytes up to the end of section 3.

    Returns:
        ``(numberOfDataPoints, numberOfGridUsed)``; the grid number is None unless the
        grid definition template is 3.101 (unstructured grid).

    Raises:
        ValueError: If ``header`` is not GRIB2 or ends before section 3 does.
    """
    if header[:4] != b"GRIB" or len(header) < 16 or header[7] != 2:
        raise ValueError("not a GRIB2 message")
    offset = 16
    while offset + 5 <= len(header):
        length = int.from_bytes(header[offset : offset + 4], "big")
        number = header[offset + 4]
        if length < 5:
            break
        if number == 3:
            section = header[offset : offset + length]
            if len(section) < length or length < 14:
                break
            points = int.from_bytes(section[6:10], "big")
            template = int.from_bytes(section[12:14], "big")
            grid = None
            if template == 101:
                if length < 18:
                    break
                grid = int.from_bytes(section[15:18], "big")
            return points, grid
        if number > 3:
            break
        offset += length
    raise ValueError("GRIB2 grid definition section not found in header")


def _header_reader(model: str, source: Source) -> HeaderReader:
    if source == "archive":
        fs = fsspec.filesystem("s3", **storage_options("archive"))

        def read(relative: str) -> bytes:
            uri = _model_uri(model, relative, "archive").removeprefix("s3://")
            return fs.cat_file(uri, start=0, end=_GRIB_HEADER_BYTES)

        return read

    def read_live(relative: str) -> bytes:
        headers = {"Range": f"bytes=0-{_GRIB_HEADER_BYTES - 1}"}
        return _http_get(_model_uri(model, relative, "live"), headers).content

    return read_live


def _level_sort_key(level: str) -> tuple[float, str]:
    try:
        return float(level), level
    except ValueError:
        return float("inf"), level


@dataclasses.dataclass
class _Group:
    """Files found for one (param, level_type, wavelength) across the reference runs."""

    param: str
    level_type: int | None
    levels: list[str | None]
    # run -> level -> steps
    found: dict[pd.Timestamp, dict[str | None, set[int]]] = dataclasses.field(default_factory=dict)
    wavelength: int | None = None

    @property
    def key(self) -> tuple[str, int | None, int | None]:
        """What identifies the variable this group becomes."""
        return self.param, self.level_type, self.wavelength

    def field_key(self, level: str | None, step: int, member: int | None = None) -> FieldKey:
        """The file of this group at one level and step (of one ensemble member)."""
        return FieldKey(self.param, self.level_type, level, step, self.wavelength, member)


def _walk_param(lister: Lister, param: str) -> tuple[list[_Group], list[dict[str, Any]]]:
    """Find a parameter's wavelengths, level types and levels."""
    return _walk_tree(lister, param, f"p/{param}", None)


def _walk_tree(
    lister: Lister, param: str, base: str, wavelength: int | None
) -> tuple[list[_Group], list[dict[str, Any]]]:
    """Find the level types and levels under ``p/<PARAM>`` or ``p/<PARAM>/wvl1/<nm>``."""
    groups: list[_Group] = []
    excluded: list[dict[str, Any]] = []
    for child in _children(lister, base):
        if child == "r":
            groups.append(_Group(param, None, [None], wavelength=wavelength))
        elif child == "lvt1":
            for lt in _children(lister, f"{base}/lvt1"):
                if not lt.isdigit():
                    excluded.append(
                        _with_wavelength(
                            {"param": param, "level_type": lt, "reason": "non-numeric level type"},
                            wavelength,
                        )
                    )
                    continue
                levels = _children(lister, f"{base}/lvt1/{lt}/lv1")
                levels.sort(key=_level_sort_key)
                if levels:
                    groups.append(_Group(param, int(lt), list(levels), wavelength=wavelength))
        elif child == "wvl1" and wavelength is None:
            for nm in _children(lister, f"{base}/wvl1"):
                if not nm.isdigit() or int(nm) <= 0:
                    excluded.append(
                        {"param": param, "level_type": None, "reason": f"wavelength {nm!r}"}
                    )
                    continue
                found, skipped = _walk_tree(lister, param, f"{base}/wvl1/{nm}", int(nm))
                groups.extend(found)
                excluded.extend(skipped)
        else:
            excluded.append(
                _with_wavelength(
                    {
                        "param": param,
                        "level_type": None,
                        "reason": f"published under {child}/, which FieldKey cannot address",
                    },
                    wavelength,
                )
            )
    return groups, excluded


def _list_steps(lister: Lister, relative_dir: str) -> set[int]:
    steps: set[int] = set()
    for name in _children(lister, relative_dir):
        match = _STEP_NAME.match(name)
        if match is None:
            continue
        if match.group(2) != "00":
            logger.warning(f"ignoring sub-hourly step {relative_dir}/{name}")
            continue
        steps.add(int(match.group(1)))
    return steps


#: Reasons a schema gives for excluding a field that are not about its run coverage: a
#: field excluded for one of these is no sign of a different layout when an old run has it.
_LAYOUT_NEUTRAL_EXCLUSIONS = ("not on the cell grid", "edge/vertex grid coordinate")


def unexpected_directories(
    model: str,
    source: Source,
    init_time: pd.Timestamp,
    schema: "ICONSchema",
    *,
    params: Collection[str] | None = None,
    lister: Lister | None = None,
    max_workers: int = MAX_LISTING_WORKERS,
) -> list[str]:
    """Field directories outside ``schema`` that hold the run at ``init_time``.

    The source's tree is walked as :func:`discover_schema` walks it, and each field
    directory (parameter, level type, level, wavelength) the schema does not have is
    asked whether it holds the run. A run with any is laid out differently from the
    schema: a parameter or a level it does not know. Parameters the schema excludes for
    not being on the cell grid, and the cell coordinates, are not counted.

    Args:
        model: Model name.
        source: ``"archive"`` or ``"live"``.
        init_time: The run.
        schema: The schema the run should match.
        params: Only look at these parameters.
        lister: Listing function to use instead of the network, for tests.
        max_workers: Concurrent listings, at most :data:`MAX_LISTING_WORKERS`.

    Returns:
        ``PARAM[@level_type/level][@<nm>nm]`` of each such directory, sorted.

    Raises:
        ListingError: The source could not be listed.
    """
    lister = lister or get_lister(model, source)
    workers = max(1, min(max_workers, MAX_LISTING_WORKERS))
    run_name = _run_name(init_time)
    known: dict[tuple[str, int | None, int | None], set[str | None]] = {}
    for v in schema.variables:
        known[(v.param, v.level_type, v.wavelength)] = set(v.levels) or {None}
    neutral = {
        (e["param"], e["level_type"] if isinstance(e["level_type"], int) else None)
        for e in schema.excluded
        if str(e.get("reason", "")).startswith(_LAYOUT_NEUTRAL_EXCLUSIONS)
    }
    candidates = [
        p
        for p in _children(lister, "p")
        if p not in schema.coordinate_params
        and p not in COORDINATE_PARAMS
        and p not in NON_CELL_GRID_PARAMS
        and (params is None or p in params)
    ]
    with ThreadPoolExecutor(max_workers=workers) as pool:
        groups = [
            g for found, _ in pool.map(lambda p: _walk_param(lister, p), candidates) for g in found
        ]
    extra = [
        (group, level)
        for group in groups
        if (group.param, group.level_type) not in neutral
        for level in group.levels
        if level not in known.get(group.key, set())
    ]

    def holds_run(item: tuple[_Group, str | None]) -> bool:
        group, level = item
        return run_name in _children(lister, f"{_field_dir(group.field_key(level, 0))}/r")

    with ThreadPoolExecutor(max_workers=workers) as pool:
        held = list(pool.map(holds_run, extra))
    found = []
    for (group, level), has in zip(extra, held):
        if has:
            name = group.param + (f"@{group.level_type}/{level}" if group.level_type else "")
            found.append(name + (f"@{group.wavelength}nm" if group.wavelength else ""))
    return sorted(found)


def header_reader(model: str, source: Source) -> HeaderReader:
    """Read the first bytes of a model-relative file, enough for :func:`parse_grib2_grid`.

    Raises (from the returned reader):
        FileNotFoundError: The file does not exist.
    """
    _spec(model)
    return _header_reader(model, source)


def _step_set_ids(sets: Iterable[tuple[int, ...]]) -> dict[tuple[int, ...], str]:
    ordered = sorted(set(sets), key=lambda s: (-len(s), s))
    return {steps: f"s{i}" for i, steps in enumerate(ordered)}


def discover_schema(
    model: str,
    init_times: Sequence[pd.Timestamp],
    source: Source,
    *,
    lister: Lister | None = None,
    header_reader: HeaderReader | None = None,
    check_grid: bool = True,
    strict: bool = False,
    max_workers: int = MAX_LISTING_WORKERS,
    level_schedules: bool | None = None,
) -> dict:
    """Discover the fields of a model from reference runs.

    Lists ``p/`` and walks every parameter's ``lvt1``/``lv1`` directories with delimiter
    listings, then lists ``r/<run>/s/`` per (param, level, run). Steps are recorded per
    cycle hour. For an ensemble, the steps are those of member 1 (``r/<run>/e/01/s/``):
    every member publishes the same fields, and the schema records the member count.
    Give one run per hour: the hours differ beyond the 00/12 vs 06/18 horizon (ICON-ART
    publishes ``RSTOM`` and ``ALHFL_BS`` at 00Z only). An hour without a reference
    run copies its partner (:data:`CYCLE_PARTNER`), minus the variables the source has never
    published at that hour, so at least one 00Z or 12Z and one 06Z or 18Z run is needed.

    Args:
        model: Model name, a key of :data:`MODELS`.
        init_times: Reference runs, ideally one per cycle hour.
        source: ``"archive"`` or ``"live"``.
        lister: Listing function to use instead of the network, for tests.
        header_reader: Header reader to use instead of the network, for tests.
        check_grid: Read the GRIB2 header of one file per variable and exclude fields not
            on the model's cell grid.
        strict: Raise :class:`IncompleteReferenceRun` instead of logging when a reference
            run lacks a variable, levels or steps that the other files suggest it should
            have. A run still being published or mirrored would otherwise freeze a
            truncated schema.
        max_workers: Concurrent listing requests, capped at :data:`MAX_LISTING_WORKERS`.
        level_schedules: Let the levels of a variable have steps of their own, recorded
            per cycle hour as ``level_steps``, rather than reporting the difference as
            gaps. On by default for the ensembles: ICON-ART-EPS publishes ``FI`` and
            ``RELHUM`` above 300 hPa only at some steps of the 00/12Z runs and not at all
            at 06/18Z, while the levels below are hourly. Off by default for the
            deterministic models, whose schemas have no such levels.

    Returns:
        A JSON-serialisable schema, the input of :class:`ICONSchema`. Its ``n_cells`` and
        ``grid_number`` are those of the reference runs' era (:func:`era_for`).

    Raises:
        ValueError: If no run covers one of the two cycle classes, the runs span more than
            one era, or nothing was found.
        IncompleteReferenceRun: If ``strict`` and a reference run has gaps.
    """
    _spec(model)
    runs = sorted({_normalize_init_time(t) for t in init_times})
    eras = {era_for(model, run) for run in runs}
    if len(eras) != 1:
        raise ValueError(f"reference runs {runs} span {len(eras)} {model} grid eras; pick one")
    spec = eras.pop()
    members = members_of(model)
    reference_member = 1 if members else None
    if level_schedules is None:
        level_schedules = members > 0
    hours = {run.hour for run in runs}
    derived: dict[int, int] = {}
    for hour in CYCLE_HOURS:
        if hour not in hours:
            if CYCLE_PARTNER[hour] not in hours:
                raise ValueError(
                    f"reference runs {[r.isoformat() for r in runs]} cover neither "
                    f"{hour:02d}Z nor {CYCLE_PARTNER[hour]:02d}Z"
                )
            derived[hour] = CYCLE_PARTNER[hour]

    lister = lister or get_lister(model, source)
    workers = max(1, min(max_workers, MAX_LISTING_WORKERS))
    params = _children(lister, "p")
    if not params:
        raise ValueError(f"no parameters found for {model} in {source}")

    excluded: list[dict[str, Any]] = []
    walk_params = []
    for param in params:
        if param in COORDINATE_PARAMS:
            continue
        if param in NON_CELL_GRID_PARAMS:
            excluded.append(
                {"param": param, "level_type": None, "reason": "edge/vertex grid coordinate"}
            )
            continue
        walk_params.append(param)
    for coord in COORDINATE_PARAMS:
        if coord not in params:
            logger.warning(f"{model} has no {coord} directory in {source}")

    logger.info(f"walking {len(walk_params)} {model} parameters in {source}")
    groups: list[_Group] = []
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for found, skipped in pool.map(lambda p: _walk_param(lister, p), walk_params):
            groups.extend(found)
            excluded.extend(skipped)

    tasks = [(group, level, run) for group in groups for level in group.levels for run in runs]
    logger.info(f"listing steps of {len(tasks)} (field, level, run) directories")

    def list_task(task: tuple[_Group, str | None, pd.Timestamp]) -> set[int]:
        group, level, run = task
        key = group.field_key(level, 0)
        member = _member_dir(reference_member)
        return _list_steps(lister, f"{_field_dir(key)}/r/{_run_name(run)}{member}/s")

    with ThreadPoolExecutor(max_workers=workers) as pool:
        for (group, level, run), steps in zip(tasks, pool.map(list_task, tasks)):
            group.found.setdefault(run, {})[level] = steps

    unverified: list[str] = []
    if check_grid:
        reader = header_reader or _header_reader(model, source)
        off_grid, unverified = _check_grids(
            model, spec, groups, reader, workers, member=reference_member
        )
        excluded.extend(off_grid)
        bad = {(e["param"], e["level_type"], e.get("wavelength")) for e in off_grid}
        groups = [g for g in groups if g.key not in bad]

    # A variable without files in an hour's reference runs is either not published at that
    # hour (ICON-ART's RSTOM and ALHFL_BS are 00Z-only, so 12Z cannot simply copy 00Z) or
    # missing from those runs. The source's run history for the variable tells them apart.
    # It is also what decides whether a derived hour inherits a variable from its partner.
    def needs_history(group: _Group) -> bool:
        hours_with = {r.hour for r, per_level in group.found.items() if any(per_level.values())}
        return bool(hours_with) and (bool(hours - hours_with) or bool(derived))

    probed = [g for g in groups if needs_history(g)]
    if probed:
        logger.info(f"listing the run history of {len(probed)} variables")
    with ThreadPoolExecutor(max_workers=workers) as pool:
        histories = dict(
            zip(
                [g.key for g in probed],
                pool.map(lambda g: _run_history(lister, g), probed),
            )
        )

    source_hours = hours | {h for hist in histories.values() for h, n in hist.items() if n}

    variables: list[dict[str, Any]] = []
    gaps: list[str] = list(unverified)
    for group in sorted(groups, key=lambda g: (g.param, g.level_type or -1, g.wavelength or -1)):
        history = histories.get(group.key)
        entry, group_gaps = _summarise_group(
            model, group, runs, derived, history, source_hours, level_schedules
        )
        gaps.extend(group_gaps)
        if entry is None:
            excluded.append(
                _with_wavelength(
                    {
                        "param": group.param,
                        "level_type": group.level_type,
                        "reason": "no files in the reference runs",
                    },
                    group.wavelength,
                )
            )
            continue
        variables.append(entry)
    if not variables:
        raise ValueError(f"no fields found for {model} in the reference runs")
    for gap in gaps:
        logger.warning(f"{model}: {gap}")
    if gaps and strict:
        raise IncompleteReferenceRun(
            f"{len(gaps)} gaps in the {model} reference runs, e.g. {gaps[:3]}; pick complete "
            "runs or pass strict=False"
        )

    invariant = _invariant_params(variables)
    ids = _step_set_ids(
        [tuple(s) for v in variables for s in v["steps"].values()]
        + [
            tuple(s)
            for v in variables
            for per_hour in v.get("level_steps", {}).values()
            for s in per_hour.values()
        ]
    )
    for v in variables:
        v["steps"] = {hour: ids[tuple(steps)] for hour, steps in v["steps"].items()}
        if "level_steps" in v:
            v["level_steps"] = {
                level: {hour: ids[tuple(steps)] for hour, steps in per_hour.items()}
                for level, per_hour in v["level_steps"].items()
            }

    schema: dict[str, Any] = {
        "format_version": SCHEMA_FORMAT_VERSION,
        "model": model,
        "n_cells": spec.n_cells,
        "grid_number": spec.grid_number,
    }
    if members:
        schema["members"] = members
    return schema | {
        "source": source,
        "reference_runs": [run.strftime(_RUN_FORMAT) for run in runs],
        "derived_cycles": {f"{h:02d}": f"{p:02d}" for h, p in sorted(derived.items())},
        "generated_at": pd.Timestamp.now("UTC").strftime("%Y-%m-%dT%H:%M:%SZ"),
        "coordinate_params": list(COORDINATE_PARAMS),
        "invariant_params": invariant,
        "step_sets": {sid: list(steps) for steps, sid in sorted(ids.items(), key=lambda i: i[1])},
        "variables": variables,
        "excluded": sorted(
            excluded,
            key=lambda e: (e["param"], str(e["level_type"]), e.get("wavelength") or -1),
        ),
    }


def _with_wavelength(entry: dict[str, Any], wavelength: int | None) -> dict[str, Any]:
    """Add ``wavelength`` to a schema entry only when set, leaving other entries as they were."""
    if wavelength is not None:
        entry["wavelength"] = wavelength
    return entry


def _check_grids(
    model: str,
    spec: ICONModelSpec | ICONEra,
    groups: list[_Group],
    reader: HeaderReader,
    workers: int,
    member: int | None = None,
) -> tuple[list[dict[str, Any]], list[str]]:
    """Find groups whose first file (of ``member``, for an ensemble) is not on the cell grid.

    Returns:
        Exclusion entries for the off-grid groups, and messages for groups whose header
        could not be read. Those are kept, but count as gaps so a strict discovery fails
        rather than freezing a field it could not check.
    """

    def first_file(group: _Group) -> str | None:
        for run in sorted(group.found):
            for level in group.levels:
                steps = group.found[run].get(level)
                if steps:
                    return field_path(model, group.field_key(level, min(steps), member), run)
        return None

    def check(group: _Group) -> dict[str, Any] | str | None:
        path = first_file(group)
        if path is None:
            return None
        try:
            points, grid = parse_grib2_grid(reader(path))
        except (OSError, ValueError, ListingError) as exc:
            return f"{group.param}: could not read the grid of {path}: {exc}"
        if points != spec.n_cells or (grid is not None and grid != spec.grid_number):
            return _with_wavelength(
                {
                    "param": group.param,
                    "level_type": group.level_type,
                    "reason": (
                        f"not on the cell grid: {points} points on grid {grid}, model has "
                        f"{spec.n_cells} cells on grid {spec.grid_number}"
                    ),
                },
                group.wavelength,
            )
        return None

    with ThreadPoolExecutor(max_workers=workers) as pool:
        results = list(pool.map(check, groups))
    off_grid = [r for r in results if isinstance(r, dict)]
    unverified = [r for r in results if isinstance(r, str)]
    return off_grid, unverified


def _run_history(lister: Lister, group: _Group) -> Counter[int]:
    """Count the runs per cycle hour the source holds for one variable."""
    level = next(
        (lv for lv in group.levels if any(per.get(lv) for per in group.found.values())),
        group.levels[0],
    )
    key = group.field_key(level, 0)
    runs = (_parse_run(name) for name in _children(lister, f"{_field_dir(key)}/r"))
    return Counter(run.hour for run in runs if run is not None)


def _summarise_group(
    model: str,
    group: _Group,
    runs: Sequence[pd.Timestamp],
    derived: Mapping[int, int],
    history: Counter[int] | None = None,
    source_hours: Collection[int] = CYCLE_HOURS,
    level_schedules: bool = False,
) -> tuple[dict[str, Any] | None, list[str]]:
    """Collapse one group's listings into levels and per-hour steps.

    Args:
        model: Model name, for log messages.
        group: Listings of one (param, level_type).
        runs: Reference runs.
        derived: Hours without a reference run, mapped to the partner they copy.
        history: Runs per cycle hour the source holds for the variable, if listed.
        source_hours: Cycle hours the source holds any run of. A derived hour drops a
            variable only if the source has runs at that hour, just none of the variable.
        level_schedules: Levels may have steps of their own. A run lacking some levels,
            or levels lacking steps, is then the variable's schedule rather than a gap,
            and each level whose steps differ from the variable's in some hour is given
            them in ``level_steps``. Same-hour runs disagreeing on a level's steps are
            still gaps.

    Returns:
        The variable entry (None if no reference run has a file) and the gaps found. A gap
        is a reference run lacking the variable although the source holds it at that hour
        in other runs, a run lacking levels another run has, levels lacking steps other
        levels of the same run have, or same-hour runs disagreeing. A reference run still
        being published or mirrored shows up here.
    """
    name = f"{group.param}" + (f"@{group.level_type}" if group.level_type else "")
    if group.wavelength is not None:
        name += f"@{group.wavelength}nm"
    present = {run: {lv for lv, steps in group.found.get(run, {}).items() if steps} for run in runs}
    levels: set[str | None] = set().union(*present.values())
    if not levels:
        return None, []
    unused = [lv for lv in group.levels if lv not in levels]
    if unused:
        logger.debug(f"{model} {name}: level directories without reference files: {unused}")

    gaps: list[str] = []
    by_hour: dict[int, set[int]] = {}
    level_hours: dict[str | None, dict[int, set[int]]] = {}
    for run in runs:
        per_level = group.found.get(run, {})
        run_steps: set[int] = set().union(*per_level.values()) if per_level else set()
        if present[run] and not level_schedules:
            missing = sorted((str(lv) for lv in levels - present[run]), key=_level_sort_key)
            if missing:
                gaps.append(f"{name}: {run:%Y-%m-%dT%H:%M} lacks levels {missing}")
            ragged = sorted(
                (str(lv) for lv in present[run] if per_level[lv] != run_steps),
                key=_level_sort_key,
            )
            if ragged:
                gaps.append(f"{name}: {run:%Y-%m-%dT%H:%M} levels {ragged} lack some steps")
        hour_steps = by_hour.setdefault(run.hour, set())
        if hour_steps and run_steps and hour_steps != run_steps:
            gaps.append(f"{name}: {run.hour:02d}Z reference runs disagree on steps")
        hour_steps |= run_steps
        if level_schedules and present[run]:
            for level in levels:
                steps = per_level.get(level) or set()
                seen = level_hours.setdefault(level, {}).get(run.hour)
                if seen is not None and seen != steps:
                    gaps.append(
                        f"{name}: {run.hour:02d}Z reference runs disagree on the steps of "
                        f"level {level}"
                    )
                level_hours[level][run.hour] = (seen or set()) | steps

    for hour in sorted(by_hour):
        hour_runs = [run for run in runs if run.hour == hour]
        lacking = ", ".join(f"{run:%Y-%m-%dT%H:%M}" for run in hour_runs if not present[run])
        if not lacking:
            continue
        if by_hour[hour]:
            gaps.append(f"{name}: no files in {lacking}, other {hour:02d}Z reference runs have it")
        elif history is None or history[hour]:
            held = "some" if history is None else history[hour]
            gaps.append(f"{name}: no files in {lacking}, the source holds {held} {hour:02d}Z runs")
        else:
            logger.info(f"{model} {name}: not published at {hour:02d}Z")
    for hour, partner in derived.items():
        if history is not None and not history[hour] and hour in source_hours and by_hour[partner]:
            logger.info(f"{model} {name}: not published at {hour:02d}Z, not copying {partner:02d}Z")
            by_hour[hour] = set()
        else:
            by_hour[hour] = by_hour[partner]
    level_list = sorted((lv for lv in levels if lv is not None), key=_level_sort_key)
    entry: dict[str, Any] = {
        "param": group.param,
        "level_type": group.level_type,
        "levels": level_list,
        "steps": {f"{h:02d}": sorted(by_hour.get(h, ())) for h in CYCLE_HOURS},
    }
    own: dict[str, dict[str, list[int]]] = {}
    for level in level_list if level_schedules else ():
        hours_of = level_hours.get(level, {})
        steps = {}
        for hour in CYCLE_HOURS:
            source = derived.get(hour, hour)
            steps[f"{hour:02d}"] = sorted(hours_of.get(source, set()) & by_hour.get(hour, set()))
        if steps != entry["steps"]:
            own[level] = steps
    entry = _with_wavelength(entry, group.wavelength)
    if own:
        entry["level_steps"] = own
    return entry, gaps


def _invariant_params(variables: Sequence[Mapping[str, Any]]) -> list[str]:
    """Return params whose every variable is published at step 0 only."""
    step_zero: dict[str, bool] = {}
    for v in variables:
        steps = [tuple(s) for s in v["steps"].values() if s]
        only_zero = bool(steps) and all(s == (0,) for s in steps)
        step_zero[v["param"]] = step_zero.get(v["param"], True) and only_zero
    return sorted(p for p, flag in step_zero.items() if flag)


# ---------------------------------------------------------------------------------------
# Frozen schemas
# ---------------------------------------------------------------------------------------


@dataclasses.dataclass(frozen=True)
class VariableSpec:
    """One cataloged variable: a parameter on one level type, at one wavelength.

    Attributes:
        param: DWD parameter name.
        level_type: ``typeOfFirstFixedSurface``, or None for single-level fields.
        levels: Levels as they appear in paths, sorted numerically; empty if single-level.
        steps: Union of the steps published in any cycle.
        wavelength: Wavelength in nanometres for the ``wvl1/<nm>/`` fields, else None.
        dtype: ``"float16"`` or ``"float32"``, the precision it is stored at; see
            :func:`classify_precision`. Schemas without the key store everything as float32.
    """

    param: str
    level_type: int | None
    levels: tuple[str, ...]
    steps: tuple[int, ...]
    wavelength: int | None = None
    dtype: str = "float32"


class ICONSchema:
    """The frozen field layout of one ICON model, loaded from its JSON.

    Attributes:
        model: Model name.
        n_cells: Cells on the model grid.
        grid_number: GRIB2 ``numberOfGridUsed``.
        members: Ensemble members; 0 for a deterministic model.
        variables: One entry per (param, level_type, wavelength), sorted; excludes
            non-cell-grid fields and the coordinate parameters.
        invariant_params: Parameters published at step 0 only (also in ``variables``).
        coordinate_params: Cell-centre latitude and longitude parameters.
        step_axis: Sorted union of every variable's steps.
        reference_runs: Runs the schema was discovered from.
        generated_at: When the schema was discovered.
        excluded: Fields deliberately left out, with the reason.
    """

    def __init__(self, data: Mapping[str, Any]) -> None:
        """Build a schema from the dict :func:`discover_schema` returns.

        Args:
            data: Parsed schema JSON.

        Raises:
            ValueError: If the data is malformed or of an unknown format version.
        """
        if data.get("format_version") != SCHEMA_FORMAT_VERSION:
            raise ValueError(f"unsupported schema format {data.get('format_version')!r}")
        self.model: str = data["model"]
        self.n_cells: int = int(data["n_cells"])
        self.grid_number: int = int(data["grid_number"])
        self.members: int = int(data.get("members", 0))
        if self.members < 0:
            raise ValueError(f"members must be non-negative, got {self.members}")
        coords = tuple(data.get("coordinate_params", COORDINATE_PARAMS))
        if len(coords) != 2:
            raise ValueError(f"expected two coordinate params, got {coords}")
        self.coordinate_params: tuple[str, str] = (coords[0], coords[1])
        self.invariant_params: tuple[str, ...] = tuple(data["invariant_params"])
        self.reference_runs: tuple[pd.Timestamp, ...] = tuple(
            pd.Timestamp(r) for r in data.get("reference_runs", ())
        )
        self.generated_at: str | None = data.get("generated_at")
        self.excluded: tuple[dict[str, Any], ...] = tuple(data.get("excluded", ()))

        step_sets = {sid: tuple(int(s) for s in steps) for sid, steps in data["step_sets"].items()}
        cycle_steps: dict[tuple[str, int | None, int | None], dict[int, tuple[int, ...]]] = {}
        level_steps: dict[
            tuple[str, int | None, int | None], dict[str, dict[int, tuple[int, ...]]]
        ] = {}
        variables: list[VariableSpec] = []
        for entry in data["variables"]:
            wavelength = entry.get("wavelength")
            wavelength = None if wavelength is None else int(wavelength)
            key = (entry["param"], entry["level_type"], wavelength)
            if key in cycle_steps:
                raise ValueError(f"duplicate variable {key}")
            try:
                per_hour = {int(h): step_sets[sid] for h, sid in entry["steps"].items()}
            except KeyError as exc:
                raise ValueError(f"{key} references unknown step set {exc}") from None
            if set(per_hour) != set(CYCLE_HOURS):
                raise ValueError(f"{key} must give steps for hours {CYCLE_HOURS}")
            cycle_steps[key] = per_hour
            union = tuple(sorted(set().union(*per_hour.values())))
            levels = tuple(str(lv) for lv in entry["levels"])
            if (entry["level_type"] is None) != (not levels):
                raise ValueError(f"{key}: levels must be given exactly for levelled fields")
            own = {}
            for level, hours in entry.get("level_steps", {}).items():
                if str(level) not in levels:
                    raise ValueError(f"{key}: level_steps for {level!r}, not one of its levels")
                try:
                    own[str(level)] = {int(h): step_sets[sid] for h, sid in hours.items()}
                except KeyError as exc:
                    raise ValueError(f"{key} references unknown step set {exc}") from None
                if set(own[str(level)]) != set(CYCLE_HOURS):
                    raise ValueError(f"{key} level {level} must give steps for hours {CYCLE_HOURS}")
                if any(set(own[str(level)][h]) - set(per_hour[h]) for h in CYCLE_HOURS):
                    raise ValueError(f"{key} level {level} has steps the variable does not")
            if own:
                level_steps[key] = own
            dtype = entry.get("dtype", FLOAT32)
            if dtype not in STORAGE_DTYPES:
                raise ValueError(f"{key}: dtype must be one of {STORAGE_DTYPES}, got {dtype!r}")
            variables.append(
                VariableSpec(entry["param"], entry["level_type"], levels, union, wavelength, dtype)
            )
        self.variables: tuple[VariableSpec, ...] = tuple(variables)
        self._cycle_steps = cycle_steps
        self._level_steps = level_steps
        self.step_axis: tuple[int, ...] = tuple(sorted(set().union(*(v.steps for v in variables))))

    def __repr__(self) -> str:
        return (
            f"ICONSchema(model={self.model!r}, variables={len(self.variables)}, "
            f"steps={len(self.step_axis)})"
        )

    def variable(
        self, param: str, level_type: int | None, wavelength: int | None = None
    ) -> VariableSpec:
        """Return the spec of one variable.

        Raises:
            KeyError: If the schema has no such variable.
        """
        for v in self.variables:
            if v.param == param and v.level_type == level_type and v.wavelength == wavelength:
                return v
        raise KeyError((param, level_type, wavelength))

    def steps_for_cycle(
        self,
        param: str,
        level_type: int | None,
        hour: int,
        wavelength: int | None = None,
        level: str | None = None,
    ) -> tuple[int, ...]:
        """Return the steps one variable has in runs initialised at ``hour``.

        Args:
            param: DWD parameter name.
            level_type: Level type, or None for single-level fields.
            hour: Init hour, one of :data:`CYCLE_HOURS`.
            wavelength: Wavelength in nanometres, for the ``wvl1/`` fields.
            level: One level, for the steps of that level alone where the schema gives it
                steps of its own (``level_steps``); otherwise every level's.

        Raises:
            KeyError: If the schema has no such variable.
            ValueError: If ``hour`` is not a cycle hour.
        """
        if hour not in CYCLE_HOURS:
            raise ValueError(f"{hour} is not an ICON cycle hour")
        key = (param, level_type, wavelength)
        steps = self._cycle_steps[key][hour]
        if level is not None:
            own = self._level_steps.get(key, {}).get(level)
            if own is not None:
                return own[hour]
        return steps

    def has_level_steps(
        self, param: str, level_type: int | None, wavelength: int | None = None
    ) -> bool:
        """Whether some level of the variable has steps of its own."""
        return (param, level_type, wavelength) in self._level_steps

    @property
    def member_axis(self) -> tuple[int | None, ...]:
        """The members of a run, ``(1, ..., members)``; ``(None,)`` for a deterministic model."""
        return tuple(range(1, self.members + 1)) if self.members else (None,)

    def expected_fields(self, init_time: pd.Timestamp) -> list[FieldKey]:
        """Return every field a complete run at ``init_time`` publishes.

        Ordered by variable, then level, then member, then step: an ensemble run is
        complete only with every member's files. The coordinate parameters are not
        included; see :meth:`coordinate_fields`.

        Args:
            init_time: Model run.
        """
        hour = _normalize_init_time(init_time).hour
        fields: list[FieldKey] = []
        for v in self.variables:
            for level in v.levels or (None,):
                steps = self.steps_for_cycle(v.param, v.level_type, hour, v.wavelength, level)
                for member in self.member_axis:
                    fields.extend(
                        FieldKey(v.param, v.level_type, level, step, v.wavelength, member)
                        for step in steps
                    )
        return fields

    def coordinate_fields(self) -> list[FieldKey]:
        """Return the step-0 files of the cell-centre coordinates (member 1's, if any)."""
        member = 1 if self.members else None
        return [FieldKey(p, None, None, 0, member=member) for p in self.coordinate_params]


def schema_path(model: str, era: ICONEra | None = None) -> pathlib.Path:
    """Return the source-tree path of a model's committed schema JSON for one era.

    Args:
        model: Model name, a key of :data:`MODELS`.
        era: Era of the schema; defaults to the current one.
    """
    era = era or current_era(model)
    return pathlib.Path(__file__).with_name(_SCHEMA_DIR) / f"{era.schema}.json"


def load_schema(
    model: str, init_time: pd.Timestamp | str | dt.datetime | None = None
) -> ICONSchema:
    """Load the committed schema a run of ``model`` follows.

    Args:
        model: Model name, a key of :data:`MODELS`.
        init_time: Run whose era's schema to load; None for the current era.

    Raises:
        ValueError: If the model is unknown or its schema does not match its era's grid.
        FileNotFoundError: If no schema is committed for the era.
    """
    era = current_era(model) if init_time is None else era_for(model, init_time)
    return load_era_schema(model, era)


@lru_cache(maxsize=None)
def load_era_schema(model: str, era: ICONEra) -> ICONSchema:
    """Load the committed schema of one era of ``model``.

    Raises:
        ValueError: If the schema's cell count or grid number is not the era's.
        FileNotFoundError: If no schema is committed for the era.
    """
    resource = importlib.resources.files("planetary_datasets.providers").joinpath(
        _SCHEMA_DIR, f"{era.schema}.json"
    )
    schema = ICONSchema(json.loads(resource.read_text(encoding="utf-8")))
    if (schema.model, schema.n_cells, schema.grid_number) != (
        model,
        era.n_cells,
        era.grid_number,
    ):
        raise ValueError(
            f"{era.schema}.json describes {schema.model} with {schema.n_cells} cells on grid "
            f"{schema.grid_number}, but that era of {model} has {era.n_cells} on grid "
            f"{era.grid_number}"
        )
    if schema.members != members_of(model):
        raise ValueError(
            f"{era.schema}.json has {schema.members} members, {model} {members_of(model)}"
        )
    return schema


# ---------------------------------------------------------------------------------------
# Storage precision
# ---------------------------------------------------------------------------------------

FLOAT16 = "float16"
FLOAT32 = "float32"

#: The dtypes a variable may be stored as.
STORAGE_DTYPES: tuple[str, str] = (FLOAT16, FLOAT32)

#: Largest finite float16, 65504.
FLOAT16_MAX = float(np.finfo(np.float16).max)

#: How far inside :data:`FLOAT16_MAX` the largest sampled value must stay: a few runs do
#: not see a variable's extremes, and a value that overflows is stored as inf.
FLOAT16_HEADROOM = 4.0

#: Smallest normal float16. Below it float16 loses relative precision bit by bit, down to
#: zero at 6e-8, so a field that lives there (a mixing ratio in kg/kg) is wiped out.
FLOAT16_TINY = float(np.finfo(np.float16).tiny)

#: Largest fraction of non-zero values allowed below :data:`FLOAT16_TINY`.
FLOAT16_MAX_SUBNORMAL_FRACTION = 1e-3

#: Parameters always stored at full precision, whatever their sampled range says.
#:
#: DWD packs every field at 16 bits per value, so float16, with 11 significant bits, is
#: never bit-exact; it is used where the loss is far below what the field means (a
#: temperature to an eighth of a kelvin, a wind to a centimetre per second). The fields
#: listed here are the ones where it is not, or where the sampled range cannot be trusted
#: to show it:
#:
#: * Moisture: specific humidity, the hydrometeors and their columns (``Q*``, ``TQ*``).
#:   Mixing ratios sit at 1e-3 to 1e-8 kg/kg, below float16's normal range, and are the
#:   inputs of every derived humidity and precipitation diagnostic.
#: * Geopotential and heights in metres (``FI``, ``HHL``, ``HSURF``, cloud base and top,
#:   freezing level, ceiling, subgrid orography). Large offsets, where float16's
#:   relative precision is metres to tens of metres, and level heights are differenced.
#: * Pressure (``P``, ``PS``, ``PMSL``): about 1e5 Pa, beyond float16's range entirely.
#: * Accumulations and averages since the start of the run (``TOT_PREC``, the rain, snow
#:   and runoff sums, and the time-averaged fluxes ``ASOB_*``, ``ATHB_*``, ``ASHFL_S``,
#:   ``ALHFL_*``, ``ASWD*``, ``AUMFL_S``, ``AVMFL_S``). Their per-step values are recovered
#:   by differencing consecutive steps, and de-averaging multiplies the stored error by the
#:   lead time: float16's eighth of a W/m2 at step 120 becomes tens of W/m2 in an hourly
#:   mean.
#: * Every ICON-ART dust, aerosol and deposition field (anything containing ``DUST``,
#:   ``AER_*``, ``TAOD*``, the ``ACC*`` accumulations): concentrations and fluxes many
#:   orders of magnitude apart, mostly far below float16's normal range.
#: * The cell coordinates ``CLAT``/``CLON`` (stored as float32 coordinates regardless).
FULL_PRECISION_PARAMS: frozenset[str] = frozenset(
    {
        # Geopotential and geometric heights.
        "FI",
        "HHL",
        "HSURF",
        "HZEROCL",
        "HBAS_CON",
        "HTOP_CON",
        "HTOP_DC",
        "CEILING",
        "SSO_STDH",
        "SNOWLMT",
        "HPBL",
        "MH",
        # Pressure.
        "P",
        "PS",
        "PMSL",
        # Accumulated since the start of the run.
        "TOT_PREC",
        "RAIN_CON",
        "RAIN_GSP",
        "SNOW_CON",
        "SNOW_GSP",
        "GRAU_GSP",
        "PREC_CON",
        "PREC_GSP",
        "RUNOFF_G",
        "RUNOFF_S",
        "EVAP_PL",
        "DURSUN",
        # Within 0.1% of the float16 underflow cut-off when measured, so a re-measurement
        # could flip them; pinned to full precision instead.
        "CLDEPTH",
        "TKE",
        # Coordinates.
        "CLAT",
        "CLON",
    }
)

#: Parameter name prefixes always stored at full precision; see :data:`FULL_PRECISION_PARAMS`.
FULL_PRECISION_PREFIXES: tuple[str, ...] = (
    # Moisture.
    "Q",
    "TQ",
    # ICON-ART aerosol.
    "AER_",
    "TAOD",
    "ACC",
    # Averaged since the start of the run.
    "ASOB",
    "ATHB",
    "ASHFL",
    "ALHFL",
    "ASWD",
    "ASOD",
    "AUMFL",
    "AVMFL",
)

#: Substrings that mark a parameter as always full precision.
FULL_PRECISION_SUBSTRINGS: tuple[str, ...] = ("DUST",)


def is_full_precision(param: str) -> bool:
    """Whether ``param`` is always stored as float32. Case-insensitive.

    Args:
        param: DWD parameter name.
    """
    name = param.upper()
    return (
        name in FULL_PRECISION_PARAMS
        or name.startswith(FULL_PRECISION_PREFIXES)
        or any(part in name for part in FULL_PRECISION_SUBSTRINGS)
    )


@dataclasses.dataclass
class PrecisionStats:
    """What sampled fields of one variable say about storing it as float16.

    Attributes:
        samples: Fields decoded.
        missing: Fields that were to be sampled but are missing at the source.
        max_abs: Largest finite absolute value.
        nonzero: Finite non-zero values seen.
        below_normal: Of those, how many are smaller in magnitude than float16's smallest
            normal number.
        fp16_max_abs_error: Largest absolute error of a float16 round trip, over values
            that do not overflow.
        fp16_max_rel_error: Largest relative error of a float16 round trip, over non-zero
            values that do not overflow.
    """

    samples: int = 0
    missing: int = 0
    max_abs: float = 0.0
    nonzero: int = 0
    below_normal: int = 0
    fp16_max_abs_error: float = 0.0
    fp16_max_rel_error: float = 0.0

    @property
    def subnormal_fraction(self) -> float:
        """Fraction of non-zero values below float16's normal range."""
        return self.below_normal / self.nonzero if self.nonzero else 0.0

    def add(self, values: np.ndarray) -> None:
        """Fold one decoded field into the statistics."""
        finite = np.asarray(values, dtype=np.float32)
        finite = finite[np.isfinite(finite)]
        self.samples += 1
        if not finite.size:
            return
        magnitude = np.abs(finite)
        self.max_abs = max(self.max_abs, float(magnitude.max()))
        nonzero = magnitude > 0
        self.nonzero += int(nonzero.sum())
        self.below_normal += int((nonzero & (magnitude < FLOAT16_TINY)).sum())
        with np.errstate(over="ignore"):
            half = finite.astype(np.float16)
        representable = np.isfinite(half)
        error = np.abs(half[representable].astype(np.float32) - finite[representable])
        if error.size:
            self.fp16_max_abs_error = max(self.fp16_max_abs_error, float(error.max()))
            rel = nonzero[representable]
            if rel.any():
                relative = error[rel] / magnitude[representable][rel]
                self.fp16_max_rel_error = max(self.fp16_max_rel_error, float(relative.max()))

    def merge(self, other: "PrecisionStats") -> "PrecisionStats":
        """Combine two sets of statistics."""
        return PrecisionStats(
            samples=self.samples + other.samples,
            missing=self.missing + other.missing,
            max_abs=max(self.max_abs, other.max_abs),
            nonzero=self.nonzero + other.nonzero,
            below_normal=self.below_normal + other.below_normal,
            fp16_max_abs_error=max(self.fp16_max_abs_error, other.fp16_max_abs_error),
            fp16_max_rel_error=max(self.fp16_max_rel_error, other.fp16_max_rel_error),
        )

    def as_json(self) -> dict[str, Any]:
        """A compact summary for the schema JSON, to four significant figures."""

        def short(value: float) -> float:
            return float(f"{value:.4g}")

        return {
            "samples": self.samples,
            "missing": self.missing,
            "max_abs": short(self.max_abs),
            "subnormal_fraction": short(self.subnormal_fraction),
            "fp16_max_abs_error": short(self.fp16_max_abs_error),
            "fp16_max_rel_error": short(self.fp16_max_rel_error),
        }


def classify_precision(param: str, stats: PrecisionStats | None) -> tuple[str, str]:
    """Decide whether a variable is stored as float16 or float32.

    float16 only when every one of these holds; float32 otherwise:

    1. ``param`` is not always full precision (:func:`is_full_precision`);
    2. some sampled value was finite and non-zero, so there is evidence of its range;
    3. its largest sampled magnitude is at most :data:`FLOAT16_MAX` /
       :data:`FLOAT16_HEADROOM`, so extremes the sample missed still fit;
    4. at most :data:`FLOAT16_MAX_SUBNORMAL_FRACTION` of its non-zero values are below
       float16's smallest normal number. Exact zeros are fine.

    Args:
        param: DWD parameter name.
        stats: Sampled statistics, or None if nothing could be sampled.

    Returns:
        ``(dtype, reason)``.
    """
    if is_full_precision(param):
        return FLOAT32, "full-precision list"
    if stats is None or stats.samples == 0:
        return FLOAT32, "not sampled"
    if stats.nonzero == 0:
        return FLOAT32, "no non-zero values sampled"
    if stats.max_abs > FLOAT16_MAX / FLOAT16_HEADROOM:
        return FLOAT32, "range"
    if stats.subnormal_fraction > FLOAT16_MAX_SUBNORMAL_FRACTION:
        return FLOAT32, "underflow"
    return FLOAT16, "fits"


VariableKey = tuple[str, "int | None", "int | None"]


def _variable_key(param: str, level_type: int | None, wavelength: int | None) -> VariableKey:
    return (param, level_type, wavelength)


def precision_samples(
    schema: ICONSchema, spec: VariableSpec, runs: Sequence[pd.Timestamp]
) -> list[tuple[FieldKey, pd.Timestamp]]:
    """The fields sampled for one variable.

    Per run, the first, middle and last step of its cycle, at its top, middle and bottom
    level: at most nine fields a run; of member 1 for an ensemble.
    """
    member = 1 if schema.members else None

    def ends(items: Sequence) -> list:
        return list(dict.fromkeys([items[0], items[len(items) // 2], items[-1]]))

    samples = []
    for run in runs:
        steps = schema.steps_for_cycle(spec.param, spec.level_type, run.hour, spec.wavelength)
        if not steps:
            continue
        for level in ends(spec.levels) if spec.levels else [None]:
            level_steps = schema.steps_for_cycle(
                spec.param, spec.level_type, run.hour, spec.wavelength, level
            )
            for step in ends(level_steps) if level_steps else []:
                key = FieldKey(spec.param, spec.level_type, level, step, spec.wavelength, member)
                samples.append((key, run))
    return samples


#: Reads and decodes one field to float32, or returns None if it is missing.
FieldReader = Callable[[str], "np.ndarray | None"]


def _field_reader(source: Source) -> FieldReader:
    from planetary_datasets.common.download import read_bytes
    from planetary_datasets.common.grib import decode_grib_field

    options = storage_options(source)

    def read(uri: str) -> np.ndarray | None:
        data = read_bytes(uri, storage_options=options)
        return None if data is None else decode_grib_field(data, dtype=np.float32)

    return read


def measure_precision(
    model: str,
    runs: Sequence[pd.Timestamp],
    source: Source,
    *,
    schema: ICONSchema | None = None,
    reader: FieldReader | None = None,
    max_workers: int = MAX_LISTING_WORKERS,
    only: Collection[VariableKey] | None = None,
) -> dict[VariableKey, PrecisionStats]:
    """Sample real fields of every variable and gather their float16 statistics.

    Args:
        model: Model name, a key of :data:`MODELS`.
        runs: Runs to sample, e.g. one 00Z and one 12Z.
        source: ``"archive"`` or ``"live"``.
        schema: Schema to sample; defaults to the committed one.
        reader: Field reader to use instead of the network, for tests.
        max_workers: Concurrent reads, at most :data:`MAX_LISTING_WORKERS`.
        only: Measure only these variables.

    Returns:
        Statistics per ``(param, level_type, wavelength)``; variables whose every sample
        was missing have ``samples == 0``.
    """
    schema = schema or load_schema(model, runs[0] if runs else None)
    runs = [_normalize_init_time(r) for r in runs]
    reader = reader or _field_reader(source)
    specs = [
        spec
        for spec in schema.variables
        if only is None or _variable_key(spec.param, spec.level_type, spec.wavelength) in only
    ]
    jobs = [
        (_variable_key(spec.param, spec.level_type, spec.wavelength), key, run)
        for spec in specs
        for key, run in precision_samples(schema, spec, runs)
    ]
    logger.info(f"sampling {len(jobs)} {model} fields from {source} runs {runs}")
    results: dict[VariableKey, PrecisionStats] = {
        _variable_key(s.param, s.level_type, s.wavelength): PrecisionStats() for s in specs
    }

    def one(job: tuple[VariableKey, FieldKey, pd.Timestamp]) -> tuple[VariableKey, PrecisionStats]:
        variable, key, run = job
        stats = PrecisionStats()
        values = reader(field_uri(model, key, run, source))
        if values is None:
            stats.missing += 1
        else:
            stats.add(values)
        return variable, stats

    workers = max(1, min(max_workers, MAX_LISTING_WORKERS))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for variable, stats in pool.map(one, jobs):
            results[variable] = results[variable].merge(stats)
    for variable, stats in results.items():
        if stats.missing:
            logger.warning(
                f"{model} {variable}: {stats.missing} of {stats.missing + stats.samples} "
                "sampled fields missing at the source; its range may be underestimated"
            )
    return results


def pool_precision(
    *results: Mapping[VariableKey, PrecisionStats],
) -> dict[tuple[str, int | None], PrecisionStats]:
    """Merge statistics per (param, level_type): across wavelengths and across models.

    One parameter is stored at one precision: the wavelengths of a parameter share one
    dataset variable, and the same field in ICON-Global and ICON-ART should not be float16
    in one store and float32 in the other because one day's sample differed.
    """
    pooled: dict[tuple[str, int | None], PrecisionStats] = {}
    for result in results:
        for (param, level_type, _), stats in result.items():
            key = (param, level_type)
            pooled[key] = pooled.get(key, PrecisionStats()).merge(stats)
    return pooled


def apply_precision(
    data: Mapping[str, Any],
    results: Mapping[VariableKey, PrecisionStats],
    pooled: Mapping[tuple[str, int | None], PrecisionStats] | None = None,
) -> dict[str, Any]:
    """Record each variable's dtype and its statistics in a schema's JSON data.

    The dtype is decided on statistics pooled per (param, level_type)
    (:func:`pool_precision`); each entry's ``precision`` keeps its own statistics.

    Args:
        data: Schema JSON, as :func:`discover_schema` returns it.
        results: This model's output of :func:`measure_precision`.
        pooled: Statistics to decide on, e.g. pooled over several models. Defaults to
            ``results`` pooled over wavelengths.

    Returns:
        A copy of ``data`` whose variable entries carry ``dtype`` and ``precision``.
    """
    pooled = pooled if pooled is not None else pool_precision(results)
    out = json.loads(json.dumps(data))
    for entry in out["variables"]:
        key = _variable_key(entry["param"], entry["level_type"], entry.get("wavelength"))
        stats = results.get(key)
        dtype, reason = classify_precision(
            entry["param"], pooled.get((entry["param"], entry["level_type"]))
        )
        entry["dtype"] = dtype
        entry["precision"] = {**(stats or PrecisionStats()).as_json(), "reason": reason}
    return out


def carry_precision(new: Mapping[str, Any], old: Mapping[str, Any]) -> dict[str, Any]:
    """Copy ``dtype`` and ``precision`` from an older schema's matching variables.

    So that rediscovering a schema does not silently send every variable back to float32;
    variables new to the schema stay float32 until ``precision`` is run again.
    """
    previous = {
        _variable_key(e["param"], e["level_type"], e.get("wavelength")): e
        for e in old.get("variables", ())
    }
    out = json.loads(json.dumps(new))
    for entry in out["variables"]:
        match = previous.get(
            _variable_key(entry["param"], entry["level_type"], entry.get("wavelength"))
        )
        if match is not None:
            for field in ("dtype", "precision"):
                if field in match:
                    entry[field] = match[field]
    return out


def inherit_precision(
    data: Mapping[str, Any],
    references: Sequence[Mapping[str, Any]],
    reason: str = "inherited from the current era",
) -> tuple[dict[str, Any], list[VariableKey]]:
    """Give an era's variables the dtype the same parameter has in other schemas.

    One parameter is stored at one precision everywhere, so an older era's variables take
    the dtype already decided for the current eras, matched on (param, level_type). A
    parameter on a level type the references do not have is left to be measured: its
    range there is not known.

    Args:
        data: Schema JSON to update.
        references: Schema JSONs whose dtypes are authoritative.
        reason: Recorded as each inherited variable's ``precision.reason``.

    Returns:
        The updated copy, and the variables that had no counterpart and so still need
        measuring.
    """
    by_level: dict[tuple[str, int | None], set[str]] = {}
    for reference in references:
        for entry in reference["variables"]:
            if "dtype" not in entry:
                continue
            by_level.setdefault((entry["param"], entry["level_type"]), set()).add(entry["dtype"])
    out = json.loads(json.dumps(data))
    unmatched: list[VariableKey] = []
    for entry in out["variables"]:
        found = by_level.get((entry["param"], entry["level_type"]))
        if found and len(found) == 1:
            entry["dtype"] = next(iter(found))
            entry["precision"] = {"reason": reason}
        else:
            unmatched.append(
                _variable_key(entry["param"], entry["level_type"], entry.get("wavelength"))
            )
    return out, unmatched


# ---------------------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------------------


def dump_schema(schema: Mapping[str, Any]) -> str:
    """Serialise a schema with one variable or step set per line, so diffs stay readable.

    Args:
        schema: Output of :func:`discover_schema`.

    Returns:
        JSON text ending in a newline.
    """
    parts = []
    for key, value in schema.items():
        if key in ("variables", "excluded") and value:
            body = ",\n  ".join(json.dumps(item) for item in value)
            text = f"[\n  {body}\n ]"
        elif key == "step_sets" and value:
            body = ",\n  ".join(f"{json.dumps(k)}: {json.dumps(v)}" for k, v in value.items())
            text = f"{{\n  {body}\n }}"
        else:
            text = json.dumps(value)
        parts.append(f" {json.dumps(key)}: {text}")
    return "{\n" + ",\n".join(parts) + "\n}\n"


def default_reference_runs(
    runs: Sequence[pd.Timestamp], now: pd.Timestamp, min_age: pd.Timedelta
) -> list[pd.Timestamp]:
    """Pick the newest run of each cycle hour at least ``min_age`` old.

    Args:
        runs: Available runs.
        now: Current time, naive UTC.
        min_age: Minimum age, so the runs are fully published or mirrored.

    Raises:
        ValueError: If no old enough run exists for one of the hours.
    """
    chosen = []
    for hour in CYCLE_HOURS:
        candidates = [r for r in runs if r.hour == hour and r <= now - min_age]
        if not candidates:
            raise ValueError(f"no {hour:02d}Z run older than {min_age}")
        chosen.append(max(candidates))
    return chosen


def rank_reference_runs(
    model: str,
    source: Source,
    candidates: Sequence[pd.Timestamp],
    per_hour: int,
    *,
    lister: Lister | None = None,
    max_workers: int = MAX_LISTING_WORKERS,
) -> list[pd.Timestamp]:
    """Pick, per cycle hour, the ``per_hour`` candidate runs the source holds most of.

    For a source with gaps, the archive mirror above all: a run is scored by how many of
    the model's (param, level type, wavelength) groups have it, judged from each group's
    lowest level, and the best of each hour win, newest first among equals. One listing
    of a group's run directory serves every candidate, so this costs a few hundred
    listings however many candidates there are.

    Args:
        model: Model name, a key of :data:`MODELS`.
        source: ``"archive"`` or ``"live"``.
        candidates: Runs to choose from, e.g. those of one era.
        per_hour: Runs to pick for each cycle hour.
        lister: Listing function to use instead of the network, for tests.
        max_workers: Concurrent listings, at most :data:`MAX_LISTING_WORKERS`.

    Returns:
        The chosen runs, sorted.
    """
    lister = lister or get_lister(model, source)
    workers = max(1, min(max_workers, MAX_LISTING_WORKERS))
    params = [
        p
        for p in _children(lister, "p")
        if p not in COORDINATE_PARAMS and p not in NON_CELL_GRID_PARAMS
    ]
    with ThreadPoolExecutor(max_workers=workers) as pool:
        groups = [
            g for found, _ in pool.map(lambda p: _walk_param(lister, p), params) for g in found
        ]

    def runs_of(group: _Group) -> set[pd.Timestamp]:
        key = group.field_key(group.levels[-1], 0)
        return {r for r in map(_parse_run, _children(lister, f"{_field_dir(key)}/r")) if r}

    wanted = set(candidates)
    score: Counter[pd.Timestamp] = Counter()
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for held in pool.map(runs_of, groups):
            score.update(held & wanted)
    chosen = []
    for hour in CYCLE_HOURS:
        hourly = sorted(
            (r for r in wanted if r.hour == hour), key=lambda r: (score[r], r), reverse=True
        )
        for run in hourly[:per_hour]:
            logger.info(f"{model} {run}: {score[run]} of {len(groups)} groups in the {source}")
            chosen.append(run)
    return sorted(chosen)


def _summarise_runs(model: str, source: Source) -> str:
    runs = list_runs(model, source)
    if not runs:
        return f"{model} {source}: no runs"
    return f"{model} {source}: {len(runs)} runs, {runs[0]} -> {runs[-1]}"


#: How old a live run must be before ``precision`` samples it by default: old enough that
#: its last steps, which bound the accumulations, are published.
PRECISION_MIN_AGE = pd.Timedelta(6, "h")


def precision_runs(
    runs: Sequence[pd.Timestamp], now: pd.Timestamp, min_age: pd.Timedelta
) -> list[pd.Timestamp]:
    """The newest 00Z and the newest 12Z run at least ``min_age`` old.

    Raises:
        ValueError: If either hour has no run that old.
    """
    chosen = []
    for hour in (0, 12):
        candidates = [r for r in runs if r.hour == hour and r <= now - min_age]
        if not candidates:
            raise ValueError(f"no {hour:02d}Z run older than {min_age}")
        chosen.append(max(candidates))
    return chosen


def _old_era_precision(
    model: str,
    era: ICONEra,
    runs: Sequence[pd.Timestamp] | None,
    source: Source,
    workers: int,
    reason: str = "inherited from the current era",
) -> int:
    """Inherit an era's dtypes from the current deterministic schemas; measure the rest.

    Used for the old eras of the deterministic models and for the ensembles, so a
    parameter is stored at one precision everywhere.
    """
    output = schema_path(model, era)
    data = json.loads(output.read_text(encoding="utf-8"))
    references = [json.loads(schema_path(m).read_text(encoding="utf-8")) for m in sorted(MODELS)]
    updated, unmatched = inherit_precision(data, references, reason)
    logger.info(
        f"{output.name}: {len(data['variables']) - len(unmatched)} variables inherit their "
        f"dtype; measuring {len(unmatched)}: {unmatched}"
    )
    if unmatched:
        schema = ICONSchema(updated)
        if not runs:
            runs = [
                min((r for r in schema.reference_runs if r.hour == hour), default=None)
                for hour in (0, 12)
            ]
            runs = [r for r in runs if r is not None]
        results = measure_precision(
            model, runs, source, schema=schema, max_workers=workers, only=set(unmatched)
        )
        measured = apply_precision(updated, results)
        keep = set(unmatched)
        for entry, fresh in zip(updated["variables"], measured["variables"]):
            key = _variable_key(entry["param"], entry["level_type"], entry.get("wavelength"))
            if key not in keep:
                continue
            if fresh["precision"].get("samples", 0) == 0 and "dtype" in entry:
                # Nothing was decoded (the runs lacked it): keep what the schema has.
                logger.warning(f"{output.name}: no samples of {key}; keeping its {entry['dtype']}")
                continue
            entry.update(dtype=fresh["dtype"], precision=fresh["precision"])
    ICONSchema(updated)
    output.write_text(dump_schema(updated), encoding="utf-8")
    _log_dtypes(model, updated)
    logger.info(f"wrote {output}")
    return 0


def _log_dtypes(model: str, data: Mapping[str, Any]) -> None:
    by_dtype: dict[str, list[str]] = {FLOAT16: [], FLOAT32: []}
    for entry in data["variables"]:
        name = entry["param"] + (f"@{entry['level_type']}" if entry["level_type"] else "")
        if entry.get("wavelength"):
            name += f"@{entry['wavelength']}nm"
        by_dtype[entry["dtype"]].append(f"{name}({entry['precision']['reason']})")
    for dtype, names in by_dtype.items():
        logger.info(f"{model} {dtype} ({len(names)}): {', '.join(names)}")


def _precision_command(
    models: Sequence[str],
    runs: Sequence[pd.Timestamp] | None,
    source: Source,
    min_age: pd.Timedelta,
    workers: int,
) -> int:
    """Measure every model, decide dtypes on the pooled statistics, and write each JSON."""
    now = pd.Timestamp.now("UTC").tz_localize(None)
    measured = {}
    for model in models:
        if runs:
            model_runs = list(runs)
        else:
            model_runs = precision_runs(list_runs(model, source), now, min_age)
        data = json.loads(schema_path(model).read_text(encoding="utf-8"))
        schema = ICONSchema(data)
        results = measure_precision(model, model_runs, source, schema=schema, max_workers=workers)
        measured[model] = (data, results)
    pooled = pool_precision(*(results for _, results in measured.values()))
    for model, (data, results) in measured.items():
        updated = apply_precision(data, results, pooled)
        ICONSchema(updated)
        output = schema_path(model)
        output.write_text(dump_schema(updated), encoding="utf-8")
        _log_dtypes(model, updated)
        logger.info(f"wrote {output}")
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    """Command-line entry point. Returns the exit code."""
    parser = argparse.ArgumentParser(prog="python -m planetary_datasets.providers.icon_v1_catalog")
    sub = parser.add_subparsers(dest="command", required=True)

    schema_cmd = sub.add_parser("schema", help="discover a model's schema and write its JSON")
    schema_cmd.add_argument("model", choices=sorted(_ALL_MODELS))
    schema_cmd.add_argument("--runs", nargs="+", help="reference runs, e.g. 2026-10-11T00:00")
    schema_cmd.add_argument(
        "--source",
        choices=("archive", "live"),
        default="live",
        help="where to discover from; the archive mirror often lacks parts of runs",
    )
    schema_cmd.add_argument("--output", type=pathlib.Path, help="defaults to the package JSON")
    schema_cmd.add_argument(
        "--min-age-hours",
        type=float,
        default=None,
        help="age of automatically chosen runs (default 36 archive, 5 live)",
    )
    schema_cmd.add_argument(
        "--era",
        type=int,
        metavar="GRID",
        help="discover the era on this grid number (e.g. 51 for old ICON-ART-EU); "
        "defaults to the current one",
    )
    schema_cmd.add_argument(
        "--per-hour",
        type=int,
        default=None,
        help="reference runs per cycle hour; above one, the best-covered runs are chosen "
        "(default 1 live, 3 archive)",
    )
    schema_cmd.add_argument("--no-grid-check", action="store_true")
    schema_cmd.add_argument(
        "--allow-gaps",
        action="store_true",
        help="write the schema even if a reference run looks incomplete",
    )

    precision_cmd = sub.add_parser(
        "precision", help="sample real fields and record each variable's storage dtype"
    )
    precision_cmd.add_argument(
        "models",
        nargs="+",
        choices=sorted(_ALL_MODELS),
        help="models to measure together; a parameter they share gets one dtype. An "
        "ensemble inherits each parameter's dtype from the deterministic schemas and "
        "measures only the parameters they lack",
    )
    precision_cmd.add_argument(
        "--source",
        choices=("archive", "live"),
        default=None,
        help="default live; archive with --era, as only the current grid is live",
    )
    precision_cmd.add_argument(
        "--runs", nargs="+", help="runs to sample; defaults to the newest 00Z and 12Z"
    )
    precision_cmd.add_argument(
        "--min-age-hours",
        type=float,
        default=PRECISION_MIN_AGE / pd.Timedelta(1, "h"),
        help="age of automatically chosen runs",
    )
    precision_cmd.add_argument("--max-workers", type=int, default=MAX_LISTING_WORKERS)
    precision_cmd.add_argument(
        "--era",
        type=int,
        metavar="GRID",
        help="an older era of one model: inherit dtypes from the current schemas and "
        "measure only its own parameters, from its reference runs",
    )

    runs_cmd = sub.add_parser("runs", help="summarise the runs each source holds")
    runs_cmd.add_argument("models", nargs="*", choices=sorted(_ALL_MODELS))
    runs_cmd.add_argument("--source", choices=("archive", "live"), action="append")

    args = parser.parse_args(argv)
    if args.command == "runs":
        for model in args.models or sorted(MODELS):
            for source in args.source or ("archive", "live"):
                logger.info(_summarise_runs(model, source))
        return 0

    if args.command == "precision":
        runs = [_normalize_init_time(r) for r in args.runs] if args.runs else None
        ensembles = [m for m in args.models if m in ENSEMBLE_MODELS]
        if ensembles:
            if len(args.models) != 1:
                parser.error("an ensemble is measured on its own")
            model = ensembles[0]
            era = current_era(model) if args.era is None else era_by_grid(model, args.era)
            source = args.source or "live"
            if runs is None and source == "live" and args.era is None:
                now = pd.Timestamp.now("UTC").tz_localize(None)
                min_age = pd.Timedelta(args.min_age_hours, "h")
                runs = precision_runs(list_runs(model, source), now, min_age)
            return _old_era_precision(
                model,
                era,
                runs,
                source,
                args.max_workers,
                reason="inherited from the deterministic models",
            )
        if args.era is not None:
            if len(args.models) != 1:
                parser.error("--era takes exactly one model")
            era = era_by_grid(args.models[0], args.era)
            source = args.source or "archive"
            return _old_era_precision(args.models[0], era, runs, source, args.max_workers)
        return _precision_command(
            args.models,
            runs,
            args.source or "live",
            pd.Timedelta(args.min_age_hours, "h"),
            args.max_workers,
        )

    era = current_era(args.model) if args.era is None else era_by_grid(args.model, args.era)
    if args.runs:
        runs = [_normalize_init_time(r) for r in args.runs]
        stray = [r for r in runs if era_for(args.model, r) != era]
        if stray:
            parser.error(
                f"runs {[str(r) for r in stray]} are not on grid {era.grid_number}; pass the "
                "--era of their grid"
            )
    else:
        hours = args.min_age_hours
        if hours is None:
            hours = 36.0 if args.source == "archive" else 5.0
        now = pd.Timestamp.now("UTC").tz_localize(None)
        candidates = [
            r
            for r in era_runs(args.model, era, list_runs(args.model, args.source))
            if r <= now - pd.Timedelta(hours, "h")
        ]
        per_hour = args.per_hour or (3 if args.source == "archive" else 1)
        if per_hour == 1 and args.source == "live":
            runs = default_reference_runs(candidates, now, pd.Timedelta(hours, "h"))
        else:
            runs = rank_reference_runs(args.model, args.source, candidates, per_hour)
    output = args.output or schema_path(args.model, era)

    logger.info(f"discovering {args.model} from {args.source} runs {[str(r) for r in runs]}")
    schema = discover_schema(
        args.model,
        runs,
        args.source,
        check_grid=not args.no_grid_check,
        strict=not args.allow_gaps,
    )
    if output.exists():
        schema = carry_precision(schema, json.loads(output.read_text(encoding="utf-8")))
    ICONSchema(schema)  # validate before writing
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(dump_schema(schema), encoding="utf-8")
    logger.info(
        f"wrote {output}: {len(schema['variables'])} variables, "
        f"{len(schema['excluded'])} exclusions"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
