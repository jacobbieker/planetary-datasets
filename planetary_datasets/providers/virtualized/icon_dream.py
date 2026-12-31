"""DWD ICON-DREAM-EU regional reanalysis as a codec-dependent virtual Icechunk store.

Source: https://opendata.dwd.de/climate_environment/REA/ICON-DREAM-EU/ (anonymous HTTPS), the
Deutscher Wetterdienst's regional reanalysis on an ICON grid of refinement level R3B8 (about
6.5 km; ``grid_root`` 3, ``grid_level`` 8 in the grid file), 2010 to the present. The layered
variables hold only the lowest model layers (GRIB ``level`` 65 upwards; the constant fields
carry 75 interface heights). ``hourly/<VAR>/ICON-DREAM-EU_<YYYYMM>_<VAR>_hourly.grb`` is
one GRIB2 file per variable and month, about 600 MB, one message per valid hour (and layer), on
the native ICON triangle grid (grid template 3.101, 659 156 cells), packed with CCSDS (template
5.42, "AEC"). ``invariant/`` holds the grid description (``ICON-DREAM-EU_grid.nc``) and the
constant fields (``ICON-DREAM-EU_constant_fields.grb``: land-sea mask, surface height, layer
interface heights). Other documents: ``ParameterTables_ICON.pdf`` and ``Readme_intro_ICON.pdf``
next to ``hourly/``.

Store: VirtualiZarr-style references to the GRIB files by byte range (no data copied); one chunk
is one GRIB message. ``bkr/icon/virtualized/icon_dream_eu_1hr.icechunk`` holds one group per
variable, ``(time, cell)`` or ``(time, level, cell)`` in float32, with ``clat`` and ``clon``
(cell centres in degrees, from the grid file, written once per group) as coordinates. ``time`` is
the valid time: the reference time plus the forecast step for instantaneous fields, the end of
the interval for averages, maxima, minima and accumulations (the hour ending at ``time``). A
group is appended oldest month first and only with times later than its newest; an older month
goes to ``late/<variable>``, which has unique times but is not time-ordered (months are appended
in the order found). Progress is the group's ``source_months`` attribute, not its times:
accumulations and means of month M run from M-01 01:00 to (M+1)-01 00:00. The root and group
attributes carry the licence, the citation, the codec and the grid description.

READING NEEDS A CODEC. The chunks are GRIB messages, not Zarr-native bytes, so a reader must
have the ``eccodes_grib`` Zarr codec registered
(:class:`planetary_datasets.providers.virtualized.grib_refs.EccodesGribCodec`, registered when
that module is imported, as it is here) and, under
it, the ``eccodes`` Python package with an ecCodes library built with AEC (CCSDS) support
(conda-forge ``eccodes``; ``pip install eccodes`` wheels). A reader without it fails on the
codec name. :func:`open_variable` registers the codec, authorises the DWD HTTPS container and
returns the group with ``clat``/``clon`` attached::

    from planetary_datasets.providers.virtualized.icon_dream import open_variable

    ds = open_variable("T_2M")            # lazily; reads go to opendata.dwd.de
    ds["T_2M"].isel(time=0).values        # 659 156 cell values, K

Reads go straight to DWD, one HTTPS range request per message (about 0.8 MB), and the server
answers more than a few requests a second from one address with HTTP 429, which Icechunk retries.
Read a few steps at a time (or with few threads) rather than a year at once.

GRID. Every message says which ICON grid it is on: ``numberOfGridUsed`` 27 and ``uuidOfHGrid``
``ec13b8bc-b82d-11e4-b13f-4d55411d42e6`` (GRIB section 3, template 3.101;
``numberOfGridInReference`` 1), which is the ``uuidOfHGrid`` and ``number_of_grid_used``
attributes of ``invariant/ICON-DREAM-EU_grid.nc``. That file holds the cell centres ``clat`` and
``clon`` (radians; vertices, edges and neighbour tables too) in the cell order of the messages
(cell ``i`` of a message is cell ``i`` of the file). The store holds ``clat``/``clon`` in degrees
(the land-sea mask ``lsm``, surface height ``HSURF`` and layer interface heights ``HHL`` are
GRIB messages of ``invariant/ICON-DREAM-EU_constant_fields.grb`` on the same cells; the store's
``invariant`` group references them one chunk per message, with ``clat``, ``clon`` and the grid
file's ``cell_area``; ``open_variable(invariant=True)``, the default, attaches them as
coordinates; the group is written once with ``--invariant`` and never rewritten); a run refuses a
message whose point count
differs from the grid's. Cells are not regular: select by distance, build a triangulation from
``clat``/``clon``, or use the file's vertex tables for polygons.

DWD's server refuses more than about four requests a second with HTTP 429 (measured: 30 requests
at 0.5 s intervals pass, at 0.25 s the 22nd is refused; no Retry-After). A month file is therefore
scanned with one streamed request (about 25 MB/s measured) instead of one range request per
message, requests are at least 0.5 s apart and a 429 is waited out.

Licence: CC BY 4.0. DWD's terms of use for the reanalysis,
https://opendata.dwd.de/climate_environment/REA/Terms_of_use.txt, say "The Creative Commons BY
4.0 - Licence "CC BY 4.0" apply. For detailed information see https://www.dwd.de/copyright".
Credit: Deutscher Wetterdienst, ICON-DREAM-EU reanalysis, with the access date.

    python -m planetary_datasets.providers.virtualized.icon_dream --variables T_2M \
        --start 2010-01 --end 2010-02
"""

from __future__ import annotations

import argparse
import re
import sys
import tempfile
import time
import warnings
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Callable, Protocol, Sequence

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.providers.virtualized import grib_refs
from planetary_datasets.providers.virtualized.aiwp_mlwp import _stored_group as stored_group
from planetary_datasets.providers.virtualized.aiwp_mlwp import with_retries

SITE = "https://opendata.dwd.de/"
ROOT = f"{SITE}climate_environment/REA/ICON-DREAM-EU"
HOURLY = f"{ROOT}/hourly"
GRID_URL = f"{ROOT}/invariant/ICON-DREAM-EU_grid.nc"
INVARIANT_URL = f"{ROOT}/invariant"
CONSTANTS_URL = f"{INVARIANT_URL}/ICON-DREAM-EU_constant_fields.grb"
INVARIANT = "invariant"
STORE_PREFIX = "bkr/icon/virtualized/icon_dream_eu_1hr.icechunk"
CODEC = grib_refs.ECCODES_CODEC
NCELL = 659156
GRID_UUID = "ec13b8bc-b82d-11e4-b13f-4d55411d42e6"
GRID_NUMBER = 27
LICENSE = (
    "CC BY 4.0, https://creativecommons.org/licenses/by/4.0/ "
    "(https://opendata.dwd.de/climate_environment/REA/Terms_of_use.txt; "
    "https://www.dwd.de/copyright)"
)
CITATION = (
    "Deutscher Wetterdienst (DWD): ICON-DREAM-EU regional reanalysis, "
    "https://opendata.dwd.de/climate_environment/REA/ICON-DREAM-EU/ (CC BY 4.0)"
)
CODEC_NOTE = (
    "chunks are single GRIB2 messages (CCSDS/AEC packed, unstructured ICON grid template 3.101): "
    "reading needs the 'eccodes_grib' zarr codec "
    "(planetary_datasets.providers.virtualized.grib_refs) and the eccodes Python "
    "package with an ecCodes built with AEC support"
)
GRID_NOTE = (
    f"ICON grid number_of_grid_used {GRID_NUMBER}, uuidOfHGrid {GRID_UUID}, {NCELL} cells; cell "
    f"centres clat/clon (degrees) are coordinates here and radians in {GRID_URL}; cell i of "
    "every message is cell i of the grid file"
)
LATE = "late"
INVARIANT_TITLE = "DWD ICON-DREAM-EU constant fields (land-sea mask, surface height, HHL)"
HEADER_BYTES = 512
RANGE_TIMEOUT = 600
READ_PAUSE = 0.5
_INDEX = re.compile(r'<a href="(?P<name>[^"]+)">[^<]*</a>[ \t]+\S+ \S+[ \t]+(?P<size>\d+|-)')
_UNITS = {0: "minutes", 1: "hours", 2: "days", 13: "seconds"}


class Http(Protocol):
    """What a run needs from the server: a text page, byte ranges and a sequential stream."""

    def get_text(self, url: str) -> str:
        """The body of ``url`` as text."""

    def get_range(self, url: str, start: int, length: int) -> bytes:
        """``length`` bytes of ``url`` from ``start`` (fewer at the end of the file)."""

    def open(self, url: str, start: int = 0):
        """A file-like object (``read``, ``close``) streaming ``url`` from byte ``start``."""


class HttpClient:
    """Anonymous HTTPS reads with a connection pool, timeouts, a pause and 429 handling.

    Args:
        min_interval: Minimum seconds between two requests.
        timeout: ``(connect, read)`` seconds; a 600 MB file is read in message-sized pieces,
            the read timeout covers the slowest piece.
        patience: How many 429 or 5xx answers to wait out per request.
    """

    def __init__(
        self,
        min_interval: float = 0.5,
        timeout: tuple[float, float] = (30.0, RANGE_TIMEOUT),
        patience: int = 8,
    ):
        """Open a session; see the class docstring for the arguments."""
        import requests

        self.session = requests.Session()
        self.min_interval = min_interval
        self.timeout = timeout
        self.patience = patience
        self._last = 0.0

    @staticmethod
    def _retry_after(value: str | None, default: float) -> float:
        """Seconds from a ``Retry-After`` header, in its seconds or HTTP-date form."""
        if not value:
            return default
        try:
            return max(float(value), 0.0)
        except ValueError:
            from email.utils import parsedate_to_datetime

            try:
                when = parsedate_to_datetime(value)
                return max((when - datetime.now(when.tzinfo)).total_seconds(), 0.0)
            except (TypeError, ValueError):
                return default

    def _get(self, url: str, headers: dict | None = None, stream: bool = False):
        import requests

        for attempt in range(self.patience + 1):
            wait = self._last + self.min_interval - time.monotonic()
            if wait > 0:
                time.sleep(wait)
            try:
                response = self.session.get(
                    url, headers=headers, timeout=self.timeout, stream=stream
                )
            except (requests.ConnectionError, requests.Timeout) as exc:
                self._last = time.monotonic()
                if attempt == self.patience:
                    raise
                pause = 5 * 2**attempt
                logger.warning(f"{url}: {type(exc).__name__}; waiting {pause:.0f} s")
                time.sleep(min(pause, 300))
                continue
            self._last = time.monotonic()
            if response.status_code == 404:
                raise FileNotFoundError(url)
            if response.status_code in (429, 500, 502, 503, 504) and attempt < self.patience:
                pause = self._retry_after(response.headers.get("Retry-After"), 5 * 2**attempt)
                logger.warning(f"{url}: HTTP {response.status_code}; waiting {pause:.0f} s")
                time.sleep(min(pause, 300))
                continue
            response.raise_for_status()
            return response
        raise AssertionError("unreachable")

    def get_text(self, url: str) -> str:
        """The body of ``url`` as text."""
        return self._get(url).text

    def get_range(self, url: str, start: int, length: int) -> bytes:
        """``length`` bytes of ``url`` from ``start``."""
        response = self._get(url, {"Range": f"bytes={start}-{start + length - 1}"})
        if response.status_code != 206:
            raise OSError(f"{url}: server ignored the byte range (HTTP {response.status_code})")
        return response.content

    def download(self, url: str, path: Path) -> None:
        """Save ``url`` to ``path`` (through a ``.part`` file) with the same pacing and retries."""
        tmp = path.with_suffix(path.suffix + ".part")
        with self._get(url, stream=True) as response, open(tmp, "wb") as fh:
            for block in response.iter_content(1 << 22):
                fh.write(block)
        tmp.rename(path)

    def open(self, url: str, start: int = 0):
        """A file-like object streaming ``url`` from byte ``start`` (one request)."""
        response = self._get(url, {"Range": f"bytes={start}-"}, stream=True)
        if response.status_code != 206:
            response.close()
            raise OSError(f"{url}: server ignored the byte range (HTTP {response.status_code})")
        return response.raw


@dataclass(frozen=True)
class Month:
    """One source file: variable, month (first day), URL and size in bytes."""

    variable: str
    month: pd.Timestamp
    url: str
    size: int


@dataclass(frozen=True)
class Message:
    """One GRIB message of a file: where it is and what it holds."""

    offset: int
    length: int
    valid: datetime
    level: int
    param: tuple[int, int, int]
    points: int


class LayoutError(ValueError):
    """A file whose messages are not the regular hours-by-layers grid the store needs."""


def _be(buf: bytes, start: int, stop: int) -> int:
    return int.from_bytes(buf[start:stop], "big")


def parse_header(buf: bytes, offset: int = 0) -> Message:
    """Read one GRIB2 message's header (sections 0 to 4) from its first bytes.

    Valid time is the reference time plus the forecast time for product template 4.0, and the end
    of the overall time interval for 4.8 (statistical processing). The layer is the scaled value
    of the first fixed surface.

    Args:
        buf: At least the first :data:`HEADER_BYTES` bytes of the message (or all of it).
        offset: The message's offset in its file, recorded in the result.

    Raises:
        LayoutError: when the bytes are not a GRIB2 message with a supported product template.
    """
    if buf[:4] != b"GRIB" or buf[7] != 2:
        raise LayoutError(f"not a GRIB2 message at offset {offset}")
    length = _be(buf, 8, 16)
    discipline = buf[6]
    pos = 16
    reference = points = None
    while pos + 5 <= len(buf):
        size, number = _be(buf, pos, pos + 4), buf[pos + 4]
        if pos + size > len(buf) and number != 4:
            raise LayoutError(f"header at offset {offset} longer than {len(buf)} bytes")
        if number == 1:
            reference = datetime(
                _be(buf, pos + 12, pos + 14), *(buf[pos + i] for i in range(14, 19))
            )
        elif number == 3:
            points = _be(buf, pos + 6, pos + 10)
        elif number == 4:
            if reference is None or points is None or pos + size > len(buf):
                raise LayoutError(f"incomplete header at offset {offset}")
            template = _be(buf, pos + 7, pos + 9)
            if template not in (0, 8):
                raise LayoutError(f"product template 4.{template} at offset {offset}")
            unit = buf[pos + 17]
            if unit not in _UNITS:
                raise LayoutError(f"time unit {unit} at offset {offset}")
            step = timedelta(**{_UNITS[unit]: _be(buf, pos + 18, pos + 22)})
            valid = reference + step
            if template == 8:
                valid = datetime(
                    _be(buf, pos + 34, pos + 36), *(buf[pos + i] for i in range(36, 41))
                )
            scale = buf[pos + 23]
            level = _be(buf, pos + 24, pos + 28) // 10**scale if buf[pos + 22] != 255 else 0
            param = (discipline, buf[pos + 9], buf[pos + 10])
            return Message(offset, length, valid, level, param, points)
        pos += size
    raise LayoutError(f"no product definition section at offset {offset}")


def _read_exact(fh, size: int) -> bytes:
    out = bytearray()
    while len(out) < size:
        block = fh.read(size - len(out))
        if not block:
            raise OSError(f"stream ended {size - len(out)} bytes short")
        out += block
    return bytes(out)


def _skip(fh, size: int) -> None:
    while size > 0:
        size -= len(_read_exact(fh, min(size, 1 << 22)))


def scan_file(month: Month, http: Http) -> list[Message]:
    """Every message of a file: one streamed request that reads each header and skips the data.

    DWD answers a few requests per second before refusing with HTTP 429, and a message is only
    about 0.8 MB, so one sequential stream of the whole file (about 10 MB/s, a minute for a
    600 MB month) is faster than one range request per message. Each message's indicator section
    gives its length and so the next offset. A dropped connection resumes at the message that
    was being read, after the retries pause.

    Raises:
        LayoutError: when the walk does not end exactly at the file's size or a header is odd.
        Exception: the last failure once the retries are used up.
    """
    out: list[Message] = []
    state = {"pos": 0}
    problem: list[LayoutError] = []

    def stream() -> None:
        with http.open(month.url, state["pos"]) as fh:
            while state["pos"] < month.size:
                pos = state["pos"]
                head = _read_exact(fh, 16)
                try:
                    if head[:4] != b"GRIB":
                        raise LayoutError(f"{month.url}: no GRIB message at offset {pos}")
                    total = _be(head, 8, 16)
                    if total < 16 or total > month.size - pos:
                        raise LayoutError(f"{month.url}: message at {pos} is {total} bytes")
                    head += _read_exact(fh, min(HEADER_BYTES, total) - 16)
                    message = parse_header(head, pos)
                except LayoutError as exc:
                    problem.append(exc)
                    return
                _skip(fh, message.length - len(head))
                out.append(message)
                state["pos"] = pos + message.length

    with_retries(stream, f"scanning {month.url}")
    if problem:
        raise problem[0]
    if state["pos"] != month.size:
        raise LayoutError(f"{month.url}: messages end at {state['pos']}, file is {month.size}")
    return out


def layout(messages: Sequence[Message], month: Month) -> tuple[list[datetime], list[int]]:
    """The sorted valid times and layers of a file; each pair must occur exactly once.

    Raises:
        LayoutError: on a repeated or missing (time, layer) pair, other parameters in the file
            or a grid whose point count is not :data:`NCELL`.
    """
    if not messages:
        raise LayoutError(f"{month.url}: no messages")
    if {m.points for m in messages} != {NCELL}:
        raise LayoutError(f"{month.url}: grid is not the {NCELL}-cell ICON-DREAM-EU grid")
    if len({m.param for m in messages}) != 1:
        raise LayoutError(f"{month.url}: more than one parameter")
    times = sorted({m.valid for m in messages})
    levels = sorted({m.level for m in messages})
    if len({(m.valid, m.level) for m in messages}) != len(messages):
        raise LayoutError(f"{month.url}: a (time, layer) pair repeats")
    if len(messages) != len(times) * len(levels):
        raise LayoutError(f"{month.url}: {len(messages)} messages for {len(times)}x{len(levels)}")
    return times, levels


def _parse_index(html: str) -> dict[str, int | None]:
    """``{name: size}`` of an Apache/nginx directory index (None for folders)."""
    return {f["name"]: None if f["size"] == "-" else int(f["size"]) for f in _INDEX.finditer(html)}


def list_variables(http: Http) -> list[str]:
    """Variable folders under ``hourly/``."""
    page = http.get_text(f"{HOURLY}/")
    return sorted(
        n.rstrip("/")
        for n, s in _parse_index(page).items()
        if n.endswith("/") and s is None and n != "../"
    )


def list_months(
    variable: str,
    start: pd.Timestamp,
    end: pd.Timestamp,
    http: Http,
    problems: list[str] | None = None,
) -> list[Month]:
    """Monthly files of ``variable`` in ``[start, end]``.

    A name that is not ``ICON-DREAM-EU_<YYYYMM>_<variable>_hourly.grb`` and a month missing
    between the first and last one found are appended to ``problems`` and logged, so that a
    run can exit non-zero.
    """
    problems = [] if problems is None else problems
    page = http.get_text(f"{HOURLY}/{variable}/")
    name = re.compile(rf"^ICON-DREAM-EU_(?P<ym>\d{{6}})_{re.escape(variable)}_hourly\.grb$")
    out = []
    for key, size in _parse_index(page).items():
        if key == "../":
            continue
        found = name.match(key)
        if not found or size is None:
            problems.append(f"{variable}: unexpected name {key}")
            continue
        month = pd.Timestamp(f"{found['ym'][:4]}-{found['ym'][4:]}-01")
        if start <= month <= end:
            out.append(Month(variable, month, f"{HOURLY}/{variable}/{key}", size))
    out.sort(key=lambda m: m.month)
    if out:
        expected = pd.date_range(out[0].month, out[-1].month, freq="MS")
        gone = sorted(set(expected) - {m.month for m in out})
        if gone:
            problems.append(f"{variable}: missing months {[f'{m:%Y-%m}' for m in gone]}")
    for line in problems:
        logger.warning(line)
    return out


@dataclass(frozen=True)
class Grid:
    """The ICON grid's cell centres (degrees), cell areas (m2, when present) and identity."""

    clat: np.ndarray
    clon: np.ndarray
    uuid: str = GRID_UUID
    number: int = GRID_NUMBER
    area: np.ndarray | None = None


def load_grid(
    source: str | Path = GRID_URL, cache: Path | None = None, http: HttpClient | None = None
) -> Grid:
    """Cell centres from the grid file (radians there, degrees here), checked against the messages.

    A URL is downloaded once into ``cache`` (default: the temporary directory) because the file
    is netCDF classic, which cannot be read piecewise.

    Raises:
        ValueError: when the file is not grid :data:`GRID_NUMBER` with :data:`NCELL` cells.
    """
    path = Path(source) if not str(source).startswith("http") else None
    if path is None:
        cache = cache or Path(tempfile.gettempdir()) / "icon_dream_grid.nc"
        if not cache.exists():
            (http or HttpClient()).download(str(source), cache)
        path = cache
    with xr.open_dataset(path) as ds:
        uuid = str(ds.attrs.get("uuidOfHGrid"))
        number = int(ds.attrs.get("number_of_grid_used", -1))
        if uuid != GRID_UUID or number != GRID_NUMBER or ds.sizes["cell"] != NCELL:
            raise ValueError(f"{source}: grid {number} {uuid}, {ds.sizes['cell']} cells")
        area = ds["cell_area"].values if "cell_area" in ds.variables else None
        return Grid(np.degrees(ds["clat"].values), np.degrees(ds["clon"].values), area=area)


def describe(message: bytes) -> dict:
    """Attributes of a variable from one whole message, read with ecCodes."""
    import eccodes

    handle = eccodes.codes_new_from_message(bytes(message))
    try:
        keys = {
            "units": "units",
            "long_name": "name",
            "grib_short_name": "shortName",
            "grib_param_id": "paramId",
            "grib_step_type": "stepType",
            "grib_type_of_level": "typeOfLevel",
            "grib_packing_type": "packingType",
            "grib_grid_uuid": "uuidOfHGrid",
            "grib_number_of_grid_used": "numberOfGridUsed",
        }
        out = {}
        for attr, key in keys.items():
            try:
                out[attr] = eccodes.codes_get(handle, key)
            except Exception:  # noqa: BLE001 - a key a message lacks is left out
                continue
    finally:
        eccodes.codes_release(handle)
    return out


def _manifest_array(
    messages: dict[tuple[datetime, int], Message],
    times: Sequence[datetime],
    levels: Sequence[int],
    urls: dict[datetime, str],
    attrs: dict,
    dims: tuple[str, ...],
):
    from virtualizarr.manifests import ChunkManifest, ManifestArray
    from virtualizarr.manifests.utils import create_v3_array_metadata

    shape = (len(times), len(levels), 1) if "level" in dims else (len(times), 1)
    paths = np.full(shape, "", dtype=np.dtypes.StringDType())
    offsets = np.zeros(shape, dtype=np.uint64)
    lengths = np.zeros(shape, dtype=np.uint64)
    for i, t in enumerate(times):
        for j, level in enumerate(levels):
            if (t, level) not in messages:
                continue
            m = messages[(t, level)]
            index = (i, j, 0) if "level" in dims else (i, 0)
            paths[index], offsets[index], lengths[index] = urls[t], m.offset, m.length
    metadata = create_v3_array_metadata(
        shape=(*(len(times), *((len(levels),) if "level" in dims else ())), NCELL),
        data_type=np.dtype("float32"),
        chunk_shape=((1, 1, NCELL) if "level" in dims else (1, NCELL)),
        fill_value=float("nan"),
        codecs=grib_refs.eccodes_codecs(),
        attributes=attrs,
        dimension_names=dims,
    )
    manifest = ChunkManifest.from_arrays(paths=paths, offsets=offsets, lengths=lengths)
    return ManifestArray(metadata=metadata, chunkmanifest=manifest)


def group_attrs(variable: str, extra: dict | None = None) -> dict:
    """Group attributes: title, source, licence, citation, codec and grid notes."""
    return {
        "title": f"DWD ICON-DREAM-EU reanalysis {variable}, hourly",
        "source": f"{HOURLY}/{variable}/",
        "license": LICENSE,
        "attribution": CITATION,
        "codec_required": CODEC_NOTE,
        "grid": GRID_NOTE,
        "time_convention": (
            "valid time; for averages, maxima, minima and accumulations the end of the hour "
            "they cover"
        ),
        "virtual_source": f"chunks reference {SITE} by byte range; no data copied",
        **(extra or {}),
    }


def build_virtual_dataset(
    months: Sequence[Month],
    http: Http,
    grid: Grid,
    reference: list[int] | None = None,
    workers: int = 1,
    after: np.datetime64 | None = None,
) -> tuple[xr.Dataset | None, list[tuple[Month, str]]]:
    """The files of one variable stacked on ``time``, and the ``(month, reason)`` left out.

    ``after`` is the newest stored time of the main group: a file starting at or before it is
    left out and reported (it would break the group's order). A file that cannot be read after
    the retries raises, so nothing newer is written past it. A
    file that reads but whose messages are not the regular grid, whose layers differ from
    ``reference`` (the group's stored layers and attributes) or whose times overlap an earlier
    file of the batch is left out and reported.

    Raises:
        Exception: the last failure of a file that would not read.
    """

    def attempt(month: Month):
        try:
            messages = scan_file(month, http)
            return month, messages, layout(messages, month)
        except LayoutError as exc:
            return month, None, exc

    with ThreadPoolExecutor(workers) as pool:
        scanned = list(pool.map(attempt, months))
    skipped: list[tuple[Month, str]] = []
    kept = []
    seen: set[datetime] = set()
    levels = reference
    for month, messages, found in scanned:
        if isinstance(found, LayoutError):
            skipped.append((month, str(found)))
            continue
        times, month_levels = found
        levels = month_levels if levels is None else levels
        if month_levels != levels:
            skipped.append((month, f"layers {month_levels} differ from {levels}"))
        elif after is not None and np.datetime64(times[0], "ns") <= after:
            skipped.append((month, f"first time {times[0]} is not after the stored {after}"))
        elif seen & set(times):
            skipped.append((month, "times already in an earlier file of this batch"))
        else:
            seen.update(times)
            kept.append((month, messages, times))
    if not kept:
        return None, skipped
    first = kept[0][0]
    times = sorted(seen)
    by_key = {(m.valid, m.level): m for _, msgs, _ in kept for m in msgs}
    urls = {m.valid: month.url for month, msgs, _ in kept for m in msgs}
    head = http.get_range(first.url, kept[0][1][0].offset, kept[0][1][0].length)
    three = len(levels) > 1
    dims = ("time", "level", "cell") if three else ("time", "cell")
    attrs = {**describe(head), "grib_levels": [int(x) for x in levels]}
    if str(attrs.get("grib_grid_uuid", "")).replace("-", "") != GRID_UUID.replace("-", ""):
        raise ValueError(f"{first.url}: grid {attrs.get('grib_grid_uuid')} is not {GRID_UUID}")
    array = _manifest_array(by_key, times, levels, urls, attrs, dims)
    coords = {
        "time": ("time", np.array(times, dtype="datetime64[ns]")),
        "clat": ("cell", grid.clat, {"units": "degrees_north", "standard_name": "latitude"}),
        "clon": ("cell", grid.clon, {"units": "degrees_east", "standard_name": "longitude"}),
    }
    if three:
        coords["level"] = (
            "level",
            np.array(levels, dtype="int32"),
            {"long_name": "ICON model layer index (GRIB level)"},
        )
    ds = xr.Dataset(
        {first.variable: xr.Variable(dims, array, attrs=attrs)},
        coords=coords,
        attrs=group_attrs(
            first.variable, {"source_months": sorted(f"{m.month:%Y-%m}" for m, _, _ in kept)}
        ),
    )
    ds["time"].encoding = {"units": "hours since 1970-01-01", "dtype": "int64"}
    return ds, skipped


@dataclass(frozen=True)
class Constant:
    """One message of the constant-fields file: name, level, byte range and values' count."""

    name: str
    level: int
    offset: int
    length: int
    points: int
    level_type: str


def scan_constants(path: Path) -> list[Constant]:
    """The messages of the (local) constant-fields file, read with ecCodes headers.

    Raises:
        LayoutError: on another grid, a repeated ``(name, level)``, a three-dimensional field
            whose levels are not 1..n of ``generalVertical``, or a file that ends mid-message.
    """
    import eccodes

    out: list[Constant] = []
    seen: set[tuple[str, int]] = set()
    try:
        with open(path, "rb") as fh:
            while (handle := eccodes.codes_grib_new_from_file(fh, headers_only=True)) is not None:
                try:
                    uuid = str(eccodes.codes_get(handle, "uuidOfHGrid"))
                    item = Constant(
                        str(eccodes.codes_get(handle, "shortName")),
                        int(eccodes.codes_get(handle, "level")),
                        int(eccodes.codes_get_message_offset(handle)),
                        int(eccodes.codes_get_message_size(handle)),
                        int(eccodes.codes_get(handle, "numberOfPoints")),
                        str(eccodes.codes_get(handle, "typeOfLevel")),
                    )
                finally:
                    eccodes.codes_release(handle)
                if uuid != GRID_UUID.replace("-", "") or item.points != NCELL:
                    raise LayoutError(
                        f"{path}: {item.name} is on grid {uuid}, {item.points} points"
                    )
                if (item.name, item.level) in seen:
                    raise LayoutError(f"{path}: {item.name} level {item.level} repeats")
                seen.add((item.name, item.level))
                out.append(item)
    except eccodes.CodesInternalError as exc:
        raise LayoutError(f"{path}: {exc}") from exc
    if not out or out[-1].offset + out[-1].length != Path(path).stat().st_size:
        raise LayoutError(f"{path}: messages do not end at the end of the file")
    for name in {c.name for c in out}:
        mine = sorted((c for c in out if c.name == name), key=lambda c: c.level)
        if len(mine) > 1 and (
            [c.level for c in mine] != list(range(1, len(mine) + 1))
            or {c.level_type for c in mine} != {"generalVertical"}
        ):
            raise LayoutError(f"{path}: {name} levels are not 1..{len(mine)} of generalVertical")
    return out


def _constant_array(messages: list[Constant], url: str, attrs: dict):
    """A manifest array of one constant field: ``(cell,)`` or ``(half_level, cell)``."""
    from virtualizarr.manifests import ChunkManifest, ManifestArray
    from virtualizarr.manifests.utils import create_v3_array_metadata

    messages = sorted(messages, key=lambda c: c.level)
    three = len(messages) > 1
    shape = (len(messages), 1) if three else (1,)
    paths = np.full(shape, url, dtype=np.dtypes.StringDType())
    offsets = np.array([c.offset for c in messages], dtype=np.uint64).reshape(shape)
    lengths = np.array([c.length for c in messages], dtype=np.uint64).reshape(shape)
    dims = ("half_level", "cell") if three else ("cell",)
    metadata = create_v3_array_metadata(
        shape=(len(messages), NCELL) if three else (NCELL,),
        data_type=np.dtype("float32"),
        chunk_shape=(1, NCELL) if three else (NCELL,),
        fill_value=float("nan"),
        codecs=grib_refs.eccodes_codecs(),
        attributes=attrs,
        dimension_names=dims,
    )
    manifest = ChunkManifest.from_arrays(paths=paths, offsets=offsets, lengths=lengths)
    return dims, ManifestArray(metadata=metadata, chunkmanifest=manifest)


def build_invariant_dataset(path: Path, url: str, grid: Grid) -> xr.Dataset:
    """The constant fields as references to ``url`` (``path`` is a local copy, scanned for headers).

    Each field is one chunk per GRIB message: ``lsm`` and ``HSURF`` are ``(cell,)``, ``HHL`` (the
    layer interface heights) is ``(half_level, cell)``. ``clat``, ``clon`` and, when the grid
    file has it, ``cell_area`` are stored as plain arrays.
    """
    messages = scan_constants(path)
    variables = {}
    for name in sorted({c.name for c in messages}):
        mine = [c for c in messages if c.name == name]
        with open(path, "rb") as fh:
            fh.seek(mine[0].offset)
            attrs = describe(fh.read(mine[0].length))
        attrs = {**attrs, "grib_levels": [c.level for c in mine]}
        dims, array = _constant_array(mine, url, attrs)
        variables[name] = xr.Variable(dims, array, attrs=attrs)
    coords = {
        "clat": ("cell", grid.clat, {"units": "degrees_north", "standard_name": "latitude"}),
        "clon": ("cell", grid.clon, {"units": "degrees_east", "standard_name": "longitude"}),
    }
    if grid.area is not None:
        coords["cell_area"] = (
            "cell",
            np.asarray(grid.area),
            {"units": "m2", "long_name": "cell area of the ICON grid file"},
        )
    levels = max((len([c for c in messages if c.name == v]) for v in variables), default=0)
    if any(v.dims == ("half_level", "cell") for v in variables.values()):
        coords["half_level"] = (
            "half_level",
            np.arange(1, levels + 1, dtype="int32"),
            {"long_name": "ICON half level (layer interface) index, GRIB level"},
        )
    return xr.Dataset(
        variables,
        coords=coords,
        attrs={
            **group_attrs("constant fields", {"source": url, "title": INVARIANT_TITLE}),
            "vertical": (
                "HHL is the height in m of the layer interfaces; layer k lies between half "
                "levels k and k+1"
            ),
        },
    )


def write_invariant(repo, month: Month, http: Http, grid: Grid, directory: Path) -> str:
    """Write the ``invariant`` group once; an existing group is never rewritten.

    The caller must hold the store's writer claim (:func:`run` does). The file is downloaded to
    ``directory`` (a few range requests) for the headers and removed once the group is committed.

    Returns:
        ``"written"`` or ``"present"``.
    """
    session = repo.writable_session("main")
    if stored_group(session, INVARIANT) is not None:
        logger.info(f"{INVARIANT} group already stored; not rewritten")
        return "present"
    path = download(month, directory, http)
    try:
        ds = build_invariant_dataset(path, month.url, grid)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            ds.vz.to_icechunk(session.store, group=INVARIANT)
        _stamp_root(session)
        session.commit(f"icon-dream-eu {INVARIANT}: {', '.join(ds.data_vars)} (virtual)")
    finally:
        path.unlink(missing_ok=True)
    return "written"


def readback_invariant(repo, path: Path, grid: Grid) -> int:
    """Check the stored ``invariant`` group against the local constant-fields file and the grid.

    Every two-dimensional field and the first, middle and last half level of a three-dimensional
    one are read through the references and the codec and compared with ecCodes on ``path``;
    ``clat``, ``clon`` and ``cell_area`` are compared with ``grid``.

    Returns:
        The number of messages compared.

    Raises:
        AssertionError: on a missing field or a differing value.
    """
    import eccodes

    ds = stored_group(repo.readonly_session("main"), INVARIANT)
    assert ds is not None, f"{INVARIANT}: group not stored"
    np.testing.assert_array_equal(ds["clat"].values, grid.clat)
    np.testing.assert_array_equal(ds["clon"].values, grid.clon)
    if grid.area is not None:
        np.testing.assert_array_equal(ds["cell_area"].values, grid.area)
    messages = scan_constants(path)

    def direct(item: Constant) -> np.ndarray:
        with open(path, "rb") as fh:
            fh.seek(item.offset)
            handle = eccodes.codes_new_from_message(fh.read(item.length))
        try:
            return np.asarray(eccodes.codes_get_values(handle), dtype="f4")
        finally:
            eccodes.codes_release(handle)

    checked = 0
    for name in sorted({c.name for c in messages}):
        assert name in ds.data_vars, f"{INVARIANT}/{name}: not stored"
        mine = sorted((c for c in messages if c.name == name), key=lambda c: c.level)
        picks = sorted({0, len(mine) // 2, len(mine) - 1}) if len(mine) > 1 else [0]
        for k in picks:
            sel = ds[name].isel(half_level=k) if "half_level" in ds[name].dims else ds[name]
            time.sleep(READ_PAUSE)
            got = with_retries(lambda: sel.values, f"reading {INVARIANT}/{name}")
            np.testing.assert_array_equal(got, direct(mine[k]))
            checked += 1
    return checked


def _stamp_root(session) -> None:
    """Record the licence, citation, codec and grid on the store's root group."""
    import zarr

    root = zarr.open_group(session.store, mode="a")
    root.attrs.update(
        {
            "title": "DWD ICON-DREAM-EU regional reanalysis, hourly (virtual GRIB references)",
            "license": LICENSE,
            "attribution": CITATION,
            "codec_required": CODEC_NOTE,
            "grid": GRID_NOTE,
        }
    )


def source_months(ds: xr.Dataset | None) -> set[str]:
    """The ``YYYY-MM`` of the source files a stored group holds (its ``source_months`` attribute).

    Progress is kept by source file, not derived from the stored times: an accumulation or mean
    file for month M runs from M-01 01:00 to (M+1)-01 00:00, so its last time lies in the next
    month. A group written before the attribute existed falls back to the months of its times.
    """
    if ds is None:
        return set()
    if "source_months" in ds.attrs:
        return set(ds.attrs["source_months"])
    return {f"{pd.Timestamp(t):%Y-%m}" for t in ds.time.values}


def _stored_layers(ds: xr.Dataset | None, variable: str) -> list[int] | None:
    """The layers a stored group holds, None when the group does not exist yet."""
    return None if ds is None else [int(x) for x in ds[variable].attrs["grib_levels"]]


def _append(repo, months: Sequence[Month], http: Http, grid: Grid, workers: int) -> dict:
    """Append the months not yet stored (newer to ``<var>``, older to ``late/<var>``).

    The caller holds the writer claim. A file that will not read raises before any commit of
    this call, so no newer month is written past it.
    """
    out = {"appended": 0, "late": 0, "skipped": []}
    if not months:
        return out
    variable = months[0].variable
    session = repo.writable_session("main")
    main_ds = stored_group(session, variable)
    late_ds = stored_group(session, f"{LATE}/{variable}")
    main_months = source_months(main_ds)
    late_months = source_months(late_ds)
    seen = main_months | late_months
    todo = [m for m in months if f"{m.month:%Y-%m}" not in seen]
    newest = max(main_months) if main_months else None
    fresh = [m for m in todo if newest is None or f"{m.month:%Y-%m}" > newest]
    late = [m for m in todo if m not in fresh]
    after = None if main_ds is None else main_ds.time.values.max()
    reference = _stored_layers(main_ds if main_ds is not None else late_ds, variable)
    built = []
    for batch, path, key in ((fresh, variable, "appended"), (late, f"{LATE}/{variable}", "late")):
        if not batch:
            continue
        ds, skipped = build_virtual_dataset(
            batch, http, grid, reference, workers, after if path == variable else None
        )
        out["skipped"] += [(m.url, why) for m, why in skipped]
        if ds is not None:
            built.append((ds, path, key))
    for ds, path, key in built:
        session = repo.writable_session("main")
        stored = stored_group(session, path)
        existing = stored is not None
        done_months = source_months(stored)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            ds.vz.to_icechunk(
                session.store, group=path, **({"append_dim": "time"} if existing else {})
            )
        _stamp_root(session)
        import zarr

        group = zarr.open_group(session.store, path=path, mode="a")
        group.attrs["source_months"] = sorted(done_months | set(ds.attrs["source_months"]))
        first, last = ds.time.values[[0, -1]]
        session.commit(f"icon-dream-eu {path}: {first}..{last} (virtual)")
        out[key] = int(ds.sizes["time"])
    for url, why in out["skipped"]:
        logger.warning(f"not written {url}: {why}")
    return out


class DirectFile:
    """A local GRIB file read with ecCodes alone, one message at a time, by (valid time, layer).

    Only the headers are read on opening; a message is decoded when asked for, so a 6 GB
    month of a layered variable does not have to fit in memory. This is the reference the
    readback compares the store with: it shares no code with the codec or the scanner.

    Args:
        path: The GRIB file.
        delete: Remove the file on :meth:`close`.
    """

    def __init__(self, path: Path, delete: bool = False):
        """Index the messages of ``path`` by valid time and layer."""
        import eccodes

        self.path = Path(path)
        self.delete = delete
        self._index: dict[tuple[datetime, int], tuple[int, int]] = {}
        with open(self.path, "rb") as fh:
            while (handle := eccodes.codes_grib_new_from_file(fh, headers_only=True)) is not None:
                try:
                    date = eccodes.codes_get(handle, "validityDate")
                    hhmm = eccodes.codes_get(handle, "validityTime")
                    key = (
                        datetime.strptime(f"{date}{hhmm:04d}", "%Y%m%d%H%M"),
                        int(eccodes.codes_get(handle, "level")),
                    )
                    self._index[key] = (
                        eccodes.codes_get_message_offset(handle),
                        eccodes.codes_get_message_size(handle),
                    )
                finally:
                    eccodes.codes_release(handle)

    def keys(self) -> list[tuple[datetime, int]]:
        """The ``(valid time, layer)`` of every message."""
        return list(self._index)

    def __getitem__(self, key: tuple[datetime, int]) -> np.ndarray:
        """The message's values as float32, bitmap-missing points as NaN."""
        import eccodes

        offset, size = self._index[key]
        with open(self.path, "rb") as fh:
            fh.seek(offset)
            handle = eccodes.codes_new_from_message(fh.read(size))
        try:
            values = eccodes.codes_get_values(handle)
            if eccodes.codes_get(handle, "bitmapPresent"):
                missing = eccodes.codes_get(handle, "missingValue")
                values = np.where(values == missing, np.nan, values)
        finally:
            eccodes.codes_release(handle)
        return np.asarray(values, dtype="f4")

    def close(self) -> None:
        """Delete the file when it was opened with ``delete``."""
        if self.delete:
            self.path.unlink(missing_ok=True)


def download(month: Month, directory: Path, http: Http | None = None) -> Path:
    """The whole file of ``month`` in ``directory`` (for the readback), in message-sized reads."""
    http = http or HttpClient()
    path = directory / month.url.rsplit("/", 1)[-1]
    if path.exists() and path.stat().st_size == month.size:
        return path
    step = 32 << 20
    tmp = path.with_suffix(".part")
    with open(tmp, "wb") as fh:
        for pos in range(0, month.size, step):
            fh.write(http.get_range(month.url, pos, min(step, month.size - pos)))
    tmp.rename(path)
    return path


def readback(
    repo,
    files: dict[str, list[Month]],
    opener: Callable[[Month], DirectFile],
) -> int:
    """Check each variable's stored times and values against the source files.

    For every variable of ``files`` the first, middle and last month stored in ``<var>`` or
    ``late/<var>`` is compared with ``opener(month)`` (the file decoded directly with ecCodes,
    by valid time and layer) at its first, middle and last time and first and last layer: the
    values read through the references and the codec must be identical, and every time of the
    file must be stored, consecutively. ``time`` must be unique and, in the main group,
    increasing.

    Returns:
        The number of files compared.

    Raises:
        AssertionError: on a missing month, a bad order or a differing value.
    """
    session = repo.readonly_session("main")
    checked = 0
    for variable, months in files.items():
        done = 0
        for path in (variable, f"{LATE}/{variable}"):
            ds = stored_group(session, path)
            if ds is None:
                continue
            index = ds.indexes["time"]
            assert index.is_unique, f"{path}: time repeats"
            if path == variable:
                assert index.is_monotonic_increasing, f"{path}: time not increasing"
            here = [m for m in months if index.isin([m.month, m.month + timedelta(hours=1)]).any()]
            if not here:
                continue
            for month in {m.month: m for m in (here[0], here[len(here) // 2], here[-1])}.values():
                want = with_retries(lambda: opener(month), f"decoding {month.url}")
                try:
                    keys = want.keys()
                    times = sorted({t for t, _ in keys})
                    levels = sorted({lv for _, lv in keys})
                    member = index.get_indexer(pd.DatetimeIndex(times))
                    assert (member >= 0).all(), f"{path}: {month.month:%Y-%m} times not stored"
                    assert (np.diff(member) == 1).all(), f"{path}: {month.month:%Y-%m} not in a row"
                    picks = sorted({0, len(times) // 2, len(times) - 1})
                    for k in picks:
                        for level in sorted({levels[0], levels[-1]}):
                            sel = ds[variable].isel(time=int(member[k]))
                            if "level" in sel.dims:
                                sel = sel.sel(level=level)
                            got = with_retries(lambda: sel.values, f"reading {path}")
                            np.testing.assert_array_equal(got, want[(times[k], level)])
                finally:
                    getattr(want, "close", lambda: None)()
                done += 1
        assert done or not months, f"{variable}: none of the files is stored"
        checked += done
    return checked


def run(
    repo,
    files: dict[str, list[Month]],
    http: Http,
    grid: Grid,
    opener: Callable[[Month], DirectFile],
    batch: int = 6,
    workers: int = 1,
    name: str | None = None,
    invariant: tuple[Month, Path] | None = None,
) -> dict:
    """Append ``files`` (``{variable: months}``) under one writer claim, then read back.

    With ``invariant`` (the constant-fields file as a :class:`Month` and a scratch directory)
    the ``invariant`` group is written first when it is not stored yet, and read back at the end;
    a group that is already stored is neither rewritten nor read back (no download).

    Returns:
        ``{"appended": n, "late": n, "skipped": [(url, reason), ...], "checked": n}``.

    Raises:
        AssertionError: when the readback disagrees with the source files.
    """
    from planetary_datasets.providers.odim.pvol import unique_writer, writer_claim

    total: dict = {"appended": 0, "late": 0, "skipped": []}
    with writer_claim(repo, name or unique_writer("icon-dream")):
        if invariant is not None:
            total["invariant"] = write_invariant(repo, invariant[0], http, grid, invariant[1])
        for variable, months in files.items():
            for i in range(0, len(months), batch):
                got = _append(repo, months[i : i + batch], http, grid, workers)
                total["appended"] += got["appended"]
                total["late"] += got["late"]
                total["skipped"] += got["skipped"]
            logger.info(f"{variable}: {total}")
        total["checked"] = readback(repo, files, opener)
        if invariant is not None and total.get("invariant") == "written":
            path = download(invariant[0], invariant[1], http)
            try:
                total["invariant_checked"] = readback_invariant(repo, path, grid)
            finally:
                path.unlink(missing_ok=True)
        logger.info(f"readback ok: {total}")
    return total


def _reader_config():
    """Repository config registering the DWD HTTPS server as a virtual chunk container."""
    import icechunk

    config = icechunk.RepositoryConfig.default()
    config.set_virtual_chunk_container(icechunk.VirtualChunkContainer(SITE, icechunk.http_store()))
    return config


def _open_repo(prefix: str | None = None):
    """The store on Source Cooperative, read anonymously."""
    import icechunk

    storage = icechunk.s3_storage(
        bucket="us-west-2.opendata.source.coop",
        prefix=prefix or STORE_PREFIX,
        region="us-west-2",
        anonymous=True,
    )
    return icechunk.Repository.open(
        storage,
        config=_reader_config(),
        authorize_virtual_chunk_access=icechunk.containers_credentials(
            {SITE: icechunk.Credentials.HttpAccess()}
        ),
    )


def open_invariant(prefix: str | None = None, repo=None) -> xr.Dataset | None:
    """The ``invariant`` group lazily (``lsm``, ``HSURF``, ``HHL`` and the grid coordinates).

    Needs the ``eccodes_grib`` codec like :func:`open_variable`. Returns None when the store has
    no such group.
    """
    repo = repo or _open_repo(prefix)
    return stored_group(repo.readonly_session("main"), INVARIANT)


def open_variable(
    variable: str,
    late: bool = False,
    prefix: str | None = None,
    repo=None,
    invariant: bool = True,
) -> xr.Dataset:
    """Open one variable of the store lazily and anonymously; reads go to opendata.dwd.de.

    Registers the ``eccodes_grib`` codec first (the reader needs ``eccodes`` with AEC support).
    The result has dimensions ``(time, cell)`` or ``(time, level, cell)`` and the cell centres
    as the coordinates ``clat`` and ``clon`` (degrees). With ``invariant`` (the default, True)
    the constant fields of the ``invariant`` group are attached as coordinates (still lazy):
    the land-sea mask ``lsm``, surface height ``HSURF``, interface heights ``HHL`` on
    ``half_level`` and the cell area ``cell_area``; a store without that group gives the
    variable alone.

    Args:
        variable: DWD folder name, for example ``T_2M`` or ``U``.
        late: Open ``late/<variable>``, the months older than the group's newest.
        prefix: Store prefix on Source Cooperative; defaults to :data:`STORE_PREFIX`.
        repo: An open repository to read instead (tests, local stores).
        invariant: Attach the constant fields and the grid's cell areas.
    """
    repo = repo or _open_repo(prefix)
    path = f"{LATE}/{variable}" if late else variable
    ds = xr.open_zarr(repo.readonly_session("main").store, group=path, consolidated=False)
    ds = ds.assign_coords({k: ds[k] for k in ("clat", "clon") if k in ds.variables})
    if invariant:
        const = open_invariant(repo=repo)
        if const is not None:
            keep = {k: const[k] for k in (*const.data_vars, "cell_area") if k in const.variables}
            ds = ds.assign_coords(keep)
    return ds


def main(argv=None) -> int:
    """Append the months of ``--start``..``--end`` of each variable, then read them back.

    Returns:
        0 when everything was written and read back, 1 when a listing problem or a skipped
        file was reported.
    """
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--variables", nargs="+", help="default: every hourly variable")
    parser.add_argument("--start", type=pd.Timestamp, help="YYYY-MM (required for variables)")
    parser.add_argument("--end", type=pd.Timestamp, help="YYYY-MM (required for variables)")
    parser.add_argument(
        "--invariant", action="store_true", help="also write the invariant group once"
    )
    parser.add_argument("--invariant-only", action="store_true", help="only the invariant group")
    parser.add_argument("--batch", type=int, default=6, help="months per commit")
    parser.add_argument("--workers", type=int, default=1, help="files scanned at once")
    parser.add_argument("--min-interval", type=float, default=0.5, help="seconds between reads")
    parser.add_argument("--grid", default=GRID_URL, help="grid file URL or local path")
    args = parser.parse_args(argv)
    from planetary_datasets.config import get_config
    from planetary_datasets.providers.virtualized.virtual_repo import open_virtual_repo

    if not args.invariant_only and (args.start is None or args.end is None):
        parser.error("--start and --end are required unless --invariant-only")
    http = HttpClient(min_interval=args.min_interval)
    names = [] if args.invariant_only else args.variables or list_variables(http)
    problems: list[str] = []
    files = {v: list_months(v, args.start, args.end, http, problems) for v in names}
    grid = load_grid(args.grid)
    repo = open_virtual_repo(
        STORE_PREFIX,
        virtual_buckets=SITE,
        split_size=744,
        split_dim="time",
    )
    scratch = Path(get_config().data_dir) / "icon_dream_readback"
    scratch.mkdir(parents=True, exist_ok=True)

    def opener(month: Month):
        return DirectFile(download(month, scratch, http), delete=True)

    invariant = None
    if args.invariant or args.invariant_only:
        name = CONSTANTS_URL.rsplit("/", 1)[-1]
        size = _parse_index(http.get_text(INVARIANT_URL + "/"))[name]
        invariant = (Month("constant_fields", pd.Timestamp(0), CONSTANTS_URL, int(size)), scratch)
    total = run(repo, files, http, grid, opener, args.batch, args.workers, invariant=invariant)
    if problems or total["skipped"]:
        logger.error(
            f"{len(problems)} listing problem(s), {len(total['skipped'])} file(s) left out"
        )
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
