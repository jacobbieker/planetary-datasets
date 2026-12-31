"""Shared building blocks for VirtualiZarr stores of GRIB2 files, one chunk per message.

A GRIB2 file is a run of self-contained messages, each one field on one grid. A virtual store
needs, per message, the file URL, the byte offset, the length, and a zarr codec that decodes the
message bytes at read time. Nothing is copied. This module holds the parts that do not depend on
which archive is being referenced; the NOAA GEFS v12 reforecast
(:mod:`~planetary_datasets.providers.virtualized.gefsv12_reforecast`) and the NCEP CORe
reanalysis (:mod:`~planetary_datasets.providers.virtualized.core`) are built on it, and so
can other archives with a different file layout (for example DWD's ICON-DREAM, one monthly
GRIB2 file per variable on the native triangular grid, CCSDS/AEC packed).

Two ways to turn messages into references, chosen by what can decode them:

``gribberish`` path (regular lat/lon, Lambert ... grids it supports)
    :func:`parse_by_passes` runs gribberish's VirtualiZarr parser over the entries of an
    ``.idx`` and returns ready virtual datasets whose chunks are decoded by the ``gribberish``
    codec (:func:`gribberish_codecs`). gribberish 1.13 supports only latitude-longitude style
    grids, so it cannot read messages on a Gaussian grid (grid template 3.40), as CORe's, nor an
    unstructured grid.

``eccodes`` path (any grid and packing ecCodes can decode)
    The messages are located by an ``.idx`` (:func:`index_entries`) or by walking the file's
    message lengths (:func:`scan_entries`, for files with no index), their headers are checked
    (:func:`fetch_headers`, :class:`MessageHeader`), and the caller assembles
    :func:`message_array` objects, whose chunks are decoded by :class:`EccodesGribCodec`
    (``eccodes_grib``). Packing support is ecCodes': ``grid_complex_spatial_differencing``
    (template 5.3, CORe), and CCSDS/AEC (template 5.42) when the ecCodes build has libaec.
    Reading such a store needs this module imported (it registers the codec) and ecCodes
    installed.

Licence: ecCodes (the C library and its Python bindings) is Apache-2.0; libaec, which it uses
for CCSDS/AEC, is BSD-2-Clause. They are imported or linked, never vendored.

Everything the caller may want to swap is a parameter: the parser class and its pass selector
(``classify``), the codec pipeline (``codecs`` of :func:`message_array`, a list of zarr codec
dicts, so another decoder only has to be registered with zarr under its own name), the index
location (``index_path``), the retry wrapper (``retry``) and the object store (a VirtualiZarr
registry from :func:`s3_registry`, :func:`http_registry` or a test's own).
"""

from __future__ import annotations

import asyncio
import functools
import re
import struct
import threading
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any, Callable, Dict, Iterable, List, Sequence, Tuple

import numpy as np
import xarray as xr
from zarr.abc.codec import ArrayBytesCodec
from zarr.core.array_spec import ArraySpec
from zarr.core.buffer import Buffer, NDBuffer
from zarr.core.common import parse_named_configuration
from zarr.registry import register_codec

#: Name the eccodes decoder is registered under in zarr's codec registry.
ECCODES_CODEC = "eccodes_grib"
#: ecCodes decodes under this lock: its handles are independent but the library's global
#: state (definition caches, the grib_api context) is not guaranteed thread-safe in every
#: build, and the reads of a store arrive from many threads. The decode is the only part held.
ECCODES_LOCK = threading.Lock()
#: Bytes fetched from the start of each message to read sections 0 to 5.
HEADER_BYTES = 1024


def _no_retry(call: Callable[[], Any]) -> Any:
    return call()


# ---------------------------------------------------------------------------- object stores


def s3_registry(bucket: str, region: str, user_agent: str, bucket_url: str | None = None):
    """A VirtualiZarr registry over an anonymous S3 bucket, with retries and a user agent.

    Args:
        bucket: Bucket name.
        region: Bucket region.
        user_agent: Client user agent.
        bucket_url: Registry key (default ``s3://<bucket>``).
    """
    from obspec_utils.registry import ObjectStoreRegistry
    from obstore.store import S3Store

    store = S3Store(
        bucket,
        region=region,
        skip_signature=True,
        client_options={"user_agent": user_agent},
        retry_config={
            "max_retries": 5,
            "backoff": {
                "init_backoff": timedelta(seconds=0.5),
                "max_backoff": timedelta(seconds=30),
                "base": 2,
            },
            "retry_timeout": timedelta(minutes=3),
        },
    )
    return ObjectStoreRegistry({bucket_url or f"s3://{bucket}": store})


def http_registry(
    base_url: str,
    user_agent: str,
    timeout: float = 120.0,
    max_retries: int = 8,
    store=None,
):
    """A VirtualiZarr registry over a public HTTPS prefix, with a request timeout and retries.

    Args:
        base_url: URL prefix every referenced file lives under (no trailing slash).
        user_agent: Client user agent.
        timeout: Per-request timeout in seconds.
        max_retries: Retries the client makes of a failed request.
        store: An object store to use instead (tests).
    """
    from obspec_utils.registry import ObjectStoreRegistry
    from obstore.store import HTTPStore

    base = base_url.rstrip("/")
    store = store or HTTPStore.from_url(
        base,
        client_options={"user_agent": user_agent, "timeout": timedelta(seconds=timeout)},
        retry_config={
            "max_retries": max_retries,
            "backoff": {
                "init_backoff": timedelta(seconds=1),
                "max_backoff": timedelta(seconds=60),
                "base": 2,
            },
            "retry_timeout": timedelta(minutes=10),
        },
    )
    return ObjectStoreRegistry({base: store})


# ---------------------------------------------------------------------------- index


def default_index_path(path: str) -> str:
    """The NOAA convention: the index is the file name plus ``.idx``."""
    return f"{path}.idx"


def index_entries(
    registry,
    url: str,
    retry: Callable[[Callable[[], Any]], Any] = _no_retry,
    index_path: Callable[[str], str] = default_index_path,
):
    """The entries of a file's wgrib2 ``.idx``: ``var``, ``level``, ``forecast_time``, offsets.

    Args:
        registry: Registry that resolves ``url``.
        url: The GRIB file.
        retry: Wrapper that calls its argument with retries (default: once).
        index_path: Maps the file's path in its store to the index's, e.g. ``a.grb`` to
            ``a.idx`` where the archive does not append ``.idx``.

    Raises:
        FileNotFoundError: No index beside the file.
        ValueError: The index cannot be parsed.
    """
    import obstore
    from gribberish import parse_grib_index

    store, path = registry.resolve(url)
    text = retry(lambda: obstore.get(store, index_path(path)).bytes().to_bytes()).decode()
    size = retry(lambda: obstore.head(store, path)["size"])
    return parse_grib_index(text, file_size=size)


@dataclass(frozen=True)
class Entry:
    """A message located by walking the file (no index): offset and length only."""

    offset: int
    length: int
    var: str | None = None
    level: str | None = None
    forecast_time: str | None = None
    extra: tuple = ()
    submessage: None = None


def scan_entries(
    registry, url: str, retry: Callable[[Callable[[], Any]], Any] = _no_retry
) -> List[Entry]:
    """Locate the messages of a file that has no index by reading each indicator section.

    Section 0 of a GRIB2 message is 16 bytes and ends with the message's total length, so one
    small read per message finds the next. Slower than an index (one request per message), the
    only way for archives such as DWD's that publish none.

    Raises:
        ValueError: Not GRIB2 at an expected message start, or a truncated final message.
    """
    import obstore

    store, path = registry.resolve(url)
    size = retry(lambda: obstore.head(store, path)["size"])
    out: List[Entry] = []
    offset = 0
    while offset < size:
        head = retry(lambda o=offset: obstore.get_range(store, path, start=o, length=16).to_bytes())
        if head[:4] != b"GRIB" or head[7] != 2:
            raise ValueError(f"{url}: no GRIB2 message at byte {offset}")
        length = struct.unpack(">Q", head[8:16])[0]
        if offset + length > size:
            raise ValueError(f"{url}: message at byte {offset} runs past the end of the file")
        out.append(Entry(offset, length))
        offset += length
    return out


def same_in_file(
    registry, url: str, first, second, retry: Callable[[Callable[[], Any]], Any] = _no_retry
) -> bool:
    """Whether two index entries of one file hold identical bytes."""
    import obstore

    if first.length is None or first.length != second.length:
        return False
    store, path = registry.resolve(url)

    def read(entry):
        return obstore.get_range(store, path, start=entry.offset, length=entry.length).to_bytes()

    a, b = (retry(lambda e=e: read(e)) for e in (first, second))
    return a == b


# ---------------------------------------------------------------------------- gribberish path


@functools.cache
def pass_parser():
    """The gribberish parser class restricted to the ``.idx`` entries a pass keeps.

    ``PassParser(keep, **gribberish_kwargs)``: ``keep(offset)`` says whether the message at a
    byte offset is parsed; ``indexed`` is set to the number of entries the index lists. A pass
    that keeps nothing raises ``ValueError``.
    """
    from gribberish.virtualizarr import GribberishParser

    class PassParser(GribberishParser):
        """Parse only the entries ``keep`` accepts, counting those the index lists."""

        def __init__(self, keep, **kwargs):
            super().__init__(**kwargs)
            self.keep = keep
            self.indexed = 0

        def _parse_via_index(self, store, path, entries):
            self.indexed = len(entries)
            kept = [e for e in entries if self.keep(e.offset)]
            if not kept:
                raise ValueError("a pass selected no message")
            return super()._parse_via_index(store, path, kept)

    return PassParser


@dataclass
class Parsed:
    """One file parsed: its groups, the messages its index lists and the empty nodes."""

    #: ``(group path, level override)`` -> dataset.
    groups: Dict[Tuple[str, tuple | None], xr.Dataset]
    indexed: int
    empty_nodes: int = 0
    #: Index entries that repeat an earlier message of the file byte for byte, not parsed.
    duplicates: int = 0


def parse_by_passes(
    url: str,
    registry,
    classify: Callable[[Any], tuple],
    retry: Callable[[Callable[[], Any]], Any] = _no_retry,
    parser_kwargs: dict | None = None,
    index_path: Callable[[str], str] = default_index_path,
) -> Parsed:
    """One file's groups as virtual datasets, every indexed message in some group.

    Entries are sorted into passes by ``classify(entry) -> (pass key, level override)`` and
    each pass is parsed on its own, so messages gribberish would merge or drop together (same
    window start, a level that is not a dimension) stay apart. An entry that repeats an earlier
    message of its file (same variable, level, time and extras) byte for byte is counted in
    ``duplicates`` and not parsed.

    Args:
        url: The GRIB file.
        registry: Registry that resolves ``url``.
        classify: Maps an index entry to ``(pass key, level override or None)``.
        retry: Wrapper that calls its argument with retries.
        parser_kwargs: Keyword arguments of the gribberish parser (default
            ``use_index=".idx", accumulate_dims=True, north_up=True``).
        index_path: See :func:`index_entries`.

    Raises:
        FileNotFoundError: No ``.idx`` beside the file.
        ValueError: The file or its index cannot be parsed.
    """
    import virtualizarr as vz

    kwargs = parser_kwargs or {"use_index": ".idx", "accumulate_dims": True, "north_up": True}
    entries = index_entries(registry, url, retry, index_path)
    if any(e.submessage is not None for e in entries):
        raise ValueError(f"{url}: submessages are not supported")
    passes: Dict[tuple, set] = {}
    first: Dict[tuple, Any] = {}
    duplicates = 0
    for entry in entries:
        key = (entry.var, entry.level, entry.forecast_time, tuple(entry.extra or ()))
        earlier = first.setdefault(key, entry)
        if earlier is not entry and same_in_file(registry, url, earlier, entry, retry):
            duplicates += 1
            continue
        passes.setdefault(classify(entry), set()).add(entry.offset)
    groups: Dict[Tuple[str, tuple | None], xr.Dataset] = {}
    empty = 0
    for (window, override), offsets in sorted(passes.items(), key=str):
        parser = pass_parser()(offsets.__contains__, **kwargs)
        tree = vz.open_virtual_datatree(url, registry=registry, parser=parser)
        for node in tree.subtree:
            if not node.ds.data_vars:
                empty += 1
                continue
            if (node.path, override) in groups:
                raise ValueError(f"{url}: group {node.path} appears in two passes")
            groups[(node.path, override)] = node.to_dataset(inherit=False)
    return Parsed(groups, len(entries), empty, duplicates)


def gribberish_codecs(var: str, north_up: bool = True) -> List[dict]:
    """The codec pipeline of a gribberish message chunk, by its registered name.

    Written out rather than imported from gribberish's private ``_gribberish_codecs``; a test
    keeps the two equal.
    """
    return [{"name": "gribberish", "configuration": {"var": var, "north_up": north_up}}]


def drop_attrs(attrs: dict, keys: Iterable[str]) -> dict:
    """``attrs`` without ``keys`` (the run-specific ones, so a stacked variable keeps one)."""
    return {k: v for k, v in attrs.items() if k not in keys}


# ---------------------------------------------------------------------------- headers


@dataclass(frozen=True)
class MessageHeader:
    """What sections 0 to 5 of a GRIB2 message say, read without decoding any values."""

    discipline: int
    length: int
    reference_time: np.datetime64
    grid_template: int
    grid_points: int
    #: The whole grid definition section: two messages are on one grid when these are equal.
    grid_section: bytes
    product_template: int
    category: int
    parameter: int
    data_template: int
    data_points: int

    @property
    def grid_shape(self) -> Tuple[int, int]:
        """``(nj, ni)`` of a template whose Ni and Nj sit at bytes 31 to 38 (3.0, 3.40 ...)."""
        ni, nj = struct.unpack(">II", self.grid_section[30:38])
        return nj, ni


def parse_header(buf: bytes) -> MessageHeader:
    """Read sections 0 to 5 of the message that starts ``buf``.

    Raises:
        ValueError: Not GRIB2, or ``buf`` ends inside those sections.
    """
    if buf[:4] != b"GRIB" or len(buf) < 16 or buf[7] != 2:
        raise ValueError("not a GRIB edition 2 message")
    discipline = buf[6]
    length = struct.unpack(">Q", buf[8:16])[0]
    pos = 16
    found: Dict[int, bytes] = {}
    while 5 not in found:
        if pos + 5 > len(buf):
            raise ValueError("message header is longer than the bytes fetched")
        (size,) = struct.unpack(">I", buf[pos : pos + 4])
        number = buf[pos + 4]
        if pos + size > len(buf):
            raise ValueError("message header is longer than the bytes fetched")
        found[number] = buf[pos : pos + size]
        pos += size
        if number > 5:
            raise ValueError("section 5 missing")
    one, three, four, five = (found.get(n) for n in (1, 3, 4, 5))
    if one is None or three is None or four is None:
        raise ValueError("sections 1, 3 and 4 are required")
    year, month, day, hour, minute, second = struct.unpack(">HBBBBB", one[12:19])
    reference = np.datetime64(
        f"{year:04d}-{month:02d}-{day:02d}T{hour:02d}:{minute:02d}:{second:02d}", "s"
    )
    return MessageHeader(
        discipline=discipline,
        length=length,
        reference_time=reference,
        grid_template=struct.unpack(">H", three[12:14])[0],
        grid_points=struct.unpack(">I", three[6:10])[0],
        grid_section=three,
        product_template=struct.unpack(">H", four[7:9])[0],
        category=four[9],
        parameter=four[10],
        data_template=struct.unpack(">H", five[9:11])[0],
        data_points=struct.unpack(">I", five[5:9])[0],
    )


def fetch_headers(
    registry,
    url: str,
    entries: Sequence,
    retry: Callable[[Callable[[], Any]], Any] = _no_retry,
) -> List[MessageHeader]:
    """The headers of the messages ``entries`` locate, from one coalesce-free ranged read.

    Only the first :data:`HEADER_BYTES` of each message are transferred; the data sections are
    never read.

    Raises:
        ValueError: A message whose header does not parse.
    """
    import obstore

    store, path = registry.resolve(url)
    starts = [e.offset for e in entries]
    lengths = [min(int(e.length), HEADER_BYTES) for e in entries]

    async def fetch():
        return await obstore.get_ranges_async(
            store, path, starts=starts, lengths=lengths, coalesce=HEADER_BYTES
        )

    def once():
        return asyncio.run(fetch())

    chunks = retry(once)
    out = []
    for entry, chunk in zip(entries, chunks):
        try:
            out.append(parse_header(bytes(chunk)))
        except ValueError as exc:
            raise ValueError(f"{url}: message at byte {entry.offset}: {exc}") from exc
    return out


# ---------------------------------------------------------------------------- levels


_LEVEL = re.compile(
    r"^(?P<pv>PV=)?(?P<a>-?\d+(?:\.\d+)?(?:e-?\d+)?)(?:-(?P<b>\d+(?:\.\d+)?))?(?P<rest>\s.*)$"
)


def split_level(level: str | None) -> Tuple[str, Tuple[float, ...]]:
    """A wgrib2 level string as ``(kind, values)``: numbers become ``#`` in the kind.

    ``"500 mb"`` is ``("# mb", (500.0,))``; ``"0-0.1 m below ground"`` is
    ``("#-# m below ground", (0.0, 0.1))``; ``"PV=-1e-06 (Km^2/kg/s) surface"`` is
    ``("PV=# (Km^2/kg/s) surface", (-1e-06,))``; ``"tropopause"`` has no values.
    """
    text = (level or "").strip()
    found = _LEVEL.match(text)
    if not found:
        return text, ()
    values = [float(found["a"])]
    if found["b"] is not None:
        values.append(float(found["b"]))
    prefix = "PV=#" if found["pv"] else ("#-#" if len(values) == 2 else "#")
    return f"{prefix}{found['rest']}", tuple(values)


def slug(text: str) -> str:
    """A lower-case identifier of ``text`` (``"# m above ground"`` -> ``"m_above_ground"``)."""
    text = text.replace("#-#", "layer").replace("#", "").replace("^", "")
    return re.sub(r"[^a-z0-9]+", "_", text.lower()).strip("_")


# ---------------------------------------------------------------------------- eccodes codec


@dataclass(frozen=True)
class EccodesGribCodec(ArrayBytesCodec):
    """Decode one whole GRIB2 message with ecCodes into the chunk's array, read-only.

    The chunk is the message's bytes; the result has the chunk's shape (``(nj, ni)`` of a grid
    that ecCodes returns in scan order). Missing points become NaN. ``north_up`` flips the rows
    for a file scanned south to north.
    """

    north_up: bool = False

    def __init__(self, north_up: bool = False) -> None:
        """Set whether the decoded rows are flipped to north first."""
        object.__setattr__(self, "north_up", bool(north_up))

    @classmethod
    def from_dict(cls, data: dict):
        """Build from the metadata JSON."""
        _, configuration = parse_named_configuration(
            data, ECCODES_CODEC, require_configuration=False
        )
        unknown = set(configuration or {}) - {"north_up"}
        if unknown:
            raise ValueError(
                f"{ECCODES_CODEC} codec: unknown configuration {sorted(unknown)}; "
                "the only key is 'north_up'"
            )
        return cls(**(configuration or {}))

    def to_dict(self) -> dict:
        """Metadata JSON."""
        if self.north_up:
            return {"name": ECCODES_CODEC, "configuration": {"north_up": True}}
        return {"name": ECCODES_CODEC}

    def compute_encoded_size(self, input_byte_length: int, chunk_spec: ArraySpec) -> int:
        """Not fixed-size, so unknown."""
        raise NotImplementedError

    async def _decode_single(self, chunk_data: Buffer, chunk_spec: ArraySpec) -> NDBuffer:
        data = await asyncio.to_thread(self._decode, chunk_data.to_bytes(), chunk_spec.shape)
        data = data.astype(chunk_spec.dtype.to_native_dtype(), copy=False)
        return chunk_spec.prototype.nd_buffer.from_ndarray_like(data)

    def _decode(self, message: bytes, shape: Tuple[int, ...]) -> np.ndarray:
        return decode_message(message, shape, self.north_up)

    async def _encode_single(self, chunk_data: NDBuffer, chunk_spec: ArraySpec) -> Buffer | None:
        raise NotImplementedError("the eccodes GRIB codec only decodes")


def decode_message(message: bytes, shape: Tuple[int, ...], north_up: bool = False) -> np.ndarray:
    """Decode one GRIB2 message with ecCodes to float64 of ``shape``, missing as NaN.

    Raises:
        ValueError: The message holds a number of values other than ``prod(shape)``.
    """
    import eccodes

    with ECCODES_LOCK:
        handle = eccodes.codes_new_from_message(message)
        try:
            eccodes.codes_set(handle, "missingValue", float("nan"))
            values = eccodes.codes_get_values(handle)
        finally:
            eccodes.codes_release(handle)
    if values.size != int(np.prod(shape)):
        raise ValueError(f"GRIB message holds {values.size} values, chunk shape is {shape}")
    values = values.reshape(shape)
    return values[::-1] if north_up and len(shape) >= 2 else values


def message_grid(message: bytes) -> Tuple[int, int]:
    """``(nj, ni)`` of a message's grid, from its headers (see :attr:`MessageHeader.grid_shape`)."""
    return parse_header(message[:HEADER_BYTES]).grid_shape


register_codec(ECCODES_CODEC, EccodesGribCodec)


def eccodes_codecs(north_up: bool = False) -> List[dict]:
    """The codec pipeline of an eccodes-decoded message chunk."""
    config = {"north_up": True} if north_up else None
    entry: Dict[str, Any] = {"name": ECCODES_CODEC}
    if config:
        entry["configuration"] = config
    return [entry]


# ---------------------------------------------------------------------------- arrays


@dataclass
class MessageRefs:
    """The messages of one array: a grid of chunk references, in the array's leading dims.

    ``present[i...]`` is True where a message exists; ``offsets``/``lengths`` hold its byte
    range in ``url``. Cells without a message are missing chunks, which read as the fill value.
    """

    present: np.ndarray
    offsets: np.ndarray
    lengths: np.ndarray
    urls: np.ndarray = field(default_factory=lambda: np.empty(0, dtype=object))


def message_array(
    refs: MessageRefs,
    dims: Sequence[str],
    grid: Tuple[int, int],
    attrs: dict | None = None,
    codecs: List[dict] | None = None,
    dtype=np.float32,
):
    """A virtual array of one chunk per message, ``refs.present.shape + grid`` in shape.

    Args:
        refs: The chunk references; ``refs.urls`` is an object array of the same shape as
            ``refs.present`` holding each message's file URL.
        dims: Dimension names, the leading ones then the two spatial ones.
        grid: ``(ny, nx)`` size of one message.
        attrs: Array attributes (JSON-serialisable).
        codecs: Zarr codec pipeline of a chunk; default :func:`eccodes_codecs`.
        dtype: Array dtype (the codec casts to it).

    Returns:
        A VirtualiZarr ``ManifestArray``.
    """
    from virtualizarr.manifests import ChunkManifest, ManifestArray
    from virtualizarr.manifests.utils import create_v3_array_metadata

    lead = refs.present.shape
    paths = np.full(lead + (1, 1), "", dtype=np.dtypes.StringDType())
    offsets = np.zeros(lead + (1, 1), dtype=np.uint64)
    lengths = np.zeros(lead + (1, 1), dtype=np.uint64)
    where = refs.present
    paths[..., 0, 0][where] = refs.urls[where].astype(str)
    offsets[..., 0, 0][where] = refs.offsets[where]
    lengths[..., 0, 0][where] = refs.lengths[where]
    metadata = create_v3_array_metadata(
        shape=lead + tuple(grid),
        data_type=np.dtype(dtype),
        chunk_shape=(1,) * len(lead) + tuple(grid),
        fill_value=float("nan"),
        codecs=codecs or eccodes_codecs(),
        attributes=dict(attrs or {}),
        dimension_names=tuple(dims),
    )
    manifest = ChunkManifest.from_arrays(paths=paths, offsets=offsets, lengths=lengths)
    return ManifestArray(metadata=metadata, chunkmanifest=manifest)
