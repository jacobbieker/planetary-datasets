"""Header scanning and table-driven decoding of NCEP BUFR dumps (NNJA).

NCEP's GDAS ``bufr_d`` dumps and ``prepbufr`` files are sequences of BUFR messages written by
BUFRLIB. A dump starts with a few "DX" messages (data category 11) that carry the dump's own
Table B and Table D as text, because the messages use local descriptors that no WMO table
defines. This module:

* scans messages' section 0-3 headers from a byte stream, without decoding anything
  (:func:`scan_messages`);
* turns the DX messages into pybufrkit table files (:func:`dx_tables`);
* decodes data messages against those tables (:func:`decode_messages`).

Decoder: pybufrkit (MIT licence), pure Python. ecCodes (Apache-2.0) was tried first and cannot
read these files: it has no way to use embedded DX tables, so every local descriptor fails with
"unable to get descriptor". It does decode the DX messages themselves, but nothing else.
"""

from __future__ import annotations

import datetime
import hashlib
import json
import logging
import pathlib
import tempfile
from dataclasses import dataclass
from typing import Iterable, Iterator, Sequence

import numpy as np
import pandas as pd

#: Data category of the DX (table definition) messages.
DX_CATEGORY = 11
#: Most bytes between two messages (pad bytes, or the record markers of old blocked dumps).
MAX_GAP = 16
#: First four bytes of a message and last four.
START, END = b"BUFR", b"7777"
#: Bytes read from the start of a message to cover section 0, 1 and the start of 2.
HEAD_BYTES = 40
#: Shortest possible message: the 4-byte marker, 3-byte length, edition and the end marker.
MIN_LENGTH = 12

#: BUFRLIB's per-subset byte count descriptor (0-63-000).
BYTE_COUNT = 63000
#: Descriptors that only carry a replication count; they are not observations.
REPLICATION_FACTORS = frozenset({31000, 31001, 31002, 31011, 31012})


class ScanError(ValueError):
    """The byte stream stopped looking like a sequence of BUFR messages."""


class CorruptError(ScanError):
    """The bytes are not a valid message: bad marker, edition, length or end marker."""


class NotBufrError(CorruptError):
    """There is no BUFR marker where a message should start."""


@dataclass(frozen=True)
class MessageHeader:
    """Section 0-3 facts of one BUFR message.

    Attributes:
        offset: Byte offset of the ``BUFR`` start in the object.
        length: Total message length from section 0.
        edition: BUFR edition (3 or 4 in these dumps).
        master_table: Master table number.
        centre: Originating centre.
        subcentre: Originating sub-centre.
        category: Data category (11 for DX table messages).
        subcategory: International data subcategory (255 where not used).
        local_subcategory: Local data subcategory (edition 4, else the edition-3 subcategory).
        master_version: Master table version.
        local_version: Local table version.
        time: Section 1 reference time, NaT when the message has none (DX messages).
        subsets: Number of subsets from section 3.
        compressed: Whether the subsets are compressed.
        observed: Observed-data flag of section 3.
        has_section2: Whether the optional section 2 is present.
    """

    offset: int
    length: int
    edition: int
    master_table: int
    centre: int
    subcentre: int
    category: int
    subcategory: int
    local_subcategory: int
    master_version: int
    local_version: int
    time: pd.Timestamp
    subsets: int
    compressed: bool
    observed: bool
    has_section2: bool

    @property
    def is_dx(self) -> bool:
        """Whether this is a table-definition message."""
        return self.category == DX_CATEGORY

    @property
    def end(self) -> int:
        """Offset one past the message."""
        return self.offset + self.length

    @property
    def type_key(self) -> tuple[int, int, int]:
        """The message type: category, subcategory, local subcategory."""
        return (self.category, self.subcategory, self.local_subcategory)


def _int(raw: bytes) -> int:
    return int.from_bytes(raw, "big")


def _time(fields: Sequence[int], full_year: bool) -> pd.Timestamp:
    """Section 1 reference time; NaT for the all-zero time DX messages carry."""
    year, month, day, hour, minute = fields[:5]
    if not full_year:
        year = year + (1900 if year >= 70 else 2000)
    try:
        return pd.Timestamp(year, month, day, hour, minute)
    except ValueError:
        return pd.NaT


def parse_header(head: bytes, offset: int) -> MessageHeader:
    """Read the header of the message whose first bytes are ``head``.

    Args:
        head: At least :data:`HEAD_BYTES` bytes from the message start (fewer for a message
            that is shorter than that).
        offset: Byte offset of the message in its object.

    Returns:
        The parsed header.

    Raises:
        ScanError: If ``head`` is not a message start or its edition is not 3 or 4.
    """
    if head[:4] != START:
        raise NotBufrError(f"no BUFR marker at offset {offset}")
    length, edition = _int(head[4:7]), head[7]
    sec1 = 8
    if edition == 4:  # no later edition exists: a higher byte is corruption, not edition 4
        flags = head[sec1 + 9]
        fields = [_int(head[sec1 + 15 : sec1 + 17])] + list(head[sec1 + 17 : sec1 + 21])
        values = dict(
            centre=_int(head[sec1 + 4 : sec1 + 6]),
            subcentre=_int(head[sec1 + 6 : sec1 + 8]),
            category=head[sec1 + 10],
            subcategory=head[sec1 + 11],
            local_subcategory=head[sec1 + 12],
            master_version=head[sec1 + 13],
            local_version=head[sec1 + 14],
        )
    elif edition in (2, 3):
        flags = head[sec1 + 7]
        fields = list(head[sec1 + 12 : sec1 + 17])
        values = dict(
            centre=head[sec1 + 5],
            subcentre=head[sec1 + 4],
            category=head[sec1 + 8],
            subcategory=255,
            local_subcategory=head[sec1 + 9],
            master_version=head[sec1 + 10],
            local_version=head[sec1 + 11],
        )
    else:
        raise CorruptError(f"unsupported BUFR edition {edition} at offset {offset}")
    return MessageHeader(
        offset=offset,
        length=length,
        edition=edition,
        master_table=head[sec1 + 3],
        time=_time(fields, full_year=edition >= 4),
        subsets=0,
        compressed=False,
        observed=False,
        has_section2=bool(flags & 0x80),
        **values,
    )


def section3_start(head: bytes) -> int:
    """Offset of section 3 from the message start, or -1 if ``head`` is too short."""
    section1_length = _int(head[8:11])
    pos = 8 + section1_length
    if head[7] >= 4:
        has_section2 = bool(head[8 + 9] & 0x80)
    else:
        has_section2 = bool(head[8 + 7] & 0x80)
    if has_section2:
        if len(head) < pos + 3:
            return -1
        pos += _int(head[pos : pos + 3])
    return pos


class _Stream:
    """Sequential reader over an iterator of byte chunks, with cheap skipping."""

    #: Consumed bytes kept in the buffer before it is compacted.
    COMPACT_AT = 1 << 20

    def __init__(self, chunks: Iterable[bytes]) -> None:
        self._chunks = iter(chunks)
        self._buffer = bytearray()
        self._start = 0
        self.position = 0

    def _fill(self, count: int) -> None:
        if self._start > self.COMPACT_AT:
            del self._buffer[: self._start]
            self._start = 0
        while len(self._buffer) - self._start < count:
            try:
                self._buffer += next(self._chunks)
            except StopIteration:
                break

    def peek(self, count: int) -> bytes:
        """Return up to the next ``count`` bytes without consuming them."""
        self._fill(count)
        return bytes(self._buffer[self._start : self._start + count])

    def read(self, count: int) -> bytes:
        """Read up to ``count`` bytes (fewer at the end of the stream)."""
        out = self.peek(count)
        self._start += len(out)
        self.position += len(out)
        return out

    def skip(self, count: int) -> int:
        """Drop ``count`` bytes without keeping them; returns how many there were."""
        dropped = min(count, len(self._buffer) - self._start)
        self._start += dropped
        while dropped < count:
            try:
                chunk = next(self._chunks)
            except StopIteration:
                break
            take = min(count - dropped, len(chunk))
            dropped += take
            if take < len(chunk):
                self._buffer = bytearray(chunk[take:])
                self._start = 0
        self.position += dropped
        return dropped


def _read_header(stream: "_Stream", head: bytes, offset: int) -> tuple[MessageHeader, bytes]:
    """Parse a message header, peeking further when section 2 pushes section 3 out of ``head``.

    Raises:
        ScanError: If the header is not BUFR or is cut short.
        IndexError: If ``head`` is too short to index (the caller turns it into ScanError).
        ValueError: If ``head`` is too short for the time fields (likewise).
    """
    header = parse_header(head, offset)
    sec3 = section3_start(head)
    if sec3 < 0 or len(head) < sec3 + 7:
        head = stream.peek(max(HEAD_BYTES, 8 + _int(head[8:11]) + 512))
        sec3 = section3_start(head)
    if sec3 < 0 or len(head) < sec3 + 7:
        raise ScanError(f"truncated header at offset {offset}")
    header = MessageHeader(
        **{
            **header.__dict__,
            "subsets": _int(head[sec3 + 4 : sec3 + 6]),
            "observed": bool(head[sec3 + 6] & 0x80),
            "compressed": bool(head[sec3 + 6] & 0x40),
        }
    )
    return header, head


def scan_messages(
    chunks: Iterable[bytes], keep_dx: bool = True
) -> Iterator[tuple[MessageHeader, bytes | None]]:
    """Walk the messages of a byte stream, reading only their headers.

    The bytes between headers are read from the stream (an object is one GET) but not kept.
    DX messages are returned whole, because their content defines the tables.

    Args:
        chunks: The object's bytes, in order, in chunks of any size.
        keep_dx: Whether to return the bytes of DX messages (otherwise None).

    Yields:
        ``(header, dx_bytes)`` per message; ``dx_bytes`` is None for data messages.

    Raises:
        ScanError: On a message that is cut short, has a bad end marker, or is not BUFR.
    """
    stream = _Stream(chunks)
    while True:
        offset = stream.position
        marker = stream.peek(4)
        if not marker:
            return
        if marker != START:
            window = stream.peek(MAX_GAP + len(START))
            at = window.find(START)
            if at < 0 and len(window) <= MAX_GAP:
                return
            if at < 0:
                raise NotBufrError(f"no BUFR marker at offset {offset}")
            stream.skip(at)
            continue
        head = stream.peek(HEAD_BYTES)
        try:
            header, head = _read_header(stream, head, offset)
        except ScanError:
            raise  # a corrupt header (an unknown edition) is not a truncated one
        except (IndexError, ValueError):
            raise ScanError(f"truncated header at offset {offset}") from None
        if header.length < MIN_LENGTH:
            raise CorruptError(f"message at offset {offset} has impossible length {header.length}")
        if header.is_dx and keep_dx:
            raw = stream.read(header.length)
            if len(raw) != header.length:
                raise ScanError(f"message at offset {offset} is cut short")
            tail = raw
        else:
            body = header.length - len(END)
            if stream.skip(body) != body:
                raise ScanError(f"message at offset {offset} is cut short")
            end = stream.read(len(END))
            if len(end) != len(END):
                raise ScanError(f"message at offset {offset} is cut short")
            tail = None
            if end != END:
                raise CorruptError(f"message at offset {offset} lacks the 7777 end marker")
        if tail is not None and tail[-4:] != END:
            raise CorruptError(f"message at offset {offset} lacks the 7777 end marker")
        yield header, tail


def split_messages(blob: bytes, base: int = 0) -> list[tuple[MessageHeader, bytes]]:
    """Split a blob of consecutive messages (a byte range of a dump) into messages.

    Args:
        blob: Bytes that start at a message boundary and end at one.
        base: Offset of ``blob[0]`` in the object.

    Returns:
        ``(header, message_bytes)`` per message.
    """
    out = []
    for header, _ in scan_messages([blob], keep_dx=False):
        start = header.offset
        out.append(
            (
                MessageHeader(**{**header.__dict__, "offset": base + start}),
                blob[start : start + header.length],
            )
        )
    return out


# ---------------------------------------------------------------------------------------
# DX tables
# ---------------------------------------------------------------------------------------


@dataclass
class DxTables:
    """Table A, B and D of one DX set, in pybufrkit's JSON layout.

    Attributes:
        sha1: Hash of the DX message bytes the tables were read from.
        table_a: Table A entries: code to description.
        table_b: Table B entries keyed by six-digit descriptor id.
        table_d: Table D entries keyed by six-digit descriptor id.
    """

    sha1: str
    table_a: dict[str, str]
    table_b: dict[str, list]
    table_d: dict[str, list]


def dx_sha1(dx_messages: Iterable[bytes]) -> str:
    """Hash of a DX set: the bytes of its messages, in order."""
    digest = hashlib.sha1()
    for message in dx_messages:
        digest.update(message)
    return digest.hexdigest()


def _quiet() -> None:
    """Silence pybufrkit's per-message log lines (they would print once per message)."""
    import pybufrkit.decoder
    import pybufrkit.tables

    # pybufrkit names its loggers after the module file paths.
    for module in (pybufrkit.decoder, pybufrkit.tables):
        logging.getLogger(module.__file__).setLevel(logging.ERROR)


def _text(value) -> str:
    return value.decode("ascii", "replace").strip() if isinstance(value, bytes) else str(value)


def _number(sign, digits) -> int:
    value = int(_text(digits) or 0)
    return -value if _text(sign) == "-" else value


def dx_tables(dx_messages: Sequence[bytes]) -> DxTables:
    """Read the Table A, B and D entries out of a set of DX messages.

    Args:
        dx_messages: The DX messages of one set, in file order.

    Returns:
        The tables. Later entries replace earlier ones with the same descriptor.
    """
    from pybufrkit.decoder import Decoder

    _quiet()
    decoder = Decoder()
    tables = DxTables(dx_sha1(dx_messages), {}, {}, {})
    for raw in dx_messages:
        template = decoder.process(raw).template_data.value
        for ids, values in zip(
            template.decoded_descriptors_all_subsets, template.decoded_values_all_subsets
        ):
            _read_dx_subset([f"{d.id:06d}" for d in ids], list(values), tables)
    _inline_open_replications(tables)
    return tables


def _is_open_replication(members: Sequence[str]) -> bool:
    """Whether a Table D entry ends inside a replication, leaving what it repeats outside.

    NCEP defines ``DRP16BIT`` and its relatives as ``[1-01-000, 0-31-002]``: the replication
    operator and its factor, with the repeated descriptor named where the entry is used. A
    decoder that expands each entry on its own has nothing to repeat.
    """
    at = 0
    while at < len(members):
        member = members[at]
        if member[0] == "1" and int(member[3:]) == 0:
            scope = int(member[1:3])
            if len(members) - at - 2 < scope:
                return True
            at += 2 + scope
        else:
            at += 1
    return False


def _inline_open_replications(tables: DxTables) -> None:
    """Replace uses of open-replication entries by their members, and drop the entries."""
    opened = {k for k, (_, members) in tables.table_d.items() if _is_open_replication(members)}
    if not opened:
        return

    def expand(members: Sequence[str]) -> list[str]:
        out: list[str] = []
        for member in members:
            out.extend(expand(tables.table_d[member][1]) if member in opened else [member])
        return out

    for key, (title, members) in list(tables.table_d.items()):
        if key not in opened:
            tables.table_d[key] = [title, expand(members)]
    for key in opened:
        del tables.table_d[key]


def _read_dx_subset(ids: list[str], values: list, tables: DxTables) -> None:
    """Walk one DX subset: Table A lines, then Table B entries, then Table D entries."""
    at = 0
    n = len(ids)
    while at < n:
        if ids[at] == "000001":
            tables.table_a[_text(values[at])] = _text(values[at + 1]) + _text(values[at + 2])
            at += 3
        elif ids[at] == "000010":
            f, x, y = (_text(v) for v in values[at : at + 3])
            if f == "0":
                entry = values[at + 3 : at + 11]
                key = f"{int(f)}{int(x):02d}{int(y):03d}"
                tables.table_b[key] = [
                    (_text(entry[0]).split() or [key])[0],
                    _text(entry[2]),
                    _number(entry[3], entry[4]),
                    _number(entry[5], entry[6]),
                    int(_text(entry[7])),
                    "",
                    0,
                    0,
                ]
                at += 11
            else:
                key = f"{int(f)}{int(x):02d}{int(y):03d}"
                title = _text(values[at + 3]) if ids[at + 3] == "205064" else ""
                at += 4 if ids[at + 3] == "205064" else 3
                count = int(values[at]) if at < n and ids[at] == "031001" else 0
                members = [_text(v) for v in values[at + 1 : at + 1 + count]]
                tables.table_d[key] = [title, members]
                at += 1 + count
        else:
            at += 1


def write_pybufrkit_tables(tables: DxTables, root: pathlib.Path, master_version: int) -> None:
    """Write ``tables`` where pybufrkit looks for the master tables of ``master_version``.

    Args:
        tables: The DX tables.
        root: Tables root directory to write under.
        master_version: Master table version of the messages that will be decoded.
    """
    folder = root / "0" / "0_0" / str(master_version)
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "TableB.json").write_text(json.dumps(tables.table_b))
    (folder / "TableD.json").write_text(json.dumps(tables.table_d))
    (folder / "code_and_flag.json").write_text("{}")


def _ncep_decoder_class():
    """Return pybufrkit's decoder, extended to honour BUFRLIB's per-subset byte count.

    BUFRLIB starts each subset of an uncompressed message with ``BYTCNT`` (0-63-000, the
    subset's length in bytes) and pads it to a byte boundary with ``BITPAD`` (0-63-255). A
    generic decoder does not know the pad width, so it loses its place after the first subset.
    Here the next subset starts ``BYTCNT`` bytes after the start of this one.
    """
    from pybufrkit.decoder import Decoder

    class NcepDecoder(Decoder):
        def process_template_data(self, bufr_message, bit_reader):
            from pybufrkit.coder import CoderState
            from pybufrkit.templatedata import TemplateData

            template, table_group = bufr_message.build_template(
                self.tables_root_dir, self.tables_local_dir, normalize=True
            )
            compressed = bufr_message.is_compressed.value
            state = CoderState(compressed, bufr_message.n_subsets.value)
            if compressed:
                self.process_template(state, bit_reader, template)
            else:
                for index in range(bufr_message.n_subsets.value):
                    state.switch_subset_context(index)
                    start = bit_reader.get_pos()
                    self.process_template(state, bit_reader, template)
                    first = state.decoded_descriptors_all_subsets[index][0]
                    if first.id == BYTE_COUNT:
                        _advance_to(
                            bit_reader,
                            start + 8 * int(state.decoded_values_all_subsets[index][0]),
                        )
            return TemplateData(
                template,
                compressed,
                state.decoded_descriptors_all_subsets,
                state.decoded_values_all_subsets,
                state.bitmap_links_all_subsets,
            )

    return NcepDecoder


def _advance_to(bit_reader, target: int) -> None:
    """Move ``bit_reader`` forward to bit ``target`` through its public read calls.

    pybufrkit's readers keep their position in different private attributes (bitstring 4's
    ``bit_stream``, bitstring 5's ``reader``, the pure-Python ``pos``) and offer no seek, so
    the padding to the next subset is read and dropped instead.

    Raises:
        CorruptError: If ``target`` lies behind the reader, as a byte count that is too small.
    """
    gap = target - bit_reader.get_pos()
    if gap < 0:
        raise CorruptError(f"subset byte count ends {-gap} bits before the subset does")
    if gap >= 8:
        bit_reader.read_bytes(gap // 8)
    if gap % 8:
        bit_reader.read_bin(gap % 8)


class BufrDecoder:
    """Decode data messages against one DX set's tables.

    Args:
        tables: The tables from :func:`dx_tables`.
        scratch: Directory to write the tables files into (a temporary one by default).
    """

    def __init__(self, tables: DxTables, scratch: pathlib.Path | None = None) -> None:
        """Set up a decoder for ``tables``."""
        self.tables = tables
        self._own = None
        if scratch is None:
            self._own = tempfile.TemporaryDirectory(prefix="nnja-bufr-tables-")
            scratch = pathlib.Path(self._own.name)
        self.root = scratch / tables.sha1
        self._versions: set[int] = set()
        self._decoder = None

    def _decoder_for(self, version: int):
        _quiet()
        if version not in self._versions:
            write_pybufrkit_tables(self.tables, self.root, version)
            self._versions.add(version)
        if self._decoder is None:
            self._decoder = _ncep_decoder_class()(tables_root_dir=str(self.root))
        return self._decoder

    def decode(self, message: bytes, header: MessageHeader) -> list[dict]:
        """Decode one message into one dict per subset.

        Args:
            message: The message bytes.
            header: Its header.

        Returns:
            Per subset, a dict from element mnemonic to value. An element that occurs more
            than once in a subset (a replication, such as the channels of a sounder) holds a
            list, one entry per occurrence. Missing values are None, text is a ``str``.
        """
        decoder = self._decoder_for(header.master_version)
        template = decoder.process(message).template_data.value
        out = []
        for ids, values in zip(
            template.decoded_descriptors_all_subsets, template.decoded_values_all_subsets
        ):
            record: dict = {}
            for descriptor, value in zip(ids, values):
                if descriptor.id in REPLICATION_FACTORS or not hasattr(descriptor, "name"):
                    continue
                name = descriptor.name
                if isinstance(value, bytes):
                    value = value.decode("ascii", "replace").rstrip()
                if name in record:
                    held = record[name]
                    if isinstance(held, _Many):
                        held.append(value)
                    else:
                        record[name] = _Many([held, value])
                else:
                    record[name] = value
            out.append({k: (list(v) if isinstance(v, _Many) else v) for k, v in record.items()})
        return out


class _Many(list):
    """Marker for an element that repeated within one subset."""


def decode_messages(
    decoder: BufrDecoder, messages: Iterable[tuple[MessageHeader, bytes]]
) -> pd.DataFrame:
    """Decode data messages into a table with one row per subset.

    Args:
        decoder: Decoder for the DX set that governs the messages.
        messages: ``(header, bytes)`` pairs, as from :func:`split_messages`.

    Returns:
        A frame with ``offset`` (of the message), ``subset`` (index in the message) and one
        column per element mnemonic.
    """
    rows = []
    for header, raw in messages:
        for number, record in enumerate(decoder.decode(raw, header)):
            rows.append({"offset": header.offset, "subset": number, **record})
    return pd.DataFrame(rows)


def observation_time(frame: pd.DataFrame) -> pd.Series:
    """Observation time from ``YEAR``/``MNTH``/``DAY``/``HOUR``/``MINU`` columns, else NaT."""
    day = "DAYS" if "DAYS" in frame else "DAY"
    names = {"YEAR": "year", "MNTH": "month", day: "day", "HOUR": "hour"}
    if not all(name in frame for name in names):
        return pd.Series(pd.NaT, index=frame.index, dtype="datetime64[ns]")
    parts = {new: pd.to_numeric(frame[old], errors="coerce") for old, new in names.items()}
    if "MINU" in frame:
        parts["minute"] = pd.to_numeric(frame["MINU"], errors="coerce").fillna(0)
    return pd.to_datetime(pd.DataFrame(parts), errors="coerce")


def to_dataset(frame: pd.DataFrame):
    """Convert a decoded table to an xarray Dataset on a ``subset`` dimension.

    Scalar columns become 1-D variables. Columns holding equal-length lists (one entry per
    replication, such as channels) become 2-D with a ``<name>_n`` dimension.

    Args:
        frame: Output of :func:`decode_messages`.

    Returns:
        The dataset; columns with ragged or mixed content stay as object arrays.
    """
    import xarray as xr

    data = {}
    for name in frame.columns:
        column = frame[name]
        lists = column.map(lambda v: isinstance(v, list))
        if lists.any():
            lengths = column[lists].map(len)
            if lists.all() and lengths.nunique() == 1:
                arr = np.array(column.tolist(), dtype=float if _numeric(column) else object)
                data[name] = (("subset", f"{name}_n"), arr)
                continue
            data[name] = ("subset", column.to_numpy(dtype=object))
        else:
            data[name] = ("subset", column.to_numpy())
    return xr.Dataset(data)


def _numeric(column: pd.Series) -> bool:
    flat = [x for row in column for x in row if x is not None]
    return all(isinstance(x, (int, float, np.number)) for x in flat)


def cycle_from_key(key: str) -> datetime.datetime | None:
    """Cycle time from a ``gdas.YYYYMMDD.tHHz.`` file name; None if the name has none."""
    import re

    match = re.search(r"\.(\d{8})\.t(\d{2})z\.", key.rsplit("/", 1)[-1])
    if not match:
        return None
    return datetime.datetime.strptime(match.group(1) + match.group(2), "%Y%m%d%H")
