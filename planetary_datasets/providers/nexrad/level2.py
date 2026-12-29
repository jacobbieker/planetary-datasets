r"""NEXRAD Archive II (Level II) volumes: the LDM record layout, sweep index and sweep codec.

A Level II object from about 2016 on (``_V06``, ``_V08``) is a 24-byte volume header then
LDM records: a 4-byte big-endian signed length and that many bytes of one bzip2 stream. The
first record holds the metadata messages (15, 13, 18, 3, 5, 2); every later one holds
Message 31 radials, 120 to a record, and a record never mixes elevation cuts. A cut (a
sweep) is therefore one contiguous byte range of whole records, so a Zarr chunk can be one
sweep of one moment: a virtual reference to that range, decoded by the
``nexrad-msg31-sweep`` codec.

The codec name and configuration follow the proposal in openradar/xradar#450
(``{"moment": "REF", "sort_rays": true, "mask_reserved": true}``), so a store written here
reads with xradar's codec once it is released, and the other way round. Decoding a chunk:

1. split the span into LDM records and decompress each (bzip2);
2. walk the messages and take every Message 31 radial (other messages are skipped);
3. take the named moment's data block of each radial, 8- or 16-bit big-endian codes;
4. with ``sort_rays`` order the radials by azimuth angle (stable), else keep file order;
5. with ``mask_reserved`` set the reserved codes (0 below threshold and 1 range folded, and
   for CFP also the clutter filter flags 2-7) to 0, the fill value, so decoding by
   ``scale_factor``/``add_offset`` gives only physical values, as xradar's reader does;
6. pad radials with fewer gates than the chunk with 0.

The chunk shape must match the radial count and the widest gate count of the sweep, which
:func:`index_volume` records; a span that does not is refused rather than cut.

Formats: NOAA ROC Interface Control Document for the RDA/RPG, 2620002 (Message 31 and the
generic data moment block) and 2620010 (Archive II/user).
"""

from __future__ import annotations

import bz2
import struct
from dataclasses import dataclass, field
from typing import Any

import numpy as np

CODEC = "nexrad-msg31-sweep"
VOLUME_HEADER = 24
CTM = 12
MESSAGE_HEADER = 16
#: Fixed segment length of every message other than 31.
SEGMENT = 2432
#: Moment names in Message 31 and their FM301 names.
MOMENTS = {
    "REF": "DBZH",
    "VEL": "VRADH",
    "SW ": "WRADH",
    "ZDR": "ZDR",
    "PHI": "PHIDP",
    "RHO": "RHOHV",
    "CFP": "CCORH",
}
UNITS = {
    "DBZH": "dBZ",
    "VRADH": "m s-1",
    "WRADH": "m s-1",
    "ZDR": "dB",
    "PHIDP": "degrees",
    "RHOHV": "1",
    "CCORH": "1",
}
LONG_NAMES = {
    "DBZH": "equivalent reflectivity factor",
    "VRADH": "radial velocity of scatterers away from instrument",
    "WRADH": "doppler spectrum width",
    "ZDR": "log differential reflectivity",
    "PHIDP": "differential phase",
    "RHOHV": "copolar correlation coefficient",
    "CCORH": "clutter filter power removed (CFP) code",
}


#: Codes below this are reserved, not data: 0 below threshold and 1 range folded for every
#: moment, and for CFP also 2-7, the clutter filter flags (ICD 2620002, Table XVII-I).
RESERVED_BELOW = {"CFP": 8}


class SpanError(ValueError):
    """A byte span is not whole LDM records, or not one sweep the chunk can hold."""


def split_records(span: bytes, start: int = 0) -> list[tuple[int, int]]:
    """``(offset, length)`` of each LDM record in ``span`` from ``start``, prefix included.

    Raises:
        SpanError: The span does not end on a record boundary.
    """
    out = []
    offset = start
    while offset < len(span):
        if offset + 4 > len(span):
            raise SpanError("span ends inside a record length")
        (length,) = struct.unpack(">i", span[offset : offset + 4])
        size = abs(length)
        if size == 0 or offset + 4 + size > len(span):
            raise SpanError(f"record at {offset} of {size} bytes runs past the span")
        out.append((offset, 4 + size))
        offset += 4 + size
    return out


def messages(record: bytes):
    """Yield ``(type, body)`` for each message of a decompressed record.

    ``body`` is a memoryview of the message after its 16-byte header.
    """
    view = memoryview(record)
    pos = 0
    while pos + CTM + MESSAGE_HEADER <= len(view):
        (halfwords,) = struct.unpack(">H", view[pos + CTM : pos + CTM + 2])
        kind = view[pos + CTM + 3]
        if kind == 31:
            length = CTM + 2 * halfwords
            if halfwords == 0:
                break
            yield kind, view[pos + CTM + MESSAGE_HEADER : pos + length]
            pos += length
        else:
            if kind:
                yield kind, view[pos + CTM + MESSAGE_HEADER : pos + SEGMENT]
            pos += SEGMENT


@dataclass
class Radial:
    """The fields of one Message 31 radial the index and the codec need."""

    collection_ms: int
    julian_day: int
    azimuth: float
    status: int
    elevation_number: int
    elevation: float
    azimuth_resolution: int
    blocks: dict[str, int]
    body: Any
    block_ends: dict[str, int] = field(default_factory=dict)

    @property
    def epoch_ms(self) -> int:
        """Collection time, milliseconds since 1970-01-01."""
        return (self.julian_day - 1) * 86_400_000 + self.collection_ms


def radial(body) -> Radial:
    """Parse the data header block of a Message 31 ``body``.

    Raises:
        SpanError: The body is shorter than its header or its block pointer table.
    """
    if len(body) < 32:
        raise SpanError(f"Message 31 body of {len(body)} bytes is shorter than its header")
    collection_ms, julian_day = struct.unpack(">IH", body[4:10])
    (azimuth,) = struct.unpack(">f", body[12:16])
    (elevation,) = struct.unpack(">f", body[24:28])
    (count,) = struct.unpack(">H", body[30:32])
    if len(body) < 32 + 4 * count:
        raise SpanError(f"Message 31 body of {len(body)} bytes cuts its {count} block pointers")
    pointers = struct.unpack(f">{count}I", body[32 : 32 + 4 * count])
    blocks = {}
    for pointer in pointers:
        if pointer and pointer + 4 <= len(body):
            blocks[bytes(body[pointer : pointer + 4]).decode("ascii", "replace")] = pointer
    starts = sorted(set(blocks.values()))
    following = dict(zip(starts, [*starts[1:], len(body)], strict=True))
    block_ends = {name: following[pointer] for name, pointer in blocks.items()}
    return Radial(
        collection_ms=collection_ms,
        julian_day=julian_day,
        azimuth=azimuth,
        status=body[21],
        elevation_number=body[22],
        elevation=elevation,
        azimuth_resolution=body[20],
        blocks=blocks,
        body=body,
        block_ends=block_ends,
    )


@dataclass(frozen=True)
class MomentLayout:
    """The gate geometry and coding of one moment in one sweep."""

    gates: int
    first_gate_m: int
    gate_spacing_m: int
    word_bits: int
    scale: float
    offset: float


def moment_layout(rad: Radial, name: str) -> MomentLayout | None:
    """The layout of moment ``name`` (``"REF"``, ``"SW "``) in a radial, if it has one."""
    pointer = rad.blocks.get("D" + name)
    if pointer is None:
        return None
    body = rad.body
    if pointer + 28 > rad.block_ends.get("D" + name, len(body)):
        raise SpanError(f"moment block {name.strip()} at {pointer} runs past its block")
    gates, first, spacing = struct.unpack(">HhH", body[pointer + 8 : pointer + 14])
    word = body[pointer + 19]
    scale, offset = struct.unpack(">ff", body[pointer + 20 : pointer + 28])
    return MomentLayout(gates, first, spacing, word, float(scale), float(offset))


def moment_codes(rad: Radial, name: str) -> np.ndarray:
    """The raw codes of moment ``name`` in a radial (uint8 or uint16).

    Raises:
        SpanError: The block is shorter than its gate count says, or has an odd word size.
    """
    start, width, word = check_codes(rad, name)
    dtype = ">u1" if word == 8 else ">u2"
    return np.frombuffer(bytes(rad.body[start : start + width]), dtype=dtype)


def check_codes(rad: Radial, name: str) -> tuple[int, int, int]:
    """``(start, bytes, word bits)`` of moment ``name``'s codes in a radial, checked.

    Raises:
        SpanError: The block is shorter than its gate count says, or has an odd word size.
    """
    pointer = rad.blocks["D" + name]
    body = rad.body
    end = rad.block_ends.get("D" + name, len(body))
    if pointer + 28 > end:
        raise SpanError(f"moment block {name.strip()} at {pointer} runs past its block")
    (gates,) = struct.unpack(">H", body[pointer + 8 : pointer + 10])
    word = body[pointer + 19]
    if word not in (8, 16):
        raise SpanError(f"moment {name.strip()} has a {word}-bit word")
    start = pointer + 28
    width = gates * (1 if word == 8 else 2)
    if start + width > end:
        raise SpanError(
            f"moment {name.strip()} lists {gates} gates, the block holds {end - start} bytes"
        )
    return start, width, word


def span_radials(span: bytes) -> list[Radial]:
    """Every Message 31 radial in a span of whole LDM records, in file order."""
    out = []
    for offset, length in split_records(span):
        record = bz2.decompress(span[offset + 4 : offset + length])
        out.extend(radial(body) for kind, body in messages(record) if kind == 31)
    return out


def decode_sweep(
    span: bytes,
    moment: str,
    shape: tuple[int, int],
    dtype,
    sort_rays: bool = True,
    mask_reserved: bool = True,
) -> np.ndarray:
    """One moment of one sweep from its span, as a ``shape`` (rays, gates) array of codes.

    Raises:
        SpanError: The span's radial count is not ``shape[0]``, a radial lacks the moment, or
            has more gates than ``shape[1]``.
    """
    name = moment if len(moment) == 3 else f"{moment:<3}"
    radials = span_radials(span)
    if len(radials) != shape[0]:
        raise SpanError(f"span holds {len(radials)} radials, the chunk {shape[0]}")
    order = (
        np.argsort(np.array([r.azimuth for r in radials]), kind="stable")
        if sort_rays
        else np.arange(len(radials))
    )
    out = np.zeros(shape, dtype=dtype)
    for row, index in enumerate(order):
        rad = radials[index]
        if "D" + name not in rad.blocks:
            raise SpanError(f"radial {index} has no {name.strip()} moment")
        codes = moment_codes(rad, name)
        if len(codes) > shape[1]:
            raise SpanError(f"radial {index} has {len(codes)} gates, the chunk {shape[1]}")
        out[row, : len(codes)] = codes
    if mask_reserved:
        out[out < RESERVED_BELOW.get(name, 2)] = 0
    return out


def _codec_class():
    from dataclasses import replace

    from zarr.abc.codec import ArrayBytesCodec
    from zarr.core.buffer import NDBuffer

    @dataclass(frozen=True)
    class NexradMsg31Sweep(ArrayBytesCodec):
        """Decode-only Zarr v3 codec: one moment of one NEXRAD sweep from its LDM records."""

        moment: str = "REF"
        sort_rays: bool = True
        mask_reserved: bool = True
        is_fixed_size = False

        @classmethod
        def from_dict(cls, data: dict) -> "NexradMsg31Sweep":
            config = dict(data.get("configuration", {}))
            return cls(
                moment=str(config.get("moment", "REF")),
                sort_rays=bool(config.get("sort_rays", True)),
                mask_reserved=bool(config.get("mask_reserved", True)),
            )

        def to_dict(self) -> dict:
            return {
                "name": CODEC,
                "configuration": {
                    "moment": self.moment,
                    "sort_rays": self.sort_rays,
                    "mask_reserved": self.mask_reserved,
                },
            }

        def evolve_from_array_spec(self, array_spec) -> "NexradMsg31Sweep":
            return replace(self)

        async def _decode_single(self, chunk_bytes, chunk_spec) -> NDBuffer:
            shape = tuple(chunk_spec.shape)
            rays, gates = shape[-2], shape[-1]
            dtype = chunk_spec.dtype.to_native_dtype()
            codes = decode_sweep(
                chunk_bytes.to_bytes(),
                self.moment,
                (rays, gates),
                dtype,
                sort_rays=self.sort_rays,
                mask_reserved=self.mask_reserved,
            ).reshape(shape)
            return chunk_spec.prototype.nd_buffer.from_numpy_array(codes)

        async def _encode_single(self, chunk_array, chunk_spec):
            raise NotImplementedError(f"{CODEC} is decode-only: chunks are LDM record spans")

        def compute_encoded_size(self, input_byte_length: int, chunk_spec) -> int:
            raise NotImplementedError

    return NexradMsg31Sweep


_CODEC_CLASS = None


def register_codec():
    """Register the ``nexrad-msg31-sweep`` codec with zarr (once); returns the class.

    When another package (xradar, once it ships the codec) has registered the name already,
    its implementation is kept.
    """
    global _CODEC_CLASS
    from zarr.registry import get_codec_class
    from zarr.registry import register_codec as register

    if _CODEC_CLASS is None:
        try:
            _CODEC_CLASS = get_codec_class(CODEC)
        except (KeyError, ValueError):  # zarr raises UnknownCodecError, a ValueError
            _CODEC_CLASS = _codec_class()
            register(CODEC, _CODEC_CLASS)
    return _CODEC_CLASS


# ---------------------------------------------------------------------------------------
# The index of a volume: where each sweep's records are and what it holds.


#: Message 5 waveform types (ICD 2620002, Table XI).
WAVEFORMS = {1: "cs", 2: "cdw", 3: "cdx", 4: "batch", 5: "spp"}
MSG5_HEADER = 22
MSG5_CUT = 46


@dataclass(frozen=True)
class CutDefinition:
    """One elevation cut of the volume coverage pattern, from Message 5."""

    angle: float
    waveform: int
    channel_config: int
    super_resolution: int


def parse_msg5(body) -> tuple[int, list[CutDefinition]]:
    """The VCP number and the cut definitions of a Message 5 ``body``.

    Cuts past the end of the body are left out.

    Raises:
        SpanError: The body is shorter than the Message 5 header.
    """
    if len(body) < MSG5_HEADER:
        raise SpanError(f"Message 5 body of {len(body)} bytes is shorter than its header")
    _, _, vcp, count = struct.unpack(">HHHH", body[:8])
    cuts = []
    for i in range(count):
        start = MSG5_HEADER + MSG5_CUT * i
        if start + MSG5_CUT > len(body):
            break
        cut = body[start : start + MSG5_CUT]
        (code,) = struct.unpack(">H", cut[:2])
        cuts.append(CutDefinition(code * 360.0 / 65536.0, cut[3], cut[2], cut[4]))
    return vcp, cuts


@dataclass
class SweepIndex:
    """One elevation cut of a volume, as found by :func:`index_volume`."""

    elevation_number: int
    offset: int
    length: int
    azimuth: np.ndarray
    elevation: np.ndarray
    time_ms: np.ndarray
    moments: dict[str, MomentLayout]
    azimuth_resolution: int
    nyquist_ms: float
    unambiguous_range_m: float
    cut: CutDefinition | None = None

    @property
    def rays(self) -> int:
        """Radials in the sweep."""
        return len(self.azimuth)


@dataclass
class VolumeIndex:
    """The sweeps of one Archive II object, or why it cannot be referenced."""

    vcp: int | None
    site: str | None
    latitude: float | None
    longitude: float | None
    height_m: float | None
    sweeps: list[SweepIndex] = field(default_factory=list)
    problem: str | None = None
    cuts: list[CutDefinition] = field(default_factory=list)
    msg5_vcp: int | None = None
    unknown_blocks: list[str] = field(default_factory=list)


#: Message 31 data block names the index reads; any other is recorded on the volume.
KNOWN_BLOCKS = frozenset({"RVOL", "RELV", "RRAD", *("D" + name for name in MOMENTS)})


def _vol_block(rad: Radial) -> tuple[int, float, float, float] | None:
    pointer = rad.blocks.get("RVOL")
    if pointer is None or pointer + 42 > len(rad.body):
        return None
    body = rad.body
    lat, lon = struct.unpack(">ff", body[pointer + 8 : pointer + 16])
    (height,) = struct.unpack(">h", body[pointer + 16 : pointer + 18])
    (vcp,) = struct.unpack(">H", body[pointer + 40 : pointer + 42])
    return vcp, float(lat), float(lon), float(height)


def _rad_block(rad: Radial) -> tuple[float, float]:
    pointer = rad.blocks.get("RRAD")
    if pointer is None or pointer + 18 > len(rad.body):
        return float("nan"), float("nan")
    body = rad.body
    (unambiguous,) = struct.unpack(">h", body[pointer + 6 : pointer + 8])
    (nyquist,) = struct.unpack(">h", body[pointer + 16 : pointer + 18])
    return nyquist / 100.0, unambiguous * 100.0


def index_volume(raw: bytes) -> VolumeIndex:
    """The sweeps of one uncompressed-container Archive II object (bzip2 LDM records).

    Problems that stop a volume being referenced are reported in ``problem`` rather than
    raised: a whole-file gzip or bzip2 object, a record that mixes elevation cuts, a cut
    split over records that are not adjacent, or a moment whose layout changes within a cut.
    """
    if raw[:2] == b"\x1f\x8b":
        return VolumeIndex(None, None, None, None, None, problem="whole-file gzip")
    if raw[:3] == b"BZh":
        return VolumeIndex(None, None, None, None, None, problem="whole-file bzip2")
    if not raw[:4] == b"AR2V":
        return VolumeIndex(None, None, None, None, None, problem="not an Archive II object")
    site = raw[20:24].decode("ascii", "replace").strip() or None
    try:
        records = split_records(raw, VOLUME_HEADER)
    except SpanError as exc:
        return VolumeIndex(None, site, None, None, None, problem=str(exc))
    out = VolumeIndex(None, site, None, None, None)
    cuts: dict[int, dict[str, Any]] = {}
    unknown: set[str] = set()
    order: list[int] = []
    previous = None
    for offset, length in records:
        try:
            record = bz2.decompress(raw[offset + 4 : offset + length])
        except (OSError, ValueError) as exc:
            out.problem = f"record at {offset}: {exc}"
            return out
        radials = []
        try:
            for kind, body in messages(record):
                if kind == 31:
                    radials.append(radial(body))
                elif kind == 5 and not out.cuts:
                    try:
                        out.msg5_vcp, out.cuts = parse_msg5(body)
                    except SpanError:
                        pass  # no cut definitions: sweeps are filed by measured angle
        except (SpanError, struct.error) as exc:
            out.problem = f"record at {offset}: {exc}"
            return out
        for rad in radials:
            unknown.update(name for name in rad.blocks if name not in KNOWN_BLOCKS)
        if not radials:
            continue
        numbers = {r.elevation_number for r in radials}
        if len(numbers) != 1:
            out.problem = f"record at {offset} mixes cuts {sorted(numbers)}"
            return out
        (number,) = numbers
        if number in cuts:
            if previous != number:
                out.problem = f"cut {number} is split over records that are not adjacent"
                return out
            cut = cuts[number]
            cut["length"] = offset + length - cut["offset"]
            cut["radials"].extend(radials)
        else:
            cuts[number] = {"offset": offset, "length": length, "radials": list(radials)}
            order.append(number)
        previous = number
    for number in order:
        cut = cuts[number]
        radials = cut["radials"]
        if out.vcp is None:
            found = next((v for v in map(_vol_block, radials) if v is not None), None)
            if found:
                out.vcp, out.latitude, out.longitude, out.height_m = found
        layouts: dict[str, MomentLayout] = {}
        for name in MOMENTS:
            try:
                found = [moment_layout(r, name) for r in radials]
                for rad in radials:
                    if "D" + name in rad.blocks:
                        check_codes(rad, name)
            except SpanError as exc:
                out.problem = f"cut {number}: {exc}"
                return out
            seen = set(found)
            seen.discard(None)
            if not seen:
                continue
            if len(seen) > 1 or None in found:
                out.problem = f"cut {number}: moment {name.strip()} changes within the cut"
                return out
            layouts[name] = seen.pop()
        nyquist, unambiguous = _rad_block(radials[0])
        out.sweeps.append(
            SweepIndex(
                elevation_number=number,
                offset=cut["offset"],
                length=cut["length"],
                azimuth=np.array([r.azimuth for r in radials], dtype="float32"),
                elevation=np.array([r.elevation for r in radials], dtype="float32"),
                time_ms=np.array([r.epoch_ms for r in radials], dtype="int64"),
                moments=layouts,
                azimuth_resolution=radials[0].azimuth_resolution,
                nyquist_ms=nyquist,
                unambiguous_range_m=unambiguous,
                cut=out.cuts[number - 1] if 0 < number <= len(out.cuts) else None,
            )
        )
    out.unknown_blocks = sorted(unknown)
    if not out.sweeps:
        out.problem = "no Message 31 radials"
    return out
