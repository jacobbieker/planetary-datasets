"""Lossless decoders for the DWD RADOLAN composite formats.

Two formats carry the composites:

- The RADOLAN *binary* format (``raa01-<product>_10000-<YYMMDDHHMM>-dwd---bin``, plain or
  gzipped): an ASCII header ended by ``0x03``, then ``rows x columns`` little-endian 16-bit
  words in row-major order, the first row being the southernmost. It is a single opaque
  stream with no internal index, not HDF5 or GRIB, so it cannot be referenced in place:
  the words are decoded and written unchanged.
- ODIM_H5 (``...-dwd---bin.hdf5``), what the open-data server issues now: one deflated
  ``uint16`` field in a single chunk, whose first row is the northernmost.

Neither is touched beyond decoding: the stored array holds every source word, so the binary
format's flag bits and no-data codes are kept (see :func:`decode_bin_words`).
"""

from __future__ import annotations

import gzip
import io
import re
from dataclasses import dataclass, field

import numpy as np
import pandas as pd

#: Bits 13-16 of a binary word, as documented in the RADOLAN composite format description.
BIN_FLAGS = {
    0x1000: "secondary_data",
    0x2000: "error",
    0x4000: "negative_sign",
    0x8000: "clutter",
}
#: Codes the binary format uses in the 12 value bits for "no value". 2500 is what every
#: composite read so far uses (2005 to 2026); 2490 is the code listed in older format
#: descriptions and is treated the same way.
BIN_NODATA_VALUES = (2490, 2500)
#: Spherical earth of the RADOLAN grids of the binary format.
BIN_PROJ = "+proj=stere +lat_0=90 +lat_ts=60 +lon_0=10 +a=6370040 +b=6370040 +units=m +no_defs"
#: Cell-centre coordinates (x, y in metres) of the first word (south-west) by (rows, columns),
#: from the DWD grid description (lower-left 46.9526 N 3.5889 E for the 900 x 900 grid).
BIN_ORIGINS = {
    (900, 900): (-523462.2, -4658645.0),
    (1100, 900): (-443462.2, -4758645.0),
}
BIN_CELL = 1000.0
GZIP_MAGIC = b"\x1f\x8b"


class UnsupportedGrid(ValueError):
    """A composite whose grid is not one of the documented RADOLAN grids."""


@dataclass
class Frame:
    """One composite, as stored.

    Attributes:
        time: End of the accumulation (or valid time of the rate), naive UTC.
        raw: ``(rows, columns)`` ``uint16`` source words, in file order.
        attrs: Per-composite metadata kept as strings or numbers, one value per time step.
        layout: Everything that fixes the grid; one time axis never mixes layouts.
        x: Cell-centre x coordinate in metres of the projection, ``(columns,)``.
        y: Cell-centre y coordinate in metres, ``(rows,)``, in file row order.
    """

    kind: str
    product: str
    time: pd.Timestamp
    raw: np.ndarray
    attrs: dict
    layout: dict
    x: np.ndarray
    y: np.ndarray
    source_name: str = ""
    extra_times: dict = field(default_factory=dict)


#: The header proper. Some 2005 composites carry a 72-byte transfer preamble in front of it
#: ("20050809075000  72   1620210  RADAR_RWdwd_0750 ..."), so it is searched for, and the
#: preamble stays in the stored ``header`` string.
_PREFIX = re.compile(
    rb"(?P<product>[A-Z]{2})(?P<day>\d\d)(?P<hour>\d\d)(?P<minute>\d\d)"
    rb"(?P<station>\d{5})(?P<month>\d\d)(?P<year>\d\d)BY"
)


def _field(header: str, tag: str, pattern: str = r"\S+") -> str | None:
    found = re.search(rf"{tag}\s*({pattern})", header)
    return found.group(1) if found else None


def parse_bin(data: bytes, source_name: str = "") -> Frame:
    """Decode one RADOLAN binary composite (gzip is detected and removed).

    Args:
        data: The file's bytes.
        source_name: The file's name, kept as ``source_file``.

    Raises:
        UnsupportedGrid: The header's grid is not a documented one.
        ValueError: The header or length is not consistent.
    """
    if data[:2] == GZIP_MAGIC:
        data = gzip.decompress(data)
    end = data.find(b"\x03")
    prefix = _PREFIX.search(data[: max(end, 0)]) if end > 0 else None
    if end < 0 or prefix is None:
        raise ValueError(f"{source_name}: not a RADOLAN binary composite")
    header = data[:end].decode("latin-1")
    grid = re.search(r"GP\s*(\d+)x\s*(\d+)", header)
    if grid is None:
        raise ValueError(f"{source_name}: no GP field in the header")
    rows, cols = int(grid.group(1)), int(grid.group(2))
    body = data[end + 1 :]
    if len(body) != 2 * rows * cols:
        raise ValueError(f"{source_name}: {len(body)} data bytes, expected {2 * rows * cols}")
    if (rows, cols) not in BIN_ORIGINS:
        raise UnsupportedGrid(f"{source_name}: grid {rows}x{cols}")
    time = pd.Timestamp(
        year=2000 + int(prefix["year"]),
        month=int(prefix["month"]),
        day=int(prefix["day"]),
        hour=int(prefix["hour"]),
        minute=int(prefix["minute"]),
    )
    x0, y0 = BIN_ORIGINS[(rows, cols)]
    precision = _field(header, "PR", r"[A-Z]-?\d+") or ""
    product = prefix["product"].decode()
    return Frame(
        kind="bin",
        product=product,
        time=time,
        raw=np.frombuffer(body, dtype="<u2").reshape(rows, cols).astype("uint16", copy=False),
        attrs={"header": header},
        layout={
            "kind": "bin",
            "rows": rows,
            "cols": cols,
            "projdef": BIN_PROJ,
            "x0": x0,
            "y0": y0,
            "cell": BIN_CELL,
            "precision": precision,
            "interval_minutes": int(_field(header, "INT", r"\d+") or 0),
        },
        x=x0 + BIN_CELL * np.arange(cols),
        y=y0 + BIN_CELL * np.arange(rows),
        source_name=source_name,
    )


def parse_hdf5(data: bytes, source_name: str = "") -> Frame:
    """Decode one ODIM_H5 RADOLAN composite.

    Raises:
        ValueError: The file is not a single-field RADOLAN composite.
    """
    import h5py
    from pyproj import Transformer

    with h5py.File(io.BytesIO(data), "r") as f:
        try:
            raw = f["dataset1/data1/data"][()]
            what = dict(f["what"].attrs)
            where = dict(f["where"].attrs)
            how = dict(f["how"].attrs)
            field_what = dict(f["dataset1/data1/what"].attrs)
            set_what = dict(f["dataset1/what"].attrs)
        except KeyError as exc:
            raise ValueError(f"{source_name}: not a RADOLAN ODIM_H5 composite ({exc})") from exc

    def text(value) -> str:
        return value.decode() if isinstance(value, bytes) else str(value)

    if raw.dtype != np.uint16 or raw.ndim != 2:
        raise ValueError(f"{source_name}: field is {raw.dtype} {raw.shape}, expected uint16 2-D")
    rows, cols = raw.shape
    projdef = text(where["projdef"])
    scale = (float(where["xscale"]), float(where["yscale"]))
    ul = Transformer.from_crs("EPSG:4326", projdef, always_xy=True).transform(
        float(where["UL_lon"]), float(where["UL_lat"])
    )
    x = np.round(ul[0] + scale[0] * (np.arange(cols) + 0.5), 3)
    y = np.round(ul[1] - scale[1] * (np.arange(rows) + 0.5), 3)
    stamp = lambda d, t: pd.Timestamp(f"{text(d)} {text(t)}")  # noqa: E731
    return Frame(
        kind="hdf5",
        product=text(set_what["prodname"]),
        time=stamp(what["date"], what["time"]),
        raw=raw,
        attrs={
            "interval_start": stamp(set_what["startdate"], set_what["starttime"]),
            "nodes": text(how.get("nodes", "")),
            "sw_version": text(how.get("sw_version", "")),
        },
        layout={
            "kind": "hdf5",
            "rows": rows,
            "cols": cols,
            "projdef": projdef,
            "ul_lat": float(where["UL_lat"]),
            "ul_lon": float(where["UL_lon"]),
            "cell": scale[0],
            "format": text(what["version"]),
            "quantity": text(field_what["quantity"]),
            "gain": float(field_what["gain"]),
            "offset": float(field_what["offset"]),
            "nodata": float(field_what["nodata"]),
            "undetect": float(field_what["undetect"]),
        },
        x=x,
        y=y,
        source_name=source_name,
    )


def parse(data: bytes, source_name: str = "") -> Frame:
    """Decode a RADOLAN composite of either format, found from its leading bytes."""
    if data[:2] == GZIP_MAGIC or not data.startswith(b"\x89HDF"):
        return parse_bin(data, source_name)
    return parse_hdf5(data, source_name)


def latlon(frame: Frame) -> tuple[np.ndarray, np.ndarray]:
    """``(latitude, longitude)`` of the cell centres, ``(rows, columns)`` float64."""
    from pyproj import Transformer

    xx, yy = np.meshgrid(frame.x, frame.y)
    lon, lat = Transformer.from_crs(frame.layout["projdef"], "EPSG:4326", always_xy=True).transform(
        xx, yy
    )
    return lat, lon


def decode_bin_words(raw: np.ndarray, precision: str = "E-01") -> dict[str, np.ndarray]:
    """Split binary words into ``value`` (source units), ``flags`` and ``precip`` (mm, NaN no-data).

    ``precip`` is negative where the ``negative_sign`` flag (0x4000) is set.

    Args:
        raw: Source words as stored.
        precision: Header ``PR`` field, ``E-01`` meaning 0.1 mm per unit.
    """
    value = raw & 0x0FFF
    nodata = np.isin(value, BIN_NODATA_VALUES)
    precip = value.astype("float32") * np.float32(10.0 ** int(precision[1:] or 0))
    precip[(raw & 0x4000) != 0] *= -1
    precip[nodata] = np.nan
    return {"value": value, "flags": (raw >> 12).astype("uint8"), "precip": precip}
