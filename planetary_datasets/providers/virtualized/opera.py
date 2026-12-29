r"""A virtual Icechunk store of the EUMETNET OPERA pan-European radar composites.

Nothing is copied. Each chunk of the store is a byte-range reference to one internal tile of
a Cloud-Optimized GeoTIFF in EUMETSAT's public monthly archive buckets::

    https://s3.r1.cloud.eumetsat.int/openradar-archive-YYYYMM/
        YYYY/MM/DD/OPERA/COMP/OPERA@YYYYMMDDTHHMM@0@<QUANTITY>.tiff

Only the permanent ``openradar-archive-YYYYMM`` buckets are referenced. The rolling
``openradar-24h`` cache and the ECMWF backup delete their files, so references into them
would break.

Why the GeoTIFFs and not the HDF5 files beside them. The bucket lists an ODIM HDF5 file and
a COG for every frame, but anonymous reads of the composite HDF5 files return 403 Forbidden
for everything before 2026-11-10 12:00 UTC; the COGs are readable for the whole archive.
Their values are identical to the HDF5 ones (checked on 2026-12-28 12:00: every echo and
quality value is equal, as float32), they hold far fewer chunks (72 tiles a 1 km frame and
20 a 2 km frame, against 30 and 512 in the HDF5 files), and one format covers the whole
archive, so a group has one layout from its first frame to its last.

Groups (store ``bkr/precipradar/opera_virtual.icechunk``), one per product, because the
products differ in grid, cadence and band layout:

=================  ==========  ======  ========  ===============  =========================
group              quantity    grid    cadence   bands            archive coverage
=================  ==========  ======  ========  ===============  =========================
``dbzh``           DBZH        1 km    5 min     value, quality   2024-07-01 onwards
``rate``           RATE        2 km    15 min    value, quality   2024-07-05 onwards
``acrr``           ACRR        2 km    15 min    value, quality   2024-07-05 onwards
``legacy_dbzh``    DBZH_QIND   2 km    15 min    value            2012-09 to 2024-07-05
``legacy_rate``    QIND_RATE   2 km    15 min    value            2012-09 to 2024-07-05
``legacy_acrr``    ACRR_QIND   2 km    15 min    value            2012-09 to 2024-07-05
=================  ==========  ======  ========  ===============  =========================

The ``legacy_*`` products are the ODYSSEY-era composites; the CIRRUS (reflectivity) and
NIMBUS (rain rate and accumulation) composites replaced them in the first week of July 2024,
and both ran side by side for a few days. Despite the ``QIND`` in their names, the legacy
GeoTIFFs carry the value band only.

Each group holds, along ``time``:

* ``<QUANTITY>`` (``DBZH``, ``RATE``, ``ACRR``) float32, ``(time, y, x, band)`` for the
  two-band products and ``(time, y, x)`` for the legacy ones; chunks are the 512 x 512 tiles.
  The COG tiles interleave the two bands pixel by pixel, which a Zarr chunk cannot split, so
  value and quality are one array: ``band`` is ``["value", "quality"]``.
  :func:`open_product` returns them as two variables.
* ``start_time`` and ``end_time``, the window the frame covers (from the file's ODIM
  ``startdate``/``starttime`` and ``enddate``/``endtime``).
* ``nodes``, the radars that contributed to the frame, as a comma-separated string. It
  changes from frame to frame, so it is a variable, not an attribute.
* ``geotiff_x0`` and ``geotiff_y0``, the upper-left corner the file's GeoTIFF tags give.
* ``x``, ``y`` (pixel centres, metres, ``y`` descending) and ``spatial_ref`` (the LAEA CRS
  as ``crs_wkt`` and ``GeoTransform``), named by ``grid_mapping``.

Time. ``time`` is the stamp in the file name, the ODIM nominal time (``what/time``). For
ACRR it is the **end** of the one-hour accumulation window (ACRR at 12:00 covers 11:00 to
12:00), as in the existing OPERA stores, whose time is the frame's file time too; ``start_time``
gives the window start. ACRR is published every 15 minutes, as a rolling hour. Missing frames
are simply absent from ``time``, so the axis is not regular: select by value, not position.

Grid. The ODIM corners put the upper-left corner of the upper-left pixel at projected (0, 0)
in ``+proj=laea +lat_0=55 +lon_0=10 +x_0=1950000 +y_0=-2100000 +ellps=WGS84``. The GeoTIFFs
written before November 2026 place it half a pixel up and left (their converter treated the
corner as a pixel centre); the files since place it at (0, 0). The pixels are the same, so
the store uses the ODIM grid throughout and keeps each file's own corner in ``geotiff_x0`` and
``geotiff_y0``. A file whose corner is neither is refused.

Special values, as the files store them (bytes are never changed):

* ``NaN`` is ODIM *undetect*: the radars saw no echo (no precipitation, not missing data);
* ``-9999000.0`` is ODIM *nodata*: outside radar coverage, or no data.

The arrays declare no ``_FillValue`` other than NaN on purpose: masking ``-9999000.0`` to NaN
on read would make "no echo" and "no data" the same. :func:`decode` turns them into what
most users want (nodata to NaN, undetect to 0 for RATE and ACRR).

Ledger and resume. A group's ``time`` axis is its ledger of written frames. The store root's
``listed_through`` attribute is the last day whose listing was referenced in full; a run
resumes by listing that day again and appending only frames newer than each group's newest.
A frame that turns up older than its group's newest (published late) cannot be appended and
is counted in the group's ``late_frames`` attribute. A file that cannot be referenced as the
group declares (another grid, codec or band layout) is refused with the reason and recorded
in the group's ``refused`` attribute; the run carries on.

Writing (one writer per store)::

    python -m planetary_datasets.providers.virtualized.opera --start 2024-07-01
    python -m planetary_datasets.providers.virtualized.opera --products dbzh acrr rate \
        --start 2026-12-01 --follow

Reading::

    from planetary_datasets.providers.virtualized import opera
    repo = opera.open_reader()                    # Source Cooperative, anonymous
    ds = opera.open_product(repo, "dbzh")         # DBZH, DBZH_quality, nodes, ...
    rain = opera.decode(opera.open_product(repo, "rate")["RATE"])   # mm/h, NaN off-coverage

Without the helpers, ``xr.open_zarr(repo.readonly_session("main").store, group="dbzh",
consolidated=False)`` gives the raw arrays; the repository must authorise the HTTP virtual
chunk container ``https://s3.r1.cloud.eumetsat.int/`` (``icechunk.Credentials.HttpAccess()``)
or every read fails.

License CC BY 4.0, EUMETNET OPERA.
"""

from __future__ import annotations

import argparse
import asyncio
import dataclasses
import datetime
import math
import re
import sys
import time
import xml.etree.ElementTree as ET
from functools import lru_cache
from typing import TYPE_CHECKING, Any, Iterable, Sequence

import numpy as np
from loguru import logger

from planetary_datasets.config import DEFAULT_BUCKET, DEFAULT_REGION, get_config
from planetary_datasets.providers.virtualized.virtual_repo import open_virtual_repo

if TYPE_CHECKING:
    import icechunk
    import xarray as xr

STORE_PREFIX = "bkr/precipradar/opera_virtual.icechunk"
ENDPOINT = "https://s3.r1.cloud.eumetsat.int"
#: The virtual chunk container: path-style URLs cover every monthly bucket.
SOURCE_URL = f"{ENDPOINT}/"
BUCKET_FORMAT = "openradar-archive-{:%Y%m}"
#: The first day with composites in the archive buckets (fragments of late 2012).
ARCHIVE_START = datetime.date(2012, 9, 1)

TILE = 512
NODATA = -9999000.0
PROJ4 = "+proj=laea +lat_0=55 +lon_0=10 +x_0=1950000 +y_0=-2100000 +ellps=WGS84 +units=m"
#: Tolerance on a GeoTIFF's corner against the ODIM grid, metres (2025 ACRR is 2.5 m out).
CORNER_TOLERANCE = 5.0
#: Most refusals recorded in a group's ``refused`` attribute, and late frames kept by name.
LEDGER_CAP = 1000
EPOCH_UNITS = "seconds since 1970-01-01T00:00:00"

LICENSE = "CC-BY-4.0"
GLOBAL_ATTRS = {
    "title": "EUMETNET OPERA pan-European radar composites, virtual references",
    "institution": "EUMETNET",
    "license": LICENSE,
    "source": f"{SOURCE_URL}openradar-archive-YYYYMM/ (Cloud-Optimized GeoTIFFs)",
    "comment": (
        "Virtual store: chunks are byte ranges of the GeoTIFF tiles in EUMETSAT's monthly "
        "openradar archive buckets. NaN = undetect (no echo); -9999000 = nodata."
    ),
}

_KEY = re.compile(
    r"^(?P<day>\d{4}/\d{2}/\d{2})/OPERA/COMP/OPERA@(?P<stamp>\d{8}T\d{4})@0@"
    r"(?P<quantity>[A-Z_]+)\.tiff$"
)


@dataclasses.dataclass(frozen=True)
class Product:
    """One composite product and the group it is referenced into.

    Attributes:
        group: Group name in the store.
        quantity: The file name's quantity, e.g. ``DBZH_QIND``.
        variable: Name of the data array, e.g. ``DBZH``.
        shape: ``(ny, nx)`` pixels.
        scale: Pixel size, metres.
        bands: Samples per pixel (2: value and quality; 1: value).
        cadence: Minutes between frames.
        long_name: Description.
        units: Units of the value band.
    """

    group: str
    quantity: str
    variable: str
    shape: tuple[int, int]
    scale: float
    bands: int
    cadence: int
    long_name: str
    units: str

    @property
    def frames_per_day(self) -> int:
        """Frames a complete day holds."""
        return 24 * 60 // self.cadence

    @property
    def tiles(self) -> tuple[int, int]:
        """The tile grid, ``(rows, columns)``."""
        return (math.ceil(self.shape[0] / TILE), math.ceil(self.shape[1] / TILE))

    @property
    def dims(self) -> tuple[str, ...]:
        """Dimension names of the data array."""
        return ("time", "y", "x", "band") if self.bands > 1 else ("time", "y", "x")


PRODUCTS: dict[str, Product] = {
    p.group: p
    for p in (
        Product("dbzh", "DBZH", "DBZH", (4400, 3800), 1000.0, 2, 5,
                "OPERA CIRRUS maximum reflectivity composite", "dBZ"),
        Product("rate", "RATE", "RATE", (2200, 1900), 2000.0, 2, 15,
                "OPERA NIMBUS instantaneous rain rate composite", "mm h-1"),
        Product("acrr", "ACRR", "ACRR", (2200, 1900), 2000.0, 2, 15,
                "OPERA NIMBUS 1-hour accumulation composite (window ending at time)", "mm"),
        Product("legacy_dbzh", "DBZH_QIND", "DBZH", (2200, 1900), 2000.0, 1, 15,
                "OPERA ODYSSEY maximum reflectivity composite", "dBZ"),
        Product("legacy_rate", "QIND_RATE", "RATE", (2200, 1900), 2000.0, 1, 15,
                "OPERA ODYSSEY rain rate composite", "mm h-1"),
        Product("legacy_acrr", "ACRR_QIND", "ACRR", (2200, 1900), 2000.0, 1, 15,
                "OPERA ODYSSEY 1-hour accumulation composite (window ending at time)", "mm"),
    )
}  # fmt: skip
BY_QUANTITY = {p.quantity: p for p in PRODUCTS.values()}


class UnsupportedTiff(ValueError):
    """A GeoTIFF that cannot be referenced as its group declares (layout, codec or grid)."""


@dataclasses.dataclass(frozen=True)
class Source:
    """Where the monthly buckets are, and the URL prefix references are written with.

    Attributes:
        url: Prefix every ``<bucket>/<key>`` is appended to, ending in ``/``. EUMETSAT's
            endpoint, or a ``file://`` directory of bucket directories in tests.
        local_root: Directory holding one subdirectory per bucket, for a local source.
    """

    url: str = SOURCE_URL
    local_root: str | None = None

    @classmethod
    def eumetsat(cls) -> "Source":
        """EUMETSAT's anonymous S3-compatible endpoint."""
        return cls()

    @classmethod
    def local(cls, root: str) -> "Source":
        """A directory laid out like the endpoint: ``<root>/<bucket>/<key>``."""
        import pathlib

        path = pathlib.Path(root).resolve()
        return cls(url=f"file://{path}/", local_root=str(path))

    def store(self, bucket: str) -> Any:
        """An obstore store rooted at ``bucket``, or None for a local bucket not there."""
        return _store(self.url, self.local_root, bucket)

    def location(self, bucket: str, key: str) -> str:
        """The URL a reference to ``key`` in ``bucket`` is written with."""
        return f"{self.url}{bucket}/{key}"


@lru_cache(maxsize=64)
def _store(url: str, local_root: str | None, bucket: str) -> Any:
    if local_root is not None:
        import pathlib

        from obstore.store import LocalStore

        path = pathlib.Path(local_root) / bucket
        return LocalStore(str(path)) if path.is_dir() else None
    from obstore.store import S3Store

    return S3Store(
        bucket,
        endpoint=ENDPOINT,
        skip_signature=True,
        virtual_hosted_style_request=False,
        region="us-east-1",
    )


@dataclasses.dataclass(frozen=True)
class Frame:
    """One listed composite file."""

    product: Product
    time: np.datetime64
    bucket: str
    key: str


@dataclasses.dataclass(frozen=True)
class Layout:
    """What a frame's GeoTIFF header says: its tiles, and the metadata stored per frame."""

    offsets: np.ndarray
    counts: np.ndarray
    start_time: np.datetime64
    end_time: np.datetime64
    nodes: str
    x0: float
    y0: float


def bucket_of(day: datetime.date) -> str:
    """The monthly bucket holding ``day``."""
    return BUCKET_FORMAT.format(day)


def list_day(source: Source, day: datetime.date) -> list[Frame]:
    """The composite GeoTIFFs of ``day``, in time order. Empty when nothing is there."""
    import obstore

    bucket = bucket_of(day)
    store = source.store(bucket)
    if store is None:
        return []
    frames = []
    try:
        for batch in obstore.list(store, prefix=f"{day:%Y/%m/%d}/OPERA/COMP/", chunk_size=1000):
            for meta in batch:
                match = _KEY.match(meta["path"])
                if not match or match["quantity"] not in BY_QUANTITY:
                    continue
                stamp = datetime.datetime.strptime(match["stamp"], "%Y%m%dT%H%M")
                frames.append(
                    Frame(
                        BY_QUANTITY[match["quantity"]],
                        np.datetime64(stamp, "s"),
                        bucket,
                        meta["path"],
                    )
                )
    except FileNotFoundError:
        return []
    except Exception as exc:  # noqa: BLE001 - a month without a bucket lists as an error
        if "404" in str(exc) or "NoSuchBucket" in str(exc):
            return []
        raise
    return sorted(frames, key=lambda f: (f.product.group, f.time))


def _odim_time(date: str | None, clock: str | None) -> np.datetime64 | None:
    if not date or not clock:
        return None
    return np.datetime64(
        datetime.datetime.strptime(date + clock[:6].ljust(6, "0"), "%Y%m%d%H%M%S"), "s"
    )


def _gdal_items(xml: str | None) -> tuple[dict[str, str], dict[int, dict[str, str]]]:
    """Dataset-level and per-sample items of a ``GDAL_METADATA`` tag."""
    dataset: dict[str, str] = {}
    samples: dict[int, dict[str, str]] = {}
    if not xml:
        return dataset, samples
    for item in ET.fromstring(xml.strip().rstrip("\x00")).iter("Item"):
        name, text = item.get("name", ""), item.text or ""
        if item.get("sample") is None:
            dataset[name] = text
        else:
            samples.setdefault(int(item.get("sample", 0)), {})[name] = text
    return dataset, samples


def normalise_nodes(nodes: str) -> str:
    """Radar ids as ``a,b,c``, from either era's spelling (``NOD:a,NOD:b`` or ``'a', 'b'``)."""
    ids = (n.strip().strip("'\"").removeprefix("NOD:") for n in nodes.split(","))
    return ",".join(i for i in ids if i)


async def read_layout(source: Source, frame: Frame) -> Layout:
    """Read a frame's first IFD and check it is the layout its group declares.

    Raises:
        UnsupportedTiff: The file differs from the group in grid, codec or band layout.
    """
    from async_tiff import TIFF
    from async_tiff.enums import Endianness

    product = frame.product
    tiff = await TIFF.open(frame.key, store=source.store(frame.bucket))
    ifd = tiff.ifds[0]
    problems = []
    if tiff.endianness != Endianness.LittleEndian:
        problems.append(f"byte order {tiff.endianness}")
    if int(ifd.compression) not in (8, 32946):  # DEFLATE, either code
        problems.append(f"compression {ifd.compression}")
    if ifd.predictor not in (None, 1):
        problems.append(f"predictor {ifd.predictor}")
    if ifd.samples_per_pixel != product.bands:
        problems.append(f"{ifd.samples_per_pixel} band(s), expected {product.bands}")
    elif product.bands > 1 and int(ifd.planar_configuration) != 1:
        problems.append("band-separate (not pixel-interleaved) samples")
    if [int(b) for b in ifd.bits_per_sample] != [32] * ifd.samples_per_pixel:
        problems.append(f"bits per sample {ifd.bits_per_sample}")
    if any(int(f) != 3 for f in ifd.sample_format):
        problems.append(f"sample format {ifd.sample_format}")
    if (ifd.tile_width, ifd.tile_height) != (TILE, TILE):
        problems.append(f"tile {ifd.tile_width}x{ifd.tile_height}")
    if (ifd.image_height, ifd.image_width) != product.shape:
        problems.append(f"size {ifd.image_height}x{ifd.image_width}, expected {product.shape}")
    scale, tie = ifd.model_pixel_scale, ifd.model_tiepoint
    if not scale or not tie or (abs(scale[0]), abs(scale[1])) != (product.scale, product.scale):
        problems.append(f"pixel scale {scale}")
    if problems:
        raise UnsupportedTiff(f"{frame.key}: {'; '.join(problems)}")
    assert scale is not None and tie is not None

    x0 = float(tie[3]) - tie[0] * scale[0]
    y0 = float(tie[4]) + tie[1] * scale[1]
    half = product.scale / 2
    if not any(
        abs(x0 - cx) <= CORNER_TOLERANCE and abs(y0 - cy) <= CORNER_TOLERANCE
        for cx, cy in ((0.0, 0.0), (-half, half))
    ):
        raise UnsupportedTiff(f"{frame.key}: corner ({x0}, {y0}) is not on the OPERA grid")
    tiles = product.tiles
    offsets = np.asarray(ifd.tile_offsets, dtype=np.uint64)
    counts = np.asarray(ifd.tile_byte_counts, dtype=np.uint64)
    if offsets.size != tiles[0] * tiles[1]:
        raise UnsupportedTiff(f"{frame.key}: {offsets.size} tiles, expected {tiles}")
    if not counts.all():
        raise UnsupportedTiff(f"{frame.key}: sparse tiles (zero byte counts)")

    meta, samples = _gdal_items(ifd.gdal_metadata)
    for band, items in samples.items():
        fill = items.get("_FillValue")
        if fill is not None and float(fill) != NODATA:
            raise UnsupportedTiff(f"{frame.key}: band {band} _FillValue {fill}")
        undetect = items.get("undetect")
        if undetect is not None and undetect.lower() != "nan":
            raise UnsupportedTiff(f"{frame.key}: band {band} undetect {undetect}")
    start = _odim_time(meta.get("startdate"), meta.get("starttime"))
    end = _odim_time(meta.get("enddate"), meta.get("endtime"))
    return Layout(
        offsets=offsets.reshape(tiles),
        counts=counts.reshape(tiles),
        start_time=start if start is not None else frame.time,
        end_time=end if end is not None else frame.time,
        nodes=normalise_nodes(meta.get("nodes", "")),
        x0=x0,
        y0=y0,
    )


async def read_layouts(
    source: Source, frames: Sequence[Frame], concurrency: int = 32
) -> list[Layout | Exception]:
    """Read the headers of ``frames``, a few at a time, retrying network errors.

    A header that cannot be read or is refused comes back as its exception, so one bad file
    does not stop the day.
    """
    gate = asyncio.Semaphore(concurrency)

    async def one(frame: Frame) -> Layout | Exception:
        async with gate:
            last: Exception | None = None
            for attempt in range(5):
                try:
                    return await read_layout(source, frame)
                except UnsupportedTiff as exc:
                    return exc
                except Exception as exc:  # noqa: BLE001 - network errors are retried
                    last = exc
                    await asyncio.sleep(2**attempt)
            assert last is not None
            return last

    return list(await asyncio.gather(*(one(f) for f in frames)))


def grid_coords(product: Product) -> tuple[np.ndarray, np.ndarray]:
    """Pixel-centre ``x`` and ``y`` (descending) of a product's grid, metres."""
    ny, nx = product.shape
    x = (np.arange(nx) + 0.5) * product.scale
    y = -(np.arange(ny) + 0.5) * product.scale
    return x, y


def _crs_attrs(product: Product) -> dict[str, Any]:
    from pyproj import CRS

    crs = CRS.from_proj4(PROJ4)
    attrs = crs.to_cf()
    attrs.update(
        crs_wkt=crs.to_wkt(),
        spatial_ref=crs.to_wkt(),
        proj4=PROJ4,
        GeoTransform=f"0.0 {product.scale} 0.0 0.0 0.0 {-product.scale}",
    )
    return attrs


def _time_attrs(long_name: str) -> dict[str, Any]:
    return {"units": EPOCH_UNITS, "calendar": "proleptic_gregorian", "long_name": long_name}


def ensure_group(root: Any, product: Product) -> Any:
    """Create a product's group, with empty ``time``-long arrays, if it is not there."""
    from zarr.codecs import BytesCodec
    from zarr.codecs.numcodecs import Zlib

    if product.group in root:
        return root[product.group]
    if "license" not in root.attrs:
        root.attrs.update(GLOBAL_ATTRS)
    group = root.create_group(
        product.group,
        attributes={
            **GLOBAL_ATTRS,
            "title": product.long_name,
            "quantity": product.quantity,
            "cadence_minutes": product.cadence,
            "refused": {},
            "late_frames": 0,
        },
    )
    per_day = product.frames_per_day
    # A month of frames per chunk for the small per-frame arrays, so reading ``time`` is a
    # few requests; ``nodes`` (about 1 kB a frame) a day per chunk, as each commit rewrites
    # its last chunk.
    per_month = 30 * per_day
    x, y = grid_coords(product)
    group.create_array(
        "x",
        data=x,
        dimension_names=("x",),
        attributes={
            "units": "m",
            "axis": "X",
            "standard_name": "projection_x_coordinate",
            "long_name": "pixel centre x",
        },
    )
    group.create_array(
        "y",
        data=y,
        dimension_names=("y",),
        attributes={
            "units": "m",
            "axis": "Y",
            "standard_name": "projection_y_coordinate",
            "long_name": "pixel centre y",
        },
    )
    group.create_array(
        "spatial_ref", shape=(), dtype="int32", fill_value=0, attributes=_crs_attrs(product)
    )
    for name, long_name in (
        ("time", "nominal time of the frame (file name); for ACRR the end of the window"),
        ("start_time", "start of the frame's window (ODIM startdate/starttime)"),
        ("end_time", "end of the frame's window (ODIM enddate/endtime)"),
    ):
        group.create_array(
            name,
            shape=(0,),
            chunks=(per_month,),
            dtype="int64",
            fill_value=0,
            dimension_names=("time",),
            attributes=_time_attrs(long_name),
        )
    for name in ("geotiff_x0", "geotiff_y0"):
        group.create_array(
            name,
            shape=(0,),
            chunks=(per_month,),
            dtype="float64",
            fill_value=float("nan"),
            dimension_names=("time",),
            attributes={
                "units": "m",
                "long_name": f"upper-left corner the file's GeoTIFF tags give ({name[-2]})",
            },
        )
    group.create_array(
        "nodes",
        shape=(0,),
        chunks=(per_day,),
        dtype=str,
        dimension_names=("time",),
        attributes={
            "long_name": "radars contributing to the frame",
            "comment": "comma-separated OPERA radar ids",
        },
    )
    ny, nx = product.shape
    shape: tuple[int, ...] = (0, ny, nx) + ((product.bands,) if product.bands > 1 else ())
    chunks: tuple[int, ...] = (1, TILE, TILE) + ((product.bands,) if product.bands > 1 else ())
    attrs = {
        "long_name": product.long_name,
        "units": product.units,
        "grid_mapping": "spatial_ref",
        "odim_quantity": product.quantity.replace("_QIND", "").replace("QIND_", ""),
        "nodata": NODATA,
        "undetect": "NaN",
        "flag_values": [NODATA],
        "flag_meanings": "nodata",
        "comment": (
            "NaN = undetect (no echo); -9999000 = nodata (outside coverage). "
            "Use planetary_datasets.providers.virtualized.opera.decode to mask."
        ),
    }
    if product.bands > 1:
        band = group.create_array("band", shape=(2,), dtype=str, dimension_names=("band",))
        band[:] = np.array(["value", "quality"], dtype=object)
        attrs["band_names"] = ["value", "quality"]
        attrs["quality_comment"] = "quality index 0..1 (pl.imgw.quality.qi_total)"
    group.create_array(
        product.variable,
        shape=shape,
        chunks=chunks,
        dtype="float32",
        fill_value=float("nan"),
        serializer=BytesCodec(endian="little"),
        compressors=[Zlib(level=6)],
        dimension_names=product.dims,
        attributes=attrs,
    )
    return group


def _seconds(values: Iterable[np.datetime64]) -> np.ndarray:
    return np.array([np.datetime64(v, "s").astype("int64") for v in values], dtype="int64")


def stored_times(root: Any, product: Product) -> np.ndarray:
    """The frames a group holds, as datetime64[s]; empty when the group is not there."""
    if product.group not in root:
        return np.array([], dtype="datetime64[s]")
    return root[product.group]["time"][:].astype("datetime64[s]")


def append_frames(
    session: Any,
    root: Any,
    product: Product,
    source: Source,
    frames: Sequence[Frame],
    layouts: Sequence[Layout],
) -> int:
    """Append ``frames`` (time-ordered, all newer than the group's newest) to the group."""
    import icechunk

    if not frames:
        return 0
    group = ensure_group(root, product)
    data = group[product.variable]
    n, k = data.shape[0], len(frames)
    data.resize((n + k, *data.shape[1:]))
    band = [0] if product.bands > 1 else []
    specs = []
    for i, (frame, layout) in enumerate(zip(frames, layouts)):
        location = source.location(frame.bucket, frame.key)
        for (ty, tx), length in np.ndenumerate(layout.counts):
            specs.append(
                icechunk.VirtualChunkSpec(
                    index=[n + i, ty, tx, *band],
                    location=location,
                    offset=int(layout.offsets[ty, tx]),
                    length=int(length),
                )
            )
    failed = session.store.set_virtual_refs(
        f"/{product.group}/{product.variable}", specs, validate_containers=True
    )
    if failed:
        raise RuntimeError(f"{len(failed)} reference(s) outside every container: {failed[:3]}")
    columns: dict[str, np.ndarray] = {
        "time": _seconds(f.time for f in frames),
        "start_time": _seconds(lay.start_time for lay in layouts),
        "end_time": _seconds(lay.end_time for lay in layouts),
        "geotiff_x0": np.array([lay.x0 for lay in layouts]),
        "geotiff_y0": np.array([lay.y0 for lay in layouts]),
        "nodes": np.array([lay.nodes for lay in layouts], dtype=object),
    }
    for name, values in columns.items():
        arr = group[name]
        arr.resize((n + k,))
        arr[n:] = values
    return k


@dataclasses.dataclass
class DayResult:
    """What referencing one day did."""

    written: dict[str, int] = dataclasses.field(default_factory=dict)
    refused: int = 0
    late: int = 0
    failed: int = 0


def reference_day(
    session: Any,
    root: Any,
    source: Source,
    day: datetime.date,
    products: Sequence[Product],
    *,
    until: np.datetime64 | None = None,
    concurrency: int = 32,
    stored: dict[str, np.ndarray] | None = None,
) -> DayResult:
    """Reference a day's new frames of ``products`` into an open writable session.

    Frames newer than ``until`` are left for a later pass. A header that fails for a
    network reason raises, so the day is retried rather than skipped.

    Args:
        session: Writable session the references go into.
        root: The session's root group.
        source: Where the buckets are.
        day: Day to list.
        products: Products to reference.
        until: Newest frame time to reference.
        concurrency: Headers read at once.
        stored: Each group's stored times (:func:`stored_times`), kept up to date here, so a
            pass reads each ``time`` array once. Read from ``root`` when not given.
    """
    if stored is None:
        stored = {}
    result = DayResult()
    wanted = {p.group for p in products}
    listed = [f for f in list_day(source, day) if f.product.group in wanted]
    if until is not None:
        listed = [f for f in listed if f.time <= until]
    todo: list[Frame] = []
    for product in products:
        if product.group not in stored:
            stored[product.group] = stored_times(root, product)
        have = stored[product.group]
        newest = have[-1] if have.size else None
        mine = [f for f in listed if f.product is product]
        late = [
            f for f in mine if newest is not None and f.time <= newest and not np.isin(f.time, have)
        ]
        if late:
            result.late += len(late)
            logger.warning(
                f"opera {product.group}: {len(late)} late frame(s) on {day}, e.g. "
                f"{late[0].key}; they cannot be appended"
            )
            group = ensure_group(root, product)
            group.attrs["late_frames"] = int(group.attrs.get("late_frames", 0)) + len(late)
        todo += [f for f in mine if newest is None or f.time > newest]
    if not todo:
        return result
    layouts = asyncio.run(read_layouts(source, todo, concurrency))
    errors = [(f, e) for f, e in zip(todo, layouts) if isinstance(e, Exception)]
    network = [(f, e) for f, e in errors if not isinstance(e, UnsupportedTiff)]
    if network:
        frame, exc = network[0]
        raise RuntimeError(
            f"opera: {len(network)} header(s) on {day} unreadable, e.g. "
            f"{frame.key}: {type(exc).__name__}: {exc}"
        )
    for frame, exc in errors:
        logger.warning(f"opera {frame.product.group}: refused: {exc}")
        group = ensure_group(root, frame.product)
        refused = dict(group.attrs.get("refused", {}))
        if len(refused) < LEDGER_CAP:
            refused[frame.key] = str(exc)
            group.attrs["refused"] = refused
        result.refused += 1
    good = {f: lay for f, lay in zip(todo, layouts) if not isinstance(lay, Exception)}
    for product in products:
        frames = [f for f in todo if f.product is product and f in good]
        if frames:
            result.written[product.group] = append_frames(
                session, root, product, source, frames, [good[f] for f in frames]
            )
            new = np.array([f.time for f in frames], dtype="datetime64[s]")
            stored[product.group] = np.concatenate([stored[product.group], new])
    return result


def open_writer(prefix: str = STORE_PREFIX, source: Source | None = None) -> "icechunk.Repository":
    """Open (or create) the store for writing, with the source container authorised.

    Manifests split along ``time``: about two days of 5-minute DBZH (41k references) and two
    weeks of the 15-minute products (27k references) a split.
    """
    url = (source or Source.eumetsat()).url
    return open_virtual_repo(
        prefix,
        virtual_buckets=url,
        split_dim="time",
        split_size=14 * 96,
        path_splits={r".*/dbzh/.*": {"time": 2 * 288}},
    )


def open_reader(
    bucket: str = DEFAULT_BUCKET,
    prefix: str = STORE_PREFIX,
    region: str = DEFAULT_REGION,
) -> "icechunk.Repository":
    """Open the published store read-only and anonymously, authorising EUMETSAT's endpoint."""
    import icechunk

    storage = icechunk.s3_storage(bucket=bucket, prefix=prefix, region=region, anonymous=True)
    return icechunk.Repository.open(
        storage,
        authorize_virtual_chunk_access=icechunk.containers_credentials(
            {SOURCE_URL: icechunk.Credentials.HttpAccess()}
        ),
    )


def open_product(repo: "icechunk.Repository", product: str, branch: str = "main") -> "xr.Dataset":
    """One product's group, with value and quality as separate variables.

    Returns:
        ``<QUANTITY>`` and, for the two-band products, ``<QUANTITY>_quality``, lazily, with
        ``time``, ``start_time``, ``end_time`` decoded and the raw special values kept (see
        :func:`decode`).
    """
    import xarray as xr

    spec = PRODUCTS[product]
    ds = xr.open_zarr(
        repo.readonly_session(branch).store, group=spec.group, consolidated=False, chunks={}
    )
    if spec.bands > 1:
        stack = ds[spec.variable]
        ds = ds.drop_vars([spec.variable, "band"]).assign(
            {
                spec.variable: stack.isel(band=0, drop=True),
                f"{spec.variable}_quality": stack.isel(band=1, drop=True).assign_attrs(
                    long_name=f"{spec.long_name}, quality index", units="1"
                ),
            }
        )
    return ds.set_coords([c for c in ("spatial_ref", "start_time", "end_time") if c in ds])


def decode(da: "xr.DataArray", undetect: float | None = None) -> "xr.DataArray":
    """Mask nodata to NaN and give undetect (no echo) a value.

    Args:
        da: A data variable of :func:`open_product`.
        undetect: Value for "no echo". Defaults to 0 for RATE and ACRR; DBZH has no natural
            value, so it stays NaN unless one is given (e.g. -32 dBZ).
    """
    if undetect is None and da.name in ("RATE", "ACRR"):
        undetect = 0.0
    out = da.where(da != NODATA)
    if undetect is not None:
        out = out.where((da == NODATA) | ~np.isnan(da), undetect)
    return out


def read_listed_through(root: Any) -> datetime.date | None:
    """The last day whose listing was referenced in full, or None."""
    value = root.attrs.get("listed_through")
    return datetime.date.fromisoformat(value) if value else None


@dataclasses.dataclass
class PassStats:
    """Counts of one pass."""

    days: int = 0
    frames: int = 0
    refused: int = 0
    late: int = 0
    commits: int = 0
    seconds: float = 0.0


def run_pass(
    repo: "icechunk.Repository",
    source: Source,
    products: Sequence[Product],
    start: datetime.date,
    end: datetime.date,
    *,
    batch_days: int = 1,
    settle: datetime.timedelta = datetime.timedelta(hours=3),
    concurrency: int = 32,
    now: datetime.datetime | None = None,
    branch: str = "main",
) -> PassStats:
    """Reference the frames from ``start`` to ``end`` (inclusive) that are not stored yet.

    Resumes from the store's ``listed_through`` day when that is later than ``start``.
    Frames younger than ``settle`` are left for a later pass, as a frame that arrives after
    a newer one has been appended can no longer be.
    """
    import icechunk
    import zarr

    started = time.monotonic()
    stats = PassStats()
    now = now or datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)
    until = np.datetime64(now - settle, "s")
    end = min(end, (now - settle).date())
    root = _read_root(repo, branch)
    done = read_listed_through(root) if root is not None else None
    day = max(start, done) if done else start
    stored: dict[str, np.ndarray] = {}
    while day <= end:
        session = repo.writable_session(branch)
        root = zarr.open_group(session.store, mode="a")
        batch_start, written, last_full = day, 0, None
        for _ in range(batch_days):
            if day > end:
                break
            result = reference_day(
                session,
                root,
                source,
                day,
                products,
                until=until,
                concurrency=concurrency,
                stored=stored,
            )
            written += sum(result.written.values())
            stats.refused += result.refused
            stats.late += result.late
            stats.days += 1
            if day < until.astype(datetime.datetime).date():
                last_full = day
            day += datetime.timedelta(days=1)
        if last_full and (read_listed_through(root) or datetime.date.min) < last_full:
            root.attrs["listed_through"] = last_full.isoformat()
        if session.has_uncommitted_changes:
            # The committed times are what ``stored`` says; a failed commit raises, and the
            # pass, with its cache, is abandoned.
            last = day - datetime.timedelta(days=1)
            session.commit(
                f"OPERA: {written} frame(s), {batch_start} to {last}",
                rebase_with=icechunk.ConflictDetector(),
                rebase_tries=5,
            )
            stats.commits += 1
        stats.frames += written
        rate = stats.frames / max(time.monotonic() - started, 1e-9)
        logger.info(
            f"opera: through {day - datetime.timedelta(days=1)}: {written} frame(s) "
            f"({stats.frames:,} this pass, {rate:.1f}/s)"
        )
    stats.seconds = time.monotonic() - started
    return stats


def _read_root(repo: "icechunk.Repository", branch: str) -> Any:
    """The store's root group, read-only, or None before the first commit."""
    import zarr

    try:
        return zarr.open_group(repo.readonly_session(branch).store, mode="r")
    except Exception:  # noqa: BLE001 - a store with no commits has no root group yet
        return None


def main(argv: Sequence[str] | None = None) -> int:
    """Command line: reference a date range once, or keep following the archive."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--prefix", default=STORE_PREFIX, help="store prefix")
    parser.add_argument("--products", nargs="+", choices=sorted(PRODUCTS), default=sorted(PRODUCTS))
    parser.add_argument("--start", type=datetime.date.fromisoformat, default=ARCHIVE_START)
    parser.add_argument("--end", type=datetime.date.fromisoformat, help="last day (default today)")
    parser.add_argument("--source-dir", help="a directory of bucket directories (tests, trials)")
    parser.add_argument("--batch-days", type=int, default=1, help="days per commit")
    parser.add_argument("--concurrency", type=int, default=32, help="headers read at once")
    parser.add_argument(
        "--settle-hours",
        type=float,
        default=3.0,
        help="leave frames younger than this for a later pass",
    )
    parser.add_argument("--follow", action="store_true", help="keep passing")
    parser.add_argument("--pause", type=int, default=900, help="seconds between passes")
    args = parser.parse_args(argv)

    source = Source.local(args.source_dir) if args.source_dir else Source.eumetsat()
    products = [PRODUCTS[p] for p in args.products]
    logger.info(f"opera: store {get_config().store_path(args.prefix)}, products {args.products}")
    while True:
        end = args.end or datetime.datetime.now(datetime.timezone.utc).date()
        try:
            repo = open_writer(args.prefix, source)
            stats = run_pass(
                repo,
                source,
                products,
                args.start,
                end,
                batch_days=args.batch_days,
                settle=datetime.timedelta(hours=args.settle_hours),
                concurrency=args.concurrency,
            )
            logger.info(
                f"opera: pass done: {stats.frames:,} frame(s) over {stats.days} day(s), "
                f"{stats.refused} refused, {stats.late} late, {stats.commits} commit(s), "
                f"{stats.seconds:.0f} s"
            )
        except Exception as exc:  # noqa: BLE001 - following: retry at the next pass
            if not args.follow:
                raise
            logger.exception(f"opera: pass failed: {type(exc).__name__}: {exc}")
        if not args.follow:
            return 0
        time.sleep(args.pause)


if __name__ == "__main__":
    sys.exit(main())
