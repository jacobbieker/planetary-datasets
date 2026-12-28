"""NOAA Enterprise active-fire mask (EFIRE-VIIRSI) swaths, referenced in place.

``bkr/obs/fire/masks/efire_viirs_<sat>.icechunk`` (``n20``, ``snpp``, ``n21``) holds chunk
references into NOAA's NODD copies of the VIIRS I-band active-fire EDR
(``s3://noaa-nesdis-<sat>-pds/VIIRS_EFIRE_VIIRSI_EDR/``, v1r2 then v1r3) and into the
matching per-pixel geolocation granules (``VIIRS-IMG-GEO-TC``, the terrain-corrected I-band
geolocation). Both buckets are public, read anonymously, and NODD keeps both products without
a retention limit (the AWS Open Data registry lists them among the JPSS products it provides
continually). No pixel is copied: a reader fetches the bytes from NOAA.

Layout. Granules (about 86 s of the swath, 1536 lines by 6400 samples) are stacked on a
leading ``granule`` dimension, its value the granule's start time::

    fire_mask   (granule, y, x) uint8   0 not processed, 1 bowtie, 2 glint, 3 water, 4 cloud,
                                        5 clear land, 6 unclassified fire, 7 low, 8 nominal,
                                        9 high confidence fire
    fire_qa     (granule, y, x) uint32  algorithm QA bits
    Latitude, Longitude, SatelliteZenithAngle, SolarZenithAngle
                (granule, y, x) float32 per pixel, from the geolocation granule
    Sampled_Latitude, Sampled_Longitude, Sampled_SolarZenith, Sampled_FireMask
                (granule, sample_y, sample_x)   the product's own 24 x 100 subsample

A granule with no geolocation granule in the bucket keeps its geolocation chunks absent (they
read as the -999.3 fill) and has an empty ``geolocation_name``. ``granule_stop`` is the end,
``granule_name``/``geolocation_name`` the source objects and ``product_version`` ``v1r2`` or
``v1r3``. Fire pixel lists (``FP_*``) are left out: the FIRMS detections store covers them.

Each UTC day is written in one commit and recorded in the root attribute ``days_written``, so
a run resumes where it stopped. Days are written newest first and so the ``granule`` values
are sorted within each day but not across the store: ``ds.sortby("granule")`` orders them.
A reader needs no credentials for the source (anonymous S3, us-east-1).

    python -m planetary_datasets.providers.virtualized.efire_viirs --satellite n20 --days 60

Source: https://registry.opendata.aws/noaa-jpss/. Licence: NOAA NODD data are open to the
public and can be used as desired; NOAA requests attribution for unaltered NOAA data and that
no endorsement by or affiliation with NOAA is stated or implied.
"""

from __future__ import annotations

import argparse
import datetime as dt
import io
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Sequence

import numpy as np
import obstore
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.config import Config, get_config

SATELLITES = {"n20": "NOAA-20", "snpp": "Suomi NPP", "n21": "NOAA-21"}
#: First day with objects under the EFIRE prefix, in every bucket.
FIRST_DAY = dt.date(2024, 2, 22)
SOURCE_REGION = "us-east-1"
EFIRE_PREFIX = "VIIRS_EFIRE_VIIRSI_EDR"
GEO_PREFIX = "VIIRS-IMG-GEO-TC"
GEO_GROUP = "All_Data/VIIRS-IMG-GEO-TC_All"
STORE_ROOT = "bkr/obs/fire/masks"
LEDGER_ATTR = "days_written"
#: Lines and samples of a full I-band granule; a granule of another size is left out.
LINES = 1536
SAMPLES = 6400
#: Manifest rows per split along ``granule``: a day's granules, a little over.
MANIFEST_GRANULES = 1100
#: Granules opened at once.
WORKERS = 12
#: Geolocation variables kept from each geolocation granule.
GEO_VARIABLES = ("Latitude", "Longitude", "SatelliteZenithAngle", "SolarZenithAngle")
GEO_FILL = -999.3
#: Bytes read per request from a geolocation granule: its chunk index is in the first block.
GEO_BLOCK = 1 << 16
#: Reads of a geolocation granule's metadata before giving up on it.
GEO_ROUNDS = 8
ZLIB_LEVEL = 5
EFIRE_VARIABLES = ("fire_mask", "fire_qa")
SAMPLED_VARIABLES = (
    "Sampled_Latitude",
    "Sampled_Longitude",
    "Sampled_SolarZenith",
    "Sampled_FireMask",
)
#: Source files are named with the granule's start to a tenth of a second.
_EFIRE_NAME = re.compile(
    r"^EFIRE-VIIRSI_(?P<version>v\d+r\d+)_(?P<sat>\w+?)_s(?P<start>\d{15})_e(?P<stop>\d{15})"
    r"_c(?P<created>\d+)\.nc$"
)
_GEO_NAME = re.compile(r"^GITCO_\w+?_d(?P<date>\d{8})_t(?P<time>\d{7})_")


def store_prefix(satellite: str) -> str:
    """Store location of one satellite, relative to the configured bucket."""
    return f"{STORE_ROOT}/efire_viirs_{satellite}.icechunk"


def bucket(satellite: str) -> str:
    """The NODD bucket of ``satellite``."""
    return f"noaa-nesdis-{satellite}-pds"


def source(satellite: str) -> tuple[str, Any]:
    """The URL prefix references point at, and an anonymous object store reading it."""
    import obstore

    return (
        f"s3://{bucket(satellite)}",
        obstore.store.from_url(
            f"s3://{bucket(satellite)}", region=SOURCE_REGION, skip_signature=True
        ),
    )


def open_store(prefix: str, satellite: str, config: Config, create: bool = True):
    """The Icechunk repository at ``prefix``, with the satellite's bucket as a virtual container."""
    from planetary_datasets.providers.virtualized.virtual_repo import open_virtual_repo

    return open_virtual_repo(
        prefix,
        virtual_buckets=[f"s3://{bucket(satellite)}"],
        split_size=MANIFEST_GRANULES,
        split_dim="granule",
        source_region=SOURCE_REGION,
        config=config,
        create=create,
    )


# ----------------------------------------------------------------------------- listing


def _names(store, prefix: str) -> list[str]:
    names: list[str] = []
    for batch in obstore.list(store, prefix=prefix):
        names.extend(item["path"].rsplit("/", 1)[-1] for item in batch)
    return sorted(names)


def available_days(store, satellite: str) -> list[dt.date]:
    """Every day the EFIRE product has a folder for."""

    def children(prefix: str) -> list[str]:
        listed = obstore.list_with_delimiter(store, prefix=prefix)
        return sorted(p.rstrip("/").rsplit("/", 1)[-1] for p in listed["common_prefixes"])

    days = []
    for year in children(f"{EFIRE_PREFIX}/"):
        for month in children(f"{EFIRE_PREFIX}/{year}/"):
            for day in children(f"{EFIRE_PREFIX}/{year}/{month}/"):
                try:
                    days.append(dt.date(int(year), int(month), int(day)))
                except ValueError:
                    continue
    return sorted(days)


def _folder(day: dt.date) -> str:
    return f"{day:%Y/%m/%d}"


def day_granules(store, day: dt.date) -> list[tuple[str, str, str | None]]:
    """``(start, efire key, geolocation key or None)`` for each granule of ``day``, by start.

    A granule listed twice (reprocessed) keeps the newest creation time. The geolocation
    granule is the one with the same start to the tenth of a second.
    """
    efire_dir = f"{EFIRE_PREFIX}/{_folder(day)}/"
    geo_dir = f"{GEO_PREFIX}/{_folder(day)}/"
    newest: dict[str, tuple[str, str]] = {}
    for name in _names(store, efire_dir):
        match = _EFIRE_NAME.match(name)
        if match is None:
            continue
        start = match["start"]
        if start not in newest or match["created"] > newest[start][0]:
            newest[start] = (match["created"], name)
    geo: dict[str, str] = {}
    for name in _names(store, geo_dir):
        match = _GEO_NAME.match(name)
        if match is not None:
            key = match["date"] + match["time"]
            if key not in geo or name > geo[key]:
                geo[key] = name
    return [
        (start, f"{efire_dir}{name}", f"{geo_dir}{geo[start]}" if start in geo else None)
        for start, (_, name) in sorted(newest.items())
    ]


def order_days(days: Sequence[dt.date]) -> list[dt.date]:
    """Newest first."""
    return sorted(days, reverse=True)


# ----------------------------------------------------------------------------- virtual


class _RangedFile(io.RawIOBase):
    """A read-only file over an object store that HDF5 can read, a block at a time.

    h5py holds its global lock while it calls back into a file object, so a callback that
    waits for the network stops every other thread. A block not yet fetched is therefore
    served as zeros and noted in :attr:`missing`; :func:`_read_geolocation` fetches the
    noted blocks together and reads again, and accepts only a read that missed nothing.
    """

    def __init__(self, store, key: str, block: int) -> None:
        self.store, self.key, self.block = store, key, block
        self.size = int(obstore.head(store, key)["size"])
        self.pos = 0
        self.cache: dict[int, bytes] = {}
        self.missing: set[int] = set()

    def readable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return True

    def tell(self) -> int:
        return self.pos

    def seek(self, offset: int, whence: int = 0) -> int:
        self.pos = (offset, self.pos + offset, self.size + offset)[whence]
        return self.pos

    def fetch(self, indices: set[int]) -> None:
        """Fetch ``indices`` at once."""

        def get(index: int) -> tuple[int, bytes]:
            end = min(self.size, (index + 1) * self.block)
            data = obstore.get_range(self.store, self.key, start=index * self.block, end=end)
            return index, bytes(data)

        with ThreadPoolExecutor(min(8, len(indices))) as pool:
            self.cache.update(pool.map(get, sorted(indices)))

    def readinto(self, buffer) -> int:
        end = min(self.pos + len(buffer), self.size)
        out = bytearray()
        while self.pos + len(out) < end:
            at = self.pos + len(out)
            index = at // self.block
            block = self.cache.get(index)
            if block is None:
                self.missing.add(index)
                block = bytes(min(self.size, (index + 1) * self.block) - index * self.block)
            offset = at % self.block
            out += block[offset : offset + (end - at)]
        buffer[: len(out)] = out
        self.pos += len(out)
        return len(out)


def _read_geolocation(store, key: str, url: str) -> dict[str, Any]:
    """Chunk references of the geolocation variables of one granule.

    Reads the file's metadata in a few rounds, each fetching together everything the
    previous one found missing.
    """
    import h5py

    file = _RangedFile(store, key, GEO_BLOCK)
    for _ in range(GEO_ROUNDS):
        file.missing = set()
        try:
            with h5py.File(file) as f:
                group = f[GEO_GROUP]
                if any(tuple(group[name].shape) != (LINES, SAMPLES) for name in GEO_VARIABLES):
                    raise ValueError(f"geolocation is not ({LINES}, {SAMPLES})")
                found = {name: _references(group[name], url) for name in GEO_VARIABLES}
            error = None
        except Exception as exc:  # noqa: BLE001 - zeros were read where blocks are missing
            found, error = {}, exc
        if not file.missing:
            if error is not None:
                raise error
            return found
        file.fetch(file.missing)
    raise RuntimeError(f"{key}: metadata still missing after {GEO_ROUNDS} reads")


def _metadata(shape, chunks, dtype, fill, shuffle: bool) -> Any:
    """Zarr v3 metadata of a one-granule array stored by NOAA's HDF5 writer (gzip chunks)."""
    from virtualizarr.manifests.utils import create_v3_array_metadata

    dtype = np.dtype(dtype).newbyteorder("<")
    codecs: list[dict] = [
        {"name": "bytes", "configuration": {"endian": "little"}}
        if dtype.itemsize > 1
        else {"name": "bytes"}
    ]
    if shuffle:
        codecs.append(
            {"name": "numcodecs.shuffle", "configuration": {"elementsize": dtype.itemsize}}
        )
    codecs.append({"name": "numcodecs.zlib", "configuration": {"level": ZLIB_LEVEL}})
    return create_v3_array_metadata(
        shape=(1, *shape),
        data_type=dtype,
        chunk_shape=(1, *chunks),
        fill_value=fill,
        codecs=codecs,
    )


def _absent_geo() -> Any:
    """A one-granule geolocation array with every chunk absent, as NOAA stores the real ones."""
    from virtualizarr.manifests import ChunkManifest, ManifestArray

    meta = _metadata((LINES, SAMPLES), (LINES, SAMPLES), "float32", np.float32(GEO_FILL), True)
    return ManifestArray(chunkmanifest=ChunkManifest({}, shape=(1, 1, 1)), metadata=meta)


def _references(dataset: Any, url: str, fill_value: Any = None) -> Any:
    """``dataset`` (an h5py dataset of gzip chunks) as one granule of chunk references.

    ``fill_value`` overrides the HDF5 storage fill, for files whose ``_FillValue`` attribute
    (the one NetCDF readers mask) differs from it.
    """
    from virtualizarr.manifests import ChunkManifest, ManifestArray

    if dataset.compression != "gzip" or dataset.chunks is None:
        raise ValueError(f"{dataset.name}: not gzip-chunked")
    chunks = tuple(dataset.chunks)
    entries = {}
    for i in range(dataset.id.get_num_chunks()):
        info = dataset.id.get_chunk_info(i)
        if info.filter_mask:
            raise ValueError(f"{dataset.name}: chunk {info.chunk_offset} skips a filter")
        index = ".".join(str(o // c) for o, c in zip(info.chunk_offset, chunks))
        entries[f"0.{index}"] = {"path": url, "offset": info.byte_offset, "length": info.size}
    meta = _metadata(
        dataset.shape,
        chunks,
        dataset.dtype,
        dataset.fillvalue.item() if fill_value is None else fill_value,
        bool(dataset.shuffle),
    )
    grid = (1, *(-(-n // c) for n, c in zip(dataset.shape, chunks)))
    return ManifestArray(chunkmanifest=ChunkManifest(entries, shape=grid), metadata=meta)


def _text(value: Any) -> Any:
    return value.decode(errors="replace") if isinstance(value, bytes) else value


def _timestamp(token: str) -> pd.Timestamp:
    """``YYYYMMDDHHMMSST`` (T a tenth of a second) as a time."""
    return pd.Timestamp(dt.datetime.strptime(token[:14], "%Y%m%d%H%M%S")) + pd.Timedelta(
        int(token[14]) * 100, "ms"
    )


def open_granule(
    url_base: str, store, efire_key: str, geo_key: str | None
) -> tuple[xr.Dataset | None, str]:
    """One granule as a one-step dataset of references, or ``None`` and the reason."""
    import h5py

    name = efire_key.rsplit("/", 1)[-1]
    match = _EFIRE_NAME.match(name)
    try:
        # A fire granule is half a megabyte: one request reads all of it.
        with h5py.File(io.BytesIO(bytes(obstore.get(store, efire_key).bytes()))) as f:
            if tuple(f["fire_mask"].shape) != (LINES, SAMPLES):
                return (
                    None,
                    f"{name}: fire_mask is {f['fire_mask'].shape}, not ({LINES}, {SAMPLES})",
                )
            url = f"{url_base}/{efire_key}"
            data_vars = {}
            for key in EFIRE_VARIABLES:
                attrs = {
                    k: _text(v) for k, v in f[key].attrs.items() if k in ("long_name", "Legend")
                }
                data_vars[key] = xr.DataArray(
                    _references(f[key], url), dims=("granule", "y", "x"), attrs=attrs
                )
            for key in SAMPLED_VARIABLES:
                if key in f:
                    attrs = {
                        k: _text(v) for k, v in f[key].attrs.items() if k in ("units", "range")
                    }
                    attrs.pop("range", None)
                    data_vars[key] = xr.DataArray(
                        _references(f[key], url),
                        dims=("granule", "sample_y", "sample_x"),
                        attrs=attrs,
                    )
    except Exception as exc:  # noqa: BLE001 - one unreadable granule must not stop the day
        return None, f"{name}: {type(exc).__name__}: {exc}"
    geo_name = ""
    geo_arrays: dict[str, Any] = {}
    if geo_key is not None:
        try:
            geo_arrays = _read_geolocation(store, geo_key, f"{url_base}/{geo_key}")
            geo_name = geo_key.rsplit("/", 1)[-1]
        except Exception as exc:  # noqa: BLE001 - the mask stays, without geolocation
            logger.warning(f"{geo_key}: {type(exc).__name__}: {exc}; geolocation left out")
            geo_arrays = {}
    for key in GEO_VARIABLES:
        data_vars[key] = xr.DataArray(
            geo_arrays[key] if key in geo_arrays else _absent_geo(),
            dims=("granule", "y", "x"),
            attrs={"units": "degrees"},
        )
    begin = _timestamp(match["start"])
    ds = xr.Dataset(data_vars, coords={"granule": np.array([begin], dtype="datetime64[ns]")})
    ds["granule_stop"] = ("granule", np.array([_timestamp(match["stop"])], dtype="datetime64[ns]"))
    ds["granule_name"] = ("granule", np.array([name], dtype=str))
    ds["geolocation_name"] = ("granule", np.array([geo_name], dtype=str))
    ds["product_version"] = ("granule", np.array([match["version"]], dtype=str))
    return ds, ""


# ----------------------------------------------------------------------------- store


def _root_attrs(repo) -> dict:
    import zarr

    try:
        return dict(zarr.open_group(repo.readonly_session("main").store, mode="r").attrs)
    except Exception:  # noqa: BLE001 - an empty store has no root group yet
        return {}


def written_days(repo) -> set[str]:
    """Days the store's ledger lists."""
    return set(_root_attrs(repo).get(LEDGER_ATTR, []))


def build_day(url_base: str, store, granules: Sequence[tuple[str, str, str | None]], workers: int):
    """The day's granules stacked on ``granule`` in time order, and why any were left out."""
    with ThreadPoolExecutor(workers) as pool:
        opened = list(pool.map(lambda g: open_granule(url_base, store, g[1], g[2]), granules))
    parts = [ds for ds, _ in opened if ds is not None]
    left_out = [why for ds, why in opened if ds is None]
    if not parts:
        return None, left_out
    ds = xr.concat(
        parts,
        dim="granule",
        data_vars="minimal",
        coords="minimal",
        compat="override",
        combine_attrs="override",
    )
    return ds, left_out


def write_day(satellite: str, day: dt.date, config: Config, workers: int = WORKERS) -> int:
    """Reference one day's granules in one commit. Returns granules written."""
    import icechunk
    import zarr

    url_base, store = source(satellite)
    granules = day_granules(store, day)
    if not granules:
        logger.warning(f"efire_viirs_{satellite} {day}: no granules")
        return 0
    ds, left_out = build_day(url_base, store, granules, workers)
    for why in left_out:
        logger.warning(f"efire_viirs_{satellite} {day}: left out {why}")
    if ds is None:
        raise RuntimeError(f"efire_viirs_{satellite} {day}: no granule could be opened")
    repo = open_store(store_prefix(satellite), satellite, config)
    session = repo.writable_session("main")
    first = not _root_attrs(repo)
    ds.vz.to_icechunk(session.store, **({} if first else {"append_dim": "granule"}))
    root = zarr.open_group(session.store, mode="a")
    days = set(root.attrs.get(LEDGER_ATTR, []))
    days.add(day.isoformat())
    root.attrs.update(
        {
            LEDGER_ATTR: sorted(days),
            "title": f"NOAA Enterprise VIIRS I-band active-fire mask, {SATELLITES[satellite]}",
            "platform": SATELLITES[satellite],
            "source": f"s3://{bucket(satellite)}/{EFIRE_PREFIX}/ and /{GEO_PREFIX}/",
            "source_url": "https://registry.opendata.aws/noaa-jpss/",
            "license": (
                "NOAA data disseminated through NODD are open to the public and can be used as "
                "desired."
            ),
            "attribution": (
                "NOAA NESDIS STAR/OSPO Enterprise fire product (EFIRE-VIIRSI), via the NOAA "
                "Open Data Dissemination program. Not endorsed by or affiliated with NOAA."
            ),
            "note": (
                "Chunk references into NOAA's NODD bucket; granule values are sorted within a "
                "day but days are written newest first, so use sortby('granule'). "
                "fire_mask codes: 0 not processed, 1 bowtie, 2 glint, 3 water, 4 cloud, "
                "5 clear land, 6 unclassified fire, 7 low, 8 nominal, 9 high confidence fire."
            ),
        }
    )
    session.commit(
        f"efire_viirs_{satellite}: {day} "
        f"({ds.sizes['granule']} granules, {len(left_out)} left out)",
        rebase_with=icechunk.ConflictDetector(),
    )
    logger.info(f"efire_viirs_{satellite} {day}: {ds.sizes['granule']} granules")
    return int(ds.sizes["granule"])


def run(
    satellite: str,
    config: Config,
    start: dt.date | None = None,
    end: dt.date | None = None,
    now: dt.datetime | None = None,
    max_days: int | None = None,
    workers: int = WORKERS,
) -> int:
    """Write every settled, unwritten day newest first. Returns granules written."""
    now = now or dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    last = now.date() - dt.timedelta(days=1)
    _, store = source(satellite)
    days = [
        d
        for d in available_days(store, satellite)
        if d <= last and (start is None or d >= start) and (end is None or d <= end)
    ]
    repo = open_store(store_prefix(satellite), satellite, config)
    done = written_days(repo)
    todo = [d for d in order_days(days) if d.isoformat() not in done]
    if max_days is not None:
        todo = todo[:max_days]
    total = 0
    began = time.monotonic()
    for i, day in enumerate(todo, 1):
        try:
            total += write_day(satellite, day, config, workers)
        except Exception as exc:  # noqa: BLE001 - one bad day must not stop the run
            logger.exception(f"efire_viirs_{satellite} {day}: {type(exc).__name__}: {exc}")
        rate = i / ((time.monotonic() - began) / 3600)
        logger.info(f"efire_viirs_{satellite}: {i}/{len(todo)} days, {rate:.2f} days/hour")
    return total


def main(argv: Sequence[str] | None = None) -> int:
    """Command line: reference the unwritten days of one satellite."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--satellite", required=True, choices=sorted(SATELLITES))
    parser.add_argument("--start", type=dt.date.fromisoformat, default=FIRST_DAY)
    parser.add_argument("--end", type=dt.date.fromisoformat)
    parser.add_argument("--days", type=int, help="write at most this many days, newest first")
    parser.add_argument("--workers", type=int, default=WORKERS)
    args = parser.parse_args(argv)
    written = run(
        args.satellite, get_config(), args.start, args.end, max_days=args.days, workers=args.workers
    )
    logger.info(f"efire_viirs_{args.satellite}: {written:,} granule(s) referenced")
    return 0


if __name__ == "__main__":
    sys.exit(main())
