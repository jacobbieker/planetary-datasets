"""Virtual Icechunk store of the Google SatWeave geostationary mosaic.

SatWeave is a calibrated mosaic of GOES-East/West, Himawari and Meteosat imagery on a
0.1 degree grid with 17 spectral bands (``mosaic_<wavelength>_nm``, 470 nm to 13.3 um),
published as Zarr v3 in the public bucket ``gs://satweave_1`` in two layouts:

* ``zarr/2016_to_2025/mosaic.zarr``: one array per band over 175344 half-hourly steps;
* ``zarr/2026_to_present/<YYYYMMDDTHHMMSS>/mosaic.zarr``: one store per hour, one step each,
  live with about one hour of latency.

Both go into one store whose arrays reference the source chunk objects in place, with no copy
of the data. The source chunks are plain zarr chunks (little-endian float32 + zstd), so the
store arrays use the stock zarr codecs and need nothing beyond ``zarr`` and ``icechunk``.

Time axis: a fixed regular calendar, ``minutes since 2016-01-01``: 30-minute steps through
2025, hourly from 2026-01-01. A frame's slot follows from its time alone, so frames can be
written in any order (a backfill of an older frame lands in its own slot) and ``time`` is
always sorted. ``time``, ``latitude`` and ``longitude`` are real arrays in the store.
``bands_present`` (uint8, per step) counts the bands that have a chunk; 0 marks a gap
(NaN after reading, the array fill value), below 17 a partial frame.

Readers must authorise the virtual chunk container, an anonymous HTTPS one::

    import icechunk, xarray as xr
    from planetary_datasets.providers.virtualized.satweave import open_satweave
    ds = open_satweave()           # or, spelled out:
    cfg = icechunk.RepositoryConfig.default()
    cfg.set_virtual_chunk_container(icechunk.VirtualChunkContainer(
        "https://storage.googleapis.com/satweave_1/", icechunk.http_store()))
    repo = icechunk.Repository.open(
        icechunk.s3_storage(bucket="us-west-2.opendata.source.coop", prefix="bkr/geo/satweave.icechunk",
                            region="us-west-2", anonymous=True),
        config=cfg,
        authorize_virtual_chunk_access=icechunk.containers_credentials(
            {"https://storage.googleapis.com/satweave_1/": icechunk.Credentials.HttpAccess()}))
    ds = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)

Every reference carries its source object's last-modified time from the listing as a
checksum, so a chunk object rewritten after it was listed fails to read instead of returning
new bytes under the old reference. Icechunk enforces these checksums only for S3 (and local)
containers, not HTTP ones like the one above, so for now they are recorded for when it does.

Usage::

    python -m planetary_datasets.providers.virtualized.satweave historical
    python -m planetary_datasets.providers.virtualized.satweave nrt
"""

from __future__ import annotations

import argparse
import datetime
import json
import pathlib
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Iterator, Protocol

import numpy as np
from loguru import logger

from planetary_datasets.providers.virtualized.virtual_repo import open_virtual_repo

if TYPE_CHECKING:
    import icechunk

BUCKET = "satweave_1"
SOURCE_URL = f"https://storage.googleapis.com/{BUCKET}"
LIST_URL = f"https://storage.googleapis.com/storage/v1/b/{BUCKET}/o"
DEFAULT_PREFIX = "bkr/geo/satweave.icechunk"
HISTORICAL_STORE = "zarr/2016_to_2025/mosaic.zarr"
NRT_ROOT = "zarr/2026_to_present"
USER_AGENT = "planetary-datasets (satweave)"

WAVELENGTHS_NM: tuple[int, ...] = (
    470, 509, 640, 863, 1370, 1610, 2250, 3830, 6200, 6900, 7330, 8590, 9620, 10400, 11200, 12400,
    13300,
)  # fmt: skip
VARIABLES: tuple[str, ...] = tuple(f"mosaic_{w}_nm" for w in WAVELENGTHS_NM)

EPOCH = np.datetime64("2016-01-01T00:00")
NRT_START = np.datetime64("2026-01-01T00:00")
#: Half-hourly steps of 2016-2025; the hourly 2026+ slots follow.
N_HISTORICAL = 175344
NY, NX = 1801, 3600
TIME_CHUNK = 8192

LICENSE = "CC BY 4.0 (Creative Commons Attribution International License, Version 4.0)"
LICENSE_URL = "https://developers.google.com/weathernext/guides/satweave"
ATTRIBUTION = (
    "Google DeepMind / Google Research, SatWeave (experimental, as-is). Upstream imagery: "
    "EUMETSAT (Meteosat), NOAA (GOES), JMA (Himawari via NOAA NODD). Referenced in place, "
    "unmodified."
)


def slot_of(t: np.datetime64) -> int:
    """Time-axis index of frame time ``t``: 30-minute steps to 2025, hourly from 2026."""
    t = np.datetime64(t, "m")
    if t < EPOCH:
        raise ValueError(f"{t} is before the archive start {EPOCH}")
    if t < NRT_START:
        minutes = int((t - EPOCH) / np.timedelta64(1, "m"))
        if minutes % 30:
            raise ValueError(f"{t} is not on a 30-minute step")
        return minutes // 30
    minutes = int((t - NRT_START) / np.timedelta64(1, "m"))
    if minutes % 60:
        raise ValueError(f"{t} is not on the hour (the 2026+ feed is hourly)")
    return N_HISTORICAL + minutes // 60


def time_of(slot: int) -> np.datetime64:
    """Inverse of :func:`slot_of`."""
    if slot < N_HISTORICAL:
        return EPOCH + np.timedelta64(30 * slot, "m")
    return NRT_START + np.timedelta64(60 * (slot - N_HISTORICAL), "m")


def time_values(start: int, stop: int) -> np.ndarray:
    """``minutes since 2016-01-01`` for slots ``start`` to ``stop``."""
    slots = np.arange(start, stop, dtype="int64")
    nrt_start = int((NRT_START - EPOCH) / np.timedelta64(1, "m"))
    return np.where(slots < N_HISTORICAL, 30 * slots, nrt_start + 60 * (slots - N_HISTORICAL))


def stamp_time(stamp: str) -> np.datetime64:
    """Frame time of an NRT directory name ``YYYYMMDDTHHMMSS``."""
    return np.datetime64(
        datetime.datetime.strptime(stamp, "%Y%m%dT%H%M%S").isoformat(timespec="seconds")
    )


class Source(Protocol):
    """The two operations the ingest needs from the source bucket."""

    def list(
        self, prefix: str, glob: str | None = None, start: str | None = None
    ) -> Iterator[tuple[str, int, datetime.datetime]]:
        """Yield ``(key, size, modified)`` of non-empty objects under ``prefix``, key-sorted.

        ``modified`` is the object's last-modified time (UTC), which references carry as
        their checksum.

        Args:
            prefix: Key prefix.
            glob: GCS-style match glob over the full key (``**`` crosses ``/``).
            start: Only keys at or after this key.
        """

    def read(self, key: str) -> bytes:
        """Bytes of one small object."""


class GcsSource:
    """The anonymous public bucket over its JSON API."""

    def __init__(self, session=None):
        import requests

        self.session = session or requests.Session()
        self.session.headers["User-Agent"] = USER_AGENT

    def list(self, prefix, glob=None, start=None):
        params = {
            "prefix": prefix,
            "maxResults": 1000,
            "fields": "nextPageToken,items(name,size,updated)",
        }
        if glob:
            params["matchGlob"] = glob
        if start:
            params["startOffset"] = start
        while True:
            for attempt in range(6):
                r = self.session.get(LIST_URL, params=params, timeout=60)
                if r.status_code < 500 and r.status_code != 429:
                    break
                import time

                time.sleep(2**attempt)
            r.raise_for_status()
            body = r.json()
            for item in body.get("items", []):
                if int(item["size"]) > 0:
                    updated = item["updated"].replace("Z", "+00:00")
                    yield item["name"], int(item["size"]), datetime.datetime.fromisoformat(updated)
            token = body.get("nextPageToken")
            if not token:
                return
            params["pageToken"] = token

    def read(self, key):
        r = self.session.get(f"{SOURCE_URL}/{key}", timeout=60)
        r.raise_for_status()
        return r.content


class LocalSource:
    """A directory laid out like the bucket (tests, mirrors)."""

    def __init__(self, root: pathlib.Path):
        self.root = pathlib.Path(root)

    def list(self, prefix, glob=None, start=None):
        import fnmatch

        for p in sorted(self.root.rglob("*")):
            key = p.relative_to(self.root).as_posix()
            if not p.is_file() or not key.startswith(prefix) or p.stat().st_size == 0:
                continue
            if start and key < start:
                continue
            if glob and not fnmatch.fnmatchcase(key, glob.replace("**", "*")):
                continue
            stat = p.stat()
            modified = datetime.datetime.fromtimestamp(stat.st_mtime, datetime.timezone.utc)
            yield key, stat.st_size, modified

    def read(self, key):
        return (self.root / key).read_bytes()


def _chunk_listing(
    source: Source, store: str, var: str
) -> dict[int, tuple[int, datetime.datetime]]:
    """``{source time index: (size, modified)}`` of the ``(1, ny, nx)`` chunks of one band."""
    prefix = f"{store}/{var}/c/"
    out: dict[int, tuple[int, datetime.datetime]] = {}
    for key, size, modified in source.list(prefix, glob=f"{prefix}*/0/0"):
        out[int(key[len(prefix) :].split("/")[0])] = (size, modified)
    return out


def list_historical(source: Source, store: str = HISTORICAL_STORE, workers: int = 2):
    """``{band: {slot: (size, modified)}}`` of the historical store's chunk objects."""
    with ThreadPoolExecutor(workers) as pool:
        listed = list(pool.map(lambda v: _chunk_listing(source, store, v), VARIABLES))
    return dict(zip(VARIABLES, listed))


def list_nrt(source: Source, start: np.datetime64 | None = None, root: str = NRT_ROOT):
    """``{slot: {band: (key, size, modified)}}`` of NRT frames from ``start`` on, in one listing."""
    first = (
        f"{root}/{np.datetime_as_string(start, unit='s').replace('-', '').replace(':', '')}/"
        if start
        else None
    )
    frames: dict[int, dict[str, tuple[str, int, datetime.datetime]]] = {}
    listed = source.list(f"{root}/", glob=f"{root}/*/mosaic.zarr/*/c/0/0/0", start=first)
    for key, size, modified in listed:
        stamp, _, var = key[len(root) + 1 :].split("/")[:3]
        if var not in VARIABLES:
            continue
        try:
            slot = slot_of(stamp_time(stamp))
        except ValueError as exc:
            logger.warning(f"skipping {key}: {exc}")
            continue
        frames.setdefault(slot, {})[var] = (key, size, modified)
    return frames


def _attrs_from(source: Source, key: str) -> dict:
    meta = json.loads(source.read(key))["consolidated_metadata"]["metadata"]
    return {
        v: {k: a for k, a in meta[v]["attributes"].items() if k != "_FillValue"} for v in VARIABLES
    }


def create_arrays(root, band_attrs: dict, n: int = 0) -> None:
    """Create the empty store arrays (time length ``n``)."""
    import zarr
    from zarr.codecs import BytesCodec, ZstdCodec

    root.attrs.update(
        {
            "title": "SatWeave calibrated geostationary mosaic, 0.1 degree, 17 bands (virtual)",
            "Conventions": "CF-1.8",
            "license": LICENSE,
            "source": f"gs://{BUCKET}/zarr (Google DeepMind / Google Research SatWeave)",
            "source_url": LICENSE_URL,
            "attribution": ATTRIBUTION,
            "time_axis": "minutes since 2016-01-01: 30-min steps through 2025, hourly from 2026; "
            "frame slot follows from its time, so frames may be written in any order",
            "bands_present": "per step, number of bands with a chunk; 0 = gap (NaN)",
            "virtual_chunk_container": f"{SOURCE_URL}/ (anonymous HTTPS; authorise on open)",
            "crs": "EPSG:4326",
        }
    )
    root.create_array(
        "time",
        shape=(n,),
        chunks=(TIME_CHUNK,),
        dtype="int64",
        fill_value=0,
        dimension_names=("time",),
        attributes={
            "long_name": "Observation valid time (mosaic nominal timestamp)",
            "standard_name": "time",
            "axis": "T",
            "units": "minutes since 2016-01-01 00:00:00",
            "calendar": "proleptic_gregorian",
        },
    )
    root.create_array(
        "bands_present",
        shape=(n,),
        chunks=(TIME_CHUNK,),
        dtype="uint8",
        fill_value=0,
        dimension_names=("time",),
        attributes={"long_name": "number of bands with a source chunk (0 = gap)"},
    )
    lat = np.round(90.0 - 0.1 * np.arange(NY), 1)
    lon = np.round(0.1 * np.arange(NX), 1)
    for name, data, units, axis in (
        ("latitude", lat, "degrees_north", "Y"),
        ("longitude", lon, "degrees_east", "X"),
    ):
        root.create_array(
            name,
            data=data,
            chunks=(len(data),),
            dimension_names=(name,),
            attributes={"standard_name": name, "units": units, "axis": axis},
        )
    for v in VARIABLES:
        root.create_array(
            v,
            shape=(n, NY, NX),
            chunks=(1, NY, NX),
            dtype="float32",
            fill_value=float("nan"),
            dimension_names=("time", "latitude", "longitude"),
            serializer=BytesCodec(endian="little"),
            compressors=[ZstdCodec(level=0)],
            attributes=band_attrs[v],
        )


@dataclass
class Report:
    """What one ingest run did."""

    written: list[int] = field(default_factory=list)
    already_present: int = 0
    gaps: list[int] = field(default_factory=list)
    partial: dict[int, int] = field(default_factory=dict)
    commits: int = 0

    def gap_times(self) -> list[str]:
        return [str(time_of(s)) for s in self.gaps]


def _open_session(repo, band_attrs_source: tuple[Source, str] | None):
    import zarr

    session = repo.writable_session("main")
    root = zarr.group(store=session.store, overwrite=False)
    if "time" not in root:
        if band_attrs_source is None:
            raise RuntimeError("store is empty and no source metadata given")
        create_arrays(root, _attrs_from(*band_attrs_source))
    return session, root


def _grow(root, stop: int) -> None:
    """Extend the time axis (and ``time``) to ``stop`` slots."""
    n0 = root["time"].shape[0]
    if stop <= n0:
        return
    for name in ("time", "bands_present", *VARIABLES):
        arr = root[name]
        arr.resize((stop, *arr.shape[1:]))
    root["time"][n0:stop] = time_values(n0, stop)


def _present(root) -> np.ndarray:
    return np.asarray(root["bands_present"][:])


def _checksum_time(modified: datetime.datetime) -> datetime.datetime:
    """``modified`` rounded up to the whole second, as Icechunk compares it."""
    whole = modified.replace(microsecond=0)
    return whole if whole == modified else whole + datetime.timedelta(seconds=1)


def _reference(session, slots: dict[int, dict[str, tuple]], source_url: str) -> None:
    """Set the virtual refs of ``{slot: {band: (key, size, modified)}}``.

    Each reference carries its object's listed last-modified time as checksum.
    """
    import icechunk

    by_band: dict[str, list] = {}
    for slot, bands in slots.items():
        for var, (key, size, modified) in bands.items():
            by_band.setdefault(var, []).append(
                icechunk.VirtualChunkSpec(
                    index=[slot, 0, 0],
                    location=f"{source_url}/{key}",
                    offset=0,
                    length=size,
                    last_updated_at_checksum=_checksum_time(modified),
                )
            )
    for var, specs in by_band.items():
        failed = session.store.set_virtual_refs(var, specs, validate_containers=True)
        if failed:
            raise RuntimeError(f"{var}: {len(failed)} references outside the container")


def _commit_frames(
    repo,
    frames: dict[int, dict[str, tuple[str, int, datetime.datetime]]],
    meta: tuple[Source, str],
    source_url: str,
    message: str,
    report: Report,
) -> None:
    session, root = _open_session(repo, meta)
    _grow(root, max(frames) + 1)
    _reference(session, frames, source_url)
    present = np.asarray(root["bands_present"][:])
    for slot, bands in frames.items():
        present[slot] = len(bands)
        report.written.append(slot)
        if len(bands) < len(VARIABLES):
            report.partial[slot] = len(bands)
    root["bands_present"][:] = present
    session.commit(message)
    report.commits += 1


def ingest_historical(
    repo: "icechunk.Repository",
    source: Source,
    *,
    batch: int = 8760,
    start: np.datetime64 | None = None,
    end: np.datetime64 | None = None,
    source_url: str = SOURCE_URL,
    store: str = HISTORICAL_STORE,
) -> Report:
    """Reference the historical store's steps, ``batch`` steps per commit, oldest first.

    Steps whose ``bands_present`` is already non-zero are skipped, so a rerun resumes and a
    gap is only retried when absent. Steps with no chunk at all are recorded in the report
    and left as NaN.
    """
    meta = (source, f"{store}/zarr.json")
    listing = list_historical(source, store)
    n = json.loads(source.read(f"{store}/zarr.json"))["consolidated_metadata"]["metadata"][
        VARIABLES[0]
    ]["shape"][0]
    lo = slot_of(start) if start is not None else 0
    hi = min(n, slot_of(end) + 1) if end is not None else n
    report = Report()
    session, root = _open_session(repo, meta)
    have = _present(root)
    session = None
    for b0 in range(lo, hi, batch):
        b1 = min(hi, b0 + batch)
        frames: dict[int, dict[str, tuple[str, int, datetime.datetime]]] = {}
        for slot in range(b0, b1):
            if slot < len(have) and have[slot]:
                report.already_present += 1
                continue
            bands = {
                v: (f"{store}/{v}/c/{slot}/0/0", *listing[v][slot])
                for v in VARIABLES
                if slot in listing[v]
            }
            if bands:
                frames[slot] = bands
            else:
                report.gaps.append(slot)
        if not frames:
            continue
        _commit_frames(
            repo,
            frames,
            meta,
            source_url,
            f"SatWeave historical {time_of(b0)} to {time_of(b1 - 1)}: {len(frames)} steps",
            report,
        )
        logger.info(f"historical {time_of(b0)}..{time_of(b1 - 1)}: +{len(frames)} steps")
    if report.gaps:
        _record_gaps(repo, report.gaps)
    return report


def _record_gaps(repo, gaps: list[int]) -> None:
    """Make sure gap slots exist on the time axis so they read as NaN, not as absent."""
    session, root = _open_session(repo, None)
    if max(gaps) + 1 > root["time"].shape[0]:
        _grow(root, max(gaps) + 1)
        session.commit(f"SatWeave: extend time axis over {len(gaps)} gaps")


def ingest_nrt(
    repo: "icechunk.Repository",
    source: Source,
    *,
    start: np.datetime64 | None = None,
    batch: int = 24 * 7,
    source_url: str = SOURCE_URL,
    store: str = HISTORICAL_STORE,
    root_prefix: str = NRT_ROOT,
) -> Report:
    """Reference NRT hourly frames from ``start`` (default: the newest complete one) on.

    Frames already held with all bands are skipped; partial ones are re-referenced, since
    bands can land late. The newest frames are written as found, so a half-published frame
    is completed by a later run.
    """
    meta = (source, f"{store}/zarr.json")
    session, root = _open_session(repo, meta)
    have = _present(root)
    if start is None:
        full = np.flatnonzero(have >= len(VARIABLES))
        full = full[full >= N_HISTORICAL]
        start = time_of(int(full[-1]) - 48) if len(full) > 48 else NRT_START
    frames = list_nrt(source, start, root_prefix)
    report = Report()
    todo: dict[int, dict[str, tuple[str, int, datetime.datetime]]] = {}
    for slot in sorted(frames):
        if slot < len(have) and have[slot] >= len(frames[slot]):
            report.already_present += 1
        else:
            todo[slot] = frames[slot]
    if frames:
        s0, s1 = min(frames), max(frames)
        report.gaps = [s for s in range(s0, s1 + 1) if s not in frames]
    slots = sorted(todo)
    for i in range(0, len(slots), batch):
        chunk = {s: todo[s] for s in slots[i : i + batch]}
        _commit_frames(
            repo,
            chunk,
            meta,
            source_url,
            f"SatWeave NRT {time_of(min(chunk))} to {time_of(max(chunk))}: {len(chunk)} frames",
            report,
        )
    if report.gaps:
        _record_gaps(repo, report.gaps)
    return report


def open_repo(
    prefix: str = DEFAULT_PREFIX, *, create: bool = True, source_url: str = SOURCE_URL
) -> "icechunk.Repository":
    """Open (or create) the store with the anonymous container for the source bucket."""
    return open_virtual_repo(
        prefix,
        virtual_buckets=source_url,
        split_dim="time",
        split_size=8760,
        create=create,
    )


def open_satweave(prefix: str = DEFAULT_PREFIX, source_url: str = SOURCE_URL):
    """Open the store lazily as an xarray Dataset (decoded times)."""
    import xarray as xr

    repo = open_repo(prefix, create=False, source_url=source_url)
    return xr.open_zarr(repo.readonly_session("main").store, consolidated=False)


def main(argv: list[str] | None = None) -> int:
    """Command line: ``historical`` or ``nrt``."""
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("command", choices=["historical", "nrt"])
    p.add_argument("--prefix", default=DEFAULT_PREFIX)
    p.add_argument("--start", type=np.datetime64, help="first frame time (ISO)")
    p.add_argument("--end", type=np.datetime64, help="last frame time (ISO), historical only")
    p.add_argument("--batch", type=int)
    a = p.parse_args(argv)
    repo = open_repo(a.prefix)
    source = GcsSource()
    kw = {"batch": a.batch} if a.batch else {}
    if a.command == "historical":
        report = ingest_historical(repo, source, start=a.start, end=a.end, **kw)
    else:
        report = ingest_nrt(repo, source, start=a.start, **kw)
    logger.info(
        f"written {len(report.written)}, present {report.already_present}, gaps {len(report.gaps)}, "
        f"partial {len(report.partial)}"
    )
    if report.gaps:
        logger.info(f"gap times: {report.gap_times()[:50]}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
