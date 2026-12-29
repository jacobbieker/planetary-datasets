r"""NEXRAD Level II sweeps referenced in place: one Icechunk store per radar.

``bkr/precipradar/nexrad_level2/<SITE>.icechunk`` holds virtual references into the
objects of ``s3://unidata-nexrad-level2`` (no radar byte is copied) for every volume of the
bzip2 era (``_V06``/``_V08`` objects that are not whole-file compressed, from about 2016).
Volumes come from the listing ledger (:mod:`planetary_datasets.providers.nexrad.ledger`) and
are indexed in time order; each is read once to find its sweeps.

Layout::

    /volumes                      every volume considered, time ascending (dimension volume)
        time, key, size, last_modified, status, problem, sweeps, unknown_blocks
    /late                         volumes that arrived behind the store's newest one
        time, key, size, last_modified, reason, arrival   (dimension late)
    /sweep_<AA.AA>_<wf>[_v<k>]    one group per commanded cut (angle, waveform) and layout
        DBZH, VRADH, WRADH, ZDR, PHIDP, RHOHV, CCORH  (time, azimuth, range[_k])
                                  virtual, one chunk per sweep, codec nexrad-msg31-sweep
        time                      sweep start, milliseconds since 1970-01-01
        volume_time               the volume's time, seconds (the ledger's time)
        ray_azimuth, ray_elevation  (time, azimuth) degrees, rays sorted by azimuth
        ray_time                  (time, azimuth) milliseconds after ``time``
        fixed_angle               (time) the commanded elevation (Message 5), degrees
        vcp, elevation_number     (time) the volume's VCP and the cut's number in it
        nyquist_velocity, unambiguous_range  (time)
        range[_k]                 gate centres, metres

A sweep is filed by its commanded cut from the volume's Message 5: the elevation angle
(``AA.AA`` degrees, to 0.01) and the waveform (``cs`` contiguous surveillance, ``cdw``/``cdx``
contiguous Doppler with/without ambiguity resolution, ``batch``, ``spp`` staggered pulse
pair; ``unknown`` with the measured angle to 0.1 when a volume has no Message 5). Elevation
numbers are not used: with SAILS, MRLE and AVSET the same number holds different cuts from
one volume to the next, and one cut (the 0.5 degree pair under SAILS) repeats within a
volume, giving several rows per volume. The VCP is a value along ``time``. A group holds one
layout only: its attribute ``layout`` records the cut, ray count, azimuth resolution and,
per moment, the gate count, first gate, gate spacing, word size, scale and offset. A sweep
whose layout differs (a sweep cut short, a changed range or coding) goes to a ``_v<k>``
group, so no axis mixes layouts or codings. A volume one of whose sweeps would start before
its group's newest sweep (a radar clock step) is recorded with that problem and skipped.
Moment arrays carry ``scale_factor``/``add_offset`` and fill value 0, so xarray decodes them
to physical values (reserved codes are masked by the codec).

New volumes come in by :func:`forward`, which lists a radar's day prefixes directly; the
ledger feeds the backfill (:func:`ingest`).

A volume that cannot be referenced (whole-file gzip, ``_MDM`` metadata, a record that mixes
cuts, a moment whose layout changes within a cut, a block shorter than it says, a read or
index error, a cut past :data:`MAX_VARIANTS` layouts) is recorded in ``/volumes`` with
``status`` 1 and the reason in ``problem``, and gets no sweep rows; it never stops a batch.
Message 31 block names the index does not read are listed in ``unknown_blocks``. A volume
that turns up after a newer one was indexed cannot join the time axis: it is written to
``/late`` with the reason and its arrival time (each append sorted by time and key), and is
never dropped. The radar's latitude, longitude and altitude are root attributes.

Cost: a commit is one batch of volumes (288 by default, a day of one radar): a ``/volumes``
append, one append to each of about 17 groups' coordinate arrays, about 20,000 virtual
refs and 1-3 MB of chunk and manifest writes. Memory is about 0.5 GB for the libraries, one
object and its decompressed records (about 10 and 60 MB) per worker, and the batch's ray
geometry (about 0.15 MB a volume); measured peaks are 1.6 GB with 4 workers and 3.3 GB with
8 workers including an xradar readback. The store grows by about 31 KB a volume.

Licence: NOAA data disseminated through NODD are open to the public and can be used as desired;
NOAA requests attribution for unaltered data and that no endorsement is implied.
"""

from __future__ import annotations

import datetime as dt
import json
import re
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from types import SimpleNamespace
from typing import Any, Callable, Sequence

import numpy as np
import pandas as pd
from loguru import logger

from planetary_datasets.providers.nexrad import ledger
from planetary_datasets.providers.nexrad import level2 as l2
from planetary_datasets.providers.odim.pvol import WriterError, claim_writer, release_writer

l2.register_codec()

SOURCE = "s3://unidata-nexrad-level2/"
STORE = "bkr/precipradar/nexrad_level2/{site}.icechunk"
TIME_FILL = ledger.TIME_FILL
TIME_CHUNK = 512
#: Sweeps per manifest split along ``time``.
SPLIT = 4096
STATUS_REFERENCED = 0
STATUS_SKIPPED = 1


def store_prefix(site: str) -> str:
    """The store of one radar."""
    if not (len(site) == 4 and site.isalnum() and site.isupper()):
        raise ValueError(f"not a site id: {site!r}")
    return STORE.format(site=site)


def open_site_repo(site: str, config=None, create: bool = True):
    """Open (or create) the store of one radar with its anonymous virtual container."""
    from planetary_datasets.providers.virtualized.virtual_repo import open_virtual_repo

    return open_virtual_repo(
        store_prefix(site),
        virtual_buckets=SOURCE,
        split_size=SPLIT,
        split_dim="time",
        config=config,
        create=create,
    )


def skip_reason(suffix: str) -> str | None:
    """Why a ledger row is not read at all, judged from its suffix."""
    if suffix.endswith(("_MDM", "_MDM.gz")):
        return "metadata-only (_MDM) object"
    if suffix.endswith((".gz", ".Z", ".bz2")):
        return "whole-file compressed object"
    return None


def cut_of(sweep: l2.SweepIndex) -> tuple[float, str]:
    """The commanded angle and waveform name of a sweep (measured angle if unknown)."""
    if sweep.cut is None:
        return round(float(np.median(sweep.elevation)), 1), "unknown"
    waveform = l2.WAVEFORMS.get(sweep.cut.waveform, f"wf{sweep.cut.waveform}")
    return round(sweep.cut.angle, 2), waveform


def group_base(sweep: l2.SweepIndex) -> str:
    """The group name of a sweep's cut, before any layout variant suffix."""
    angle, waveform = cut_of(sweep)
    return f"sweep_{angle:05.2f}_{waveform}"


def layout_of(index: l2.VolumeIndex, sweep: l2.SweepIndex) -> dict:
    """The layout signature of one cut (see the module docstring)."""
    angle, waveform = cut_of(sweep)
    return {
        "angle": angle,
        "waveform": waveform,
        "rays": int(sweep.rays),
        "azimuth_resolution": int(sweep.azimuth_resolution),
        "moments": {
            l2.MOMENTS[name]: [
                m.gates,
                m.first_gate_m,
                m.gate_spacing_m,
                m.word_bits,
                round(m.scale, 6),
                round(m.offset, 6),
            ]
            for name, m in sorted(sweep.moments.items())
        },
    }


def _range_dims(layout: dict) -> dict[str, tuple[str, list]]:
    """``moment -> (range dimension name, geometry)``; widest geometry is ``range``."""
    geometries = sorted(
        {tuple(v[:3]) for v in layout["moments"].values()}, key=lambda g: (-g[0], g[1], g[2])
    )
    names = {g: "range" if i == 0 else f"range_{i}" for i, g in enumerate(geometries)}
    return {m: (names[tuple(v[:3])], list(v[:3])) for m, v in layout["moments"].items()}


@dataclass
class Indexed:
    """A ledger row and what reading it found."""

    row: Any
    index: l2.VolumeIndex | None
    problem: str | None
    nbytes: int = 0


def fetch(key: str, store) -> bytes:
    """One object of the bucket, retried."""
    import obstore

    return ledger.with_retries(lambda: bytes(obstore.get(store, key).bytes()))


class ReadError(RuntimeError):
    """A volume could not be read whole (retries exhausted, or a short or changed object).

    Raised, never recorded: the batch writes nothing and a rerun reads the volume again.
    """


def index_row(row, store, fetcher: Callable = fetch) -> Indexed:
    """Read and index one ledger row (or skip it by its suffix).

    A volume that does not index (malformed, unknown layout) is the volume's ``problem``.

    Raises:
        ReadError: The read failed after its retries, or returned other than the listed
            size (a half-uploaded or replaced object), so nothing is recorded for it.
    """
    reason = skip_reason(row.suffix)
    if reason:
        return Indexed(row, None, reason)
    try:
        raw = fetcher(row.key, store)
    except Exception as exc:
        raise ReadError(f"{row.key}: read failed: {type(exc).__name__}: {exc}"[:500]) from exc
    if len(raw) != int(row.size):
        raise ReadError(f"{row.key}: read {len(raw)} bytes, listing says {row.size}")
    try:
        index = l2.index_volume(raw)
    except Exception as exc:  # noqa: BLE001 - one malformed volume must not stop a batch
        return Indexed(row, None, f"index failed: {type(exc).__name__}: {exc}"[:500], len(raw))
    return Indexed(row, index, index.problem, len(raw))


#: Layout variants of one cut a store holds (``_v2`` .. ``_v8``); a volume needing more is
#: recorded as skipped.
MAX_VARIANTS = 8


def _group_name(root, base: str, layout: dict, planned: dict[str, str] | None = None):
    """The group of ``base`` holding ``layout`` (may not exist yet), or None past the cap.

    ``planned`` maps the names of groups not created yet to their layouts (as JSON), so two
    sweeps of one volume with the same base and different layouts get different groups.
    """
    text = json.dumps(layout, sort_keys=True)
    planned = planned if planned is not None else {}
    for variant in range(1, MAX_VARIANTS + 1):
        name = base if variant == 1 else f"{base}_v{variant}"
        if name in planned:
            held = planned[name]
        elif name in root:
            held = json.dumps(root[name].attrs.get("layout"), sort_keys=True)
        else:
            planned[name] = text
            return name
        if held == text:
            return name
    return None


#: The lossless coding of the per-ray arrays, recorded on every group so a change is marked.
RAY_ENCODING = (
    "2: ray_azimuth blosc zstd5 bitshuffle; ray_elevation zstd5; "
    "ray_time delta int32 then blosc zstd5 bitshuffle"
)


def _ray_codecs(name: str, default):
    """``(filters, compressors)`` of one group array: lossless, measured on KTLX 2025-06.

    The float32 azimuths keep their source bits (their low bits are noise, so bitshuffle is
    the only gain); the whole-millisecond ray times are exact integers, so a delta filter
    is exact too. Elevations compress best with plain zstd.
    """
    from zarr.codecs import BloscCodec
    from zarr.codecs.numcodecs import Delta

    bitshuffle = BloscCodec(cname="zstd", clevel=5, shuffle="bitshuffle", typesize=4)
    if name == "ray_azimuth":
        return None, bitshuffle
    if name == "ray_time":
        return [Delta(dtype="int32")], bitshuffle
    return None, default


def _create_group(root, name: str, layout: dict, index: l2.VolumeIndex, site: str):
    from zarr.codecs import ZstdCodec

    codec = l2.register_codec()
    group = root.require_group(name)
    rays = layout["rays"]
    dims = _range_dims(layout)
    zstd = ZstdCodec(level=5)
    for moment, (dim, (gates, first, spacing)) in dims.items():
        if dim not in group:
            coord = group.create_array(
                dim, shape=(gates,), chunks=(gates,), dtype="float32", dimension_names=[dim]
            )
            coord[:] = first + spacing * np.arange(gates, dtype="float32")
            coord.attrs.update({"units": "m", "long_name": "range to the gate centre"})
    for moment, values in layout["moments"].items():
        gates, _, _, bits, scale, offset = values
        dim = dims[moment][0]
        name3 = next(k for k, v in l2.MOMENTS.items() if v == moment)
        array = group.create_array(
            moment,
            shape=(0, rays, gates),
            chunks=(1, rays, gates),
            dtype="uint8" if bits == 8 else "uint16",
            serializer=codec(moment=name3.strip(), sort_rays=True, mask_reserved=True),
            compressors=None,
            fill_value=0,
            dimension_names=["time", "azimuth", dim],
        )
        array.attrs.update(
            {
                "scale_factor": 1.0 / scale,
                "add_offset": -offset / scale,
                "units": l2.UNITS[moment],
                "long_name": l2.LONG_NAMES[moment],
                "coordinates": "time ray_azimuth ray_elevation",
            }
        )
    specs = {
        "time": ("int64", ("time",), "milliseconds since 1970-01-01"),
        "volume_time": ("int64", ("time",), "seconds since 1970-01-01"),
        "ray_azimuth": ("float32", ("time", "azimuth"), "degrees"),
        "ray_elevation": ("float32", ("time", "azimuth"), "degrees"),
        "ray_time": ("int32", ("time", "azimuth"), "milliseconds"),
        "fixed_angle": ("float32", ("time",), "degrees"),
        "vcp": ("int16", ("time",), "1"),
        "elevation_number": ("int16", ("time",), "1"),
        "nyquist_velocity": ("float32", ("time",), "m s-1"),
        "unambiguous_range": ("float32", ("time",), "m"),
    }
    for name_, (dtype, dims_, units) in specs.items():
        shape = (0,) if len(dims_) == 1 else (0, rays)
        chunks = (TIME_CHUNK * 8,) if len(dims_) == 1 else (TIME_CHUNK, rays)
        fill = TIME_FILL if name_ in ("time", "volume_time") else 0
        filters, compressors = _ray_codecs(name_, zstd)
        array = group.create_array(
            name_,
            shape=shape,
            chunks=chunks,
            dtype=dtype,
            filters=filters,
            compressors=compressors,
            fill_value=fill if dtype != "float32" else float("nan"),
            dimension_names=list(dims_),
        )
        array.attrs["units"] = units
    group.attrs.update(
        {
            "layout": layout,
            "site": site,
            "latitude": index.latitude,
            "longitude": index.longitude,
            "altitude": index.height_m,
            "ray_order": "rays sorted by azimuth (stable), as the codec returns them",
            "ray_encoding": RAY_ENCODING,
        }
    )
    return group


@dataclass
class _Pending:
    times: list
    volume_times: list
    azimuth: list
    elevation: list
    ray_time: list
    nyquist: list
    unambiguous: list
    fixed_angle: list
    vcp: list
    number: list
    refs: list  # (key, offset, length, last_modified)


VOLUME_ARRAYS = {
    "time": "int64",
    "key": str,
    "size": "int64",
    "last_modified": "int64",
    "status": "int8",
    "problem": str,
    "sweeps": "int16",
    "unknown_blocks": str,
}


def _volumes_group(root):
    from zarr.codecs import ZstdCodec

    group = root.require_group("volumes")
    for name, dtype in VOLUME_ARRAYS.items():
        if name in group:
            continue
        kwargs: dict[str, Any] = {}
        if dtype is not str:
            kwargs = {
                "compressors": ZstdCodec(level=5),
                "fill_value": TIME_FILL if name in ("time", "last_modified") else 0,
            }
        array = group.create_array(
            name, shape=(0,), chunks=(8192,), dtype=dtype, dimension_names=["volume"], **kwargs
        )
        if name in ("time", "last_modified"):
            array.attrs["units"] = "seconds since 1970-01-01"
    return group


def last_volume(repo) -> tuple[int, str] | None:
    """``(time, key)`` of the newest volume the store considered, or None."""
    import zarr
    from zarr.errors import GroupNotFoundError

    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")["volumes"]
    except (GroupNotFoundError, KeyError):
        return None
    count = int(group["time"].shape[0])
    if not count:
        return None
    return int(group["time"][count - 1]), str(group["key"][count - 1])


def _newest_time(root, name: str) -> int:
    """The start of the newest sweep in group ``name``, or :data:`TIME_FILL`."""
    if name not in root:
        return TIME_FILL
    times = root[name]["time"]
    count = int(times.shape[0])
    return int(times[count - 1]) if count else TIME_FILL


def _commit(session, message: str):
    """Commit ``session``; a separate function so a lost race can be simulated in tests.

    Raises:
        icechunk.ConflictError: Another writer committed first; nothing is written.
    """
    return session.commit(message)


def _seconds(value) -> int:
    return int(pd.Timestamp(value).value // 10**9)


def _start_text(start) -> str:
    return pd.Timestamp(start).strftime("%Y-%m-%dT%H:%M:%SZ")


def _refuse_start(root, start) -> str:
    """The text of ``start``; ValueError unless ``root`` records it or holds no volumes.

    A store that holds volumes but records no start (a pilot or older store) is refused,
    so a forward run never adopts it.
    """
    text = _start_text(start)
    held = root.attrs.get("start")
    if held is None:
        volumes = root.get("volumes")
        if volumes is not None and "time" in volumes and volumes["time"].shape[0]:
            raise ValueError(f"the store holds volumes but records no start, not {text}")
    elif held != text:
        raise ValueError(f"the store starts at {held}, not {text}")
    return text


def _check_start(repo, start) -> None:
    """Raise ValueError if the store at ``main`` cannot take a run from ``start``."""
    import zarr
    from zarr.errors import GroupNotFoundError

    try:
        root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except GroupNotFoundError:
        return
    _refuse_start(root, start)


def _plan(root, item: Indexed, newest: dict[str, int]):
    """``(planned sweeps, newest starts)`` of a volume, or ``(None, problem)``."""
    if not ledger.KEY_RE.match(item.row.key):
        return None, "key is not a Level II volume key"
    planned, seen, new_groups = [], {}, {}
    for sweep in item.index.sweeps:
        layout = layout_of(item.index, sweep)
        base = group_base(sweep)
        name = _group_name(root, base, layout, new_groups)
        if name is None:
            return None, f"{base}: more than {MAX_VARIANTS} layouts"
        start = int(sweep.time_ms.min())
        if name not in newest:
            newest[name] = _newest_time(root, name)
        floor = max(newest[name], seen.get(name, TIME_FILL))
        if start <= floor:
            return None, f"{name}: sweep at {start} ms does not start after {floor} ms"
        seen[name] = start
        planned.append((sweep, layout, name))
    return planned, seen


def write_batch(
    repo, site: str, batch: Sequence[Indexed], message: str, now=None, start=None
) -> dict:
    """Append one batch of indexed volumes (time ascending) in one commit.

    A volume that cannot be referenced is a ``/volumes`` row with its problem; one that is
    not after the store's newest volume goes to ``/late`` with the reason. No row raises.

    ``start`` (the store's first volume time) is recorded in the root attributes.

    Raises:
        icechunk.ConflictError: Another writer committed first; nothing is written and a
            rerun of the same rows writes them once.
        ValueError: ``start`` differs from the start the store records, or the store holds
            volumes and records no start.

    Returns:
        ``{"volumes", "referenced", "sweeps", "refs", "groups", "late"}``.
    """
    import icechunk
    import zarr

    session = repo.writable_session("main")
    try:
        root = zarr.open_group(session.store, mode="r+")
    except zarr.errors.GroupNotFoundError:
        root = zarr.open_group(session.store, mode="w")
    if start is not None:
        root.attrs["start"] = _refuse_start(root, start)
    volumes = _volumes_group(root)
    last = last_volume(repo)
    pending: dict[str, _Pending] = {}
    kept: list[Indexed] = []
    sweep_counts: list[int] = []
    late: list[tuple[Any, str]] = []
    newest: dict[str, int] = {}
    for item in batch:
        vt = _seconds(item.row.time)
        if last is not None and (vt, item.row.key) <= last:
            late.append((item.row, f"not after the store's newest volume {last[1]}"))
            continue
        last = (vt, item.row.key)
        count = 0
        if item.problem is None and item.index is not None:
            planned, found = _plan(root, item, newest)
            if planned is None:
                item.problem = found
            else:
                newest.update(found)
                if "latitude" not in root.attrs and item.index.latitude is not None:
                    root.attrs.update(
                        {
                            "latitude": item.index.latitude,
                            "longitude": item.index.longitude,
                            "altitude": item.index.height_m,
                        }
                    )
                for sweep, layout, name in planned:
                    if name not in root:
                        _create_group(root, name, layout, item.index, site)
                    _add_sweep(pending, name, item, sweep, vt)
                    count += 1
        kept.append(item)
        sweep_counts.append(count)
    _append_volume_rows(volumes, kept, sweep_counts)
    if late:
        _append_late(root, late, _seconds(now or pd.Timestamp.now(tz="UTC").tz_localize(None)))
    refs_total = 0
    for name, entry in pending.items():
        group = root[name]
        start = int(group["time"].shape[0])
        n = len(entry.times)
        group["time"].append(np.array(entry.times, dtype="int64"))
        group["volume_time"].append(np.array(entry.volume_times, dtype="int64"))
        group["ray_azimuth"].append(np.stack(entry.azimuth).astype("float32"))
        group["ray_elevation"].append(np.stack(entry.elevation).astype("float32"))
        group["ray_time"].append(np.stack(entry.ray_time).astype("int32"))
        group["nyquist_velocity"].append(np.array(entry.nyquist, dtype="float32"))
        group["unambiguous_range"].append(np.array(entry.unambiguous, dtype="float32"))
        group["fixed_angle"].append(np.array(entry.fixed_angle, dtype="float32"))
        group["vcp"].append(np.array(entry.vcp, dtype="int16"))
        group["elevation_number"].append(np.array(entry.number, dtype="int16"))
        for moment in group.attrs["layout"]["moments"]:
            array = group[moment]
            array.resize((start + n, *array.shape[1:]))
            specs = [
                icechunk.VirtualChunkSpec(
                    index=[start + i, 0, 0],
                    location=f"{SOURCE}{key}",
                    offset=int(offset),
                    length=int(length),
                    last_updated_at_checksum=pd.Timestamp(modified)
                    .tz_localize("UTC")
                    .to_pydatetime()
                    + dt.timedelta(seconds=1),
                )
                for i, (key, offset, length, modified) in enumerate(entry.refs)
            ]
            failed = session.store.set_virtual_refs(
                f"{name}/{moment}", specs, validate_containers=True
            )
            if failed:
                # Every key was checked as a volume key under SOURCE, so this is the store's
                # container configuration, wrong for every row alike; nothing is committed.
                raise RuntimeError(f"{name}/{moment}: {SOURCE} is not a container of the store")
            refs_total += len(specs)
    root.attrs.update(
        {
            "site": site,
            "title": f"NEXRAD Level II sweeps of {site}, referenced in place",
            "source": SOURCE,
            "codec": f"{l2.CODEC} (planetary_datasets.providers.nexrad.level2)",
            "license": ledger.LICENSE,
            "citation": ledger.CITATION,
            "ledger": ledger.PREFIX,
        }
    )
    _commit(session, message)
    return {
        "volumes": len(kept),
        "referenced": sum(1 for c in sweep_counts if c),
        "sweeps": sum(sweep_counts),
        "refs": refs_total,
        "groups": len(pending),
        "late": len(late),
    }


def _add_sweep(pending: dict, name: str, item: Indexed, sweep: l2.SweepIndex, vt: int) -> None:
    order = np.argsort(sweep.azimuth, kind="stable")
    start = int(sweep.time_ms.min())
    entry = pending.setdefault(name, _Pending(*([] for _ in range(11))))
    entry.times.append(start)
    entry.volume_times.append(vt)
    entry.azimuth.append(sweep.azimuth[order])
    entry.elevation.append(sweep.elevation[order])
    entry.ray_time.append((sweep.time_ms[order] - start).astype("int32"))
    entry.nyquist.append(sweep.nyquist_ms)
    entry.unambiguous.append(sweep.unambiguous_range_m)
    entry.fixed_angle.append(sweep.cut.angle if sweep.cut else float(np.median(sweep.elevation)))
    entry.vcp.append(item.index.vcp if item.index.vcp is not None else -1)
    entry.number.append(sweep.elevation_number)
    entry.refs.append((item.row.key, sweep.offset, sweep.length, item.row.last_modified))


def _append_volume_rows(volumes, batch, sweep_counts) -> None:
    if not batch:
        return
    volumes["time"].append(np.array([_seconds(b.row.time) for b in batch], dtype="int64"))
    volumes["key"].append(np.array([b.row.key for b in batch], dtype=object))
    volumes["size"].append(np.array([int(b.row.size) for b in batch], dtype="int64"))
    volumes["last_modified"].append(
        np.array([_seconds(b.row.last_modified) for b in batch], dtype="int64")
    )
    volumes["status"].append(
        np.array([STATUS_SKIPPED if b.problem else STATUS_REFERENCED for b in batch], "int8")
    )
    volumes["problem"].append(np.array([b.problem or "" for b in batch], dtype=object))
    volumes["sweeps"].append(np.array(sweep_counts, dtype="int16"))
    volumes["unknown_blocks"].append(
        np.array([",".join(b.index.unknown_blocks) if b.index else "" for b in batch], object)
    )


LATE_ARRAYS = {
    "time": "int64",
    "key": str,
    "size": "int64",
    "last_modified": "int64",
    "reason": str,
    "arrival": "int64",
}


def _late_group(root):
    from zarr.codecs import ZstdCodec

    group = root.require_group("late")
    for name, dtype in LATE_ARRAYS.items():
        if name in group:
            continue
        kwargs: dict[str, Any] = {}
        if dtype is not str:
            kwargs = {"compressors": ZstdCodec(level=5), "fill_value": TIME_FILL}
        array = group.create_array(
            name, shape=(0,), chunks=(8192,), dtype=dtype, dimension_names=["late"], **kwargs
        )
        if dtype is not str:
            array.attrs["units"] = "seconds since 1970-01-01" if name != "size" else "bytes"
    return group


def _append_late(root, rows: Sequence[tuple[Any, str]], arrival: int) -> None:
    """Append late volumes (row, reason), sorted by time and key, all with ``arrival``."""
    rows = sorted(rows, key=lambda r: (_seconds(r[0].time), r[0].key))
    group = _late_group(root)
    group["time"].append(np.array([_seconds(r.time) for r, _ in rows], dtype="int64"))
    group["key"].append(np.array([r.key for r, _ in rows], dtype=object))
    group["size"].append(np.array([int(r.size) for r, _ in rows], dtype="int64"))
    group["last_modified"].append(
        np.array([_seconds(r.last_modified) for r, _ in rows], dtype="int64")
    )
    group["reason"].append(np.array([reason for _, reason in rows], dtype=object))
    group["arrival"].append(np.full(len(rows), arrival, dtype="int64"))


def record_late(repo, rows: Sequence[tuple[Any, str]], now=None) -> int:
    """Append late volumes (row, reason) to ``/late`` in one new commit; returns the count."""
    import zarr

    if not rows:
        return 0
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="r+")
    _append_late(root, rows, _seconds(now or pd.Timestamp.now(tz="UTC").tz_localize(None)))
    _commit(session, f"nexrad level2 late: {len(rows)} volumes")
    return len(rows)


def late_volumes(repo) -> pd.DataFrame:
    """Every volume recorded in ``/late``, as a frame of :data:`LATE_ARRAYS`."""
    import zarr

    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    if "late" not in root:
        return pd.DataFrame(columns=list(LATE_ARRAYS))
    group = root["late"]
    return pd.DataFrame({k: group[k][:] for k in LATE_ARRAYS})


def _known_keys_since(repo, seconds: int) -> set[str]:
    """Keys in ``/volumes`` and ``/late`` with a time at or after ``seconds``."""
    import zarr

    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    volumes = root["volumes"]
    times = volumes["time"][:]
    first = int(np.searchsorted(times, seconds, side="left"))
    known = {str(k) for k in volumes["key"][first:]}
    if "late" in root:
        late_times = root["late"]["time"][:]
        keys = root["late"]["key"][:]
        known.update(str(k) for k in keys[late_times >= seconds])
    return known


def ingest(
    site: str,
    start,
    end,
    ledger_repo=None,
    late_repo=None,
    repo=None,
    batch_volumes: int = 288,
    workers: int = 8,
    store=None,
    fetcher: Callable = fetch,
) -> dict:
    """Index and reference the ledger's volumes of ``site`` with a time in ``[start, end)``.

    Volumes already in the store (up to its newest) are skipped; the rest are read with
    ``workers`` threads and committed ``batch_volumes`` at a time.
    """
    from planetary_datasets.config import get_config

    cfg = get_config()
    ledger_repo = ledger_repo or cfg.icechunk_repo(ledger.PREFIX)
    repo = repo or open_site_repo(site)
    rows = ledger.select(ledger_repo, start, end, sites=[site], late_repo=late_repo)
    return ingest_rows(site, rows, repo, batch_volumes, workers, store, fetcher)


def _split_late(repo, rows: pd.DataFrame) -> tuple[pd.DataFrame, list[tuple[Any, str]]]:
    """Rows after the store's newest volume, and the late ones the store does not hold yet.

    A row at or before the newest volume is either held (in ``/volumes`` or ``/late``) or
    late: it arrived after a newer volume was indexed and cannot join the time axis.
    """
    last = last_volume(repo)
    if last is None or not len(rows):
        return rows, []
    seconds = np.array([_seconds(t) for t in rows["time"]], dtype="int64")
    newer = np.array(
        [(int(t), k) > last for t, k in zip(seconds, rows["key"], strict=True)], dtype=bool
    )
    late = []
    if (~newer).any():
        known = _known_keys_since(repo, int(seconds[~newer].min()))
        reason = f"arrived after the newer volume {last[1]} was indexed"
        late = [
            (row, reason) for row in rows[~newer].itertuples(index=False) if row.key not in known
        ]
    return rows[newer], late


def ingest_rows(
    site: str,
    rows: pd.DataFrame,
    repo,
    batch_volumes: int | None = 288,
    workers: int = 8,
    store=None,
    fetcher: Callable = fetch,
    now=None,
    start=None,
) -> dict:
    """Index and reference volume rows of ``site`` after the store's newest volume.

    ``rows`` has ``key``, ``time``, ``suffix``, ``size`` and ``last_modified``, time ascending.
    Rows at or before the store's newest that it does not hold are written to ``/late`` (one
    commit); the rest are read with ``workers`` threads and committed ``batch_volumes`` at a
    time, or one UTC day at a time with ``batch_volumes=None``. A commit that loses a race
    raises ``icechunk.ConflictError`` with nothing written for that batch; a rerun picks up
    from the store's newest volume.

    With ``start`` (naive UTC) rows before it are left out (counted in ``before_start``)
    and the store records it; see :func:`write_batch`.

    Returns:
        ``{"volumes", "referenced", "sweeps", "refs", "bytes", "late", "before_start"}``.

    Raises:
        ValueError: ``start`` differs from the start the store records, or the store holds
            volumes and records no start.
    """
    before = 0
    if start is not None:
        _check_start(repo, start)
        keep = rows["time"] >= pd.Timestamp(start)
        before, rows = int((~keep).sum()), rows[keep]
    rows, late = _split_late(repo, rows)
    totals = {"volumes": 0, "referenced": 0, "sweeps": 0, "refs": 0, "bytes": 0, "late": 0}
    totals["late"] = record_late(repo, late, now=now)
    store = store if store is not None else ledger.source_store()
    with ThreadPoolExecutor(max_workers=workers) as pool:
        if batch_volumes is None:
            days = pd.to_datetime(rows["time"]).dt.floor("D")
            batches = [rows[days == day] for day in days.unique()]
        else:
            step = batch_volumes
            batches = [rows.iloc[i : i + step] for i in range(0, len(rows), step)]
        for batch in batches:
            chunk = list(batch.itertuples(index=False))
            indexed = list(pool.map(lambda r: index_row(r, store, fetcher), chunk))
            out = write_batch(
                repo,
                site,
                indexed,
                f"nexrad level2 {site} {chunk[0].time}..{chunk[-1].time}: {len(chunk)} volumes",
                now=now,
                start=start,
            )
            out["bytes"] = sum(item.nbytes for item in indexed)
            for k in totals:
                totals[k] += out[k]
            logger.info(f"{site} {chunk[-1].time}: {out}")
    totals["before_start"] = before
    return totals


#: A volume is indexed forward only once it is this old, so late uploads of earlier volumes
#: of the same site have arrived; the store refuses a volume older than its newest.
FORWARD_SETTLE = dt.timedelta(hours=2)
#: Days before the newest volume's day that forward lists again, so late uploads reach /late.
FORWARD_RELIST_DAYS = 2
#: Days listed back from today when a store has no volumes yet.
FORWARD_START_DAYS = 2
#: The first volume time of the forward stores (naive UTC); earlier volumes are the
#: deferred backfill and are never indexed forward.
FORWARD_START = pd.Timestamp("2027-01-01T00:00:00")
#: The store's writer while :func:`forward` indexes it (root attribute ``writer``); a
#: backfill claims it under its own unique name (``nexrad_backfill@host:pid:token``), and
#: whichever comes second waits (:class:`WriterError`), so a store has one writer at a time.
WRITER = "nexrad_forward"


def store_start(repo):
    """The start a store records (naive UTC), or None for a new store or one without a start."""
    import zarr
    from zarr.errors import GroupNotFoundError

    try:
        root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except GroupNotFoundError:
        return None
    recorded = root.attrs.get("start")
    return pd.Timestamp(recorded).tz_localize(None) if recorded else None


def held_writer(repo) -> str:
    """The store's recorded writer, or an empty string."""
    import zarr
    from zarr.errors import GroupNotFoundError

    try:
        root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except GroupNotFoundError:
        return ""
    return str(root.attrs.get("writer") or "")


def list_site_days(site: str, days: Sequence[dt.date], store=None) -> pd.DataFrame:
    """The volumes of ``site`` listed under the prefixes of ``days``, sorted by time and key.

    Irregular keys are left out (the ledger keeps them); only the bucket listing is read.

    Returns:
        A frame with ``key``, ``time``, ``suffix``, ``size`` and ``last_modified``.
    """
    import obstore

    store = store if store is not None else ledger.source_store()
    rows = []
    for day in days:
        prefix = f"{day:%Y/%m/%d}/{site}/"

        def once(prefix=prefix):
            return [o for batch in obstore.list(store, prefix=prefix) for o in batch]

        for obj in ledger.with_retries(once):
            found = ledger.classify(day, obj["path"])
            if isinstance(found, str) or found[0] != site:
                continue
            rows.append(
                {
                    "key": obj["path"],
                    "time": pd.to_datetime(found[1], unit="s"),
                    "suffix": found[2],
                    "size": int(obj["size"]),
                    "last_modified": pd.Timestamp(obj["last_modified"])
                    .tz_convert("UTC")
                    .tz_localize(None),
                }
            )
    frame = pd.DataFrame(rows, columns=["key", "time", "suffix", "size", "last_modified"])
    return frame.sort_values(["time", "key"], kind="stable").reset_index(drop=True)


def listed_sites(day: dt.date, store=None) -> list[str]:
    """The sites with a prefix under ``day``."""
    import obstore

    store = store if store is not None else ledger.source_store()
    found = ledger.with_retries(
        lambda: obstore.list_with_delimiter(store, prefix=f"{day:%Y/%m/%d}/")
    )
    sites = {p.rstrip("/").rsplit("/", 1)[-1] for p in found["common_prefixes"]}
    return sorted(s for s in sites if len(s) == 4 and s.isalnum() and s.isupper())


def forward(
    site: str,
    repo=None,
    now: dt.datetime | None = None,
    store=None,
    lister: Callable = list_site_days,
    start=None,
    daily: bool = True,
    **kwargs,
) -> dict:
    """Reference the volumes of ``site`` newer than its store's newest, up to settled ones.

    With ``daily`` (the default) only whole UTC days that ended at least
    :data:`FORWARD_SETTLE` ago are indexed, one commit per day, so each commit adds a day to
    the ray chunks and manifest splits instead of rewriting them (data lands about 02:00 UTC
    the next day); ``batch_volumes`` is then refused. Without it every volume at least
    :data:`FORWARD_SETTLE` old is indexed, ``batch_volumes`` a commit.

    Lists the site's day prefixes from :data:`FORWARD_RELIST_DAYS` days before the day of
    the store's newest volume (or the last
    :data:`FORWARD_START_DAYS` days for a new store, never before ``start``) to today,
    without the ledger, and indexes the volumes at least :data:`FORWARD_SETTLE` old. A
    volume that arrives behind the newest indexed one is written to ``/late`` with its reason.

    ``start`` defaults to the store's recorded start (a backfilled store starts before
    :data:`FORWARD_START`), or :data:`FORWARD_START` for a new store, so forward continues a
    backfill from its newest volume. While another writer (a backfill) holds the store,
    forward raises :class:`WriterError` before listing or writing anything and the next pass
    catches up from the store's newest volume; no volume is skipped. Otherwise it claims the
    store as :data:`WRITER` for the run and releases it at the end.

    Raises:
        ValueError: The store cannot take a run from ``start`` (see :func:`ingest_rows`), or
            ``batch_volumes`` is given with ``daily``.
        WriterError: Another writer holds the store.

    Returns:
        :func:`ingest_rows` totals.
    """
    now = now or dt.datetime.now(dt.timezone.utc)
    today = now.date()
    repo = repo or open_site_repo(site)
    if start is None:
        start = store_start(repo) or FORWARD_START
    _check_start(repo, start)
    held = held_writer(repo)
    if held and held != WRITER:
        logger.info(f"{site}: waiting for writer claim: the store's writer is {held!r}")
        raise WriterError(f"the store's writer is {held!r}, not {WRITER!r}")
    last = last_volume(repo)
    if last is None:
        first = max(today - dt.timedelta(days=FORWARD_START_DAYS), pd.Timestamp(start).date())
    else:
        newest = dt.datetime.fromtimestamp(last[0], dt.timezone.utc).date()
        first = max(newest - dt.timedelta(days=FORWARD_RELIST_DAYS), pd.Timestamp(start).date())
    if first > today:
        empty = {"volumes": 0, "referenced": 0, "sweeps": 0, "refs": 0, "bytes": 0}
        return {**empty, "late": 0, "before_start": 0}
    days = [first + dt.timedelta(days=i) for i in range((today - first).days + 1)]
    rows = lister(site, days, store)
    cutoff = pd.Timestamp(now - FORWARD_SETTLE).tz_convert("UTC").tz_localize(None)
    if daily:
        if kwargs.get("batch_volumes") is not None:
            raise ValueError("daily forward commits one day at a time; pass daily=False")
        rows = rows[rows["time"] < cutoff.floor("D")]
        kwargs = {**kwargs, "batch_volumes": None}
    else:
        rows = rows[rows["time"] <= cutoff]
    if not len(rows):
        return ingest_rows(site, rows, repo=repo, store=store, start=start, **kwargs)
    claim_writer(repo, WRITER)
    try:
        return ingest_rows(site, rows, repo=repo, store=store, start=start, **kwargs)
    finally:
        try:
            release_writer(repo, WRITER)
        except Exception as exc:  # noqa: BLE001 - never hides the run's own error
            logger.error(f"{site}: releasing {WRITER}: {type(exc).__name__}: {exc}")


def _volume_sweeps(root, volume_time: int) -> list[tuple[int, str, int]]:
    """``(start ms, group, row)`` of every sweep of one volume, in start order."""
    found = []

    def walk(group, path):
        for name, child in group.groups():
            full = f"{path}/{name}" if path else name
            if "layout" in child.attrs:
                rows = np.flatnonzero(child["volume_time"][:] == volume_time)
                found.extend((int(child["time"][r]), full, int(r)) for r in rows)
            else:
                walk(child, full)

    walk(root, "")
    return sorted(found)


def xradar_sweeps(raw: bytes) -> list[dict[str, np.ndarray]]:
    """The xradar reading of one object: per sweep in file order, ``azimuth`` and moments.

    Needs the optional ``xradar`` package.
    """
    import tempfile

    import xradar

    with tempfile.NamedTemporaryFile(suffix="_V06") as handle:
        handle.write(raw)
        handle.flush()
        tree = xradar.io.open_nexradlevel2_datatree(handle.name)
        names = sorted(
            (c for c in tree.children if c.startswith("sweep_")), key=lambda c: int(c[6:])
        )
        out = []
        for name in names:
            ds = tree[name].ds
            sweep = {"azimuth": ds["azimuth"].values}
            sweep.update({m: ds[m].values for m in l2.MOMENTS.values() if m in ds})
            out.append(sweep)
        return out


def physical(group, moment: str, index: int) -> np.ndarray:
    """One sweep of a moment read through the store, in physical units, NaN where reserved.

    Codes below the moment's reserved threshold (0 below threshold and 1 range folded; 0-7
    for CFP) are not data, as ICD 2620002 defines them; the codec already returns them as 0.
    """
    array = group[moment]
    codes = array[index]
    name = next(k for k, v in l2.MOMENTS.items() if v == moment)
    values = codes.astype("float64") * array.attrs["scale_factor"] + array.attrs["add_offset"]
    return np.where(codes < l2.RESERVED_BELOW.get(name, 2), np.nan, values)


def readback(
    repo,
    rows,
    store=None,
    fetcher: Callable = fetch,
    atol: float = 1e-4,
    reference: Callable[[bytes], list[dict[str, np.ndarray]]] = xradar_sweeps,
    retries: int = 3,
    backoff: float = 10.0,
) -> dict:
    """Compare referenced volumes, read through the store, with an independent reader.

    For each row (a volume the store referenced) every moment of every sweep is decoded
    through the store's references and codec, scaled to physical values, and compared with
    ``reference`` (xradar's reader by default) on the downloaded object, as are the sorted ray
    azimuths and the sweep count. A moment held by one side only is a mismatch.

    A volume whose store read fails with a transient ``icechunk.StorageError`` (see
    :func:`transient_storage_error`) is read again, up to ``retries`` times
    ``backoff * attempt`` seconds apart; every retry is counted in ``retries`` and listed in
    ``retried``. A volume that still fails, any other StorageError (not found, access
    denied) and any other exception raise at once.

    Returns:
        ``{"volumes", "sweeps", "moments", "mismatches", "retries", "retried"}``,
        ``mismatches`` and ``retried`` lists of strings.
    """
    import icechunk
    import zarr

    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    out: dict[str, Any] = {
        "volumes": 0,
        "sweeps": 0,
        "moments": 0,
        "mismatches": [],
        "retries": 0,
        "retried": [],
    }
    for row in rows:
        for attempt in range(retries + 1):
            one: dict[str, Any] = {"volumes": 0, "sweeps": 0, "moments": 0, "mismatches": []}
            try:
                _readback_volume(root, row, store, fetcher, atol, reference, one)
                break
            except icechunk.StorageError as exc:
                if attempt == retries or not transient_storage_error(exc):
                    raise
                out["retries"] += 1
                out["retried"].append(f"{row.key}: {type(exc).__name__}: {str(exc)[:200]}")
                logger.warning(f"readback retry {attempt + 1} of {row.key}: {str(exc)[:200]}")
                time.sleep(backoff * (attempt + 1))
        for key in ("volumes", "sweeps", "moments"):
            out[key] += one[key]
        out["mismatches"] += one["mismatches"]
    return out


_PERMANENT = re.compile(
    r"\b(404|403|401)\b|not ?found|nosuchkey|nosuchbucket|access ?denied|forbidden|"
    r"unauthori[sz]ed|invalid ?credential|signature",
    re.IGNORECASE,
)
_TRANSIENT = re.compile(
    r"time[d ]?out|timeout|connect|connection|reset by peer|broken pipe|dispatch failure|"
    r"throttl|slow ?down|too many requests|temporar|unavailable|\b(429|500|502|503|504)\b",
    re.IGNORECASE,
)


def transient_storage_error(exc: BaseException) -> bool:
    """Whether a store error is worth retrying: timeouts, connection errors, 5xx, throttling.

    Not found, access denied and credential errors are permanent, as is anything the
    message does not name as transient.
    """
    text = str(exc)
    return not _PERMANENT.search(text) and bool(_TRANSIENT.search(text))


def _readback_volume(root, row, store, fetcher, atol, reference, out: dict) -> None:
    """Compare one volume, adding to ``out``; see :func:`readback`."""
    found = _volume_sweeps(root, _seconds(row.time))
    theirs = reference(fetcher(row.key, store))
    out["volumes"] += 1
    if len(theirs) != len(found):
        out["mismatches"].append(f"{row.key}: {len(found)} sweeps, reference {len(theirs)}")
        return
    for sweep, (_, path, index) in zip(theirs, found, strict=True):
        group = root[path]
        out["sweeps"] += 1
        if not np.allclose(group["ray_azimuth"][index], sweep["azimuth"], atol=1e-3):
            out["mismatches"].append(f"{row.key} {path}: azimuths differ")
        ours = set(group.attrs["layout"]["moments"])
        other = set(sweep) - {"azimuth"}
        for moment in sorted(ours ^ other):
            side = "store" if moment in ours else "reference"
            out["mismatches"].append(f"{row.key} {path}/{moment}: only in the {side}")
        for moment in sorted(ours & other):
            mine, ref = physical(group, moment, index), sweep[moment]
            gates = min(mine.shape[1], ref.shape[1])
            extra = np.concatenate([mine[:, gates:].ravel(), ref[:, gates:].ravel()])
            same = np.isnan(extra).all() and np.allclose(
                mine[:, :gates], ref[:, :gates], atol=atol, equal_nan=True
            )
            if not same:
                out["mismatches"].append(f"{row.key} {path}/{moment}: values differ")
            out["moments"] += 1


def main(argv: Sequence[str] | None = None) -> None:
    """Command line: reference one radar's volumes over a time range, then read some back."""
    import argparse
    import time

    from planetary_datasets.config import get_config

    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--site", required=True)
    parser.add_argument("--start", required=True, help="first volume time, ISO")
    parser.add_argument("--end", required=True, help="end (exclusive), ISO")
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--batch", type=int, default=288, help="volumes per commit")
    parser.add_argument("--readback", type=int, default=0, help="volumes to compare (xradar)")
    parser.add_argument("--seed", type=int, default=0)
    args = parser.parse_args(argv)
    cfg = get_config()
    ledger_repo = cfg.icechunk_repo(ledger.PREFIX)
    late_repo = cfg.icechunk_repo(ledger.LATE_PREFIX)
    repo = open_site_repo(args.site)
    wall, cpu = time.perf_counter(), time.process_time()
    totals = ingest(
        args.site,
        args.start,
        args.end,
        ledger_repo=ledger_repo,
        late_repo=late_repo,
        repo=repo,
        batch_volumes=args.batch,
        workers=args.workers,
    )
    totals["wall_s"] = round(time.perf_counter() - wall, 1)
    totals["cpu_s"] = round(time.process_time() - cpu, 1)
    logger.info(f"{args.site} {args.start}..{args.end}: {totals}")
    if args.readback:
        import zarr

        volumes = zarr.open_group(repo.readonly_session("main").store, mode="r")["volumes"]
        referenced = np.flatnonzero(volumes["status"][:] == STATUS_REFERENCED)
        pick = np.sort(
            np.random.default_rng(args.seed).choice(
                referenced, min(args.readback, len(referenced)), replace=False
            )
        )
        rows = [
            SimpleNamespace(
                time=pd.to_datetime(int(volumes["time"][i]), unit="s"), key=str(volumes["key"][i])
            )
            for i in pick
        ]
        logger.info(f"readback: {readback(repo, rows, store=ledger.source_store())}")


if __name__ == "__main__":
    main()
