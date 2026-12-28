r"""NEXRAD Level II sweeps referenced in place: one Icechunk store per radar.

``bkr/precipradar/nexrad_level2/<SITE>.icechunk`` holds virtual references into the
objects of ``s3://unidata-nexrad-level2`` (no radar byte is copied) for every volume of the
bzip2 era (``_V06``/``_V08`` objects that are not whole-file compressed, from about 2016).
Volumes come from the listing ledger (:mod:`planetary_datasets.providers.nexrad.ledger`) and
are indexed in time order; each is read once to find its sweeps.

Layout::

    /volumes                      every ledger row of the site that was considered
        time, key, size, last_modified, status, problem, sweeps   (dimension volume)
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
cuts, a moment whose layout changes within a cut, a read error after retries) is recorded in
``/volumes`` with ``status`` 1 and the reason in ``problem``, and gets no sweep rows.

Licence: NOAA data disseminated through NODD are open to the public and can be used as desired;
NOAA requests attribution for unaltered data and that no endorsement is implied.
"""

from __future__ import annotations

import datetime as dt
import json
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from types import SimpleNamespace
from typing import Any, Callable, Sequence

import numpy as np
import pandas as pd
from loguru import logger

from planetary_datasets.providers.nexrad import ledger
from planetary_datasets.providers.nexrad import level2 as l2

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


def index_row(row, store, fetcher: Callable = fetch) -> Indexed:
    """Read and index one ledger row (or skip it by its suffix)."""
    reason = skip_reason(row.suffix)
    if reason:
        return Indexed(row, None, reason)
    try:
        raw = fetcher(row.key, store)
    except Exception as exc:  # noqa: BLE001 - recorded on the volume row
        return Indexed(row, None, f"read failed: {type(exc).__name__}: {exc}"[:500])
    if len(raw) != int(row.size):
        return Indexed(row, None, f"read {len(raw)} bytes, ledger lists {row.size}", len(raw))
    index = l2.index_volume(raw)
    return Indexed(row, index, index.problem, len(raw))


def _group_name(root, base: str, layout: dict) -> str:
    """The group of ``base`` (``VCP-212/sweep_01``) holding ``layout``, made if missing."""
    text = json.dumps(layout, sort_keys=True)
    variant = 1
    while True:
        name = base if variant == 1 else f"{base}_v{variant}"
        if name not in root:
            return name
        if json.dumps(root[name].attrs.get("layout"), sort_keys=True) == text:
            return name
        variant += 1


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
        array = group.create_array(
            name_,
            shape=shape,
            chunks=chunks,
            dtype=dtype,
            compressors=zstd,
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


def write_batch(repo, site: str, batch: Sequence[Indexed], message: str) -> dict:
    """Append one batch of indexed volumes (time ascending) in one commit.

    Returns:
        ``{"volumes": n, "referenced": n, "sweeps": n, "groups": n}``.
    """
    import icechunk
    import zarr

    def seconds(value) -> int:
        return int(pd.Timestamp(value).value // 10**9)

    session = repo.writable_session("main")
    try:
        root = zarr.open_group(session.store, mode="r+")
    except zarr.errors.GroupNotFoundError:
        root = zarr.open_group(session.store, mode="w")
    volumes = _volumes_group(root)
    last = last_volume(repo)
    pending: dict[str, _Pending] = {}
    sweep_counts = []
    newest: dict[str, int] = {}
    for item in batch:
        vt = seconds(item.row.time)
        if last is not None and (vt, item.row.key) <= last:
            raise ValueError(f"{item.row.key} is not after the store's last volume {last}")
        last = (vt, item.row.key)
        count = 0
        if item.problem is None and item.index is not None:
            planned = []
            for sweep in item.index.sweeps:
                layout = layout_of(item.index, sweep)
                planned.append((sweep, layout, _group_name(root, group_base(sweep), layout)))
            seen: dict[str, int] = {}
            for sweep, _, name in planned:
                start = int(sweep.time_ms.min())
                if name not in newest:
                    newest[name] = _newest_time(root, name)
                floor = max(newest[name], seen.get(name, TIME_FILL))
                if start < floor:
                    item.problem = f"{name}: sweep at {start} ms starts before {floor} ms"
                    break
                seen[name] = start
            if item.problem is not None:
                planned = []
            newest.update(seen)
            for sweep, layout, name in planned:
                if name not in root:
                    _create_group(root, name, layout, item.index, site)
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
                entry.fixed_angle.append(
                    sweep.cut.angle if sweep.cut else float(np.median(sweep.elevation))
                )
                entry.vcp.append(item.index.vcp if item.index.vcp is not None else -1)
                entry.number.append(sweep.elevation_number)
                entry.refs.append(
                    (item.row.key, sweep.offset, sweep.length, item.row.last_modified)
                )
                count += 1
        sweep_counts.append(count)
    _append_volume_rows(volumes, batch, sweep_counts, seconds)
    refs_total = 0
    for name, entry in pending.items():
        group = root[name]
        start = int(group["time"].shape[0])
        if start and entry.times[0] < int(group["time"][start - 1]):
            raise ValueError(f"{name}: sweep time would decrease")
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
        moments = list(group.attrs["layout"]["moments"])
        for moment in moments:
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
                raise RuntimeError(f"{name}/{moment}: {len(failed)} refs outside the container")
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
    session.commit(message)
    return {
        "volumes": len(batch),
        "referenced": sum(1 for c in sweep_counts if c),
        "sweeps": sum(sweep_counts),
        "refs": refs_total,
        "groups": len(pending),
    }


def _append_volume_rows(volumes, batch, sweep_counts, seconds) -> None:
    if not batch:
        return
    volumes["time"].append(np.array([seconds(b.row.time) for b in batch], dtype="int64"))
    volumes["key"].append(np.array([b.row.key for b in batch], dtype=object))
    volumes["size"].append(np.array([int(b.row.size) for b in batch], dtype="int64"))
    volumes["last_modified"].append(
        np.array([seconds(b.row.last_modified) for b in batch], dtype="int64")
    )
    volumes["status"].append(
        np.array([STATUS_SKIPPED if b.problem else STATUS_REFERENCED for b in batch], "int8")
    )
    volumes["problem"].append(np.array([b.problem or "" for b in batch], dtype=object))
    volumes["sweeps"].append(np.array(sweep_counts, dtype="int16"))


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


def ingest_rows(
    site: str,
    rows: pd.DataFrame,
    repo,
    batch_volumes: int = 288,
    workers: int = 8,
    store=None,
    fetcher: Callable = fetch,
) -> dict:
    """Index and reference volume rows of ``site``, skipping those up to the store's newest.

    ``rows`` has ``key``, ``time``, ``suffix``, ``size`` and ``last_modified``, time ascending.

    Returns:
        ``{"volumes", "referenced", "sweeps", "refs", "bytes"}`` summed over the batches.
    """
    last = last_volume(repo)
    if last is not None:
        keep = [
            (int(pd.Timestamp(t).value // 10**9), k) > last
            for t, k in zip(rows["time"], rows["key"], strict=True)
        ]
        rows = rows[keep]
    store = store if store is not None else ledger.source_store()
    totals = {"volumes": 0, "referenced": 0, "sweeps": 0, "refs": 0, "bytes": 0}
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for first in range(0, len(rows), batch_volumes):
            chunk = list(rows.iloc[first : first + batch_volumes].itertuples(index=False))
            indexed = list(pool.map(lambda r: index_row(r, store, fetcher), chunk))
            out = write_batch(
                repo,
                site,
                indexed,
                f"nexrad level2 {site} {chunk[0].time}..{chunk[-1].time}: {len(chunk)} volumes",
            )
            out["bytes"] = sum(item.nbytes for item in indexed)
            for k in totals:
                totals[k] += out[k]
            logger.info(f"{site} {chunk[-1].time}: {out}")
    return totals


#: A volume is indexed forward only once it is this old, so late uploads of earlier volumes
#: of the same site have arrived; the store refuses a volume older than its newest.
FORWARD_SETTLE = dt.timedelta(hours=2)
#: Days listed back from today when a store has no volumes yet.
FORWARD_START_DAYS = 2


def _stored_keys_since(repo, seconds: int) -> set[str]:
    """Keys of the store's volumes with a time at or after ``seconds``."""
    import zarr

    volumes = zarr.open_group(repo.readonly_session("main").store, mode="r")["volumes"]
    times = volumes["time"][:]
    first = int(np.searchsorted(times, seconds, side="left"))
    return {str(k) for k in volumes["key"][first:]}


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
    **kwargs,
) -> dict:
    """Reference the volumes of ``site`` newer than its store's newest, up to settled ones.

    Lists the site's day prefixes from the day of the store's newest volume (or the last
    :data:`FORWARD_START_DAYS` days for a new store) to today, without the ledger, and
    indexes the volumes at least :data:`FORWARD_SETTLE` old. A volume that arrives later
    than the newest indexed one is counted in ``late`` and left out.

    Returns:
        :func:`ingest_rows` totals plus ``late``.
    """
    now = now or dt.datetime.now(dt.timezone.utc)
    today = now.date()
    repo = repo or open_site_repo(site)
    last = last_volume(repo)
    if last is None:
        first = today - dt.timedelta(days=FORWARD_START_DAYS)
    else:
        first = dt.datetime.fromtimestamp(last[0], dt.timezone.utc).date()
    days = [first + dt.timedelta(days=i) for i in range((today - first).days + 1)]
    rows = lister(site, days, store)
    cutoff = pd.Timestamp(now - FORWARD_SETTLE).tz_convert("UTC").tz_localize(None)
    rows = rows[rows["time"] <= cutoff]
    late = 0
    if last is not None and len(rows):
        seconds = (rows["time"].astype("int64") // 10**9).to_numpy()
        newer = np.array(
            [(int(t), k) > last for t, k in zip(seconds, rows["key"], strict=True)], dtype=bool
        )
        if (~newer).any():
            known = _stored_keys_since(repo, int(seconds[~newer].min()))
            late = int(sum(1 for k in rows["key"][~newer] if k not in known))
        rows = rows[newer]
    out = ingest_rows(site, rows, repo=repo, store=store, **kwargs)
    out["late"] = late
    return out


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


def readback(repo, rows, store=None, fetcher: Callable = fetch, atol: float = 1e-4) -> dict:
    """Compare referenced volumes, read through the store, with xradar on the same objects.

    Every moment of every sweep of each row (a ledger row the store referenced) is decoded
    through the store's references and codec, scaled to physical values, and compared with
    xradar's reader of the downloaded object; so are the sorted ray azimuths and the sweep
    count. Needs the optional ``xradar`` package.

    Returns:
        ``{"volumes", "sweeps", "moments", "mismatches"}``, ``mismatches`` a list of strings.
    """
    import tempfile

    import xradar
    import zarr

    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    out: dict[str, Any] = {"volumes": 0, "sweeps": 0, "moments": 0, "mismatches": []}
    for row in rows:
        vt = int(pd.Timestamp(row.time).value // 10**9)
        found = _volume_sweeps(root, vt)
        with tempfile.NamedTemporaryFile(suffix="_V06") as handle:
            handle.write(fetcher(row.key, store))
            handle.flush()
            tree = xradar.io.open_nexradlevel2_datatree(handle.name)
            names = sorted(
                (c for c in tree.children if c.startswith("sweep_")), key=lambda c: int(c[6:])
            )
            if len(names) != len(found):
                out["mismatches"].append(f"{row.key}: {len(found)} sweeps, xradar {len(names)}")
                continue
            for name, (_, path, index) in zip(names, found, strict=True):
                ds = tree[name].ds
                group = root[path]
                azimuth = group["ray_azimuth"][index]
                if not np.allclose(azimuth, ds["azimuth"].values, atol=1e-3):
                    out["mismatches"].append(f"{row.key} {path}: azimuths differ")
                for moment in group.attrs["layout"]["moments"]:
                    array = group[moment]
                    codes = array[index].astype("float64")
                    scale, offset = array.attrs["scale_factor"], array.attrs["add_offset"]
                    ours = np.where(codes == 0, np.nan, codes * scale + offset)
                    theirs = ds[moment].values
                    gates = min(ours.shape[1], theirs.shape[1])
                    same = np.allclose(
                        np.nan_to_num(ours[:, :gates], nan=-9999.0),
                        np.nan_to_num(theirs[:, :gates], nan=-9999.0),
                        atol=atol,
                    )
                    if not same:
                        out["mismatches"].append(f"{row.key} {path}/{moment}: values differ")
                    out["moments"] += 1
                out["sweeps"] += 1
        out["volumes"] += 1
    return out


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
