r"""Virtual Icechunk stores of Himawari AHI full-disk L1b, straight from the HSD files.

NOAA mirrors JMA's full-disk L1b as Himawari Standard Data, bz2-compressed as a whole:

    noaa-himawari9/AHI-L1b-FLDK/YYYY/MM/DD/HHMM/HS_H09_YYYYMMDD_HHMM_B<bb>_FLDK_R<rr>_S<ss>10.DAT.bz2

Each band of each 10-minute full disk is ten files, one per tenth of the disk from north to
south. No byte range of a file holds array values, so no VirtualiZarr parser applies; but a
virtual reference can point at a *whole* file if the array's codec undoes bz2 and HSD. That
codec is ``himawari_hsd``, in ``packages/himawari-hsd`` (``himawari-hsd-codec``). Readers
install it; nothing else is needed for ``xr.open_zarr``.

So a band is one array ``(t, y, x)`` chunked ``(1, lines / 10, columns)``: each chunk is one
segment file, referenced at offset 0 for its whole length. The references come from the
bucket listing alone — no file is read to build them — so a day of all 16 bands costs about
two dozen LIST requests and no GETs, and the live append is as cheap.

Each band store holds two arrays over the same references:

* ``counts`` — ``uint16`` as stored, fill 65535 (the HSD error count);
* ``reflectance`` (bands 1-6, percent) or ``brightness_temperature`` (bands 7-16, K) —
  ``float32``, calibrated on read from each file's own calibration block, NaN for error and
  off-scan pixels.

``t`` is the nominal slot start from the path (``HHMM``); JMA's housekeeping slots
(02:40 and 14:40 UTC) are simply absent. A segment that never arrives is an absent chunk,
read as the fill value. ``x``/``y`` are the fixed-grid scan angles in radians from the
nominal CGMS navigation (CFAC/LFAC/COFF/LOFF), with a CF ``geostationary`` grid mapping.

Usage::

    python -m planetary_datasets.providers.virtualized.himawari_hsd \\
        --satellite himawari9 --bands all --start 2026-12-01 --end 2026-12-02
    python -m planetary_datasets.providers.virtualized.himawari_hsd \\
        --satellite himawari9 --bands all --append-latest --lookback-minutes 180
"""

from __future__ import annotations

import argparse
import dataclasses
import datetime as dt
import json
import re
import sys
from collections import defaultdict
from collections.abc import Iterable, Iterator
from pathlib import Path
from typing import TYPE_CHECKING, Any

import numpy as np
from loguru import logger

from planetary_datasets.common.ref_checksums import checksum_time
from planetary_datasets.config import get_config
from planetary_datasets.providers.virtualized import goes_radf_common as common

if TYPE_CHECKING:
    import icechunk
    import zarr

SATELLITE_BUCKET = {"himawari8": "s3://noaa-himawari8", "himawari9": "s3://noaa-himawari9"}
SATELLITE_NAME = {"himawari8": "Himawari-8", "himawari9": "Himawari-9"}
SATELLITE_TOKEN = {"himawari8": "H08", "himawari9": "H09"}
PRODUCT = "AHI-L1b-FLDK/"
STORE_ROOT = "bkr/geo/virtualized"
SEGMENTS = 10
SLOT = dt.timedelta(minutes=10)
#: One day of 10-minute slots: the manifest split along ``t``, as for GOES.
SLOTS_PER_DAY = 144

#: Full-disk size per band. 0.5 km is B03; 1 km B01, B02, B04; 2 km the rest.
BAND_GRID = {3: 22000, 1: 11000, 2: 11000, 4: 11000, **{b: 5500 for b in range(5, 17)}}
BANDS = tuple(range(1, 17))
#: Nominal CGMS column/line scaling factors and offsets per grid size (LFAC = CFAC).
_CFAC = {22000: 81865099, 11000: 40932549, 5500: 20466275}
_SUB_LON = 140.7
_PERSPECTIVE_HEIGHT = 35785863.0

#: Slots this long past nominal are written even if a segment is still missing: the store
#: only appends along ``t``, so waiting for ever on one file would stall the band. Files
#: normally land 10-14 minutes after the nominal time.
DEFAULT_COMPLETE_GRACE = dt.timedelta(hours=2)

_NAME = re.compile(
    r"HS_(?P<sat>H\d\d)_(?P<date>\d{8})_(?P<hhmm>\d{4})_B(?P<band>\d\d)_FLDK_R\d\d_"
    r"S(?P<seg>\d\d)(?P<nseg>\d\d)\.DAT(?:\.bz2)?$"
)


def _codec():
    """The ``himawari_hsd`` codec class, from the installed package or this checkout."""
    try:
        import himawari_hsd_codec
    except ImportError:
        src = Path(__file__).resolve().parents[3] / "packages" / "himawari-hsd" / "src"
        if not src.is_dir():
            raise
        sys.path.insert(0, str(src))
        import himawari_hsd_codec
    return himawari_hsd_codec


@dataclasses.dataclass(frozen=True)
class Segment:
    """One listed segment file."""

    path: str
    size: int
    modified: dt.datetime
    t: np.datetime64
    band: int
    segment: int


def parse_name(path: str) -> tuple[np.datetime64, int, int, str] | None:
    """``(slot time, band, segment, satellite token)`` from a segment's key, or None."""
    m = _NAME.search(path.rsplit("/", 1)[-1])
    if m is None or int(m["nseg"]) != SEGMENTS:
        return None
    when = dt.datetime.strptime(m["date"] + m["hhmm"], "%Y%m%d%H%M")
    return np.datetime64(when, "ns"), int(m["band"]), int(m["seg"]), m["sat"]


def store_prefix(satellite: str, band: int, root: str = STORE_ROOT) -> str:
    """The band store, e.g. ``bkr/geo/virtualized/himawari9_ahi_fldk_hsd_B13.icechunk``."""
    return f"{root}/{satellite}_ahi_fldk_hsd_B{band:02d}.icechunk"


def calibrated_name(band: int) -> str:
    """The calibrated array's name for a band."""
    return "reflectance" if band <= 6 else "brightness_temperature"


def scan_angles(grid: int) -> np.ndarray:
    """Pixel-centre scan angles in radians for a ``grid``-pixel axis (CGMS navigation).

    Column ``c`` (1-based) is at ``(c - COFF) * 2**16 / CFAC`` degrees; returned west to east,
    which for lines is south to north reversed: callers negate for ``y``.
    """
    coff = grid / 2 + 0.5
    index = np.arange(1, grid + 1, dtype="f8")
    return np.deg2rad((index - coff) * 2.0**16 / _CFAC[grid])


def list_segments(store: Any, satellite: str, prefix: str) -> list[Segment]:
    """Every full-disk segment under ``prefix`` (a day or a slot directory)."""
    import obstore as obs

    token = SATELLITE_TOKEN[satellite]
    out: list[Segment] = []
    for page in obs.list(store, prefix=prefix, chunk_size=1000):
        for meta in page:
            parsed = parse_name(meta["path"])
            if parsed is None or parsed[3] != token:
                continue
            t, band, seg, _ = parsed
            out.append(
                Segment(meta["path"], int(meta["size"]), meta["last_modified"], t, band, seg)
            )
    return out


def slots_by_band(
    segments: Iterable[Segment],
) -> dict[int, dict[np.datetime64, dict[int, Segment]]]:
    """``{band: {t: {segment: Segment}}}``; a re-published segment keeps the newest copy."""
    out: dict[int, dict[np.datetime64, dict[int, Segment]]] = defaultdict(lambda: defaultdict(dict))
    for s in segments:
        old = out[s.band][s.t].get(s.segment)
        if old is None or s.modified > old.modified:
            out[s.band][s.t][s.segment] = s
    return out


def day_prefixes(start: dt.date, end: dt.date) -> Iterator[str]:
    """Day directories ``AHI-L1b-FLDK/YYYY/MM/DD/`` from ``start`` through ``end``."""
    d = start
    while d <= end:
        yield f"{PRODUCT}{d:%Y/%m/%d}/"
        d += dt.timedelta(days=1)


def open_repo(storage: Any) -> icechunk.Repository:
    """Open or create a band store, authorised to read both Himawari buckets."""
    return common.open_virtual_repository(
        storage,
        virtual_buckets=[b.split("://", 1)[1] for b in SATELLITE_BUCKET.values()],
        manifest_split_size=SLOTS_PER_DAY,
    )


def _create_band(root: zarr.Group, satellite: str, band: int) -> None:
    hsd = _codec()
    grid = BAND_GRID[band]
    lines = grid // SEGMENTS
    angles = scan_angles(grid)
    common_attrs = {
        "grid_mapping": "himawari_imager_projection",
        "coordinates": "t y x",
    }
    root.attrs.update(
        {
            "title": f"{SATELLITE_NAME[satellite]} AHI full disk L1b band {band}",
            "source": f"{SATELLITE_BUCKET[satellite]}/{PRODUCT}",
            "satellite": SATELLITE_NAME[satellite],
            "band": band,
            "chunking": "one chunk per HSD segment file (whole .DAT.bz2 object)",
            "codec_package": "himawari-hsd-codec (zarr codec 'himawari_hsd')",
        }
    )
    t = root.create_array(
        "t",
        shape=(0,),
        chunks=(SLOTS_PER_DAY * 30,),
        dtype="int64",
        dimension_names=("t",),
        fill_value=0,
    )
    t.attrs.update(
        {
            "units": "seconds since 1970-01-01 00:00:00",
            "calendar": "proleptic_gregorian",
            "standard_name": "time",
            "long_name": "nominal start of the 10-minute full-disk observation",
        }
    )
    for name, values, attrs in (
        ("x", angles, {"standard_name": "projection_x_coordinate", "axis": "X"}),
        ("y", -angles, {"standard_name": "projection_y_coordinate", "axis": "Y"}),
    ):
        arr = root.create_array(name, shape=(grid,), dtype="float64", dimension_names=(name,))
        arr[:] = values
        arr.attrs.update({**attrs, "units": "rad", "long_name": f"fixed-grid scan angle ({name})"})
    proj = root.create_array("himawari_imager_projection", shape=(), dtype="int32")
    proj.attrs.update(
        {
            "grid_mapping_name": "geostationary",
            "perspective_point_height": _PERSPECTIVE_HEIGHT,
            "semi_major_axis": 6378137.0,
            "semi_minor_axis": 6356752.3,
            "longitude_of_projection_origin": _SUB_LON,
            "latitude_of_projection_origin": 0.0,
            "sweep_angle_axis": "y",
        }
    )
    shape, chunks = (0, grid, grid), (1, lines, grid)
    counts = root.create_array(
        "counts",
        shape=shape,
        chunks=chunks,
        dtype="uint16",
        fill_value=65535,
        compressors=[hsd.HimawariHsdCodec(output="counts")],
        dimension_names=("t", "y", "x"),
    )
    counts.attrs.update(
        {**common_attrs, "long_name": f"AHI band {band} digital counts", "units": "1"}
    )
    cal = root.create_array(
        calibrated_name(band),
        shape=shape,
        chunks=chunks,
        dtype="float32",
        fill_value=np.nan,
        compressors=[hsd.HimawariHsdCodec(output="calibrated")],
        dimension_names=("t", "y", "x"),
    )
    cal.attrs.update(
        {
            **common_attrs,
            "long_name": f"AHI band {band} "
            + ("reflectance factor" if band <= 6 else "brightness temperature"),
            "units": "%" if band <= 6 else "K",
            "comment": "calibrated on read from each segment file's block 5 (satpy-equivalent;"
            " visible bands use the updated coefficients); off-disk pixels with a valid count"
            " are not masked",
        }
    )


def _times(root: zarr.Group) -> np.ndarray:
    return (root["t"][:].astype("int64") * 10**9).astype("datetime64[ns]")


def last_time(repo: icechunk.Repository, branch: str = "main") -> np.datetime64 | None:
    """The newest committed ``t``, or None for an empty or new store."""
    import zarr

    try:
        root = zarr.open_group(repo.readonly_session(branch).store, mode="r")
        n = root["t"].shape[0]
    except (KeyError, FileNotFoundError, ValueError):
        return None
    if n == 0:
        return None
    return np.datetime64(int(root["t"][n - 1]) * 10**9, "ns")


def append_slots(
    session: icechunk.Session,
    satellite: str,
    band: int,
    slots: dict[np.datetime64, dict[int, Segment]],
) -> int:
    """Append ``slots`` (strictly after the store's last ``t``) to a band store's session.

    Returns the number of timesteps added; nothing is committed here.
    """
    import icechunk
    import zarr

    store = session.store
    try:
        root = zarr.open_group(store, mode="r+")
        root["counts"]
    except (KeyError, FileNotFoundError):
        root = zarr.open_group(store, mode="a")
        _create_band(root, satellite, band)
    existing = _times(root)
    times = sorted(t for t in slots if not existing.size or t > existing[-1])
    if not times:
        return 0
    start = existing.size
    n = len(times)
    root["t"].resize((start + n,))
    root["t"][start:] = np.array([np.datetime64(t, "s").astype("int64") for t in times])
    bucket = SATELLITE_BUCKET[satellite]
    specs = []
    for i, t in enumerate(times):
        for seg, s in slots[t].items():
            specs.append(
                icechunk.VirtualChunkSpec(
                    index=[start + i, seg - 1, 0],
                    location=f"{bucket}/{s.path}",
                    offset=0,
                    length=s.size,
                    last_updated_at_checksum=checksum_time(s.modified),
                )
            )
    for name in ("counts", calibrated_name(band)):
        arr = root[name]
        arr.resize((start + n, *arr.shape[1:]))
        failed = store.set_virtual_refs(name, specs, validate_containers=True)
        if failed:
            raise RuntimeError(f"{name}: {bucket} is not a virtual chunk container of the store")
    return n


def ready_slots(
    slots: dict[np.datetime64, dict[int, Segment]],
    *,
    after: np.datetime64 | None,
    now: dt.datetime,
    grace: dt.timedelta = DEFAULT_COMPLETE_GRACE,
) -> dict[np.datetime64, dict[int, Segment]]:
    """The slots to write now: in order, stopping at the first one still filling in.

    A slot is ready when all ten segments are listed, or once it is ``grace`` past nominal.
    Writing stops before a slot that is neither, since a later write would put it behind the
    append point for good.
    """
    out = {}
    for t in sorted(slots):
        if after is not None and t <= after:
            continue
        complete = len(slots[t]) == SEGMENTS
        overdue = now - t.astype("datetime64[us]").astype(dt.datetime) >= grace
        if not (complete or overdue):
            break
        out[t] = slots[t]
    return out


def ingest(
    satellite: str,
    bands: Iterable[int],
    prefixes: Iterable[str],
    *,
    repo_for_band,
    now: dt.datetime | None = None,
    grace: dt.timedelta = DEFAULT_COMPLETE_GRACE,
    store: Any = None,
) -> dict[int, dict[str, Any]]:
    """List ``prefixes`` and append every ready slot to each band's store, one commit each.

    ``prefixes`` are day or slot directories, oldest first. ``repo_for_band(band)`` opens a
    band's repository. The listing is shared by every band.
    """
    now = now or dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    store = store or common.make_store(SATELLITE_BUCKET[satellite])
    bands = list(bands)
    segments: list[Segment] = []
    for prefix in prefixes:
        segments += [s for s in list_segments(store, satellite, prefix) if s.band in bands]
    grouped = slots_by_band(segments)
    summary: dict[int, dict[str, Any]] = {}
    for band in bands:
        repo = repo_for_band(band)
        last = last_time(repo)
        todo = ready_slots(grouped.get(band, {}), after=last, now=now, grace=grace)
        entry: dict[str, Any] = {"appended": 0, "last": None if last is None else str(last)}
        if todo:
            session = repo.writable_session("main")
            n = append_slots(session, satellite, band, todo)
            if n:
                last_t = max(todo)
                partial = sum(1 for v in todo.values() if len(v) < SEGMENTS)
                session.commit(
                    f"{SATELLITE_NAME[satellite]} AHI FLDK B{band:02d}: {n} slot(s) "
                    f"{min(todo)} .. {last_t}" + (f" ({partial} partial)" if partial else "")
                )
                entry.update(appended=n, last=str(last_t))
                if partial:
                    entry["partial"] = partial
        summary[band] = entry
        logger.info(f"B{band:02d}: {entry}")
    return summary


def latest_prefixes(
    after: np.datetime64 | None, now: dt.datetime, lookback: dt.timedelta
) -> list[str]:
    """Slot directories from the later of ``after`` and ``now - lookback`` through ``now``."""
    start = now - lookback
    if after is not None:
        start = max(start, after.astype("datetime64[us]").astype(dt.datetime) + SLOT)
    start = start.replace(minute=start.minute - start.minute % 10, second=0, microsecond=0)
    out = []
    while start <= now:
        out.append(f"{PRODUCT}{start:%Y/%m/%d/%H%M}/")
        start += SLOT
    return out


def _parse_bands(values: list[str]) -> list[int]:
    if values == ["all"]:
        return list(BANDS)
    bands = sorted({int(v.upper().lstrip("B")) for raw in values for v in raw.split(",") if v})
    bad = [b for b in bands if b not in BANDS]
    if bad:
        raise SystemExit(f"unknown band(s) {bad}")
    return bands


def main(argv: list[str] | None = None) -> None:
    """Command line: a date range, or ``--append-latest`` for the live mode."""
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--satellite", choices=sorted(SATELLITE_BUCKET), default="himawari9")
    p.add_argument("--bands", nargs="+", default=["all"])
    p.add_argument("--start", type=dt.date.fromisoformat)
    p.add_argument("--end", type=dt.date.fromisoformat)
    p.add_argument("--append-latest", action="store_true")
    p.add_argument("--lookback-minutes", type=float, default=180)
    p.add_argument("--root", default=STORE_ROOT, help="store prefix root")
    args = p.parse_args(argv)
    bands = _parse_bands(args.bands)
    cfg = get_config()

    def repo_for_band(band: int):
        return open_repo(cfg.icechunk_storage(store_prefix(args.satellite, band, args.root)))

    if args.append_latest:
        now = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
        lookback = dt.timedelta(minutes=args.lookback_minutes)
        lasts = [last_time(repo_for_band(b)) for b in bands]
        known = [t for t in lasts if t is not None]
        after = min(known) if len(known) == len(lasts) else None
        summary = ingest(
            args.satellite,
            bands,
            latest_prefixes(after, now, lookback),
            repo_for_band=repo_for_band,
            now=now,
        )
    else:
        if args.start is None:
            raise SystemExit("--start is required without --append-latest")
        end = args.end or args.start
        summary = {}
        d = args.start
        while d <= end:
            summary = ingest(args.satellite, bands, day_prefixes(d, d), repo_for_band=repo_for_band)
            d += dt.timedelta(days=1)
    print(
        json.dumps(
            {"satellite": args.satellite, "bands": {f"B{b:02d}": v for b, v in summary.items()}}
        )
    )


if __name__ == "__main__":
    main()
