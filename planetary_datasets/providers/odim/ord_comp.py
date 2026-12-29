"""EUMETNET OPERA composites from the ORD archive, referenced in place.

Source: the OPERA Radar Data hub (ORD) archive, ``openradar-archive`` on CloudFerro
(``https://s3.waw3-1.cloudferro.com``, anonymous), CC BY 4.0. Composites are ODIM_H5
``COMP`` objects under ``YYYY/MM/DD/OPERA/COMP/OPERA@YYYYMMDDTHHMM@0@<PRODUCT>.h5`` on a
Lambert azimuthal equal-area grid, float64 in deflated chunks, in two layouts:

- ``H5rad 2.0`` (2013 to 2024): ``DBZH_QIND``, ``QIND_RATE`` and ``ACRR_QIND`` every 15
  minutes on a 2 km grid, the field in ``dataset1`` (quantity in ``dataset1/what``) and its
  quality index ``QIND`` in ``dataset2``.
- ``H5rad 2.4`` (from 2024-07): ``DBZH`` every 5 minutes on a 1 km grid, ``RATE`` and
  ``ACRR`` every 15 minutes on a 2 km grid, quality in ``dataset1/data1/quality1``.

The GeoTIFF copies next to them are not referenced.

Store: ``bkr/precipradar/ord/opera_comp.icechunk``, one group per quantity and layout:

    /<QUANTITY>[_vN]/
        data, quality         (time, y, x) float64, the source's chunks and deflate
        data_scale,           (time, 4) gain, offset, nodata, undetect (NaN if absent)
        quality_scale
        time                  (time,) int64 seconds, nominal time (key and ``what/``)
        start_time, end_time  (time,) int64 seconds, the field's ``what/``
        nodes                 (time,) str, the radars in the composite (``how/nodes``)
        x, y                  coordinates in metres in ``projdef`` (cell centres)
    /volumes/, /late/         every file considered, and files that arrived late
    /skipped/                 every file left out, and why

A group's ``layout`` holds the ODIM version, grid, ``projdef``, the projected upper-left
corner and the codecs, so a change in any of them starts a ``_vN`` group: one time axis
never mixes product versions or grids. A file whose key time or quantity differs from its
``what/`` is recorded as a problem and not referenced.

References carry the object's last-modified time; a source object modified after it was
indexed refuses to read (checked live against CloudFerro on 2026-12-29: Icechunk's HTTP
reader raised "the checksum of the object owning the virtual chunk has changed").

The existing materialised ``opera_*`` stores are kept; this store only references.
Forward stores start at :data:`FORWARD_START`. Measured on 2025-06-15: about 450 references
and 12 KB of store per composite file (about 6 MB a day), one commit per settled UTC day.

Attribution: "Contains EUMETNET OPERA radar data (ORD), CC BY 4.0".
"""

from __future__ import annotations

import argparse
import datetime as dt
import io
import json
import re
import resource
import sys
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass

import numpy as np
import pandas as pd
from loguru import logger

from planetary_datasets.providers.nexrad import ledger
from planetary_datasets.providers.odim import pvol

ENDPOINT = "https://s3.waw3-1.cloudferro.com"
BUCKET = "openradar-archive"
SOURCE = f"{ENDPOINT}/{BUCKET}/"
STORE = "bkr/precipradar/ord/opera_comp.icechunk"
SPLIT = 288
LICENSE = "CC-BY-4.0"
ATTRIBUTION = "Contains EUMETNET OPERA radar data (ORD), CC BY 4.0"
#: How a reader pays for the references, recorded in the store attributes.
READ_COST = (
    "one range GET per source chunk: about 30 per DBZH field and about 500 per RATE or "
    "ACRR field (the source's own HDF5 chunking), over HTTPS from CloudFerro"
)
FORWARD_START = pd.Timestamp("2027-01-01T00:00:00")
FORWARD_SETTLE = dt.timedelta(hours=1)
FORWARD_START_DAYS = 2
#: The backfill's recorded start: the archive's first composites are from 2012-09-04.
BACKFILL_START = pd.Timestamp("2012-09-01T00:00:00")
#: Referenced files read back after each backfilled month.
BACKFILL_SAMPLE = 5
KEY = re.compile(
    r"^(\d{4})/(\d{2})/(\d{2})/OPERA/COMP/OPERA@(\d{8}T\d{4})@0@([A-Z]+(?:_[A-Z]+)*)\.h5$"
)
QUALITY = "QIND"
#: The composite products ORD publishes (ODIM 2.4 names, then the ODIM 2.0 ones); listing
#: leaves any other product unread.
PRODUCTS = frozenset({"DBZH", "RATE", "ACRR", "DBZH_QIND", "QIND_RATE", "ACRR_QIND"})
#: How the store's checksum refusal was verified, recorded in the store attributes.
CHECKSUM = (
    "each reference carries the object's last-modified time + 1 s; Icechunk's HTTP reader "
    "refuses a newer object (verified live against CloudFerro on 2026-12-29)"
)


@dataclass
class CompositeIndex:
    """One ODIM_H5 composite file."""

    product: str
    version: str
    nominal: int
    start: int
    end: int
    nodes: str
    grid: dict
    layers: dict[str, pvol.QuantityIndex]
    paths: dict[str, str]

    @property
    def layout(self) -> dict:
        """The group ``layout`` attribute this composite needs."""
        return {**self.grid, "layers": {name: q.spec for name, q in self.layers.items()}}


def parse_key(key: str) -> tuple[pd.Timestamp, str] | None:
    """The nominal time and product (as named in the key) of a composite, or None."""
    match = KEY.fullmatch(key)
    if not match or match[4][:8] != "".join(match.group(1, 2, 3)):
        return None
    return pd.Timestamp(dt.datetime.strptime(match[4], "%Y%m%dT%H%M")), match[5]


def key_quantity(product: str) -> str | None:
    """The field a key's product names, without its quality index: ``QIND_RATE`` is RATE."""
    fields = [name for name in product.split("_") if name != QUALITY]
    return fields[0] if len(fields) == 1 else None


def _upper_left(projdef: str, where) -> tuple[float, float]:
    """The projected outer corner of the upper-left cell, from ``where/UL_lon, UL_lat``."""
    import pyproj

    if "UL_lon" not in where or "UL_lat" not in where:
        raise pvol.VolumeError("where/ has no UL_lon, UL_lat")
    try:
        crs = pyproj.CRS.from_proj4(projdef)
    except pyproj.exceptions.CRSError as exc:
        raise pvol.VolumeError(f"projdef {projdef!r}: {exc}") from exc
    to_grid = pyproj.Transformer.from_crs("EPSG:4326", crs, always_xy=True)
    x, y = to_grid.transform(float(where["UL_lon"]), float(where["UL_lat"]))
    if not (np.isfinite(x) and np.isfinite(y)):
        raise pvol.VolumeError("UL_lon, UL_lat do not project")
    return float(x), float(y)


def _snap(value: float, scale: float) -> float:
    """``value`` to a tenth of a cell, so float noise in the corners never splits a group."""
    step = scale / 10
    return float(round(value / step) * step) + 0.0


def _field_quantity(h5, name: str) -> str:
    """A dataset's quantity: ``data1/what`` (ODIM 2.4) over ``what`` (ODIM 2.0)."""
    for path in (f"{name}/data1/what", f"{name}/what"):
        if path in h5 and "quantity" in h5[path].attrs:
            return pvol._text(h5[path].attrs["quantity"])
    raise pvol.VolumeError(f"{name} has no quantity")


def _attrs(h5, *paths) -> dict:
    """ODIM attributes, a lower level overriding a higher one."""
    out = {}
    for path in paths:
        if path in h5:
            out.update(h5[path].attrs)
    return out


def index_composite(raw: bytes) -> CompositeIndex:
    """Index an ODIM_H5 composite held in memory, in either ORD layout.

    Raises:
        pvol.VolumeError: Not a composite, or storage this module cannot reference.
    """
    import h5py

    with h5py.File(io.BytesIO(raw), "r") as h5:
        what, where = h5["what"].attrs, h5["where"].attrs
        if pvol._text(what.get("object", b"")) != "COMP":
            raise pvol.VolumeError(f"object {pvol._text(what.get('object', b''))!r} is not COMP")
        names = sorted(k for k in h5 if re.fullmatch(r"dataset\d+", k))
        quantities = {name: _field_quantity(h5, name) for name in names}
        fields = [name for name, q in quantities.items() if q != QUALITY]
        indices = [name for name, q in quantities.items() if q == QUALITY]
        if len(fields) != 1 or len(indices) > 1:
            raise pvol.VolumeError(f"datasets {quantities}, expected one field and its QIND")
        field = fields[0]
        paths = {"data": f"{field}/data1"}
        if f"{field}/data1/quality1/data" in h5:
            if indices:
                raise pvol.VolumeError("both a quality1 and a QIND dataset")
            paths["quality"] = f"{field}/data1/quality1"
        elif indices:
            paths["quality"] = f"{indices[0]}/data1"
        layers = {}
        for name, path in paths.items():
            if f"{path}/data" not in h5:
                raise pvol.VolumeError(f"no {path}/data")
            owner = path.split("/")[0]
            attrs = _attrs(h5, f"{owner}/what", f"{path}/what")
            scale = tuple(float(attrs.get(f, np.nan)) for f in pvol.SCALE_FIELDS)
            layers[name] = pvol._quantity(h5[f"{path}/data"], scale, len(raw))
        dwhat = h5[f"{field}/what"].attrs
        projdef = pvol._text(where["projdef"])
        xscale, yscale = float(where["xscale"]), float(where["yscale"])
        ul_x, ul_y = _upper_left(projdef, where)
        grid = {
            "odim_version": pvol._text(what.get("version", b"")),
            "xsize": int(where["xsize"]),
            "ysize": int(where["ysize"]),
            "xscale": xscale,
            "yscale": yscale,
            "projdef": projdef,
            "ul_x": _snap(ul_x, xscale),
            "ul_y": _snap(ul_y, yscale),
            "product": pvol._text(dwhat.get("product", b"")),
            "paths": paths,
        }
        if h5[f"{paths['data']}/data"].shape != (grid["ysize"], grid["xsize"]):
            raise pvol.VolumeError("data shape differs from xsize/ysize")
        how = h5["how"].attrs if "how" in h5 else {}
        return CompositeIndex(
            product=quantities[field],
            version=grid["odim_version"],
            nominal=pvol._odim_seconds(what["date"], what["time"]),
            start=pvol._odim_seconds(dwhat["startdate"], dwhat["starttime"]),
            end=pvol._odim_seconds(dwhat["enddate"], dwhat["endtime"]),
            nodes=pvol._text(how.get("nodes", b"")),
            grid=grid,
            layers=layers,
            paths=paths,
        )


def key_problem(row, index: CompositeIndex) -> str:
    """Why a file's ``what/`` disagrees with its key, or "" if it agrees."""
    parsed = parse_key(row.key)
    if parsed is None:
        return "key is not an ORD composite key"
    if index.nominal != pvol._seconds(parsed[0]):
        stamp = dt.datetime.fromtimestamp(index.nominal, dt.timezone.utc)
        return f"what/date, time {stamp:%Y-%m-%dT%H:%M:%S} differs from the key"
    if key_quantity(parsed[1]) != index.product:
        return f"quantity {index.product} differs from the key's {parsed[1]}"
    return ""


def index_row(row, store, fetcher: Callable) -> pvol.Indexed:
    """Read and index one listed composite; see :func:`pvol.index_row`.

    Raises:
        pvol.ReadError: The read failed or was short; nothing is recorded for it.
    """
    return pvol.index_row(row, store, fetcher, index=index_composite)


def _create_group(root, name: str, layout: dict):
    group = root.create_group(name)
    ysize, xsize = layout["ysize"], layout["xsize"]
    for array, dtype, unit in (
        ("time", "int64", "seconds since 1970-01-01"),
        ("start_time", "int64", "seconds since 1970-01-01"),
        ("end_time", "int64", "seconds since 1970-01-01"),
    ):
        created = group.create_array(
            array, shape=(0,), chunks=(pvol.TIME_CHUNK,), dtype=dtype, dimension_names=("time",)
        )
        created.attrs["units"] = unit
    group.create_array(
        "nodes", shape=(0,), chunks=(pvol.TIME_CHUNK,), dtype=str, dimension_names=("time",)
    )
    x = group.create_array("x", shape=(xsize,), dtype="float64", dimension_names=("x",))
    x[:] = layout["ul_x"] + (np.arange(xsize) + 0.5) * layout["xscale"]
    y = group.create_array("y", shape=(ysize,), dtype="float64", dimension_names=("y",))
    y[:] = layout["ul_y"] - (np.arange(ysize) + 0.5) * layout["yscale"]
    for coordinate in (x, y):
        coordinate.attrs["units"] = "metres"
    for layer, spec in layout["layers"].items():
        serializer, compressors = pvol._codecs(spec)
        codes = group.create_array(
            layer,
            shape=(0, ysize, xsize),
            chunks=(1, *spec["chunks"]),
            dtype=spec["dtype"],
            serializer=serializer,
            compressors=compressors,
            fill_value=spec["fill_value"],
            dimension_names=("time", "y", "x"),
        )
        codes.attrs["coordinates"] = "time y x"
        scale = group.create_array(
            f"{layer}_scale",
            shape=(0, len(pvol.SCALE_FIELDS)),
            chunks=(pvol.TIME_CHUNK, len(pvol.SCALE_FIELDS)),
            dtype="float64",
            fill_value=np.nan,
            dimension_names=("time", "scale"),
        )
        scale.attrs["fields"] = list(pvol.SCALE_FIELDS)
    group.attrs["layout"] = layout
    return group


def _group_for(root, base: str, layout: dict, planned: dict) -> str | None:
    for n in range(1, pvol.MAX_VARIANTS + 1):
        name = base if n == 1 else f"{base}_v{n}"
        held = planned[name][0] if name in planned else None
        if held is None and name in root:
            held = dict(root[name].attrs["layout"])
        if held is None or held == layout:
            return name
    return None


def write_batch(
    repo, batch: Sequence[pvol.Indexed], source: str, message: str, start=None, now=None
) -> dict:
    """Append one batch of indexed composites, after the store's newest, in one commit.

    Raises:
        ValueError: ``start`` does not match the store, or a row is not after the newest.
        icechunk.ConflictError: Another writer committed first; nothing is written.
    """
    import icechunk
    import zarr

    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="a")
    if start is not None:
        root.attrs["start"] = pvol.refuse_start(root, start)
    last = pvol.last_volume(repo)
    floor = last if last else (-(2**62), "")
    planned: dict[str, tuple[dict, list]] = {}
    rows: dict[str, list] = {c: [] for c in pvol.VOLUME_ARRAYS}
    for item in batch:
        row = item.row
        here = (pvol._seconds(row.time), row.key)
        if here <= floor:
            raise ValueError(f"{row.key} is not after the store's newest file")
        floor = here
        problem, placed = item.problem, 0
        if item.index is not None:
            index = item.index
            name = _group_for(root, index.product, index.layout, planned)
            newest = _newest(root, name, planned) if name else None
            if key_problem(row, index):
                problem = key_problem(row, index)
            elif name is None:
                problem = f"more than {pvol.MAX_VARIANTS} layouts of {index.product}"
            elif here[0] <= newest:
                problem = f"{name}: not after the group's newest composite"
            else:
                planned.setdefault(name, (index.layout, []))[1].append(item)
                placed = 1
        rows["time"].append(here[0])
        rows["key"].append(row.key)
        rows["size"].append(int(row.size))
        rows["last_modified"].append(pvol._seconds(row.last_modified))
        rows["sweeps"].append(placed)
        rows["problem"].append(problem or "")
        rows["odim_version"].append(item.index.version if item.index else "")
    refs = 0
    for name, (layout, items) in planned.items():
        group = root[name] if name in root else _create_group(root, name, layout)
        refs += _append(icechunk, session, group, name, items, source)
    pvol._append(pvol._table(root, "volumes", pvol.VOLUME_ARRAYS), rows)
    pvol._log_skipped(root, rows, now)
    session.commit(message)
    return {
        "volumes": len(batch),
        "referenced": sum(rows["sweeps"]),
        "sweeps": sum(rows["sweeps"]),
        "refs": refs,
        "groups": len(planned),
    }


def _newest(root, name: str, planned: dict) -> int:
    if name in planned and planned[name][1]:
        return pvol._seconds(planned[name][1][-1].row.time)
    if name not in root or not root[name]["time"].shape[0]:
        return -(2**62)
    return int(root[name]["time"][-1])


def _append(icechunk, session, group, name: str, items: list, source: str) -> int:
    count, added = group["time"].shape[0], len(items)
    columns = {
        "time": [pvol._seconds(i.row.time) for i in items],
        "start_time": [i.index.start for i in items],
        "end_time": [i.index.end for i in items],
        "nodes": [i.index.nodes for i in items],
    }
    for column, values in columns.items():
        group[column].resize((count + added,))
        data = np.asarray(values)
        group[column][count:] = data if data.dtype.kind in "OTU" else data.astype("int64")
    total = 0
    for layer in group.attrs["layout"]["layers"]:
        codes, scale = group[layer], group[f"{layer}_scale"]
        codes.resize((count + added, *codes.shape[1:]))
        scale.resize((count + added, len(pvol.SCALE_FIELDS)))
        scales = np.full((added, len(pvol.SCALE_FIELDS)), np.nan)
        specs = []
        for i, item in enumerate(items):
            held = item.index.layers.get(layer)
            if held is None:
                continue
            scales[i] = held.scale
            checksum = pd.Timestamp(item.row.last_modified).tz_localize(
                "UTC"
            ).to_pydatetime() + dt.timedelta(seconds=1)
            specs.extend(
                icechunk.VirtualChunkSpec(
                    index=[count + i, row, col],
                    location=f"{source}{item.row.key}",
                    offset=offset,
                    length=length,
                    last_updated_at_checksum=checksum,
                )
                for row, col, offset, length in held.refs
            )
        scale[count:] = scales
        if specs:
            failed = session.store.set_virtual_refs(
                f"{name}/{layer}", specs, validate_containers=True
            )
            if failed:
                raise RuntimeError(f"{name}/{layer}: {source} is not a container of the store")
        total += len(specs)
    return total


def open_repo(config=None, create: bool = True):
    """Open (or create) the composite store with its anonymous HTTPS container."""
    from planetary_datasets.providers.virtualized.virtual_repo import open_virtual_repo

    return open_virtual_repo(
        STORE,
        virtual_buckets=SOURCE,
        split_size=SPLIT,
        split_dim="time",
        config=config,
        create=create,
    )


def source_store():
    """The anonymous obstore client of the ORD bucket, with a generic User-Agent."""
    from obstore.store import S3Store

    return S3Store(
        BUCKET,
        endpoint=ENDPOINT,
        region="waw3-1",
        skip_signature=True,
        virtual_hosted_style_request=False,
        client_options={"user_agent": ledger.USER_AGENT, "timeout": dt.timedelta(seconds=120)},
        retry_config={
            "max_retries": 8,
            "backoff": {
                "init_backoff": dt.timedelta(seconds=1),
                "max_backoff": dt.timedelta(seconds=60),
                "base": 2,
            },
            "retry_timeout": dt.timedelta(minutes=5),
        },
    )


def fetch(key: str, store) -> bytes:
    """One object of the bucket, retried."""
    import obstore

    return ledger.with_retries(lambda: bytes(obstore.get(store, key).bytes()))


def list_days(days, store=None) -> pd.DataFrame:
    """The composite objects under the given day prefixes, ordered by time and key."""
    import obstore

    store = store if store is not None else source_store()
    rows = []
    for day in days:
        prefix = f"{day:%Y/%m/%d}/OPERA/COMP/"

        def once(prefix=prefix):
            return [o for batch in obstore.list(store, prefix=prefix) for o in batch]

        stray = 0
        for obj in ledger.with_retries(once):
            parsed = parse_key(obj["path"])
            if parsed is None:
                continue
            if parsed[1] not in PRODUCTS:
                stray += 1
                continue
            modified = pd.Timestamp(obj["last_modified"]).tz_convert("UTC").tz_localize(None)
            rows.append(
                {
                    "key": obj["path"],
                    "time": parsed[0],
                    "size": int(obj["size"]),
                    "last_modified": modified.floor("s"),
                }
            )
        if stray:
            logger.info(f"{prefix}: {stray} composites of other products not listed")
    frame = pd.DataFrame(rows, columns=["key", "time", "size", "last_modified"])
    return frame.sort_values(["time", "key"]).reset_index(drop=True)


def _set_attribution(repo, source: str | None = None) -> None:
    import zarr

    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="a")
    wanted = {
        "license": LICENSE,
        "attribution": ATTRIBUTION,
        "source": source or SOURCE,
        "read_cost": READ_COST,
        "checksum": CHECKSUM,
    }
    if all(root.attrs.get(k) == v for k, v in wanted.items()):
        return
    root.attrs.update(wanted)
    session.commit("ORD attribution")


def ingest(
    rows,
    repo,
    store,
    fetcher: Callable = fetch,
    start=None,
    workers: int = 4,
    now=None,
    retry_problems: bool = False,
    retry_read_failed: bool = False,
    source: str | None = None,
):
    """Index composite rows after the store's newest, one commit per UTC day.

    ``retry_problems`` and ``retry_read_failed`` read listed files recorded with a problem,
    or skipped after repeated failed reads, again (:func:`pvol.retry_problem_rows`).
    """
    source = source or SOURCE
    out = pvol.ingest_rows(
        rows,
        repo,
        source,
        store,
        fetcher,
        start=start,
        batch_volumes=None,
        workers=workers,
        now=now,
        indexer=index_row,
        writer=write_batch,
        retry_problems=retry_problems,
        retry_read_failed=retry_read_failed,
    )
    _set_attribution(repo, source)
    return out


def forward(
    repo=None,
    now: dt.datetime | None = None,
    store=None,
    lister: Callable = list_days,
    fetcher: Callable = fetch,
    start=None,
    workers: int = 4,
) -> dict:
    """Reference the settled UTC days after the store's newest composite, a commit a day.

    ``start`` defaults to the store's recorded start (the backfill's
    :data:`BACKFILL_START`), or :data:`FORWARD_START` for a new store. A run with nothing
    new to ingest returns before any commit. Otherwise the store's writer is claimed as
    ``forward`` (:func:`pvol.claim_writer`) and kept between runs, so only the first run
    commits the claim and the backfill cannot start while forward owns the store.

    Raises:
        ValueError: The store records another start, or holds files and records none.
        pvol.WriterError: Another writer (the backfill) holds the store.
    """
    import zarr
    from zarr.errors import GroupNotFoundError

    now = now or dt.datetime.now(dt.timezone.utc)
    today = now.date()
    repo = repo or open_repo()
    if start is None:
        start = store_start(repo) or FORWARD_START
    start = pd.Timestamp(start)
    start = start.tz_convert(None) if start.tz is not None else start
    try:
        root = zarr.open_group(repo.readonly_session("main").store, mode="r")
        pvol.refuse_start(root, start)
        held = root.attrs.get("writer")
    except GroupNotFoundError:
        held = None
    if held and held != "forward":
        logger.info(f"waiting for writer claim: the store's writer is {held!r}")
        raise pvol.WriterError(f"the store's writer is {held!r}, not 'forward'")
    empty = {"volumes": 0, "referenced": 0, "sweeps": 0, "refs": 0, "late": 0}
    store = store if store is not None else source_store()
    rows = _forward_rows(repo, now, today, store, lister, start)
    if not len(rows):
        return {**empty, "before_start": 0}
    pvol.claim_writer(repo, "forward")
    return ingest(rows, repo, store, fetcher, start=start, workers=workers, now=now)


def _forward_rows(repo, now, today, store, lister, start) -> pd.DataFrame:
    """The settled listed rows a forward run has to consider: none if nothing is new."""
    last = pvol.last_volume(repo)
    if last is None:
        first = max(today - dt.timedelta(days=FORWARD_START_DAYS), pd.Timestamp(start).date())
    else:
        first = dt.datetime.fromtimestamp(last[0], dt.timezone.utc).date()
    if first > today:
        return pd.DataFrame(columns=["key", "time", "size", "last_modified"])
    days = [first + dt.timedelta(days=i) for i in range((today - first).days + 1)]
    rows = lister(days, store)
    settled = pd.Timestamp(now - FORWARD_SETTLE).tz_convert("UTC").tz_localize(None)
    rows = rows[rows["time"] < settled.floor("D")]
    table = pvol.skipped(repo)
    done = pvol._held_keys(repo) | set(
        table[table["kind"].isin(["read_failed", "before_start"])]["key"]
    )
    return rows if (~rows["key"].isin(done)).any() else rows.iloc[:0]


def _max_rss_mb() -> int:
    """Peak resident memory in MB: ``ru_maxrss`` is bytes on macOS, KB on Linux."""
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return int(peak // 2**20 if sys.platform == "darwin" else peak // 2**10)


def store_start(repo):
    """The start a store records, or None for a new store or one without a start."""
    import zarr
    from zarr.errors import GroupNotFoundError

    try:
        root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except GroupNotFoundError:
        return None
    return root.attrs.get("start") or None


def _backfill_month(repo, store, first, month_end, start, lister, fetcher, workers) -> dict:
    began, cpu = time.time(), time.process_time()
    days = pd.date_range(first, month_end - pd.Timedelta("1ns"), freq="D").date
    rows = lister(days, store)
    rows = rows[(rows["time"] >= start) & (rows["time"] < month_end)]
    out, back, skips = {}, {}, {}
    if len(rows):
        out = ingest(rows, repo, store, fetcher, start=start, workers=workers)
        left_out = set(pvol.skipped(repo)["key"]) | set(pvol.late_volumes(repo)["key"])
        held = rows[~rows["key"].isin(left_out)]
        sample = held.sample(min(BACKFILL_SAMPLE, len(held)), random_state=len(held))
        back = readback(repo, sample, store, fetcher) if len(sample) else {}
        skips = pvol.skip_counts(repo)
    return {
        "first": str(first.date()),
        "end": str(month_end.date()),
        "listed": len(rows),
        **{k: v for k, v in out.items() if not isinstance(v, dict)},
        "skips": skips,
        "readback_files": back.get("files", 0),
        "readback_layers": back.get("layers", 0),
        "mismatches": back.get("mismatches", [])[:20],
        "wall_s": round(time.time() - began, 1),
        "cpu_s": round(time.process_time() - cpu, 1),
        "maxrss_mb": _max_rss_mb(),
    }


def backfill(
    repo=None,
    store=None,
    log_path=None,
    lister: Callable = list_days,
    fetcher: Callable = fetch,
    start=BACKFILL_START,
    end=FORWARD_START,
    clock: Callable | None = None,
    sleep: Callable = time.sleep,
    workers: int = 4,
) -> list[dict]:
    """Reference the archive from ``start`` up to ``end``, a month listed at a time.

    One writer, a commit per UTC day. Resumes on the day of the store's newest composite.
    After each month :data:`BACKFILL_SAMPLE` referenced files are read back and a line is
    appended to ``log_path`` (JSON lines). Only days that ended :data:`FORWARD_SETTLE` ago
    are indexed; once caught up it waits an hour at a time, and it returns when it reaches
    ``end``, where :func:`forward` (which defaults to the store's recorded start) takes
    over. The store's writer is claimed as ``backfill`` (kept across restarts, so a crashed
    backfill still holds it) and released only when the backfill reaches ``end``.

    Raises:
        ValueError: The store records another start.
        pvol.WriterError: Another writer (forward) holds the store.
    """
    repo = repo or open_repo()
    pvol.claim_writer(repo, "backfill")
    lines = _backfill(repo, store, log_path, lister, fetcher, start, end, clock, sleep, workers)
    pvol.release_writer(repo, "backfill")
    return lines


def _backfill(repo, store, log_path, lister, fetcher, start, end, clock, sleep, workers):
    store = store if store is not None else source_store()
    clock = clock or (lambda: dt.datetime.now(dt.timezone.utc))
    start, end = pd.Timestamp(start), pd.Timestamp(end)
    cursor, lines = start.floor("D"), []
    while True:
        settled = pd.Timestamp(clock() - FORWARD_SETTLE).tz_convert("UTC").tz_localize(None)
        limit = min(settled.floor("D"), end)
        last = pvol.last_volume(repo)
        newest = start.floor("D") if last is None else pd.Timestamp(last[0], unit="s").floor("D")
        first = max(newest, cursor)
        if first >= end:
            logger.info(f"backfill reached {end}")
            return lines
        if first >= limit:
            sleep(3600)
            continue
        month_end = min((first + pd.offsets.MonthBegin(1)).floor("D"), limit)
        line = _backfill_month(repo, store, first, month_end, start, lister, fetcher, workers)
        cursor = month_end
        lines.append(line)
        if log_path is not None:
            with open(log_path, "a") as f:
                f.write(json.dumps(line) + "\n")
        logger.info(f"backfill {line}")


def readback(repo, rows: pd.DataFrame, store, fetcher: Callable = fetch) -> dict:
    """Compare stored data, quality and scales of ``rows`` with h5py reads of the files."""
    import h5py
    import zarr

    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    mismatches, checked = [], 0
    for row in rows.itertuples(index=False):
        raw = fetcher(row.key, store)
        index = index_composite(raw)
        when = pvol._seconds(row.time)
        found = [
            (name, int(np.flatnonzero(root[name]["time"][:] == when)[0]))
            for name in root.group_keys()
            if name.split("_v")[0] == index.product and when in root[name]["time"][:]
        ]
        if len(found) != 1:
            mismatches.append(f"{row.key}: {len(found)} store composites")
            continue
        name, i = found[0]
        with h5py.File(io.BytesIO(raw), "r") as h5:
            for layer, path in index.paths.items():
                expected = h5[f"{path}/data"][:]
                got = root[name][layer][i]
                checked += 1
                if got.dtype != expected.dtype or not np.array_equal(got, expected, equal_nan=True):
                    mismatches.append(f"{row.key} {layer}: values differ")
                stored = root[name][f"{layer}_scale"][i]
                if not np.array_equal(stored, index.layers[layer].scale, equal_nan=True):
                    mismatches.append(f"{row.key} {layer}: scale differs")
    return {"files": len(rows), "layers": checked, "mismatches": mismatches}


def main(argv=None) -> None:
    """Index a time range of composites, then optionally read some back."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--start", help="first time, ISO (UTC)")
    parser.add_argument("--end", help="end (exclusive), ISO (UTC)")
    parser.add_argument(
        "--backfill",
        metavar="LOG",
        help="run :func:`backfill` from BACKFILL_START to FORWARD_START, logging to LOG",
    )
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--readback", type=int, default=0, help="files to compare")
    parser.add_argument(
        "--retry-problems", action="store_true", help="read files recorded with a problem again"
    )
    parser.add_argument(
        "--retry-read-failed",
        action="store_true",
        help="read files skipped after repeated failed reads again",
    )
    args = parser.parse_args(argv)
    if args.backfill:
        backfill(log_path=args.backfill, workers=args.workers)
        return
    if not (args.start and args.end):
        parser.error("--start and --end are required without --backfill")
    start, end = pd.Timestamp(args.start), pd.Timestamp(args.end)
    store, repo = source_store(), open_repo()
    days = pd.date_range(start.floor("D"), end - pd.Timedelta("1ns"), freq="D").date
    rows = list_days(days, store)
    rows = rows[(rows["time"] >= start) & (rows["time"] < end)]
    out = ingest(
        rows,
        repo,
        store,
        workers=args.workers,
        retry_problems=args.retry_problems,
        retry_read_failed=args.retry_read_failed,
    )
    logger.info(f"composites: {out}")
    if args.readback:
        sample = rows.sample(min(args.readback, len(rows)), random_state=0)
        result = readback(repo, sample, store)
        logger.info(
            f"readback {result['files']} files, {result['layers']} layers, "
            f"{len(result['mismatches'])} mismatches: {result['mismatches'][:20]}"
        )


if __name__ == "__main__":
    main()
