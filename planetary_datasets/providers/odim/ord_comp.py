"""EUMETNET OPERA composites from the ORD archive, referenced in place.

Source: the OPERA Radar Data hub (ORD) archive, ``openradar-archive`` on CloudFerro
(``https://s3.waw3-1.cloudferro.com``, anonymous), CC BY 4.0. Composites are ODIM_H5
``COMP`` objects under ``YYYY/MM/DD/OPERA/COMP/OPERA@YYYYMMDDTHHMM@0@<PRODUCT>.h5``:
``DBZH`` (maximum reflectivity, every 5 minutes), ``RATE`` and ``ACRR`` (every 15 minutes),
on a 3800 x 4400 1 km Lambert azimuthal equal-area grid, float64 in deflated chunks. The
GeoTIFF copies next to them are not referenced.

Store: ``bkr/precipradar/ord/opera_comp.icechunk``, one group per product:

    /<PRODUCT>[_vN]/
        data, quality         (time, y, x) float64, the source's chunks and deflate
        data_scale,           (time, 4) gain, offset, nodata, undetect (NaN if absent)
        quality_scale
        time                  (time,) int64 seconds, nominal time from the key
        start_time, end_time  (time,) int64 seconds, ``dataset1/what``
        nodes                 (time,) str, the radars in the composite (``how/nodes``)
        x, y                  coordinates in metres in ``projdef`` (cell centres)
    /volumes/, /late/         every file considered, and files that arrived late

The existing materialised ``opera_*`` stores are kept; this store only references.
Forward stores start at :data:`FORWARD_START`. Measured on 2025-06-15: about 450 references
and 12 KB of store per composite file (about 6 MB a day), one commit per settled UTC day.

Attribution: "Contains EUMETNET OPERA radar data (ORD), CC BY 4.0".
"""

from __future__ import annotations

import argparse
import datetime as dt
import io
import re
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
KEY = re.compile(r"^(\d{4})/(\d{2})/(\d{2})/OPERA/COMP/OPERA@(\d{8}T\d{4})@0@([A-Z]+)\.h5$")
LAYERS = {"data": "dataset1/data1", "quality": "dataset1/data1/quality1"}


@dataclass
class CompositeIndex:
    """One ODIM_H5 composite file."""

    product: str
    version: str
    start: int
    end: int
    nodes: str
    grid: dict
    layers: dict[str, pvol.QuantityIndex]

    @property
    def layout(self) -> dict:
        """The group ``layout`` attribute this composite needs."""
        return {**self.grid, "layers": {name: q.spec for name, q in self.layers.items()}}


def parse_key(key: str) -> tuple[pd.Timestamp, str] | None:
    """The nominal time and product of a composite key, or None if it is not one."""
    match = KEY.fullmatch(key)
    if not match or match[4][:8] != "".join(match.group(1, 2, 3)):
        return None
    return pd.Timestamp(dt.datetime.strptime(match[4], "%Y%m%dT%H%M")), match[5]


def index_composite(raw: bytes) -> CompositeIndex:
    """Index an ODIM_H5 composite held in memory.

    Raises:
        pvol.VolumeError: Not a composite, or storage this module cannot reference.
    """
    import h5py

    with h5py.File(io.BytesIO(raw), "r") as h5:
        what, where = h5["what"].attrs, h5["where"].attrs
        if pvol._text(what.get("object", b"")) != "COMP":
            raise pvol.VolumeError(f"object {pvol._text(what.get('object', b''))!r} is not COMP")
        names = [k for k in h5 if re.fullmatch(r"dataset\d+", k)]
        if names != ["dataset1"]:
            raise pvol.VolumeError(f"datasets {names}, expected only dataset1")
        dwhat = h5["dataset1/what"].attrs
        layers = {}
        for name, path in LAYERS.items():
            if path not in h5:
                continue
            attrs = h5[f"{path}/what"].attrs
            scale = tuple(float(attrs.get(f, np.nan)) for f in pvol.SCALE_FIELDS)
            layers[name] = pvol._quantity(h5[f"{path}/data"], scale, len(raw))
        if "data" not in layers:
            raise pvol.VolumeError("no dataset1/data1/data")
        product = pvol._text(h5["dataset1/data1/what"].attrs["quantity"])
        grid = {
            "xsize": int(where["xsize"]),
            "ysize": int(where["ysize"]),
            "xscale": float(where["xscale"]),
            "yscale": float(where["yscale"]),
            "projdef": pvol._text(where["projdef"]),
            "product": pvol._text(dwhat.get("product", b"")),
        }
        if h5["dataset1/data1/data"].shape != (grid["ysize"], grid["xsize"]):
            raise pvol.VolumeError("data shape differs from xsize/ysize")
        how = h5["how"].attrs if "how" in h5 else {}
        return CompositeIndex(
            product=product,
            version=pvol._text(what.get("version", b"")),
            start=pvol._odim_seconds(dwhat["startdate"], dwhat["starttime"]),
            end=pvol._odim_seconds(dwhat["enddate"], dwhat["endtime"]),
            nodes=pvol._text(how.get("nodes", b"")),
            grid=grid,
            layers=layers,
        )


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
    x[:] = (np.arange(xsize) + 0.5) * layout["xscale"]
    y = group.create_array("y", shape=(ysize,), dtype="float64", dimension_names=("y",))
    y[:] = -(np.arange(ysize) + 0.5) * layout["yscale"]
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
            if name is None:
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

        for obj in ledger.with_retries(once):
            parsed = parse_key(obj["path"])
            if parsed is None:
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
    frame = pd.DataFrame(rows, columns=["key", "time", "size", "last_modified"])
    return frame.sort_values(["time", "key"]).reset_index(drop=True)


def _set_attribution(repo) -> None:
    import zarr

    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="a")
    wanted = {
        "license": LICENSE,
        "attribution": ATTRIBUTION,
        "source": SOURCE,
        "read_cost": READ_COST,
    }
    if all(root.attrs.get(k) == v for k, v in wanted.items()):
        return
    root.attrs.update(wanted)
    session.commit("ORD attribution")


def ingest(rows, repo, store, fetcher: Callable = fetch, start=None, workers: int = 4, now=None):
    """Index composite rows after the store's newest, one commit per UTC day."""
    out = pvol.ingest_rows(
        rows,
        repo,
        SOURCE,
        store,
        fetcher,
        start=start,
        batch_volumes=None,
        workers=workers,
        now=now,
        indexer=index_row,
        writer=write_batch,
    )
    _set_attribution(repo)
    return out


def forward(
    repo=None,
    now: dt.datetime | None = None,
    store=None,
    lister: Callable = list_days,
    fetcher: Callable = fetch,
    start=FORWARD_START,
    workers: int = 4,
) -> dict:
    """Reference the settled UTC days after the store's newest composite, a commit a day.

    Raises:
        ValueError: The store records another start, or holds files and records none.
    """
    import zarr
    from zarr.errors import GroupNotFoundError

    now = now or dt.datetime.now(dt.timezone.utc)
    today = now.date()
    repo = repo or open_repo()
    try:
        pvol.refuse_start(zarr.open_group(repo.readonly_session("main").store, mode="r"), start)
    except GroupNotFoundError:
        pass
    last = pvol.last_volume(repo)
    if last is None:
        first = max(today - dt.timedelta(days=FORWARD_START_DAYS), pd.Timestamp(start).date())
    else:
        first = dt.datetime.fromtimestamp(last[0], dt.timezone.utc).date()
    if first > today:
        return {"volumes": 0, "referenced": 0, "sweeps": 0, "refs": 0, "late": 0, "before_start": 0}
    store = store if store is not None else source_store()
    days = [first + dt.timedelta(days=i) for i in range((today - first).days + 1)]
    rows = lister(days, store)
    settled = pd.Timestamp(now - FORWARD_SETTLE).tz_convert("UTC").tz_localize(None)
    rows = rows[rows["time"] < settled.floor("D")]
    return ingest(rows, repo, store, fetcher, start=start, workers=workers, now=now)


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
            for layer, path in LAYERS.items():
                if layer not in index.layers:
                    continue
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
    parser.add_argument("--start", required=True, help="first time, ISO (UTC)")
    parser.add_argument("--end", required=True, help="end (exclusive), ISO (UTC)")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--readback", type=int, default=0, help="files to compare")
    args = parser.parse_args(argv)
    start, end = pd.Timestamp(args.start), pd.Timestamp(args.end)
    store, repo = source_store(), open_repo()
    days = pd.date_range(start.floor("D"), end - pd.Timedelta("1ns"), freq="D").date
    rows = list_days(days, store)
    rows = rows[(rows["time"] >= start) & (rows["time"] < end)]
    logger.info(f"composites: {ingest(rows, repo, store, workers=args.workers)}")
    if args.readback:
        sample = rows.sample(min(args.readback, len(rows)), random_state=0)
        result = readback(repo, sample, store)
        logger.info(
            f"readback {result['files']} files, {result['layers']} layers, "
            f"{len(result['mismatches'])} mismatches: {result['mismatches'][:20]}"
        )


if __name__ == "__main__":
    main()
