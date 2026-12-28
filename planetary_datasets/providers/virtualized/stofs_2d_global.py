r"""NOAA STOFS-2D-Global (and its predecessor ESTOFS-Global) as virtual Icechunk stores.

Source: the anonymous NOAA Open Data Dissemination bucket ``s3://noaa-gestofs-pds`` (us-east-1).
STOFS-2D-Global is NOAA's ADCIRC global surge and tide model: four cycles a day (00, 06, 12 and
18z), each a 6 h nowcast and a 180 h forecast, on an unstructured triangular mesh of about 12.8
million nodes (80-120 m at the US coasts). Cycles sit under ``stofs_2d_glo.YYYYMMDD/`` from
2023-01-08, and those of its predecessor ESTOFS-Global under ``estofs.YYYYMMDD/`` from
2020-12-30 to 2023-01-12 (the two overlap for five days). The bucket keeps every cycle (it does
not rotate), so nothing is copied: each store holds Icechunk virtual references, by byte range,
to the native netCDF files.

Stores. One per mesh (:data:`VERSIONS`), under ``bkr/marine/``:

* ``estofs_global_v1``: 2020-12-30 to 2021-07-20, 8,063,409 nodes.
* ``estofs_global_v2``: 2021-07-21 to 2023-01-12, 8,452,486 nodes.
* ``stofs_2d_global_v1``: 2023-01-08 00z to 2024-05-14 06z, 12,784,991 nodes.
* ``stofs_2d_global_v2``: from 2024-05-14 12z, 12,785,004 nodes.

Inside a store, one group per native file kind (``fields_cwl``, ``fields_htp``,
``points_cwl_vel`` ...), named after the file (``stofs_2d_glo.tCCz.<kind>.nc``), and in it one
subgroup per source encoding (``e1``, ``e2`` ...). NOAA changes the files' format (netCDF-4 or
classic netCDF), compression, chunking, output count or station list from time to time while
the mesh stays; a Zarr array holds one encoding, so each run of cycles sharing one gets its
own subgroup. The kind group's ``encodings`` attribute lists them with the first cycle of each;
:func:`open_stofs_2d` joins them. In each subgroup:

* ``fields_*``: the mesh fields as ``(init_time, step, node)``, chunked as the source.
* ``fields_*_max*``: the per-cycle maxima (``zeta_max``, ``vel_max``, ``wind_max`` and their
  times) as ``(init_time, node)``.
* ``points_*``: the station series as ``(init_time, step, station)``, with the station table
  (``station_name``, ``station_x``, ``station_y``).

``step`` is the output index within a cycle (hourly for fields, 6-minutely for points), not a
lead time: ESTOFS writes its outputs at minutes past the hour that change from cycle to cycle.
``valid_time(init_time, step)`` holds every output's time as the file states it. No cycle is
dropped; a cycle missing one of its files is listed in the kind group's ``skipped_cycles``.

The mesh (``x``, ``y``, ``depth``, ``element`` and the boundary tables) is in the ``mesh``
group, referenced once from the version's first ``fields.cwl`` file. Nothing is regridded and
nothing is masked: dry nodes keep the source's -99999 where the source writes it.

Not referenced: the GRIB2 and SHEF products (regional regrids of the same fields) and the GFS
forcing files (``icec``, ``pressfc``, ``uvgrd10m``), which are not STOFS output.

Licence: NOAA NODD, "open to the public and can be used as desired"; NOAA requests attribution
and no implied endorsement. Cite: Office of Coast Survey; National Centers for Environmental
Prediction (2020). NOAA Global Surge and Tide Operational Forecast System 2-D
(STOFS-2D-Global). NOAA. https://doi.org/10.25923/ng4h-4b85

    python -m planetary_datasets.providers.virtualized.stofs_2d_global \
        --version stofs_2d_global_v2 --start 2026-12-01 --end 2026-12-27
"""

from __future__ import annotations

import argparse
import datetime
import json
import re
import warnings
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Iterable, Sequence

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.providers.virtualized.patmosx_cdr import _safe_attrs

BUCKET = "noaa-gestofs-pds"
REGION = "us-east-1"
CONTAINER = f"s3://{BUCKET}/"
CYCLES = ("00", "06", "12", "18")
#: Cycles per manifest split and per commit: one month of four cycles a day.
SPLIT_CYCLES = 124
#: Source request timeouts: a stalled range read fails and is retried rather than hanging.
CLIENT_OPTIONS = {"timeout": "120s", "connect_timeout": "20s"}
LICENSE = (
    "NOAA data disseminated through NODD are open to the public and can be used as desired; "
    "NOAA requests attribution and no implied endorsement"
)
CITATION = (
    "Office of Coast Survey; National Centers for Environmental Prediction (2020). NOAA Global "
    "Surge and Tide Operational Forecast System 2-D (STOFS-2D-Global). National Oceanic and "
    "Atmospheric Administration. https://doi.org/10.25923/ng4h-4b85"
)
#: Variables of the mesh, kept once in the ``mesh`` group rather than per cycle.
MESH_VARIABLES = frozenset(
    "x y depth element adcirc_mesh mesh nvell ibtype nbvv ibconn barht barsb barsp "
    "_nc4_non_coord_nvel _nc4_non_coord_max_nvell".split()
)
#: Station table of a points file, stored once per group and compared on every cycle.
STATION_VARIABLES = ("station_name", "x", "y")
#: Encoding of the time coordinates: whole seconds, so appends never round a cycle time.
TIME_ENCODING = {"units": "seconds since 1970-01-01T00:00:00", "dtype": "int64"}
#: Dimensions of the source whose sizes define a file's structure.
STRUCTURE_DIMS = ("node", "nfaces", "station", "time")


@dataclass(frozen=True)
class Version:
    """One product version: a store, the days it covers and the file kinds it references.

    Attributes:
        name: Version id, also the store name.
        prefix: Folder and file prefix in the bucket (``estofs`` or ``stofs_2d_glo``).
        first: First day of the version.
        last: Last day of the version, or None while it is current.
        first_cycle: First cycle (``"00"`` ... ``"18"``) of ``first`` in the version.
        last_cycle: Last cycle of ``last`` in the version.
        nodes: Mesh node count, checked on every ``fields`` file.
        kinds: File kinds referenced, each with the file names (the part between ``tCCz.``
            and ``.nc``) whose outputs make up one cycle, in time order. Most kinds are one
            file; ESTOFS splits its velocities into a nowcast and a forecast file.
        note: What distinguishes the version.
    """

    name: str
    prefix: str
    first: datetime.date
    last: datetime.date | None
    nodes: int
    kinds: tuple[tuple[str, tuple[str, ...]], ...]
    note: str
    first_cycle: str = CYCLES[0]
    last_cycle: str = CYCLES[-1]

    @property
    def kind_names(self) -> tuple[str, ...]:
        """The kinds, in order."""
        return tuple(kind for kind, _ in self.kinds)

    def segments(self, kind: str) -> tuple[str, ...]:
        """File names of one cycle of ``kind``, in time order."""
        return dict(self.kinds)[kind]

    @property
    def store_prefix(self) -> str:
        """Store location under the bucket."""
        return f"bkr/marine/{self.name}.icechunk"

    def holds(self, init: np.datetime64) -> bool:
        """Whether the cycle at ``init`` belongs to this version."""
        if init < init_time(self.first, self.first_cycle):
            return False
        return self.last is None or init <= init_time(self.last, self.last_cycle)

    def key(self, day: datetime.date, cycle: str, segment: str) -> str:
        """Object key of one file."""
        stamp = day.strftime("%Y%m%d")
        return f"{self.prefix}.{stamp}/{self.prefix}.t{cycle}z.{segment}.nc"


def single(*kinds: str) -> tuple[tuple[str, tuple[str, ...]], ...]:
    """Kinds that are one file a cycle each."""
    return tuple((kind, (kind,)) for kind in kinds)


#: File kinds of STOFS-2D-Global. Some start part-way through a version (the station
#: auto-validation series in 2023-02, the no-anomaly runs later).
STOFS_2D_KINDS = single(
    "fields.cwl",
    "fields.cwl.noanomaly",
    "fields.cwl.vel",
    "fields.htp",
    "fields.swl",
    "fields.cwl.maxele",
    "fields.cwl.maxele.noanomaly",
    "fields.cwl.maxvel",
    "fields.cwl.maxwvel",
    "points.cwl",
    "points.cwl.noanomaly",
    "points.cwl.vel",
    "points.htp",
    "points.swl",
    "points.autoval.cwl",
)

VERSIONS: tuple[Version, ...] = (
    Version(
        name="estofs_global_v1",
        prefix="estofs",
        first=datetime.date(2020, 12, 30),
        last=datetime.date(2021, 7, 20),
        nodes=8063409,
        kinds=single(
            "fields.cwl",
            "fields.htp",
            "fields.swl",
            "fields.cwl.maxele",
            "fields.cwl.maxwvel",
            "points.cwl",
            "points.htp",
            "points.swl",
        ),
        note='ESTOFS-Global ("ESTOFS GLOBAL Version 6.2"), ADCIRC, 8,063,409 nodes',
    ),
    Version(
        name="estofs_global_v2",
        prefix="estofs",
        first=datetime.date(2021, 7, 21),
        last=datetime.date(2023, 1, 12),
        nodes=8452486,
        kinds=single(
            "fields.cwl",
            "fields.htp",
            "fields.swl",
            "fields.cwl.maxele",
            "fields.cwl.maxvel",
            "fields.cwl.maxwvel",
            "points.cwl",
            "points.cwl.vel",
            "points.htp",
            "points.swl",
        )
        + (("fields.cwl.vel", ("fields.cwl.vel.nowcast", "fields.cwl.vel.forecast")),),
        note='ESTOFS-Global ("ESTOFS GLOBAL FixedVersion 4.1.4"), ADCIRC, 8,452,486 nodes',
    ),
    Version(
        name="stofs_2d_global_v1",
        prefix="stofs_2d_glo",
        first=datetime.date(2023, 1, 8),
        last=datetime.date(2024, 5, 14),
        last_cycle="06",
        nodes=12784991,
        kinds=STOFS_2D_KINDS,
        note='STOFS-2D-Global ("STOFS 2D GLOBAL v5.3"), ADCIRC, 12,784,991 nodes',
    ),
    Version(
        name="stofs_2d_global_v2",
        prefix="stofs_2d_glo",
        first=datetime.date(2024, 5, 14),
        first_cycle="12",
        last=None,
        nodes=12785004,
        kinds=STOFS_2D_KINDS,
        note="STOFS-2D-Global, ADCIRC, 12,785,004 nodes (mesh from the 2024-05-14 12z cycle)",
    ),
)


def version_named(name: str) -> Version:
    """The :class:`Version` called ``name``."""
    for version in VERSIONS:
        if version.name == name:
            return version
    raise KeyError(f"no STOFS-2D version {name!r}; known: {[v.name for v in VERSIONS]}")


def group_name(kind: str) -> str:
    """Zarr group of a file kind: ``fields.cwl.vel`` -> ``fields_cwl_vel``."""
    return kind.replace(".", "_")


def is_maximum(kind: str) -> bool:
    """Whether a kind holds per-cycle maxima rather than a time series."""
    return bool(re.search(r"\.max[a-z]*(\.|$)", kind))


def init_time(day: datetime.date, cycle: str) -> np.datetime64:
    """Cycle time of ``day`` and ``cycle`` (``"00"`` ... ``"18"``)."""
    return np.datetime64(f"{day.isoformat()}T{cycle}:00", "ns")


def make_registry(store=None):
    """Object-store registry for the anonymous bucket (or ``store``, in tests)."""
    from obspec_utils.registry import ObjectStoreRegistry
    from obstore.store import S3Store

    if store is None:
        store = S3Store(BUCKET, region=REGION, skip_signature=True, client_options=CLIENT_OPTIONS)
    return ObjectStoreRegistry({CONTAINER: store})


def virtual_config(store=None, split_cycles: int = SPLIT_CYCLES):
    """Repository config: the source bucket as a virtual chunk container, manifests split.

    Manifests are split along ``init_time`` every ``split_cycles`` cycles, so a commit
    rewrites only the split it appends to rather than every reference of the array.
    """
    import icechunk

    from planetary_datasets.providers.noaa_cdr_lai_fapar import virtual_config as base

    config = base(CONTAINER, store)
    split = icechunk.ManifestSplittingConfig.from_dict(
        {
            icechunk.ManifestSplitCondition.AnyArray(): {
                icechunk.ManifestSplitDimCondition.DimensionName("init_time"): split_cycles
            }
        }
    )
    config.manifest = icechunk.ManifestConfig(splitting=split)
    return config


def _magic(url: str, registry) -> bytes:
    """First four bytes of ``url``: ``CDF`` for classic netCDF, ``HDF`` for netCDF-4."""
    store, path = registry.resolve(url)
    import obstore

    return bytes(obstore.get_range(store, path, start=0, length=4))


def open_file(url: str, kind: str, registry) -> xr.Dataset:
    """Virtual dataset of one native file, with ``time`` (and a station table) loaded."""
    from virtualizarr import open_virtual_dataset
    from virtualizarr.parsers import HDFParser, NetCDF3Parser

    parser = NetCDF3Parser() if _magic(url, registry).startswith(b"CDF") else HDFParser()
    loadable = ["time", *STATION_VARIABLES] if kind.startswith("points") else ["time"]
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return open_virtual_dataset(
            url, registry=registry, parser=parser, loadable_variables=loadable
        )


def open_cycle(urls: Sequence[str], kind: str, registry) -> xr.Dataset:
    """One cycle of ``kind``: its files opened and joined along ``time``."""
    parts = [open_file(url, kind, registry) for url in urls]
    if len(parts) == 1:
        return parts[0]
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return xr.concat(
            parts,
            dim="time",
            coords="minimal",
            data_vars="minimal",
            compat="override",
            combine_attrs="drop_conflicts",
        )


def structure(ds: xr.Dataset) -> dict:
    """What must stay equal between the cycles of one group: sizes, dtypes, chunks, codecs."""
    out: dict = {"dims": {d: int(ds.sizes[d]) for d in STRUCTURE_DIMS if d in ds.sizes}}
    for name, var in sorted(ds.data_vars.items()):
        if name in MESH_VARIABLES or name in STATION_VARIABLES or name == "time":
            continue
        meta = getattr(var.data, "metadata", None)
        out[name] = {
            "dtype": str(var.dtype),
            "chunks": list(meta.chunks) if meta is not None else None,
            "codecs": [c.to_dict() for c in meta.codecs] if meta is not None else None,
        }
    return out


class StructureMismatch(ValueError):
    """A file whose structure differs from the group it would be appended to."""


def cycle_dataset(ds: xr.Dataset, kind: str, init: np.datetime64) -> xr.Dataset:
    """One cycle of one kind, as ``(init_time, step, ...)`` (maxima: ``(init_time, node)``)."""
    keep = [
        name
        for name in ds.data_vars
        if name not in MESH_VARIABLES and name not in STATION_VARIABLES and name != "time"
    ]
    out = ds[keep]
    if is_maximum(kind):
        out = out.drop_vars([c for c in out.coords if c != "node"], errors="ignore")
    else:
        valid = ds["time"].values.astype("datetime64[ns]")
        out = out.drop_vars("time", errors="ignore").rename_dims(time="step")
        out = out.assign_coords(step=np.arange(valid.size, dtype="int32"))
        out = out.assign_coords(valid_time=(("step",), valid))
        out = out.set_coords("valid_time")
    out = out.expand_dims(init_time=[init])
    if "valid_time" in out.coords:
        out = out.assign_coords(
            valid_time=(("init_time", "step"), out["valid_time"].values.reshape(1, -1))
        )
    for node in (out, *out.variables.values()):
        safe = _safe_attrs(node.attrs)
        node.attrs.clear()
        node.attrs.update(safe)
    for name in ("init_time", "valid_time"):
        if name in out.coords:
            out[name].encoding = dict(TIME_ENCODING)
    return out


def station_table(ds: xr.Dataset) -> xr.Dataset:
    """The station table of a points file (names as strings), for storing and comparing."""
    names = ds["station_name"].values
    if names.ndim == 2:
        names = np.array([b"".join(row).decode("ascii", "replace").strip() for row in names])
    return xr.Dataset(
        {
            "station_name": (("station",), names.astype(str)),
            "station_x": (("station",), ds["x"].values.astype("float64")),
            "station_y": (("station",), ds["y"].values.astype("float64")),
        }
    )


def _group_attrs(version: Version, kind: str, sig: dict) -> dict:
    return {
        "title": f"{version.name} {kind} (virtual references)",
        "source_kind": kind,
        "source_pattern": f"{CONTAINER}{version.prefix}.YYYYMMDD/{version.prefix}.tCCz.{kind}.nc",
        "structure": json.dumps(sig, sort_keys=True),
        "step_note": (
            "step is the output index within the cycle, not a lead time; valid_time holds "
            "each output's time as the file states it"
        ),
    }


def root_attrs(version: Version) -> dict:
    """Store-level attributes of ``version``."""
    return {
        "title": f"NOAA {version.note} (virtual references)",
        "source": f"{CONTAINER} (NOAA Open Data Dissemination)",
        "source_url": "https://registry.opendata.aws/noaa-gestofs/",
        "license": LICENSE,
        "attribution": CITATION,
        "version": version.name,
        "version_first_cycle": str(init_time(version.first, version.first_cycle))[:16],
        "version_last_cycle": (
            str(init_time(version.last, version.last_cycle))[:16] if version.last else "current"
        ),
        "mesh_nodes": version.nodes,
        "virtual_source": f"chunks reference {CONTAINER} by byte range; no data copied",
        "masking": "none beyond the source; dry nodes keep the source's -99999",
    }


def _open_group(session, path: str):
    import zarr

    try:
        return zarr.open_group(session.store, path=path, mode="r")
    except (FileNotFoundError, KeyError, zarr.errors.GroupNotFoundError):
        return None


def ensure_root(repo, version: Version) -> None:
    """Write the store attributes and the first ``revisions`` entry when the store is new."""
    import icechunk
    import zarr

    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="a")
    if "revisions" in root.attrs:
        return
    root.update_attributes(
        {
            **root_attrs(version),
            "revisions": json.dumps(
                [
                    {
                        "date": datetime.date.today().isoformat(),
                        "snapshot_before": None,
                        "change": "store created: references appended oldest first",
                    }
                ]
            ),
        }
    )
    session.commit(f"{version.name}: store attributes", rebase_with=icechunk.ConflictDetector())


def write_mesh(repo, version: Version, url: str, registry) -> bool:
    """Reference the mesh of ``url`` into the ``mesh`` group once; returns whether written."""
    import icechunk

    session = repo.writable_session("main")
    if _open_group(session, "mesh") is not None:
        return False
    ds = open_file(url, "fields.cwl", registry)
    if int(ds.sizes["node"]) != version.nodes:
        raise StructureMismatch(f"{url}: {ds.sizes['node']} nodes, expected {version.nodes}")
    mesh = ds[[v for v in ds.variables if v in MESH_VARIABLES and v != "time"]]
    mesh = mesh.drop_vars("time", errors="ignore")
    for node in (mesh, *mesh.variables.values()):
        safe = _safe_attrs(node.attrs)
        node.attrs.clear()
        node.attrs.update(safe)
    mesh.attrs.update({"title": f"{version.name} native mesh", "mesh_source": url})
    mesh.vz.to_icechunk(session.store, group="mesh")
    session.commit(f"{version.name}: mesh from {url}", rebase_with=icechunk.ConflictDetector())
    return True


def _note_skipped(group, skipped: list[dict]) -> None:
    held = json.loads(group.attrs.get("skipped_cycles", "[]"))
    group.attrs["skipped_cycles"] = json.dumps(held + skipped)


def encodings(session, base: str) -> list[dict]:
    """The encoding groups of kind group ``base``, oldest first (empty when none yet).

    Each entry is ``{"group": "e1", "first_init_time": ..., "structure": ...}``.
    """
    group = _open_group(session, base)
    if group is None:
        return []
    return json.loads(group.attrs.get("encodings", "[]"))


def committed_inits(session, path: str) -> np.ndarray:
    """``init_time`` values held by kind group ``path`` over all its encoding groups."""
    held = [np.array([], dtype="datetime64[ns]")]
    for entry in encodings(session, path):
        sub = f"{path}/{entry['group']}"
        if _open_group(session, sub) is not None:
            held.append(xr.open_zarr(session.store, group=sub, consolidated=False).init_time.values)
    return np.concatenate(held)


def _key(ds: xr.Dataset, kind: str) -> dict:
    """Everything that must be equal for two cycles to share an encoding group."""
    out = structure(ds)
    if kind.startswith("points"):
        out["stations"] = station_table(ds)["station_name"].values.tolist()
    return out


def _write_run(session, version: Version, kind: str, path: str, parts: list, new: bool, sig):
    """Write consecutive cycles of one encoding to group ``path``: create or append."""
    import zarr

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        ds = xr.concat(
            parts,
            dim="init_time",
            coords="minimal",
            data_vars="minimal",
            compat="override",
            combine_attrs="drop_conflicts",
        )
    ds.attrs = _group_attrs(version, kind, {k: v for k, v in sig.items() if k != "stations"})
    if new:
        ds.vz.to_icechunk(session.store, group=path)
        return
    held_coords = set(str(_open_group(session, path).attrs.get("coordinates", "")).split())
    static = [v for v in ds.variables if "init_time" not in ds[v].dims]
    ds.drop_vars(static).vz.to_icechunk(session.store, group=path, append_dim="init_time")
    # The append rewrites ``coordinates`` from the appended variables only.
    written = zarr.open_group(session.store, path=path, mode="a")
    written.attrs["coordinates"] = " ".join(sorted(held_coords | set(ds.coords)))


def append_cycles(
    repo,
    version: Version,
    kind: str,
    cycles: Sequence[tuple[np.datetime64, Sequence[str]]],
    registry,
    workers: int = 4,
    incomplete: Sequence[dict] = (),
) -> int:
    """Append the cycles ``[(init_time, urls), ...]`` of one kind in one commit.

    ``urls`` are a cycle's files in time order (see :meth:`Version.segments`). Cycles at or
    before the kind's last ``init_time`` are skipped, so a rerun is a no-op.

    A kind group holds one subgroup per encoding (``e1``, ``e2`` ...). A cycle whose
    structure (output count, dtypes, chunks, codecs; for points, the station table) differs
    from the latest encoding's starts the next one, recorded in the kind group's
    ``encodings`` attribute, so no cycle is dropped and no array mixes encodings.
    ``incomplete`` lists cycles missing a file; those later than the kind's last cycle are
    recorded in the kind group's ``skipped_cycles`` attribute. Returns the cycles appended.

    Raises:
        StructureMismatch: when a file's mesh has a node count other than the version's.
    """
    import icechunk
    import zarr

    base = group_name(kind)
    session = repo.writable_session("main")
    held = committed_inits(session, base)
    last = held.max() if held.size else None
    todo = sorted((t, tuple(u)) for t, u in cycles if last is None or t > last)
    newer = [c for c in incomplete if last is None or np.datetime64(c["init_time"]) > last]
    if not todo and not newer:
        return 0
    with ThreadPoolExecutor(workers) as pool:
        opened = list(
            pool.map(lambda tu: _with_retries(lambda: open_cycle(tu[1], kind, registry)), todo)
        )

    root = zarr.open_group(session.store, path=base, mode="a")
    known = encodings(session, base)
    current = known[-1] if known else None
    run_parts: list = []
    run_new = False
    for (init, urls), ds in zip(todo, opened):
        sig = json.loads(json.dumps(_key(ds, kind), sort_keys=True))
        nodes = sig["dims"].get("node")
        if nodes is not None and nodes != version.nodes:
            raise StructureMismatch(f"{urls[0]}: {nodes} nodes, not {version.nodes}")
        if current is None or sig != current["structure"]:
            if run_parts:
                path = f"{base}/{current['group']}"
                _write_run(session, version, kind, path, run_parts, run_new, current["structure"])
            current = {
                "group": f"e{len(known) + 1}",
                "first_init_time": str(init)[:16],
                "first_file": urls[0],
                "structure": sig,
            }
            known.append(current)
            run_parts, run_new = [], True
            if len(known) > 1:
                logger.warning(f"{version.name} {kind}: new encoding {current['group']} at {init}")
        part = cycle_dataset(ds, kind, init)
        if run_new and not run_parts and kind.startswith("points"):
            table = station_table(ds)
            part = part.assign_coords(
                {name: (("station",), table[name].values) for name in table.data_vars}
            )
        run_parts.append(part)
    if run_parts:
        path = f"{base}/{current['group']}"
        _write_run(session, version, kind, path, run_parts, run_new, current["structure"])
    root.attrs["encodings"] = json.dumps(known)
    root.attrs["source_kind"] = kind
    if newer:
        _note_skipped(root, list(newer))
        for item in newer:
            logger.warning(f"{version.name} {kind}: incomplete cycle {item}")
    span = [str(t)[:13] for t, _ in todo] or [c["init_time"][:13] for c in newer]
    session.commit(
        f"{version.name} {kind}: {span[0]}..{span[-1]} ({len(todo)} cycles, virtual)",
        rebase_with=icechunk.ConflictDetector(),
    )
    return len(todo)


def list_cycles(
    version: Version, start: datetime.date, end: datetime.date, fs=None
) -> tuple[dict[str, list[tuple[np.datetime64, tuple[str, ...]]]], dict[str, list[dict]]]:
    """Cycles of ``version`` on ``[start, end]``, complete and incomplete, per kind.

    Returns ``({kind: [(init_time, urls), ...]}, {kind: [incomplete cycle, ...]})``: a cycle
    is complete when every file of :meth:`Version.segments` is listed.
    """
    if fs is None:
        import s3fs

        fs = s3fs.S3FileSystem(anon=True, client_kwargs={"region_name": REGION})
    start = max(start, version.first)
    end = min(end, version.last) if version.last else end
    pattern = re.compile(rf"^{re.escape(version.prefix)}\.t(?P<cycle>\d\d)z\.(?P<kind>.+)\.nc$")
    owner = {seg: kind for kind, segs in version.kinds for seg in segs}
    found_files: dict[str, dict[np.datetime64, dict[str, str]]] = {
        kind: {} for kind in version.kind_names
    }
    for day in pd.date_range(start, end, freq="D").date:
        folder = f"{BUCKET}/{version.prefix}.{day.strftime('%Y%m%d')}"
        try:
            keys = fs.ls(folder, detail=False)
        except FileNotFoundError:
            continue
        for key in keys:
            found = pattern.match(key.rsplit("/", 1)[-1])
            if found and found["kind"] in owner and found["cycle"] in CYCLES:
                init = init_time(day, found["cycle"])
                if not version.holds(init):
                    continue
                kind = owner[found["kind"]]
                cycle = found_files[kind].setdefault(init, {})
                cycle[found["kind"]] = f"s3://{key}"
    complete: dict[str, list[tuple[np.datetime64, tuple[str, ...]]]] = {}
    partial: dict[str, list[dict]] = {}
    for kind, cycles in found_files.items():
        segs = version.segments(kind)
        complete[kind], partial[kind] = [], []
        for init, files in sorted(cycles.items()):
            if all(seg in files for seg in segs):
                complete[kind].append((init, tuple(files[seg] for seg in segs)))
            else:
                missing = [seg for seg in segs if seg not in files]
                partial[kind].append({"init_time": str(init)[:16], "missing": missing})
    return complete, partial


def resume_day(repo, version: Version) -> datetime.date:
    """Day to resume ``version`` from: the oldest last cycle of its kinds, or its start.

    Kinds with no cycles yet are left out (some kinds exist only in part of a version), so
    a kind that starts late is picked up only by a run that lists its days; run from
    ``version.first`` to backfill one.
    """
    session = repo.readonly_session("main")
    lasts = []
    for kind in version.kind_names:
        held = committed_inits(session, group_name(kind))
        if held.size:
            lasts.append(held.max())
    if not lasts:
        return version.first
    return min(lasts).astype("datetime64[D]").astype(datetime.date)


def run(
    version: Version,
    start: datetime.date | None,
    end: datetime.date,
    kinds: Iterable[str] | None = None,
    chunk_cycles: int = SPLIT_CYCLES,
    workers: int = 4,
    repo=None,
    registry=None,
    fs=None,
) -> dict[str, int]:
    """Append every kind's cycles of ``[start, end]``; returns cycles appended per kind.

    ``start=None`` resumes from :func:`resume_day`. Run ``end`` at least a day behind the
    present: a cycle still being uploaded is recorded as incomplete and never appended.
    """
    if repo is None:
        from planetary_datasets.config import get_config

        repo = get_config().icechunk_repo(version.store_prefix, config=virtual_config())
    registry = registry or make_registry()
    ensure_root(repo, version)
    if start is None:
        start = resume_day(repo, version)
    listed, partial = list_cycles(version, start, end, fs=fs)
    mesh_source = listed.get("fields.cwl") or []
    if mesh_source:
        write_mesh(repo, version, mesh_source[0][1][0], registry)
    totals = {}
    for kind in kinds or version.kind_names:
        items = listed.get(kind, [])
        total = 0
        for i in range(0, max(len(items), 1), chunk_cycles):
            batch = items[i : i + chunk_cycles]
            upto = batch[-1][0] if batch and i + chunk_cycles < len(items) else None
            gaps = [
                c
                for c in partial.get(kind, [])
                if upto is None or np.datetime64(c["init_time"]) <= upto
            ]
            partial[kind] = [c for c in partial.get(kind, []) if c not in gaps]
            total += append_cycles(repo, version, kind, batch, registry, workers, incomplete=gaps)
        totals[kind] = total
        logger.info(f"{version.name} {kind}: {total} cycle(s) appended")
    return totals


def _with_retries(read, attempts: int = 4):
    """``read()``, retried with backoff on transient storage and network errors."""
    import time

    import icechunk
    from obstore.exceptions import BaseError

    for attempt in range(1, attempts + 1):
        try:
            return read()
        except (icechunk.IcechunkError, OSError, BaseError) as exc:
            if attempt == attempts:
                raise
            logger.warning(f"read failed ({type(exc).__name__}); retry {attempt}")
            time.sleep(2**attempt)


def _direct_read(url: str, var: str, step: int | None, lo: int, width: int):
    """``var[step, lo:lo+width]`` (or ``var[lo:lo+width]``) of a source file, read directly.

    Classic netCDF goes through netCDF4's byte-range reader, netCDF-4 through h5py over HTTP;
    neither uses the references. Returns ``(outputs in the file, values)``, with values None
    when ``step`` is past the file's outputs.
    """
    import fsspec

    fs = fsspec.filesystem("https", headers={"User-Agent": "planetary-datasets (stofs)"})
    with fs.open(url, "rb", block_size=2**22) as f:
        magic = f.read(4)
        if magic.startswith(b"\x89HDF"):
            import h5py

            f.seek(0)
            with h5py.File(f, "r") as src:
                n = src["time"].shape[0] if "time" in src else 1
                if step is not None and step >= n:
                    return n, None
                data = src[var]
                return n, data[step, lo : lo + width] if step is not None else data[lo : lo + width]
    import netCDF4

    with netCDF4.Dataset(f"{url}#mode=bytes") as src:
        n = src.dimensions["time"].size if "time" in src.dimensions else 1
        if step is not None and step >= n:
            return n, None
        data = src[var]
        data.set_auto_maskandscale(False)
        return n, data[step, lo : lo + width] if step is not None else data[lo : lo + width]


def open_parts(store, kind: str) -> list[tuple[str, xr.Dataset]]:
    """The encoding groups of ``kind`` in ``store`` as ``[(path, dataset)]``, oldest first."""
    import zarr

    base = group_name(kind)
    try:
        root = zarr.open_group(store, path=base, mode="r")
    except (FileNotFoundError, KeyError, zarr.errors.GroupNotFoundError):
        return []
    entries = json.loads(root.attrs.get("encodings", "[]"))
    return [
        (
            f"{base}/{e['group']}",
            xr.open_zarr(store, group=f"{base}/{e['group']}", consolidated=False),
        )
        for e in entries
    ]


def readback(
    store, version: Version, samples: int = 3, seed: int = 0, width: int = 2000
) -> list[dict]:
    """Compare values read through ``store`` with the source file read directly.

    For each group, ``samples`` random cycles: one output step (or the maxima) over ``width``
    nodes or every station, read through the store's references and through netCDF4's
    byte-range reader on the HTTPS object. Returns one record per check with ``max_abs_diff``;
    NaN-vs-NaN counts as equal.
    """
    rng = np.random.default_rng(seed)
    out = []
    groups = [
        (kind, path, got) for kind in version.kind_names for path, got in open_parts(store, kind)
    ]
    for kind, path, got in groups:
        for i in rng.choice(got.sizes["init_time"], min(samples, got.sizes["init_time"]), False):
            init = got.init_time.values[i]
            day = init.astype("datetime64[D]").astype(datetime.date)
            cycle = str(init)[11:13]
            segs = version.segments(kind)
            step = int(rng.integers(got.sizes["step"])) if "step" in got.sizes else None
            for var in got.data_vars:
                if "init_time" not in got[var].dims:
                    continue
                along = "node" if "node" in got[var].dims else "station"
                size = got.sizes[along]
                lo = int(rng.integers(max(size - width, 1)))
                sel = {"init_time": i, along: slice(lo, lo + width)}
                if step is not None:
                    sel["step"] = step
                mine = _with_retries(lambda: got[var].isel(sel).values)
                offset, seg = step or 0, segs[0]
                for seg in segs:
                    url = f"https://{BUCKET}.s3.amazonaws.com/{version.key(day, cycle, seg)}"
                    n, theirs = _with_retries(
                        lambda: _direct_read(
                            url, var, offset if step is not None else None, lo, width
                        )
                    )
                    if theirs is None:
                        offset -= n
                        continue
                    break
                theirs = np.asarray(theirs, dtype=mine.dtype)
                diff = np.abs(mine.astype("f8") - theirs.astype("f8"))
                both_nan = np.isnan(mine.astype("f8")) & np.isnan(theirs.astype("f8"))
                out.append(
                    {
                        "group": path,
                        "kind": kind,
                        "var": var,
                        "init_time": str(init)[:16],
                        "step": step,
                        "file": seg,
                        "max_abs_diff": float(np.nanmax(np.where(both_nan, 0, diff), initial=0)),
                    }
                )
    return out


def open_stofs_2d(version: str, kind: str = "fields.cwl", prefix: str | None = None):
    """Open one kind of a store lazily and anonymously; reads go to the NOAA bucket.

    Returns the kind's encoding groups as one dataset joined on ``init_time``: the groups
    differ in how the source encodes its chunks, which a lazy read does not see.
    ``kind="mesh"`` opens the mesh.

    Raises:
        ValueError: when the groups' station tables or output counts differ; open them one
            by one with :func:`open_parts` then.
    """
    import icechunk

    store_prefix = prefix or version_named(version).store_prefix
    storage = icechunk.s3_storage(
        bucket="us-west-2.opendata.source.coop",
        prefix=store_prefix,
        region="us-west-2",
        anonymous=True,
    )
    repo = icechunk.Repository.open(
        storage,
        config=virtual_config(),
        authorize_virtual_chunk_access=icechunk.containers_credentials(
            {CONTAINER: icechunk.s3_anonymous_credentials()}
        ),
    )
    store = repo.readonly_session("main").store
    if kind == "mesh":
        return xr.open_zarr(store, group="mesh", consolidated=False)
    parts = [ds for _, ds in open_parts(store, kind)]
    if len(parts) == 1:
        return parts[0]
    sizes = {(ds.sizes.get("station"), ds.sizes.get("step")) for ds in parts}
    if len(sizes) > 1:
        raise ValueError(f"{kind}: encoding groups differ in stations or outputs: {sizes}")
    return xr.concat(parts, dim="init_time", join="exact", combine_attrs="drop_conflicts")


def main(argv=None) -> None:
    """Append ``--start``..``--end`` of one version, ``--chunk-cycles`` per commit."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--version", required=True, choices=[v.name for v in VERSIONS])
    parser.add_argument("--start", type=datetime.date.fromisoformat, default=None)
    parser.add_argument("--end", type=datetime.date.fromisoformat, required=True)
    parser.add_argument("--kinds", nargs="*", default=None)
    parser.add_argument("--chunk-cycles", type=int, default=SPLIT_CYCLES)
    parser.add_argument("--workers", type=int, default=4)
    args = parser.parse_args(argv)
    run(
        version_named(args.version),
        args.start,
        args.end,
        kinds=args.kinds,
        chunk_cycles=args.chunk_cycles,
        workers=args.workers,
    )


if __name__ == "__main__":
    main()
