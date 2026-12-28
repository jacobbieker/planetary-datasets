"""Virtual Icechunk stores of the NOAA GEFS v12 reforecast (2000 to 2019).

``s3://noaa-gefs-retrospective/GEFSv12/reforecast`` (anonymous, us-east-1) holds the 20-year
reforecast of the Global Ensemble Forecast System v12: one run a day at 00 UTC from 2000-01-01
to 2019-12-31, five members (``c00``, ``p01``..``p04``) and, on Wednesdays, eleven
(``c00``, ``p01``..``p10``), as one GRIB2 file per variable, member and forecast range. No GRIB is
copied. Each store holds *references* to the GRIB2 messages, written by gribberish's VirtualiZarr
parser: every message is one chunk, decoded at read time by the ``gribberish`` zarr codec, so the
whole archive costs a manifest rather than the data.

Two stores, one per grid, under ``bkr/gfs/virtualized``:

* ``gefsv12_reforecast_0p25`` is the 0.25 degree grid (721 x 1440): the ``Days:1-10`` files at
  forecast hours 3 to 240, every three hours.
* ``gefsv12_reforecast_0p50`` is the 0.5 degree grid (361 x 720): ``Days:10-16`` (hours 246 to
  384) and, on Wednesdays, ``Days:10-35`` (hours 246 to 840), every six hours, plus the
  ``*_abv700mb`` pressure-level files that ``Days:1-10`` carries on this coarser grid (hours 3
  to 240, every three hours). A file is routed to a store by the grid it holds, so no store
  mixes grids.

Layout. Inside a store, variables sit in gribberish's content-independent groups, by level type
then product kind (``/isobar/instant``, ``/sfc/avg6h``, ``/hybid/instant`` ...). Each array is
``(init_time, member, step, [level], latitude, longitude)``, with ``member`` 0 for ``c00`` and
1 to 10 for ``p01`` to ``p10``. The ``member``, ``step`` and level axes are fixed; a member that
a run does not have (non-Wednesdays stop at ``p04``), a step a range does not reach, and a field
a run lacks are *missing chunks*, which read back as NaN at no cost.

Averages and accumulations of the source come as both three- and six-hour windows (0-3, 0-6,
6-9, 6-12 ...). gribberish keeps one message per window start, the six-hour one, so only the
six-hour windows are referenced (group ``avg6h``/``acc6h``); the three-hour windows are not.

Bookkeeping. The root attributes list the runs held (:data:`LEDGER_ATTR`), the runs with no
source files, any source file that could not be referenced, and a ``revisions`` log of structural
changes. Commits are batches of consecutive days, oldest first, append-only.

Source and licence: https://registry.opendata.aws/noaa-gefs-reforecast/ , "NOAA data
disseminated through NODD are open to the public and can be used as desired." Cite: Hamill, T. M.
et al., 2022: The Reanalysis-based GEFS v12 reforecast (NOAA/PSL), Mon. Wea. Rev., 150, 1-24.
"""

from __future__ import annotations

import datetime as dt
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Sequence, Tuple

import numpy as np
import pandas as pd
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.config import Config, get_config
from planetary_datasets.providers.virtualized.virtual_repo import open_virtual_repo

BUCKET = "noaa-gefs-retrospective"
ROOT = "GEFSv12/reforecast"
STORE_BASE = "bkr/gfs/virtualized"
LEDGER_ATTR = "ingested_runs"
ABSENT_ATTR = "absent_runs"
UNPARSED_ATTR = "unparsed_files"
REVISIONS_ATTR = "revisions"

START = pd.Timestamp("2000-01-01")
END = pd.Timestamp("2019-12-31")
#: A folder outside the 2000-2019 archive (``2020/2010070100``): not part of it, never read.
STRAY_FOLDERS = ("2020/2010070100",)
#: Control member first, so ``member`` 0 is ``c00`` and ``p01`` to ``p10`` are 1 to 10.
MEMBERS: Tuple[str, ...] = ("c00", *(f"p{i:02d}" for i in range(1, 11)))
#: Forecast ranges, in the order their messages win where two ranges hold the same one.
RANGES: Tuple[str, ...] = ("Days:10-35", "Days:10-16", "Days:1-10")
SPATIAL = ("latitude", "longitude")
#: Dimensions of a parsed variable that are not levels.
_NOT_LEVELS = ("time", "number", *SPATIAL)
#: Attributes gribberish sets per file, which would mislabel every other run of a store.
_RUN_SPECIFIC_ATTRS = ("reference_date", "forecast_date", "forecast_end_date")
#: NCEP local parameters gribberish reports by number: the names the source files give them.
RENAMES = {"var0_5_192": "dlwrf", "var0_5_193": "ulwrf"}

CITATION = (
    "Hamill, T. M., et al., 2022: The Reanalysis-based Global Ensemble Forecast System (GEFS) "
    "v12 reforecast. NOAA Open Data Dissemination Program, "
    "https://registry.opendata.aws/noaa-gefs-reforecast/."
)
LICENSE = (
    "NOAA data disseminated through the NOAA Open Data Dissemination (NODD) program are open to "
    "the public and can be used as desired (AWS Open Data registry, noaa-gefs-reforecast)."
)
ROOT_ATTRS = {
    "source": f"NOAA GEFS v12 reforecast, s3://{BUCKET}/{ROOT}",
    "source_url": "https://registry.opendata.aws/noaa-gefs-reforecast/",
    "license": LICENSE,
    "attribution": CITATION,
    "excluded": "stray folder 2020/2010070100 (outside 2000-01-01..2019-12-31)",
    "windows": "three-hour average/accumulation windows are not referenced; six-hour ones are",
}


@dataclass(frozen=True)
class GefsProduct:
    """One store: a grid and the forecast steps (hours) its arrays carry."""

    name: str
    grid: Tuple[int, int]  # (latitude, longitude) points
    steps: Tuple[int, ...]
    #: Manifest rows per split along ``init_time``: one batch of runs.
    split_size: int = 16

    @property
    def store_prefix(self) -> str:
        return f"{STORE_BASE}/gefsv12_reforecast_{self.name}.icechunk"


_THREE_HOURLY = tuple(range(3, 241, 3))
PRODUCTS: Dict[str, GefsProduct] = {
    "0p25": GefsProduct("0p25", (721, 1440), _THREE_HOURLY),
    "0p50": GefsProduct("0p50", (361, 720), _THREE_HOURLY + tuple(range(246, 841, 6))),
}


class SchemaDrift(RuntimeError):
    """A run holds levels a stored variable has no slot for."""


# ---------------------------------------------------------------------------- listing


def listing_fs():
    """An anonymous S3 filesystem that keeps no directory listings (see ``noaa_nests``)."""
    import fsspec

    return fsspec.filesystem("s3", anon=True, use_listings_cache=False)


@dataclass(frozen=True)
class SourceFile:
    """One GRIB file of a run."""

    member: int
    forecast_range: str
    token: str  # ``tmp_pres_abv700mb``
    url: str


def grid_of(file: SourceFile) -> str:
    """The product whose grid a file is on.

    Only ``Days:1-10`` is 0.25 degree, and not its ``*_abv700mb`` pressure-level files, which
    are on the 0.5 degree grid.
    """
    fine = file.forecast_range == "Days:1-10" and not file.token.endswith("_abv700mb")
    return "0p25" if fine else "0p50"


def cycle_folder(date: pd.Timestamp) -> str:
    return f"{BUCKET}/{ROOT}/{date:%Y}/{date:%Y%m%d}00"


def list_cycle(date: pd.Timestamp, fs=None) -> List[SourceFile]:
    """The GRIB files of the run at ``date`` (00 UTC), highest-priority range first."""
    fs = fs or listing_fs()
    try:
        keys = fs.find(cycle_folder(date))
    except FileNotFoundError:
        return []
    files = []
    for key in keys:
        if key.endswith(".idx") or not key.endswith(".grib2"):
            continue
        parts = key.split("/")
        member, forecast_range, name = parts[-3], parts[-2], parts[-1]
        if member not in MEMBERS or forecast_range not in RANGES:
            continue
        token = name.split(f"_{date:%Y%m%d}00_")[0]
        files.append(SourceFile(MEMBERS.index(member), forecast_range, token, f"s3://{key}"))
    files.sort(key=lambda f: (RANGES.index(f.forecast_range), f.member, f.token))
    return files


# ---------------------------------------------------------------------------- parsing


def _registry():
    from obspec_utils.registry import ObjectStoreRegistry
    from obstore.store import S3Store

    return ObjectStoreRegistry(
        {f"s3://{BUCKET}": S3Store(BUCKET, region="us-east-1", skip_signature=True)}
    )


def _parse(url: str, registry) -> Dict[str, xr.Dataset] | None:
    """One file's groups as virtual datasets; None if it cannot be referenced."""
    import virtualizarr as vz
    from gribberish.virtualizarr import GribberishParser

    def open_with(use_index):
        parser = GribberishParser(use_index=use_index, accumulate_dims=True, north_up=True)
        return vz.open_virtual_datatree(url, registry=registry, parser=parser)

    try:
        tree = open_with(".idx")
    except (FileNotFoundError, ValueError):
        try:
            tree = open_with(False)
        except (FileNotFoundError, ValueError) as exc:
            logger.warning(f"gefs: cannot reference {url}: {exc}")
            return None
    return {node.path: node.to_dataset(inherit=False) for node in tree.subtree if node.ds.data_vars}


@dataclass
class _Piece:
    """The messages of one variable of one file, on the file's own (step, level...) grid."""

    steps: np.ndarray  # forecast hours, one per leading index
    levels: List[np.ndarray]  # level values per level dimension
    paths: np.ndarray
    offsets: np.ndarray
    lengths: np.ndarray


@dataclass
class _Var:
    """One variable assembled across the files of a batch."""

    level_dims: Tuple[str, ...]
    attrs: dict
    spatial: Tuple[int, int]
    tokens: set = field(default_factory=set)
    levels: Dict[str, np.ndarray] = field(default_factory=dict)
    #: ((day, member), piece) in priority order.
    pieces: List[Tuple[Tuple[int, int], _Piece]] = field(default_factory=list)


def _field_attrs(attrs: dict) -> dict:
    return {k: v for k, v in attrs.items() if k not in _RUN_SPECIFIC_ATTRS}


def _extract(
    ds: xr.Dataset, init: pd.Timestamp
) -> Dict[str, Tuple[dict, tuple, _Piece, Tuple[int, int]]]:
    """The variables of one parsed group as ``name -> (attrs, level_dims, piece)``."""
    valid = pd.DatetimeIndex(ds["time"].values)
    steps = ((valid - init) / pd.Timedelta(hours=1)).astype(int).to_numpy()
    out = {}
    for name, da in ds.data_vars.items():
        manifest = da.data.manifest
        grid = np.asarray(manifest._paths).shape
        keep = [i for i, d in enumerate(da.dims) if d not in ("number", *SPATIAL)]
        if da.dims[0] != "time":
            raise ValueError(f"{name}: leading dimension is {da.dims[0]!r}, not time")
        squeeze = tuple(i for i in range(len(grid)) if i not in keep)

        def flat(a):
            return np.asarray(a).reshape(grid).squeeze(axis=squeeze)

        level_dims = tuple(da.dims[i] for i in keep[1:])
        piece = _Piece(
            steps=steps,
            levels=[np.asarray(ds[d].values) for d in level_dims],
            paths=flat(manifest._paths),
            offsets=flat(manifest._offsets),
            lengths=flat(manifest._lengths),
        )
        spatial = tuple(int(da.sizes[d]) for d in SPATIAL)
        out[RENAMES.get(str(name), str(name))] = (dict(da.attrs), level_dims, piece, spatial)
    return out


def _file_pieces(file: SourceFile, init: pd.Timestamp, registry):
    """``(file, {group: coords}, {(group, name): (attrs, level_dims, piece, spatial)})``."""
    groups = _parse(file.url, registry)
    if not groups:
        return file, None, None
    coords: Dict[str, xr.Dataset] = {}
    pieces: Dict[Tuple[str, str], tuple] = {}
    for group, ds in groups.items():
        keep = [c for c in ds.coords if set(ds[c].dims) <= set(SPATIAL)]
        coords[group] = ds[keep].reset_coords()
        for name, item in _extract(ds, init).items():
            pieces[(group, name)] = item
    return file, coords, pieces


# ---------------------------------------------------------------------------- schema


@dataclass
class _Schema:
    """What a store holds: per variable its level dimensions, attributes and grid."""

    arrays: Dict[Tuple[str, str], dict]
    levels: Dict[Tuple[str, str], np.ndarray]  # (group, level dim) -> values


def _read_schema(repo) -> _Schema | None:
    """The schema of the store in ``repo``, or None while it is empty."""
    try:
        root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except Exception:  # noqa: BLE001 - nothing committed yet
        return None
    arrays, levels = {}, {}

    def walk(group, path):
        for name, array in group.arrays():
            dims = tuple(array.metadata.dimension_names or ())
            if dims[:3] == ("init_time", "member", "step"):
                arrays[(path, name)] = {
                    "level_dims": dims[3:-2],
                    "attrs": dict(array.attrs),
                    "spatial": tuple(array.shape[-2:]),
                }
            elif len(dims) == 1 and dims[0] == name and name not in ("init_time", "member", "step"):
                if name not in SPATIAL:
                    levels[(path, name)] = np.asarray(array[:])
        for name, sub in group.groups():
            walk(sub, f"{path.rstrip('/')}/{name}")

    walk(root, "/")
    return _Schema(arrays=arrays, levels=levels) if arrays else None


# ---------------------------------------------------------------------------- manifests


def _manifest_array(
    name: str,
    var: _Var,
    product: GefsProduct,
    axes: List[np.ndarray],
    days: int,
):
    """``(days, member, step, levels..., lat, lon)``: every message where it belongs."""
    from gribberish.virtualizarr.parser import _gribberish_codecs
    from virtualizarr.manifests import ChunkManifest, ManifestArray
    from virtualizarr.manifests.utils import create_v3_array_metadata

    sizes = [len(a) for a in axes]
    grid = (days, len(MEMBERS), len(product.steps), *sizes, 1, 1)
    paths = np.full(grid, "", dtype=np.dtypes.StringDType())
    offsets = np.zeros(grid, dtype=np.uint64)
    lengths = np.zeros(grid, dtype=np.uint64)
    step_index = {s: i for i, s in enumerate(product.steps)}
    for (day, member), piece in var.pieces:
        wanted = [step_index.get(int(s), -1) for s in piece.steps]
        if min(wanted) < 0:
            raise SchemaDrift(f"{name}: step outside the store's axis: {piece.steps.tolist()}")
        index = [np.asarray(wanted)]
        for axis, values in zip(axes, piece.levels):
            at = np.clip(np.searchsorted(axis, values), 0, len(axis) - 1)
            if not np.array_equal(axis[at], values):
                raise SchemaDrift(f"{name}: levels {values.tolist()} outside {axis.tolist()}")
            index.append(at)
        ix = np.ix_(*index)
        targets = (
            paths[day, member, ..., 0, 0],
            offsets[day, member, ..., 0, 0],
            lengths[day, member, ..., 0, 0],
        )
        # A message already placed by a higher-priority range is kept.
        take = (targets[0][ix] == "") & (piece.paths != "")
        for target, source in zip(targets, (piece.paths, piece.offsets, piece.lengths)):
            current = target[ix]
            current[take] = source[take]
            target[ix] = current
    shape = (days, len(MEMBERS), len(product.steps), *sizes, *var.spatial)
    metadata = create_v3_array_metadata(
        shape=shape,
        data_type=np.dtype("float64"),
        chunk_shape=(1, 1, 1, *([1] * len(sizes)), *var.spatial),
        fill_value=float("nan"),
        codecs=_gribberish_codecs(_codec_name(name), north_up=True),
        attributes=_field_attrs(var.attrs),
        dimension_names=("init_time", "member", "step", *var.level_dims, *SPATIAL),
    )
    manifest = ChunkManifest.from_arrays(paths=paths, offsets=offsets, lengths=lengths)
    return ManifestArray(metadata=metadata, chunkmanifest=manifest)


def _codec_name(name: str) -> str:
    """The name the codec decodes by: gribberish's own, which ``RENAMES`` replaced."""
    inverse = {new: old for old, new in RENAMES.items()}
    return inverse.get(name, name)


def _revision(change: str, before: str | None) -> dict:
    return {
        "date": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d"),
        "snapshot_before": before,
        "change": change,
    }


class GefsReforecastProvider:
    """Reference runs of the GEFS v12 reforecast into one grid's virtual store."""

    append_dim = "init_time"

    def __init__(
        self,
        product: GefsProduct | str,
        config: Config | None = None,
        parse_workers: int = 4,
    ):
        """Set up a provider for one store.

        Args:
            product: A :data:`PRODUCTS` key or product.
            config: Store location override; defaults to the process-wide one.
            parse_workers: Files parsed at once (each is a handful of range requests).
        """
        self.product = PRODUCTS[product] if isinstance(product, str) else product
        self.name = f"gefsv12_reforecast_{self.product.name}"
        self.parse_workers = parse_workers
        self._config = config
        self._repo = None

    @property
    def config(self) -> Config:
        """The configuration stores are resolved against."""
        return self._config if self._config is not None else get_config()

    @property
    def store_path(self) -> str:
        """Where this product's store lives."""
        return self.config.store_path(self.product.store_prefix)

    def repo(self):
        """The open (created on first use) repository of the store."""
        if self._repo is None:
            self._repo = open_virtual_repo(
                self.product.store_prefix,
                virtual_buckets=f"s3://{BUCKET}",
                split_dim=self.append_dim,
                split_size=self.product.split_size,
                config=self.config,
            )
        return self._repo

    def _root_attrs(self) -> dict:
        try:
            root = zarr.open_group(self.repo().readonly_session("main").store, mode="r")
        except Exception:  # noqa: BLE001 - created but nothing committed
            return {}
        return dict(root.attrs)

    def ledger(self) -> set[str]:
        """The ISO dates of the runs this store holds."""
        return set(self._root_attrs().get(LEDGER_ATTR, []))

    def missing_days(self, desired: Iterable[pd.Timestamp]) -> List[pd.Timestamp]:
        """Days in ``desired`` neither stored nor already known to have no source files."""
        done = self.ledger() | set(self._root_attrs().get(ABSENT_ATTR, []))
        return [pd.Timestamp(d) for d in desired if pd.Timestamp(d).date().isoformat() not in done]

    # ------------------------------------------------------------------ one batch

    def run_range(self, days: Sequence[pd.Timestamp], batch_days: int | None = None) -> int:
        """Reference ``days`` (ascending) in commits of ``batch_days`` runs; returns commits."""
        pending = self.missing_days(days)
        batch_days = batch_days or self.product.split_size
        commits = 0
        for i in range(0, len(pending), batch_days):
            commits += int(self.run_batch(pending[i : i + batch_days]))
        return commits

    def run_batch(self, days: Sequence[pd.Timestamp]) -> bool:
        """One commit for consecutive ``days``. False when nothing was referenced."""
        days = [pd.Timestamp(d).normalize() for d in days]
        if any(not (START <= d <= END) for d in days):
            raise ValueError(f"{self.name}: runs outside {START.date()}..{END.date()}")
        ledger = self.ledger()
        if ledger and min(d.date().isoformat() for d in days) <= max(ledger):
            raise RuntimeError(f"{self.name}: batch starts before the newest stored run")
        fs, registry = listing_fs(), _registry()
        listed = {d: list_cycle(d, fs) for d in days}
        absent = [d for d, files in listed.items() if not files]
        jobs = [
            (f, d) for d, files in listed.items() for f in files if grid_of(f) == self.product.name
        ]
        with ThreadPoolExecutor(self.parse_workers) as pool:
            results = list(pool.map(lambda j: (j[1], *_file_pieces(j[0], j[1], registry)), jobs))
        present = [d for d in days if d not in absent]
        day_index = {d: i for i, d in enumerate(present)}
        variables: Dict[Tuple[str, str], _Var] = {}
        coords: Dict[str, xr.Dataset] = {}
        unparsed = []
        for day, file, file_coords, pieces in results:
            if pieces is None:
                unparsed.append(file.url.removeprefix(f"s3://{BUCKET}/{ROOT}/"))
                continue
            for group, extra in file_coords.items():
                coords.setdefault((group, extra.sizes.get("latitude")), extra)
            for key, (attrs, level_dims, piece, spatial) in pieces.items():
                if spatial != self.product.grid:
                    continue
                var = variables.setdefault(key, _Var(level_dims, attrs, spatial))
                var.tokens.add(file.token)
                for dim, values in zip(level_dims, piece.levels):
                    seen = var.levels.get(dim)
                    var.levels[dim] = values if seen is None else np.union1d(seen, values)
                var.pieces.append(((day_index[day], file.member), piece))
        if not variables:
            self._record_absent(absent, unparsed)
            return False
        group_coords = {g: ds for (g, n), ds in coords.items() if n == self.product.grid[0]}
        return self._write(present, variables, group_coords, absent, unparsed)

    def _record_absent(self, absent, unparsed) -> None:
        if not (absent or unparsed):
            return
        repo = self.repo()
        session = repo.writable_session("main")
        root = zarr.open_group(session.store, mode="a")
        self._note_gaps(root, absent, unparsed)
        session.commit(f"{self.name}: runs without source files")

    @staticmethod
    def _note_gaps(root, absent, unparsed) -> None:
        iso = {d.date().isoformat() for d in absent}
        root.attrs[ABSENT_ATTR] = sorted(set(root.attrs.get(ABSENT_ATTR, [])) | iso)
        root.attrs[UNPARSED_ATTR] = sorted(set(root.attrs.get(UNPARSED_ATTR, [])) | set(unparsed))

    def _extend(self, session, schema: _Schema, new, variables, history) -> None:
        """Add variables first seen in this batch, missing for every earlier run."""
        by_group: Dict[str, Dict[str, Any]] = {}
        new_levels: Dict[Tuple[str, str], np.ndarray] = {}
        for group, name in new:
            var = variables[(group, name)]
            axes = []
            for dim in var.level_dims:
                axis = schema.levels.get((group, dim))
                if axis is None:
                    axis = new_levels.setdefault((group, dim), np.sort(var.levels[dim]))
                axes.append(axis)
            ma = _manifest_array(
                name, _Var(var.level_dims, var.attrs, var.spatial), self.product, axes, len(history)
            )
            dims = ("init_time", "member", "step", *var.level_dims, *SPATIAL)
            by_group.setdefault(group, {})[name] = (ma, dims)
            schema.arrays[(group, name)] = {
                "level_dims": var.level_dims,
                "attrs": var.attrs,
                "spatial": var.spatial,
            }
        schema.levels.update(new_levels)
        for group, data in sorted(by_group.items()):
            ds = xr.Dataset(
                {
                    n: xr.Variable(d, ma, attrs=ma.metadata.attributes)
                    for n, (ma, d) in data.items()
                },
                coords={"init_time": history},
            )
            for (g, dim), values in new_levels.items():
                if g == group:
                    ds = ds.assign_coords({dim: (dim, values)})
            ds.vz.to_icechunk(session.store, group=group.lstrip("/") or None, mode="a")
        logger.info(f"{self.name}: added {len(new)} variable(s) first seen in this batch")

    def _write(self, present, variables, coords, absent, unparsed) -> bool:
        product = self.product
        repo = self.repo()
        schema = _read_schema(repo)
        first = schema is None
        before = None if first else str(repo.lookup_branch("main"))
        if first:
            arrays = {
                k: {"level_dims": v.level_dims, "attrs": v.attrs, "spatial": v.spatial}
                for k, v in variables.items()
            }
            levels: Dict[Tuple[str, str], np.ndarray] = {}
            for (group, _), var in variables.items():
                for dim, values in var.levels.items():
                    have = levels.get((group, dim))
                    levels[(group, dim)] = np.sort(
                        values if have is None else np.union1d(have, values)
                    )
            schema = _Schema(arrays=arrays, levels=levels)
        session = repo.writable_session("main")
        extended: List[str] = []
        if not first:
            history = xr.open_zarr(
                session.store,
                group=next(iter(schema.arrays))[0].lstrip("/") or None,
                consolidated=False,
            )["init_time"].values
            new = sorted(k for k in variables if k not in schema.arrays)
            if new:
                self._extend(session, schema, new, variables, history)
                extended = [f"{g}/{n}" for g, n in new]

        by_group: Dict[str, Dict[str, Any]] = {}
        for (group, name), meta in schema.arrays.items():
            var = variables.get((group, name)) or _Var(
                meta["level_dims"], meta["attrs"], meta["spatial"]
            )
            axes = [schema.levels[(group, d)] for d in meta["level_dims"]]
            var.attrs = meta["attrs"] or var.attrs
            ma = _manifest_array(name, var, product, axes, len(present))
            dims = ("init_time", "member", "step", *meta["level_dims"], *SPATIAL)
            by_group.setdefault(group, {})[name] = (ma, dims)
        for group, data in sorted(by_group.items()):
            ds = xr.Dataset(
                {
                    n: xr.Variable(d, ma, attrs=ma.metadata.attributes)
                    for n, (ma, d) in data.items()
                },
                coords={"init_time": np.array([np.datetime64(d, "ns") for d in present])},
            )
            if first:
                ds = ds.assign_coords(
                    member=("member", np.arange(len(MEMBERS), dtype=np.int8)),
                    step=("step", pd.to_timedelta(product.steps, unit="h").values),
                )
                ds["member"].attrs.update(
                    long_name="ensemble member",
                    flag_values=list(range(len(MEMBERS))),
                    flag_meanings=" ".join(MEMBERS),
                )
                for (g, dim), values in schema.levels.items():
                    if g == group:
                        ds = ds.assign_coords({dim: (dim, values)})
                if group in coords:
                    extra = coords[group].drop_vars(
                        [v for v in coords[group].variables if v in ds.variables]
                    )
                    ds = ds.assign_coords({k: extra[k] for k in extra.variables})
                ds.vz.to_icechunk(session.store, group=group.lstrip("/") or None)
            else:
                ds.vz.to_icechunk(
                    session.store, group=group.lstrip("/") or None, append_dim="init_time"
                )
        root = zarr.open_group(session.store, mode="a")
        iso = {d.date().isoformat() for d in present}
        root.attrs[LEDGER_ATTR] = sorted(set(root.attrs.get(LEDGER_ATTR, [])) | iso)
        self._note_gaps(root, absent, unparsed)
        if first:
            import gribberish

            root.attrs.update(ROOT_ATTRS)
            root.attrs["title"] = (
                f"NOAA GEFS v12 reforecast, {product.name.replace('p', '.')} degree grid "
                "(virtual references)"
            )
            root.attrs["gribberish_version"] = getattr(gribberish, "__version__", "unknown")
            root.attrs[REVISIONS_ATTR] = [
                _revision(f"created with runs {min(iso)}..{max(iso)}", None)
            ]
        elif extended:
            revisions = list(root.attrs.get(REVISIONS_ATTR, []))
            revisions.append(
                _revision(f"added {len(extended)} variable(s): {extended[:6]}", before)
            )
            root.attrs[REVISIONS_ATTR] = revisions
        session.commit(f"{self.name}: runs {min(iso)}..{max(iso)}")
        logger.info(f"{self.name}: referenced {len(present)} runs {min(iso)}..{max(iso)}")
        return True


def main(argv: Sequence[str] | None = None) -> int:
    """Reference a span of runs into one store, oldest first (the production backfill)."""
    import argparse

    parser = argparse.ArgumentParser(description=main.__doc__)
    parser.add_argument("product", choices=sorted(PRODUCTS))
    parser.add_argument("--start", default=START.date().isoformat())
    parser.add_argument("--end", default=END.date().isoformat())
    parser.add_argument("--workers", type=int, default=4, help="files parsed at once")
    args = parser.parse_args(argv)
    provider = GefsReforecastProvider(args.product, parse_workers=args.workers)
    days = pd.date_range(args.start, args.end)
    logger.info(f"{provider.name}: {provider.run_range(days)} commit(s) into {provider.store_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

__all__ = ["GefsReforecastProvider", "PRODUCTS", "START", "END", "main"]
