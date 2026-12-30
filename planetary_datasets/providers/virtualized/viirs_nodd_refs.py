r"""VIIRS JRR cloud, land-surface-temperature and snow-cover swaths, referenced in place.

``bkr/polar/viirs_nodd_refs.icechunk`` holds Icechunk chunk references (no pixel copied)
into NOAA's NODD products on the anonymous Google Cloud mirror
``gs://gcp-noaa-nesdis-{snpp,n20,n21}``. The same files are on ``s3://noaa-nesdis-*-pds``,
but AWS keeps the JRR and JPSSRR products only about 90 days (rolling deletion that began
2026-09), while the Google mirror keeps them from 2023, so references to it do not go stale.
Both buckets are read anonymously.

Products (``group`` under each satellite ``n21``, ``n20``, ``snpp``)::

    cloud_mask    VIIRS-JRR-CloudMask    768 x 3200  (750 m)   CloudMask, CloudProbability, ...
    cloud_height  VIIRS-JRR-CloudHeight  768 x 3200            CldTopHght, CldTopPres, ...
    cloud_base    VIIRS-JRR-CloudBase    768 x 3200            CldBaseHght, CldBasePres, ...
    cloud_layers, cloud_dcomp, cloud_ncomp, cloud_phase
                  VIIRS-JRR-CloudCoverLayers, CloudDCOMP, CloudNCOMP, CloudPhase (768 x 3200)
    lst           JPSSRR_LST             768 x 3200            LST, LST_Err, quality flags
    snow_cover    JPSSRR_SnowCover       1536 x 6400 (375 m)   SnowFraction, SnowMask, ...
    aod           VIIRS-JRR-AOD          768 x 3200            AOD550, AOD_channel, AngsExp1/2, ...
    adp           VIIRS-JRR-ADP          768 x 3200            Smoke, Dust, Ash, SmokeCon, ...

Granules (about 86 s of the swath) are stacked on a leading ``granule`` dimension whose value
is the granule start; every swath array of the product is kept raw (per-granule scalar
statistics, the 1-D ``Rows``/``Columns`` axes and arrays with a leading extra dimension such as
``ClrSkyOBS_RTM`` are left out). Index variables ride along on
the same dimension: ``granule_stop``, ``corner_lat``/``corner_lon`` (the four swath corners,
first/last scanline by first/last field of view, in the order of the file attributes),
``granule_name`` and ``product_version``. Days are written oldest first and a day is skipped
only once it is in the group attribute ``days_written``; a day that fails stops the run, so
``granule`` stays ascending. A day that is not after the group's last day (a late or
out-of-order day) goes to a sibling group ``<product>_late<n>``, itself ascending, never
reordered into the main group; readers combine the group and its late groups. One run at a
time writes the store: it claims the root attribute ``writer`` and releases it at the end.

    python -m planetary_datasets.providers.virtualized.viirs_nodd_refs --satellite n21 \\
        --product lst --start 2026-12-01 --end 2026-12-27

Licence: NOAA data disseminated through NODD are open to the public and can be used as desired;
NOAA requests attribution for unaltered data and that no endorsement is implied.
"""

from __future__ import annotations

import argparse
import datetime as dt
import os
import re
import secrets
import socket
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Sequence

import numpy as np
import obstore
import xarray as xr
from loguru import logger

from planetary_datasets.config import Config, get_config
from planetary_datasets.providers.odim.pvol import claim_writer, release_writer
from planetary_datasets.providers.virtualized.efire_viirs import (
    _RangedFile,
    _references,
    _text,
    _timestamp,
)

SATELLITES = {"n20": "NOAA-20", "snpp": "Suomi NPP", "n21": "NOAA-21"}
STORE = "bkr/polar/viirs_nodd_refs.icechunk"
#: Granule shape (lines, samples) of every product.
PRODUCTS = {
    "cloud_mask": ("VIIRS-JRR-CloudMask", (768, 3200)),
    "cloud_height": ("VIIRS-JRR-CloudHeight", (768, 3200)),
    "cloud_base": ("VIIRS-JRR-CloudBase", (768, 3200)),
    "cloud_layers": ("VIIRS-JRR-CloudCoverLayers", (768, 3200)),
    "cloud_dcomp": ("VIIRS-JRR-CloudDCOMP", (768, 3200)),
    "cloud_ncomp": ("VIIRS-JRR-CloudNCOMP", (768, 3200)),
    "cloud_phase": ("VIIRS-JRR-CloudPhase", (768, 3200)),
    "lst": ("JPSSRR_LST", (768, 3200)),
    "snow_cover": ("JPSSRR_SnowCover", (1536, 6400)),
    "aod": ("VIIRS-JRR-AOD", (768, 3200)),
    "adp": ("VIIRS-JRR-ADP", (768, 3200)),
}
FIRST_DAY = dt.date(2023, 1, 1)
LEDGER_ATTR = "days_written"
#: Group attribute mapping a day to the granules left out of it (unreadable or off the day).
LEFT_OUT_ATTR = "left_out_granules"
WORKERS = 12
#: Bytes per request while reading a granule's HDF5 metadata, and read rounds allowed.
BLOCK = 1 << 18
ROUNDS = 64
MANIFEST_GRANULES = 1100
LICENSE = "NOAA data disseminated through NODD are open to the public and can be used as desired."
ATTRIBUTION = (
    "NOAA NESDIS STAR JPSS Risk Reduction (JRR) products via the NOAA Open Data Dissemination "
    "program. Not endorsed by or affiliated with NOAA."
)
NOTE = (
    "Chunk references into NOAA's Google Cloud mirror; no pixel is copied. Scalar statistics "
    "and 1-D axes are left out."
)
CORNERS = (
    "geospatial_first_scanline_first_fov",
    "geospatial_first_scanline_last_fov",
    "geospatial_last_scanline_first_fov",
    "geospatial_last_scanline_last_fov",
)
_NAME = re.compile(
    r"^(?P<prod>.+?)_(?P<version>v\d+r\d+)_(?P<sat>\w+?)_s(?P<start>\d{15})_e(?P<stop>\d{15})"
    r"_c(?P<created>\d+)\.nc$"
)


def bucket(satellite: str) -> str:
    """The Google mirror bucket of ``satellite``."""
    return f"gcp-noaa-nesdis-{satellite}"


def group_path(satellite: str, product: str) -> str:
    """Group of ``product`` for ``satellite`` in the store."""
    return f"{satellite}/{product}"


def source(satellite: str) -> tuple[str, Any]:
    """URL prefix the references point at, and an anonymous object store reading it."""
    url = f"gs://{bucket(satellite)}"
    return url, obstore.store.from_url(url, skip_signature=True)


def open_store(config: Config, satellite: str, create: bool = True):
    """The store's repository, with the satellite's bucket as a virtual chunk container."""
    from planetary_datasets.providers.virtualized.virtual_repo import open_virtual_repo

    return open_virtual_repo(
        STORE,
        virtual_buckets=[f"gs://{bucket(s)}" for s in SATELLITES],
        split_size=MANIFEST_GRANULES,
        split_dim="granule",
        config=config,
        create=create,
    )


def _children(store, prefix: str) -> list[str]:
    listed = obstore.list_with_delimiter(store, prefix=prefix)
    return sorted(p.rstrip("/").rsplit("/", 1)[-1] for p in listed["common_prefixes"])


def available_days(store, product: str) -> list[dt.date]:
    """Every day the product has a folder for."""
    root = PRODUCTS[product][0]
    days = []
    for year in _children(store, f"{root}/"):
        for month in _children(store, f"{root}/{year}/"):
            for day in _children(store, f"{root}/{year}/{month}/"):
                try:
                    days.append(dt.date(int(year), int(month), int(day)))
                except ValueError:
                    continue
    return sorted(days)


#: Attributes copied onto every array: the packing (``scale_factor``, ``add_offset``), the
#: valid range and the CF descriptors a reader needs to decode the integers. The fill value
#: travels in the array metadata itself.
CARRIED_ATTRS = (
    "long_name",
    "standard_name",
    "units",
    "flag_meanings",
    "flag_values",
    "flag_masks",
    "scale_factor",
    "add_offset",
    "valid_range",
    "valid_min",
    "valid_max",
    "comment",
)


def day_granules(store, product: str, day: dt.date) -> list[tuple[str, str]]:
    """``(start, key)`` of each granule of ``day`` by start; a reprocessed one keeps the newest."""
    folder = f"{PRODUCTS[product][0]}/{day:%Y/%m/%d}/"
    newest: dict[str, tuple[str, str]] = {}
    for batch in obstore.list(store, prefix=folder):
        for item in batch:
            name = item["path"].rsplit("/", 1)[-1]
            match = _NAME.match(name)
            if match and (
                match["start"] not in newest or match["created"] > newest[match["start"]][0]
            ):
                newest[match["start"]] = (match["created"], item["path"])
    return [(start, key) for start, (_, key) in sorted(newest.items())]


def _attr(value: Any) -> Any:
    """An HDF5 attribute as a JSON-friendly value (numpy scalars and arrays as lists)."""
    value = _text(value)
    if isinstance(value, np.ndarray):
        value = value.tolist()
        return value[0] if len(value) == 1 else value
    return value.item() if isinstance(value, np.generic) else value


def _swath_references(f, shape: tuple[int, int], url: str) -> tuple[dict, dict]:
    """Chunk references and attributes of every gzip swath array of an open granule."""
    arrays, attrs = {}, {}
    for name, dataset in f.items():
        if not hasattr(dataset, "chunks") or dataset.ndim < 2:
            continue
        if tuple(dataset.shape[:2]) != shape:
            continue
        fill = dataset.attrs.get("_FillValue")
        arrays[name] = (
            _references(dataset, url, None if fill is None else np.ravel(fill)[0].item()),
            dataset.shape[2:],
        )
        attrs[name] = {k: _attr(v) for k, v in dataset.attrs.items() if k in CARRIED_ATTRS}
        if fill is not None:
            attrs[name]["missing_value"] = _attr(fill)
    return arrays, attrs


def _read(store, key: str, url: str, shape: tuple[int, int]) -> tuple[dict, dict, dict]:
    """Swath references and file attributes of one granule, reading metadata in rounds.

    A block not yet fetched reads as zeros and is noted; the noted blocks are fetched
    together and the read repeats until one misses nothing (see ``_RangedFile``).
    """
    import h5py

    file = _RangedFile(store, key, BLOCK)
    for _ in range(ROUNDS):
        file.missing = set()
        try:
            with h5py.File(file) as f:
                arrays, attrs = _swath_references(f, shape, url)
                fattrs = {
                    k: _text(v)
                    for k, v in f.attrs.items()
                    if k.startswith(("geospatial_f", "geospatial_l", "time_cov"))
                }
            error = None
        except Exception as exc:  # noqa: BLE001 - zeros were read where blocks are missing
            arrays, attrs, fattrs, error = {}, {}, {}, exc
        if not file.missing:
            if error is not None:
                raise error
            return arrays, attrs, fattrs
        file.fetch(file.missing)
    raise RuntimeError(f"{key}: metadata still missing after {ROUNDS} reads")


def _scalar(value: Any) -> float:
    return float(np.asarray(value).ravel()[0])


def open_granule(url_base: str, store, product: str, key: str) -> tuple[xr.Dataset | None, str]:
    """One granule as a one-step dataset of references, or ``None`` and the reason."""
    name = key.rsplit("/", 1)[-1]
    match = _NAME.match(name)
    shape = PRODUCTS[product][1]
    try:
        arrays, attrs, fattrs = _read(store, key, f"{url_base}/{key}", shape)
        data_vars = {}
        for var, (manifest, extra) in arrays.items():
            dims = ("granule", "y", "x", *(f"{var}_dim{i}" for i in range(len(extra))))
            data_vars[var] = xr.DataArray(manifest, dims=dims, attrs=attrs[var])
        ds = xr.Dataset(
            data_vars,
            coords={"granule": np.array([_timestamp(match["start"])], dtype="datetime64[ns]")},
        )
        ds["granule_stop"] = (
            "granule",
            np.array([_timestamp(match["stop"])], dtype="datetime64[ns]"),
        )
        ds["corner_lat"] = (
            ("granule", "corner"),
            np.array([[_scalar(fattrs[f"{c}_lat"]) for c in CORNERS]], dtype="float32"),
        )
        ds["corner_lon"] = (
            ("granule", "corner"),
            np.array([[_scalar(fattrs[f"{c}_lon"]) for c in CORNERS]], dtype="float32"),
        )
        ds["granule_name"] = ("granule", np.array([name], dtype=str))
        ds["product_version"] = ("granule", np.array([match["version"]], dtype=str))
        ds["granule_created"] = ("granule", np.array([match["created"]], dtype=str))
    except Exception as exc:  # noqa: BLE001 - one unreadable granule must not stop the day
        return None, f"{name}: {type(exc).__name__}: {exc}"
    return ds, ""


def _group_attrs(repo, group: str) -> dict:
    """Attributes of ``group``; ``{}`` only when the group does not exist yet.

    Any other error (a transient store failure) is raised, so a day is never written as if
    the group were empty.
    """
    import zarr
    from zarr.errors import GroupNotFoundError

    try:
        return dict(
            zarr.open_group(repo.readonly_session("main").store, path=group, mode="r").attrs
        )
    except GroupNotFoundError:
        return {}


def ragged_arrays(store, group: str) -> dict[str, int]:
    """Arrays of ``group`` whose length along ``granule`` differs from ``granule``'s."""
    import zarr

    node = zarr.open_group(store, path=group, mode="r")
    total = node["granule"].shape[0]
    out = {}
    for name, array in node.arrays():
        dims = tuple(array.metadata.dimension_names or ())
        if "granule" in dims and array.shape[dims.index("granule")] != total:
            out[name] = int(array.shape[dims.index("granule")])
    return out


def rebuild_granule_created(repo, groups: Sequence[str]) -> dict[str, dict[str, int]]:
    """Give ``granule_created`` one entry per granule again, from ``granule_name``'s ``_c``.

    In the ``lst`` groups the first days were written without ``granule_created``, so it
    starts late and every later append kept it misaligned with ``granule``. The creation time
    is also the ``_c`` field of the granule's file name, so the missing rows are recovered
    exactly. Every stored row must equal the name's field at its granule, or nothing is
    written. Each group's array is rewritten whole (same chunks, codecs, attributes and
    dimension), in one commit with a ``revisions`` entry in the group's attributes; the old
    array stays in the snapshot history. Only those groups change, so the commit rebases past
    writers of other groups.

    Returns:
        Group -> ``granules`` (rows now) and ``recovered`` (rows rebuilt from names).

    Raises:
        RuntimeError: A stored row does not match the name, or the array is longer than
            ``granule``.
    """
    import json

    import icechunk
    import zarr

    session = repo.writable_session("main")
    before = session.snapshot_id
    out: dict[str, dict[str, int]] = {}
    for group in groups:
        node = zarr.open_group(session.store, path=group, mode="r+")
        names = [str(n) for n in node["granule_name"][...].tolist()]
        old = node["granule_created"]
        stored = [str(c) for c in old[...].tolist()]
        full = []
        for name in names:
            match = _NAME.search(name)
            if match is None:
                raise RuntimeError(f"{group}: {name!r} has no _c field")
            full.append(match["created"])
        late = len(full) - len(stored)
        if late < 0:
            raise RuntimeError(f"{group}: granule_created is longer than granule")
        if full[late:] != stored:
            raise RuntimeError(f"{group}: stored granule_created does not match the names")
        out[group] = {"granules": len(full), "recovered": late}
        if not late:
            continue
        new = node.create_array(
            "granule_created",
            shape=(len(full),),
            chunks=old.chunks,
            dtype=old.dtype,
            fill_value=old.fill_value,
            dimension_names=old.metadata.dimension_names,
            attributes=dict(old.attrs),
            compressors=old.compressors,
            filters=old.filters,
            serializer=old.serializer,
            overwrite=True,
        )
        new[...] = np.asarray(full, dtype=old.dtype)
        if [str(c) for c in node["granule_created"][...].tolist()] != full:
            raise RuntimeError(f"{group}: rebuilt granule_created does not read back")
        stored_revisions = node.attrs.get("revisions", "[]")
        revisions = json.loads(stored_revisions) if isinstance(stored_revisions, str) else []
        revisions.append(
            {
                "date": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%MZ"),
                "change": f"granule_created rebuilt to all {len(full)} granules; the first "
                f"{late}, never written, recovered from granule_name's _c field",
                "from_snapshot": before,
            }
        )
        node.attrs["revisions"] = json.dumps(revisions)
    if any(v["recovered"] for v in out.values()):
        session.commit(
            f"granule_created rebuilt from granule_name in {sorted(out)}",
            rebase_with=icechunk.ConflictDetector(),
        )
    return out


def written_days(repo, group: str) -> list[str]:
    """Days the group's ledger lists, ascending."""
    return sorted(_group_attrs(repo, group).get(LEDGER_ATTR, []))


def late_groups(repo, group: str) -> list[str]:
    """Paths of the ``<group>_late<n>`` groups of ``group``, in order of ``n``."""
    import zarr
    from zarr.errors import GroupNotFoundError

    satellite, product = group.rsplit("/", 1)
    try:
        root = zarr.open_group(repo.readonly_session("main").store, path=satellite, mode="r")
    except GroupNotFoundError:
        return []
    names = [k for k in root.group_keys() if re.fullmatch(rf"{product}_late\d+", k)]
    return [f"{satellite}/{k}" for k in sorted(names, key=lambda k: int(k.rsplit("late", 1)[1]))]


def all_written_days(repo, group: str) -> set[str]:
    """Days written to ``group`` or to any of its late groups."""
    days = set(written_days(repo, group))
    for late in late_groups(repo, group):
        days |= set(written_days(repo, late))
    return days


def target_group(repo, group: str, day: dt.date) -> str:
    """The group ``day`` belongs in: ``group`` if it is after its last day, else a late group.

    A day that is not after the last day of ``group`` goes to the first ``<group>_late<n>``
    whose last day is before it, or to a new one, so every group stays ascending in time and
    nothing is reordered or refused.
    """
    done = written_days(repo, group)
    if not done or day.isoformat() > done[-1]:
        return group
    lates = late_groups(repo, group)
    for late in lates:
        tail = written_days(repo, late)
        if not tail or day.isoformat() > tail[-1]:
            return late
    number = max([int(late.rsplit("late", 1)[1]) for late in lates], default=0) + 1
    return f"{group}_late{number}"


def write_day(
    satellite: str, product: str, day: dt.date, config: Config, workers: int = WORKERS
) -> int:
    """Reference one day's granules in one commit. Returns granules written.

    A day that is not after the group's last day is written to a ``<group>_late<n>`` group
    (see :func:`target_group`).

    Raises:
        RuntimeError: No granule could be opened.
    """
    import icechunk
    import zarr

    url_base, store = source(satellite)
    group = group_path(satellite, product)
    granules = day_granules(store, product, day)
    outside = [k for s_, k in granules if _timestamp(s_).date() != day]
    granules = [(s_, k) for s_, k in granules if _timestamp(s_).date() == day]
    if not granules:
        logger.warning(f"{group} {day}: no granules")
        return 0
    with ThreadPoolExecutor(workers) as pool:
        opened = list(pool.map(lambda g: open_granule(url_base, store, product, g[1]), granules))
    parts = [ds for ds, _ in opened if ds is not None]
    left_out = [why for ds, why in opened if ds is None] + [
        f"{k.rsplit('/', 1)[-1]}: starts outside {day}" for k in outside
    ]
    for why in left_out:
        logger.warning(f"{group} {day}: left out {why}")
    if not parts:
        raise RuntimeError(f"{group} {day}: no granule could be opened")
    ds = xr.concat(
        parts,
        dim="granule",
        data_vars="minimal",
        coords="minimal",
        compat="override",
        combine_attrs="override",
    )
    repo = open_store(config, satellite)
    main_group, group = group, target_group(repo, group, day)
    if group != main_group:
        logger.warning(f"{main_group}: {day} is not after its last day; writing it to {group}")
    attrs_now = _group_attrs(repo, group)
    done = sorted(attrs_now.get(LEDGER_ATTR, []))
    if day.isoformat() in all_written_days(repo, main_group):
        raise RuntimeError(f"{main_group}: {day} is already written")
    session = repo.writable_session("main")
    if done:
        short = ragged_arrays(session.store, group)
        if short:
            # An append grows every array by the day's granules, so a short array would stay
            # misaligned with ``granule`` for good (as granule_created once was in lst).
            raise RuntimeError(f"{group}: arrays shorter than granule, not appending: {short}")
    ds.vz.to_icechunk(session.store, group=group, **({"append_dim": "granule"} if done else {}))
    root = zarr.open_group(session.store, path=group, mode="a")
    root.attrs.update(
        {
            LEDGER_ATTR: [*done, day.isoformat()],
            LEFT_OUT_ATTR: {
                **attrs_now.get(LEFT_OUT_ATTR, {}),
                **({day.isoformat(): left_out} if left_out else {}),
            },
            "title": f"VIIRS {product} swaths, {SATELLITES[satellite]}, references into NODD",
            "platform": SATELLITES[satellite],
            "source": f"gs://{bucket(satellite)}/{PRODUCTS[product][0]}/ (mirror of "
            f"s3://noaa-nesdis-{satellite}-pds)",
            "license": LICENSE,
            "attribution": ATTRIBUTION,
            "note": NOTE,
        }
    )
    session.commit(
        f"{group}: {day} ({ds.sizes['granule']} granules, {len(left_out)} left out)",
        rebase_with=icechunk.ConflictDetector(),
    )
    logger.info(f"{group} {day}: {ds.sizes['granule']} granules")
    return int(ds.sizes["granule"])


def run(
    satellite: str,
    product: str,
    config: Config,
    start: dt.date | None = None,
    end: dt.date | None = None,
    workers: int = WORKERS,
    writer: str | None = None,
) -> int:
    """Write every unwritten day of ``[start, end]`` oldest first; the first failure stops it.

    The run claims the store as its one writer (root attribute ``writer``) for its duration and
    releases it afterwards. The claim is store-wide: it covers every satellite and product, so
    only one run writes ``viirs_nodd_refs.icechunk`` at a time. ``writer`` is only a label; the
    claimed name is ``label@host:pid:token`` with a random token, so two runs never share a
    name. A claim left by a run that died stays until released with ``--release-writer NAME``.
    Readers must combine a product's group with its ``<product>_late<n>`` groups.

    Raises:
        WriterError: Another writer holds the store.
    """
    _, store = source(satellite)
    repo = open_store(config, satellite)
    name = writer_name(writer)
    claim_writer(repo, name)
    try:
        group = group_path(satellite, product)
        done = all_written_days(repo, group)
        days = [
            d
            for d in available_days(store, product)
            if (start is None or d >= start) and (end is None or d <= end)
        ]
        total, began = 0, time.monotonic()
        for i, day in enumerate([d for d in days if d.isoformat() not in done], 1):
            total += write_day(satellite, product, day, config, workers)
            logger.info(f"{group}: day {i}, {(time.monotonic() - began) / i:.0f} s/day")
        return total
    finally:
        try:
            release_writer(repo, name)
        except Exception as error:
            logger.error(f"could not release writer claim {name!r}: {error!r}")


def writer_name(label: str | None = None) -> str:
    """A claim name ``label@host:pid:token``, unique to this run."""
    return (
        f"{label or 'viirs_nodd_refs'}@{socket.gethostname()}:{os.getpid()}:{secrets.token_hex(4)}"
    )


def release_claim(config: Config, satellite: str, name: str) -> int:
    """Clear a stale claim ``name``; the exit code (0 released, 1 refused).

    Advisory only: it cannot prove the claiming run is dead. It refuses when ``name`` is not the
    held claim, and when the claim names a process that is alive on this host.
    """
    import zarr

    repo = open_store(config, satellite, create=False)
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    held = root.attrs.get("writer") or ""
    if held != name:
        print(f"refusing: the store's writer is {held!r}, not {name!r}")
        return 1
    found = re.search(r"@(?P<host>[^:@]+):(?P<pid>\d+)", name)
    if found and found["host"] == socket.gethostname():
        try:
            os.kill(int(found["pid"]), 0)
        except ProcessLookupError:
            pass
        except PermissionError:
            print(f"refusing: process {found['pid']} is alive on this host")
            return 1
        else:
            print(f"refusing: process {found['pid']} is alive on this host")
            return 1
    print("warning: releasing is advisory; make sure no run still writes the store")
    release_writer(repo, name)
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    """Command line: reference the unwritten days of one satellite and product."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--satellite", required=True, choices=sorted(SATELLITES))
    parser.add_argument("--product", required=True, choices=sorted(PRODUCTS))
    parser.add_argument("--start", type=dt.date.fromisoformat, default=FIRST_DAY)
    parser.add_argument("--end", type=dt.date.fromisoformat)
    parser.add_argument("--workers", type=int, default=WORKERS)
    parser.add_argument("--writer", help="label of the claim (made unique with host, pid, token)")
    parser.add_argument(
        "--release-writer", metavar="NAME", help="clear the stale claim NAME exactly and exit"
    )
    args = parser.parse_args(argv)
    if args.release_writer:
        return release_claim(get_config(), args.satellite, args.release_writer)
    total = run(
        args.satellite, args.product, get_config(), args.start, args.end, args.workers, args.writer
    )
    logger.info(f"{args.satellite}/{args.product}: {total:,} granule(s) referenced")
    return 0


if __name__ == "__main__":
    sys.exit(main())
