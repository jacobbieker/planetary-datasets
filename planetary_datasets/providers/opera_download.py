r"""Fetch one hour of EUMETNET OPERA radar composites and stage it as netCDF.

This is the download half of the OPERA pipeline; :mod:`planetary_datasets.providers.opera`
is the processing half, and reads the files this writes.

It runs inside the ``docker/earth2studio`` image rather than the project environment. The
ODIM HDF5 decoding comes from NVIDIA's ``earth2studio``, which pulls in ``torch`` and pins
``netcdf4<1.7.3``, neither of which fits the project environment. The module therefore
imports nothing from ``planetary_datasets`` but its sibling downloader, which the image
ships too, and defers its ``earth2studio`` import to the point of use, so the project can
still import the product definitions from it.

Two products, each matching an existing store:

``rainfall``
    Instantaneous rain rate and the one-hour accumulation, every 15 minutes. The
    accumulation is in metres, as ``earth2studio`` reports it.
``dbz``
    Composite reflectivity every 5 minutes. Only the CIRRUS/NIMBUS era (from July 2024) is
    on the 1 km grid, and earlier hours are on a different one, so they are refused.

Each frame is read from EUMETSAT's monthly archive bucket, falling back to the live
two-day cache, ECMWF's rolling backup of it and last the original CloudFerro archive for
a file the first lacks (see :func:`mirror_bases`); an hour is only reported unavailable
when none of them has any of its frames.

Each hour is written to ``<target>/<product>/YYYY/MM/DD/opera_<product>_<YYYYMMDDhhmm>.nc``
via a temporary file, so the processing step never sees a partial write.

Run it as::

    python -m planetary_datasets.providers.opera_download \
        --product rainfall --time 2026-09-29T06:00 --target /data/opera

Under Dagster Pipes it also reports what it staged back to the launching asset.
"""

from __future__ import annotations

import argparse
import dataclasses
import datetime as dt
import os
import pathlib
import sys
from typing import Any, Awaitable, Callable, Sequence

from loguru import logger

# The sibling downloader ships in the same image, so its helpers are shared rather than
# copied; it too imports nothing else from planetary_datasets.
from planetary_datasets.providers.earth2studio_download import (
    pipes_metadata,
    to_naive_utc,
    write_netcdf,
)

DEFAULT_TARGET = "/data/opera"

#: Start of the CIRRUS/NIMBUS era: 5-minute composites, and reflectivity on a 1 km grid.
CIRRUS_START = dt.datetime(2024, 7, 1)


@dataclasses.dataclass(frozen=True)
class Product:
    """One OPERA store's worth of variables.

    Attributes:
        name: Short name, used in paths and asset names.
        variables: Output variable name -> ``earth2studio`` OPERA lexicon name.
        units: Output variable name -> units.
        step_minutes: Spacing of the frames within the hour.
        earliest: First hour this product can be fetched for.
    """

    name: str
    variables: dict[str, str]
    units: dict[str, str]
    step_minutes: int
    earliest: dt.datetime

    def frame_times(self, hour: dt.datetime) -> list[dt.datetime]:
        """The frame times making up the hour starting at ``hour``."""
        return [hour + dt.timedelta(minutes=m) for m in range(0, 60, self.step_minutes)]


PRODUCTS: dict[str, Product] = {
    "rainfall": Product(
        name="rainfall",
        variables={"rainfall_rate": "tprate", "accumulated_rainfall_1hour": "tp01"},
        units={"rainfall_rate": "mm h-1", "accumulated_rainfall_1hour": "m"},
        step_minutes=15,
        # The OPERA archive starts in October 2011, but the ODYSSEY files before 2018 were
        # never part of the store this feeds.
        earliest=dt.datetime(2018, 1, 1),
    ),
    "dbz": Product(
        name="dbz",
        variables={"dbz": "refc"},
        units={"dbz": "dBZ"},
        step_minutes=5,
        earliest=CIRRUS_START,
    ),
}


class IncompleteHour(RuntimeError):
    """Some of an hour's frames could not be fetched."""


class HourUnavailable(IncompleteHour):
    """The archive has no file for any frame of the hour: not an error worth retrying."""


#: Exit status when the archive has nothing for the hour, so the caller can stop asking.
EXIT_UNAVAILABLE = 3


def staged_path(target: str | os.PathLike, product: str, hour: dt.datetime) -> pathlib.Path:
    """Where an hour of ``product`` is staged under ``target``."""
    return (
        pathlib.Path(target)
        / product
        / hour.strftime("%Y/%m/%d")
        / f"opera_{product}_{hour:%Y%m%d%H%M}.nc"
    )


#: EUMETSAT's object store, which has held the archive since CloudFerro's 2026-11-11 outage.
EUMETSAT_ENDPOINT = "https://s3.r1.cloud.eumetsat.int"
#: One anonymous bucket per month (from 2018 at least), with CloudFerro's key layout.
MONTHLY_ARCHIVE = EUMETSAT_ENDPOINT + "/openradar-archive-{month}"
#: The last two days or so, same layout; it has hours the monthly bucket lacks.
LIVE_CACHE = EUMETSAT_ENDPOINT + "/openradar-24h"
#: ECMWF's rolling copy of the live cache: a few weeks, same layout.
ECMWF_BACKUP = "https://object-store.os-api.cci1.ecmwf.int/openradar-24h-backup"
#: The original archive, which earth2studio builds its URLs on. It stopped growing on
#: 2026-11-11 but still serves what it has, so it is asked last.
CLOUDFERRO_ARCHIVE = "https://s3.waw3-1.cloudferro.com/openradar-archive"
#: Comma-separated base URLs asked after all of the above, for a copy kept elsewhere once
#: the rolling caches have dropped it: for instance a directory in the archive's layout
#: served over plain HTTP on the docker host.
EXTRA_MIRRORS_ENV = "OPERA_EXTRA_MIRRORS"


def mirror_bases(key: str) -> list[str]:
    """The base URLs to look for archive ``key`` under, in the order they are asked.

    Args:
        key: Key relative to the archive root, ``YYYY/MM/DD/OPERA/COMP/OPERA@...h5``.
            Any bases in ``$OPERA_EXTRA_MIRRORS`` come last.
    """
    year, month = key.split("/", 2)[:2]
    bases = [
        MONTHLY_ARCHIVE.format(month=f"{year}{month}"),
        LIVE_CACHE,
        ECMWF_BACKUP,
        CLOUDFERRO_ARCHIVE,
        *(b.strip().rstrip("/") for b in os.environ.get(EXTRA_MIRRORS_ENV, "").split(",")),
    ]
    return [base for base in bases if base]


async def read_from_mirrors(
    key: str,
    open_store: Callable[[str], Any],
    read: Callable[[Any, str], Awaitable[bytes]],
) -> bytes:
    """Read ``key`` from the first of :func:`mirror_bases` that has it.

    Only a missing file moves on to the next base; any other error is raised as it is,
    for the caller's retries.

    Args:
        key: Key relative to the archive root.
        open_store: Base URL -> store to read it through.
        read: Coroutine reading a whole key from a store, raising ``FileNotFoundError``
            for one it does not have.

    Raises:
        FileNotFoundError: No base has the file.
    """
    bases = mirror_bases(key)
    for base in bases:
        try:
            return await read(open_store(base), key)
        except FileNotFoundError:
            logger.debug(f"OPERA: no {key} under {base}")
    raise FileNotFoundError(f"OPERA: {key} is in none of {bases}")


def _opera_source():
    """Build the OPERA source, which only the container has ``earth2studio`` for.

    earth2studio's own source reads CloudFerro only. This one keeps its decoding and
    builds the same keys, but reads each through :func:`read_from_mirrors`. Files go
    straight from memory to the decoder: with ``cache=False`` earth2studio would only
    write them to a scratch directory and delete it.
    """
    from earth2studio.data import OPERA
    from earth2studio.data import opera as e2s_opera
    from earth2studio.data.utils import obstore_read_range, obstore_store_from_url

    class MirroredOPERA(OPERA):
        async def _async_init(self) -> None:
            self._stores: dict[str, Any] = {}
            self.store = self._open(LIVE_CACHE)

        def _open(self, base: str) -> Any:
            if base not in self._stores:
                # An extra mirror may be plain HTTP, which obstore refuses unless told.
                options = {"pool_max_idle_per_host": str(self._async_workers)}
                if base.startswith("http://"):
                    options["allow_http"] = "true"
                self._stores[base] = obstore_store_from_url(base, client_options=options)
            return self._stores[base]

        async def fetch_array(self, task: Any) -> Any:
            key = task.url.removeprefix(e2s_opera._ARCHIVE_BASE + "/")
            data = await read_from_mirrors(key, self._open, obstore_read_range)
            return self._decode_odim_h5(data, task.odim_quantity)

    return MirroredOPERA(cache=False, verbose=False)


def _not_found(exc: BaseException) -> bool:
    """Whether ``exc`` (or what it wraps) says the archive has no such file."""
    while exc is not None:
        if isinstance(exc, FileNotFoundError):
            return True
        exc = exc.__cause__ or exc.__context__
    return False


def fetch_hour(
    product: Product, hour: dt.datetime, source: Callable | None = None
) -> tuple[Any, list[dt.datetime], list[tuple[dt.datetime, str]], bool]:
    """Fetch every frame of one hour.

    The whole hour is requested in one call, which earth2studio fetches concurrently.
    Only if that fails is it retried frame by frame, and a frame that fails is retried
    variable by variable: the archive can lack one quantity of a frame and not the other
    (before 2024 whole hours have the rain rate but no accumulation), and a variable it
    lacks is filled with NaN rather than losing the frame.

    Returns:
        The hour as an ``xarray.Dataset`` (``None`` if no frame could be fetched), the
        frame times with nothing at all, the ``(time, variable)`` pairs filled with NaN,
        and whether every failure was the archive reporting a file it does not have.
    """
    import numpy as np
    import xarray as xr

    source = source or _opera_source()
    lexicon = list(product.variables.values())
    frames = product.frame_times(hour)
    missing: list[dt.datetime] = []
    gaps: list[tuple[dt.datetime, str]] = []
    absent = True
    try:
        array = source(frames, lexicon)
    except Exception as exc:  # noqa: BLE001 - earth2studio surfaces I/O errors as many types
        logger.warning(f"OPERA {product.name} {hour:%Y-%m-%dT%H}: {exc}; retrying per frame")
        absent &= _not_found(exc)
        found: dict[tuple[dt.datetime, str], Any] = {}
        for when in frames:
            try:
                whole = source([when], lexicon)
                for code in lexicon:
                    found[when, code] = whole.sel(variable=[code])
                continue
            except Exception as frame_exc:  # noqa: BLE001 - as above
                absent &= _not_found(frame_exc)
            for code in lexicon if len(lexicon) > 1 else ():
                try:
                    found[when, code] = source([when], [code])
                except Exception as var_exc:  # noqa: BLE001 - as above
                    absent &= _not_found(var_exc)
            if not any((when, code) in found for code in lexicon):
                logger.warning(f"OPERA {product.name} {when:%Y-%m-%dT%H:%M}: no file at all")
                missing.append(when)
        if not found:
            return None, missing, gaps, absent
        # A variable a frame lacks takes the shape of the same variable elsewhere in the
        # hour, else of the frame's other variables; it never invents a grid.
        templates = {code: a for (_, code), a in found.items()}
        parts = []
        for when in frames:
            if when in missing:
                continue
            pieces = []
            for code in lexicon:
                piece = found.get((when, code))
                if piece is None:
                    like = templates.get(code)
                    if like is None:
                        like = next(a for (t, _), a in found.items() if t == when)
                    piece = xr.full_like(like, np.nan, dtype="float32").assign_coords(
                        time=[when], variable=[code]
                    )
                    gaps.append((when, code))
                    logger.warning(
                        f"OPERA {product.name} {when:%Y-%m-%dT%H:%M}: no {code}; filled with NaN"
                    )
                pieces.append(piece)
            parts.append(xr.concat(pieces, dim="variable", join="exact", coords="minimal"))
        # Every frame carries the same grid; compare it once rather than per frame.
        array = xr.concat(parts, dim="time", join="exact", coords="minimal", compat="override")

    ds = xr.Dataset(
        {name: array.sel(variable=code, drop=True) for name, code in product.variables.items()}
    )
    ds = ds.rename({"_lat": "latitude", "_lon": "longitude"})
    for name, units in product.units.items():
        ds[name].attrs.update(units=units, opera_variable=product.variables[name])
    ds.attrs.update(
        source="EUMETNET OPERA composite, via earth2studio",
        product=product.name,
        crs=("+proj=laea +lat_0=55.0 +lon_0=10.0 +x_0=1950000.0 +y_0=-2100000.0 +ellps=WGS84"),
    )
    return ds, missing, gaps, False


def download_opera(
    product: str,
    hour: str | dt.datetime,
    target: str | os.PathLike,
    allow_partial: bool = False,
    source: Callable | None = None,
) -> dict[str, Any]:
    """Fetch one hour of ``product`` and stage it under ``target``.

    Args:
        product: A key of :data:`PRODUCTS`.
        hour: Start of the hour, UTC. A naive value is taken as UTC.
        target: Staging root.
        allow_partial: Stage an hour with some frames missing instead of failing.
        source: Stand-in for the ``earth2studio`` OPERA source, for tests.

    Returns:
        A JSON-serialisable summary of what was staged.

    Raises:
        IncompleteHour: When frames are missing and ``allow_partial`` is False, or when
            none could be fetched at all.
    """
    spec = PRODUCTS[product]
    hour = to_naive_utc(hour)
    if hour.minute or hour.second or hour.microsecond:
        raise ValueError(f"{hour} is not the start of an hour")
    if hour < spec.earliest:
        raise ValueError(f"OPERA {product} is only staged from {spec.earliest:%Y-%m-%d}")

    ds, missing, gaps, absent = fetch_hour(spec, hour, source)
    label = f"OPERA {product} {hour:%Y-%m-%dT%H:%M}"
    if ds is None:
        if absent:
            raise HourUnavailable(f"{label}: no frames could be fetched; the archive has none")
        raise IncompleteHour(f"{label}: no frames could be fetched")
    if missing and not allow_partial:
        raise IncompleteHour(
            f"{label}: missing {len(missing)} of {len(spec.frame_times(hour))} frames: "
            + ", ".join(f"{t:%H:%M}" for t in missing)
        )

    path = write_netcdf(ds, staged_path(target, product, hour))
    summary = {
        "product": product,
        "hour": f"{hour:%Y-%m-%dT%H:%M}",
        "path": str(path),
        "frames": int(ds.sizes["time"]),
        "missing_frames": [f"{t:%H:%M}" for t in missing],
        "filled_variables": [f"{t:%H:%M} {code}" for t, code in gaps],
        "grid": [int(ds.sizes["y"]), int(ds.sizes["x"])],
    }
    logger.info(f"{label}: staged {summary}")
    return summary


def _parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--product", required=True, choices=sorted(PRODUCTS))
    parser.add_argument("--time", required=True, help="Start of the hour, ISO 8601, UTC.")
    parser.add_argument(
        "--target",
        default=os.environ.get("OPERA_ARCHIVE_DIR", DEFAULT_TARGET),
        help=f"Staging root (default: $OPERA_ARCHIVE_DIR or {DEFAULT_TARGET}).",
    )
    parser.add_argument(
        "--allow-partial", action="store_true", help="Stage an hour with frames missing."
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    """Command-line entry point; reports through Dagster Pipes when launched by it."""
    args = _parse_args(argv)

    def run() -> dict[str, Any]:
        return download_opera(
            args.product, args.time, args.target, allow_partial=args.allow_partial
        )

    if not os.environ.get("DAGSTER_PIPES_CONTEXT"):
        try:
            run()
        except HourUnavailable as exc:
            logger.warning(str(exc))
            return EXIT_UNAVAILABLE
        return 0

    from dagster_pipes import open_dagster_pipes

    with open_dagster_pipes() as pipes:
        pipes.report_asset_materialization(metadata=pipes_metadata(run()))
    return 0


if __name__ == "__main__":
    sys.exit(main())
