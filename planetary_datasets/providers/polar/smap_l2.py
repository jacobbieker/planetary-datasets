"""SMAP L2 half-orbit soil moisture (near real time), indexed and read in place.

NSIDC's ``SPL2SMP_NRT`` (v107, from 2025-06-26) holds one HDF5 per half-orbit, about 1.4 MB and
some 14,000 retrievals on the 36 km EASE-Grid 2.0, about 3 hours after observation. The
retrievals are a ragged 1-D list (their count differs from file to file), which a fixed Zarr
chunk grid cannot reference without padding, and a file is small enough to read whole, so
nothing is mirrored. Instead:

* :func:`index_day` / :func:`append_day` keep a small granule index, one row per half-orbit, in
  ``bkr/polar/smap_l2_nrt_index.icechunk`` (granule name, start, end, orbit, direction, size,
  footprint box, Earthdata link; ascending in ``time`` = the start). The science product
  ``SPL2SMP`` can be indexed with the same functions (``collection=`` argument).
* :func:`open_granule` reads one half-orbit in place through the Earthdata login (``~/.netrc`` or
  ``EARTHDATA_USERNAME``/``EARTHDATA_PASSWORD``) into an ``xarray.Dataset`` on a ``retrieval``
  dimension, every variable of the ``Soil_Moisture_Retrieval_Data`` group as published (fill
  values such as -9999 are kept; ``tb_time_utc`` is decoded to ``time``).

Licence: NASA EOSDIS open data, "freely, openly, and fully available to use without
restrictions, provided that you cite the data" (https://nsidc.org/about/use_copyright.html).
Citation: Chan, S., et al. SMAP Near Real-time L2 Radiometer Half-Orbit 36 km EASE-Grid Soil
Moisture, Version 107. NASA NSIDC DAAC.

    python -m planetary_datasets.providers.polar.smap_l2 --start 2025-06-26 --end 2026-12-27
"""

from __future__ import annotations

import argparse
import io
import re
from typing import Any, Sequence

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.common.earthdata import EarthdataHttpStore, granules
from planetary_datasets.common.period_index import append_period

#: Index store of each collection: the near-real-time product (about the last month) and the
#: science product (reprocessed, from 2015-03-31, a few days to weeks behind).
STORE_PREFIXES = {
    "nrt": "bkr/polar/smap_l2_nrt_index.icechunk",
    "science": "bkr/polar/smap_l2_index.icechunk",
}
COLLECTIONS = {"nrt": ("SPL2SMP_NRT", "107"), "science": ("SPL2SMP", "009")}
GROUP = "Soil_Moisture_Retrieval_Data"
LICENSE = (
    "NASA EOSDIS open data: freely, openly, and fully available to use without restrictions, "
    "provided that you cite the data; reading needs an Earthdata login"
)
_TITLES = {
    "nrt": "SMAP L2 Radiometer Half-Orbit 36 km EASE-Grid Soil Moisture, Near Real-time",
    "science": "SMAP L2 Radiometer Half-Orbit 36 km EASE-Grid Soil Moisture",
}
_CITATIONS = {
    "nrt": "Chan, S., et al. SMAP Near Real-time L2 Radiometer Half-Orbit 36 km EASE-Grid Soil "
    "Moisture, Version 107. NASA NSIDC DAAC.",
    "science": "SMAP L2 Radiometer Half-Orbit 36 km EASE-Grid Soil Moisture, Version 9. NASA "
    "National Snow and Ice Data Center DAAC (https://nsidc.org/data/spl2smp/versions/9).",
}


def attrs_for(collection: str) -> dict:
    """Store attributes of one collection's index, built from :data:`COLLECTIONS`."""
    short_name, version = COLLECTIONS[collection]
    return {
        "title": f"{_TITLES[collection]} half-orbit granule index",
        "source": f"NASA NSIDC DAAC {short_name} v{version} (granule index only; no data copied)",
        "collection": f"{short_name} v{version}",
        "license": LICENSE,
        "attribution": _CITATIONS[collection],
    }


_NAME = re.compile(r"_(?P<orbit>\d{5})_(?P<dir>[AD])_(?P<start>\d{8}T\d{6})_")


def _box(polygons) -> tuple[float, float, float, float]:
    """``(west, south, east, north)`` of CMR polygon rings (``lat lon`` pairs).

    A ring that spans more than 180 degrees of longitude crosses the antimeridian; western
    longitudes then get +360, so ``east`` may exceed 180. A ring that encloses a pole has
    vertices on every meridian (a span above 350 degrees): its box is made
    all-longitude (``-180`` to ``180``) and reaches the pole on the side of its mean latitude,
    so the box over-covers rather than misses the pass.
    """
    lat, lon = [], []
    for ring in polygons or []:
        values = [float(v) for v in str(ring[0] if isinstance(ring, list) else ring).split()]
        lat += values[0::2]
        lon += values[1::2]
    if not lat:
        return (np.nan,) * 4
    lon = np.array(lon)
    south, north = float(min(lat)), float(max(lat))
    if lon.max() - lon.min() > 350:  # listed corner to corner round the pole
        return (
            -180.0,
            -90.0 if np.mean(lat) < 0 else south,
            180.0,
            90.0 if np.mean(lat) >= 0 else north,
        )
    if lon.max() - lon.min() > 180:
        lon = np.where(lon < 0, lon + 360, lon)
    return float(lon.min()), south, float(lon.max()), north


def _naive(value) -> pd.Timestamp:
    """A UTC timestamp without a zone, whether or not ``value`` carries one."""
    stamp = pd.Timestamp(value)
    return stamp.tz_convert(None) if stamp.tzinfo is not None else stamp


def index_day(day: pd.Timestamp, collection: str = "nrt", entries=None) -> xr.Dataset:
    """One day's half-orbits as an index dataset sorted by start (whole seconds)."""
    short_name, version = COLLECTIONS[collection]
    day = pd.Timestamp(day).normalize()
    entries = (
        list(granules(short_name, version, day, day + pd.Timedelta(days=1)))
        if entries is None
        else entries
    )
    rows = []
    for entry in entries:
        name = entry["producer_granule_id"]
        found = _NAME.search(name)
        link = next(
            (
                item["href"]
                for item in entry["links"]
                if item["href"].endswith(".h5") and "/data#" in item.get("rel", "")
            ),
            None,
        ) or next(item["href"] for item in entry["links"] if item["href"].endswith(".h5"))
        west, south, east, north = _box(entry.get("polygons"))
        rows.append(
            (
                _naive(entry["time_start"]).floor("s"),
                _naive(entry["time_end"]).floor("s"),
                name,
                int(found["orbit"]) if found else -1,
                found["dir"] if found else "",
                float(entry.get("granule_size", np.nan)),
                west,
                south,
                east,
                north,
                link,
            )
        )
    if not rows:
        raise ValueError(f"no {collection} granules on {day:%Y-%m-%d}")
    frame = pd.DataFrame(
        rows,
        columns="time end_time granule orbit direction size_mb west south east north href".split(),
    ).sort_values(["time", "granule"])
    ds = xr.Dataset(
        {
            "end_time": ("time", frame["end_time"].to_numpy("datetime64[ns]")),
            "granule": ("time", frame["granule"].to_numpy().astype("<U80")),
            "orbit": ("time", frame["orbit"].to_numpy().astype("int32")),
            "direction": ("time", frame["direction"].to_numpy().astype("<U1")),
            "size_mb": ("time", frame["size_mb"].to_numpy().astype("float32")),
            "west": ("time", frame["west"].to_numpy().astype("float64")),
            "south": ("time", frame["south"].to_numpy().astype("float64")),
            "east": ("time", frame["east"].to_numpy().astype("float64")),
            "north": ("time", frame["north"].to_numpy().astype("float64")),
            "href": ("time", frame["href"].to_numpy().astype("<U240")),
        },
        coords={"time": frame["time"].to_numpy("datetime64[ns]")},
    )
    ds.attrs = attrs_for(collection)
    return ds


def append_day(repo, day: pd.Timestamp, collection: str = "nrt", entries=None, now=None) -> int:
    """Append one day of half-orbits; a day still being filled is completed on later runs.

    Rows go in through :func:`~planetary_datasets.common.period_index.append_period`: a day that
    ended more than three days ago is marked complete, a partial day gets only its new granules
    (kept in time order; one that arrives too late is counted under ``late`` in the store's
    ``periods`` attribute).

    Returns:
        Granules added.
    """
    day = pd.Timestamp(day).normalize()
    try:
        ds = index_day(day, collection, entries)
    except ValueError:
        logger.info(f"smap {collection}: no granules on {day:%Y-%m-%d}")
        return 0
    ds = _as_stored(repo, ds)
    ds.attrs["revisions"] = _revisions(repo)
    return append_period(
        repo,
        ds,
        f"{day:%Y-%m-%d}",
        day + pd.Timedelta(days=1),
        "granule",
        f"smap {collection} index {day:%Y-%m-%d}",
        period_start=day,
        now=now,
    )


def _stored_group(repo):
    import zarr
    from zarr.errors import GroupNotFoundError

    try:
        return zarr.open_group(repo.readonly_session("main").store, mode="r")
    except GroupNotFoundError:
        return None


def _as_stored(repo, ds: xr.Dataset) -> xr.Dataset:
    """``ds`` with floating columns cast to the dtype the store already holds them as."""
    group = _stored_group(repo)
    if group is None:
        return ds
    for name in ds.data_vars:
        if name in group and ds[name].dtype.kind == "f" and group[name].dtype != ds[name].dtype:
            ds[name] = ds[name].astype(group[name].dtype)
    return ds


def _revisions(repo) -> list:
    """The store's ``revisions`` attribute (corrections made after a write), kept on append."""
    group = _stored_group(repo)
    return list(group.attrs.get("revisions", [])) if group is not None else []


def open_granule(href: str, store: Any | None = None) -> xr.Dataset:
    """One half-orbit as a dataset on ``retrieval``, read whole through the Earthdata login.

    Args:
        href: The ``href`` of an index row (an ``https://`` NSIDC Earthdata Cloud link).
        store: An object with ``get(path)``; defaults to an :class:`EarthdataHttpStore` on the
            link's host.
    """
    import h5py

    host, _, path = href.partition("//")[2].partition("/")
    store = store or EarthdataHttpStore(f"https://{host}")
    payload = b"".join(bytes(chunk) for chunk in store.get(path))
    with h5py.File(io.BytesIO(payload)) as f:
        group = f[GROUP]
        data = {}
        for name, array in group.items():
            values = array[...]
            if values.dtype.kind == "S":
                values = np.char.decode(values, "ascii")
            dims = ("retrieval",) + tuple(f"{name}_dim{i}" for i in range(values.ndim - 1))
            data[name] = (
                dims,
                values,
                {
                    k: _text(v)
                    for k, v in array.attrs.items()
                    if k in ("long_name", "units", "_FillValue")
                },
            )
        ds = xr.Dataset(data)
        extent = dict(f["Metadata/Extent"].attrs)
    ds.attrs = {
        **attrs_for("nrt" if "_NRT_" in href else "science"),
        "granule": href.rsplit("/", 1)[-1],
        "range_beginning": _text(extent["rangeBeginningDateTime"]),
        "range_ending": _text(extent["rangeEndingDateTime"]),
    }
    if "tb_time_utc" in ds:
        stamps = pd.to_datetime(
            ds["tb_time_utc"].values, format="%Y-%m-%dT%H:%M:%S.%fZ", errors="coerce"
        )
        ds = ds.assign_coords(time=("retrieval", stamps.to_numpy("datetime64[ns]")))
    return ds


def _text(value: Any) -> Any:
    return value.decode(errors="replace") if isinstance(value, bytes) else value


def main(argv: Sequence[str] | None = None) -> None:
    """Append the index of every day from ``--start`` to ``--end``, oldest first."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    parser.add_argument("--collection", choices=sorted(COLLECTIONS), default="nrt")
    args = parser.parse_args(argv)
    from planetary_datasets.config import get_config

    repo = get_config().icechunk_repo(STORE_PREFIXES[args.collection])
    for day in pd.date_range(args.start, args.end, freq="D"):
        logger.info(
            f"smap {args.collection} index {day:%Y-%m-%d}: {append_day(repo, day, args.collection)}"
        )


if __name__ == "__main__":
    main()
