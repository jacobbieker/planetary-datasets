"""Direct GES DISC access to GPM level-2 HDF5 granules, without the ``gpm`` package.

The ``gpm`` package downloads from NASA PPS, which needs a separate PPS account. GES DISC
serves the same granules over HTTPS behind Earthdata Login, so this reads them with
``requests`` (credentials from ``~/.netrc``, which ``requests`` applies across the Earthdata
redirect) and ``h5py``. Nothing is written to disk but the granules themselves.
"""

from __future__ import annotations

import pathlib
import re
import time
from typing import Iterable, Sequence

import dask
import dask.array as da
import h5py
import numpy as np
import pandas as pd
import requests
import xarray as xr
from loguru import logger

#: GES DISC serves GPM level-2 from both hosts; either may be down while the other is up.
GESDISC_HOSTS = ("gpm1.gesdisc.eosdis.nasa.gov", "gpm2.gesdisc.eosdis.nasa.gov")
GESDISC_ROOT = f"https://{GESDISC_HOSTS[0]}/data"
USER_AGENT = "planetary-datasets (gpm)"

#: Dimension names by trailing-axis length. The HDF5 files carry unnamed dimensions.
DIM_NAMES = {
    49: "cross_track",
    24: "cross_track",
    88: "range",
    176: "range",
    13: "channel",
    10: "env_node",
    5: "node",
    2: "frequency",
}


def session() -> requests.Session:
    """A session that sends the ``~/.netrc`` Earthdata login on the URS redirect."""
    s = requests.Session()
    s.headers["User-Agent"] = USER_AGENT
    return s


def _get(sess: requests.Session, path: str, **kwargs) -> requests.Response:
    """GET ``path`` (below ``/data/``) from the first GES DISC host that connects."""
    last: Exception | None = None
    for host in GESDISC_HOSTS:
        try:
            return sess.get(f"https://{host}/data/{path}", **kwargs)
        except requests.ConnectionError as exc:
            last = exc
            logger.warning(f"{host} unreachable, trying the next host")
    raise last  # type: ignore[misc]


def list_granules(sess: requests.Session, collection: str, day: pd.Timestamp) -> list[str]:
    """File names of the HDF5 granules a GES DISC collection holds for one day."""
    day = pd.Timestamp(day)
    r = _get(sess, f"{collection}/{day:%Y}/{day.timetuple().tm_yday:03d}/", timeout=120)
    if r.status_code == 404:
        return []
    r.raise_for_status()
    names = sorted(set(re.findall(r'href="([^"/]+\.HDF5)"', r.text)))
    # A granule is named for the orbit's start date, but listing is by day of the data.
    return names


def download(
    sess: requests.Session,
    collection: str,
    day: pd.Timestamp,
    name: str,
    dest_dir: pathlib.Path,
    attempts: int = 4,
) -> pathlib.Path:
    """Download one granule into ``dest_dir`` (resumable-by-retry, atomic rename)."""
    day = pd.Timestamp(day)
    path = f"{collection}/{day:%Y}/{day.timetuple().tm_yday:03d}/{name}"
    dest = pathlib.Path(dest_dir) / name
    if dest.exists():
        return dest
    part = dest.with_suffix(".part")
    for attempt in range(attempts):
        try:
            with _get(sess, path, stream=True, timeout=(30, 120)) as r:
                r.raise_for_status()
                expected = int(r.headers.get("Content-Length", -1))
                with open(part, "wb") as fh:
                    for block in r.iter_content(1 << 22):
                        fh.write(block)
            if expected >= 0 and part.stat().st_size != expected:
                raise OSError(f"short read: {part.stat().st_size} of {expected}")
            part.rename(dest)
            return dest
        except (requests.RequestException, OSError) as exc:
            logger.warning(f"{name}: attempt {attempt + 1} failed: {exc}")
            part.unlink(missing_ok=True)
            if attempt == attempts - 1:
                raise
            time.sleep(5 * (attempt + 1))
    raise RuntimeError("unreachable")


def scan_times(group: h5py.Group) -> np.ndarray:
    """Per-scan UTC times from the ``ScanTime`` subgroup; scans with a fill value are NaT."""
    st = group["ScanTime"]
    f = {
        k: st[k][...].astype("int64")
        for k in ("Year", "Month", "DayOfMonth", "Hour", "Minute", "Second", "MilliSecond")
    }
    ok = (f["Year"] > 1900) & (f["Month"] > 0) & (f["DayOfMonth"] > 0) & (f["Hour"] >= 0)
    ok &= (f["Minute"] >= 0) & (f["Second"] >= 0) & (f["MilliSecond"] >= 0)
    df = pd.DataFrame(
        {
            "year": np.where(ok, f["Year"], 1970),
            "month": np.where(ok, f["Month"], 1),
            "day": np.where(ok, f["DayOfMonth"], 1),
            "hour": np.where(ok, f["Hour"], 0),
            "minute": np.where(ok, f["Minute"], 0),
            "second": np.where(ok, f["Second"], 0),
        }
    )
    t = pd.to_datetime(df).to_numpy("datetime64[ns]")
    t = t + np.where(ok, f["MilliSecond"], 0).astype("timedelta64[ms]")
    return np.where(ok, t, np.datetime64("NaT", "ns")).astype("datetime64[ns]")


def _dims(name: str, shape: Sequence[int], scan_dims: int = 1) -> list[str]:
    """Dimension names for one variable: ``time`` first, then by axis length."""
    dims = ["time"]
    for n in shape[scan_dims:]:
        base = DIM_NAMES.get(n, f"n{n}")
        d, i = base, 1
        while d in dims:
            i += 1
            d = f"{base}{i}"
        dims.append(d)
    return dims


#: Scans per dask chunk when reading a variable lazily.
SLAB = 1024


def _load_slab(path: str, group: str, rel: str, start: int, stop: int) -> np.ndarray:
    """Read scans ``start:stop`` of one variable, float fill values as NaN."""
    with h5py.File(path, "r") as h:
        data = h[group][rel][start:stop]
    if data.dtype.kind == "f":
        data = np.where(data <= -9990.0, np.nan, data).astype(data.dtype)
    return data


def _lazy(path: str, group: str, rel: str, shape: tuple, dtype: np.dtype) -> da.Array:
    """A dask array over one HDF5 variable, one chunk per :data:`SLAB` scans."""
    parts = []
    for start in range(0, shape[0], SLAB):
        stop = min(start + SLAB, shape[0])
        parts.append(
            da.from_delayed(
                dask.delayed(_load_slab)(str(path), group, rel, start, stop),
                shape=(stop - start, *shape[1:]),
                dtype=dtype,
            )
        )
    return da.concatenate(parts, axis=0)


def read_group(path: str | pathlib.Path, group: str, variables: Iterable[str]) -> xr.Dataset:
    """Read selected variables of one scan-mode group into a ``time``-indexed dataset.

    Args:
        path: Granule path.
        group: Top-level group, e.g. ``KuGMI`` or ``FS``.
        variables: Paths relative to the group, e.g. ``SLV/precipRate``. The variable is
            stored under its leaf name; two variables with the same leaf are an error.
            Float fill values become NaN; integer variables keep their raw fill values.
            Data stay lazy (dask), read from ``path`` on compute, so it must outlive the use.

    Returns:
        Dataset on ``time`` (one per scan), with ``lat`` and ``lon`` coordinates.
    """
    out: dict[str, xr.Variable] = {}
    with h5py.File(path, "r") as h:
        g = h[group]
        times = scan_times(g)
        n = times.size
        for rel in variables:
            leaf = rel.rsplit("/", 1)[-1]
            if leaf in out:
                raise ValueError(f"duplicate leaf name {leaf!r}")
            if rel not in g:
                logger.debug(f"{pathlib.Path(path).name}: {group}/{rel} absent, skipping")
                continue
            d = g[rel]
            if d.ndim == 0 or d.shape[0] != n:
                continue
            data = _lazy(path, group, rel, d.shape, d.dtype)
            attrs = {}
            for k in ("units", "long_name"):
                v = d.attrs.get(k)
                if v is not None:
                    attrs[k] = v.decode() if isinstance(v, bytes) else str(v)
            if d.dtype.kind in "iu" and "_FillValue" in d.attrs:
                attrs["fill_value_raw"] = int(d.attrs["_FillValue"])
            out[leaf] = xr.Variable(_dims(leaf, d.shape), data, attrs)
        lat = g["Latitude"][...]
        lon = g["Longitude"][...]
    lat = np.where(lat <= -9990.0, np.nan, lat)
    lon = np.where(lon <= -9990.0, np.nan, lon)
    ds = xr.Dataset(
        out,
        coords={
            "time": ("time", times),
            "lat": (_dims("lat", lat.shape), lat, {"units": "degrees_north"}),
            "lon": (_dims("lon", lon.shape), lon, {"units": "degrees_east"}),
        },
    )
    return ds
