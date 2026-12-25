"""SWOT KaRIn low-rate sea surface height, Basic and WindWave (L2_LR_SSH version D).

The wide-swath altimeter SWOT (2022-12-16 on) measures sea surface height, wave height and
wind speed on a 2 km grid in two 5-60 km half-swaths either side of nadir. PO.DAAC
publishes one netCDF file (9-12 MB) per half-orbit pass. Each UTC day is a partition of a
flat swath store, decoded (scale factors applied, fills NaN)::

    bkr/polar/swot_l2_lr_ssh_basic.icechunk      ssha_karin, ssh_karin, geoid, mss, flags
    bkr/polar/swot_l2_lr_ssh_windwave.icechunk   swh_karin, wind_speed_karin, sig0_karin

Dims: ``time`` (one entry per along-track line, UTC, ascending, a line shared by two
passes' overlap kept once), ``pixel`` (0-68 across the swath, left side first) and ``side``
(left, right). ``latitude``/``longitude`` (degrees east, -180 to 180) are 2-D
(``time``, ``pixel``). ``cycle`` and ``pass_number`` (``time``) identify the pass.

These are copied, not referenced: each variable is one gzip chunk of a pass's own length
(9866 lines, others differ), which a virtual array cannot hold together.

Not stored: the Expert and Unsmoothed products. Needs an Earthdata login
(``EARTHDATA_USERNAME``/``EARTHDATA_PASSWORD`` or ``~/.netrc``).

Source: https://podaac.jpl.nasa.gov/dataset/SWOT_L2_LR_SSH_BASIC_D (doi:10.5067/SWOT-SSH-D)
"""

from __future__ import annotations

import argparse
import pathlib
from concurrent.futures import ThreadPoolExecutor
from typing import Any, List, Sequence

import numpy as np
import pandas as pd
import xarray as xr

from planetary_datasets.common.earthdata import granules
from planetary_datasets.providers.observations._points import (
    PointObservationProvider,
    naive_utc,
)
from planetary_datasets.providers.virtualized.earthdata_virtual import (
    data_link,
    download_granule,
)

#: A pass starts up to this long before the day whose lines it holds.
PASS_LOOKBACK = pd.Timedelta(2, "h")
#: Pass files fetched at once.
DOWNLOADS = 8
DROP = ("time_tai", "polarization_karin")
ATTRS = {
    "source": "NASA/CNES SWOT L2_LR_SSH version D, PO.DAAC",
    "source_url": "https://podaac.jpl.nasa.gov/dataset/SWOT_L2_LR_SSH_BASIC_D",
    "doi": "10.5067/SWOT-SSH-D",
    "license": (
        "NASA EOSDIS open data (CMR records no UseConstraints); cite PO.DAAC and the SWOT project"
    ),
    "attribution": (
        "SWOT Level 2 KaRIn Low Rate Sea Surface Height Data Product, Version D. "
        "NASA JPL / CNES, PO.DAAC"
    ),
}


def _first(value: Any) -> int:
    return int(np.asarray(value).ravel()[0])


def read_pass(path: pathlib.Path) -> xr.Dataset:
    """One pass file as a (``time``, ``pixel``) dataset with decoded floats."""
    with xr.open_dataset(path, engine="h5netcdf", mask_and_scale=True) as raw:
        ds = raw.drop_vars([v for v in DROP if v in raw]).load()
    cycle, number = _first(ds.attrs["cycle_number"]), _first(ds.attrs["pass_number"])
    ds = ds.set_coords("time").swap_dims({"num_lines": "time"})
    ds = ds.drop_vars([v for v in ("num_lines", "num_pixels", "num_sides") if v in ds.coords])
    ds = ds.rename(
        {k: v for k, v in (("num_pixels", "pixel"), ("num_sides", "side")) if k in ds.dims}
    )
    ds = ds.isel(time=np.flatnonzero(~np.isnat(ds["time"].values)))
    lon = ds["longitude"].values
    ds["longitude"] = ds["longitude"].copy(data=((lon + 180.0) % 360.0 - 180.0))
    for name, var in ds.data_vars.items():
        if var.dtype == np.float64:
            ds[name] = var.astype("float32")
    n = ds.sizes["time"]
    ds["cycle"] = ("time", np.full(n, cycle, "int16"))
    ds["pass_number"] = ("time", np.full(n, number, "int16"))
    return ds


def combine_passes(parts: Sequence[xr.Dataset]) -> xr.Dataset:
    """Passes in time order, a line two files both hold kept once.

    Built one variable at a time, each pass's array released as it is joined, so the peak is
    about one day plus one variable rather than two copies of the day.
    """
    first = parts[0]
    parts = [p for p in parts if p.sizes.get("time", 0)]
    if not parts:
        return first.isel(time=slice(0, 0)).assign_attrs(ATTRS)
    times = np.concatenate([p["time"].values for p in parts])
    if times.size < 2 or (times[1:] > times[:-1]).all():
        index = None
    else:
        order = np.argsort(times, kind="stable")
        sorted_times = times[order]
        index = order[np.r_[True, sorted_times[1:] != sorted_times[:-1]]]
        times = times[index]
    out = {}
    coord_names = set(parts[0].coords)
    for name in [n for n in parts[0].variables if n != "time"]:
        dims = parts[0][name].dims
        attrs = parts[0][name].attrs
        data = np.concatenate([p[name].values for p in parts], axis=0)
        for p in parts:
            del p[name]
        if index is not None:
            data = data[index]
        out[name] = (dims, data, attrs)
    coords = {"time": ("time", times, parts[0]["time"].attrs)}
    ds = xr.Dataset(
        {k: v for k, v in out.items() if k not in coord_names},
        coords={**coords, **{k: v for k, v in out.items() if k in coord_names}},
    )
    return ds.assign_attrs(ATTRS)


def in_window(ds: xr.Dataset, start, end) -> xr.Dataset:
    """The profiles of ``ds`` in ``[start, end)`` (``ds`` itself when all are)."""
    t = ds["time"].values
    keep = (t >= np.datetime64(start, "ns")) & (t < np.datetime64(end, "ns"))
    return ds if keep.all() else ds.isel(time=np.flatnonzero(keep))


class SwotLrProvider(PointObservationProvider):
    """A UTC day of SWOT low-rate passes (Basic by default)."""

    name = "swot_l2_lr_ssh_basic"
    append_dim = "time"
    store_prefix = "bkr/polar/swot_l2_lr_ssh_basic.icechunk"
    partition_freq = "D"
    clevel = 3
    short_name = "SWOT_L2_LR_SSH_BASIC_D"
    version = "D"
    start = "2022-12-16"

    def list_passes(self, day: pd.Timestamp) -> list[dict[str, Any]]:
        """CMR entries of the passes that may hold the day's lines."""
        return list(
            granules(self.short_name, self.version, day - PASS_LOOKBACK, day + pd.Timedelta(1, "D"))
        )

    def download(self, url: str, directory: pathlib.Path) -> pathlib.Path:
        """Fetch one pass file."""
        return download_granule(url, directory, self.config)

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the passes touching the day; ``[]`` when none are listed."""
        day = naive_utc(it).normalize()
        directory = pathlib.Path(temp_dir) if temp_dir is not None else self.local_dir(self.name)
        entries = self.list_passes(day)
        links = [data_link(e) for e in entries]
        with ThreadPoolExecutor(max(1, min(DOWNLOADS, len(links)))) as pool:
            return [str(p) for p in pool.map(lambda u: self.download(u, directory), links)]

    def process(self, input_files: List[str], it, temp_dir=None, **kwargs) -> xr.Dataset:
        """The day's lines, clipped to the day, from all its passes."""
        start, end = self.partition_bounds(it)
        passes = (in_window(read_pass(pathlib.Path(p)), start, end) for p in input_files)
        return combine_passes(list(passes))


class SwotLrWindWaveProvider(SwotLrProvider):
    """The WindWave product: KaRIn significant wave height, wind speed and backscatter."""

    name = "swot_l2_lr_ssh_windwave"
    store_prefix = "bkr/polar/swot_l2_lr_ssh_windwave.icechunk"
    short_name = "SWOT_L2_LR_SSH_WINDWAVE_D"


def main(argv: Sequence[str] | None = None) -> None:
    """Ingest ``--start`` to ``--end`` (inclusive) of ``--product`` (basic or windwave)."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--product", choices=("basic", "windwave"), default="basic")
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    args = parser.parse_args(argv)
    provider = SwotLrProvider() if args.product == "basic" else SwotLrWindWaveProvider()
    for day in pd.date_range(args.start, args.end, freq="D"):
        provider.run_partition(day)


if __name__ == "__main__":
    main()
