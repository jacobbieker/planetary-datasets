"""NASA airborne campaign merge files from ASDC: ORACLES (P-3), ACTIVATE (Falcon), CAMP2Ex (P-3B).

The campaign data teams merge every instrument of an aircraft onto one time base per flight.
These are the 1-second merges, copied into one flat table per campaign on ``time`` (UTC,
ascending, every flight in turn)::

    bkr/obs/oracles_p3_merge_1hz.icechunk     ORACLES, SE Atlantic smoke over cloud, 2016-2018 (53 flights)
    bkr/obs/activate_hu25_merge_1hz.icechunk  ACTIVATE, NW Atlantic aerosol-cloud-meteorology, 2020-2022 (123 flights)
    bkr/obs/camp2ex_p3b_merge_1hz.icechunk    CAMP2Ex, Philippines, Aug-Oct 2019 (19 flights)

Each file's variables keep their file names (for ACTIVATE, those of the ICARTT merge, such as
``Latitude_THORNHILL``), so the instrument that made them stays in the name; units and
descriptions are attributes. Every instrument of any flight is a column; a flight without that
instrument has NaN there. Bin-resolved instruments (size distributions, spectra) keep their bin
dimension. Missing-value codes are NaN: the file's own, -9999, -999 and netCDF default fills, and the ICARTT
limit-of-detection flags -7777 (above the upper limit) and -8888 (below the lower limit), whose
per-variable counts are the ``n_above_ulod``/``n_below_lod`` attributes. 9999 is masked only where
a file declares it. An integer variable with a missing code, or missing on some flights, is a
float. ``flight_id`` (the file name without its revision), ``flight_date`` (``YYYYMMDD``, the
flight's start day) and
``revision`` (the merge file's revision) identify the flight of each row; where a flight has several
revisions, the latest is the one stored.

Each campaign is closed, so it is one partition of the whole campaign, written once. Copied,
not referenced: ICARTT text and small NetCDF4 files of 3 to 12 MB.
Needs an Earthdata login (``EARTHDATA_USERNAME``/``EARTHDATA_PASSWORD`` or ``~/.netrc``).

Licence: NASA EOSDIS open data (CMR UseConstraints: FreeAndOpenData; ESDIS data use guidance at
https://www.earthdata.nasa.gov/engage/open-data-services-software-policies/data-use-guidance).
Cite the DOIs of the merge collections: ORACLES doi:10.5067/ASDC_DAAC/ORACLES_Merge_Data_1,
ACTIVATE doi:10.5067/ASDC/SUBORBITAL/ACTIVATE_Merge_Data_1, CAMP2Ex
doi:10.5067/Airborne/CAMP2Ex_Merge_Data_1.

Source: https://asdc.larc.nasa.gov
"""

from __future__ import annotations

import argparse
import io
import pathlib
import re
from typing import Any, List, Sequence

import numpy as np
import pandas as pd
import xarray as xr

from planetary_datasets.common.earthdata import EarthdataHttpStore, download_object, granules
from planetary_datasets.providers.observations._points import PointObservationProvider

HOST = "https://data.asdc.earthdata.nasa.gov"
LICENSE = (
    "NASA EOSDIS open data: data use and citation guidance at "
    "https://www.earthdata.nasa.gov/engage/open-data-services-software-policies/data-use-guidance "
    "(CMR: FreeAndOpenData); cite the merge collection DOI"
)
#: Values at or beyond this are a netCDF default fill (9.97e36) or the float32 maximum.
FLOAT_FILL = 1e30
#: Missing-data codes masked in every numeric column, besides the file's own codes. 9999 is not
#: here: it is masked only where a file declares it as a fill (``missing_value``, ``_FillValue`` or
#: the ICARTT fills row), because it can be a real value (an altitude in feet).
MISSING_CODES = (-9999.0, -999.0)
#: ICARTT limit-of-detection flags, masked everywhere whether or not a file declares them, with
#: the number of flagged values per variable kept in the variable's attributes.
LIMIT_CODES = {"n_above_ulod": -7777.0, "n_below_lod": -8888.0}


def limit_counts(values: np.ndarray) -> dict[str, int]:
    """Per-flag counts of the ICARTT limit-of-detection codes in ``values`` (nonzero ones only)."""
    values = np.asarray(values)
    if values.dtype.kind not in "fiu":
        return {}
    counts = {name: int((values == code).sum()) for name, code in LIMIT_CODES.items()}
    return {name: n for name, n in counts.items() if n}


def mask_missing(values: np.ndarray, codes: Sequence[float] = ()) -> np.ndarray:
    """``values`` with the file's missing codes, ``MISSING_CODES`` and default fills as NaN.

    Integer columns stay integer unless they hold a missing code, in which case they become float.
    """
    values = np.asarray(values)
    if values.dtype.kind not in "fiu":
        return values
    missing = np.abs(values) >= FLOAT_FILL
    for code in (*MISSING_CODES, *LIMIT_CODES.values(), *codes):
        missing |= values == code
    if not missing.any():
        return values
    if values.dtype.kind != "f":
        values = values.astype("float64")
    return np.where(missing, np.nan, values).astype(values.dtype)


#: Columns of a merge that name the time base or flag layout, not measurements.
DROP = {"time_bnds", "time_bounds", "Time_Stop", "Start_UTC", "Day_Of_Year"}


def epoch_of(units: str) -> np.datetime64:
    """The origin of a ``seconds since <time>`` unit string as UTC ``datetime64[ns]``."""
    return np.datetime64(pd.Timestamp(units.split("since", 1)[1].strip()).isoformat(), "ns")


def times_from(seconds: np.ndarray, epoch: np.datetime64) -> np.ndarray:
    """UTC ``datetime64[ns]`` from seconds after ``epoch``."""
    return epoch + np.round(np.asarray(seconds, "float64") * 1e9).astype("int64").astype(
        "timedelta64[ns]"
    )


def read_netcdf(path: pathlib.Path) -> xr.Dataset:
    """A NetCDF merge file as a ``time`` table of the variables that have a ``time`` axis."""
    with xr.open_dataset(path, decode_times=False, mask_and_scale=False) as raw:
        epoch = epoch_of(raw["time"].attrs["units"])
        data: dict[str, Any] = {}
        axes: dict[str, Any] = {}
        for name, var in raw.variables.items():
            if name == "time" or name in DROP or not var.dims:
                continue
            if var.dims[0] == "time":
                codes = np.atleast_1d(var.attrs.get("missing_value", [])).tolist()
                if "_FillValue" in var.attrs:
                    codes.append(float(var.attrs["_FillValue"]))
                counts = limit_counts(var.values)
                values = mask_missing(var.values, codes)
                scale, offset = var.attrs.get("scale_factor"), var.attrs.get("add_offset")
                if scale is not None or offset is not None:
                    values = values * (1.0 if scale is None else scale) + (0.0 if offset is None else offset)
                data[name] = (var.dims, values, {**_keep_attrs(var.attrs), **counts})
            elif var.dims == (name,):
                axes[name] = (var.dims, var.values, _keep_attrs(var.attrs))
        time = times_from(raw["time"].values, epoch)
        ds = xr.Dataset(data, coords={"time": time, **axes})
    return ds


def _keep_attrs(attrs: dict[str, Any]) -> dict[str, Any]:
    """The variable attributes worth keeping."""
    return {k: v for k, v in attrs.items() if k in ("units", "long_name", "description", "comment")}


def read_icartt(path: pathlib.Path) -> xr.Dataset:
    """An ICARTT (format 1001) merge file as a ``time`` table.

    The first line holds the number of header lines; the date the time axis counts seconds from
    is on line 7, and the last header line names the columns (the first is the start time).
    Each dependent variable's missing-value code is on its line of the header's fills row.
    """
    text = pathlib.Path(path).read_text(errors="replace").splitlines()
    header_lines = int(text[0].split(",")[0])
    start = pd.Timestamp(year=int(text[6].split(",")[0]), month=int(text[6].split(",")[1]), day=int(text[6].split(",")[2]))
    variables = int(text[9])
    scales = [float(v) for v in text[10].split(",") if v.strip()]
    fills = [float(v) for v in text[11].split(",") if v.strip()]
    units = {}
    for line in text[12 : 12 + variables]:
        parts = [p.strip() for p in line.split(",", 2)]
        units[parts[0]] = parts[1] if len(parts) > 1 else ""
    names = [n.strip() for n in text[header_lines - 1].split(",")]
    frame = pd.read_csv(
        io.StringIO("\n".join(text[header_lines:])), header=None, names=names, skipinitialspace=True
    )
    time = times_from(frame[names[0]].to_numpy(), np.datetime64(start.isoformat(), "ns"))
    data: dict[str, Any] = {}
    for name, fill, scale in zip(names[1:], fills, scales):
        if name in DROP:
            continue
        raw_values = frame[name].to_numpy(dtype="float64")
        values = mask_missing(raw_values, [fill]) * scale
        data[name] = ("time", values, {"units": units.get(name, ""), **limit_counts(raw_values)})
    return xr.Dataset(data, coords={"time": time})


def union_concat(parts: Sequence[xr.Dataset]) -> xr.Dataset:
    """The flights stacked on ``time``; a variable a flight lacks is NaN there.

    A bin axis whose length differs between flights (an instrument's bins changed) is padded
    with NaN to the longest and loses its coordinate values, which no longer fit every flight.
    """
    sizes: dict[str, set[int]] = {}
    for part in parts:
        for dim, size in part.sizes.items():
            sizes.setdefault(dim, set()).add(size)
    ragged = {dim: max(found) for dim, found in sizes.items() if dim != "time" and len(found) > 1}
    for dim, found in sizes.items():
        if dim == "time" or dim in ragged:
            continue
        axes = [part[dim].values for part in parts if dim in part.coords]
        if any(
            not np.array_equal(axes[0], other, equal_nan=other.dtype.kind == "f") for other in axes[1:]
        ):
            raise ValueError(f"bin coordinate {dim!r} has different values in different flights")
    parts = [
        part.drop_vars([d for d in ragged if d in part.variables]).pad(
            {d: (0, ragged[d] - part.sizes[d]) for d in ragged if d in part.dims},
            constant_values=np.nan,
        )
        if ragged
        else part
        for part in parts
    ]
    shapes: dict[str, tuple[tuple[str, ...], tuple[int, ...]]] = {}
    for part in parts:
        for name, var in part.data_vars.items():
            shapes.setdefault(name, (var.dims, var.shape[1:]))
    filled = []
    for part in parts:
        extra = {
            name: (dims, np.full((part.sizes["time"], *rest), np.nan, "float32"))
            for name, (dims, rest) in shapes.items()
            if name not in part
        }
        filled.append(part.assign(extra) if extra else part)
    return xr.concat(filled, dim="time", data_vars="all", coords="minimal", compat="override")


def data_link(entry: dict[str, Any]) -> str:
    """The protected download link whose file name is the granule title."""
    for link in entry.get("links", []):
        href = link.get("href", "")
        if href.startswith(f"{HOST}/") and "-protected/" in href and href.rsplit("/", 1)[1] == entry["title"]:
            return href
    raise ValueError(f"{entry.get('title')}: no ASDC data link")


class CampaignMergeProvider(PointObservationProvider):
    """All 1-second merge flights of one campaign, written once."""

    append_dim = "time"
    clevel = 3
    #: CMR collection short name.
    short_name: str
    version = "1"
    #: Regex over the granule title: groups ``date`` (YYYYMMDD) and ``revision``.
    pattern: re.Pattern
    #: First and last day (inclusive) of the campaign's flights.
    first_day: str
    last_day: str
    doi: str
    title: str
    source_url: str

    @property
    def start(self) -> str:
        """First partition (Dagster start)."""
        return self.first_day

    def partition_bounds(self, it) -> tuple[pd.Timestamp, pd.Timestamp]:
        """The whole campaign, however ``it`` is chosen, with a day for flights past midnight."""
        return pd.Timestamp(self.first_day), pd.Timestamp(self.last_day) + pd.Timedelta(2, "D")

    def latest_flights(self, entries: Sequence[dict[str, Any]]) -> list[tuple[str, int, dict[str, Any]]]:
        """``(date, revision, entry)`` of the latest revision of each flight file, by date.

        A flight is a file name without its revision, so two flights of one day stay two.
        """
        best: dict[str, tuple[int, str, dict[str, Any]]] = {}
        for entry in entries:
            match = self.pattern.search(entry["title"])
            if match is None:
                continue
            revision = int(match["revision"])
            stem = entry["title"][: match.start("revision")]
            if stem not in best or revision > best[stem][0]:
                best[stem] = (revision, match["date"], entry)
        return [(date, rev, entry) for _, (rev, date, entry) in sorted(best.items(), key=lambda kv: (kv[1][1], kv[0]))]

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the latest revision of each flight; ``[]`` when ASDC lists none."""
        directory = pathlib.Path(temp_dir) if temp_dir is not None else self.local_dir(self.name)
        start, end = self.partition_bounds(it)
        entries = list(granules(self.short_name, self.version, start, end))
        store = EarthdataHttpStore(HOST, self.config)
        out = []
        for _, _, entry in self.latest_flights(entries):
            link = data_link(entry)
            key = link[len(HOST) + 1 :]
            dest = download_object(store, key, directory)
            out.append(str(dest))
        return out

    def read_flight(self, path: pathlib.Path) -> xr.Dataset:
        """One merge file as a ``time`` table."""
        return read_icartt(path) if path.suffix == ".ict" else read_netcdf(path)

    def process(self, input_files: List[str], it, temp_dir=None, **kwargs) -> xr.Dataset:
        """Every flight stacked in time order, with ``flight_id`` (file name without revision), ``flight_date`` and ``revision``."""
        parts = []
        for file in sorted(input_files):
            match = self.pattern.search(pathlib.Path(file).name)
            flight = self.read_flight(pathlib.Path(file))
            n = flight.sizes["time"]
            flight["flight_id"] = ("time", np.full(n, pathlib.Path(file).name[: match.start("revision") - 2]))
            flight["flight_date"] = ("time", np.full(n, match["date"]))
            flight["revision"] = ("time", np.full(n, int(match["revision"]), "int16"))
            parts.append(flight)
        ds = union_concat(parts)
        for name in ds.data_vars:
            for flag in LIMIT_CODES:
                total = sum(part[name].attrs.get(flag, 0) for part in parts if name in part)
                if total:
                    ds[name].attrs[flag] = total
        ds = ds.isel(time=np.argsort(ds["time"].values, kind="stable"))
        ds.attrs = {
            "title": self.title,
            "source": f"NASA ASDC {self.short_name}",
            "source_url": self.source_url,
            "doi": self.doi,
            "license": LICENSE,
        }
        return ds.chunk({"time": min(max(1, ds.sizes["time"]), 262144)})


class OraclesP3Provider(CampaignMergeProvider):
    """ORACLES P-3 1-second merges, 2016-2018."""

    name = "oracles_p3_merge_1hz"
    store_prefix = "bkr/obs/oracles_p3_merge_1hz.icechunk"
    short_name = "ORACLES_Merge_Data"
    pattern = re.compile(r"ORACLES-MRG1_P3_(?P<date>\d{8})_R(?P<revision>\d+)\.nc$")
    first_day = "2016-08-27"
    last_day = "2018-10-27"
    doi = "10.5067/ASDC_DAAC/ORACLES_Merge_Data_1"
    title = "ORACLES P-3 merge data, 1 s"
    source_url = "https://doi.org/10.5067/ASDC_DAAC/ORACLES_Merge_Data_1"


class ActivateHu25Provider(CampaignMergeProvider):
    """ACTIVATE Falcon (HU-25) 1-second ICARTT merges, 2020-2022."""

    name = "activate_hu25_merge_1hz"
    store_prefix = "bkr/obs/activate_hu25_merge_1hz.icechunk"
    short_name = "ACTIVATE_Merge_Data"
    pattern = re.compile(r"ACTIVATE-mrg01-HU25_merge_(?P<date>\d{8})_R(?P<revision>\d+)\.ict$")
    first_day = "2020-02-14"
    last_day = "2022-06-18"
    doi = "10.5067/ASDC/SUBORBITAL/ACTIVATE_Merge_Data_1"
    title = "ACTIVATE Falcon aircraft merge data, 1 s"
    source_url = "https://doi.org/10.5067/ASDC/SUBORBITAL/ACTIVATE_Merge_Data_1"


class Camp2exP3bProvider(CampaignMergeProvider):
    """CAMP2Ex P-3B 1-second merges, 2019."""

    name = "camp2ex_p3b_merge_1hz"
    store_prefix = "bkr/obs/camp2ex_p3b_merge_1hz.icechunk"
    short_name = "CAMP2Ex_Merge_Data"
    pattern = re.compile(r"CAMP2Ex-mrg01-P3B-NC_merge_(?P<date>\d{8})_R(?P<revision>\d+)\.nc$")
    first_day = "2019-08-24"
    last_day = "2019-10-05"
    doi = "10.5067/Airborne/CAMP2Ex_Merge_Data_1"
    title = "CAMP2Ex P-3B merge data, 1 s"
    source_url = "https://doi.org/10.5067/Airborne/CAMP2Ex_Merge_Data_1"


PROVIDERS = {"oracles": OraclesP3Provider, "activate": ActivateHu25Provider, "camp2ex": Camp2exP3bProvider}


def main(argv: Sequence[str] | None = None) -> None:
    """Ingest one ``--campaign`` (the whole campaign is one partition)."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--campaign", choices=sorted(PROVIDERS), required=True)
    args = parser.parse_args(argv)
    provider = PROVIDERS[args.campaign]()
    provider.run_partition(pd.Timestamp(provider.first_day))


if __name__ == "__main__":
    main()
