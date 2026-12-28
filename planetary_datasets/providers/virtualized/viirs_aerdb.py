"""VIIRS Deep Blue aerosol (AERDB L2, NASA Atmosphere SIPS), referenced in place from LAADS.

The VIIRS Deep Blue aerosol product retrieves aerosol optical thickness (550 nm and spectral),
Angstrom exponent, single-scattering albedo, aerosol type and surface reflectance over land and
ocean from SNPP, NOAA-20 and NOAA-21 (6-minute granules, 404 x 400 cells of 6 km, a granule
every six minutes: about 240 a day a platform). Each platform is an Icechunk store of virtual
references to the granule files in ``s3://prod-lads``; no data are copied::

    bkr/polar/viirs_aerdb_snpp.icechunk
    bkr/polar/viirs_aerdb_noaa20.icechunk
    bkr/polar/viirs_aerdb_noaa21.icechunk

Layout: ``time`` (granule start, UTC) by the product's own along-track and across-track axes
(dimensions are named ``d404``, ``d400``, ... after their length because the file's are
anonymous). Every variable of the file is kept as published, fills unmasked. Latitude and
longitude are per-granule 2-D arrays (``Latitude``, ``Longitude``), not coordinates. Static
1-D arrays (band wavelengths, index axes) are written once.

Time axis: strictly increasing but NOT dense. Granules are about six minutes apart with
gaps wherever the product has none (outages, missing granules), so step ``i`` is not a fixed
offset from step ``0``; use the ``time`` values. References append in ascending time, so a
granule joins only when newer than the store's last; an older one that is absent is refused
(the run fails, naming it, and the root attribute ``refused_granules`` records it) and days
must be run oldest first. A granule whose arrays have another along-track length than the
stored ones (a truncated granule) is refused the same way while the rest of the day carries on.

Licence: NASA EOSDIS open data, free to use with citation; reading the referenced bytes needs
an Earthdata login (``~/.netrc``). S3 keys for in-region reads come from
``https://data.laadsdaac.earthdatacloud.nasa.gov/s3credentials``.

Citation: NASA Atmosphere SIPS, VIIRS Deep Blue Aerosol L2 6-Min Swath 6 km, version 2.1,
doi:10.5067/VIIRS/AERDB_L2_VIIRS_SNPP.021, ``..._NOAA20.021`` and ``..._NOAA21.021``.

    python -m planetary_datasets.providers.virtualized.viirs_aerdb --platform noaa20 \
        --start 2024-06-01 --end 2024-06-01
"""

from __future__ import annotations

import argparse
import dataclasses
import pathlib
from typing import Any, Sequence

import pandas as pd
import xarray as xr

from planetary_datasets.providers.virtualized.earthdata_virtual import EarthdataVirtualProvider

PLATFORMS = {
    # CMR holds version 2.1 for SNPP only from 2026-06-12; version 2 (2012-03-04 on) is indexed
    # separately by planetary_datasets.providers.polar.modis_aerosol_index.
    "snpp": ("AERDB_L2_VIIRS_SNPP", "2026-06-12"),
    "noaa20": ("AERDB_L2_VIIRS_NOAA20", "2018-01-05"),
    "noaa21": ("AERDB_L2_VIIRS_NOAA21", "2023-02-10"),
}
VERSION = "2.1"


def virtual_variables(path: pathlib.Path) -> dict[str, xr.Variable]:
    """Every array of the file as a virtual variable, dimensions named by length (``d404``).

    Arrays of nested groups (AERDT's ``geolocation_data`` and ``geophysical_data``) are
    flattened to their own names with the source group kept in the ``hdf_group`` attribute. A
    flat file (AERDB v2.1) is unchanged: no group, no extra attribute. An array name that occurs
    in two groups raises ``ValueError`` naming both: a hard error that aborts the day (never a
    refused granule), because flattening would otherwise drop data.

    HDF5 files without dimension scales number dimensions per variable, so two variables'
    ``phony_dim_0`` can differ in length and cannot share one Dataset; each dimension is named
    by its length instead.
    """
    import virtualizarr as vz
    from obspec_utils.registry import ObjectStoreRegistry
    from obstore.store import LocalStore
    from virtualizarr.manifests import ManifestArray

    registry = ObjectStoreRegistry({"file://": LocalStore()})
    store = vz.parsers.HDFParser()(f"file://{path}", registry)
    out = {}
    where: dict[str, str] = {}

    def walk(group, prefix: str) -> None:
        for name, array in group.arrays.items():
            if name in out:
                raise ValueError(
                    f"{path}: {name!r} appears in groups {where[name] or '/'!r} and "
                    f"{prefix or '/'!r}; cannot flatten"
                )
            where[name] = prefix
            dims = tuple(f"d{size}" for size in array.shape)
            # Dimension names live on the variable; the array's own phony names would clash
            # once a leading ``time`` axis is added.
            unnamed = ManifestArray(
                metadata=dataclasses.replace(array.metadata, dimension_names=None),
                chunkmanifest=array.manifest,
            )
            attrs = dict(array.metadata.attributes)
            if prefix:
                attrs["hdf_group"] = prefix
            out[name] = xr.Variable(dims, unnamed, attrs)
        for name, sub in group.groups.items():
            walk(sub, f"{prefix}/{name}" if prefix else name)

    walk(store._group, "")
    return out


class ViirsAerdbProvider(EarthdataVirtualProvider):
    """One platform's Deep Blue granules, a ``time`` step each."""

    version = VERSION
    manifest_time_split = 2400

    def open_granule(self, path: pathlib.Path, entry: dict[str, Any]) -> xr.Dataset:
        """The granule as virtual arrays, swath variables gaining a leading ``time`` step."""
        variables = virtual_variables(path)
        time = pd.Timestamp(entry["time_start"]).tz_convert(None).to_datetime64()
        swath = {n: v for n, v in variables.items() if v.ndim >= 2}
        out = xr.Dataset(swath).expand_dims(time=[time])
        # Fixed units: a store whose first granule starts on the hour would otherwise encode
        # time as "days since ..." and truncate every later granule to a whole day.
        out["time"].encoding = {
            "units": "seconds since 1970-01-01",
            "calendar": "proleptic_gregorian",
            "dtype": "int64",
        }
        for name, variable in variables.items():
            if variable.ndim < 2:
                out[name] = variable
        return out


def _provider(
    platform: str,
    platforms: dict = PLATFORMS,
    stem: str = "viirs_aerdb",
    label: str = "Deep Blue",
):
    short_name, start = platforms[platform]
    prefix = f"bkr/polar/{stem}_{platform}.icechunk"
    doi = f"10.5067/VIIRS/{short_name}.021"
    return type(
        f"{stem.title().replace('_', '')}{platform.capitalize()}",
        (ViirsAerdbProvider,),
        {
            "name": f"{stem}_{platform}",
            "store_prefix": prefix,
            "short_name": short_name,
            "start": start,
            "attrs": {
                "title": f"{short_name} VIIRS {label} aerosol L2 6-min swath 6 km (references)",
                "source": f"NASA Atmosphere SIPS {short_name} v{VERSION}, LAADS DAAC "
                "(references; no data copied)",
                "source_url": f"https://doi.org/{doi}",
                "doi": doi,
                "license": "NASA EOSDIS open data: freely, openly, and fully available to use "
                "without restrictions, provided that you cite the data; reading needs an "
                "Earthdata login",
                "time_axis": "strictly increasing, not dense: granules about 6 minutes apart "
                "with gaps; use the time values",
                "attribution": f"NASA Atmosphere SIPS, {short_name} version {VERSION}, "
                f"LAADS DAAC, doi:{doi}",
            },
        },
    )


PROVIDERS = {platform: _provider(platform) for platform in PLATFORMS}


def main(argv: Sequence[str] | None = None) -> None:
    """Reference the days ``--start`` to ``--end`` (inclusive) of ``--platform``."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--platform", choices=sorted(PROVIDERS), required=True)
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    args = parser.parse_args(argv)
    provider = PROVIDERS[args.platform]()
    for day in pd.date_range(args.start, args.end, freq="D"):
        provider.run_partition(day)


if __name__ == "__main__":
    main()
