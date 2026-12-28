"""Urban-PLUMBER v1 harmonised, gap-filled urban flux tower dataset (20+ sites).

Source: Zenodo 7104984 (``Urban-PLUMBER_FullCollection_v1.zip``, 684 MB), the data of Lipson
et al. (2022), "Harmonized, gap-filled dataset from 20 urban flux tower sites", Earth Syst.
Sci. Data 14, 5157-5181, doi:10.5194/essd-14-5157-2022. Per site there are four ALMA/CF
NetCDF files: ``metforcing`` (continuous gap-filled forcing), ``clean_observations`` and
``raw_observations`` (fluxes and met, with QC flags) and ``era5_corrected`` (bias-corrected
ERA5), plus ``sitedata`` (site characteristics with their sources).

Phase 1 model simulations: the Zenodo archive of the Phase 1 results (8321546) holds only
plots and HTML (no NetCDF), so no model output can be ingested; this store is the observation
and forcing side of Urban-PLUMBER v1.

Store ``bkr/obs/urban_plumber_v1.icechunk``: one group per site and file kind,
``<site>/<kind>`` with the file's ``time`` dimension (UTC), scalar site variables squeezed
from the singleton ``y``/``x``; site characteristics as JSON in the site group's
``sitedata`` attribute. Sites differ in span and time step (30 or 60 min), hence groups.

Licence: CC BY 4.0 (Zenodo record, and each file's ``license`` attribute). Citation as above;
the record asks users to cite the paper, and to consult site contacts when planning (not
done: no contact is made).

    python -m planetary_datasets.providers.observations.urban_plumber Urban-PLUMBER_FullCollection_v1.zip
"""

from __future__ import annotations

import csv
import io
import json
import pathlib
import sys
import tempfile
import zipfile

import xarray as xr
from loguru import logger

STORE_PREFIX = "bkr/obs/urban_plumber_v1.icechunk"
SOURCE_URL = "https://zenodo.org/records/7104984"
LICENSE = "CC BY 4.0"
CITATION = (
    "Lipson et al. (2022) Earth Syst. Sci. Data 14, 5157-5181, doi:10.5194/essd-14-5157-2022; "
    "data doi:10.5281/zenodo.7104984"
)
KINDS = ("metforcing", "clean_observations", "raw_observations", "era5_corrected")


def site_members(names) -> dict[str, dict[str, str]]:
    """``{site: {kind: zip member}}`` for the NetCDF files in a zip's name list."""
    out: dict[str, dict[str, str]] = {}
    for n in names:
        parts = n.split("/")
        if len(parts) == 3 and parts[1] == "timeseries" and n.endswith("_v1.nc"):
            kind = parts[2][len(parts[0]) + 1 : -len("_v1.nc")]
            if kind in KINDS:
                out.setdefault(parts[0], {})[kind] = n
    return out


def sitedata(raw: bytes) -> dict[str, dict]:
    """Parse a ``<site>_sitedata_v1.csv`` into ``{parameter: {value, units, source}}``."""
    rows = csv.DictReader(io.StringIO(raw.decode("utf-8", "replace")))
    return {
        r["parameter"]: {"value": r["value"], "units": r["units"], "source": r["source"]}
        for r in rows
        if r.get("parameter")
    }


def tidy(ds: xr.Dataset) -> xr.Dataset:
    """Drop the singleton ``y``/``x`` dimensions; keep everything else as published."""
    for d in ("y", "x"):
        if d in ds.dims and ds.sizes[d] == 1:
            ds = ds.squeeze(d, drop=True)
    return ds


def write_site(repo, site: str, files: dict[str, str], meta: dict | None = None) -> int:
    """Write the site's NetCDF files (``{kind: path}``) as groups in one commit; returns groups."""
    from planetary_datasets.common.store import has_committed_data

    session = repo.writable_session("main")
    root = xr.Dataset(
        attrs={
            "title": "Urban-PLUMBER v1 urban flux tower data",
            "source_url": SOURCE_URL,
            "license": LICENSE,
            "citation": CITATION,
            "attribution": CITATION,
        }
    )
    if not has_committed_data(repo):
        root.to_zarr(session.store, mode="w", consolidated=False)
    n = 0
    for kind, path in files.items():
        ds = tidy(xr.open_dataset(path, decode_timedelta=False)).load()
        ds.attrs.update(license=LICENSE, citation=CITATION)
        ds.to_zarr(session.store, group=f"{site}/{kind}", mode="w", consolidated=False)
        n += 1
    if meta is not None:
        import zarr

        zarr.open_group(session.store, path=site, mode="a").attrs.update(
            {"sitedata": json.dumps(meta), "license": LICENSE}
        )
    session.commit(f"Urban-PLUMBER v1 {site}")
    return n


def run(repo, zip_path, tmp: str | None = None) -> int:
    """Write every site not yet in the store; returns sites written."""
    import zarr

    from planetary_datasets.common.store import has_committed_data

    have = set()
    if has_committed_data(repo):
        have = set(zarr.open_group(repo.readonly_session("main").store, mode="r").group_keys())
    written = 0
    with zipfile.ZipFile(zip_path) as z, tempfile.TemporaryDirectory(dir=tmp) as d:
        for site, kinds in sorted(site_members(z.namelist()).items()):
            if site in have:
                continue
            files = {k: str(z.extract(m, d)) for k, m in kinds.items()}
            csv_name = f"{site}/{site}_sitedata_v1.csv"
            meta = sitedata(z.read(csv_name)) if csv_name in z.namelist() else None
            write_site(repo, site, files, meta)
            for p in files.values():
                pathlib.Path(p).unlink()
            logger.info(f"{site}: {list(files)}")
            written += 1
    return written


def main(argv=None) -> None:
    from planetary_datasets.config import get_config

    a = list(sys.argv[1:] if argv is None else argv)
    if len(a) != 1:
        raise SystemExit(__doc__)
    run(get_config().icechunk_repo(STORE_PREFIX), a[0])


if __name__ == "__main__":
    main()
