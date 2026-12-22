"""CKDMIP reference datasets: gas concentration profiles and line-by-line fluxes.

The Correlated K-Distribution Model Intercomparison Project (Hogan and Matricardi, 2020)
publishes benchmark data for testing radiation-scheme gas optics, at

    https://aux.ecmwf.int/ecpds/home/ckdmip/

This copies the small directories into one closed Icechunk store, one group per file:

* ``concentrations/<experiment>_<scenario>``: gas and temperature profiles (``evaluation1``,
  ``evaluation2``, ``mmm``, ``mmm-const``, ``idealized``).
* ``lw_fluxes/<experiment>/<scenario>`` and ``sw_fluxes/<experiment>/<scenario>``: the
  line-by-line broadband and band fluxes computed on them.

The spectra directories (``lw_spectra``, ``sw_spectra``, about 1 TB) are not copied, nor
is ``results``, which the README restricts to project use. Everything is kept as
published; only the creator's e-mail address is dropped from the file attributes. Known
issue (CKDMIP site, November 2026): some layer-mean mole fractions in the datasets are
wrong; the authors plan a corrected version.

Licence. The README: "The contents of the directories concentrations, lw_spectra,
sw_spectra, lw_fluxes and sw_fluxes are free to use for any purpose, but it is requested
that any forthcoming publications cite the Hogan and Matricardi (2020) paper."

Environment: none. A group already in the store is never rewritten.
"""

from __future__ import annotations

import pathlib
import re
from typing import Dict, List

import pandas as pd
import requests
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.providers.observations.base import download_or_none

ARCHIVE_URL = "https://aux.ecmwf.int/ecpds/home/ckdmip/"
DIRECTORIES = ("concentrations", "lw_fluxes", "sw_fluxes")
HEADERS = {"User-Agent": "planetary-datasets (ckdmip)"}

STORE_ATTRS = {
    "title": "CKDMIP reference datasets",
    "source": ARCHIVE_URL,
    "source_url": ARCHIVE_URL,
    "institution": "ECMWF",
    "license": (
        "Free to use for any purpose; publications requested to cite Hogan and Matricardi "
        "(2020) (ECMWF CKDMIP README)"
    ),
    "attribution": (
        "Hogan, R. J. and Matricardi, M. (2020): Evaluating and improving the treatment of "
        "gases in radiation schemes: the Correlated K-Distribution Model Intercomparison "
        "Project (CKDMIP), Geosci. Model Dev., 13, 6501-6521, doi:10.5194/gmd-13-6501-2020"
    ),
    "known_issue": "some layer-mean mole fractions are wrong (CKDMIP site, Nov 2026)",
}


def listing(directory: str, session: requests.Session | None = None) -> List[str]:
    """Relative paths of the ``.nc``/``.h5`` files under ``directory``, recursively."""
    sess = session or requests.Session()
    out: List[str] = []
    resp = sess.get(ARCHIVE_URL + directory + "/", headers=HEADERS, timeout=60)
    resp.raise_for_status()
    for href in re.findall(r'href="([^"]+)"', resp.text):
        if not href.startswith("/ecpds/home/ckdmip/" + directory + "/"):
            continue
        rel = href[len("/ecpds/home/ckdmip/") :]
        if rel.endswith("/"):
            out += listing(rel.rstrip("/"), sess)
        elif rel.endswith((".nc", ".h5")):
            out.append(rel)
    return sorted(set(out))


def group_name(rel: str) -> str:
    """Store group for a source path: ``lw_fluxes/evaluation1/ckdmip_..._present.h5`` etc."""
    kind, _, rest = rel.partition("/")
    stem = pathlib.PurePosixPath(rest).stem
    stem = re.sub(r"^ckdmip_", "", stem)
    if kind == "concentrations":
        return f"{kind}/{stem.replace('_concentrations', '')}"
    experiment, _, name = stem.partition("_" + kind[:2] + "_fluxes")
    return f"{kind}/{experiment}/{name.lstrip('-_')}"


class CkdmipProvider(BaseProvider):
    """The small CKDMIP directories, one group per file, written once."""

    name = "ckdmip"
    append_dim = "column"
    store_prefix = "bkr/obs/radiation/ckdmip.icechunk"
    guard_memory = False

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download every file not yet in the store; returns local paths."""
        assert temp_dir is not None
        done = self.stored_groups()
        sess = requests.Session()
        paths: List[str] = []
        for directory in DIRECTORIES:
            for rel in listing(directory, sess):
                if group_name(rel) in done:
                    continue
                dest = temp_dir / rel.replace("/", "__")
                got = download_or_none(ARCHIVE_URL + rel, dest)
                if got is not None:
                    paths.append(str(got))
                else:
                    logger.warning(f"ckdmip: {rel} not found")
        return paths

    def stored_groups(self) -> set[str]:
        """Groups already in the store."""
        session = self.get_icechunk_repo().readonly_session("main")
        try:
            root = zarr.open_group(session.store, mode="r")
        except zarr.errors.GroupNotFoundError:
            return set()
        out = set()
        for key in root.group_keys():
            for sub in root[key].group_keys():
                if key == "concentrations":
                    out.add(f"{key}/{sub}")
                else:
                    out |= {f"{key}/{sub}/{s}" for s in root[key][sub].group_keys()}
        return out

    def process(self, input_files, it, temp_dir=None, **kwargs) -> Dict[str, xr.Dataset]:  # type: ignore[override]
        """Read each file into a dataset, keyed by store group."""
        out: Dict[str, xr.Dataset] = {}
        for path in input_files:
            rel = pathlib.Path(path).name.replace("__", "/")
            engine = "netcdf4" if rel.endswith(".nc") else "h5netcdf"
            ds = xr.open_dataset(path, engine=engine).load()
            ds.attrs = {k: v for k, v in ds.attrs.items() if k != "creator_email"}
            ds.attrs.update(
                license=STORE_ATTRS["license"],
                source_url=ARCHIVE_URL + rel,
                attribution=STORE_ATTRS["attribution"],
            )
            out[group_name(rel)] = ds
        return out

    def run_partition(self, it: pd.Timestamp = pd.Timestamp("2020-01-01"), check_present=True):
        """Copy files not yet stored, one commit. Existing groups are left untouched."""
        repo = self.get_icechunk_repo()
        with self.local_tempdir() as temp_dir:
            files = self.fetch(it, temp_dir=temp_dir)
            if not files:
                return False
            groups = self.process(files, it, temp_dir=temp_dir)
            session = repo.writable_session("main")
            root = zarr.open_group(session.store, mode="a")
            root.attrs.update(STORE_ATTRS)
            for name, ds in groups.items():
                ds.to_zarr(session.store, group=name, mode="w-", consolidated=False)
            session.commit(f"ckdmip: {len(groups)} file(s)")
            logger.info(f"ckdmip: wrote {len(groups)} group(s)")
            return True
