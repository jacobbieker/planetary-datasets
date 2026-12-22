"""BuildingsBench real-building electricity sets: hourly load, ``time`` x ``building``.

NREL's BuildingsBench release (OEDI, ``s3://oedi-data-lake/buildings-bench/v2.0.0/``)
bundles the synthetic Buildings-900K (already covered by ``bkr/obs/grid/eulp.icechunk``) with
cleaned hourly copies of six real-building datasets. Each real set keeps its own licence,
so each is its own Zarr group of one repository, with the licence text read from the
bucket's ``Licenses/`` folder and stored in the group's attributes.

Excluded: SMART (no licence) and Buildings-900K. This is a heterogeneous bundle for
research use: no default schedule, opt-in only.

Data: https://data.openei.org/submissions/5859 (DOI 10.25984/1986147).
Environment: none; the bucket is anonymous (us-west-2).
"""

from __future__ import annotations

import dataclasses
import pathlib
import re
from typing import List

import numpy as np
import pandas as pd
import xarray as xr

from planetary_datasets.base import BaseProvider

BUCKET = "oedi-data-lake"
ROOT = "buildings-bench/v2.0.0/BuildingsBench"
SOURCE_URL = "https://data.openei.org/submissions/5859"
FILE_YEAR = re.compile(r"^(?P<stem>.+?)_clean=(?P<year>\d{4})\.csv$")


@dataclasses.dataclass(frozen=True)
class BuildingSet:
    """One real-building set of the bundle."""

    group: str
    folder: str
    licence_dir: str
    licence_id: str
    licence_url: str
    source_url: str
    citation: str
    #: "single": one building per file named ``<id>_clean=<year>.csv``; "wide": one
    #: column per building; ``building`` is fixed for a one-building set.
    layout: str
    building: str | None = None


SETS: dict[str, BuildingSet] = {
    s.group: s
    for s in (
        BuildingSet(
            "bdg2",
            "BDG-2",
            "BDG-2",
            "MIT",
            "https://opensource.org/license/mit",
            "https://github.com/buds-lab/building-data-genome-project-2",
            "Miller et al. 2020, The Building Data Genome Project 2, Scientific Data 7, 368",
            "wide",
        ),
        BuildingSet(
            "ideal",
            "IDEAL",
            "IDEAL",
            "CC-BY-4.0",
            "https://creativecommons.org/licenses/by/4.0/",
            "https://datashare.ed.ac.uk/handle/10283/3647",
            "Goddard et al. 2021, IDEAL Household Energy Dataset, University of Edinburgh",
            "single",
        ),
        BuildingSet(
            "lcl",
            "LCL",
            "Low Carbon London",
            "CC-BY-4.0",
            "https://creativecommons.org/licenses/by/4.0/",
            "https://data.london.gov.uk/dataset/smartmeter-energy-use-data-in-london-households",
            "UK Power Networks, SmartMeter Energy Consumption Data in London Households "
            "(Low Carbon London)",
            "single",
        ),
        BuildingSet(
            "electricity_ld2011_2014",
            "Electricity",
            "ElectricityLoadDiagrams20112014",
            "CC-BY-4.0",
            "https://creativecommons.org/licenses/by/4.0/",
            "https://archive.ics.uci.edu/dataset/321/electricityloaddiagrams20112014",
            "Trindade 2015, ElectricityLoadDiagrams20112014, UCI Machine Learning "
            "Repository, doi:10.24432/C58C86",
            "wide",
        ),
        BuildingSet(
            "borealis",
            "Borealis",
            "Borealis",
            "CC0-1.0",
            "https://creativecommons.org/publicdomain/zero/1.0/",
            "https://borealisdata.ca/dataset.xhtml?persistentId=doi:10.5683/SP2/R4SVBF",
            "Borealis (Canadian Dataverse) dataset doi:10.5683/SP2/R4SVBF",
            "single",
        ),
        BuildingSet(
            "sceaux",
            "Sceaux",
            "Sceaux Household Power Consumption Kaggle",
            "DbCL-1.0",
            "https://opendatacommons.org/licenses/dbcl/1-0/",
            "https://www.kaggle.com/datasets/uciml/electric-power-consumption-data-set",
            "Hebrail & Berard, Individual household electric power consumption, UCI "
            "Machine Learning Repository, doi:10.24432/C58K54",
            "wide",
            building="sceaux",
        ),
    )
}


def _licence_text(directory: pathlib.Path) -> str:
    """Concatenate the licence file(s) of a ``Licenses/<set>`` folder, verbatim."""
    parts = [
        p.read_text(encoding="utf-8", errors="replace").strip()
        for p in sorted(directory.iterdir())
        if p.is_file() and p.name != "url.txt"
    ]
    return "\n\n".join(parts)


def read_set_file(path: pathlib.Path, spec: BuildingSet) -> pd.DataFrame:
    """One cleaned CSV as an hourly frame (time index, one column per building)."""
    frame = pd.read_csv(path, index_col=0, parse_dates=True)
    frame.index.name = "time"
    if spec.layout == "single":
        match = FILE_YEAR.match(path.name)
        if match is None:
            raise ValueError(f"unexpected file name {path.name!r}")
        frame = frame.iloc[:, [0]]
        frame.columns = [match["stem"]]
    elif spec.building is not None:
        frame = frame.iloc[:, [0]]
        frame.columns = [spec.building]
    return frame[~frame.index.duplicated()]


def assemble(frames: List[pd.DataFrame]) -> pd.DataFrame:
    """Join per-file frames: stack years of one building, side by side for buildings."""
    by_building: dict[str, List[pd.DataFrame]] = {}
    for frame in frames:
        for column in frame.columns:
            by_building.setdefault(column, []).append(frame[[column]])
    series = []
    for column in sorted(by_building):
        stacked = pd.concat(by_building[column])
        series.append(stacked[~stacked.index.duplicated()][column])
    return pd.concat(series, axis=1).sort_index()


class BuildingsBenchProvider(BaseProvider):
    """Hourly load of one BuildingsBench real set, written whole as one group.

    ``group`` selects the set (see :data:`SETS`). The sets are small and closed, so a
    run writes the whole set; the partition timestamp is the set's first hour, which is
    how a rerun finds it already stored.
    """

    append_dim = "time"
    store_prefix = "bkr/obs/grid/buildingsbench.icechunk"
    alignment_coords = ("building",)
    guard_memory = False

    def __init__(self, group: str = "bdg2", config=None):
        """Provider for ``group`` of :data:`SETS`."""
        if group not in SETS:
            raise ValueError(f"unknown set {group!r}; choose from {sorted(SETS)}")
        super().__init__(config)
        self.group = group
        self.spec = SETS[group]
        self.name = f"buildingsbench-{group}"

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the set's CSVs and licence files; paths of the CSVs."""
        import s3fs

        fs = s3fs.S3FileSystem(anon=True, client_kwargs={"region_name": "us-west-2"})
        data_dir = pathlib.Path(temp_dir) / "data"
        licence_dir = pathlib.Path(temp_dir) / "licence"
        data_dir.mkdir()
        licence_dir.mkdir()
        keys = [
            k
            for k in fs.ls(f"{BUCKET}/{ROOT}/{self.spec.folder}", detail=False)
            if FILE_YEAR.match(k.rsplit("/", 1)[-1])
        ]
        for key in fs.ls(f"{BUCKET}/{ROOT}/Licenses/{self.spec.licence_dir}", detail=False):
            fs.get(key, str(licence_dir / key.rsplit("/", 1)[-1]))
        paths = []
        for key in sorted(keys):
            dest = data_dir / key.rsplit("/", 1)[-1]
            fs.get(key, str(dest))
            paths.append(str(dest))
        return paths

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """The set as ``load(time, building)`` with the group's licence attributes."""
        files = [pathlib.Path(p) for p in input_files]
        table = assemble([read_set_file(p, self.spec) for p in files])
        licence_dir = (
            pathlib.Path(temp_dir) / "licence" if temp_dir else files[0].parents[1] / "licence"
        )
        spec = self.spec
        attrs = {
            "title": f"BuildingsBench real-building set: {spec.folder}",
            "license": spec.licence_id,
            "license_url": spec.licence_url,
            "license_text": _licence_text(licence_dir),
            "source": f"s3://{BUCKET}/{ROOT}/{spec.folder}/ (NREL BuildingsBench v2.0.0)",
            "source_url": spec.source_url,
            "bundle_url": SOURCE_URL,
            "citation": spec.citation,
            "attribution": f"{spec.citation}; redistributed via NREL BuildingsBench v2.0.0 "
            "(doi:10.25984/1986147)",
            "caveat": "Heterogeneous bundle: each group has its own licence. Research opt-in "
            "store; SMART (no licence) and Buildings-900K are not included.",
            "cleaning": "BuildingsBench-cleaned hourly series (outliers removed); gaps are NaN",
        }
        ds = xr.Dataset(
            {
                "load": (
                    ("time", "building"),
                    table.to_numpy(dtype="float32"),
                    {
                        "long_name": "hourly building electricity consumption",
                        "units": "kWh",
                        "note": "units as harmonised by BuildingsBench",
                    },
                )
            },
            coords={
                "time": table.index.to_numpy(dtype="datetime64[ns]"),
                "building": np.asarray(table.columns, dtype=object),
            },
            attrs=attrs,
        )
        return ds.chunk({"time": 2190, "building": 256})
