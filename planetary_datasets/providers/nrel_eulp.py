"""NREL/NLR End-Use Load Profiles (ResStock / ComStock), 2018 AMY, state aggregates.

Source: the OEDI data lake ``s3://oedi-data-lake/nrel-pds-building-stock/
end-use-load-profiles-for-us-building-stock/`` (us-west-2, anonymous). The per-building files
are Parquet and the aggregates are CSV, so neither can be referenced chunk-by-chunk by a
VirtualiZarr store; this is a *derived* store instead. It holds the baseline (``upgrade=0``)
``timeseries_aggregates/by_state`` files of one release as a dense array per end use:
``(state, building_type, time)`` float32 kWh per 15 min (35040 steps of 2018, labelled as in the
source; ResStock/ComStock timestamps are interval-ending), plus ``models_used`` and the
represented floor area (ComStock, ft2) or dwelling count (ResStock).

Store ``bkr/obs/grid/eulp.icechunk``, one group per release (``comstock_amy2018_2025r2`` and
``resstock_amy2018_2025r1``). Not read by any default reader and has no default schedule: the
licence is ambiguous (see ``LICENSE``) so it is a research opt-in. Appends one state at a time;
states already stored are skipped, never rewritten.
"""

from __future__ import annotations

import pathlib

import numpy as np
import pandas as pd
import xarray as xr

BASE_URL = (
    "https://oedi-data-lake.s3.us-west-2.amazonaws.com/nrel-pds-building-stock/"
    "end-use-load-profiles-for-us-building-stock"
)
STORE_PREFIX = "bkr/obs/grid/eulp.icechunk"
LANDING_URL = "https://data.openei.org/submissions/4520"
DOI = "https://doi.org/10.25984/1876417"

STATES = (
    "AK AL AR AZ CA CO CT DC DE FL GA HI IA ID IL IN KS KY LA MA MD ME MI MN MO MS MT NC ND NE "
    "NH NJ NM NV NY OH OK OR PA RI SC SD TN TX UT VA VT WA WI WV WY"
).split()

LICENSE = (
    "CC BY 4.0 (https://creativecommons.org/licenses/by/4.0/). Quoted: top-level README of the "
    "repository, 'License: CC BY 4.0'; each release's citation.txt, 'License CC-BY-4.0'; OEDI "
    'submission 4520 schema.org metadata, "license": '
    '"https://creativecommons.org/licenses/by/4.0/". CAVEAT: the AWS Open Data registry entry '
    'lists "ComStock License and ResStock License" instead (the BSD-style software licences, '
    "github.com/NatLabRockies/ComStock LICENSE.txt and /resstock LICENSE.md). The two disagree; "
    "treat this store as a research opt-in and cite the release."
)
ATTRIBUTION = (
    "Data includes information from the {product} dataset developed by the National "
    "Renewable Energy Laboratory (NREL) with funding from the U.S. Department of Energy (DOE). "
    "Cite the release path with the DOI " + DOI + "."
)


class Release:
    """One release of the end-use load profiles and where its state aggregates are."""

    def __init__(self, group, path, product, type_column, count_column, count_units, file_fmt):
        """Record the release's group name, OEDI path, product and CSV layout."""
        self.group, self.path, self.product = group, path, product
        self.type_column, self.count_column = type_column, count_column
        self.count_units, self.file_fmt = count_units, file_fmt

    def url(self, state: str, building_type: str) -> str:
        """URL of one state x building type aggregate CSV (upgrade 0)."""
        name = self.file_fmt.format(state=state.lower(), bt=building_type)
        return (
            f"{BASE_URL}/{self.path}/timeseries_aggregates/by_state/upgrade=0/state={state}/{name}"
        )


RELEASES = {
    "comstock_amy2018_2025r2": Release(
        "comstock_amy2018_2025r2",
        "2025/comstock_amy2018_release_2",
        "ComStock",
        "in.comstock_building_type",
        "floor_area_represented",
        "ft2",
        "up0-{state}-{bt}.csv",
    ),
    "resstock_amy2018_2025r1": Release(
        "resstock_amy2018_2025r1",
        "2025/resstock_amy2018_release_1",
        "ResStock",
        "in.geometry_building_type_recs",
        "units_represented",
        "dwellings",
        "up00-{state}-{bt}.csv",
    ),
}

BUILDING_TYPES = {
    "comstock_amy2018_2025r2": (
        "fullservicerestaurant grocery hospital largehotel largeoffice mediumoffice outpatient "
        "primaryschool quickservicerestaurant retailstandalone retailstripmall secondaryschool "
        "smallhotel smalloffice warehouse"
    ).split(),
    "resstock_amy2018_2025r1": (
        "mobile_home multi-family_with_2_-_4_units multi-family_with_5plus_units "
        "single-family_attached single-family_detached"
    ).split(),
}


def read_aggregate(path: str | pathlib.Path) -> pd.DataFrame:
    """One aggregate CSV as float32 columns indexed by its (interval-ending) timestamp."""
    df = pd.read_csv(path, parse_dates=["timestamp"], index_col="timestamp")
    return df


def _out_columns(df: pd.DataFrame) -> list[str]:
    return [c for c in df.columns if c.startswith("out.")]


def state_dataset(release: Release, state: str, frames: dict[str, pd.DataFrame]) -> xr.Dataset:
    """``(state=1, building_type, time)`` dataset from the per-building-type frames of a state.

    ``frames`` maps building type to its aggregate frame. A type missing in the state stays
    NaN. All frames must share one time axis.
    """
    if not frames:
        raise ValueError(f"no aggregate files for {release.group} {state}")
    types = BUILDING_TYPES[release.group]
    first = next(iter(frames.values()))
    time = first.index
    cols = _out_columns(first)
    data = {}
    for c in cols:
        arr = np.full((1, len(types), len(time)), np.nan, dtype="float32")
        for k, bt in enumerate(types):
            if bt in frames:
                if not frames[bt].index.equals(time):
                    raise ValueError(f"{release.group} {state} {bt}: time axis differs")
                arr[0, k] = frames[bt][c].to_numpy("float32")
        data[c] = (("state", "building_type", "time"), arr, {"units": "kWh", "long_name": c})
    models = np.zeros((1, len(types), len(time)), dtype="float32")
    count = np.full((1, len(types), len(time)), np.nan, dtype="float32")
    for k, bt in enumerate(types):
        if bt in frames:
            models[0, k] = frames[bt]["models_used"].to_numpy("float32")
            count[0, k] = frames[bt][release.count_column].to_numpy("float32")
    data["models_used"] = (("state", "building_type", "time"), models, {"units": "1"})
    data[release.count_column] = (
        ("state", "building_type", "time"),
        count,
        {"units": release.count_units},
    )
    return xr.Dataset(
        data,
        coords={
            "state": ("state", [state]),
            "building_type": ("building_type", types),
            "time": ("time", time.to_numpy()),
        },
    )


def dataset_attrs(release: Release) -> dict:
    """Store-level attributes: licence text with caveat, source, citation."""
    return {
        "title": f"{release.product} end-use load profiles, 2018 AMY, state aggregates (baseline)",
        "source": f"NREL End-Use Load Profiles for the U.S. Building Stock, {release.path}",
        "source_url": f"{BASE_URL}/{release.path}/",
        "landing_page": LANDING_URL,
        "doi": DOI,
        "license": LICENSE,
        "attribution": ATTRIBUTION.format(product=release.product),
        "citation": f"National Renewable Energy Laboratory (NREL). (2025). {release.product} "
        f"{release.path} [Data set]. Open Energy Data Initiative (OEDI). {DOI}",
        "access": "research opt-in; not read by default readers, no default schedule",
        "derived": "baseline (upgrade=0) timeseries_aggregates/by_state CSVs, as float32 arrays",
        "time_note": "timestamps as in the source (2018, 15 min, interval-ending)",
        "value_note": "state x building-type totals of the stock model, kWh per 15 min",
    }


def stored_states(repo, group: str) -> set[str]:
    """States already written to ``group`` of the store (empty when the group is absent)."""
    try:
        ds = xr.open_zarr(repo.readonly_session("main").store, group=group, consolidated=False)
    except (FileNotFoundError, KeyError, ValueError):
        return set()
    except Exception as exc:  # noqa: BLE001 - icechunk raises its own type for a missing group
        if "not found" in str(exc).lower() or "no group" in str(exc).lower():
            return set()
        raise
    return set(ds["state"].values.tolist())


def write_state(repo, release: Release, ds: xr.Dataset) -> bool:
    """Append one state to ``release``'s group; False when it is already stored."""
    state = str(ds["state"].values[0])
    if state in stored_states(repo, release.group):
        return False
    session = repo.writable_session("main")
    first = not stored_states(repo, release.group)
    ds = ds.assign_attrs(dataset_attrs(release))
    if first:
        ds.to_zarr(session.store, group=release.group, mode="w-", consolidated=False)
    else:
        ds.to_zarr(
            session.store, group=release.group, mode="a", append_dim="state", consolidated=False
        )
    session.commit(f"{release.group}: {state}")
    return True


def fetch_state(release: Release, state: str, dest: pathlib.Path) -> dict[str, pd.DataFrame]:
    """Download and read every building-type CSV of ``state``.

    A building type the server does not have (HTTP 404) is skipped. Any other failure
    raises, so a transient error is never stored as missing data.
    """
    from planetary_datasets.common import download

    frames = {}
    for bt in BUILDING_TYPES[release.group]:
        response = download.get_with_retries(release.url(state, bt), none_on_404=True)
        if response is None:
            continue
        path = pathlib.Path(dest) / f"{state}-{bt}.csv"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(response.content)
        frames[bt] = read_aggregate(path)
        path.unlink()
    return frames


def run(group: str, states=STATES, prefix: str = STORE_PREFIX) -> int:
    """Append every state of ``group`` not yet stored. Returns the number written."""
    import tempfile

    from planetary_datasets.config import get_config

    release = RELEASES[group]
    repo = get_config().icechunk_repo(prefix)
    written = 0
    for state in states:
        if state in stored_states(repo, group):
            continue
        with tempfile.TemporaryDirectory(prefix="eulp-") as td:
            frames = fetch_state(release, state, pathlib.Path(td))
        if not frames:
            continue
        written += write_state(repo, release, state_dataset(release, state, frames))
    return written


def open_eulp(group: str, prefix: str = STORE_PREFIX, anonymous: bool = True) -> xr.Dataset:
    """Open one release group lazily. Explicit opt-in: nothing else in the package reads it."""
    import icechunk

    if anonymous:
        storage = icechunk.s3_storage(
            bucket="us-west-2.opendata.source.coop",
            prefix=prefix,
            region="us-west-2",
            anonymous=True,
        )
    else:
        from planetary_datasets.config import get_config

        storage = get_config().icechunk_storage(prefix)
    repo = icechunk.Repository.open(storage)
    return xr.open_zarr(repo.readonly_session("main").store, group=group, consolidated=False)


if __name__ == "__main__":
    import sys

    print(run(sys.argv[1], sys.argv[2:] or STATES))
