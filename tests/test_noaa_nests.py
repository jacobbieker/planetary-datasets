"""Offline tests for the virtual HRRR Alaska / NAM Hawaii stores.

Parsing real GRIB needs NOAA's buckets, so these cover the pieces around it: file URLs,
placing messages on the store's fixed step and level axes, the schema check that decides a
generation, and listing generations without creating any.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from planetary_datasets.providers.virtualized import noaa_nests
from planetary_datasets.providers.virtualized.noaa_nests import (
    PRODUCTS,
    NestVirtualProvider,
    _manifest_array,
    _misfits,
    _Schema,
    _Var,
)


def test_product_urls():
    it = pd.Timestamp("2026-10-14T03:00")
    assert PRODUCTS["hrrr_alaska_sfc"].url(it, 7) == (
        "s3://noaa-hrrr-bdp-pds/hrrr.20261014/alaska/hrrr.t03z.wrfsfcf07.ak.grib2"
    )
    assert PRODUCTS["nam_hawaii"].url(it, 60) == (
        "s3://noaa-nam-pds/nam.20261014/nam.t03z.hawaiinest.hiresf60.tm00.grib2"
    )


def test_stores_sit_under_the_regional_virtualized_prefix():
    assert {p.store_prefix for p in PRODUCTS.values()} == {
        "bkr/dmi/virtualized/hrrr_alaska_sfc.icechunk",
        "bkr/dmi/virtualized/hrrr_alaska_prs.icechunk",
        "bkr/dmi/virtualized/hrrr_alaska_nat.icechunk",
        "bkr/dmi/virtualized/nam_hawaii.icechunk",
    }
    assert PRODUCTS["hrrr_alaska_nat"].steps == tuple(range(49))
    assert PRODUCTS["nam_hawaii"].steps == tuple(range(61))


def test_messages_land_on_their_step_and_level_and_gaps_stay_empty():
    cells = {
        (0, (850.0,)): ("s3://b/f00", 10, 100),
        (2, (500.0,)): ("s3://b/f02", 20, 200),
        (99, (500.0,)): ("s3://b/f99", 30, 300),  # a step outside the store's axis
    }
    ma = _manifest_array(
        "tmp", ("isobar", "y", "x"), {}, (3, 4), (0, 1, 2), [np.array([500.0, 850.0])], cells
    )
    assert ma.shape == (1, 3, 2, 3, 4)
    assert ma.metadata.chunks == (1, 1, 1, 3, 4)
    paths = np.asarray(ma.manifest._paths)
    assert paths[0, 0, 1, 0, 0] == "s3://b/f00"  # step 0, 850 hPa
    assert paths[0, 2, 0, 0, 0] == "s3://b/f02"  # step 2, 500 hPa
    assert paths[0, 1, 0, 0, 0] == "" and paths[0, 1, 1, 0, 0] == ""  # step 1: missing
    assert int(np.asarray(ma.manifest._offsets)[0, 2, 0, 0, 0]) == 20


def _schema(levels=(500.0, 850.0)):
    return _Schema(
        arrays={
            ("/isobar/instant", "tmp"): {
                "dims": ("isobar", "y", "x"),
                "attrs": {},
                "spatial": (3, 4),
            }
        },
        levels={("/isobar/instant", "isobar"): np.array(levels)},
    )


def test_a_run_inside_the_schema_fits():
    var = _Var(
        dims=("isobar", "y", "x"), attrs={}, levels={"isobar": np.array([850.0])}, spatial=(3, 4)
    )
    assert _misfits({("/isobar/instant", "tmp"): var}, _schema()) == []


def test_a_variable_never_seen_extends_the_store_rather_than_forking_it():
    """A short run creates a store without the fields only later steps carry; the first
    48 h run must add them, not start a generation."""
    smoke = _Var(dims=("y", "x"), attrs={}, levels={}, spatial=(3, 4))
    assert _misfits({("/sfc/instant", "smoke"): smoke}, _schema()) == []


@pytest.mark.parametrize(
    ("key", "var", "reason"),
    [
        (
            ("/isobar/instant", "tmp"),
            _Var(
                dims=("isobar", "y", "x"),
                attrs={},
                levels={"isobar": np.array([250.0])},
                spatial=(3, 4),
            ),
            "outside the store's axis",
        ),
        (
            ("/isobar/instant", "tmp"),
            _Var(
                dims=("isobar", "y", "x"),
                attrs={},
                levels={"isobar": np.array([500.0])},
                spatial=(5, 4),
            ),
            "dims",
        ),
        (
            ("/sfc/instant", "smoke"),
            _Var(dims=("y", "x"), attrs={}, levels={}, spatial=(5, 4)),
            "grid",
        ),
        (
            ("/isobar/instant", "rh"),
            _Var(
                dims=("isobar", "y", "x"),
                attrs={},
                levels={"isobar": np.array([100.0])},
                spatial=(3, 4),
            ),
            "outside the store's axis",
        ),
    ],
    ids=["new-level", "new-grid", "new-variable-on-another-grid", "new-variable-off-the-axis"],
)
def test_a_change_to_something_stored_forks_a_generation(key, var, reason):
    misfits = _misfits({key: var}, _schema())
    assert len(misfits) == 1 and reason in misfits[0]


def test_generations_are_listed_without_creating_any(local_config):
    provider = NestVirtualProvider("hrrr_alaska_sfc", config=local_config)
    assert provider.generations() == ["bkr/dmi/virtualized/hrrr_alaska_sfc.icechunk"]
    parent = local_config.local_store_path("bkr/dmi/virtualized")
    assert not parent.exists() or not any(parent.iterdir())

    parent.mkdir(parents=True, exist_ok=True)
    for name in (
        "hrrr_alaska_sfc_02122020.icechunk",
        "hrrr_alaska_sfc_14102026.icechunk",
        "other.icechunk",
    ):
        (parent / name).mkdir()
    assert provider.generations() == [
        "bkr/dmi/virtualized/hrrr_alaska_sfc.icechunk",
        "bkr/dmi/virtualized/hrrr_alaska_sfc_02122020.icechunk",
        "bkr/dmi/virtualized/hrrr_alaska_sfc_14102026.icechunk",
    ]


def test_nothing_stored_means_every_run_is_missing(local_config):
    provider = NestVirtualProvider("nam_hawaii", config=local_config)
    runs = pd.date_range("2021-09-16", periods=3, freq="6h")
    assert provider.missing_timesteps(runs) == list(runs)
    parent = local_config.local_store_path("bkr/dmi/virtualized")
    assert not parent.exists() or not any(parent.iterdir())


def test_the_ledger_attribute_name_is_stable():
    assert noaa_nests.LEDGER_ATTR == "ingested_runs"


def test_each_partition_releases_its_repository_handles(local_config, monkeypatch):
    """Handles opened during a run are dropped after it, whether it wrote or raised."""
    provider = NestVirtualProvider("nam_hawaii", config=local_config)
    it = pd.Timestamp("2021-09-16T00:00")

    def opens_then(result):
        def run(it, check_present):
            provider._repos["bkr/dmi/virtualized/nam_hawaii.icechunk"] = object()
            if isinstance(result, Exception):
                raise result
            return result

        return run

    monkeypatch.setattr(provider, "_run_partition", opens_then(True))
    assert provider.run_partition(it) is True
    assert provider._repos == {}
    monkeypatch.setattr(provider, "_run_partition", opens_then(RuntimeError("boom")))
    with pytest.raises(RuntimeError):
        provider.run_partition(it)
    assert provider._repos == {}


def test_a_run_with_no_files_still_releases_handles(local_config, monkeypatch):
    """The real partition path: the ledger check opens nothing, no files, nothing held."""
    provider = NestVirtualProvider("nam_hawaii", config=local_config)
    monkeypatch.setattr(noaa_nests, "_listed_steps", lambda product, it: [])
    assert provider.run_partition(pd.Timestamp("2021-09-16T00:00")) is False
    assert provider._repos == {}


def test_published_steps_are_listed_without_a_listing_cache(monkeypatch):
    """The same steps are found, from a filesystem built without a listing cache."""
    import fsspec

    product = PRODUCTS["hrrr_alaska_sfc"]
    it = pd.Timestamp("2026-10-14T03:00")
    keys = [product.url(it, s).removeprefix("s3://") for s in (0, 1, 2, 7)]
    folder = keys[0].rsplit("/", 1)[0]
    built = []

    class FakeFS:
        def __init__(self, **kwargs):
            self.kwargs = kwargs
            built.append(self)

        def ls(self, path, refresh=False):
            assert refresh, "listings must always refresh"
            if path != folder:
                raise FileNotFoundError(path)
            return [*keys, f"{folder}/hrrr.t03z.wrfsfcf07.ak.grib2.idx"]

    monkeypatch.setattr(fsspec, "filesystem", lambda protocol, **kw: FakeFS(**kw))
    assert noaa_nests._listed_steps(product, it) == [0, 1, 2, 7]
    assert noaa_nests._listed_steps(product, it + pd.Timedelta(days=1)) == []
    assert all(fs.kwargs == {"anon": True, "use_listings_cache": False} for fs in built)
