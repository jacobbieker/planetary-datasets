"""Offline tests for the virtual GEFS v12 reforecast stores.

Parsing real GRIB needs NOAA's bucket, so these cover the pieces around it: the stores and their
axes, listing a run's files, placing messages on the fixed member, step and level axes, and that
gribberish decodes a message exactly as ecCodes does. ``test_every_variable_matches_eccodes``
(network, ``RUN_INTEGRATION=1``) is the readback check against the real archive.
"""

from __future__ import annotations

import os

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers.virtualized import gefsv12_reforecast as gefs
from planetary_datasets.providers.virtualized.gefsv12_reforecast import (
    MEMBERS,
    PRODUCTS,
    SchemaDrift,
    _manifest_array,
    _Piece,
    _Var,
)


def test_stores_and_axes():
    assert {p.store_prefix for p in PRODUCTS.values()} == {
        "bkr/gfs/virtualized/gefsv12_reforecast_0p25.icechunk",
        "bkr/gfs/virtualized/gefsv12_reforecast_0p50.icechunk",
    }
    fine, coarse = PRODUCTS["0p25"], PRODUCTS["0p50"]
    assert fine.grid == (721, 1440) and coarse.grid == (361, 720)
    assert fine.steps == tuple(range(3, 241, 3))
    # Three-hourly to 240 h (the coarse pressure levels of Days:1-10), then six-hourly to 840 h.
    assert coarse.steps[:80] == fine.steps
    assert coarse.steps[80:] == tuple(range(246, 841, 6))
    assert len(coarse.steps) == 180


def test_members_put_the_control_first():
    assert MEMBERS[0] == "c00" and MEMBERS[-1] == "p10" and len(MEMBERS) == 11


class _FakeFs:
    def __init__(self, keys):
        self.keys = keys

    def find(self, path):
        assert path == "noaa-gefs-retrospective/GEFSv12/reforecast/2019/2019010200"
        return self.keys


def test_list_cycle_skips_indexes_and_orders_ranges_by_priority():
    base = "noaa-gefs-retrospective/GEFSv12/reforecast/2019/2019010200"
    keys = [
        f"{base}/p10/Days:1-10/tmp_2m_2019010200_p10.grib2",
        f"{base}/p10/Days:1-10/tmp_2m_2019010200_p10.grib2.idx",
        f"{base}/c00/Days:10-35/tmp_pres_2019010200_c00.grib2",
        f"{base}/c00/Days:10-16/pres_mslet_2019010200_c00.grib2",
        f"{base}/c00/Days:1-10/tmp_pres_abv700mb_2019010200_c00.grib2",
        f"{base}/c00/Other/x_2019010200_c00.grib2",
    ]
    files = gefs.list_cycle(pd.Timestamp("2019-01-02"), _FakeFs(keys))
    assert [(f.forecast_range, f.member, f.token) for f in files] == [
        ("Days:10-35", 0, "tmp_pres"),
        ("Days:10-16", 0, "pres_mslet"),
        ("Days:1-10", 0, "tmp_pres_abv700mb"),
        ("Days:1-10", 10, "tmp_2m"),
    ]
    assert files[0].url.startswith("s3://noaa-gefs-retrospective/")


def test_files_route_to_the_store_of_their_grid():
    def route(forecast_range, token):
        return gefs.grid_of(gefs.SourceFile(0, forecast_range, token, "s3://b/k"))

    assert route("Days:1-10", "tmp_2m") == "0p25"
    assert route("Days:1-10", "tmp_pres") == "0p25"
    assert route("Days:1-10", "tmp_pres_abv700mb") == "0p50"
    assert route("Days:10-16", "tmp_2m") == "0p50"
    assert route("Days:10-35", "tmp_pres") == "0p50"


def _piece(steps, levels, tag):
    shape = (len(steps), *[len(v) for v in levels])
    paths = np.empty(shape, dtype=np.dtypes.StringDType())
    paths[...] = f"s3://b/{tag}"
    offsets = np.arange(int(np.prod(shape)), dtype=np.uint64).reshape(shape) + 1
    lengths = np.full(shape, 7, dtype=np.uint64)
    return _Piece(np.asarray(steps), [np.asarray(v) for v in levels], paths, offsets, lengths)


def _var(*pieces, level_dims=("isobar",)):
    return _Var(level_dims, {"long_name": "temperature"}, (361, 720), pieces=list(pieces))


def test_messages_land_on_member_step_and_level_axes():
    axis = np.array([1000.0, 5000.0, 10000.0])
    piece = _piece([6, 12], [[5000.0, 10000.0]], "a")
    var = _var(((1, 3), piece))
    ma = _manifest_array("tmp", var, PRODUCTS["0p50"], [axis], days=2)
    paths = np.asarray(ma.manifest._paths)
    assert paths.shape == (2, 11, 180, 3, 1, 1)
    placed = np.argwhere(paths != "")
    assert {tuple(p[:2]) for p in placed} == {(1, 3)}
    # step 6 h is index 1 of the three-hourly axis; 12 h is index 3.
    assert {(int(p[2]), int(p[3])) for p in placed} == {(1, 1), (1, 2), (3, 1), (3, 2)}
    assert np.asarray(ma.manifest._offsets)[1, 3, 1, 1, 0, 0] == 1
    assert ma.shape == (2, 11, 180, 3, 361, 720)
    assert ma.metadata.dimension_names == (
        "init_time",
        "member",
        "step",
        "isobar",
        "latitude",
        "longitude",
    )


def test_first_listed_range_wins_a_shared_message():
    axis = np.array([1000.0])
    wanted, other = _piece([246], [[1000.0]], "10-35"), _piece([246], [[1000.0]], "10-16")
    var = _var(((0, 0), wanted), ((0, 0), other))
    ma = _manifest_array("tmp", var, PRODUCTS["0p50"], [axis], days=1)
    paths = np.asarray(ma.manifest._paths)
    assert (paths[0, 0, 80, 0, 0, 0]) == "s3://b/10-35"


def test_a_level_outside_the_axis_is_drift():
    piece = _piece([6], [[2000.0]], "a")
    with pytest.raises(SchemaDrift):
        _manifest_array("tmp", _var(((0, 0), piece)), PRODUCTS["0p50"], [np.array([1000.0])], 1)


def test_a_step_outside_the_axis_is_drift():
    piece = _piece([7], [[1000.0]], "a")
    with pytest.raises(SchemaDrift):
        _manifest_array("tmp", _var(((0, 0), piece)), PRODUCTS["0p25"], [np.array([1000.0])], 1)


def test_unnamed_ncep_parameters_get_the_names_the_files_use():
    assert gefs.RENAMES == {"var0_5_192": "dlwrf", "var0_5_193": "ulwrf"}
    assert gefs._codec_name("dlwrf") == "var0_5_192"
    assert gefs._codec_name("tmp") == "tmp"


def test_store_attributes_carry_licence_and_source():
    attrs = gefs.ROOT_ATTRS
    assert "open to the public" in attrs["license"]
    assert attrs["source_url"].startswith("https://registry.opendata.aws/")
    assert "2010070100" in attrs["excluded"]


def test_runs_outside_the_archive_are_refused(local_config):
    provider = gefs.GefsReforecastProvider("0p25", config=local_config)
    with pytest.raises(ValueError):
        provider.run_batch([pd.Timestamp("2020-07-01")])


def _fake_source(monkeypatch, tokens_by_day):
    """List and 'parse' synthetic files: ``tokens_by_day[date]`` are the variables of a run."""
    lat, lon = np.linspace(90, -90, 361), np.linspace(0, 359.5, 720)

    def list_cycle(date, fs=None):
        return [
            gefs.SourceFile(m, "Days:10-16", t, f"s3://noaa-gefs-retrospective/{date:%Y%m%d}/{t}")
            for t in tokens_by_day.get(date, [])
            for m in (0, 1)
        ]

    def file_pieces(file, init, registry):
        coords = xr.Dataset(coords={"latitude": lat, "longitude": lon}).reset_coords()
        piece = _piece([246, 252], [], "x")
        piece.paths[...] = file.url
        attrs = {"long_name": file.token, "reference_date": "x"}
        return (
            file,
            {"/sfc/instant": coords},
            {("/sfc/instant", file.token): (attrs, (), piece, (361, 720))},
        )

    monkeypatch.setattr(gefs, "list_cycle", list_cycle)
    monkeypatch.setattr(gefs, "_file_pieces", file_pieces)
    monkeypatch.setattr(gefs, "_registry", lambda: None)


def test_batches_append_and_a_new_variable_is_extended_with_missing_history(
    local_config, monkeypatch
):
    import zarr

    one, two, three = (pd.Timestamp(f"2019-01-0{d}") for d in (3, 4, 5))
    _fake_source(monkeypatch, {one: ["tmp"], two: ["tmp", "gust"], three: ["tmp", "gust"]})
    provider = gefs.GefsReforecastProvider("0p50", config=local_config)
    assert provider.run_range([one, two, three], batch_days=1) == 3
    root = zarr.open_group(provider.repo().readonly_session("main").store, mode="r")
    group = root["sfc/instant"]
    assert group["tmp"].shape == (3, 11, 180, 361, 720)
    assert group["gust"].shape == group["tmp"].shape
    assert sorted(root.attrs[gefs.LEDGER_ATTR]) == ["2019-01-03", "2019-01-04", "2019-01-05"]
    assert "added 1 variable" in root.attrs["revisions"][-1]["change"]
    assert root.attrs["revisions"][0]["snapshot_before"] is None
    # The member axis labels the control and the ten perturbations.
    assert group["member"].attrs["flag_meanings"].split()[:2] == ["c00", "p01"]
    # Rerunning stored days does nothing; going back in time is refused.
    assert provider.run_range([one, two, three]) == 0
    with pytest.raises(RuntimeError):
        provider.run_batch([pd.Timestamp("2019-01-02")])


def test_gribberish_decodes_a_message_as_eccodes_does(tmp_path):
    """A synthetic regular lat/lon message: the codec's decode equals ecCodes' to the last bit."""
    eccodes = pytest.importorskip("eccodes")
    gribberish = pytest.importorskip("gribberish")
    rng = np.random.default_rng(0)
    handle = eccodes.codes_grib_new_from_samples("regular_ll_sfc_grib2")
    for key, value in (("Ni", 12), ("Nj", 7), ("jScansPositively", 0), ("shortName", "2t")):
        eccodes.codes_set(handle, key, value)
    values = (rng.normal(280.0, 10.0, 12 * 7)).astype("float64")
    eccodes.codes_set_values(handle, values)
    data = eccodes.codes_get_message(handle)
    eccodes.codes_release(handle)
    expected = eccodes.codes_get_values(eccodes.codes_new_from_message(data))
    decoded = np.asarray(gribberish.parse_grib_array(data, 0), dtype="float64").ravel()
    assert decoded.shape == expected.shape
    assert np.array_equal(decoded, expected)


@pytest.mark.integration
@pytest.mark.skipif(not os.environ.get("RUN_INTEGRATION"), reason="network; set RUN_INTEGRATION=1")
def test_a_wednesday_run_reads_back_as_eccodes_decodes_it(local_config):
    """Reference one 11-member Wednesday (slow: it parses every file) and compare every array
    against ecCodes; values agree to float64 rounding (zero for all but a few tiny fields)."""
    from planetary_datasets.providers.virtualized.gefsv12_reforecast_check import check_store

    provider = gefs.GefsReforecastProvider("0p25", config=local_config, parse_workers=8)
    assert provider.run_batch([pd.Timestamp("2019-01-02")])
    rows = check_store(provider.repo(), samples=3)
    assert rows and all(
        r.max_rel_diff <= 1e-12 and r.nan_mismatch == 0 and r.steps_ok for r in rows
    )
