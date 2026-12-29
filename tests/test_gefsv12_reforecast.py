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
        f"{base}/p11/Days:1-10/x_2019010200_p11.grib2",
    ]
    outside = []
    files = gefs.list_cycle(pd.Timestamp("2019-01-02"), _FakeFs(keys), outside)
    assert [(f.forecast_range, f.member, f.token) for f in files] == [
        ("Days:10-35", 0, "tmp_pres"),
        ("Days:10-16", 0, "pres_mslet"),
        ("Days:1-10", 0, "tmp_pres_abv700mb"),
        ("Days:1-10", 10, "tmp_2m"),
    ]
    assert files[0].url.startswith("s3://noaa-gefs-retrospective/")
    # Files of an unknown member or range are returned, not silently lost.
    assert len(outside) == 2


def test_files_route_to_the_store_of_their_grid():
    def route(forecast_range, token):
        return gefs.grid_of(gefs.SourceFile(0, forecast_range, token, "s3://b/k"))

    assert route("Days:1-10", "tmp_2m") == "0p25"
    assert route("Days:1-10", "tmp_pres") == "0p25"
    assert route("Days:1-10", "tmp_pres_abv700mb") == "0p50"
    assert route("Days:10-16", "tmp_2m") == "0p50"
    assert route("Days:10-35", "tmp_pres") == "0p50"


def _entry(forecast_time, level="surface"):
    return type("Entry", (), {"forecast_time": forecast_time, "level": level})()


def test_index_entries_are_classified_into_passes():
    assert gefs.window_hours(_entry("6-12 hour acc fcst")) == 6
    assert gefs.window_hours(_entry("anl")) is None
    assert gefs.classify(_entry("0-3 hour ave fcst")) == ("three_hour_windows", None)
    assert gefs.classify(_entry("0-6 hour ave fcst")) == ("other", None)
    assert gefs.classify(_entry("3 hour fcst")) == ("other", None)
    # Levels gribberish loses are parsed alone and given back: the isentropic levels
    # (it keeps one of three) and the 0-0.1 m soil layer (it drops it).
    assert gefs.classify(_entry("3 hour fcst", "320 K isentropic level")) == (
        "other",
        ("isentropic", 320.0),
    )
    assert gefs.classify(_entry("3 hour fcst", "0-0.1 m below ground")) == (
        "other",
        ("depth_bls", 0.0),
    )
    assert gefs.classify(_entry("3 hour fcst", "0.1-0.4 m below ground")) == ("other", None)


def test_three_and_six_hour_windows_of_one_file_are_all_referenced(tmp_path):
    """The 0-3 h and 0-6 h windows share a start; gribberish alone keeps one of them."""
    eccodes = pytest.importorskip("eccodes")
    from obspec_utils.registry import ObjectStoreRegistry
    from obstore.store import LocalStore

    data, lines, offset = b"", [], 0
    rng = np.random.default_rng(1)
    for number, (start, end) in enumerate([(0, 3), (0, 6), (6, 9), (6, 12)], start=1):
        handle = eccodes.codes_grib_new_from_samples("regular_ll_sfc_grib2")
        for key, value in (
            ("Ni", 12),
            ("Nj", 7),
            ("jScansPositively", 0),
            ("productDefinitionTemplateNumber", 8),
            ("typeOfStatisticalProcessing", 0),
            ("lengthOfTimeRange", end - start),
            ("indicatorOfUnitOfTimeRange", 1),
            ("stepRange", f"{start}-{end}"),
        ):
            eccodes.codes_set(handle, key, value)
        eccodes.codes_set_values(handle, rng.normal(size=84))
        message = eccodes.codes_get_message(handle)
        eccodes.codes_release(handle)
        lines.append(f"{number}:{offset}:d=2019010300:DSWRF:surface:{start}-{end} hour ave fcst\n")
        data, offset = data + message, offset + len(message)
    (tmp_path / "w.grib2").write_bytes(data)
    (tmp_path / "w.grib2.idx").write_text("".join(lines))
    registry = ObjectStoreRegistry({f"file://{tmp_path}": LocalStore(str(tmp_path))})

    parsed = gefs._parse(f"file://{tmp_path}/w.grib2", registry)

    assert parsed.indexed == 4
    assert sorted(path for path, _ in parsed.groups) == ["/sfc/avg3h", "/sfc/avg6h"]
    assert all(ds.sizes["time"] == 2 for ds in parsed.groups.values())
    refs = sum(
        int((np.asarray(da.data.manifest._paths) != "").sum())
        for ds in parsed.groups.values()
        for da in ds.data_vars.values()
    )
    assert refs == parsed.indexed


def _piece(steps, levels, tag, forecast_range="Days:10-35"):
    shape = (len(steps), *[len(v) for v in levels])
    offsets = np.arange(int(np.prod(shape)), dtype=np.uint64).reshape(shape) + 1
    return gefs._Piece(
        np.asarray(steps),
        [np.asarray(v) for v in levels],
        np.ones(shape, dtype=bool),
        offsets,
        np.full(shape, 7, dtype=np.uint64),
        f"s3://b/{tag}",
        forecast_range,
    )


def _var(*pieces, level_dims=("isobar",)):
    return _Var(level_dims, {"long_name": "temperature"}, (361, 720), pieces=list(pieces))


def _paths(built):
    return np.asarray(built.array.manifest._paths)


def test_messages_land_on_member_step_and_level_axes():
    axis = np.array([1000.0, 5000.0, 10000.0])
    var = _var(((1, 3), _piece([6, 12], [[5000.0, 10000.0]], "a")))
    built = gefs._build("tmp", var, PRODUCTS["0p50"], [axis], days=2)
    ma, paths = built.array, _paths(built)
    assert paths.shape == (2, 11, 180, 3, 1, 1) and built.placed == 4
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


def test_an_identical_duplicate_in_a_lower_priority_range_is_counted_and_dropped():
    axis = np.array([1000.0])
    first = _piece([246], [[1000.0]], "10-35")
    second = _piece([246], [[1000.0]], "10-16", "Days:10-16")
    var = _var(((0, 0), first), ((0, 0), second))
    built = gefs._build("tmp", var, PRODUCTS["0p50"], [axis], 1, same=lambda a, b: True)
    assert _paths(built)[0, 0, 80, 0, 0, 0] == "s3://b/10-35"
    assert (built.placed, built.identical, built.conflicts) == (1, 1, [])


def test_a_differing_duplicate_is_returned_to_be_kept_under_another_name():
    axis = np.array([1000.0])
    var = _var(
        ((0, 0), _piece([246], [[1000.0]], "10-35")),
        ((0, 0), _piece([246], [[1000.0]], "10-16", "Days:10-16")),
    )
    built = gefs._build("tmp", var, PRODUCTS["0p50"], [axis], 1, same=lambda a, b: False)
    assert built.identical == 0 and len(built.conflicts) == 1
    alt = gefs._build(
        "tmp__days10_16", gefs._conflict_var(var, built.conflicts), PRODUCTS["0p50"], [axis], 1
    )
    assert alt.placed == 1 and _paths(alt)[0, 0, 80, 0, 0, 0] == "s3://b/10-16"
    assert gefs._slug("Days:10-16") == "days10_16"


def test_a_level_outside_the_axis_is_drift():
    var = _var(((0, 0), _piece([6], [[2000.0]], "a")))
    with pytest.raises(SchemaDrift):
        gefs._build("tmp", var, PRODUCTS["0p50"], [np.array([1000.0])], 1)


def test_a_step_outside_the_axis_is_drift():
    var = _var(((0, 0), _piece([7], [[1000.0]], "a")))
    with pytest.raises(SchemaDrift):
        gefs._build("tmp", var, PRODUCTS["0p25"], [np.array([1000.0])], 1)


def test_unnamed_ncep_parameters_get_the_names_the_files_use():
    assert gefs.RENAMES == {"var0_5_192": "dlwrf", "var0_5_193": "ulwrf"}
    assert gefs._codecs("dlwrf")[0]["configuration"]["var"] == "var0_5_192"
    assert gefs._codecs("tmp")[0]["configuration"]["var"] == "tmp"


def test_codec_pipeline_matches_gribberishs_own_and_the_codec_is_registered():
    """Fails if gribberish changes the private helper or the codec name we write out."""
    from gribberish.virtualizarr.parser import _gribberish_codecs
    from zarr.registry import get_codec_class

    assert gefs._codecs("tmp") == _gribberish_codecs("tmp", north_up=True)
    assert get_codec_class("gribberish").__name__ == "GribberishCodec"


def test_store_attributes_carry_licence_and_source():
    attrs = gefs.ROOT_ATTRS
    assert "open to the public" in attrs["license"]
    assert attrs["source_url"].startswith("https://registry.opendata.aws/")
    assert "2010070100" in attrs["excluded"]
    assert "three-hour" in attrs["windows"]


def test_runs_outside_the_archive_are_refused(local_config):
    provider = gefs.GefsReforecastProvider("0p25", config=local_config)
    with pytest.raises(ValueError):
        provider.run_batch([pd.Timestamp("2020-07-01")])


def test_batches_never_straddle_a_year():
    days = list(pd.date_range("2018-12-29", "2019-01-03"))
    batches = list(gefs._year_batches(days, 4))
    assert [len(b) for b in batches] == [3, 3]
    assert all(len({d.year for d in b}) == 1 for b in batches)


def _fake_source(monkeypatch, tokens_by_day, indexed_extra=0):
    """List and 'parse' synthetic files: ``tokens_by_day[date]`` are the variables of a run."""
    lat, lon = np.linspace(90, -90, 361), np.linspace(0, 359.5, 720)

    def list_cycle(date, fs=None, outside=None):
        return [
            gefs.SourceFile(m, "Days:10-16", t, f"s3://noaa-gefs-retrospective/{date:%Y%m%d}/{t}")
            for t in tokens_by_day.get(date, [])
            for m in (0, 1)
        ]

    def file_pieces(file, init, registry):
        coords = xr.Dataset(coords={"latitude": lat, "longitude": lon}).reset_coords()
        piece = _piece([246, 252], [], "x")
        piece.url = file.url
        attrs = {"long_name": file.token, "reference_date": "x"}
        item = (attrs, (), piece, (361, 720))
        return gefs._FileResult(
            init,
            file,
            indexed=2 + indexed_extra,
            parsed=2 + indexed_extra,
            coords={"/sfc/instant": coords},
            pieces={("/sfc/instant", file.token): [item]},
        )

    monkeypatch.setattr(gefs, "list_cycle", list_cycle)
    monkeypatch.setattr(gefs, "_file_pieces", file_pieces)
    monkeypatch.setattr(gefs, "_registry", lambda: None)


def test_batches_append_and_a_new_variable_is_added_with_missing_history(local_config, monkeypatch):
    import zarr

    one, two, three = (pd.Timestamp(f"2019-01-0{d}") for d in (3, 4, 5))
    _fake_source(monkeypatch, {one: ["tmp"], two: ["tmp", "gust"], three: ["tmp", "gust"]})
    provider = gefs.GefsReforecastProvider("0p50", config=local_config)
    assert provider.run_range([one, two, three], batch_days=1) == 3
    root = zarr.open_group(provider.repo().readonly_session("main").store, mode="r")
    group = root["sfc/instant"]
    assert group["tmp"].shape == (3, 11, 180, 361, 720)
    assert group["gust"].shape == group["tmp"].shape
    assert group["init_time"].shape == (3,)
    assert sorted(root.attrs[gefs.LEDGER_ATTR]) == ["2019-01-03", "2019-01-04", "2019-01-05"]
    assert "added 1 variable" in root.attrs["revisions"][-1]["change"]
    assert root.attrs["revisions"][0]["snapshot_before"] is None
    assert group["member"].attrs["flag_meanings"].split()[:2] == ["c00", "p01"]
    # Every indexed message is a written reference: 2 files per variable-run, 2 messages each.
    year = root.attrs[gefs.RECONCILIATION_ATTR]["2019"]
    assert year["source_messages"] == year["refs_written"] == 2 * 2 * (1 + 2 + 2)
    assert year.get("identical_duplicates", 0) == 0
    # Rerunning stored days does nothing; going back in time is refused.
    assert provider.run_range([one, two, three]) == 0
    with pytest.raises(RuntimeError):
        provider.run_batch([pd.Timestamp("2019-01-02")])


def test_a_file_whose_messages_are_not_all_referenced_fails_the_batch(local_config, monkeypatch):
    day = pd.Timestamp("2019-01-03")
    _fake_source(monkeypatch, {day: ["tmp"]})
    real = gefs._file_pieces

    def short(file, init, registry):
        result = real(file, init, registry)
        result.indexed += 1
        return result

    monkeypatch.setattr(gefs, "_file_pieces", short)
    provider = gefs.GefsReforecastProvider("0p50", config=local_config)
    with pytest.raises(gefs.ReconciliationError):
        provider.run_batch([day])
    assert provider.ledger() == set()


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
    """Reference one 11-member Wednesday (slow: it parses every file), reconcile its counts and
    compare every array against ecCodes; values agree to float64 rounding."""
    from planetary_datasets.providers.virtualized.gefsv12_reforecast_check import verify_year

    provider = gefs.GefsReforecastProvider("0p25", config=local_config, parse_workers=8)
    assert provider.run_batch([pd.Timestamp("2019-01-02")])
    rows = verify_year(provider.repo(), 2019, samples=3)
    assert rows and all(r.nan_mismatch == 0 and r.steps_ok for r in rows)


@pytest.mark.integration
@pytest.mark.skipif(not os.environ.get("RUN_INTEGRATION"), reason="network; set RUN_INTEGRATION=1")
@pytest.mark.parametrize("token", ["dswrf_sfc", "apcp_sfc", "pvort_isen", "soilw_bgrnd"])
def test_every_indexed_message_of_a_real_file_is_referenced(token):
    """The files gribberish alone loses messages of: 3 h windows, isentropic and soil levels."""
    day = pd.Timestamp("2019-01-03")
    name = f"{token}_{day:%Y%m%d}00_c00.grib2"
    file = gefs.SourceFile(
        0,
        "Days:1-10",
        token,
        f"s3://noaa-gefs-retrospective/GEFSv12/reforecast/2019/{day:%Y%m%d}00/c00/Days:1-10/{name}",
    )
    result = gefs._file_pieces(file, day, gefs._registry())
    assert result.error is None
    assert result.indexed == result.parsed > 0
