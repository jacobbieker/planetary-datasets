"""Offline tests for the virtual GEFS v12 reforecast stores.

Parsing real GRIB needs NOAA's bucket, so these cover the pieces around it: the stores and their
axes, listing a run's files, placing messages on the fixed member, step and level axes, and that
gribberish decodes a message exactly as ecCodes does. ``test_every_variable_matches_eccodes``
(network, ``RUN_INTEGRATION=1``) is the readback check against the real archive.
"""

from __future__ import annotations

import datetime as dt
import os
from collections import Counter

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


MODIFIED = dt.datetime(2019, 1, 3, 1, 2, 3, 500, tzinfo=dt.timezone.utc)


class _FakeFs:
    def __init__(self, keys):
        self.keys = keys

    def find(self, path, detail=False):
        assert path == "noaa-gefs-retrospective/GEFSv12/reforecast/2019/2019010200"
        return {key: {"LastModified": MODIFIED} for key in self.keys} if detail else self.keys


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


def _dswrf_file(tmp_path, windows):
    """A GRIB file of DSWRF messages with an ``.idx``; ``windows`` repeats give repeats."""
    eccodes = pytest.importorskip("eccodes")
    data, lines, offset = b"", [], 0
    for number, (start, end, seed) in enumerate(windows, start=1):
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
        eccodes.codes_set_values(handle, np.random.default_rng(seed).normal(size=84))
        message = eccodes.codes_get_message(handle)
        eccodes.codes_release(handle)
        lines.append(f"{number}:{offset}:d=2019010300:DSWRF:surface:{start}-{end} hour ave fcst\n")
        data, offset = data + message, offset + len(message)
    (tmp_path / "w.grib2").write_bytes(data)
    (tmp_path / "w.grib2.idx").write_text("".join(lines))


def _parse_local(tmp_path):
    from obspec_utils.registry import ObjectStoreRegistry
    from obstore.store import LocalStore

    registry = ObjectStoreRegistry({f"file://{tmp_path}": LocalStore(str(tmp_path))})
    parsed = gefs._parse(f"file://{tmp_path}/w.grib2", registry)
    refs = sum(
        int((np.asarray(da.data.manifest._paths) != "").sum())
        for ds in parsed.groups.values()
        for da in ds.data_vars.values()
    )
    return parsed, refs


def test_a_byte_identical_repeat_within_a_file_is_counted_and_not_parsed(tmp_path):
    """2000-11-05 p02 lists 81 messages twice, byte for byte; each is referenced once."""
    _dswrf_file(tmp_path, [(0, 6, 1), (6, 12, 2), (0, 6, 1)])

    parsed, refs = _parse_local(tmp_path)

    assert (parsed.indexed, parsed.duplicates, refs) == (3, 1, 2)


def test_a_differing_repeat_within_a_file_is_not_dropped(tmp_path):
    _dswrf_file(tmp_path, [(0, 6, 1), (6, 12, 2), (0, 6, 3)])

    try:
        parsed, refs = _parse_local(tmp_path)
    except ValueError:
        return
    assert parsed.duplicates == 0 and parsed.indexed - parsed.duplicates != refs


def test_screen_accepts_a_file_short_by_exactly_its_identical_repeats():
    result = gefs._FileResult(pd.Timestamp("2000-11-05"), None)
    result.file = gefs.SourceFile(2, "Days:1-10", "spfh_pres_abv700mb", "s3://b/f.grib2")
    result.indexed, result.duplicates, result.parsed = 801, 81, 720
    assert gefs.GefsReforecastProvider._screen([result], Counter()) == []
    result.duplicates = 80
    with pytest.raises(gefs.ReconciliationError, match="81 identical|80 identical"):
        gefs.GefsReforecastProvider._screen([result], Counter())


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


def _fake_source(
    monkeypatch, tokens_by_day, indexed_extra=0, outside=(), whole=True, empty_by_day=None
):
    """List and 'parse' synthetic files: ``tokens_by_day[date]`` are the variables of a run.

    ``empty_by_day[date]`` lists ``(member, token)`` of zero-byte objects; it is read at each
    listing, so a test can change it between runs.
    """
    empty_by_day = {} if empty_by_day is None else empty_by_day
    lat, lon = np.linspace(90, -90, 361), np.linspace(0, 359.5, 720)

    def list_run(date, fs=None):
        files = [
            gefs.SourceFile(m, "Days:10-16", t, f"s3://noaa-gefs-retrospective/{date:%Y%m%d}/{t}")
            for t in tokens_by_day.get(date, [])
            for m in (0, 1)
        ]
        empty = [
            gefs.SourceFile(m, "Days:10-16", t, f"s3://noaa-gefs-retrospective/{date:%Y%m%d}/{t}e")
            for m, t in empty_by_day.get(date, [])
        ]
        files = [f for f in files if (f.member, f.token) not in empty_by_day.get(date, [])]
        keys = [f.url for f in files + empty] + [k for k, _ in outside]
        listing = gefs.RunListing(files, list(outside) if files else [], keys)
        listing.empty = [(f, "2023-02-13T17:27:05+00:00") for f in empty]
        listing.outside += [(f.url.removeprefix("s3://"), "empty_file") for f in empty]
        return listing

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

    monkeypatch.setattr(gefs, "list_run", list_run)
    if whole:
        monkeypatch.setattr(gefs, "partial_reason", lambda date, files: None)
    monkeypatch.setattr(gefs, "listing_fs", lambda: None)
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


def test_every_reference_carries_the_batch_listing_time(local_config, monkeypatch):
    """References get the listing time as checksum, so a change before the write is caught."""
    import datetime as dt

    import virtualizarr.accessor

    one, two = pd.Timestamp("2019-01-03"), pd.Timestamp("2019-01-04")
    _fake_source(monkeypatch, {one: ["tmp"], two: ["tmp", "gust"]})
    listed, stamps = [], []
    fake_list = gefs.list_run

    def list_run(date, fs=None):
        listed.append(dt.datetime.now(dt.timezone.utc))
        return fake_list(date, fs)

    real = virtualizarr.accessor.VirtualiZarrDatasetAccessor.to_icechunk

    def to_icechunk(self, store, **kwargs):
        stamps.append(kwargs.get("last_updated_at"))
        return real(self, store, **kwargs)

    monkeypatch.setattr(gefs, "list_run", list_run)
    monkeypatch.setattr(
        virtualizarr.accessor.VirtualiZarrDatasetAccessor, "to_icechunk", to_icechunk
    )
    provider = gefs.GefsReforecastProvider("0p50", config=local_config)
    assert provider.run_batch([one, two])
    assert stamps and None not in stamps and len(set(stamps)) == 1
    # taken just before the first listing, rounded up to the whole second
    second = dt.timedelta(seconds=1)
    assert listed[0] - second <= stamps[0] <= listed[0] + second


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


# ------------------------------------------------------------------ review round 3


def _root(provider):
    import zarr

    return zarr.open_group(provider.repo().readonly_session("main").store, mode="r")


def test_days_out_of_order_or_repeated_are_refused(local_config, monkeypatch):
    one, two = pd.Timestamp("2019-01-03"), pd.Timestamp("2019-01-04")
    _fake_source(monkeypatch, {one: ["tmp"], two: ["tmp"]})
    provider = gefs.GefsReforecastProvider("0p50", config=local_config)
    for days in ([two, one], [one, one]):
        with pytest.raises(ValueError, match="ascending"):
            provider.run_batch(days)
    assert provider.ledger() == set()


def test_a_file_published_after_a_run_was_stored_is_raised_on_resume(local_config, monkeypatch):
    day = pd.Timestamp("2019-01-03")
    tokens = {day: ["tmp"]}
    _fake_source(monkeypatch, tokens)
    provider = gefs.GefsReforecastProvider("0p50", config=local_config)
    provider.audit_runs([day])
    assert provider.run_batch([day])
    provider.audit_runs([day])
    tokens[day].append("gust")
    with pytest.raises(gefs.LateFilesError, match="2019-01-03"):
        provider.audit_runs([day])
    with pytest.raises(gefs.LateFilesError):
        provider.run_year(2019, verify=False)
    assert provider.ledger() == {"2019-01-03"}


def test_a_run_that_was_empty_and_later_has_files_is_raised(local_config, monkeypatch):
    day = pd.Timestamp("2019-01-03")
    tokens = {day: []}
    _fake_source(monkeypatch, tokens)
    provider = gefs.GefsReforecastProvider("0p50", config=local_config)
    assert not provider.run_batch([day])
    tokens[day].append("tmp")
    with pytest.raises(gefs.LateFilesError):
        provider.audit_runs([day])


def _files(members, ranges=("Days:1-10", "Days:10-16"), tokens=("tmp", "gust")):
    return [
        gefs.SourceFile(m, r, t, f"s3://b/{m}/{r}/{t}")
        for m in members
        for r in ranges
        for t in tokens
    ]


def test_partial_reason_demands_the_members_and_the_same_files_for_each():
    thursday, wednesday = pd.Timestamp("2019-01-03"), pd.Timestamp("2019-01-02")
    assert gefs.partial_reason(thursday, []) is None
    assert gefs.partial_reason(thursday, _files(range(5))) is None
    assert "expected 5" in gefs.partial_reason(thursday, _files(range(4)))
    assert "expected 11" in gefs.partial_reason(wednesday, _files(range(5)))
    short = [f for f in _files(range(5)) if not (f.member == 3 and f.token == "gust")]
    assert "lack files" in gefs.partial_reason(thursday, short)
    wed = _files(range(11), ("Days:1-10", "Days:10-35"))
    assert gefs.partial_reason(wednesday, wed) is None
    # A lone supplementary Days:10-16 file on a Wednesday is not a reason.
    assert gefs.partial_reason(wednesday, wed + _files([0], ("Days:10-16",), ("tmp",))) is None


def test_a_half_published_run_is_refused_unless_accepted(local_config, monkeypatch):
    day = pd.Timestamp("2019-01-03")
    _fake_source(monkeypatch, {day: ["tmp"]}, whole=False)
    provider = gefs.GefsReforecastProvider("0p50", config=local_config)
    with pytest.raises(gefs.PartialRunError, match="2019-01-03"):
        provider.run_batch([day])
    assert provider.ledger() == set()
    with pytest.raises(TypeError):
        provider.run_batch([day], accept_partial=True)
    assert provider.run_batch([day], accept_partial=["2019-01-03"])
    record = _root(provider).attrs[gefs.PARTIAL_ATTR]["2019-01-03"]
    assert "expected 5" in record["reason"]
    # members 2-4 of five lack the run's one Days:10-16 file; no member has Days:1-10
    found = {(m["member"], m["range"], m["file"]) for m in record["missing"]}
    assert found == {(m, "Days:10-16", "tmp") for m in (2, 3, 4)} | {
        (m, "Days:1-10", None) for m in range(5)
    }


def test_a_zero_byte_object_is_listed_apart_and_not_referenced():
    base = "noaa-gefs-retrospective/GEFSv12/reforecast/2000/2000110800"
    keys = [
        f"{base}/c00/Days:1-10/tmp_2m_2000110800_c00.grib2",
        f"{base}/c00/Days:1-10/pres_mslet_2000110800_c00.grib2",
        f"{base}/c00/Days:1-10/pres_mslet_2000110800_c00.grib2.idx",
    ]
    sizes = {keys[0]: 10, keys[1]: 0, keys[2]: 0}

    class Fs:
        def find(self, path, detail=False):
            return {k: {"size": sizes[k], "LastModified": MODIFIED} for k in keys}

    listing = gefs.list_run(pd.Timestamp("2000-11-08"), Fs())
    assert [f.token for f in listing.files] == ["tmp_2m"]
    assert [(f.token, stamp) for f, stamp in listing.empty] == [
        ("pres_mslet", MODIFIED.isoformat())
    ]
    assert dict(listing.outside) == {keys[1]: "empty_file"}


def test_a_run_whose_only_gap_is_a_zero_byte_object_is_written_and_recorded(
    local_config, monkeypatch
):
    day = pd.Timestamp("2019-01-03")
    _fake_source(monkeypatch, {day: ["tmp", "gust"]}, empty_by_day={day: [(1, "gust")]})
    provider = gefs.GefsReforecastProvider("0p50", config=local_config)
    assert provider.run_batch([day])
    root = _root(provider)
    record = root.attrs[gefs.PARTIAL_ATTR]["2019-01-03"]
    assert record["reason"] == gefs.EMPTY_REASON
    assert record["missing"] == [
        {
            "member": 1,
            "range": "Days:10-16",
            "file": "gust",
            "reason": gefs.EMPTY_REASON,
            "last_modified": "2023-02-13T17:27:05+00:00",
        }
    ]
    assert "zero-byte objects carry no data" in record["accepted"]
    assert root.attrs[gefs.SKIPPED_ATTR]["by_reason"] == {"empty_file": 1}
    gust = root["sfc/instant/gust"][0, :2, 0, 0, 0]
    assert np.isnan(gust[1])


def test_zero_byte_objects_of_stored_runs_are_recorded_once(local_config, monkeypatch):
    day = pd.Timestamp("2019-01-03")
    empty = {}
    _fake_source(monkeypatch, {day: ["tmp"]}, empty_by_day=empty)
    provider = gefs.GefsReforecastProvider("0p50", config=local_config)
    assert provider.run_batch([day])
    assert gefs.PARTIAL_ATTR not in _root(provider).attrs
    before = len(list(provider.repo().ancestry(branch="main")))
    empty[day] = [(1, "tmp")]  # what a listing that sees sizes finds
    assert provider.record_empty_files() == ["2019-01-03"]
    root = _root(provider)
    assert root.attrs[gefs.PARTIAL_ATTR]["2019-01-03"]["missing"][0]["file"] == "tmp"
    assert root.attrs[gefs.SKIPPED_ATTR]["by_reason"] == {"empty_file": 1}
    assert root.attrs[gefs.LEDGER_ATTR] == ["2019-01-03"]
    assert len(list(provider.repo().ancestry(branch="main"))) == before + 1
    assert provider.record_empty_files() == []
    assert len(list(provider.repo().ancestry(branch="main"))) == before + 1


def test_an_unlisted_partial_date_is_refused_when_others_are_accepted(local_config, monkeypatch):
    """Only the dates listed may be written partial."""
    one, two = pd.Timestamp("2019-01-03"), pd.Timestamp("2019-01-04")
    _fake_source(monkeypatch, {one: ["tmp"], two: ["tmp"]}, whole=False)
    provider = gefs.GefsReforecastProvider("0p50", config=local_config)
    with pytest.raises(gefs.PartialRunError, match="2019-01-04"):
        provider.run_batch([one, two], accept_partial=["2019-01-03"])
    assert provider.ledger() == set()


def test_an_accepted_run_that_changes_between_listings_is_rerun_whole(local_config, monkeypatch):
    """A file published between listings stops the batch; the rerun writes the run whole.

    The rerun lists the new file in its first listing, so the batch's checksum time is
    never earlier than a referenced file's publication.
    """
    day = pd.Timestamp("2019-01-03")
    _fake_source(monkeypatch, {day: ["tmp"]}, whole=False)
    calls = []

    def list_run(date, fs=None):
        members = (0, 1) if not calls else range(5)
        calls.append(date)
        files = [
            gefs.SourceFile(
                m, "Days:10-16", "tmp", f"s3://noaa-gefs-retrospective/{date:%Y%m%d}/tmp"
            )
            for m in members
        ]
        return gefs.RunListing(files, [], [f"{f.url}/{f.member}" for f in files])

    monkeypatch.setattr(gefs, "list_run", list_run)
    monkeypatch.setattr(
        gefs, "partial_reason", lambda date, files: None if len(files) == 5 else "members"
    )
    provider = gefs.GefsReforecastProvider("0p50", config=local_config)
    with pytest.raises(gefs.ListingChangedError, match="rerun"):
        provider.run_batch([day], accept_partial=["2019-01-03"])
    assert provider.ledger() == set() and len(calls) == 2
    assert provider.run_batch([day], accept_partial=["2019-01-03"])
    assert len(calls) == 3  # whole at the first listing: no second one
    assert "2019-01-03" not in _root(provider).attrs.get(gefs.PARTIAL_ATTR, {})


def test_missing_files_names_each_member_and_file():
    """Absent members lack every file of the range; others lack what the rest have."""
    thursday = pd.Timestamp("2019-01-03")
    files = [f for f in _files(range(4)) if not (f.member == 1 and f.token == "gust")]
    missing = {(m["member"], m["file"]) for m in gefs.missing_files(thursday, files)}
    tokens = {f.token for f in files}
    assert missing == {(1, "gust")} | {(4, t) for t in tokens}
    no_main = [f for f in _files(range(5)) if f.forecast_range == "Days:1-10"]
    empty = [m for m in gefs.missing_files(thursday, no_main) if m["range"] == "Days:10-16"]
    assert [(m["member"], m["file"]) for m in empty] == [(m, None) for m in range(5)]


def test_list_run_names_the_reason_for_every_key_it_does_not_reference():
    base = "noaa-gefs-retrospective/GEFSv12/reforecast/2019/2019010200"
    keys = [
        f"{base}/c00/Days:1-10/tmp_2m_2019010200_c00.grib2",
        f"{base}/c00/Days:1-10/tmp_2m_2019010200_c00.grib2.idx",
        f"{base}/c00/Days:1-10/orphan_2019010200_c00.grib2.idx",
        f"{base}/c00/Days:1-10/notes.txt",
        f"{base}/p11/Days:1-10/tmp_2m_2019010200_p11.grib2",
        f"{base}/c00/Days:2-3/tmp_2m_2019010200_c00.grib2",
        f"{base}/c00/Days:1-10/tmp_2m_201901200_c00.grib2",
        f"{base}/c00/Days:1-10/tmp_2m_2019012300_p10.grib2",
        f"{base}/c00/Days:1-10/tmp_2m_2019010200_p01.grib2",
    ]

    class Fs:
        def find(self, path, detail=False):
            return {key: {"LastModified": MODIFIED} for key in keys} if detail else keys

    listing = gefs.list_run(pd.Timestamp("2019-01-02"), Fs())
    assert [f.token for f in listing.files] == ["tmp_2m"]
    assert dict(listing.outside) == {
        keys[2]: "idx_without_grib2",
        keys[3]: "not_grib2",
        keys[4]: "unknown_member",
        keys[5]: "unknown_range",
        keys[6]: "name_not_this_run",
        keys[7]: "name_not_this_run",
        keys[8]: "name_not_this_run",
    }
    assert listing.digest == gefs.list_run(pd.Timestamp("2019-01-02"), Fs()).digest


def test_skipped_keys_are_listed_in_a_bounded_attr_and_in_full_in_a_sidecar(
    local_config, monkeypatch
):
    day = pd.Timestamp("2019-01-03")
    outside = [(f"b/extra{i}", "not_grib2") for i in range(50)] + [("b/odd", "unknown_member")]
    _fake_source(monkeypatch, {day: ["tmp"]}, outside=outside)
    provider = gefs.GefsReforecastProvider("0p50", config=local_config)
    assert provider.run_batch([day])
    root = _root(provider)
    attr = root.attrs[gefs.SKIPPED_ATTR]
    assert attr["count"] == 51 and attr["by_reason"] == {"not_grib2": 50, "unknown_member": 1}
    assert len(attr["examples"]) == gefs.SKIPPED_EXAMPLES
    keys, reasons = (root[n][:] for n in gefs.SKIPPED_ARRAYS)
    assert len(keys) == 51 and set(reasons) == {"not_grib2", "unknown_member"}
    assert "b/odd" in set(keys)
    assert root.attrs["reconciliation"]["2019"]["files_outside_layout"] == 51


def test_retry_call_backs_off_on_throttling_and_server_errors(monkeypatch):
    sleeps = []
    monkeypatch.setattr(gefs.time, "sleep", sleeps.append)
    monkeypatch.setattr(gefs.random, "random", lambda: 1.0)
    outcomes = [OSError("429 Too Many Requests"), TimeoutError("timed out"), OSError("503"), "ok"]

    def flaky():
        value = outcomes.pop(0)
        if isinstance(value, Exception):
            raise value
        return value

    assert gefs.retry_call(flaky) == "ok"
    assert sleeps == [0.5, 1.0, 2.0]


def test_retry_call_gives_up_after_its_attempts_and_never_retries_a_404(monkeypatch):
    sleeps = []
    monkeypatch.setattr(gefs.time, "sleep", sleeps.append)
    calls = []

    def always():
        calls.append(1)
        raise OSError("500 Internal Server Error")

    with pytest.raises(OSError):
        gefs.retry_call(always, attempts=4)
    assert len(calls) == 4 and len(sleeps) == 3 and max(sleeps) <= 4.0
    calls.clear()

    def missing():
        calls.append(1)
        raise FileNotFoundError("NoSuchKey 404")

    with pytest.raises(FileNotFoundError):
        gefs.retry_call(missing)
    assert len(calls) == 1
    assert "planetary-datasets" in gefs.USER_AGENT


def test_init_time_has_an_explicit_fill_value_and_decodes_across_appends(local_config, monkeypatch):
    days = [pd.Timestamp(f"2019-01-0{d}") for d in (3, 4, 5)]
    _fake_source(monkeypatch, {d: ["tmp"] for d in days})
    provider = gefs.GefsReforecastProvider("0p50", config=local_config)
    assert provider.run_range(days, batch_days=1) == 3
    store = provider.repo().readonly_session("main").store
    ds = xr.open_zarr(store, group="sfc/instant", consolidated=False)
    assert list(ds["init_time"].values) == [np.datetime64(d, "ns") for d in days]
    import zarr

    array = zarr.open_group(store, mode="r")["sfc/instant/init_time"]
    assert array.dtype == np.int64
    assert array.attrs["_FillValue"] == np.iinfo(np.int64).min
    assert array.attrs["units"].startswith("seconds since 1970-01-01")
    assert gefs.INIT_TIME_ENCODING["_FillValue"] == np.iinfo(np.int64).min


def test_a_failed_reconciliation_leaves_the_store_untouched(local_config, monkeypatch):
    one, two = pd.Timestamp("2019-01-03"), pd.Timestamp("2019-01-04")
    _fake_source(monkeypatch, {one: ["tmp"], two: ["tmp"]})
    provider = gefs.GefsReforecastProvider("0p50", config=local_config)
    assert provider.run_batch([one])
    before = provider.repo().lookup_branch("main")
    monkeypatch.setattr(
        gefs.GefsReforecastProvider,
        "_reconcile",
        staticmethod(
            lambda root, year, counts: (_ for _ in ()).throw(gefs.ReconciliationError("x"))
        ),
    )
    with pytest.raises(gefs.ReconciliationError):
        provider.run_batch([two])
    assert provider.repo().lookup_branch("main") == before
    root = _root(provider)
    assert provider.ledger() == {"2019-01-03"}
    assert root["sfc/instant/tmp"].shape[0] == 1 and root["sfc/instant/init_time"].shape == (1,)


def test_resuming_a_finished_range_is_idempotent(local_config, monkeypatch):
    days = [pd.Timestamp(f"2019-01-0{d}") for d in (3, 4)]
    _fake_source(monkeypatch, {d: ["tmp"] for d in days})
    provider = gefs.GefsReforecastProvider("0p50", config=local_config)
    assert provider.run_range(days) == 1
    before = provider.repo().lookup_branch("main")
    attrs = dict(_root(provider).attrs)
    provider.audit_runs(days)
    assert provider.run_range(days) == 0
    assert provider.repo().lookup_branch("main") == before
    assert dict(_root(provider).attrs) == attrs


def test_a_concurrent_commit_raises_and_the_loser_writes_nothing(local_config, monkeypatch):
    import icechunk

    day = pd.Timestamp("2019-01-03")
    _fake_source(monkeypatch, {day: ["tmp"]})
    loser = gefs.GefsReforecastProvider("0p50", config=local_config)
    winner = gefs.GefsReforecastProvider("0p50", config=local_config)
    real = gefs.GefsReforecastProvider._reconcile
    fired = []

    def reconcile(root, year, counts):
        if not fired:
            fired.append(1)
            assert winner.run_batch([day])
        real(root, year, counts)

    monkeypatch.setattr(gefs.GefsReforecastProvider, "_reconcile", staticmethod(reconcile))
    with pytest.raises(icechunk.ConflictError):
        loser.run_batch([day])
    root = _root(loser)
    assert loser.ledger() == {"2019-01-03"}
    assert root["sfc/instant/tmp"].shape[0] == 1
    assert root.attrs[gefs.RECONCILIATION_ATTR]["2019"]["refs_written"] == 4


def _verify_hooks(provider, decoded=0.0, steps=None):
    """Hooks that serve zeros through the store and ``decoded`` as the ecCodes values."""
    seen = {}
    hours = PRODUCTS["0p50"].steps

    def read(array, index):
        seen["step"] = hours[index[2]]
        return np.zeros((361, 720))

    def decode(data):
        return np.full((361, 720), decoded), {"shortName": "t", "endStep": seen["step"]}

    return {"fetch": lambda url, offset, length: b"", "decode": decode, "read": read}


def test_verify_year_passes_when_store_and_source_agree(local_config, monkeypatch):
    from planetary_datasets.providers.virtualized.gefsv12_reforecast_check import verify_year

    day = pd.Timestamp("2019-01-03")
    _fake_source(monkeypatch, {day: ["tmp"]})
    provider = gefs.GefsReforecastProvider("0p50", config=local_config)
    assert provider.run_batch([day])
    rows = verify_year(provider.repo(), 2019, samples=2, **_verify_hooks(provider))
    assert sum(r.chunks for r in rows) == 4


def test_verify_year_detects_a_value_mismatch(local_config, monkeypatch):
    from planetary_datasets.providers.virtualized.gefsv12_reforecast_check import verify_year

    day = pd.Timestamp("2019-01-03")
    _fake_source(monkeypatch, {day: ["tmp"]})
    provider = gefs.GefsReforecastProvider("0p50", config=local_config)
    assert provider.run_batch([day])
    with pytest.raises(gefs.ReconciliationError, match="differs from ecCodes"):
        verify_year(provider.repo(), 2019, samples=2, **_verify_hooks(provider, decoded=1.0))


def test_verify_year_detects_a_reference_count_mismatch(local_config, monkeypatch):
    import zarr

    from planetary_datasets.providers.virtualized.gefsv12_reforecast_check import verify_year

    day = pd.Timestamp("2019-01-03")
    _fake_source(monkeypatch, {day: ["tmp"]})
    provider = gefs.GefsReforecastProvider("0p50", config=local_config)
    assert provider.run_batch([day])
    session = provider.repo().writable_session("main")
    root = zarr.open_group(session.store, mode="a")
    ledger = root.attrs[gefs.RECONCILIATION_ATTR]
    ledger["2019"]["refs_written"] += 1
    root.attrs[gefs.RECONCILIATION_ATTR] = ledger
    session.commit("tamper")
    with pytest.raises(gefs.ReconciliationError, match="references stored"):
        verify_year(provider.repo(), 2019, samples=2, **_verify_hooks(provider))


def _grib(keys, seed):
    eccodes = pytest.importorskip("eccodes")
    handle = eccodes.codes_grib_new_from_samples("regular_ll_sfc_grib2")
    for key, value in (("Ni", 12), ("Nj", 7), ("jScansPositively", 0), ("stepRange", "3")):
        eccodes.codes_set(handle, key, value)
    for key, value in keys.items():
        eccodes.codes_set(handle, key, value)
    eccodes.codes_set_values(handle, np.random.default_rng(seed).normal(size=84))
    message = eccodes.codes_get_message(handle)
    eccodes.codes_release(handle)
    return message


def _synthetic_file(tmp_path, entries):
    """Write ``entries`` (ecCodes keys, idx level text, idx variable) as a GRIB and its index."""
    from obspec_utils.registry import ObjectStoreRegistry
    from obstore.store import LocalStore

    data, lines = b"", []
    for number, (keys, level, name) in enumerate(entries, 1):
        lines.append(f"{number}:{len(data)}:d=2019010300:{name}:{level}:3 hour fcst\n")
        data += _grib(keys, number)
    (tmp_path / "s.grib2").write_bytes(data)
    (tmp_path / "s.grib2.idx").write_text("".join(lines))
    return ObjectStoreRegistry({f"file://{tmp_path}": LocalStore(str(tmp_path))})


def _layer(top, bottom):
    keys = {"typeOfFirstFixedSurface": 106, "typeOfSecondFixedSurface": 106}
    for side, value in (("First", top), ("Second", bottom)):
        keys[f"scaleFactorOf{side}FixedSurface"] = 1
        keys[f"scaledValueOf{side}FixedSurface"] = value
    return keys


def test_every_soil_layer_is_referenced_including_the_top_one(tmp_path):
    layers = [(0, 1), (1, 4), (4, 10), (10, 20)]
    entries = [(_layer(a, b), f"{a / 10:g}-{b / 10:g} m below ground", "SOILW") for a, b in layers]
    registry = _synthetic_file(tmp_path, entries)
    file = gefs.SourceFile(0, "Days:1-10", "soilw_bgrnd", f"file://{tmp_path}/s.grib2")
    result = gefs._file_pieces(file, pd.Timestamp("2019-01-03"), registry)
    assert result.error is None and result.indexed == result.parsed == 4
    depths = sorted(
        float(v) for items in result.pieces.values() for *_, p, _s in items for v in p.levels[0]
    )
    assert depths == [0.0, 0.1, 0.4, 1.0]


def test_every_isentropic_level_is_referenced(tmp_path):
    entries = []
    for kelvin in (310, 320, 350):
        keys = {
            "typeOfFirstFixedSurface": 107,
            "scaleFactorOfFirstFixedSurface": 0,
            "scaledValueOfFirstFixedSurface": kelvin,
        }
        entries.append((keys, f"{kelvin} K isentropic level", "PVORT"))
    registry = _synthetic_file(tmp_path, entries)
    file = gefs.SourceFile(0, "Days:1-10", "pvort_isen", f"file://{tmp_path}/s.grib2")
    result = gefs._file_pieces(file, pd.Timestamp("2019-01-03"), registry)
    assert result.error is None and result.indexed == result.parsed == 3
    levels = sorted(
        float(v) for items in result.pieces.values() for *_, p, _s in items for v in p.levels[0]
    )
    assert levels == [310.0, 320.0, 350.0]


def test_list_run_keeps_the_last_modified_time_of_every_referenced_file():
    """Only referenced GRIB files contribute a last-modified time."""
    base = "noaa-gefs-retrospective/GEFSv12/reforecast/2019/2019010200"
    keys = [f"{base}/c00/Days:1-10/tmp_2m_2019010200_c00.grib2", f"{base}/c00/notes.txt"]

    class Fs:
        def find(self, path, detail=False):
            return {key: {"LastModified": MODIFIED} for key in keys}

    listing = gefs.list_run(pd.Timestamp("2019-01-02"), Fs())
    assert listing.modified == [MODIFIED]
