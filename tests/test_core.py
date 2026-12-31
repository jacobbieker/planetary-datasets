"""Offline tests for the CORe virtual stores and the shared GRIB reference helpers."""

from __future__ import annotations

import icechunk
import numpy as np
import pandas as pd
import pytest

import eccodes

from planetary_datasets.providers.virtualized import core, grib_refs

ROWS = [  # (idx var, idx level, idx timing, shortName-free numeric seed)
    ("PRES", "surface", "anl", 1),
    ("TMP", "500 mb", "anl", 2),
    ("TMP", "850 mb", "anl", 3),
    ("HGT", "500 mb", "anl", 4),
    ("DLWRF", "surface", "0-3 hour ave fcst", 5),
    ("SOILW", "0-0.1 m below ground", "anl", 6),
]


def message(when: pd.Timestamp, seed: int) -> bytes:
    """A GRIB2 message on a Gaussian grid with complex packing and spatial differencing."""
    handle = eccodes.codes_grib_new_from_samples("regular_gg_sfc_grib2")
    eccodes.codes_set(handle, "dataDate", int(when.strftime("%Y%m%d")))
    eccodes.codes_set(handle, "dataTime", int(when.strftime("%H%M")))
    eccodes.codes_set(handle, "packingType", "grid_complex_spatial_differencing")
    n = eccodes.codes_get(handle, "numberOfPoints")
    rng = np.random.default_rng(seed)
    eccodes.codes_set_values(handle, 250 + 10 * rng.random(n))
    out = eccodes.codes_get_message(handle)
    eccodes.codes_release(handle)
    return out


def write_file(src, kind, when, rows=ROWS, index=True):
    """A ``<kind>.<YYYYMMDDHH>.grb`` with one message per row and its wgrib2 ``.idx``."""
    stamp = when.strftime("%Y%m%d%H")
    blob, lines = b"", []
    for number, (var, level, timing, seed) in enumerate(rows, 1):
        lines.append(f"{number}:{len(blob)}:d={stamp}:{var}:{level}:{timing}:")
        blob += message(when, seed + int(when.hour))
    (src / f"{kind}.{stamp}.grb").write_bytes(blob)
    if index:
        (src / f"{kind}.{stamp}.idx").write_text("\n".join(lines) + "\n")
    return core.Source(kind, when, f"file://{src}/{kind}.{stamp}.grb")


@pytest.fixture
def archive(tmp_path):
    """A local source directory, its registry and a repository config authorising it."""
    from obspec_utils.registry import ObjectStoreRegistry
    from obstore.store import LocalStore

    src = tmp_path / "src"
    src.mkdir()
    registry = ObjectStoreRegistry({f"file://{src}": LocalStore(str(src))})
    config = icechunk.RepositoryConfig.default()
    config.set_virtual_chunk_container(
        icechunk.VirtualChunkContainer(f"file://{src}/", icechunk.local_filesystem_store(str(src)))
    )
    return src, registry, config


def open_repo(local_config, config, src, name="test/core.icechunk"):
    """The store opened for writing and authorised to read the local source back."""
    return icechunk.Repository.open_or_create(
        local_config.icechunk_storage(name),
        config,
        authorize_virtual_chunk_access=icechunk.containers_credentials(
            {f"file://{src}/": icechunk.credentials.LocalFileSystemAccess}
        ),
    )


T0 = pd.Timestamp("2024-12-01T00:00")


def test_stores_and_licence():
    """Stores and licence."""
    assert core.STORE_PREFIXES == {
        "pgb": "bkr/gfs/virtualized/core_3hr_pgb.icechunk",
        "flx": "bkr/gfs/virtualized/core_3hr_flx.icechunk",
    }
    assert "public domain" in core.LICENSE and core.BUCKET in core.BASE_URL
    assert core.source_url("pgb", T0) == (
        f"{core.BASE_URL}/grib/3hour/pgb/2024/12/pgb.2024120100.grb"
    )


def test_levels_groups_and_timings():
    """Levels groups and timings."""
    assert grib_refs.split_level("500 mb") == ("# mb", (500.0,))
    assert grib_refs.split_level("0-0.1 m below ground") == ("#-# m below ground", (0.0, 0.1))
    assert grib_refs.split_level("6000-0 m above ground") == ("#-# m above ground", (6000.0, 0.0))
    assert grib_refs.split_level("PV=-1e-06 (Km^2/kg/s) surface") == (
        "PV=# (Km^2/kg/s) surface",
        (-1e-06,),
    )
    assert grib_refs.split_level("tropopause") == ("tropopause", ())
    assert grib_refs.split_level("0C isotherm") == ("0C isotherm", ())
    assert grib_refs.slug("# m above ground") == "m_above_ground"
    assert grib_refs.slug("#-# m below ground") == "layer_m_below_ground"
    assert core.timing_suffix("anl") == "" and core.timing_suffix(None) == ""
    assert core.timing_suffix("0-3 hour ave fcst") == "_ave3h"
    assert core.timing_suffix("0-3 hour acc fcst") == "_acc3h"


def test_field_names_from_the_documentation():
    """Field names from the documentation."""
    text = "Pgb Field\n\nTMP\tTemperature [K]\nU-GWD   Zonal Flux of Gravity Wave Stress [N/m^2]\n"
    assert core.field_names(text) == {
        "TMP": ("Temperature", "K"),
        "U-GWD": ("Zonal Flux of Gravity Wave Stress", "N/m^2"),
    }


def test_listing_reports_gaps_odd_names_and_missing_indexes():
    """Listing reports gaps odd names and missing indexes."""
    import obstore
    from obstore.store import MemoryStore

    store = MemoryStore()
    base = "grib/3hour/pgb/2024/12/"
    for stamp in ("2024120100", "2024120103", "2024120109"):  # 06 is missing
        obstore.put(store, f"{base}pgb.{stamp}.grb", b"x")
        obstore.put(store, f"{base}pgb.{stamp}.idx", b"x")
    obstore.put(store, f"{base}pgb.2024120112.grb", b"x")  # no index
    obstore.put(store, f"{base}pgb.2024120115.idx", b"x")
    obstore.put(store, f"{base}notes.txt", b"x")
    obstore.put(store, f"{base}pgb.2024120101.grb", b"x")  # off the 3-hour step
    problems: list = []
    got = core.list_files("pgb", T0, pd.Timestamp("2024-12-31"), store, problems)
    assert [s.time.hour for s in got] == [0, 3, 9]
    text = "\n".join(problems)
    assert "notes.txt" in text and "no .idx" in text and "missing 3-hour steps" in text
    assert "not on the three-hour step" in text


def test_header_codec_and_scan(archive):
    """Header codec and scan."""
    src, registry, _ = archive
    source = write_file(src, "pgb", T0)
    entries = grib_refs.index_entries(registry, source.url, index_path=core._index_path)
    scanned = grib_refs.scan_entries(registry, source.url)
    assert [e.offset for e in entries] == [e.offset for e in scanned]
    headers = grib_refs.fetch_headers(registry, source.url, entries)
    assert len(headers) == len(ROWS)
    first = headers[0]
    assert first.grid_template == 40 and first.data_template == 3  # complex + differencing
    assert pd.Timestamp(first.reference_time) == T0
    assert first.grid_shape[0] * first.grid_shape[1] == first.grid_points
    blob = (src / "pgb.2024120100.grb").read_bytes()
    lo, hi = entries[1].offset, entries[1].offset + entries[1].length
    got = grib_refs.decode_message(blob[lo:hi], first.grid_shape)
    handle = eccodes.codes_new_from_message(blob[lo:hi])
    want = eccodes.codes_get_values(handle).reshape(first.grid_shape)
    np.testing.assert_array_equal(got, want)
    codecs = grib_refs.eccodes_codecs()
    assert codecs == [{"name": "eccodes_grib"}]
    from zarr.registry import get_codec_class

    assert get_codec_class("eccodes_grib") is grib_refs.EccodesGribCodec
    assert grib_refs.EccodesGribCodec.from_dict(codecs[0]).to_dict() == codecs[0]
    with pytest.raises(ValueError):
        grib_refs.decode_message(blob[lo:hi], (3, 3))


def test_gribberish_cannot_read_gaussian_grids():
    """The reason CORe has its own codec. Fails once gribberish supports template 3.40."""
    import gribberish

    with pytest.raises(Exception, match="latitude longitude"):
        gribberish.parse_grib_message_metadata(message(T0, 1), 0)


def test_gribberish_codec_pipeline_matches_gribberishs_own():
    """Gribberish codec pipeline matches gribberishs own."""
    from gribberish.virtualizarr.parser import _gribberish_codecs

    assert grib_refs.gribberish_codecs("tmp") == _gribberish_codecs("tmp", north_up=True)


def run_core(repo, sources, registry, **kwargs):
    """One run of the pgb store without retry pauses."""
    return core.run(repo, "pgb", sources, registry, pause=0.0, workers=2, **kwargs)


def test_append_late_readback_and_values(archive, local_config):
    """Append late readback and values."""
    src, registry, config = archive
    repo = open_repo(local_config, config, src)
    later = [write_file(src, "pgb", T0 + pd.Timedelta(hours=3 * i)) for i in range(1, 4)]
    got = run_core(repo, later[:2], registry, batch=1)
    assert got["appended"] == 2 and got["late"] == 0 and got["checked"] == 2
    older = write_file(src, "pgb", T0)
    got = run_core(repo, [older, *later], registry)
    # The two stored files are skipped; the new newest is appended, the older one goes aside.
    assert got["appended"] == 1 and got["late"] == 1 and got["checked"] >= 2

    session = repo.readonly_session("main")
    main = core.stored_group(session, "isobaric_hpa")
    assert list(main.indexes["time"]) == [T0 + pd.Timedelta(hours=h) for h in (3, 6, 9)]
    assert main.indexes["time"].is_unique
    assert list(core.stored_group(session, "late/isobaric_hpa").indexes["time"]) == [T0]
    assert list(main.level.values) == [500.0, 850.0]
    # HGT has no 850 mb message: a missing chunk, NaN.
    assert np.isnan(main["HGT"].sel(level=850.0).values).all()
    assert np.isfinite(main["HGT"].sel(level=500.0).values).all()
    layer = core.stored_group(session, "layer_m_below_ground")
    assert float(layer.level_end[0]) == 0.1 and "SOILW" in layer
    assert "DLWRF_ave3h" in core.stored_group(session, "surface")
    root = dict(__import__("zarr").open_group(session.store, mode="r").attrs)
    assert root["license"] == core.LICENSE and root["writer"] in ("", None)

    # Values read through the references equal ecCodes on the source file.
    entries = grib_refs.index_entries(registry, later[0].url, index_path=core._index_path)
    want = core.decode_source(later[0], registry, entries)
    np.testing.assert_array_equal(
        main["TMP"].sel(time=later[0].time, level=500.0).values, want[1].astype("f4")
    )
    again = run_core(repo, later, registry)
    assert again["appended"] == 0 and again["late"] == 0


def test_a_different_layout_is_left_out_and_reported(archive, local_config):
    """A different layout is left out and reported."""
    src, registry, config = archive
    repo = open_repo(local_config, config, src)
    good = write_file(src, "pgb", T0)
    odd = write_file(src, "pgb", T0 + pd.Timedelta(hours=3), rows=ROWS[:4])
    problems: list = []
    got = run_core(repo, [good, odd], registry, problems=problems)
    assert got["appended"] == 1 and len(got["skipped"]) == 1
    assert problems and "layout" in problems[0]


def test_a_file_that_will_not_open_raises_before_newer_files_are_written(archive, local_config):
    """A file that will not open raises before newer files are written."""
    src, registry, config = archive
    repo = open_repo(local_config, config, src)
    first = write_file(src, "pgb", T0)
    broken = write_file(src, "pgb", T0 + pd.Timedelta(hours=3), index=False)
    last = write_file(src, "pgb", T0 + pd.Timedelta(hours=6))
    with pytest.raises(FileNotFoundError):
        run_core(repo, [first, broken, last], registry, batch=3)
    session = repo.readonly_session("main")
    assert core.stored_group(session, "isobaric_hpa") is None


def test_a_file_that_disagrees_with_its_name_is_left_out(archive, local_config):
    """A file that disagrees with its name is left out."""
    src, registry, config = archive
    repo = open_repo(local_config, config, src)
    good = write_file(src, "pgb", T0)
    liar = write_file(src, "pgb", T0 + pd.Timedelta(hours=3))
    wrong = core.Source("pgb", T0 + pd.Timedelta(hours=6), liar.url)
    got = run_core(repo, [good, wrong], registry)
    assert got["appended"] == 1 and "reference time" in got["skipped"][0][1]


def test_a_readback_mismatch_fails_the_run(archive, local_config, monkeypatch):
    """A readback mismatch fails the run."""
    src, registry, config = archive
    repo = open_repo(local_config, config, src)
    source = write_file(src, "pgb", T0)
    real = core.decode_source

    def changed(*args, **kwargs):
        return [m + 1.0 for m in real(*args, **kwargs)]

    monkeypatch.setattr(core, "decode_source", changed)
    with pytest.raises(AssertionError):
        run_core(repo, [source], registry)


def test_a_second_writer_is_refused(archive, local_config):
    """A second writer is refused."""
    from planetary_datasets.providers.odim.pvol import WriterError, claim_writer

    src, registry, config = archive
    repo = open_repo(local_config, config, src)
    claim_writer(repo, "someone-else")
    with pytest.raises(WriterError):
        run_core(repo, [write_file(src, "pgb", T0)], registry)


def test_codec_rejects_unknown_configuration():
    """An unknown codec key is an error naming the key, not silently ignored."""
    with pytest.raises(ValueError, match="unknown configuration.*bogus"):
        grib_refs.EccodesGribCodec.from_dict(
            {"name": "eccodes_grib", "configuration": {"north_up": True, "bogus": 1}}
        )
    assert grib_refs.EccodesGribCodec.from_dict(
        {"name": "eccodes_grib", "configuration": {"north_up": True}}
    ).north_up


def test_parallel_decode_matches_serial(archive):
    """Many threads decoding at once give exactly the serial results."""
    from concurrent.futures import ThreadPoolExecutor

    src, registry, _ = archive
    source = write_file(src, "pgb", T0)
    entries = grib_refs.index_entries(registry, source.url, index_path=core._index_path)
    blob = (src / "pgb.2024120100.grb").read_bytes()
    messages = [blob[e.offset : e.offset + e.length] for e in entries]
    shape = grib_refs.message_grid(messages[0])
    serial = [grib_refs.decode_message(m, shape) for m in messages]
    with ThreadPoolExecutor(8) as pool:
        parallel = list(pool.map(lambda m: grib_refs.decode_message(m, shape), messages * 8))
    for i, got in enumerate(parallel):
        np.testing.assert_array_equal(got, serial[i % len(messages)])


def test_a_transient_failure_is_retried(archive, local_config, monkeypatch):
    """A read that fails once is retried and the file is written."""
    src, registry, config = archive
    repo = open_repo(local_config, config, src)
    source = write_file(src, "pgb", T0)
    real, calls = grib_refs.index_entries, []

    def flaky(*args, **kwargs):
        calls.append(1)
        if len(calls) == 1:
            raise OSError("connection reset")
        return real(*args, **kwargs)

    monkeypatch.setattr(grib_refs, "index_entries", flaky)
    got = run_core(repo, [source], registry)
    assert got["appended"] == 1 and len(calls) > 1


def test_a_persistent_failure_raises_before_newer_files_are_committed(
    archive, local_config, monkeypatch
):
    """A file failing every retry stops the run; nothing at or after it is committed."""
    src, registry, config = archive
    repo = open_repo(local_config, config, src)
    sources = [write_file(src, "pgb", T0 + pd.Timedelta("3h") * i) for i in range(3)]
    real = grib_refs.index_entries

    def broken(registry, url, *args, **kwargs):
        if sources[1].url == url:
            raise OSError("timed out")
        return real(registry, url, *args, **kwargs)

    monkeypatch.setattr(grib_refs, "index_entries", broken)
    with pytest.raises(OSError, match="timed out"):
        run_core(repo, sources, registry, batch=3)
    assert core.stored_group(repo.readonly_session("main"), "isobaric_hpa") is None


def test_a_truncated_header_or_empty_index_raises_and_is_not_a_skip(
    archive, local_config, monkeypatch
):
    """Parse failures propagate after the retries; only a definite mismatch is a skip."""
    src, registry, config = archive
    repo = open_repo(local_config, config, src)
    source = write_file(src, "pgb", T0)

    def short(*args, **kwargs):
        raise ValueError("message header is longer than the bytes fetched")

    monkeypatch.setattr(grib_refs, "fetch_headers", short)
    with pytest.raises(ValueError, match="longer than the bytes"):
        run_core(repo, [source], registry)
    monkeypatch.undo()
    monkeypatch.setattr(grib_refs, "index_entries", lambda *a, **k: [])
    with pytest.raises(ValueError, match="empty or unlengthed"):
        run_core(repo, [source], registry)


def test_the_readback_checks_coordinates(archive, local_config, monkeypatch):
    """Latitudes that differ from ecCodes' fail the run."""
    src, registry, config = archive
    repo = open_repo(local_config, config, src)
    source = write_file(src, "pgb", T0)
    real = core.grid_coordinates
    calls = []

    def shifted(*args, **kwargs):
        lat, lon = real(*args, **kwargs)
        calls.append(1)
        return (lat + 1.0, lon) if len(calls) > 1 else (lat, lon)

    monkeypatch.setattr(core, "grid_coordinates", shifted)
    with pytest.raises(AssertionError):
        run_core(repo, [source], registry)
