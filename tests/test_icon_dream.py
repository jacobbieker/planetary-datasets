"""Offline tests for the ICON-DREAM-EU virtual store, on tiny GRIB2 files shaped like DWD's.

The synthetic messages are written with ecCodes on the unstructured ICON grid template (3.101)
and CCSDS packing (5.42) when this ecCodes build has AEC, so the structural tests run on the same
packing as the real files; ``test_real_sample_*`` reads a real DWD message and is skipped unless
``ICON_DREAM_SAMPLE`` points to a downloaded monthly file.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta
from pathlib import Path

import icechunk
import numpy as np
import pandas as pd
import pytest

eccodes = pytest.importorskip("eccodes")

from planetary_datasets.providers.virtualized import grib_refs as codec  # noqa: E402
from planetary_datasets.providers.virtualized import icon_dream as idr  # noqa: E402

NCELL = 6


def encode(valid: datetime, level: int, values, packing: str, accumulated: bool = False) -> bytes:
    """One GRIB2 message on grid template 3.101 valid at ``valid`` (reference = day start)."""
    h = eccodes.codes_grib_new_from_samples("GRIB2")
    eccodes.codes_set(h, "gridDefinitionTemplateNumber", 101)
    eccodes.codes_set(h, "numberOfGridUsed", idr.GRID_NUMBER)
    eccodes.codes_set(h, "numberOfDataPoints", len(values))
    eccodes.codes_set(h, "uuidOfHGrid", idr.GRID_UUID.replace("-", ""))
    day = valid.replace(hour=0, minute=0)
    if accumulated and valid == day:
        day -= timedelta(days=1)
    eccodes.codes_set(h, "dataDate", int(f"{day:%Y%m%d}"))
    eccodes.codes_set(h, "dataTime", 0)
    hours = int((valid - day) / timedelta(hours=1))
    if accumulated:
        eccodes.codes_set(h, "productDefinitionTemplateNumber", 8)
        eccodes.codes_set(h, "typeOfStatisticalProcessing", 1)
        eccodes.codes_set(h, "lengthOfTimeRange", 1)
        eccodes.codes_set(h, "stepRange", f"{hours - 1}-{hours}")
    else:
        eccodes.codes_set(h, "stepRange", str(hours))
    if level:
        eccodes.codes_set(h, "typeOfLevel", "generalVerticalLayer")
        eccodes.codes_set(h, "level", level)
    eccodes.codes_set(h, "packingType", packing)
    eccodes.codes_set(h, "bitsPerValue", 16)
    eccodes.codes_set_values(h, np.asarray(values, dtype="f8"))
    out = eccodes.codes_get_message(h)
    eccodes.codes_release(h)
    return out


def packing_available() -> str:
    """``grid_ccsds`` when this ecCodes can write it, else ``grid_simple``."""
    try:
        encode(datetime(2010, 1, 1), 0, np.arange(NCELL) + 1.0, "grid_ccsds")
        return "grid_ccsds"
    except Exception:  # noqa: BLE001 - an ecCodes without AEC
        return "grid_simple"


PACKING = packing_available()


def write_month(path: Path, month: str, levels=(0,), hours=None, seed=0, accumulated=False):
    """A monthly file: one message per hour of ``month`` (``YYYY-MM``) and layer."""
    rng = np.random.default_rng(seed)
    first = pd.Timestamp(month + "-01").to_pydatetime()
    hours = 5 if hours is None else hours
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "wb") as fh:
        for i in range(hours):
            valid = first + timedelta(hours=i + int(accumulated))
            for level in levels:
                values = 280.0 + rng.random(NCELL) * 10
                fh.write(encode(valid, level, values, PACKING, accumulated))
    return path


class LocalHttp:
    """The ``Http`` interface over local files, with directory pages like DWD's index."""

    def __init__(self):
        """Count reads, so a test can see how many requests a scan made."""
        self.reads = 0

    def get_text(self, url: str) -> str:
        """A directory page like DWD's index."""
        folder = Path(url.removeprefix("file://"))
        rows = ['<a href="../">../</a>']
        for p in sorted(folder.iterdir()):
            name = p.name + ("/" if p.is_dir() else "")
            size = "-" if p.is_dir() else p.stat().st_size
            rows.append(f'<a href="{name}">{name}</a>      01-Jan-2026 12:00:00     {size}')
        return "\n".join(rows)

    def open(self, url: str, start: int = 0):
        """The local file from ``start``."""
        self.reads += 1
        fh = open(url.removeprefix("file://"), "rb")
        fh.seek(start)
        return fh

    def get_range(self, url: str, start: int, length: int) -> bytes:
        """A byte range of the local file."""
        self.reads += 1
        with open(url.removeprefix("file://"), "rb") as fh:
            fh.seek(start)
            return fh.read(length)


@pytest.fixture(autouse=True)
def no_retry_pause(monkeypatch):
    """Retries are immediate and few, so a failing test fails at once."""
    from planetary_datasets.providers.virtualized import aiwp_mlwp

    monkeypatch.setattr(aiwp_mlwp, "RETRY_PAUSE", 0.0)
    monkeypatch.setattr(aiwp_mlwp, "RETRIES", 1)
    monkeypatch.setattr(idr, "READ_PAUSE", 0.0)


@pytest.fixture
def archive(tmp_path, monkeypatch):
    """A local source tree laid out like ``hourly/``, patched in, and a repository config."""
    src = tmp_path / "hourly"
    src.mkdir()
    monkeypatch.setattr(idr, "NCELL", NCELL)
    monkeypatch.setattr(idr, "HOURLY", f"file://{src}")
    config = icechunk.RepositoryConfig.default()
    config.set_virtual_chunk_container(
        icechunk.VirtualChunkContainer(f"file://{src}/", icechunk.local_filesystem_store(str(src)))
    )
    return src, config


def grid():
    """Cell centres of the tiny test grid."""
    return idr.Grid(np.linspace(40, 60, NCELL), np.linspace(-5, 20, NCELL))


def open_repo(local_config, config, src, name="test/icon_dream.icechunk"):
    """A writable local repository that may read the source files."""
    return icechunk.Repository.open_or_create(
        local_config.icechunk_storage(name),
        config,
        authorize_virtual_chunk_access=icechunk.containers_credentials(
            {f"file://{src}/": icechunk.credentials.LocalFileSystemAccess}
        ),
    )


def month_of(src: Path, variable: str, ym: str) -> idr.Month:
    """The :class:`Month` of a file written by :func:`write_month`."""
    path = src / variable / f"ICON-DREAM-EU_{ym.replace('-', '')}_{variable}_hourly.grb"
    return idr.Month(variable, pd.Timestamp(ym + "-01"), f"file://{path}", path.stat().st_size)


def opener(month: idr.Month):
    """The file decoded directly with ecCodes."""
    return idr.DirectFile(Path(month.url.removeprefix("file://")))


@pytest.mark.parametrize("packing", ["grid_simple", PACKING])
@pytest.mark.parametrize("accumulated", [False, True])
def test_parse_header_matches_eccodes(packing, accumulated):
    """Valid time, layer, length and point count read by hand equal what ecCodes reports."""
    valid = datetime(2012, 3, 4, 5)
    message = encode(valid, 67, np.arange(NCELL) + 1.0, packing, accumulated)
    got = idr.parse_header(message[: idr.HEADER_BYTES])
    h = eccodes.codes_new_from_message(message)
    stamp = f"{eccodes.codes_get(h, 'validityDate')}{eccodes.codes_get(h, 'validityTime'):04d}"
    assert got.valid == datetime.strptime(stamp, "%Y%m%d%H%M") == valid
    assert got.level == eccodes.codes_get(h, "level") == 67
    assert got.length == len(message) and got.points == NCELL


def test_parse_header_refuses_other_messages():
    """A non-GRIB prefix is a layout error, not a crash."""
    with pytest.raises(idr.LayoutError):
        idr.parse_header(b"x" * 600)


def test_codec_decodes_a_message_like_ecodes_and_has_the_zarr_name():
    """The shared codec decodes a CCSDS message like ecCodes, and is registered as eccodes_grib."""
    values = np.arange(NCELL) * 0.5 + 250.0
    message = encode(datetime(2010, 1, 1), 0, values, PACKING)
    direct = eccodes.codes_get_values(eccodes.codes_new_from_message(message))
    np.testing.assert_array_equal(codec.decode_message(message, (1, NCELL))[0], direct)
    assert codec.EccodesGribCodec().to_dict() == {"name": "eccodes_grib"}
    from zarr.registry import get_codec_class

    assert get_codec_class("eccodes_grib") is codec.EccodesGribCodec
    assert idr.CODEC == "eccodes_grib"
    with pytest.raises(ValueError):
        codec.decode_message(message, (1, NCELL + 1))


def test_scan_walks_a_file_in_one_stream(archive):
    """Every message is found from its header in one request."""
    src, _ = archive
    write_month(src / "T_2M" / "ICON-DREAM-EU_201001_T_2M_hourly.grb", "2010-01", hours=6)
    month = month_of(src, "T_2M", "2010-01")
    http = LocalHttp()
    messages = idr.scan_file(month, http)
    assert len(messages) == 6 and http.reads == 1
    assert [m.valid for m in messages] == [datetime(2010, 1, 1, i) for i in range(6)]
    assert sum(m.length for m in messages) == month.size
    times, levels = idr.layout(messages, month)
    assert len(times) == 6 and levels == [0]


def test_dropped_stream_resumes_at_the_message_being_read(archive):
    """A connection that dies mid-file is reopened at the interrupted message, once."""
    src, _ = archive
    write_month(src / "T_2M" / "ICON-DREAM-EU_201001_T_2M_hourly.grb", "2010-01", hours=6)
    month = month_of(src, "T_2M", "2010-01")

    class Flaky(LocalHttp):
        def open(self, url, start=0):
            fh = super().open(url, start)
            if self.reads == 1:
                real = fh.read
                budget = [450]

                def read(n):
                    budget[0] -= n
                    if budget[0] < 0:
                        raise OSError("connection reset")
                    return real(n)

                fh.read = read
            return fh

    http = Flaky()
    got = idr.scan_file(month, http)
    assert http.reads == 2
    assert got == idr.scan_file(month, LocalHttp())


def test_layout_rejects_gaps_repeats_and_other_grids(archive):
    """Irregular files raise LayoutError."""
    src, _ = archive
    path = src / "T_2M" / "ICON-DREAM-EU_201001_T_2M_hourly.grb"
    write_month(path, "2010-01", levels=(1, 2), hours=3)
    month = month_of(src, "T_2M", "2010-01")
    messages = idr.scan_file(month, LocalHttp())
    with pytest.raises(idr.LayoutError):
        idr.layout(messages[:-1], month)
    with pytest.raises(idr.LayoutError):
        idr.layout([*messages, messages[0]], month)
    path.write_bytes(path.read_bytes()[:-5])
    with pytest.raises(idr.LayoutError):
        idr.scan_file(month_of(src, "T_2M", "2010-01"), LocalHttp())


def test_listing_reports_unexpected_names_and_missing_months(archive):
    """A foreign name and a gap between months are problems; files outside the range are not."""
    src, _ = archive
    for ym in ("2010-01", "2010-03", "2010-04"):
        write_month(src / "T_2M" / f"ICON-DREAM-EU_{ym.replace('-', '')}_T_2M_hourly.grb", ym)
    (src / "T_2M" / "README.txt").write_text("x")
    problems: list[str] = []
    months = idr.list_months(
        "T_2M", pd.Timestamp("2010-01-01"), pd.Timestamp("2010-03-01"), LocalHttp(), problems
    )
    assert [f"{m.month:%Y-%m}" for m in months] == ["2010-01", "2010-03"]
    assert any("unexpected name README.txt" in p for p in problems)
    assert any("missing months ['2010-02']" in p for p in problems)
    assert idr.list_variables(LocalHttp()) == ["T_2M"]


def test_store_roundtrip_codec_coordinates_late_and_readback(archive, local_config, monkeypatch):
    """2-D and 3-D variables are written as references, read through the codec and read back."""
    src, config = archive
    for ym in ("2010-01", "2010-02", "2010-03"):
        write_month(src / "T_2M" / f"ICON-DREAM-EU_{ym.replace('-', '')}_T_2M_hourly.grb", ym)
        write_month(
            src / "T" / f"ICON-DREAM-EU_{ym.replace('-', '')}_T_hourly.grb",
            ym,
            levels=(65, 66, 67),
            hours=3,
            seed=1,
        )
    write_month(
        src / "TOT_PREC" / "ICON-DREAM-EU_201001_TOT_PREC_hourly.grb",
        "2010-01",
        seed=2,
        accumulated=True,
    )
    repo = open_repo(local_config, config, src)
    http = LocalHttp()
    files = {
        "T_2M": [month_of(src, "T_2M", ym) for ym in ("2010-02", "2010-03")],
        "T": [month_of(src, "T", ym) for ym in ("2010-01", "2010-02", "2010-03")],
        "TOT_PREC": [month_of(src, "TOT_PREC", "2010-01")],
    }
    total = idr.run(repo, files, http, grid(), opener, batch=1, workers=1)
    assert total["appended"] == 10 + 9 + 5 and total["late"] == 0 and total["skipped"] == []
    assert total["checked"] == 2 + 3 + 1

    # an older month goes to the late group, the main group stays monotonic
    older = month_of(src, "T_2M", "2010-01")
    got = idr.run(repo, {"T_2M": [older, *files["T_2M"]]}, http, grid(), opener)
    assert got["late"] == 5 and got["appended"] == 0

    t2m = idr.open_variable("T_2M", repo=repo)
    assert t2m["T_2M"].dims == ("time", "cell") and t2m.sizes["time"] == 10
    assert t2m.indexes["time"].is_monotonic_increasing and t2m.indexes["time"].is_unique
    assert t2m["T_2M"].dtype == np.float32
    np.testing.assert_array_equal(t2m["clat"].values, grid().clat)
    np.testing.assert_array_equal(t2m["clon"].values, grid().clon)
    assert idr.open_variable("T_2M", late=True, repo=repo).sizes["time"] == 5
    want = opener(files["T_2M"][1])[(datetime(2010, 3, 1, 4), 0)]
    np.testing.assert_array_equal(t2m["T_2M"].sel(time=np.datetime64("2010-03-01T04")).values, want)

    t3 = idr.open_variable("T", repo=repo)
    assert t3["T"].dims == ("time", "level", "cell") and t3["level"].values.tolist() == [65, 66, 67]
    want = opener(files["T"][2])[(datetime(2010, 3, 1, 2), 66)]
    np.testing.assert_array_equal(
        t3["T"].sel(time=np.datetime64("2010-03-01T02"), level=66).values, want
    )

    # accumulations: time is the end of the hour, so the first stored time is 01:00
    tp = idr.open_variable("TOT_PREC", repo=repo)
    assert str(tp.time.values[0])[:13] == "2010-01-01T01"

    for text in (t2m.attrs["license"], t2m.attrs["attribution"]):
        assert "BY 4.0" in text or "Deutscher Wetterdienst" in text
    assert "eccodes_grib" in t2m.attrs["codec_required"] and "uuidOfHGrid" in t2m.attrs["grid"]
    assert "no data copied" in t2m.attrs["virtual_source"]
    import zarr

    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert "AEC" in root.attrs["codec_required"] and root.attrs["writer"] == ""
    assert idr.GRID_UUID in root.attrs["grid"]


def test_readback_detects_a_wrong_value(archive, local_config):
    """A comparison that differs from what the references read fails the run."""
    src, config = archive
    write_month(src / "T_2M" / "ICON-DREAM-EU_201001_T_2M_hourly.grb", "2010-01")
    repo = open_repo(local_config, config, src)
    files = {"T_2M": [month_of(src, "T_2M", "2010-01")]}
    idr.run(repo, files, LocalHttp(), grid(), opener)

    class Tampered:
        def __init__(self, month):
            """Wrap the true file; every value read is shifted by one."""
            self.inner = opener(month)

        def keys(self):
            """The messages of the file."""
            return self.inner.keys()

        def __getitem__(self, key):
            """The shifted values."""
            return self.inner[key] + 1

    tampered = Tampered

    with pytest.raises(AssertionError):
        idr.readback(repo, files, tampered)


def test_odd_files_are_skipped_and_reported_and_an_unreadable_one_stops_the_batch(
    archive, local_config, monkeypatch
):
    """A layout problem skips the file; a read failure raises with nothing newer written."""
    src, config = archive
    write_month(src / "T_2M" / "ICON-DREAM-EU_201001_T_2M_hourly.grb", "2010-01")
    write_month(src / "T_2M" / "ICON-DREAM-EU_201002_T_2M_hourly.grb", "2010-02", levels=(1, 2))
    write_month(src / "T_2M" / "ICON-DREAM-EU_201003_T_2M_hourly.grb", "2010-03")
    repo = open_repo(local_config, config, src)
    months = [month_of(src, "T_2M", ym) for ym in ("2010-01", "2010-02", "2010-03")]
    got = idr.run(repo, {"T_2M": months}, LocalHttp(), grid(), opener, batch=3)
    assert got["appended"] == 10 and len(got["skipped"]) == 1
    assert "layers" in got["skipped"][0][1]

    class Down(LocalHttp):
        def open(self, url, start=0):
            if "201004" in url:
                raise OSError("down")
            return super().open(url, start)

    write_month(src / "T_2M" / "ICON-DREAM-EU_201004_T_2M_hourly.grb", "2010-04")
    write_month(src / "T_2M" / "ICON-DREAM-EU_201005_T_2M_hourly.grb", "2010-05")
    four, five = (month_of(src, "T_2M", ym) for ym in ("2010-04", "2010-05"))
    with pytest.raises(OSError):
        idr._append(repo, [four, five], Down(), grid(), 1)
    stored = idr.stored_group(repo.readonly_session("main"), "T_2M")
    assert stored.sizes["time"] == 10


def test_second_writer_is_refused(archive, local_config):
    """A store claimed by another writer refuses the run."""
    from planetary_datasets.providers.odim.pvol import WriterError, claim_writer

    src, config = archive
    write_month(src / "T_2M" / "ICON-DREAM-EU_201001_T_2M_hourly.grb", "2010-01")
    repo = open_repo(local_config, config, src)
    claim_writer(repo, "other@host:1:x")
    with pytest.raises(WriterError):
        idr.run(repo, {"T_2M": [month_of(src, "T_2M", "2010-01")]}, LocalHttp(), grid(), opener)


def test_main_exits_one_on_listing_problems(archive, local_config, monkeypatch):
    """A foreign file name makes the command exit 1 after the good files are written."""
    src, config = archive
    write_month(src / "T_2M" / "ICON-DREAM-EU_201001_T_2M_hourly.grb", "2010-01")
    (src / "T_2M" / "other.grb").write_text("x")
    repo = open_repo(local_config, config, src)
    import planetary_datasets.providers.virtualized.virtual_repo as vr

    monkeypatch.setattr(vr, "open_virtual_repo", lambda *a, **k: repo)
    monkeypatch.setattr(idr, "HttpClient", lambda **k: LocalHttp())
    monkeypatch.setattr(idr, "load_grid", lambda source: grid())
    args = ["--variables", "T_2M", "--start", "2010-01", "--end", "2010-01"]
    assert idr.main(args) == 1


@pytest.mark.skipif(
    not os.environ.get("ICON_DREAM_SAMPLE"),
    reason="set ICON_DREAM_SAMPLE to a downloaded monthly DWD .grb to test the real packing",
)
def test_real_sample_is_ccsds_on_the_icon_grid_and_decodes():
    """A real message: template 5.42, grid 3.101, 659 156 cells; the codec equals ecCodes."""
    sample = Path(os.environ["ICON_DREAM_SAMPLE"])
    with open(sample, "rb") as fh:
        head = fh.read(4_000_000)
    h = eccodes.codes_new_from_message(head)
    assert eccodes.codes_get(h, "packingType") == "grid_ccsds"
    assert eccodes.codes_get(h, "gridDefinitionTemplateNumber") == 101
    assert eccodes.codes_get(h, "numberOfGridUsed") == idr.GRID_NUMBER
    assert eccodes.codes_get(h, "uuidOfHGrid") == idr.GRID_UUID.replace("-", "")
    message = head[: eccodes.codes_get(h, "totalLength")]
    parsed = idr.parse_header(message[: idr.HEADER_BYTES])
    assert parsed.points == 659156 and parsed.length == len(message)
    np.testing.assert_array_equal(
        codec.decode_message(message, (1, 659156))[0], eccodes.codes_get_values(h)
    )


PARAM_IDS = {"HHL": 500008, "lsm": 172, "HSURF": 500007}


def write_constants(path: Path, levels: int = 4) -> Path:
    """A constant-fields file like DWD's: HHL on ``levels`` interfaces, then lsm and HSURF."""
    rng = np.random.default_rng(7)
    path.parent.mkdir(parents=True, exist_ok=True)

    def message(short, level_type, level, values):
        h = eccodes.codes_grib_new_from_samples("GRIB2")
        eccodes.codes_set(h, "gridDefinitionTemplateNumber", 101)
        eccodes.codes_set(h, "numberOfGridUsed", idr.GRID_NUMBER)
        eccodes.codes_set(h, "numberOfDataPoints", NCELL)
        eccodes.codes_set(h, "uuidOfHGrid", idr.GRID_UUID.replace("-", ""))
        eccodes.codes_set(h, "centre", 78)
        eccodes.codes_set(h, "paramId", PARAM_IDS[short])
        eccodes.codes_set(h, "typeOfLevel", level_type)
        eccodes.codes_set(h, "level", level)
        eccodes.codes_set(h, "packingType", "grid_simple")
        eccodes.codes_set(h, "bitsPerValue", 16)
        eccodes.codes_set_values(h, np.asarray(values, dtype="f8"))
        out = eccodes.codes_get_message(h)
        eccodes.codes_release(h)
        return out

    with open(path, "wb") as fh:
        for k in range(1, levels + 1):
            # the top interfaces of the real file are one constant value (a 193-byte message)
            values = np.full(NCELL, 22000.0) if k == 1 else (levels - k) * 100.0 + rng.random(NCELL)
            fh.write(message("HHL", "generalVertical", k, values))
        fh.write(message("lsm", "surface", 0, rng.integers(0, 2, NCELL)))
        fh.write(message("HSURF", "surface", 0, rng.random(NCELL) * 500))
    return path


def constants_month(path: Path) -> idr.Month:
    """The constant-fields file as a :class:`Month`."""
    return idr.Month("constant_fields", pd.Timestamp(0), f"file://{path}", path.stat().st_size)


def test_invariant_group_roundtrip_attach_and_never_rewritten(archive, local_config, tmp_path):
    """The constants are references read through the codec; written once; hourly appends go on."""
    src, config = archive
    const = write_constants(src.parent / "invariant" / "ICON-DREAM-EU_constant_fields.grb")
    config.set_virtual_chunk_container(
        icechunk.VirtualChunkContainer(
            f"file://{const.parent}/", icechunk.local_filesystem_store(str(const.parent))
        )
    )
    repo = icechunk.Repository.open_or_create(
        local_config.icechunk_storage("test/icon_dream_inv.icechunk"),
        config,
        authorize_virtual_chunk_access=icechunk.containers_credentials(
            {
                f"file://{src}/": icechunk.credentials.LocalFileSystemAccess,
                f"file://{const.parent}/": icechunk.credentials.LocalFileSystemAccess,
            }
        ),
    )
    grid_ = idr.Grid(grid().clat, grid().clon, area=np.linspace(1e7, 2e7, NCELL))
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    http = LocalHttp()
    month = constants_month(const)
    got = idr.run(repo, {}, http, grid_, opener, invariant=(month, scratch))
    assert got["invariant"] == "written" and got["invariant_checked"] == 3 + 2
    assert not list(scratch.iterdir())

    inv = idr.open_invariant(repo=repo)
    assert inv["HHL"].dims == ("half_level", "cell") and inv["HHL"].shape == (4, NCELL)
    assert inv["lsm"].dims == ("cell",) and inv["half_level"].values.tolist() == [1, 2, 3, 4]
    np.testing.assert_array_equal(inv["cell_area"].values, grid_.area)
    np.testing.assert_array_equal(inv["HHL"].isel(half_level=0).values, 22000.0)
    assert "BY 4.0" in inv.attrs["license"] and "interfaces" in inv.attrs["vertical"]

    # the hourly append still works afterwards, and the invariant group is not rewritten
    write_month(src / "T_2M" / "ICON-DREAM-EU_201001_T_2M_hourly.grb", "2010-01")
    files = {"T_2M": [month_of(src, "T_2M", "2010-01")]}
    again = idr.run(repo, files, http, grid_, opener, invariant=(month, scratch))
    assert again["invariant"] == "present" and again["appended"] == 5
    assert "invariant_checked" not in again and not list(scratch.iterdir())

    ds = idr.open_variable("T_2M", repo=repo)
    assert {*inv.data_vars, "cell_area", "clat", "clon"} <= set(ds.coords)
    assert {"lsm", "HHL"} <= set(ds.coords)
    np.testing.assert_array_equal(ds["lsm"].values, inv["lsm"].values)
    assert idr.open_variable("T_2M", repo=repo, invariant=False).coords.keys() >= {"clat"}
    assert "lsm" not in idr.open_variable("T_2M", repo=repo, invariant=False).coords


def test_invariant_readback_detects_a_wrong_value_and_open_without_group(
    archive, local_config, tmp_path
):
    """A changed source file fails the readback; a store without the group still opens."""
    src, config = archive
    const = write_constants(src.parent / "invariant" / "c.grb")
    write_month(src / "T_2M" / "ICON-DREAM-EU_201001_T_2M_hourly.grb", "2010-01")
    repo = open_repo(local_config, config, src, "test/icon_dream_noinv.icechunk")
    idr.run(repo, {"T_2M": [month_of(src, "T_2M", "2010-01")]}, LocalHttp(), grid(), opener)
    assert idr.open_invariant(repo=repo) is None
    assert "lsm" not in idr.open_variable("T_2M", repo=repo).coords
    with pytest.raises(AssertionError, match="invariant: group not stored"):
        idr.readback_invariant(repo, const, grid())


def test_scan_constants_refuses_repeats_truncation_and_other_grids(tmp_path, monkeypatch):
    """Layout problems of the constant-fields file are LayoutErrors."""
    monkeypatch.setattr(idr, "NCELL", NCELL)
    const = write_constants(tmp_path / "c.grb")
    assert [(c.name, c.level) for c in idr.scan_constants(const)][:5] == [
        ("HHL", 1),
        ("HHL", 2),
        ("HHL", 3),
        ("HHL", 4),
        ("lsm", 0),
    ]
    monkeypatch.setattr(idr, "NCELL", NCELL + 1)
    with pytest.raises(idr.LayoutError, match="points"):
        idr.scan_constants(const)
    monkeypatch.setattr(idr, "NCELL", NCELL)
    data = const.read_bytes()
    cut = tmp_path / "cut.grb"
    cut.write_bytes(data[:-5])
    with pytest.raises(idr.LayoutError):
        idr.scan_constants(cut)
    twice = tmp_path / "twice.grb"
    twice.write_bytes(data + data)
    with pytest.raises(idr.LayoutError, match="repeats"):
        idr.scan_constants(twice)


def test_accumulation_files_ending_next_month_are_not_skipped(archive, local_config):
    """A file whose last time is the next month's 00:00 does not hide that next month."""
    src, config = archive
    jan = src / "TOT_PREC" / "ICON-DREAM-EU_201001_TOT_PREC_hourly.grb"
    feb = src / "TOT_PREC" / "ICON-DREAM-EU_201002_TOT_PREC_hourly.grb"
    write_month(jan, "2010-01", hours=744, accumulated=True)
    write_month(feb, "2010-02", hours=3, accumulated=True, seed=3)
    repo = open_repo(local_config, config, src)
    jan_month = month_of(src, "TOT_PREC", "2010-01")
    feb_month = month_of(src, "TOT_PREC", "2010-02")
    first = idr.run(repo, {"TOT_PREC": [jan_month]}, LocalHttp(), grid(), opener)
    assert first["appended"] == 744
    ds = idr.open_variable("TOT_PREC", repo=repo)
    assert str(ds.time.values[-1])[:13] == "2010-02-01T00"
    assert ds.attrs["source_months"] == ["2010-01"]
    second = idr.run(repo, {"TOT_PREC": [jan_month, feb_month]}, LocalHttp(), grid(), opener)
    assert second["appended"] == 3 and second["late"] == 0 and second["skipped"] == []
    ds = idr.open_variable("TOT_PREC", repo=repo)
    assert ds.attrs["source_months"] == ["2010-01", "2010-02"]
    assert ds.indexes["time"].is_monotonic_increasing and ds.indexes["time"].is_unique


def test_file_not_after_stored_times_is_refused_from_main(archive, local_config):
    """A new-looking month whose first time is not after the stored newest is reported."""
    src, config = archive
    write_month(src / "T_2M" / "ICON-DREAM-EU_201001_T_2M_hourly.grb", "2010-01", hours=5)
    path = src / "T_2M" / "ICON-DREAM-EU_201002_T_2M_hourly.grb"
    write_month(path, "2010-01", hours=3)  # February's file holding January's hours
    repo = open_repo(local_config, config, src)
    got = idr.run(
        repo,
        {"T_2M": [month_of(src, "T_2M", "2010-01"), month_of(src, "T_2M", "2010-02")]},
        LocalHttp(),
        grid(),
        opener,
        batch=1,
    )
    assert got["appended"] == 5 and len(got["skipped"]) == 1
    assert "not after" in got["skipped"][0][1]


def test_retry_after_forms():
    """Retry-After is read in seconds and in HTTP-date form."""
    assert idr.HttpClient._retry_after("7", 1.0) == 7.0
    assert idr.HttpClient._retry_after(None, 3.0) == 3.0
    assert idr.HttpClient._retry_after("garbage", 3.0) == 3.0
    assert idr.HttpClient._retry_after("Wed, 21 Oct 2015 07:28:00 GMT", 3.0) == 0.0
