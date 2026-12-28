from __future__ import annotations

import netCDF4
import numpy as np
import pandas as pd
import pytest
from helpers import read_store

from planetary_datasets.providers.observations import gnss_ro as mod
from planetary_datasets.providers.observations.gnss_ro import GnssRoProvider


def _profile(path, hour, minute, centre="ucar", mission="cosmic2", levels=40, day=29, month=7):
    altitude = np.linspace(1000.0, 41000.0, levels)
    with netCDF4.Dataset(path, "w") as nc:
        nc.institution = centre
        nc.mission = mission
        nc.receiver = f"{mission}e1"
        nc.transmitter = "G02"
        for key, value in (
            ("year", 2025),
            ("month", month),
            ("day", day),
            ("hour", hour),
            ("minute", minute),
        ):
            nc.setncattr(key, np.int32(value))
        nc.second = 1.5
        for name, value in (("time", 1.0), ("reference_latitude", 10.0)):
            nc.createVariable(name, "f8")[:] = value
        nc.createVariable("reference_longitude", "f4")[:] = 20.0
        nc.createVariable("setting", "i1")[:] = 1
        pre = nc.createGroup("pre_Abel")
        pre.createDimension("impact_parameter", levels)
        pre.createVariable("radius_of_curvature", "f8")[:] = 6371000.0
        pre.createVariable("geoid_undulation", "f8")[:] = -20.0
        for name in mod.PRE_ABEL:
            pre.createVariable(name, "f8", ("impact_parameter",))[:] = np.linspace(1, 2, levels)
        post = nc.createGroup("post_Abel")
        post.createDimension("altitude", levels)
        for name in mod.POST_ABEL:
            var = post.createVariable(name, "f4", ("altitude",))
            var[:] = altitude if name == "altitude" else np.linspace(1, 2, levels)


class FakeArchive:
    """A directory of profile files addressed like the bucket, with scripted failures."""

    def __init__(self, root):
        self.root = root
        self.listings: dict[str, list[str]] = {}
        self.gone: set[str] = set()
        self.broken: set[str] = set()
        self.denied: set[str] = set()
        self.denied_dirs: set[str] = set()
        self.list_failures = 0

    def add(self, prefix, name, **kwargs):
        path = self.root / name
        _profile(str(path), **kwargs)
        self.listings.setdefault(prefix, []).append(f"{prefix}{name}")

    def install(self, monkeypatch, provider):
        archive = self

        class Fs:
            def ls(self, prefix, detail=False):
                if archive.list_failures:
                    archive.list_failures -= 1
                    raise TimeoutError("transient")
                if prefix in archive.denied_dirs:
                    raise PermissionError(prefix)
                if prefix not in archive.listings:
                    raise FileNotFoundError(prefix)
                return list(archive.listings[prefix])

            def cat_file(self, key):
                name = key.rsplit("/", 1)[1]
                if name in archive.gone:
                    raise FileNotFoundError(key)
                if name in archive.denied:
                    raise PermissionError(key)
                if name in archive.broken:
                    return b"not a netcdf file"
                return (archive.root / name).read_bytes()

        monkeypatch.setattr(provider, "_fs", lambda: Fs())
        monkeypatch.setattr(mod._with_retries.__globals__["time"], "sleep", lambda s: None)


def _extend_end(monkeypatch):
    monkeypatch.setattr(mod, "END", pd.Timestamp("2026-01-01"))
    monkeypatch.setitem(mod.PRODUCT_END, "cosmic2_ucar", pd.Timestamp("2026-01-01"))


def _prefix(product, day):
    return f"{mod.ROOT}/gnssro_{product}_l2a/{pd.Timestamp(day):%Y/%m/%d}/"


def _name(stamp, product="cosmic2_ucar", tag="x"):
    return f"gnssro_{product}_l2a_0001.0001_{tag}-{stamp}.nc4"


def test_thin_levels_keeps_first_per_bin():
    altitude = np.array([10.0, 60.0, 130.0, 240.0, 260.0, 600.0])
    assert mod.thin_levels(altitude, 250.0).tolist() == [0, 4, 5]
    assert mod.thin_levels(altitude, 0).tolist() == list(range(6))


def test_read_profile_thins_and_labels(tmp_path):
    path = str(tmp_path / "p.nc4")
    _profile(path, 3, 7)
    out = mod.read_profile(path, 1000.0, "pid")
    assert out["time"] == pd.Timestamp("2025-07-29 03:07:01.5")
    assert out["columns"]["altitude"].size == 40
    assert out["meta"]["processing_center"] == "ucar"
    assert out["meta"]["profile_id"] == "pid"


def test_metop_romsaf_branch_carries_its_licence(tmp_path):
    path = str(tmp_path / "m.nc4")
    _profile(path, 3, 7, centre="romsaf", mission="metop")
    out = mod.read_profile(path, 250.0, "m")
    assert out["meta"]["processing_center"] == "romsaf"
    assert "EUMETSAT" in out["meta"]["data_use_license"]
    ds = mod.profiles_to_dataset([out])
    assert "EUMETSAT" in ds.attrs["data_use_license"] and "UCAR" not in ds.attrs["data_use_license"]
    assert set(ds.mission.values) == {"metop"}


def test_profiles_to_dataset_is_sorted_ragged_table(tmp_path):
    for i, (hour, centre) in enumerate([(5, "romsaf"), (1, "ucar")]):
        _profile(str(tmp_path / f"{i}.nc4"), hour, 0, centre=centre, levels=20 + 10 * i)
    profiles = [mod.read_profile(str(tmp_path / f"{i}.nc4"), 0, f"p{i}") for i in range(2)]
    ds = mod.profiles_to_dataset(profiles)
    assert ds.sizes["time"] == 50
    assert (np.diff(ds.time.values.astype("int64")) >= 0).all()
    assert ds.profile_id.values[0] == "p1" and ds.profile_id.values[-1] == "p0"
    assert ds.level_index.values[:3].tolist() == [0, 1, 2]
    assert "CC BY 4.0" in ds.attrs["data_use_license"]
    assert ds.altitude.attrs["units"] == "m"
    with pytest.raises(ValueError):
        mod.profiles_to_dataset([])


def test_run_partition_roundtrip_and_end_guard(local_config, tmp_path, monkeypatch):
    archive = FakeArchive(tmp_path)
    provider = GnssRoProvider()
    for i in range(3):
        archive.add(
            _prefix("cosmic2_ucar", "2025-07-29"), _name(f"2025072900{i}0", tag=i), hour=i, minute=0
        )
    archive.install(monkeypatch, provider)
    day = pd.Timestamp("2025-07-29")
    assert provider.run_partition(day)
    assert not provider.run_partition(day)
    ds = read_store(provider)
    assert len(np.unique(ds.profile_id.values)) == 3
    assert provider.fetch(pd.Timestamp("2019-01-01")) == []
    assert provider.fetch(mod.END + pd.Timedelta(days=1)) == []


def test_edge_files_are_routed_to_the_day_of_their_time(local_config, tmp_path, monkeypatch):
    _extend_end(monkeypatch)
    archive = FakeArchive(tmp_path)
    provider = GnssRoProvider()
    d29, d30 = _prefix("cosmic2_ucar", "2025-07-29"), _prefix("cosmic2_ucar", "2025-07-30")
    archive.add(d29, _name("202507291200", tag="mid29"), hour=12, minute=0, day=29)
    archive.add(d29, _name("202507292359", tag="late29"), hour=0, minute=1, day=30)
    archive.add(d30, _name("202507300001", tag="early30"), hour=23, minute=58, day=29)
    archive.add(d30, _name("202507301200", tag="mid30"), hour=12, minute=0, day=30)
    archive.install(monkeypatch, provider)
    for day in ("2025-07-29", "2025-07-30"):
        assert provider.run_partition(pd.Timestamp(day))
    ds = read_store(provider)
    stamps = pd.DatetimeIndex(ds.time.values)
    ids = ds.profile_id.values
    assert sorted(set(ids[stamps.day == 29])) == sorted(
        {_name("202507291200", tag="mid29")[:-4], _name("202507300001", tag="early30")[:-4]}
    )
    assert len(set(ids)) == 4


def test_a_file_that_is_gone_is_skipped_but_an_unreadable_one_fails_the_day(
    local_config, tmp_path, monkeypatch
):
    archive = FakeArchive(tmp_path)
    provider = GnssRoProvider()
    prefix = _prefix("cosmic2_ucar", "2025-07-29")
    for i in range(3):
        archive.add(prefix, _name(f"2025072900{i}0", tag=i), hour=i, minute=0)
    archive.install(monkeypatch, provider)
    archive.gone.add(_name("202507290000", tag=0))
    assert provider.run_partition(pd.Timestamp("2025-07-29"))
    assert len(np.unique(read_store(provider).profile_id.values)) == 2


def test_an_undecodable_file_fails_the_day(local_config, tmp_path, monkeypatch):
    archive = FakeArchive(tmp_path)
    provider = GnssRoProvider()
    prefix = _prefix("cosmic2_ucar", "2025-07-29")
    for i in range(2):
        archive.add(prefix, _name(f"2025072900{i}0", tag=i), hour=i, minute=0)
    archive.install(monkeypatch, provider)
    archive.broken.add(_name("202507290000", tag=0))
    with pytest.raises(RuntimeError, match="cannot decode"):
        provider.run_partition(pd.Timestamp("2025-07-29"))
    assert provider.missing_timesteps([pd.Timestamp("2025-07-29")]) == [pd.Timestamp("2025-07-29")]


def test_listing_is_retried_and_an_empty_day_fails(local_config, tmp_path, monkeypatch):
    archive = FakeArchive(tmp_path)
    provider = GnssRoProvider()
    archive.add(_prefix("cosmic2_ucar", "2025-07-29"), _name("202507291200"), hour=12, minute=0)
    archive.install(monkeypatch, provider)
    archive.list_failures = 2
    assert len(provider.fetch(pd.Timestamp("2025-07-29"))) == 1
    archive.list_failures = 10
    with pytest.raises(TimeoutError):
        provider.fetch(pd.Timestamp("2025-07-29"))
    archive.list_failures = 0
    empty = FakeArchive(tmp_path)
    empty.listings[_prefix("cosmic2_ucar", "2025-07-28")] = []
    empty.install(monkeypatch, provider)
    assert provider.fetch(pd.Timestamp("2025-07-28")) == []
    with pytest.raises(ValueError, match="no radio-occultation profiles"):
        provider.process([], pd.Timestamp("2025-07-28"))


def test_appending_days_of_different_sizes(local_config, tmp_path, monkeypatch):
    _extend_end(monkeypatch)
    archive = FakeArchive(tmp_path)
    provider = GnssRoProvider()
    for day, count in ((29, 2), (30, 5), (31, 3)):
        for i in range(count):
            archive.add(
                _prefix("cosmic2_ucar", f"2025-07-{day}"),
                _name(f"202507{day}{i:02d}00", tag=f"{day}_{i}"),
                hour=i,
                minute=0,
                day=day,
                levels=30 + 7 * i,
            )
    archive.install(monkeypatch, provider)
    for day in (29, 30, 31):
        assert provider.run_partition(pd.Timestamp(f"2025-07-{day}"))
    ds = read_store(provider)
    assert pd.DatetimeIndex(ds.time.values).normalize().nunique() == 3
    assert (np.diff(ds.time.values.astype("int64")) >= 0).all()


def test_a_denied_file_or_listing_fails_the_day_while_a_404_is_skipped(
    local_config, tmp_path, monkeypatch
):
    archive = FakeArchive(tmp_path)
    provider = GnssRoProvider()
    prefix = _prefix("cosmic2_ucar", "2025-07-29")
    for i in range(3):
        archive.add(prefix, _name(f"2025072900{i}0", tag=i), hour=i, minute=0)
    archive.install(monkeypatch, provider)
    day = pd.Timestamp("2025-07-29")
    archive.denied.add(_name("202507290000", tag=0))
    with pytest.raises(PermissionError):
        provider.run_partition(day)
    assert provider.missing_timesteps([day]) == [day]
    archive.denied.clear()
    archive.gone.add(_name("202507290000", tag=0))
    assert provider.run_partition(day)
    assert len(np.unique(read_store(provider).profile_id.values)) == 2

    other = FakeArchive(tmp_path)
    other.add(_prefix("cosmic2_ucar", "2025-07-28"), _name("202507281200"), hour=12, minute=0)
    other.denied_dirs.add(_prefix("cosmic2_ucar", "2025-07-28"))
    other.install(monkeypatch, provider)
    with pytest.raises(PermissionError):
        provider.fetch(pd.Timestamp("2025-07-28"))


def test_last_day_picks_up_late_profiles_from_the_next_directory(
    local_config, tmp_path, monkeypatch
):
    """Without patching END: the archive's last day still gets the edge file stamped after it."""
    archive = FakeArchive(tmp_path)
    provider = GnssRoProvider()
    last, after = _prefix("cosmic2_ucar", "2025-07-29"), _prefix("cosmic2_ucar", "2025-07-30")
    archive.add(last, _name("202507291200", tag="mid"), hour=12, minute=0, day=29)
    archive.add(after, _name("202507300001", tag="late"), hour=23, minute=58, day=29)
    archive.add(after, _name("202507301200", tag="next"), hour=12, minute=0, day=30)
    archive.install(monkeypatch, provider)
    files = provider.fetch(pd.Timestamp("2025-07-29"))
    assert sorted(f.rsplit("/", 1)[1] for f in files) == sorted(
        [_name("202507291200", tag="mid"), _name("202507300001", tag="late")]
    )
    assert provider.run_partition(pd.Timestamp("2025-07-29"))
    assert len(set(read_store(provider).profile_id.values)) == 2
    assert provider.fetch(pd.Timestamp("2025-07-30")) == []
    assert provider.fetch(pd.Timestamp("2025-07-31")) == []


def _client_error(code, status):
    from botocore.exceptions import ClientError

    return ClientError(
        {"Error": {"Code": code, "Message": "x"}, "ResponseMetadata": {"HTTPStatusCode": status}},
        "GetObject",
    )


def _break_s3(monkeypatch, error):
    """Make every S3 call of s3fs fail with ``error`` after s3fs's own (two-try) retry loop."""
    import s3fs
    from s3fs.core import _error_wrapper

    calls = []

    async def call_s3(self, method, *args, **kwargs):
        async def fail():
            calls.append(method)
            raise error

        return await _error_wrapper(fail, retries=2)

    monkeypatch.setattr(s3fs.S3FileSystem, "_call_s3", call_s3)
    monkeypatch.setattr(mod._with_retries.__globals__["time"], "sleep", lambda s: None)
    return calls


KEY = "s3://gnss-ro-data/contributed/v2.0/gnssro_cosmic2_ucar_l2a/2025/07/29/x.nc4"


def test_s3_404_is_the_only_error_read_as_gone(monkeypatch):
    calls = _break_s3(monkeypatch, _client_error("NoSuchKey", 404))
    assert GnssRoProvider()._read_bytes(KEY) is None
    assert len(calls) == 1


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (_client_error("AccessDenied", 403), PermissionError),
        (_client_error("InternalError", 500), OSError),
        (_client_error("ServiceUnavailable", 503), OSError),
    ],
)
def test_s3_denials_and_server_errors_are_retried_then_raised(monkeypatch, error, expected):
    calls = _break_s3(monkeypatch, error)
    with pytest.raises(expected):
        GnssRoProvider()._read_bytes(KEY)
    assert len(calls) == mod.READ_ATTEMPTS


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (_client_error("AccessDenied", 403), PermissionError),
        (_client_error("InternalError", 500), OSError),
    ],
)
def test_s3_listing_errors_are_retried_then_raised(monkeypatch, error, expected):
    import s3fs
    from s3fs.errors import translate_boto_error

    calls = []

    async def lsdir(self, *args, **kwargs):
        calls.append(args)
        raise translate_boto_error(error)

    monkeypatch.setattr(s3fs.S3FileSystem, "_lsdir", lsdir)
    monkeypatch.setattr(mod._with_retries.__globals__["time"], "sleep", lambda s: None)
    provider = GnssRoProvider()
    with pytest.raises(expected):
        provider._list(provider._fs(), "cosmic2_ucar", pd.Timestamp("2025-07-29"))
    assert len(calls) == mod.LIST_ATTEMPTS


def test_s3_read_timeout_is_retried_then_raised(monkeypatch):
    from botocore.exceptions import ReadTimeoutError

    import s3fs

    monkeypatch.setattr(s3fs.core.asyncio, "sleep", _instant)
    calls = _break_s3(monkeypatch, ReadTimeoutError(endpoint_url="https://example"))
    with pytest.raises(ReadTimeoutError):
        GnssRoProvider()._read_bytes(KEY)
    assert len(calls) >= mod.READ_ATTEMPTS


async def _instant(seconds):
    return None
