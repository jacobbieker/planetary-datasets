"""Offline tests for the Argo GDAC stores: the index and profile files are synthetic."""

from __future__ import annotations

import gzip

import netCDF4
import numpy as np
import pandas as pd
import pytest

from planetary_datasets.common import multidim
from planetary_datasets.providers.observations import argo
from planetary_datasets.providers.observations.argo import (
    EMPTY_SOURCE,
    HTTPS_ROOT,
    ArgoBGCProvider,
    ArgoCoreProvider,
    ArgoCoreUpdatesProvider,
    ArgoIndex,
    file_key,
    file_uri,
    juld_to_time,
    open_argo,
    parse_index,
    qc_codes,
    read_profile_file,
    settled,
)

CORE_HEADER = "file,date,latitude,longitude,ocean,profiler_type,institution,date_update"
BGC_HEADER = (
    "file,date,latitude,longitude,ocean,profiler_type,institution,parameters,"
    "parameter_data_mode,date_update"
)
NOW = pd.Timestamp("2024-02-01")


def index_text(rows, header=CORE_HEADER, snapshot="20240201000000") -> bytes:
    lines = [
        "# Title : Profile directory file of the Argo Global Data Assembly Center",
        f"# Date of update : {snapshot}",
        header,
    ]
    middle = ",PRES TEMP DOXY,RDA" if header == BGC_HEADER else ""
    for path, date, update in rows:
        lines.append(f"{path},{date},10.000,-30.000,A,846,AO{middle},{update}")
    return gzip.compress(("\n".join(lines) + "\n").encode())


def _chars(nc, name, dims, values, width):
    var = nc.createVariable(name, "S1", dims)
    var[:] = netCDF4.stringtochar(np.array([v.ljust(width) for v in values], dtype=f"S{width}"))


def profile_file(
    tmp_path,
    name,
    platform="1901234",
    cycle=1,
    mode="R",
    juld=(27000.5,),
    pres=((5.0, 10.0, 20.0),),
    temp=((20.1, 19.5, 18.0),),
    n_levels=5,
    extra=None,
    synthetic=False,
):
    """A NetCDF-4 Argo profile file; trailing levels past each profile's data are fill."""
    path = tmp_path / name
    n_prof = len(juld)
    with netCDF4.Dataset(path, "w") as nc:
        for dim, size in [("N_PROF", n_prof), ("N_LEVELS", n_levels), ("STRING8", 8),
                          ("STRING16", 16), ("STRING256", 256), ("DATE_TIME", 14)]:  # fmt: skip
            nc.createDimension(dim, size)
        params = ["PRES", "TEMP"] + list(extra or {})
        nc.createDimension("N_PARAM", len(params))
        date = nc.createVariable("DATE_UPDATE", "S1", ("DATE_TIME",))
        date[:] = netCDF4.stringtochar(np.array(["20240110120000"], dtype="S14"))[0]
        _chars(nc, "PLATFORM_NUMBER", ("N_PROF", "STRING8"), [platform] * n_prof, 8)
        _chars(nc, "VERTICAL_SAMPLING_SCHEME", ("N_PROF", "STRING256"),
               [f"scheme {i}" for i in range(n_prof)], 256)  # fmt: skip
        station = nc.createVariable("STATION_PARAMETERS", "S1", ("N_PROF", "N_PARAM", "STRING16"))
        station[:] = np.stack(
            [netCDF4.stringtochar(np.array([p.ljust(16) for p in params], dtype="S16"))] * n_prof
        )
        if synthetic:
            pdm = nc.createVariable("PARAMETER_DATA_MODE", "S1", ("N_PROF", "N_PARAM"))
            pdm[:] = np.array([[b"R", b"D"] + [b"A"] * (len(params) - 2)] * n_prof)
        else:
            dm = nc.createVariable("DATA_MODE", "S1", ("N_PROF",))
            dm[:] = np.array([mode.encode()] * n_prof)
        cyc = nc.createVariable("CYCLE_NUMBER", "i4", ("N_PROF",), fill_value=99999)
        cyc[:] = cycle
        jv = nc.createVariable("JULD", "f8", ("N_PROF",), fill_value=999999.0)
        jv.units = "days since 1950-01-01 00:00:00 UTC"
        jv[:] = np.array(juld)
        for coord, value in [("LATITUDE", 10.0), ("LONGITUDE", -30.0)]:
            v = nc.createVariable(coord, "f8", ("N_PROF",), fill_value=99999.0)
            v[:] = value
        pqc = nc.createVariable("POSITION_QC", "S1", ("N_PROF",))
        pqc[:] = np.array([b"1"] * n_prof)
        columns = {"PRES": pres, "TEMP": temp, **(extra or {})}
        for param, rows in columns.items():
            v = nc.createVariable(param, "f4", ("N_PROF", "N_LEVELS"), fill_value=99999.0)
            v.units = "decibar" if param == "PRES" else "x"
            qc = nc.createVariable(f"{param}_QC", "S1", ("N_PROF", "N_LEVELS"))
            data = np.full((n_prof, n_levels), 99999.0, dtype="f4")
            flags = np.full((n_prof, n_levels), b" ", dtype="S1")
            for i, row in enumerate(rows):
                data[i, : len(row)] = row
                flags[i, : len(row)] = b"1"
            v[:] = data
            qc[:] = flags
    return path.read_bytes()


@pytest.fixture
def gdac(tmp_path, monkeypatch):
    """A fake GDAC: ``files[uri] = bytes``; ``set_index(rows)`` replaces the index."""
    files: dict[str, bytes] = {}
    state = {"index": b""}

    def fake_read_bytes(uri, **kwargs):
        if uri == argo.index_uri(HTTPS_ROOT, argo.CORE_INDEX):
            return state["index"]
        if uri == argo.index_uri(HTTPS_ROOT, argo.SYNTHETIC_INDEX):
            return state["index"]
        return files.get(uri)

    monkeypatch.setattr(argo, "read_bytes", fake_read_bytes)
    monkeypatch.setattr(argo, "settled", lambda day, days=3, now=None: settled(day, days, NOW))

    class GDAC:
        def __init__(self):
            self.files = files
            self.tmp = tmp_path

        def add(self, path, raw):
            files[file_uri(HTTPS_ROOT, path)] = raw

        def set_index(self, rows, header=CORE_HEADER):
            state["index"] = index_text(rows, header)

    return GDAC()


def core_provider(**kwargs):
    index = ArgoIndex(argo.index_uri(HTTPS_ROOT, argo.CORE_INDEX), ttl=0)
    return ArgoCoreProvider(index=index, **kwargs)


def updates_provider():
    index = ArgoIndex(argo.index_uri(HTTPS_ROOT, argo.CORE_INDEX), ttl=0)
    return ArgoCoreUpdatesProvider(index=index)


# Day 27000 since 1950 is 2023-12-04.
DAY = "2023-12-04"
P1 = "aoml/1901234/profiles/R1901234_001.nc"
P1D = "aoml/1901234/profiles/D1901234_001.nc"
P2 = "coriolis/6900001/profiles/R6900001_010D.nc"


def test_parse_index_reads_snapshot_and_blank_dates():
    raw = index_text([(P1, "20231204120000", "20231205000000"), (P2, "", "20231205000000")])
    snapshot, frame = parse_index(raw)
    assert snapshot == pd.Timestamp("2024-02-01")
    assert frame["file"].tolist() == [P1, P2]
    assert frame["date"].iloc[0] == pd.Timestamp("2023-12-04T12:00")
    assert pd.isna(frame["date"].iloc[1])


def test_file_key_drops_the_mode_prefix():
    assert file_key(P1) == file_key(P1D) == "aoml/1901234/profiles/1901234_001.nc"
    assert file_key("aoml/1/profiles/SD1_002.nc") == "aoml/1/profiles/1_002.nc"
    assert file_key(P2) == "coriolis/6900001/profiles/6900001_010D.nc"


def test_qc_codes_and_juld():
    assert qc_codes(np.array([b"1", b" ", b"9", b"A"])).tolist() == [1, -1, 9, 65]
    times = juld_to_time(np.array([27000.5 + 1e-9, np.nan]))
    assert times[0] == np.datetime64("2023-12-04T12:00:00")
    assert np.isnat(times[1])


def test_a_core_file_is_read_with_trailing_fill_trimmed(tmp_path):
    raw = profile_file(
        tmp_path,
        "a.nc",
        juld=(27000.5, 27000.51),
        pres=((5.0, 10.0, 20.0), (1.0,)),
        temp=((20.1, 19.5, 18.0), (21.0,)),
    )
    profiles, levels, counts = read_profile_file(raw)
    assert counts.tolist() == [3, 1]
    assert levels["pres"][0].tolist() == [5.0, 10.0, 20.0, 1.0]
    assert levels["temp_qc"][0].tolist() == [1, 1, 1, 1]
    assert levels["temp_qc"][1]["_FillValue"] == -1
    assert profiles["platform_number"][0].tolist() == ["1901234", "1901234"]
    assert profiles["data_mode"][0].tolist() == ["R", "R"]
    assert profiles["vertical_sampling_scheme"][0].tolist() == ["scheme 0", "scheme 1"]
    assert profiles["station_parameters"][0][0] == "PRES TEMP"
    assert profiles["cycle_number"][1]["_FillValue"] == 99999
    assert profiles["file_date_update"][0][0] == np.datetime64("2024-01-10T12:00")
    assert profiles["time"][0][0] == np.datetime64("2023-12-04T12:00")


def test_a_synthetic_file_keeps_each_parameters_data_mode(tmp_path):
    raw = profile_file(tmp_path, "s.nc", extra={"DOXY": ((200.0, 210.5, 190.25),)}, synthetic=True)
    profiles, levels, _ = read_profile_file(raw, synthetic=True)
    assert profiles["pres_data_mode"][0].tolist() == ["R"]
    assert profiles["temp_data_mode"][0].tolist() == ["D"]
    assert profiles["doxy_data_mode"][0].tolist() == ["A"]
    assert levels["doxy"][0].tolist() == [200.0, 210.5, 190.25]


def test_an_unsettled_day_is_not_fetched(gdac):
    gdac.set_index([(P1, "20240130120000", "20240130130000")])
    assert core_provider().fetch(pd.Timestamp("2024-01-30")) == []


def test_a_settled_day_without_files_is_empty(gdac):
    gdac.set_index([(P1, "20231204120000", "20231204130000")])
    assert core_provider().fetch(pd.Timestamp("2023-12-05")) == [EMPTY_SOURCE]


def write_two_days(gdac):
    gdac.add(P1, profile_file(gdac.tmp, "p1.nc", juld=(27000.5, 27000.51),
                              pres=((5.0, 10.0, 20.0), (1.0, 2.0)),
                              temp=((20.1, 19.5, 18.0), (21.0, 20.0))))  # fmt: skip
    gdac.add(P2, profile_file(gdac.tmp, "p2.nc", platform="6900001", cycle=10, juld=(27001.25,),
                              pres=((3.0, 6.0),), temp=((10.0, 9.0),),
                              extra={"CNDC": ((3.3, 3.4),)}))  # fmt: skip
    gdac.set_index(
        [(P1, "20231204120000", "20231204130000"), (P2, "20231205060000", "20231205070000")]
    )
    provider = core_provider()
    assert provider.run_partition(pd.Timestamp("2023-12-04"))
    assert provider.run_partition(pd.Timestamp("2023-12-05"))
    return provider


def test_days_are_written_once_and_read_back(local_config, gdac):
    provider = write_two_days(gdac)
    assert not provider.run_partition(pd.Timestamp("2023-12-04"))
    repo = provider.get_icechunk_repo()
    assert multidim.ledger(repo) == {"2023-12-04", "2023-12-05"}

    ds = open_argo("2023-12-04", "2023-12-06", repo=repo)
    assert ds.sizes == {"profile": 3, "level": 7}
    assert ds["platform_number"].values.tolist() == ["1901234", "1901234", "6900001"]
    assert ds["profile_level_count"].values.tolist() == [3, 2, 2]
    assert ds["profile_level_start"].values.tolist() == [0, 3, 5]
    assert ds["pres"].values.tolist() == [5.0, 10.0, 20.0, 1.0, 2.0, 3.0, 6.0]
    # CNDC is new on the second day: the first day's levels read as fill.
    assert np.isnan(ds["cndc"].values[:5]).all()
    assert ds["cndc"].values[5:].tolist() == pytest.approx([3.3, 3.4])
    assert ds["file"].values.tolist() == [P1, P1, P2]
    assert ds.attrs["license"].startswith("CC-BY 4.0")

    one = open_argo("2023-12-05", "2023-12-06", repo=repo)
    assert one["pres"].values.tolist() == [3.0, 6.0]
    boxed = open_argo("2023-12-04", "2023-12-06", bbox=(0, 0, 10, 10), repo=repo)
    assert boxed.sizes == {"profile": 0, "level": 0}


def test_an_empty_day_is_recorded_once_the_store_exists(local_config, gdac):
    provider = write_two_days(gdac)
    assert not provider.run_partition(pd.Timestamp("2023-12-06"))
    assert "2023-12-06" in multidim.ledger(provider.get_icechunk_repo())


def test_a_missing_file_is_skipped_but_a_failing_one_fails(local_config, gdac, monkeypatch):
    gdac.add(P1, profile_file(gdac.tmp, "p1.nc"))
    gdac.set_index(
        [(P1, "20231204120000", "20231204130000"), (P1D, "20231204120000", "20231204130000")]
    )
    provider = core_provider()
    assert provider.run_partition(pd.Timestamp("2023-12-04"))  # P1D 404s: skipped

    fake = argo.read_bytes

    def broken(uri, **kwargs):
        if uri.endswith(".nc"):
            raise TimeoutError("down")
        return fake(uri, **kwargs)

    monkeypatch.setattr(argo, "read_bytes", broken)
    gdac.add(P2, profile_file(gdac.tmp, "p2.nc"))
    gdac.set_index([(P2, "20231205060000", "20231205070000")])
    with pytest.raises(TimeoutError):
        core_provider().run_partition(pd.Timestamp("2023-12-05"))
    assert "2023-12-05" not in multidim.ledger(provider.get_icechunk_repo())


def test_a_delayed_mode_revision_is_appended_and_preferred(local_config, gdac):
    provider = write_two_days(gdac)
    repo = provider.get_icechunk_repo()
    # P1 is replaced by its delayed-mode file on 2024-01-20, with adjusted pressures; a late
    # file for an already written day also turns up.
    late = "aoml/1901234/profiles/R1901234_002.nc"
    gdac.add(P1D, profile_file(gdac.tmp, "p1d.nc", mode="D", juld=(27000.5, 27000.51),
                               pres=((5.5, 10.5, 20.5), (1.5, 2.5)),
                               temp=((20.1, 19.5, 18.0), (21.0, 20.0))))  # fmt: skip
    gdac.add(late, profile_file(gdac.tmp, "late.nc", cycle=2, juld=(27001.75,),
                                pres=((7.0,),), temp=((8.0,),)))  # fmt: skip
    gdac.set_index(
        [
            (P1D, "20231204120000", "20240120090000"),
            (P2, "20231205060000", "20231205070000"),
            (late, "20231205180000", "20240120100000"),
            ("aoml/1/profiles/R1_001.nc", "20240119000000", "20240120100000"),  # day not written
        ]
    )
    updates = updates_provider()
    assert updates.run_partition(pd.Timestamp("2024-01-20"))
    assert not updates.run_partition(pd.Timestamp("2024-01-20"))
    assert "updates/2024-01-20" in multidim.ledger(repo)
    # Nothing is new the next day: the stored versions are compared, not just dates.
    assert updates.fetch(pd.Timestamp("2024-01-21")) == [EMPTY_SOURCE]

    latest = open_argo("2023-12-04", "2023-12-06", repo=repo)
    assert latest["file"].values.tolist() == [P1D, P1D, P2, late]
    assert latest["data_mode"].values.tolist() == ["D", "D", "R", "R"]
    assert latest["pres"].values.tolist() == [5.5, 10.5, 20.5, 1.5, 2.5, 3.0, 6.0, 7.0]

    every = open_argo("2023-12-04", "2023-12-06", latest_only=False, repo=repo)
    assert every.sizes["profile"] == 6
    assert sorted(set(every["file"].values.tolist())) == sorted([P1, P1D, P2, late])


def test_bgc_days_go_to_their_own_store(local_config, gdac):
    path = "aoml/1902497/profiles/SD1902497_101.nc"
    gdac.add(path, profile_file(gdac.tmp, "s.nc", extra={"DOXY": ((200.0, 210.5, 190.25),)},
                                synthetic=True))  # fmt: skip
    gdac.set_index([(path, "20231204120000", "20231204130000")], header=BGC_HEADER)
    index = ArgoIndex(argo.index_uri(HTTPS_ROOT, argo.SYNTHETIC_INDEX), ttl=0)
    provider = ArgoBGCProvider(index=index)
    assert provider.store_prefix == "bkr/obs/argo_bgc.icechunk"
    assert provider.run_partition(pd.Timestamp("2023-12-04"))
    ds = open_argo("2023-12-04", "2023-12-05", bgc=True, repo=provider.get_icechunk_repo())
    assert ds["doxy"].values.tolist() == [200.0, 210.5, 190.25]
    assert ds["doxy_data_mode"].values.tolist() == ["A"]


def test_the_index_is_cached_on_disk(tmp_path, monkeypatch):
    calls = []

    def fake(uri, **kwargs):
        calls.append(uri)
        return index_text([(P1, "20231204120000", "20231204130000")])

    monkeypatch.setattr(argo, "read_bytes", fake)
    ArgoIndex("https://x/ar_index_global_prof.txt.gz", cache_dir=tmp_path).load()
    snapshot, frame = ArgoIndex("https://x/ar_index_global_prof.txt.gz", cache_dir=tmp_path).load()
    assert len(calls) == 1
    assert frame["file"].tolist() == [P1]
