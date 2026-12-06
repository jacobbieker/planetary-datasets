"""Offline tests for the SMHI radiation store: the open-data API is replaced by fakes."""

from __future__ import annotations

import gzip
import json
import pathlib

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.common import multidim
from planetary_datasets.providers.observations import smhi

PARAM_NAMES = {
    11: ("Global Irradians (svenska stationer)", "medelvärde 1 timma", "watt per kvadratmeter"),
    24: ("Långvågs-Irradians", "medelvärde 1 timma", "watt per kvadratmeter"),
    10: ("Solskenstid", "summa 1 timme, 1 gång/tim", "sekund"),
}


def archive_csv(parameter, station, name, positions, rows, end) -> str:
    """A corrected-archive CSV laid out like SMHI's, notes column included."""
    title, summary, unit = PARAM_NAMES[parameter]
    lines = [
        "﻿Stationsnamn;Stationsnummer;Stationsnät;Mäthöjd (meter över marken)",
        f"{name};{station};SMHIs stationsnät;2.0",
        "",
        "Parameternamn;Beskrivning;Enhet",
        f"{title};{summary};{unit}",
        "",
        "Tidsperiod (fr.o.m);Tidsperiod (t.o.m);Höjd (meter över havet);Latitud (decimalgrader);"
        "Longitud (decimalgrader)",
        *[f"{a} 00:00:00;{b} 00:00:00;{h};{lat};{lon}" for a, b, h, lat, lon in positions],
        "",
        f"Datum;Tid (UTC);{title};Kvalitet;;Tidsutsnitt:",
    ]
    notes = [
        "Kvalitetskontrollerade historiska data (utom de senaste 3 mån)",
        "Tidsperiod (fr.o.m.) = 1983-01-01 00:00:00 (UTC)",
        f"Tidsperiod (t.o.m.) = {end} (UTC)",
    ]
    for i, (stamp, value, quality) in enumerate(rows):
        line = f"{stamp:%Y-%m-%d};{stamp:%H:%M:%S};{value};{quality}"
        if i < len(notes):
            line += f";;{notes[i]}"
        lines.append(line)
    return "\n".join(lines) + "\n"


def test_parse_archive():
    """Positions, the archive end and the rows are read; a gzipped file is unzipped."""
    hours = pd.date_range("2016-01-31T22:00", periods=4, freq="h")
    text = archive_csv(
        11,
        71415,
        "Göteborg Sol",
        [
            ("1983-01-01", "2010-09-30", 1.0, 57.708, 11.99),
            ("2010-10-01", "2026-11-02", 84.824, 57.6879, 11.9796),
        ],
        [(h, f"{i * 10.25:.2f}", "G" if i else "Y") for i, h in enumerate(hours)],
        "2026-08-01 06:00:00",
    )
    archive = smhi.parse_archive(text, 11)
    assert archive.station_id == 71415
    assert archive.station_name == "Göteborg Sol"
    assert archive.end == pd.Timestamp("2026-08-01 06:00")
    assert archive.positions["latitude"].tolist() == [57.708, 57.6879]
    assert archive.rows["value"].tolist() == [0.0, 10.25, 20.5, 30.75]
    assert archive.rows["quality"].tolist() == ["Y", "G", "G", "G"]
    assert archive.rows["time"].iloc[0] == hours[0]
    with pytest.raises(ValueError):
        smhi.parse_archive("nothing here", 11)


def test_quality_codes():
    """Quality letters map to int8 codes and an unknown letter fails loudly."""
    codes = smhi.quality_codes(pd.Series(["G", "Y", "", None, "R"]))
    assert codes.tolist() == [0, 1, -1, -1, 2]
    assert codes.dtype == np.int8
    with pytest.raises(ValueError):
        smhi.quality_codes(pd.Series(["Q"]))


STATIONS = {
    # id: (name, positions, parameters)
    1: ("Norr Sol", [("1983-01-01", "2026-11-02", 10.0, 60.0, 15.0)], (11, 24, 10)),
    2: (
        "Söder Sol",
        [
            ("1983-01-01", "2016-01-15", 5.0, 56.0, 13.0),
            ("2016-01-15", "2026-11-02", 6.0, 56.1, 13.1),
        ],
        (11, 10),
    ),
    # Closed long ago: listed, but never active in the months tested.
    3: ("Gammal Sol", [("1983-01-01", "1986-08-31", 1.0, 64.0, 17.0)], (11,)),
}


@pytest.fixture
def api(monkeypatch):
    """A fake API: station lists and archives, served gzipped like SMHI's."""
    hours = pd.date_range("2015-12-01", "2016-02-29T23:00", freq="h")
    payloads = {}
    for parameter in (11, 24, 10):
        listed = []
        for station, (name, positions, params) in STATIONS.items():
            if parameter not in params:
                continue
            first, last = positions[0][0], positions[-1][1]
            listed.append(
                {
                    "id": station,
                    "name": name,
                    "from": int(pd.Timestamp(first).value // 10**6),
                    "to": int(pd.Timestamp(last).value // 10**6),
                }
            )
            if station == 3:
                rows = [(pd.Timestamp("1985-01-01"), "1.00", "G")]
                end = "1986-08-31 23:59:59"
            else:
                value = {11: "123.45", 24: "300.10", 10: "3600"}[parameter]
                rows = [(h, value, "G") for h in hours if not (station == 2 and h.day == 2)]
                end = "2016-02-01 06:00:00"
            payloads[smhi.archive_url(parameter, station)] = archive_csv(
                parameter, station, name, positions, rows, end
            ).encode()
        payloads[f"{smhi.API}/parameter/{parameter}.json"] = json.dumps(
            {"station": listed}
        ).encode()
    calls = []

    def fake_download(url, dest, **kwargs):
        calls.append(url)
        pathlib.Path(dest).parent.mkdir(parents=True, exist_ok=True)
        pathlib.Path(dest).write_bytes(gzip.compress(payloads[url]))
        return pathlib.Path(dest)

    monkeypatch.setattr(smhi, "download_one", fake_download)
    return calls


def test_month_round_trip(local_config, api):
    """A checked month is written once; a station's move gives a second station row."""
    provider = smhi.SMHIRadiationProvider()
    # February is past the archive's end: not checked yet.
    assert provider.fetch(pd.Timestamp("2016-02-01")) == []
    assert provider.run_partition(pd.Timestamp("2016-01-01"))
    assert not provider.run_partition(pd.Timestamp("2016-01-01"))
    calls = len(api)
    assert provider.run_partition(pd.Timestamp("2015-12-01"))
    assert len(api) == calls  # served from the cache

    repo = provider.get_icechunk_repo()
    store = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert store.attrs[multidim.LEDGER_ATTR] == ["2015-12", "2016-01"]
    assert store.attrs["license"].startswith("CC BY 4.0")
    assert store["global_irradiance"].attrs["units"] == "W m-2"
    assert store["sunshine_duration_quality"].dtype == np.int8
    # Station 1 once (its three parameters agree on the place); station 2 twice.
    assert sorted(store["station_id"].values.tolist()) == [1, 2, 2]

    jan = smhi.open_smhi_radiation("2016-01-01", "2016-02-01", repo=repo)
    one = jan.where(jan["station_id"] == 1, drop=True)
    assert one.sizes["observation"] == 31 * 24
    assert np.allclose(one["global_irradiance"].values, 123.45)
    assert np.allclose(one["longwave_irradiance"].values, 300.10)
    assert set(one["sunshine_duration"].values.tolist()) == {3600.0}
    two = jan.where(jan["station_id"] == 2, drop=True)
    assert two.sizes["observation"] == 30 * 24  # the 2nd is missing upstream
    assert np.isnan(two["longwave_irradiance"].values).all()
    assert set(two["longwave_irradiance_quality"].values.tolist()) == {-1}
    before = two["time"].values < np.datetime64("2016-01-15")
    assert set(two["latitude"].values[before].tolist()) == {56.0}
    assert set(two["latitude"].values[~before].tolist()) == {56.1}
    assert jan["time"].to_index().is_monotonic_increasing

    north = smhi.open_smhi_radiation("2016-01-10", "2016-01-11", bbox=(14, 59, 16, 61), repo=repo)
    assert set(north["station_id"].values.tolist()) == {1}
    assert north.sizes["observation"] == 24


def test_empty_and_unfinished_months(local_config, api):
    """A month no station covers is ledgered once the store exists; the current one waits."""
    provider = smhi.SMHIRadiationProvider()
    assert provider.fetch(pd.Timestamp.now().normalize()) == []
    assert provider.fetch(pd.Timestamp("1982-06-01")) == [smhi.EMPTY_SOURCE]
    provider.run_partition(pd.Timestamp("2016-01-01"))
    assert not provider.run_partition(pd.Timestamp("1982-06-01"))
    assert "1982-06" in multidim.ledger(provider.get_icechunk_repo())


def _write_month(provider, directory, stations, month):
    """Process and write a month of global irradiance at ``stations`` (id: name)."""
    hours = pd.date_range(month, periods=48, freq="h")
    inputs = []
    for station, name in stations.items():
        path = directory / f"archive-11-{station}.csv"
        path.write_text(
            archive_csv(
                11,
                station,
                name,
                [("1983-01-01", "2026-11-02", 10.0, 60.0 + station, 15.0)],
                [(h, "100.00", "G") for h in hours],
                "2026-11-02 00:00:00",
            )
        )
        inputs.append(f"11:{path}")
    processed = provider.process(inputs, pd.Timestamp(month))
    return provider.write_to_icechunk(provider.get_icechunk_repo(), processed)


def _station_table(provider):
    store = xr.open_zarr(provider.get_icechunk_repo().readonly_session("main").store)
    return store["station_name"].values.tolist(), store["station_index"].values


def test_long_station_name_after_first_month(local_config, tmp_path):
    """A name longer than any of the first month's is stored whole, and matched again."""
    provider = smhi.SMHIRadiationProvider()
    assert _write_month(provider, tmp_path, {1: "Ab Sol"}, "2007-01-01")
    for month in ("2007-02-01", "2007-03-01"):
        assert _write_month(provider, tmp_path, {1: "Ab Sol", 2: "Svenska Högarna Sol"}, month)
    names, index = _station_table(provider)
    assert names == ["Ab Sol", "Svenska Högarna Sol"]
    assert index.tolist() == [0] * 48 + [0, 1] * 96


def test_names_cut_by_a_fixed_width_store(local_config, tmp_path, monkeypatch):
    """A store whose fixed-width names cut a station's short is repaired, and grows again.

    Stores first written before ``station_name`` was variable-length hold it at the first
    month's widest name. A longer one was cut to it, matched no stored row the next month
    and was added again; the duplicate rows then failed every later month.
    """
    provider = smhi.SMHIRadiationProvider()
    to_dataset = smhi.to_dataset

    def old_to_dataset(*args):
        ds = to_dataset(*args)
        return ds.assign(station_name=ds["station_name"].astype(str))

    with monkeypatch.context() as patch:
        patch.setattr(smhi, "to_dataset", old_to_dataset)
        patch.setattr(smhi, "fit_station_strings", lambda *args: None)
        stations = {1: "Ab Sol", 2: "Svenska Högarna Sol"}
        assert _write_month(provider, tmp_path, {1: "Ab Sol"}, "2007-01-01")
        assert _write_month(provider, tmp_path, stations, "2007-02-01")
        assert _write_month(provider, tmp_path, stations, "2007-03-01")
    names, _ = _station_table(provider)
    assert names == ["Ab Sol", "Svensk", "Svensk"]

    assert _write_month(provider, tmp_path, stations, "2007-04-01")
    names, index = _station_table(provider)
    assert names == ["Ab Sol", "Svenska Högarna Sol", "Svenska Högarna Sol"]
    assert index[-96:].tolist() == [0, 1] * 48
    assert _write_month(provider, tmp_path, {**stations, 3: "A much longer name Sol"}, "2007-05-01")
    names, index = _station_table(provider)
    assert names[3:] == ["A much longer name Sol"]
    assert index[-144:].tolist() == [0, 1, 3] * 48
