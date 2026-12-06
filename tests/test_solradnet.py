"""Offline tests for the SolRad-Net store: the AERONET CGI pages are replaced by fakes."""

from __future__ import annotations

import io
import zipfile

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.common import multidim
from planetary_datasets.providers.observations import solradnet


def flux_file(site, lat, lon, sensor, units, times, values, level="1.5") -> str:
    """An ALLPOINTS file laid out like SolRad-Net's."""
    lines = [
        f"Level {level}. Screened data.<p>The data are public domain.",
        f"Location={site},long={lon},lat={lat},elev=87,Nmeas={len(times)},"
        f"PI=Jane_Doe,Email=jane@example.org",
        f"{sensor}, Solar Flux Level {level},All Points",
        f"Date(dd/mm/yyyy),Time(hh:mm:ss),JulianDay,SolarFlux[{units}],Solar_Zenith_Angle",
    ]
    for stamp, value in zip(times, values):
        lines.append(
            f"{stamp:%d:%m:%Y},{stamp:%H:%M:%S},{stamp.dayofyear:.6f},{value:.6f},45.500000"
        )
    return "\n".join(lines) + "\n"


def test_parse_flux_file():
    """Header fields become series attributes; rows keep six decimals and the zenith."""
    times = pd.date_range("2024-06-01T09:34", periods=3, freq="2min")
    attrs, rows = solradnet.parse_flux_file(
        flux_file("GSFC", 38.992, -76.84, "Pyranometer", "W/m^2", times, [0.0, -1.25, 512.123456])
    )
    assert attrs["site"] == "GSFC"
    assert attrs["level"] == "1.5"
    assert attrs["flux_units"] == "W/m2"
    assert attrs["pi"] == "Jane Doe"
    assert (attrs["latitude"], attrs["longitude"], attrs["elevation"]) == (38.992, -76.84, 87.0)
    assert rows["time"].tolist() == list(times)
    assert rows["flux"].tolist() == [0.0, -1.25, 512.123456]
    assert rows["solar_zenith_angle"].tolist() == [45.5] * 3
    with pytest.raises(ValueError):
        solradnet.parse_flux_file("nothing here")


def test_pages():
    """Site lists and download pages are read; an odd page fails loudly."""
    html = '<a href="x?site=GSFC&amp;a=1">GSFC</a> <a href="x?site=Rome_Tor_Vergata&b">'
    assert solradnet.parse_sites(html) == ["GSFC", "Rome_Tor_Vergata"]
    assert solradnet.zip_path('<a href="/zip_files_flux/1_2_GSFC_flux.zip">') == (
        "/zip_files_flux/1_2_GSFC_flux.zip"
    )
    assert solradnet.zip_path("<p>No data is available for the period</p>") is None
    with pytest.raises(ValueError):
        solradnet.zip_path("<p>Server busy</p>")
    url = solradnet.download_page_url("GSFC", "P", "1.5", pd.Timestamp("2024-02-01"))
    assert "year=124&month=2&day=1&year2=124&month2=2&day2=29&LEV15=1" in url


SITES = {"P": ["GSFC", "Ilorin"], "A": ["GSFC"]}
POSITIONS = {"GSFC": (38.992, -76.84), "Ilorin": (8.32, 4.34)}


@pytest.fixture
def server(monkeypatch):
    """A fake AERONET: map pages, download pages and ephemeral ZIPs."""
    monkeypatch.setattr(solradnet, "REQUEST_PAUSE", 0.0)
    pages = {}
    for sensor in solradnet.SENSORS:
        links = "".join(f'<a href="x?site={s}&x=1">' for s in SITES.get(sensor, []))
        pages[solradnet.sites_url(sensor, "1.5")] = links.encode()
    for month in pd.date_range("2024-05-01", "2024-07-01", freq="MS"):
        for sensor, sites in SITES.items():
            for site in sites:
                url = solradnet.download_page_url(site, sensor, "1.5", month)
                if site == "Ilorin" and month.month == 7:
                    pages[url] = b"<p>No data is available for the period</p>"
                    continue
                # The ZIP spans the month asked for plus a stray row of the next one.
                times = pd.date_range(month, month + pd.offsets.MonthBegin(1), freq="6h")
                value = 100.0 if sensor == "P" else 2.5
                units = "W/m^2"
                lat, lon = POSITIONS[site]
                name = "Pyranometer" if sensor == "P" else "UV-A"
                body = io.BytesIO()
                with zipfile.ZipFile(body, "w") as archive:
                    archive.writestr(
                        f"x_{site}_ALLPOINTS.lev15",
                        flux_file(site, lat, lon, name, units, times, [value] * len(times)),
                    )
                path = f"/zip_files_flux/{month:%Y%m}_{site}_flux.zip"
                key = f"{path}#{sensor}"
                pages[url] = f'<a href="{path}">download</a> <!-- {key} -->'.encode()
                pages[key] = body.getvalue()
    calls = []
    last = {}

    def fake_read_bytes(url, **kwargs):
        calls.append(url)
        if url.startswith(solradnet.BASE_URL + "/zip_files_flux/"):
            return pages[last["key"]]
        body = pages.get(url, b"<p>No data is available for the period</p>")
        found = body.decode().split("<!-- ")
        if len(found) > 1:
            last["key"] = found[1].split(" -->")[0]
        return body

    monkeypatch.setattr(solradnet, "read_bytes", fake_read_bytes)
    return calls


def test_month_round_trip(local_config, server, tmp_path):
    """Months are written once each; series are shared across months; the reader filters."""
    provider = solradnet.SolRadNetProvider()
    assert provider.run_partition(pd.Timestamp("2024-05-01"))
    assert not provider.run_partition(pd.Timestamp("2024-05-01"))
    assert provider.run_partition(pd.Timestamp("2024-06-01"))
    assert provider.run_partition(pd.Timestamp("2024-07-01"))

    repo = provider.get_icechunk_repo()
    store = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert store.attrs[multidim.LEDGER_ATTR] == ["2024-05", "2024-06", "2024-07"]
    assert "co-authorship" in store.attrs["license"]
    assert sorted(zip(store["site"].values.tolist(), store["sensor_code"].values.tolist())) == [
        ("GSFC", "A"),
        ("GSFC", "P"),
        ("Ilorin", "P"),
    ]

    june = solradnet.open_solradnet("2024-06-01", "2024-07-01", repo=repo)
    assert june.sizes["observation"] == 3 * 30 * 4
    assert june["time"].to_index().is_monotonic_increasing
    gsfc_uv = (june["site"] == "GSFC") & (june["sensor_code"] == "A")
    assert np.allclose(june["flux"].values[gsfc_uv.values], 2.5)
    july = solradnet.open_solradnet("2024-07-01", "2024-08-01", repo=repo)
    assert set(july["site"].values.tolist()) == {"GSFC"}
    africa = solradnet.open_solradnet("2024-06-01", "2024-06-02", bbox=(0, 0, 10, 10), repo=repo)
    assert set(africa["site"].values.tolist()) == {"Ilorin"}
    assert africa.sizes["observation"] == 4


def test_unsettled_and_empty(local_config, server):
    """The current month waits; a settled month without data is ledgered once the store exists."""
    provider = solradnet.SolRadNetProvider(sensors=["P"])
    assert provider.fetch(pd.Timestamp.now().normalize()) == []
    assert provider.fetch(pd.Timestamp("2001-01-01")) == [solradnet.EMPTY_SOURCE]
    assert provider.run_partition(pd.Timestamp("2024-05-01"))
    assert not provider.run_partition(pd.Timestamp("2001-01-01"))
    assert "2001-01" in multidim.ledger(provider.get_icechunk_repo())
    with pytest.raises(ValueError):
        solradnet.SolRadNetProvider(level="3.0")


def _write_month(provider, directory, sites, month):
    """Process and write two hours of pyranometer data at ``sites`` (name: PI)."""
    times = pd.date_range(month, periods=2, freq="h")
    inputs = []
    for site, pi in sites.items():
        text = flux_file(site, 38.992, -76.84, "Pyranometer", "W/m^2", times, [100.0, 101.0])
        path = directory / f"P_{month[:7]}_{site}.lev15"
        path.write_text(text.replace("PI=Jane_Doe", f"PI={pi}"))
        inputs.append(f"P:{path}")
    processed = provider.process(inputs, pd.Timestamp(month))
    return provider.write_to_icechunk(provider.get_icechunk_repo(), processed)


def _series_table(provider):
    store = xr.open_zarr(provider.get_icechunk_repo().readonly_session("main").store)
    names = list(zip(store["site"].values.tolist(), store["pi"].values.tolist()))
    return names, store["series_index"].values


def test_long_series_strings_after_first_month(local_config, tmp_path):
    """Strings longer than any of the first month's are stored whole, and matched again."""
    provider = solradnet.SolRadNetProvider(sensors=["P"])
    sites = {"GSFC": "Jane_Doe", "Rome_Tor_Vergata": "Anna_Maria_Siani"}
    assert _write_month(provider, tmp_path, {"GSFC": "Jane_Doe"}, "2024-05-01")
    for month in ("2024-06-01", "2024-07-01"):
        assert _write_month(provider, tmp_path, sites, month)
    names, index = _series_table(provider)
    assert names == [("GSFC", "Jane Doe"), ("Rome_Tor_Vergata", "Anna Maria Siani")]
    assert index.tolist() == [0] * 2 + [0, 1] * 4


def test_strings_cut_by_a_fixed_width_store(local_config, tmp_path, monkeypatch):
    """A store whose fixed-width strings cut a series' short is repaired, and grows again.

    Stores first written before the series strings were variable-length hold them at the
    first month's widest. A longer site or PI was cut to it, matched no stored series the
    next month and was added again; the duplicate rows then failed every later month.
    """
    provider = solradnet.SolRadNetProvider(sensors=["P"])
    to_dataset = solradnet.to_dataset

    def old_to_dataset(*args):
        ds = to_dataset(*args)
        strings = [c for c in solradnet.SERIES_COLUMNS if ds[c].dtype.kind in "OU"]
        return ds.assign({c: ds[c].astype(str) for c in strings})

    sites = {"GSFC": "Jane_Doe", "Rome_Tor_Vergata": "Anna_Maria_Siani"}
    with monkeypatch.context() as patch:
        patch.setattr(solradnet, "to_dataset", old_to_dataset)
        patch.setattr(solradnet, "fit_station_strings", lambda *args: None)
        assert _write_month(provider, tmp_path, {"GSFC": "Jane_Doe"}, "2024-05-01")
        assert _write_month(provider, tmp_path, sites, "2024-06-01")
        assert _write_month(provider, tmp_path, sites, "2024-07-01")
    names, _ = _series_table(provider)
    assert names == [("GSFC", "Jane Doe"), ("Rome", "Anna Mar"), ("Rome", "Anna Mar")]

    assert _write_month(provider, tmp_path, sites, "2024-08-01")
    names, index = _series_table(provider)
    full = ("Rome_Tor_Vergata", "Anna Maria Siani")
    assert names == [("GSFC", "Jane Doe"), full, full]
    assert index[-4:].tolist() == [0, 1] * 2
    assert _write_month(provider, tmp_path, {**sites, "Ilorin_University": "X"}, "2024-09-01")
    names, index = _series_table(provider)
    assert names[3:] == [("Ilorin_University", "X")]
    assert index[-6:].tolist() == [0, 3, 1] * 2
