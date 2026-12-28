"""Besselian elements: page parsing, catalogue names, century dataset and store, offline."""

from __future__ import annotations

import pathlib

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers.astronomy import eclipse_besselian as eb

DATA = pathlib.Path(__file__).parent / "data" / "eclipse"


def page(name: str) -> str:
    return (DATA / f"{name}.html").read_text()


def test_total_eclipse_page_values():
    p = eb.parse_page(page("SE2026Aug12T"), "SE2026Aug12T")
    assert p["kind"] == "total" and p["time_greatest_ut"] == pd.Timestamp("2026-08-12 17:45:53.8")
    assert p["gamma"] == pytest.approx(0.8978) and p["magnitude"] == pytest.approx(1.0386)
    assert p["delta_t_s"] == pytest.approx(71.4) and p["saros"] == 126 and p["saros_member"] == 48
    assert p["central_duration_s"] == pytest.approx(138.2)
    assert p["greatest_lat"] == pytest.approx(65 + 13.5 / 60)
    assert p["greatest_lon"] == pytest.approx(-(25 + 13.7 / 60))
    assert p["sun_ra_deg"] == pytest.approx(15 * (9 + 29 / 60 + 47.3 / 3600))
    assert p["sun_dec_deg"] == pytest.approx(14 + 48 / 60 + 4.5 / 3600)
    assert p["t0_tdt"] == pd.Timestamp("2026-08-12 18:00:00")
    c = p["coefficients"]
    assert c.shape == (6, 4)
    assert c[0].tolist() == [0.475593, 0.5189288, -7.73e-05, -8.8e-06]
    assert c[5, :2].tolist() == [88.74776, 15.003093] and np.isnan(c[5, 2:]).all()
    assert np.isnan(c[2, 3]) and c[1, 3] == pytest.approx(3.7e-06)


def test_partial_noncentral_page_has_no_path_values():
    p = eb.parse_page(page("SE2025Mar29P"), "SE2025Mar29P")
    assert p["kind"] == "partial" and p["non_central"] is True
    assert p["gamma"] == pytest.approx(1.0404) and p["magnitude"] == pytest.approx(0.9378)
    assert "central_duration_s" not in p and "path_width_km" not in p
    assert p["coefficients"].shape == (6, 4)


def test_page_without_polynomial_rejected():
    with pytest.raises(ValueError, match="polynomial"):
        eb.parse_page(
            "Instant of 01:00:00.0 TDT J.D. = 1.0 Greatest Eclipse: (=01:00:00.0 UT)",
            "SE2026Aug12T",
        )


def test_catalogue_names_and_block():
    text = (
        '<a href="../SEplot/SEplot2001/SE2001Jun21T.GIF">x</a> '
        '<a href="../SEplot/SEplot2001/SE2001Jun21T.GIF">x</a> '
        '<a href="../SEplot/SEplot2001/SE2001Jul01P.GIF">x</a>'
    )
    assert eb.catalog_names(text) == ["SE2001Jun21T", "SE2001Jul01P"]
    assert eb.catalog_names(text, 2001) == ["SE2001Jun21T", "SE2001Jul01P"]
    with pytest.raises(ValueError):
        eb.catalog_names("nothing")
    assert eb.block_of("2026-08-12") == 2001 and eb.block_of("1999-08-11") == 1951
    with pytest.raises(ValueError):
        eb.block_of("2101-01-01")
    assert eb.block_of("2051-04-11") == 2051 and eb.block_of("1901-05-18") == 1901
    assert eb.catalog_url(2051).endswith("SE2001-2100.html")
    assert eb.page_url(2001, "SE2026Aug12T").endswith("SEbeselm2001/SE2026Aug12Tbeselm.html")


def test_angle_parsing():
    assert eb.angle("+14°48'04.5\"") == pytest.approx(14.8012500)
    assert eb.angle("-02°30'00.0\"") == pytest.approx(-2.5)
    assert eb.angle("15'47.0\"") == pytest.approx(15 / 60 + 47 / 3600)


def test_block_store_round_trip_missing_page_and_rerun(local_config, monkeypatch):
    catalogue = (
        '<a href="x/SEplot/SEplot2001/SE2026Aug12T.GIF">1</a>'
        '<a href="x/SEplot/SEplot2001/SE2025Mar29P.GIF">2</a>'
        '<a href="x/SEplot/SEplot2001/SE2027Feb06A.GIF">3</a>'
    )
    pages = {
        eb.catalog_url(2001): catalogue,
        eb.page_url(2001, "SE2026Aug12T"): page("SE2026Aug12T"),
        eb.page_url(2001, "SE2025Mar29P"): page("SE2025Mar29P"),
    }
    monkeypatch.setattr(eb, "get_text", lambda url, timeout=0: pages.get(url))
    monkeypatch.setattr(eb, "REQUEST_GAP", 0)
    provider = eb.SolarEclipseBesselianProvider()
    assert provider.run_partition(pd.Timestamp("2026-08-12")) is True
    assert provider.run_partition(pd.Timestamp("2050-01-01")) is False
    session = provider.get_icechunk_repo().readonly_session("main")
    ds = xr.open_zarr(session.store, consolidated=False)
    assert ds.indexes["eclipse"].is_monotonic_increasing and ds.sizes["eclipse"] == 2
    assert list(ds["page"].values) == ["SE2025Mar29P", "SE2026Aug12T"]
    assert ds.attrs["pages_unavailable"] == "SE2027Feb06A"
    assert "Fred Espenak" in ds.attrs["attribution"]
    total = ds.isel(eclipse=list(ds["page"].values).index("SE2026Aug12T"))
    assert float(total["gamma"]) == pytest.approx(0.8978)
    assert float(total["besselian_coefficients"].sel(element="x", order=1)) == pytest.approx(
        0.5189288
    )
    assert np.isnan(float(ds["central_duration_s"].isel(eclipse=0)))
