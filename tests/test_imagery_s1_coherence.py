"""Sentinel-1 global coherence reader: tile naming, conversions, probing and reads, offline."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest
import rasterio
from rasterio.transform import from_origin

from planetary_datasets.providers.imagery import s1_coherence as coh


def test_tile_names_use_the_upper_left_corner():
    assert coh.tile_id(49, 2) == "N49E002" and coh.tile_id(0, 5) == "N00E005"
    assert coh.tile_id(-1, -70) == "S01W070"
    frame = coh.tiles((1.5, 48.5, 2.5, 48.9), "winter", "vv", "COH12", check=False)
    assert list(frame["id"]) == ["N49E001", "N49E002"]
    assert frame["href"][0].endswith("/N49E001/N49E001_winter_vv_COH12.tif")
    area = coh.tiles((5.2, -0.5, 5.4, 0.5), "fall", "vh", "AMP", check=False)
    assert list(area["id"]) == ["N00E005", "N01E005"]


def test_arguments_and_limits_are_checked_before_any_request(monkeypatch):
    def fail(url):
        raise AssertionError(url)

    monkeypatch.setattr(coh._cog, "url_status", fail)
    for metric in ("COH12", "rho", "tau", "rmse"):
        with pytest.raises(ValueError, match="co-polarisations"):
            coh.tiles((0, 0, 1, 1), "fall", "vh", metric)
    with pytest.raises(ValueError, match="co-polarisations"):
        coh.tiles((0, 0, 1, 1), "fall", "hv", "tau")
    with pytest.raises(ValueError, match="not among"):
        coh.tiles((0, 0, 1, 1), "monsoon", "vv", "AMP")
    with pytest.raises(ValueError, match="smaller box"):
        coh.tiles((0, 0, 20, 20), "fall", "vv", "AMP")


def test_probe_keeps_held_tiles_and_raises_on_other_statuses(monkeypatch):
    area = (1.5, 48.5, 2.5, 48.9)
    monkeypatch.setattr(coh._cog, "url_status", lambda url: 200 if "E002" in url else 404)
    assert list(coh.tiles(area, "fall", "vv", "AMP")["id"]) == ["N49E002"]
    monkeypatch.setattr(coh._cog, "url_status", lambda url: 500)
    with pytest.raises(RuntimeError, match="unexpected status 500"):
        coh.tiles(area, "fall", "vv", "AMP")


def test_digital_number_conversions():
    coherence = coh.to_physical(np.array([0, 50, 100], dtype="uint8"), "COH12")
    assert np.isnan(coherence[0]) and coherence[1:].tolist() == [0.5, 1.0]
    # DN = 10 ** ((dB + 83) / 20): gamma0 of -10 dB is DN 10 ** (73 / 20)
    dn = np.array([round(10 ** (73 / 20))], dtype="uint16")
    assert coh.to_physical(dn, "AMP")[0] == pytest.approx(0.1, rel=0.01)
    for metric in ("rho", "tau", "rmse"):
        out = coh.to_physical(np.array([0, 650, 1500], dtype="uint16"), metric)
        assert np.isnan(out[0]) and out[1:].tolist() == pytest.approx([0.65, 1.5])


def test_read_mosaics_two_tiles_and_converts(tmp_path):
    paths = []
    for i, value in enumerate((40, 80)):
        path = tmp_path / f"t{i}.tif"
        data = np.full((1, 1200, 1200), value, dtype="uint8")
        data[0, 0, 0] = 0
        with rasterio.open(
            path, "w", driver="GTiff", width=1200, height=1200, count=1, dtype="uint8",
            crs="EPSG:4326", transform=from_origin(1.0 + i, 49.0, 1 / 1200, 1 / 1200), nodata=0,
        ) as dst:  # fmt: skip
            dst.write(data)
        paths.append(str(path))
    files = pd.DataFrame({"href": paths})
    array = coh.read((1.9, 48.5, 2.1, 48.6), files, "winter", "vv", "COH12")
    assert array.dims == ("y", "x") and abs(float(array.x[1] - array.x[0]) - 1 / 1200) < 1e-9
    values = {round(float(v), 2) for v in np.unique(array.values[~np.isnan(array.values)])}
    assert values == {0.4, 0.8}
    assert array.attrs["units"] == "1" and array.attrs["license"] == "CC-BY-4.0"
    assert "doi:10.1038/s41597-022-01189-6" in array.attrs["attribution"]
    with pytest.raises(ValueError, match="open ocean"):
        coh.read((1.9, 48.5, 2.1, 48.6), files.iloc[:0], "winter", "vv", "COH12")


def test_tau_is_in_days_and_rho_rmse_are_dimensionless(tmp_path):
    path = tmp_path / "t.tif"
    with rasterio.open(
        path, "w", driver="GTiff", width=1200, height=1200, count=1, dtype="uint16",
        crs="EPSG:4326", transform=from_origin(1.0, 49.0, 1 / 1200, 1 / 1200), nodata=0,
    ) as dst:  # fmt: skip
        dst.write(np.full((1, 1200, 1200), 11300, dtype="uint16"))
    files = pd.DataFrame({"href": [str(path)]})
    box = (1.2, 48.5, 1.3, 48.6)
    tau = coh.read(box, files, "summer", "vv", "tau")
    assert float(tau.mean()) == pytest.approx(11.3) and tau.attrs["units"] == "days"
    for metric in ("rho", "rmse"):
        out = coh.read(box, files, "summer", "vv", metric)
        assert float(out.mean()) == pytest.approx(11.3) and out.attrs["units"] == "1"
