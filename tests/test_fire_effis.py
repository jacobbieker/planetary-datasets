"""EFFIS burnt areas into the shared fire layout."""

from __future__ import annotations

import datetime as dt

import geopandas as gpd
import numpy as np
import pandas as pd
from shapely.geometry import box

from planetary_datasets.fire import schema
from planetary_datasets.providers.fire import effis

NOW = dt.datetime(2026, 12, 14)


def layer(rows):
    return gpd.GeoDataFrame(
        {
            "id": [r[0] for r in rows],
            "FIREDATE": "2023-09-11 10:34:00",
            "FINALDATE": [r[1] for r in rows],
            "LASTUPDATE": "2023-09-22 08:46:18.391045",
            "COUNTRY": "PT",
            "PROVINCE": "Viseu Dão Lafões",
            "COMMUNE": "Cabril",
            "AREA_HA": [r[2] for r in rows],
            "CLASS": [r[3] for r in rows],
        },
        geometry=[box(-8, 40, -7.99 + 0.01 * i, 40.01) for i in range(len(rows))],
        crs=4326,
    )


def test_rows_map_times_kinds_and_versions():
    rows = effis.perimeter_rows(
        layer(
            [
                ("220714", "2023-09-13 09:05:00", "145", "FireSeason"),
                ("292202", "2026-12-13", "24", "7DAYS"),
                ("292202", "2026-12-13", "24", "FireSeason"),
            ]
        ),
        NOW,
    )
    assert rows["time"].iloc[0] == pd.Timestamp("2023-09-13 09:05")
    assert rows["time_start"].iloc[0] == pd.Timestamp("2023-09-11 10:34")
    assert rows["src_last_update"].iloc[0] == pd.Timestamp("2023-09-22 08:46:18.391045")
    assert list(rows["kind"]) == [1, 0, 1]
    assert np.allclose(rows["area_km2_reported"], [1.45, 0.24, 0.24])
    # The same fire moved to the season's archive is a new version.
    assert rows["src_version"].nunique() == 3
    ds = schema.perimeters_dataset(rows, [box(-8, 40, -7.99, 40.01)] * 3, "effis")
    assert (ds["method"].values == schema.METHODS["satellite_burned_area"]).all()


def _fake_download(payload: bytes):
    def fake(url, dest, **kwargs):
        assert kwargs["storage_options"] == {"block_size": 0}
        assert kwargs["overwrite"] is True
        dest.write_bytes(payload)
        return dest

    return fake


def _layer_zip(tmp_path) -> bytes:
    import zipfile

    src = tmp_path / "src.zip"
    with zipfile.ZipFile(src, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(effis.MEMBER, b"shape bytes " * 1000)
    return src.read_bytes()


def test_download_accepts_a_good_zip(tmp_path, monkeypatch):
    monkeypatch.setattr(effis, "download_one", _fake_download(_layer_zip(tmp_path)))
    assert effis.download(tmp_path / "effis_layer.zip").is_file()


def test_download_rejects_a_zip_mixed_from_two_versions(tmp_path, monkeypatch):
    import pytest

    good = _layer_zip(tmp_path)
    # Same size, but the compressed bytes changed: as when ranges come from two versions.
    middle = len(good) // 3
    mixed = (
        good[:middle] + bytes(b ^ 0xFF for b in good[middle : middle + 16]) + good[middle + 16 :]
    )
    monkeypatch.setattr(effis, "download_one", _fake_download(mixed))
    with pytest.raises(RuntimeError, match="corrupt|not a zip"):
        effis.download(tmp_path / "effis_layer.zip")
