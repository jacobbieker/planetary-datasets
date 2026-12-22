"""IMAGE magnetometer provider with the download service replaced by synthetic text."""

import numpy as np
import pandas as pd
import xarray as xr

from planetary_datasets.providers.observations import image_magnetometers as im


def text(start, n, stations=("NUR", "MUO"), gap_from=None):
    head = "YYYY MM DD HH MM SS " + " ".join(f"{s} {c}" for s in stations for c in "XYZ")
    lines = [head, "-" * 40]
    for i, t in enumerate(pd.date_range(start, periods=n, freq="1min")):
        vals = (
            [99999.9 if gap_from is not None and i >= gap_from else 100.0 + i] * 3 * len(stations)
        )
        lines.append(t.strftime("%Y %m %d %H %M %S ") + " ".join(f"{v:.1f}" for v in vals))
    return "\n".join(lines)


def test_parse_text_masks_missing():
    out = im.parse_text(text("2023-01-01", 3, gap_from=2))
    assert set(out) == {"NUR", "MUO"}
    assert out["NUR"]["x"].isna().tolist() == [False, False, True]
    assert list(out["NUR"].columns) == ["x", "y", "z"]


def test_roster_is_cc_by_only():
    ids = {s.id for s in im.ImageMagnetometerProvider().all_stations()}
    assert len(ids) == 23
    assert not ids & {"TRO", "SOD", "KIR", "NAL", "WNG", "HOR", "LOZ", "SCO"}


def test_run_partition(local_config, monkeypatch):
    def fake(self, start, minutes, attempts=4):
        return text(start, minutes)

    monkeypatch.setattr(im.ImageMagnetometerProvider, "request", fake)
    provider = im.ImageMagnetometerProvider()
    assert provider.run_partition(pd.Timestamp("2023-02-01"))
    repo = provider.get_icechunk_repo()
    ds = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert ds.sizes["time"] == 28 * 1440
    assert ds["x"].sel(station="NUR").notnull().any()
    assert ds["x"].sel(station="OUJ").isnull().all()
    assert ds.attrs["license"].startswith("CC BY 4.0")
    assert np.isfinite(ds["latitude"].sel(station="NUR"))


def test_request_retries_a_truncated_body(monkeypatch):
    import requests

    full = text("2023-01-01", 60)
    bodies = iter([full.rsplit("\n", 5)[0], full])

    class Response:
        def __init__(self, body):
            self.text = body

        def raise_for_status(self):
            pass

    monkeypatch.setattr(requests, "get", lambda *a, **k: Response(next(bodies)))
    monkeypatch.setattr(im.time, "sleep", lambda s: None)
    got = im.ImageMagnetometerProvider().request(pd.Timestamp("2023-01-01"), 60)
    assert got == full


def test_a_window_that_keeps_failing_is_split_into_days(local_config, monkeypatch):
    def fake(self, start, minutes, attempts=4):
        if minutes > 1440:
            raise RuntimeError("empty")
        return text(start, minutes)

    monkeypatch.setattr(im.ImageMagnetometerProvider, "request", fake)
    provider = im.ImageMagnetometerProvider()
    files = provider.fetch(pd.Timestamp("2023-02-01"), local_config.scratch_dir)
    assert len(files) == 28
    assert provider.run_partition(pd.Timestamp("2023-02-01"))
