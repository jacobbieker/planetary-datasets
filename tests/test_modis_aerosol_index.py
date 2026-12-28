"""MODIS aerosol granule indexes: synthetic CMR entries and a tiny local HDF4 file."""

from __future__ import annotations

import pathlib

import numpy as np
import pandas as pd
import pytest
import xarray as xr
from obstore.store import LocalStore

from planetary_datasets.providers.polar import modis_aerosol_index as m

DATA = pathlib.Path(__file__).parent / "data" / "hdf4"
HOST = "https://data.laadsdaac.earthdatacloud.nasa.gov/prod-lads"


def entry(stamp: str, tile: str = "", name: str | None = None) -> dict:
    """A CMR entry as the collection's granules look."""
    t = pd.Timestamp(stamp)
    stem = name or f"MOD04_L2.A{t:%Y}{t.dayofyear:03d}.{t:%H%M}.061.2024154011610"
    if tile:
        stem = f"MCD19A2.A{t:%Y}{t.dayofyear:03d}.{tile}.061.2024156080737"
    return {
        "producer_granule_id": stem if tile else f"{stem}.hdf",
        "time_start": f"{stamp}:00.000Z",
        "time_end": f"{pd.Timestamp(stamp) + pd.Timedelta(minutes=5):%Y-%m-%dT%H:%M}:00.000Z",
        "granule_size": "1.2",
        "polygons": [["10 20 10 30 20 30 20 20 10 20"]],
        "links": [
            {
                "href": f"{HOST}/MOD04_L2/{stem}.hdf",
                "rel": "http://esipfed.org/ns/fedsearch/1.1/data#",
            },
            {"href": f"s3://prod-lads/MOD04_L2/{stem}.hdf", "rel": "s3#"},
        ],
    }


def test_index_rows_carry_name_box_link_and_unread_shapes():
    """One row per granule, ascending, footprint box, link, shapes -1 until read."""
    ds = m.index_day(
        "2024-06-01",
        "mod04",
        entries=[entry("2024-06-01T00:05"), entry("2024-06-01T00:00")],
        shapes=False,
    )
    assert list(ds.granule.values) == [
        "MOD04_L2.A2024153.0000.061.2024154011610",
        "MOD04_L2.A2024153.0005.061.2024154011610",
    ]
    assert ds.time.values[0] < ds.time.values[1]
    assert float(ds.west[0]) == 20.0 and float(ds.north[0]) == 20.0
    assert ds.href.values[0].startswith(HOST) and ds.href.values[0].endswith(".hdf")
    assert (ds.shape0.values == -1).all()
    assert ds.attrs["doi"] == "10.5067/MODIS/MOD04_L2.061"


def test_tiles_are_parsed_from_the_name():
    """MCD19A2 rows keep the sinusoidal tile; tiles of one day share a start."""
    ds = m.index_day(
        "2024-06-01",
        "mcd19a2",
        entries=[entry("2024-06-01T00:00", "h31v13"), entry("2024-06-01T00:00", "h01v11")],
        shapes=False,
    )
    assert sorted(zip(ds.tile_h.values, ds.tile_v.values)) == [(1, 11), (31, 13)]
    assert ds.attrs["time_axis"].startswith("granule start")


def test_empty_day_raises():
    """A day without granules is an error the appender turns into a no-op."""
    with pytest.raises(ValueError, match="no mod04 granules"):
        m.index_day("2024-06-01", "mod04", entries=[])


def test_append_is_idempotent_and_keeps_order(local_config, monkeypatch):
    """A day appends once; a rerun adds nothing; the store reads back ascending."""
    monkeypatch.setattr(m, "reference_shape", lambda href, collection, store=None: (203, 135, -1))
    repo = local_config.icechunk_repo("test/modis_index.icechunk")
    entries = [entry("2024-06-01T00:00"), entry("2024-06-01T00:05")]
    now = pd.Timestamp("2024-07-01")
    assert m.append_day(repo, "2024-06-01", "mod04", entries=entries, now=now) == 2
    assert m.append_day(repo, "2024-06-01", "mod04", entries=entries, now=now) == 0
    ds = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert ds.sizes["time"] == 2 and bool((np.diff(ds.time.values) > np.timedelta64(0)).all())


def test_open_granule_reads_every_array_by_byte_range():
    """The reader opens a granule through the HDF4 parser and returns the source values."""
    ds = m.open_granule("https://example.test/hdf4/tiny.hdf", store=LocalStore(str(DATA.parent)))
    assert ds["Optical_Depth"].shape == (2, 6, 8)
    np.testing.assert_array_equal(
        ds["Longitude"].values, np.arange(48, dtype="float32").reshape(6, 8) * 0.25 + 100
    )


def test_reference_shape_reads_the_first_axes():
    """Shapes come from the file; unused axes are -1."""
    href = "https://example.test/hdf4/tiny.hdf"
    assert m.reference_shape(href, "mod04", LocalStore(str(DATA.parent))) == (6, 8, -1)


def test_rows_carry_real_shapes_and_unread_shapes_are_refused(local_config, monkeypatch):
    """Shapes are read for every granule when writing; a day without them is refused."""
    sizes = {0: (203, 135, -1), 1: (204, 135, -1)}
    calls = iter(range(2))
    monkeypatch.setattr(
        m, "reference_shape", lambda href, collection, store=None: sizes[next(calls)]
    )
    ds = m.index_day(
        "2024-06-01",
        "mod04",
        entries=[entry("2024-06-01T00:00"), entry("2024-06-01T00:05")],
        workers=1,
    )
    assert sorted(ds.shape0.values.tolist()) == [203, 204]
    repo = local_config.icechunk_repo("test/modis_unread.icechunk")
    unread = ds.assign(shape0=ds.shape0 * 0 - 1)
    monkeypatch.setattr(m, "index_day", lambda *args, **kwargs: unread)
    with pytest.raises(ValueError, match="shapes were not read"):
        m.append_day(repo, "2024-06-01", "mod04", now=pd.Timestamp("2024-07-01"))
