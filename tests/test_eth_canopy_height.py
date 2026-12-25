"""Offline tests for the ETH canopy height tiled store (tiny synthetic grid)."""

import numpy as np
import rasterio
import zarr
from rasterio.transform import from_origin

from planetary_datasets.providers import eth_canopy_height as m

PPD = 4  # 3-degree tiles of 12 x 12 px
CH = 6


def test_tile_names_roundtrip():
    """Names format and parse symmetrically."""
    assert m.tile_name(3, 30) == "ETH_GlobalCanopyHeight_10m_2020_N03E030_Map.tif"
    assert m.tile_name(-6, -9) == "ETH_GlobalCanopyHeight_10m_2020_S06W009_Map.tif"
    assert m.parse_tile_name(m.tile_name(-6, -9)) == (-6, -9)
    assert m.parse_tile_name("ETH_GlobalCanopyHeight_10m_2020_N03E030_Map_SD.tif") is None


def test_parse_listing_skips_sd():
    """Only Map tiles are listed."""
    xml = "".join(
        f"<d:href>/public.php/webdav/3deg_cogs/ETH_GlobalCanopyHeight_10m_2020_{c}.tif</d:href>"
        for c in ("N03E030_Map", "N03E030_Map_SD", "S06W009_Map")
    )
    assert m.parse_listing(xml) == [(-6, -9), (3, 30)]


def _fake_fetch(values):
    def fetch(lat0, lon0, dest):
        data = np.full((3 * PPD, 3 * PPD), values[(lat0, lon0)], dtype="uint8")
        data[0, 0] = m.NODATA
        with rasterio.open(
            dest,
            "w",
            driver="GTiff",
            height=data.shape[0],
            width=data.shape[1],
            count=1,
            dtype="uint8",
            crs="EPSG:4326",
            transform=from_origin(lon0, lat0 + 3, 1 / PPD, 1 / PPD),
        ) as f:
            f.write(data, 1)
        return dest

    return fetch


def test_copy_resume_and_ledger(local_config):
    """Tiles land at the right pixels and a re-run copies only the missing ones."""
    repo = local_config.icechunk_repo("test/eth.icechunk")
    values = {(3, 30): 7, (-6, -9): 21, (51, -3): 33}
    fetch = _fake_fetch(values)
    tiles = list(values)
    m.run(repo, tiles[:2], workers=2, fetch=fetch, ppd=PPD, chunk=CH)
    assert m.done_tiles(repo) == set(tiles[:2])

    calls = []

    def counting(lat0, lon0, dest):
        calls.append((lat0, lon0))
        return fetch(lat0, lon0, dest)

    m.run(repo, tiles, workers=2, fetch=counting, ppd=PPD, chunk=CH)
    assert calls == [tiles[2]]
    assert m.done_tiles(repo) == set(tiles)

    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    arr = root["canopy_height"]
    r_top, c0 = (90 - 6) * PPD, (30 + 180) * PPD
    assert arr[r_top + 1, c0 + 1] == 7
    assert arr[r_top, c0] == m.NODATA  # source no data preserved
    assert arr[(90 - (-6 + 3)) * PPD + 5, (-9 + 180) * PPD + 5] == 21
    assert arr[0, 0] == m.NODATA  # never written
