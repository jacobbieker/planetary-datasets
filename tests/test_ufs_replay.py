from __future__ import annotations

import numpy as np
import pandas as pd
import pytest
import xarray as xr
import zarr

from planetary_datasets.providers.virtualized import ufs_replay as mod
from planetary_datasets.providers.virtualized.ufs_replay import UfsReplayProvider

NT, NY, NX = 6, 3, 4


def _write_source(root):
    """A tiny Zarr v2 store shaped like GEFSv13 Replay hourly, with one unreferenced variable."""
    path = root / "ufs_replay_hourly.zarr"
    group = zarr.open_group(str(path), mode="w", zarr_format=2)

    def add(name, data, dims, **attrs):
        arr = group.create_array(name, data=data, chunks=data.shape, compressors=None)
        arr.attrs.update({"_ARRAY_DIMENSIONS": dims, **attrs})

    time_units = "hours since 1993-12-31 18:00:00"
    steps = np.arange(NT, dtype="int64") * 3
    add("time", steps, ["time"], units=time_units, calendar="proleptic_gregorian")
    add("cftime", steps, ["time"], units=time_units, calendar="julian")
    add("ftime", np.zeros(NT, "int64"), ["time"], units="hours")
    add("grid_xt", np.arange(NX) * 0.25, ["grid_xt"])
    add("grid_yt", np.arange(NY) * 0.25, ["grid_yt"])
    dims = ["time", "grid_yt", "grid_xt"]
    add("tmp2m", np.full((NT, NY, NX), 280.0, "f4"), dims, units="K")
    add("snod", np.full((NT, NY, NX), 0.5, "f4"), dims, units="m")
    add("clwmr", np.zeros((NT, NY, NX), "f4"), dims)
    (path / "time" / "1").write_bytes(b"stray")
    zarr.consolidate_metadata(str(path), zarr_format=2)
    return path


def _patch_source(monkeypatch, tmp_path):
    from obstore.store import LocalStore
    from virtualizarr.registry import ObjectStoreRegistry

    src = tmp_path / "src"
    src.mkdir()
    path = _write_source(src)
    monkeypatch.setattr(mod, "_registry", lambda: ObjectStoreRegistry({"file://": LocalStore()}))
    monkeypatch.setattr(UfsReplayProvider, "source", f"file://{path}")
    monkeypatch.setattr(UfsReplayProvider, "virtual_bucket", f"file://{src}/")
    return src


def test_references_roundtrip_and_skip_unlisted_variables(local_config, tmp_path, monkeypatch):
    src = _patch_source(monkeypatch, tmp_path)
    provider = UfsReplayProvider()
    assert provider.run_partition(mod.START)
    assert not provider.run_partition(mod.START)
    repo = provider.get_icechunk_repo()
    ds = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert {"tmp2m", "snod"} <= set(ds.data_vars) and "clwmr" not in ds
    assert ds.sizes == {"time": NT, "grid_yt": NY, "grid_xt": NX}
    assert ds.time.values[0] == np.datetime64("1993-12-31T18:00")
    assert float(ds["tmp2m"].isel(time=0, grid_yt=0, grid_xt=0)) == 280.0
    assert "CC BY 4.0" in ds.attrs["license"] and "psl.noaa.gov" in ds.attrs["attribution"]
    locations = repo.readonly_session("main").all_virtual_chunk_locations()
    assert locations and all(str(src) in loc for loc in locations)
    assert provider.missing_timesteps([mod.START]) == []


def test_missing_source_fails_and_writes_nothing(local_config, tmp_path, monkeypatch):
    _patch_source(monkeypatch, tmp_path)
    monkeypatch.setattr(UfsReplayProvider, "source", f"file://{tmp_path}/absent.zarr")
    provider = UfsReplayProvider()
    with pytest.raises(Exception):
        provider.run_partition(mod.START)
    assert not mod.is_written(provider.get_icechunk_repo())


def test_commit_retries_after_a_conflict(local_config, tmp_path, monkeypatch):
    import icechunk

    _patch_source(monkeypatch, tmp_path)
    provider = UfsReplayProvider()
    repo = provider.get_icechunk_repo()
    real = icechunk.Session.commit
    calls = []

    def flaky(self, *args, **kwargs):
        calls.append(1)
        if len(calls) == 1:
            raise icechunk.ConflictError("simulated")
        return real(self, *args, **kwargs)

    monkeypatch.setattr(mod.time, "sleep", lambda s: None)
    monkeypatch.setattr(icechunk.Session, "commit", flaky)
    assert provider.write_to_icechunk(repo, provider.process([provider.source], mod.START))
    assert len(calls) == 2


def test_variable_list_has_no_duplicates():
    assert len(set(mod.VARIABLES)) == len(mod.VARIABLES)
    assert not set(mod.VARIABLES) & set(mod.LOADABLE)
