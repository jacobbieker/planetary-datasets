from __future__ import annotations

import numpy as np
import pandas as pd
import pytest
import xarray as xr
import zarr

from planetary_datasets.providers.virtualized import nwm_retro as mod
from planetary_datasets.providers.virtualized.nwm_retro import NwmRetroProvider

NT, NY, NX = 6, 3, 4


def _write_source(root):
    """A tiny Zarr v2 store shaped like NWM ldasout (packed int32, time in hours)."""
    group = zarr.open_group(str(root / "ldasout.zarr"), mode="w", zarr_format=2)
    for name, values in (
        ("time", np.arange(NT, dtype="int64") * 3),
        ("x", np.arange(NX) * 1000.0 - 1.5e3),
        ("y", np.arange(NY) * 1000.0),
    ):
        arr = group.create_array(name, data=values, chunks=(len(values),))
        arr.attrs["_ARRAY_DIMENSIONS"] = [name]
    group["time"].attrs.update({"units": "hours since 1979-02-01T03:00:00", "calendar": "standard"})
    arr = group.create_array(
        "SNEQV",
        data=np.full((NT, NY, NX), 25, dtype="int32"),
        chunks=(NT, NY, NX),
        compressors=None,
    )
    arr.attrs.update(
        {
            "_ARRAY_DIMENSIONS": ["time", "y", "x"],
            "scale_factor": 0.1,
            "add_offset": 0.0,
            "missing_value": -99990,
            "units": "kg m-2",
        }
    )


def test_unknown_product_is_refused():
    for product in ("rtout", "chrtout", "gwout", "lakeout"):
        with pytest.raises(ValueError):
            NwmRetroProvider(product)


def _patch_source(monkeypatch, tmp_path):
    from obstore.store import LocalStore
    from virtualizarr.registry import ObjectStoreRegistry

    src = tmp_path / "src"
    src.mkdir()
    _write_source(src)
    monkeypatch.setattr(mod, "product_url", lambda product: f"file://{src}/{product}.zarr")
    monkeypatch.setattr(mod, "_registry", lambda: ObjectStoreRegistry({"file://": LocalStore()}))
    monkeypatch.setattr(NwmRetroProvider, "virtual_bucket", f"file://{src}/")
    return src


def test_group_roundtrip(local_config, tmp_path, monkeypatch):
    _patch_source(monkeypatch, tmp_path)
    provider = NwmRetroProvider("ldasout")
    assert provider.run_partition(mod.START)
    assert not provider.run_partition(mod.START)
    assert mod.stored_products(provider.get_icechunk_repo()) == {"ldasout"}

    ds = xr.open_zarr(
        provider.get_icechunk_repo().readonly_session("main").store,
        group="ldasout",
        consolidated=False,
    )
    assert ds.sizes == {"time": NT, "y": NY, "x": NX}
    assert ds.time.values[0] == np.datetime64("1979-02-01T03:00")
    assert pytest.approx(float(ds["SNEQV"].isel(time=0, y=0, x=0)), rel=1e-6) == 2.5
    assert "NOAA" in ds.attrs["license"]


def test_references_are_virtual(local_config, tmp_path, monkeypatch):
    src = _patch_source(monkeypatch, tmp_path)
    provider = NwmRetroProvider("ldasout")
    assert provider.run_partition(mod.START)
    session = provider.get_icechunk_repo().readonly_session("main")
    locations = session.all_virtual_chunk_locations()
    assert locations and all(str(src) in loc for loc in locations)


def test_a_source_that_answers_http_404_fails_and_writes_nothing(
    local_config, tmp_path, monkeypatch
):
    import threading
    from http.server import BaseHTTPRequestHandler, HTTPServer

    from obstore.store import HTTPStore
    from virtualizarr.registry import ObjectStoreRegistry

    hits = []

    class NotFound(BaseHTTPRequestHandler):
        def do_GET(self):
            hits.append(self.path)
            self.send_response(404)
            self.end_headers()

        do_HEAD = do_GET

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), NotFound)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{server.server_port}"
    monkeypatch.setattr(mod, "product_url", lambda product: f"{base}/{product}.zarr")
    monkeypatch.setattr(
        mod,
        "_registry",
        lambda: ObjectStoreRegistry(
            {base: HTTPStore.from_url(base, client_options={"allow_http": True})}
        ),
    )
    monkeypatch.setattr(NwmRetroProvider, "virtual_bucket", f"{base}/")
    provider = NwmRetroProvider("ldasout")
    try:
        with pytest.raises(Exception) as err:
            provider.run_partition(mod.START)
        assert isinstance(err.value, zarr.errors.GroupNotFoundError)
        assert hits, "the mocked server was never asked"
        assert mod.stored_products(provider.get_icechunk_repo()) == set()
    finally:
        server.shutdown()


def test_commit_retries_after_a_conflict_then_fails_loudly(local_config, tmp_path, monkeypatch):
    import icechunk

    _patch_source(monkeypatch, tmp_path)
    provider = NwmRetroProvider("ldasout")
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
    assert provider.write_to_icechunk(
        repo, mod.product_dataset("ldasout", mod.PRODUCT_COORDINATES["ldasout"])
    )
    assert len(calls) == 2

    def always(self, *args, **kwargs):
        raise icechunk.ConflictError("simulated")

    other = NwmRetroProvider("ldasout")
    monkeypatch.setattr(mod, "stored_products", lambda repo: set())
    monkeypatch.setattr(icechunk.Session, "commit", always)
    with pytest.raises(icechunk.ConflictError):
        other.write_to_icechunk(
            repo, mod.product_dataset("ldasout", mod.PRODUCT_COORDINATES["ldasout"])
        )
