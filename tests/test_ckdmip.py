"""Offline checks for the CKDMIP provider."""

import numpy as np
import xarray as xr

from planetary_datasets.providers import ckdmip
from planetary_datasets.providers.ckdmip import CkdmipProvider, group_name


def test_group_names():
    assert (
        group_name("concentrations/ckdmip_evaluation1_concentrations_present.nc")
        == "concentrations/evaluation1_present"
    )
    assert group_name("concentrations/ckdmip_mmm_concentrations.nc") == "concentrations/mmm"
    assert (
        group_name("lw_fluxes/evaluation1/ckdmip_evaluation1_lw_fluxes-4angle_n2o-190.h5")
        == "lw_fluxes/evaluation1/4angle_n2o-190"
    )
    assert (
        group_name("sw_fluxes/evaluation2/ckdmip_evaluation2_sw_fluxes_present.h5")
        == "sw_fluxes/evaluation2/present"
    )


def test_licence_recorded():
    assert "free to use" in ckdmip.STORE_ATTRS["license"].lower()
    assert "10.5194/gmd-13-6501-2020" in ckdmip.STORE_ATTRS["attribution"]


def test_write_is_idempotent(local_config, tmp_path, monkeypatch):
    src = tmp_path / "concentrations__ckdmip_mmm_concentrations.nc"
    xr.Dataset(
        {"t": (("column", "level"), np.ones((2, 3), "f4"))},
        attrs={"creator_email": "x@example.org", "title": "t"},
    ).to_netcdf(src, engine="scipy")
    monkeypatch.setattr(
        ckdmip,
        "listing",
        lambda d, s=None: ["concentrations/ckdmip_mmm_concentrations.nc"]
        if d == "concentrations"
        else [],
    )
    monkeypatch.setattr(
        ckdmip,
        "download_or_none",
        lambda url, dest, **k: (dest.write_bytes(src.read_bytes()), dest)[1],
    )
    prov = CkdmipProvider(local_config)
    assert prov.run_partition() is True
    assert prov.stored_groups() == {"concentrations/mmm"}
    assert prov.run_partition() is False
    ds = xr.open_zarr(
        prov.get_icechunk_repo().readonly_session("main").store,
        group="concentrations/mmm",
        consolidated=False,
    )
    assert "creator_email" not in ds.attrs and "license" in ds.attrs
