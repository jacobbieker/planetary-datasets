"""VIIRS JPSS Risk Reduction (JRR) cloud level 2 swaths from the NOAA open data buckets.

Since 2026-09-14 NOAA keeps these products on AWS for a rolling 90 days and then deletes
them (they are not among the products kept indefinitely; see
:mod:`planetary_datasets.providers.polar._jpss` and https://registry.opendata.aws/noaa-jpss/),
so they are copied into Icechunk, one group of ``bkr/polar/jpss.icechunk`` per product,
each holding NOAA-21, NOAA-20 and Suomi-NPP.

=========================  ============================  ===========================================
Group                      Bucket prefix                 Contents
=========================  ============================  ===========================================
``viirs_jrr_cloud_mask``   ``VIIRS-JRR-CloudMask``       Bayesian cloud mask, probabilities, smoke,
                                                         fire, dust masks, latitude, longitude
``viirs_jrr_cloud_phase``  ``VIIRS-JRR-CloudPhase``      Cloud phase and type
``viirs_jrr_cloud_height`` ``VIIRS-JRR-CloudHeight``     ACHA top height, pressure, temperature,
                                                         emissivity, optical depth, errors
``viirs_jrr_cloud_base``   ``VIIRS-JRR-CloudBase``       Cloud base height and pressure
``viirs_jrr_cloud_layers`` ``VIIRS-JRR-CloudCoverLayers``  Layered cloud fraction, convective flags
``viirs_jrr_cloud_dcomp``  ``VIIRS-JRR-CloudDCOMP``      Daytime optical depth, effective radius, LWP/IWP
``viirs_jrr_cloud_ncomp``  ``VIIRS-JRR-CloudNCOMP``      Night optical depth, effective radius, LWP/IWP
=========================  ============================  ===========================================

One granule is 48 scans of 16 detectors by 3200 samples at 750 m (768 x 3200, ~85 s), one row
along ``granule`` with the swath on ``(y, x)``; see
:class:`~planetary_datasets.providers.polar._jpss.JpssProductProvider`. Every swath field is
one granule per chunk. Values keep the packing of the source netCDF (``int8`` flags stay
``int8``, floats stay ``float32``).

Latitude and longitude of the 750 m grid are identical in every product of a granule, so
they are stored once, in ``viirs_jrr_cloud_mask``; the other groups join to it on the
granule id (cloud height keeps its own parallax-corrected ``latitude_pc``/``longitude_pc``).
The bit-packed duplicates of the flags (``CloudMaskPacked``, ``CloudTypePacked``) and the
four-channel clear-sky radiative-transfer cube (``ClrSkyOBS_RTM``) are not copied.

Licence: NOAA data disseminated through NODD are open to the public and can be used as
desired; attribution to NOAA is requested for unaltered data and endorsement may not be
implied (https://registry.opendata.aws/noaa-jpss/).
"""

from __future__ import annotations

from typing import Dict, Tuple

import pandas as pd
import xarray as xr
import zarr

from planetary_datasets.providers.polar._jpss import (
    nde_granule_end,
    nde_granule_key,
    nde_granule_start,
)
from planetary_datasets.providers.polar.jpss_atms_l2 import JpssNdeL2Provider

#: 48 scans of 16 detectors, 3200 samples.
GRANULE_SHAPE: Dict[str, int] = {"y": 768, "x": 3200}

#: Source dimensions of the swath.
DIM_RENAMES: Dict[str, str] = {"Rows": "y", "Columns": "x"}

#: Spacecraft codes JRR file names use, by spacecraft. NOAA-20 files are ``j01`` in some
#: products and ``n20`` in others, Suomi-NPP ``npp`` or ``snpp``.
JRR_SPACECRAFT: Dict[str, Tuple[str, ...]] = {
    "n20": ("j01", "n20"),
    "n21": ("j02", "n21"),
    "snpp": ("npp", "snpp"),
}

#: Bit-packed copies of fields stored unpacked, and the clear-sky RTM cube.
PACKED_DUPLICATES = ("CloudMaskPacked", "CloudTypePacked", "ClrSkyOBS_RTM")
#: Per-granule statistics over the four RTM channels.
RTM_STATS = tuple(
    f"{stat}{sky}SkyOBS_RTM" for stat in ("Min", "Max", "Mean", "StdDev") for sky in ("Clr", "All")
)
GEOLOCATION = ("Latitude", "Longitude")


class JpssViirsJrrProvider(JpssNdeL2Provider):
    """A VIIRS JRR level 2 cloud product on the 768 x 3200 swath granule grid.

    Subclasses set :attr:`product`, :attr:`group` and :attr:`name`; only the cloud mask
    keeps latitude and longitude (:attr:`keeps_geolocation`).
    """

    instrument = "VIIRS"
    granule_chunk = 1
    granule_shape = GRANULE_SHAPE
    dim_renames = DIM_RENAMES
    keeps_geolocation = False
    #: Float fields are rounded to 10 mantissa bits (one part in ~1e3, finer than the
    #: retrievals' own height and temperature errors), probabilities, uncertainties and
    #: errors to 8; latitude and longitude are kept exactly. A day of the whole
    #: constellation is ~100 GB per product at 16 bits and about a third of that at these.
    keepbits = 10
    keepbits_exact = ("latitude", "longitude")
    coarse_keepbits = 8
    coarse_fields = ("Prob", "Uncert", "Error", "Cost", "SC_Cld", "Conv_Cld")
    #: Width of one fetch-process-write step within the hour. A granule is ~0.7 GB while it
    #: is processed, and an hour of three spacecraft holds ~126 of them.
    sub_window = pd.Timedelta(6, "min")
    #: Granules per chunk of the per-granule time, platform and statistic fields.
    index_chunk = 256
    #: zstd level of the stored chunks; the shared default (9) made compression the slowest
    #: step of the backfill, and level 1 is several times faster for a few percent more bytes.
    #: Fixed when a group is created; appends keep the stored codec.
    clevel = 1
    #: Source variables left out: packed duplicates and the RTM cube and statistics.
    drop_variables = (*PACKED_DUPLICATES, *RTM_STATS)

    key_of = staticmethod(nde_granule_key)
    start_of = staticmethod(nde_granule_start)
    end_of = staticmethod(nde_granule_end)

    def __init__(self, *args, **kwargs):
        """Build the provider; the geolocation is read only where it is kept."""
        super().__init__(*args, **kwargs)
        if not self.keeps_geolocation:
            self.drop_variables = (*self.drop_variables, *GEOLOCATION)

    @staticmethod
    def satellite_of(filename: str) -> str:
        """Spacecraft (``n20``, ``n21``, ``snpp``) of a JRR granule filename."""
        code = nde_granule_key(filename)[0]
        for satellite, codes in JRR_SPACECRAFT.items():
            if code in codes:
                return satellite
        raise ValueError(f"unknown JPSS spacecraft code {code!r} in {filename}")

    def run_partition(self, it: pd.Timestamp, check_present: bool = True) -> bool:
        """Run the hour in :attr:`sub_window` steps, so only a few granules are in memory.

        Each step is fetched, processed and committed on its own; a step whose granules
        are already stored is skipped, so an interrupted hour resumes where it stopped.
        Returns True if any step wrote.
        """
        if check_present and not self.missing_timesteps(pd.DatetimeIndex([it])):
            return False
        hour = pd.Timestamp(it)
        wrote = False
        self.window = self.sub_window
        try:
            for k in range(int(pd.Timedelta(1, "h") / self.sub_window)):
                wrote |= super().run_partition(hour + k * self.sub_window, check_present=True)
        finally:
            self.window = pd.Timedelta(1, "h")
        return wrote

    def read_granule(self, path: str) -> xr.Dataset:
        """Load a granule with its integer fields left as integers.

        Decoding a flag field with a fill value turns ``int8`` into ``float32``, four times
        the memory, and the 3-D flag stacks (up to 14 layers) made an hour of three
        spacecraft over 80 GB. The integers stay raw here, the fill value moves to the
        variable's encoding so :func:`~planetary_datasets.providers.polar.jpss_atms_l2.source_packing`
        still sees it, and floats are decoded as usual.
        """
        with xr.open_dataset(
            path,
            mask_and_scale=False,
            decode_times=False,
            decode_timedelta=False,
            drop_variables=self.drop_variables,
        ) as src:
            ds = src.load()
        variables = {}
        for name, var in ds.variables.items():
            fill = var.attrs.get("_FillValue")
            if (
                var.dtype.kind in "iu"
                and fill is not None
                and not {"scale_factor", "add_offset"} & set(var.attrs)
            ):
                attrs = {k: v for k, v in var.attrs.items() if k != "_FillValue"}
                raw = xr.Variable(var.dims, var.values, attrs)
                raw.encoding = {"dtype": var.dtype, "_FillValue": fill}
                variables[str(name)] = raw
            else:
                variables[str(name)] = xr.conventions.decode_cf_variable(
                    str(name), var, decode_times=False, decode_timedelta=False
                )
        return xr.Dataset(variables, attrs=ds.attrs)

    def keepbits_for(self, variable: str) -> int | None:
        """:attr:`keepbits`, or :attr:`coarse_keepbits` for probabilities and errors."""
        bits = super().keepbits_for(variable)
        if bits is not None and any(p in variable for p in self.coarse_fields):
            return self.coarse_keepbits
        return bits

    def encoding_for(self, ds):
        """One granule per chunk for swath fields, :attr:`index_chunk` for the rest."""
        out = super().encoding_for(ds)
        for name, var in ds.data_vars.items():
            if self.append_dim not in var.dims:
                continue
            rest = tuple(var.sizes[d] for d in var.dims if d != self.append_dim)
            first = 1 if var.ndim > 1 else self.index_chunk
            out[str(name)] = {
                **out.get(str(name), {}),
                "chunks": (first, *rest),
                "compressors": zarr.codecs.BloscCodec(
                    cname="zstd", clevel=self.clevel, shuffle="bitshuffle"
                ),
            }
        return out


class JpssViirsJrrCloudMaskProvider(JpssViirsJrrProvider):
    """Enterprise cloud mask, with the swath's latitude and longitude."""

    name = "jpss_viirs_jrr_cloud_mask"
    group = "viirs_jrr_cloud_mask"
    product = "VIIRS-JRR-CloudMask"
    keeps_geolocation = True


class JpssViirsJrrCloudPhaseProvider(JpssViirsJrrProvider):
    """Cloud phase and cloud type."""

    name = "jpss_viirs_jrr_cloud_phase"
    group = "viirs_jrr_cloud_phase"
    product = "VIIRS-JRR-CloudPhase"


class JpssViirsJrrCloudHeightProvider(JpssViirsJrrProvider):
    """ACHA cloud top height, pressure and temperature."""

    name = "jpss_viirs_jrr_cloud_height"
    group = "viirs_jrr_cloud_height"
    product = "VIIRS-JRR-CloudHeight"


class JpssViirsJrrCloudBaseProvider(JpssViirsJrrProvider):
    """Cloud base height and pressure."""

    name = "jpss_viirs_jrr_cloud_base"
    group = "viirs_jrr_cloud_base"
    product = "VIIRS-JRR-CloudBase"


class JpssViirsJrrCloudLayersProvider(JpssViirsJrrProvider):
    """Cloud cover layers."""

    name = "jpss_viirs_jrr_cloud_layers"
    group = "viirs_jrr_cloud_layers"
    product = "VIIRS-JRR-CloudCoverLayers"


class JpssViirsJrrCloudDcompProvider(JpssViirsJrrProvider):
    """Daytime cloud optical properties (DCOMP)."""

    name = "jpss_viirs_jrr_cloud_dcomp"
    group = "viirs_jrr_cloud_dcomp"
    product = "VIIRS-JRR-CloudDCOMP"


class JpssViirsJrrCloudNcompProvider(JpssViirsJrrProvider):
    """Night cloud optical properties (NCOMP)."""

    name = "jpss_viirs_jrr_cloud_ncomp"
    group = "viirs_jrr_cloud_ncomp"
    product = "VIIRS-JRR-CloudNCOMP"


JRR_PROVIDERS = (
    JpssViirsJrrCloudMaskProvider,
    JpssViirsJrrCloudPhaseProvider,
    JpssViirsJrrCloudHeightProvider,
    JpssViirsJrrCloudBaseProvider,
    JpssViirsJrrCloudLayersProvider,
    JpssViirsJrrCloudDcompProvider,
    JpssViirsJrrCloudNcompProvider,
)

__all__ = [
    "GRANULE_SHAPE",
    "JRR_PROVIDERS",
    *(cls.__name__ for cls in JRR_PROVIDERS),
    "JpssViirsJrrProvider",
]
