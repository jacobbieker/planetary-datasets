"""MetOp MHS microwave humidity sounder orbits from the EUMETSAT Data Store.

Tailored to netCDF like AMSU-A, and padded like ASCAT: orbits vary in length, so each is
padded to the along-track length the store was created with.
"""

from __future__ import annotations

import xarray as xr

from planetary_datasets.common.store import holds_data
from planetary_datasets.providers.polar.metop_ascat import MetopAscatProvider


class MetopMhsProvider(MetopAscatProvider):
    """MHS level 1B brightness temperatures for the MetOp series."""

    name = "metop_mhs"
    store_prefix = "bkr/polar/metop_mhs.icechunk"
    collection_id = "EO:EUM:DAT:METOP:MHSL1"
    epct_product = "MHSL1"

    #: Orbits per chunk when a store is created. The first archive used 100, so a read of a
    #: few orbits decoded several hundred megabytes per variable; see
    #: ``planetary_datasets.common.rechunk_granules``. A store that exists keeps its own.
    granules_per_chunk = 4

    def align_to_store(self, repo, ds: xr.Dataset) -> xr.Dataset:
        """Chunk a first write by :attr:`granules_per_chunk`; appends follow the store."""
        aligned = super().align_to_store(repo, ds)
        if self.append_dim in aligned.dims and not holds_data(repo, self.group):
            return aligned.chunk({self.append_dim: self.granules_per_chunk})
        return aligned
