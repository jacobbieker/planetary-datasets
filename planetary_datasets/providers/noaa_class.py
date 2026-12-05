"""Generic provider for data ordered from NOAA CLASS.

A subclass names the CLASS product family, the search criteria and the order options,
and implements :meth:`~planetary_datasets.base.BaseProvider.process`. Fetching one
partition then:

1. searches the family over the partition's window (no account needed);
2. drops granules already in the store, judged by :meth:`NoaaClassProvider.stored_time`;
3. orders the rest — or picks up the order a previous attempt at the partition placed,
   recorded in an :class:`~planetary_datasets.common.noaa_class.OrderLedger`;
4. waits for the order, downloads its files and returns their paths.

CLASS orders take minutes to hours, so a partition spends most of its time in step 4.
"""

from __future__ import annotations

import pathlib
from typing import ClassVar, Dict, List, Mapping, Optional, Sequence

import numpy as np
import pandas as pd
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common.download import download_many
from planetary_datasets.common.noaa_class import ClassClient, ClassError, Granule, OrderLedger
from planetary_datasets.common.store import existing_times


class NoaaClassProvider(BaseProvider):
    """Base class for providers that order their inputs from NOAA CLASS."""

    #: CLASS product family, e.g. ``GVAR_IMG``.
    datatype_family: ClassVar[str]

    #: Length of one partition; the search covers ``[it, it + partition_length)``.
    partition_length: ClassVar[pd.Timedelta] = pd.Timedelta(days=1)

    #: Two times closer than this are the same granule when checking the store.
    stored_tolerance: ClassVar[pd.Timedelta] = pd.Timedelta(minutes=5)

    #: How long a partition waits for its order, and how often it checks.
    order_timeout: ClassVar[float] = 6 * 3600
    order_poll: ClassVar[float] = 300

    #: Parallel downloads of an order's files.
    download_workers: ClassVar[int] = 4

    def search_criteria(self) -> Dict[str, Sequence[str]]:
        """The family's advanced-search fields, by CLASS's label."""
        return {}

    def order_options(self) -> Mapping[str, object]:
        """Per-item output options for the shopping cart (format, resolution, ...)."""
        return {}

    def wanted(self, granule: Granule) -> bool:
        """Whether a search result belongs in this provider's store."""
        return True

    def stored_time(self, granule: Granule) -> pd.Timestamp:
        """The append-axis value ``granule`` is stored under."""
        return pd.Timestamp(granule.start)

    def client(self) -> ClassClient:
        """The CLASS session; one per provider instance."""
        if getattr(self, "_client", None) is None:
            self._client = ClassClient.from_config(self.config)
        return self._client

    def ledger(self) -> OrderLedger:
        """Orders already placed for this provider's partitions."""
        return OrderLedger(self.config.data_dir / "noaa_class" / "orders.json")

    def order_tag(self, it: pd.Timestamp) -> str:
        """The ledger key of the order for partition ``it``."""
        return f"{self.datatype_family}:{self.name}:{it.isoformat()}"

    def missing_timesteps(self, desired: pd.DatetimeIndex) -> List[pd.Timestamp]:
        """Partitions in ``desired`` with nothing stored inside their window.

        A partition is a window, not a timestamp: the granules inside it start whenever
        the satellite scanned. A partly stored window is completed by running the
        partition again; :meth:`fetch` orders only what is missing.
        """
        stored = np.sort(
            existing_times(self.get_icechunk_repo(), append_dim=self.append_dim).astype(
                "datetime64[ns]"
            )
        )
        out = []
        for it in desired:
            lo = np.searchsorted(stored, np.datetime64(it, "ns"), side="left")
            hi = np.searchsorted(
                stored, np.datetime64(it + self.partition_length, "ns"), side="left"
            )
            if hi == lo:
                out.append(it)
        return out

    def granules(self, it: pd.Timestamp) -> List[Granule]:
        """This partition's granules not yet in the store."""
        start = it.to_pydatetime()
        end = (it + self.partition_length - pd.Timedelta(seconds=1)).to_pydatetime()
        found = self.client().search(self.datatype_family, start, end, self.search_criteria())
        # A search returns everything overlapping the window; a granule belongs to the
        # partition it starts in, so neighbouring partitions do not both order it.
        found = [g for g in found if start <= g.start <= end and self.wanted(g)]
        stored = np.sort(
            existing_times(self.get_icechunk_repo(), append_dim=self.append_dim).astype(
                "datetime64[ns]"
            )
        )
        tolerance = self.stored_tolerance.to_timedelta64()
        missing = []
        for granule in found:
            t = np.datetime64(self.stored_time(granule), "ns")
            i = np.searchsorted(stored, t)
            near = [stored[j] for j in (i - 1, i) if 0 <= j < len(stored)]
            if not any(abs(s - t) <= tolerance for s in near):
                missing.append(granule)
        return missing

    def fetch(
        self, it: pd.Timestamp, temp_dir: Optional[pathlib.Path] = None, **kwargs
    ) -> List[str]:
        """Order the partition's missing granules and download them.

        Returns the downloaded paths; an empty list when nothing is missing.
        """
        granules = self.granules(it)
        if not granules:
            return []
        client = self.client()
        ledger = self.ledger()
        tag = self.order_tag(it)
        placed = ledger.get(tag)
        wanted_ids = sorted(g.inventory_id for g in granules)
        if placed and set(wanted_ids) <= set(placed["inventory_ids"]):
            order = placed["order"]
            logger.info(f"{self.name}: {it} reuses CLASS order {order}")
        else:
            order = client.place_order(
                self.datatype_family,
                granules,
                self.order_options(),
                comment=f"planetary-datasets {self.name} {it:%Y-%m-%d %H:%M}",
            )
            ledger.put(tag, order, wanted_ids)
        try:
            status = client.wait_for_order(order, timeout=self.order_timeout, poll=self.order_poll)
        except ClassError:
            # A failed order is forgotten so the next attempt orders afresh. A timeout is
            # not: the next attempt waits on the same order.
            ledger.drop(tag)
            raise
        urls = client.order_files(status)
        dest = pathlib.Path(temp_dir or self.config.scratch_dir) / f"class_{order}"
        paths = download_many(urls, dest, workers=self.download_workers)
        if len(paths) != len(urls):
            raise RuntimeError(
                f"{self.name}: downloaded {len(paths)} of {len(urls)} file(s) of order {order}"
            )
        return [str(p) for p in paths]
