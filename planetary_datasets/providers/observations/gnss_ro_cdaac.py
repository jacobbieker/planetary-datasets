"""GNSS radio-occultation profiles from the UCAR CDAAC, appended to the ``gnss_ro_v2`` store.

The AWS Earth Radio Occultation archive behind :mod:`gnss_ro` stopped at 2025-07-29. The
UCAR COSMIC Data Analysis and Archive Center keeps publishing, over open HTTPS with no
login: one ``atmPrf`` tarball per day and product, each holding one NetCDF file per
occultation (Abel-retrieved refractivity, dry pressure and ionosphere-corrected bending
angle).

Products read (``https://data.cosmic.ucar.edu/gnss-ro/``):

- ``cosmic2/nrt/level2``: COSMIC-2, about 1.7 GB and 4,800 profiles a day, within hours.
- ``planetiq/noaa/nrt/level2``: PlanetiQ (NOAA data buy), the same layout. The 2024-09-18 to
  2025-09-18 delivery has artificial noise added by PlanetiQ (see the CDAAC README). Profiles
  stay as published, but every PlanetiQ profile in that window is flagged in its own
  ``data_use_license`` value and the window is in the dataset attributes
  (:data:`PLANETIQ_NOISY`).
- ``metopb|metopc/postProc/level2``: Metop-B and C GRAS reprocessed by CDAAC, small (about
  30 MB a day) and months behind real time. Because a day's Metop profiles arrive long after
  the same day's COSMIC-2 profiles, and the point store's time axis may only grow forward, they
  go to their own store, ``bkr/obs/gnss_ro_metop_v2.icechunk`` (:class:`GnssRoCdaacMetopProvider`).
  :func:`refresh_metop` appends days in order and stops at the first day whose Metop-B and
  Metop-C tarballs are not both published yet (a day older than :data:`STALE_DAYS` is taken
  with what exists), so no day is skipped and none is written twice. The products ingested
  per day are kept in the store attribute ``products_by_day``. The first 14 days (2025-07-30
  to 2025-08-12) were written to ``gnss_ro_v2`` before this split and are in both stores.

Rows are written in the column layout of :class:`GnssRoProvider`, so they append to the same
store. Columns the CDAAC file does not carry (geopotential, optimized bending angle) are NaN,
as they already are for the AWS COSMIC-2 rows. ``setting`` comes from the file's ``irs`` flag
(1 setting, -1 rising; checked against 4,575 AWS profiles of 2025-05-02, no mismatch).
Times are whole seconds (the file's second is floored), the precision of the AWS rows and of
the store's seconds-since-1970 time array; a fractional time would be re-encoded as
nanoseconds into that array.
As in the AWS layout the bending-angle arrays are stored in the file's top-down order against
the bottom-up altitude, so the pair at one ``level_index`` is not at the same height;
``impact_parameter - radius_of_curvature - geoid_undulation`` is the bending angle's height.

Licence: UCAR data repositories are CC BY 4.0
(https://www.ucar.edu/terms-of-use/data): "a license to use such material, unless otherwise
stated, subject to the terms and conditions of the Creative Commons Attribution 4.0
International license"; the recommended citation must be used (:data:`CITATION`). No
non-commercial or research-only clause.
"""

from __future__ import annotations

import pathlib
import re
import tarfile

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.common.download import download_ranged, url_status
from planetary_datasets.providers.observations.gnss_ro import (
    GnssRoProvider,
    profiles_to_dataset,
    thin_levels,
)

ROOT = "https://data.cosmic.ucar.edu/gnss-ro"
#: Product path, tarball tag and mission name.
PRODUCTS = {
    "cosmic2_nrt": ("cosmic2/nrt/level2", "nrt", "cosmic2"),
    "planetiq_nrt": ("planetiq/noaa/nrt/level2", "nrt", "planetiq"),
    "metopb_postproc": ("metopb/postProc/level2", "postProc", "metop"),
    "metopc_postproc": ("metopc/postProc/level2", "postProc", "metop"),
}
NRT_PRODUCTS = ("cosmic2_nrt", "planetiq_nrt")
METOP_PRODUCTS = ("metopb_postproc", "metopc_postproc")
#: PlanetiQ delivery with artificial noise added (CDAAC README), flagged per profile.
PLANETIQ_NOISY = (pd.Timestamp("2024-09-18"), pd.Timestamp("2025-09-18"))
#: A Metop day older than this many days is taken with the products that exist.
STALE_DAYS = 120
METOP_STORE_PREFIX = "bkr/obs/gnss_ro_metop_v2.icechunk"
#: First day the AWS archive no longer covers.
START = pd.Timestamp("2025-07-30")
CITATION = (
    "GNSS radio occultation level 2 atmPrf profiles from the UCAR COSMIC Data Analysis and "
    "Archive Center (CDAAC), https://data.cosmic.ucar.edu/gnss-ro/ (COSMIC-2, doi:10.5067/"
    "XWYNF9VAP6TE; PlanetiQ and Metop GRAS as processed by CDAAC). CC BY 4.0, "
    "https://www.ucar.edu/terms-of-use/data."
)
LICENSE = "CC BY 4.0 (https://www.ucar.edu/terms-of-use/data)"
_STAMP = re.compile(r"^(?P<rx>[A-Z0-9]{4})\.\d{4}\.\d{3}\.\d\d\.\d\d\.(?P<tx>\w+)$")
_COSMIC2 = re.compile(r"^C2E(\d)$")
_METOP = re.compile(r"^MTP([ABC])$")
KM = 1000.0
#: Store attribute mapping each ingested day to the products it holds.
LEDGER_ATTR = "products_by_day"
#: Store attribute listing days passed over because CDAAC never published them.
SKIPS_ATTR = "never_published"


NOISE_NOTE = "; PlanetiQ profile of the 2024-09-18..2025-09-18 delivery with artificial noise added"


def _noisy(time: pd.Timestamp) -> bool:
    return PLANETIQ_NOISY[0] <= time < PLANETIQ_NOISY[1]


def receiver_of(stamp: str, mission: str) -> tuple[str, str]:
    """``(receiver, transmitter)`` for a CDAAC file stamp such as ``C2E1.2026.361.00.00.E27``.

    COSMIC-2 (``C2E1``) and Metop (``MTPB``) receivers get the names the AWS rows use
    (``cosmic2e1``, ``metopb``); any other receiver code (PlanetiQ's ``GN04``, ``YM08``) is
    the lower-cased code behind the mission name.
    """
    found = _STAMP.match(stamp)
    if not found:
        raise ValueError(f"unrecognised CDAAC file stamp {stamp!r}")
    code = found["rx"]
    for pattern, name in ((_COSMIC2, "cosmic2e"), (_METOP, "metop")):
        hit = pattern.match(code)
        if hit:
            return f"{name}{hit[1].lower()}", found["tx"]
    return f"{mission}{code.lower()}", found["tx"]


def read_cdaac_profile(raw: bytes, spacing_m: float, tag: str, mission: str) -> dict | None:
    """Decode one ``atmPrf`` NetCDF profile into the thinned column arrays of the level table.

    Args:
        raw: The NetCDF file contents.
        spacing_m: Altitude spacing of the retained levels in metres, 0 for all.
        tag: ``nrt`` or ``postProc``, written into ``profile_id``.
        mission: Mission name of the product (``cosmic2``, ``planetiq``, ``metop``).

    Returns:
        The dict :func:`profiles_to_dataset` takes, or None when no level has an altitude.
    """
    import netCDF4

    def column(nc, name: str, scale: float = 1.0, dtype: str = "float32") -> np.ndarray:
        return np.ma.filled(nc[name][:].astype("float64") * scale, np.nan).astype(dtype)

    with netCDF4.Dataset("profile.nc", memory=raw) as nc:
        stamp = str(nc.getncattr("fileStamp"))
        receiver, transmitter = receiver_of(stamp, mission)
        altitude = column(nc, "MSL_alt", KM, "float64")[::-1]
        keep = np.flatnonzero(np.isfinite(altitude))
        keep = keep[thin_levels(altitude[keep], spacing_m)]
        if keep.size == 0:
            return None
        radius = float(nc.getncattr("rfict")) * KM
        undulation = float(nc.getncattr("rgeoid")) * KM
        impact = column(nc, "Impact_height", KM, "float64") + radius + undulation
        nan = np.full(keep.size, np.nan, dtype="float32")
        out = {
            "altitude": altitude[keep].astype("float32"),
            "geopotential": nan,
            "latitude": column(nc, "Lat")[::-1][keep],
            "longitude": column(nc, "Lon")[::-1][keep],
            "refractivity": column(nc, "Ref")[::-1][keep],
            "dry_pressure": column(nc, "Pres", 100.0)[::-1][keep],
            "quality": nan,
            "impact_parameter": impact[keep],
            "bending_angle": column(nc, "Bend_ang", dtype="float64")[keep],
            "optimized_bending_angle": np.full(keep.size, np.nan),
            "bending_angle_uncertainty": column(nc, "Bend_ang_stdv", dtype="float64")[keep],
        }
        stamp_time = pd.Timestamp(
            year=int(nc.getncattr("year")),
            month=int(nc.getncattr("month")),
            day=int(nc.getncattr("day")),
            hour=int(nc.getncattr("hour")),
            minute=int(nc.getncattr("minute")),
        ) + pd.Timedelta(np.floor(float(nc.getncattr("second"))), unit="s")
        meta = {
            "mission": mission,
            "receiver": receiver,
            "transmitter": transmitter,
            "processing_center": "ucar",
            "data_use_license": LICENSE
            + (NOISE_NOTE if mission == "planetiq" and _noisy(stamp_time) else ""),
            "profile_id": f"cdaac_{mission}_ucar_{tag}_{stamp}",
            "setting": 1 if int(nc.getncattr("irs")) == 1 else 0,
            "reference_latitude": float(nc.getncattr("lat")),
            "reference_longitude": float(nc.getncattr("lon")),
            "radius_of_curvature": radius,
            "geoid_undulation": undulation,
        }
    return {"time": stamp_time, "columns": out, "meta": meta}


def iter_tarball(path: pathlib.Path, spacing_m: float, tag: str, mission: str):
    """Decode every profile of one gzip tarball, skipping members with no usable level."""
    with tarfile.open(path, "r:gz") as tar:
        for member in tar:
            if not member.isfile():
                continue
            raw = tar.extractfile(member).read()
            try:
                profile = read_cdaac_profile(raw, spacing_m, tag, mission)
            except (OSError, KeyError, ValueError, AttributeError) as exc:
                raise RuntimeError(f"cannot decode {member.name} in {path.name}: {exc}") from exc
            if profile:
                yield profile


class GnssRoCdaacProvider(GnssRoProvider):
    """Daily CDAAC radio-occultation profiles, appended to ``bkr/obs/gnss_ro_v2.icechunk``."""

    name = "gnss-ro-cdaac"
    #: Product keys of :data:`PRODUCTS` read by default.
    products: tuple[str, ...] = NRT_PRODUCTS
    #: Parallel range requests per tarball. CDAAC serves about 250 kB/s per connection, so 32
    #: connections of 8 MiB pieces (:attr:`piece_size`) bring a 1.7 GB day in about a minute.
    connections = 32
    #: Bytes per range request.
    piece_size = 8 << 20

    @staticmethod
    def tarball_url(product: str, day: pd.Timestamp) -> str:
        """URL of the day's ``atmPrf`` tarball of ``product``."""
        path, tag, _ = PRODUCTS[product]
        doy = f"{day.dayofyear:03d}"
        return f"{ROOT}/{path}/{day.year}/{doy}/atmPrf_{tag}_{day.year}_{doy}.tar.gz"

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> list[str]:
        """The tarball URLs CDAAC has for the day (HTTP 200), nothing before :data:`START`."""
        start, _ = self.partition_bounds(it)
        if start < START:
            return []
        urls = []
        for product in self.products:
            url = self.tarball_url(product, start)
            status = url_status(url)
            if status == 200:
                urls.append(url)
            elif status not in (404, 410):
                # 404/410 mean the day is not published (yet); anything else, 403 included,
                # is an access problem that must not look like a missing day.
                raise RuntimeError(f"{self.name}: HTTP {status} for {url}")
        return urls

    def process(
        self,
        input_files: list[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Download each tarball by ranges, decode its profiles and clip them to the day."""
        start, end = self.partition_bounds(it)
        scratch = pathlib.Path(temp_dir) if temp_dir else self.local_dir("gnss_ro_cdaac")
        profiles = []
        missions = {self.tarball_url(p, start): PRODUCTS[p] for p in self.products}
        for url in input_files:
            _, tag, mission = missions[url]
            dest = scratch / pathlib.PurePosixPath(url).name
            got = download_ranged(
                url, dest, connections=self.connections, piece_size=self.piece_size, overwrite=True
            )
            if got is None:
                raise RuntimeError(f"{self.name}: {url} listed but not downloadable")
            try:
                profiles.extend(iter_tarball(dest, self.level_spacing_m, tag, mission))
            finally:
                dest.unlink(missing_ok=True)
            logger.info(f"{self.name}: {url.rsplit('/', 1)[-1]} -> {len(profiles)} profiles so far")
        seen: set[str] = set()
        in_window = []
        for profile in profiles:
            pid = profile["meta"]["profile_id"]
            if start <= profile["time"] < end and pid not in seen:
                seen.add(pid)
                in_window.append(profile)
        if not in_window:
            raise ValueError(f"no radio-occultation profiles in {start} .. {end}")
        ds = profiles_to_dataset(in_window)
        ds.attrs.update(
            source="UCAR CDAAC https://data.cosmic.ucar.edu/gnss-ro/ (level 2 atmPrf)",
            source_url="https://data.cosmic.ucar.edu/gnss-ro/",
            attribution=CITATION,
            data_use_license=LICENSE,
            planetiq_noisy_window=(f"{PLANETIQ_NOISY[0]:%Y-%m-%d}/{PLANETIQ_NOISY[1]:%Y-%m-%d}"),
            planetiq_noisy_note=(
                "PlanetiQ profiles in this window have artificial noise added by PlanetiQ "
                "(CDAAC README); each is flagged in its own data_use_license value"
            ),
        )
        self.products_written = [
            p for p in self.products if self.tarball_url(p, start) in input_files
        ]
        return ds.chunk({"time": ds.sizes["time"]})

    def write_to_icechunk(self, repo, processed: xr.Dataset) -> bool:
        """Append the day, then record the products it holds in ``products_by_day``."""
        import zarr

        before = _ledger(repo)  # a write replaces the store attributes, so read them first
        skips = _skips(repo)
        written = super().write_to_icechunk(repo, processed)
        if written:
            day = pd.Timestamp(processed["time"].values.min()).normalize().strftime("%Y-%m-%d")
            session = repo.writable_session("main")
            root = zarr.open_group(session.store, mode="r+")
            ledger = dict(before)
            ledger[day] = sorted({*ledger.get(day, []), *self.products_written})
            root.attrs[LEDGER_ATTR] = ledger
            if skips:
                root.attrs[SKIPS_ATTR] = skips
            session.commit(f"{self.name}: products ingested on {day}: {ledger[day]}")
        return written


class GnssRoCdaacMetopProvider(GnssRoCdaacProvider):
    """Metop-B and C reprocessed profiles, in ``bkr/obs/gnss_ro_metop_v2.icechunk``."""

    name = "gnss-ro-cdaac-metop"
    store_prefix = METOP_STORE_PREFIX
    products = METOP_PRODUCTS

    def statuses(self, day: pd.Timestamp) -> dict[str, int | None]:
        """HTTP status of each Metop product's tarball for ``day`` (None: no answer)."""
        return {p: url_status(self.tarball_url(p, day)) for p in self.products}

    def complete(
        self,
        day: pd.Timestamp,
        statuses: dict[str, int | None] | None = None,
        today: pd.Timestamp | None = None,
    ) -> bool:
        """Whether the day's Metop products are all published (or the day is stale).

        Raises:
            RuntimeError: A status other than 200, 404 or 410 (an access or server problem).
        """
        today = today or pd.Timestamp.now().normalize()
        statuses = statuses or self.statuses(day)
        _check_statuses(statuses)
        have = [status == 200 for status in statuses.values()]
        return all(have) or (any(have) and (today - day).days > STALE_DAYS)

    def never_published(
        self,
        day: pd.Timestamp,
        statuses: dict[str, int | None] | None = None,
        today: pd.Timestamp | None = None,
    ) -> bool:
        """Whether every product answers 404 or 410 for a day old enough that none is coming.

        CDAAC has gaps (for example 2025-09-30); those days are passed over, not waited for.
        Any other status (403, 429, a 5xx, no answer) is not a gap: it raises, so a day is
        never passed over because of an access or server problem.

        Raises:
            RuntimeError: A status other than 200, 404 or 410.
        """
        today = today or pd.Timestamp.now().normalize()
        if (today - day).days <= STALE_DAYS:
            return False
        statuses = statuses or self.statuses(day)
        _check_statuses(statuses)
        return all(status in (404, 410) for status in statuses.values())


def _check_statuses(statuses: dict) -> None:
    for product, status in statuses.items():
        if status not in (200, 404, 410):
            raise RuntimeError(f"HTTP {status} for {product}: not a published or missing day")


def refresh_metop(end: pd.Timestamp, provider: GnssRoCdaacMetopProvider | None = None) -> list:
    """Append Metop days in order up to ``end``; stop at the first day not published yet.

    The next day is the one after the store's last ingested or recorded-as-never-published
    day (or :data:`START`), so no day is silently skipped and none is written twice. A day
    older than :data:`STALE_DAYS` on which every Metop product answers 404 or 410 is passed
    over and recorded, with the statuses and the check time, in the store attribute
    ``never_published``. Returns the days written.
    """
    provider = provider or GnssRoCdaacMetopProvider()
    written = []
    last = _last_day(provider)
    day = START if last is None else last + pd.Timedelta(days=1)
    while day <= pd.Timestamp(end).normalize():
        statuses = provider.statuses(day)
        if provider.never_published(day, statuses):
            _record_skip(provider, day, statuses)
            logger.warning(f"{provider.name}: {day:%Y-%m-%d} has no Metop tarball ({statuses})")
            day += pd.Timedelta(days=1)
            continue
        if not provider.complete(day, statuses):
            logger.info(f"{provider.name}: {day:%Y-%m-%d} not complete yet; stopping")
            break
        if provider.run_partition(day, check_present=False):
            written.append(day)
        day += pd.Timedelta(days=1)
    return written


def _skips(repo) -> dict:
    """The ``never_published`` store attribute (empty for a store without it)."""
    import zarr
    from zarr.errors import GroupNotFoundError

    try:
        root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except GroupNotFoundError:
        return {}
    return dict(root.attrs.get(SKIPS_ATTR, {}))


def _record_skip(provider, day: pd.Timestamp, statuses: dict) -> None:
    import zarr

    repo = provider.get_icechunk_repo()
    skips = _skips(repo)
    skips[f"{day:%Y-%m-%d}"] = {
        "statuses": statuses,
        "checked": pd.Timestamp.now("UTC").strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    session = repo.writable_session("main")
    zarr.open_group(session.store, mode="a").attrs[SKIPS_ATTR] = skips
    session.commit(f"{provider.name}: {day:%Y-%m-%d} never published ({statuses})")


def _ledger(repo) -> dict:
    """The ``products_by_day`` store attribute (empty for a store without it)."""
    import zarr
    from zarr.errors import GroupNotFoundError

    try:
        root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except GroupNotFoundError:
        return {}
    return dict(root.attrs.get(LEDGER_ATTR, {}))


def _last_day(provider: GnssRoCdaacProvider) -> pd.Timestamp | None:
    repo = provider.get_icechunk_repo()
    days = [*_ledger(repo), *_skips(repo)]
    return pd.Timestamp(max(days)) if days else None


__all__ = [
    "GnssRoCdaacProvider",
    "GnssRoCdaacMetopProvider",
    "refresh_metop",
    "read_cdaac_profile",
    "receiver_of",
    "iter_tarball",
]


def main(argv=None) -> None:
    """Command line: ``START END`` appends NRT days; ``--metop END`` refreshes the Metop store."""
    import argparse

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("start", nargs="?")
    parser.add_argument("end")
    parser.add_argument("--metop", action="store_true", help="refresh the Metop store up to END")
    args = parser.parse_args(argv)
    if args.metop:
        days = refresh_metop(pd.Timestamp(args.end))
        logger.info(f"gnss-ro-cdaac-metop: {len(days)} day(s) appended")
        return
    provider = GnssRoCdaacProvider()
    for day in pd.date_range(args.start, args.end):
        logger.info(f"{day:%Y-%m-%d}: {'written' if provider.run_partition(day) else 'nothing'}")


if __name__ == "__main__":
    main()
