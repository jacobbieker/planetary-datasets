"""GPM/TRMM CORRA combined radar-radiometer precipitation retrievals.

CORRA (the Combined Radar-Radiometer Algorithm) fuses the precipitation radar and the
microwave imager on the same platform into a single level-2 swath retrieval. Two products
cover the full record:

``2B-TRMM-CORRA``
    TRMM PR + TMI, 1997-12 to 2015-04. :class:`TRMMCorraProvider`.
``2B-GPM-CORRA``
    GPM DPR + GMI, 2014-03 onwards. :class:`GPMCorraProvider`.

Granules are found and downloaded with the ``gpm`` package, which needs both a NASA PPS
account and a NASA Earthdata account. Those come from ``GPM_PPS_USERNAME`` /
``GPM_PPS_PASSWORD`` and ``EARTHDATA_USERNAME`` / ``EARTHDATA_PASSWORD``; they are applied
to the in-process ``gpm`` configuration rather than written to ``~/.config_gpm_api.yaml``,
so running an ingest never leaves credentials on the host.

A second download path is kept for the case where PPS is unavailable: GES DISC serves the
same granules over HTTPS behind Earthdata Login, which :func:`gesdisc_download` mirrors with
``wget`` and a URS cookie jar.
"""

from __future__ import annotations

import os
import pathlib
import subprocess
from concurrent.futures import ThreadPoolExecutor
from typing import List, Sequence

import numpy as np
import pandas as pd
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common.store import missing_periods
from planetary_datasets.config import Config, get_config
from planetary_datasets.providers import gpm_hdf5

#: GES DISC is the Earthdata mirror of the PPS research archive.
GESDISC_ROOT = "https://gpm1.gesdisc.eosdis.nasa.gov/data"

#: One day, with an explicit unit. ``pd.Timedelta(days=1)`` carries numpy's "generic" unit,
#: which is deprecated in arithmetic against a datetime.
ONE_DAY = pd.Timedelta(1, "D")


def gpm_base_dir(config: Config | None = None) -> pathlib.Path:
    """Directory the ``gpm`` package keeps its local archive in.

    ``gpm`` insists the path ends in ``GPM``, so this is always ``<data_dir>/GPM``.
    """
    cfg = config if config is not None else get_config()
    return pathlib.Path(cfg.data_dir) / "GPM"


def configure_gpm(
    config: Config | None = None,
    base_dir: str | os.PathLike | None = None,
    setup_ges_disc: bool = False,
) -> pathlib.Path:
    """Apply credentials and the archive location to the in-process ``gpm`` configuration.

    Args:
        config: Configuration to read credentials from. Defaults to the process-wide one.
        base_dir: Override the local archive directory. Must end in ``GPM``.
        setup_ges_disc: Also write the ``~/.netrc`` and ``~/.urs_cookies`` entries that
            Earthdata Login needs for GES DISC downloads. Off by default because it writes
            the Earthdata password to the home directory.

    Returns:
        The archive directory, which is created if it does not exist.
    """
    import gpm

    cfg = config if config is not None else get_config()
    pps_username, pps_password = cfg.credentials.require("gpm_pps_username", "gpm_pps_password")
    earthdata_username, earthdata_password = cfg.credentials.require(
        "earthdata_username", "earthdata_password"
    )

    directory = pathlib.Path(base_dir) if base_dir is not None else gpm_base_dir(cfg)
    directory.mkdir(parents=True, exist_ok=True)

    gpm.config.set(
        {
            "base_dir": str(directory),
            "username_pps": pps_username,
            "password_pps": pps_password,
            "username_earthdata": earthdata_username,
            "password_earthdata": earthdata_password,
        }
    )

    if setup_ges_disc:
        from gpm.configs import set_ges_disc_authentification

        set_ges_disc_authentification(earthdata_username, earthdata_password)

    logger.debug(f"gpm configured against {directory}")
    return directory


def gesdisc_download(
    day: pd.Timestamp,
    dest_dir: str | os.PathLike,
    collection: str = "GPM_L2/GPM_2BCMB.07",
    cookies: str | os.PathLike = "~/.urs_cookies",
    timeout: float | None = None,
) -> pathlib.Path:
    """Mirror one day of a GES DISC collection with ``wget``.

    The fallback for when PPS is down. Earthdata Login redirects to an authentication host
    and back, so the cookie jar has to be both read and written; that is the whole reason
    this shells out to ``wget`` instead of using fsspec.

    Returns the directory the day was mirrored into.
    """
    day = pd.Timestamp(day)
    dest_dir = pathlib.Path(dest_dir)
    dest_dir.mkdir(parents=True, exist_ok=True)
    cookies = pathlib.Path(cookies).expanduser()

    url = f"{GESDISC_ROOT}/{collection}/{day:%Y}/{day.timetuple().tm_yday:03d}/"
    args = [
        "wget",
        "--load-cookies", str(cookies),
        "--save-cookies", str(cookies),
        "--keep-session-cookies",
        "--content-disposition",
        "--recursive",
        "--continue",
        "--no-parent",
        "--no-verbose",
        url,
        "-P", str(dest_dir),
    ]
    logger.info(f"mirroring {url}")
    result = subprocess.run(args, capture_output=True, text=True, timeout=timeout, check=False)
    if result.returncode != 0:
        # wget returns 8 for "server issued an error response", which includes the 404 of a
        # day with no granules. That is a gap, not a failure.
        logger.warning(f"wget exited {result.returncode} for {url}: {result.stderr.strip()[:400]}")
    return dest_dir


class CorraProvider(BaseProvider):
    """One day of CORRA swath retrievals, appended along the granule time axis.

    Subclasses pin :attr:`product` and :attr:`scan_mode`; everything else is shared.
    """

    #: GPM product acronym, see ``gpm.available_products(product_categories="CMB")``.
    product: str
    #: Which of the product's scan modes to read. CORRA files carry more than one.
    scan_mode: str
    #: GES DISC collection used by the fallback download path.
    gesdisc_collection: str
    #: DOI of the GES DISC collection, written to the store attributes.
    doi: str
    #: First and last day the product covers.
    start_date: pd.Timestamp
    end_date: pd.Timestamp | None = None

    #: Top-level HDF5 group holding the scan mode, for the direct GES DISC reader.
    hdf5_group: str
    #: Variables (group-relative HDF5 paths) the direct reader stores. None reads nothing
    #: extra, so every subclass sets it.
    hdf5_variables: tuple[str, ...] = ()
    #: Mantissa bits kept for floats; coordinates stay exact.
    keepbits = 12
    keepbits_exact = ("lat", "lon")

    append_dim = "time"
    partition_freq = "D"

    def __init__(
        self,
        config: Config | None = None,
        variables: Sequence[str] | None = None,
        n_threads: int = 4,
        transfer_tool: str = "CURL",
        version: int | None = None,
        base_dir: str | os.PathLike | None = None,
        backend: str = "auto",
    ):
        """Args beyond the usual: ``backend`` is ``gpm`` (PPS via the gpm package),
        ``gesdisc`` (Earthdata ``~/.netrc`` over HTTPS, read with h5py) or ``auto``, which
        picks ``gpm`` only when PPS credentials are configured."""
        super().__init__(config=config)
        self.backend = backend
        self._session = gpm_hdf5.session()
        self.variables = list(variables) if variables is not None else None
        self.n_threads = n_threads
        self.transfer_tool = transfer_tool
        self.version = version
        self._base_dir = pathlib.Path(base_dir) if base_dir is not None else None

    @property
    def base_dir(self) -> pathlib.Path:
        """Local ``gpm`` archive directory for this provider."""
        return self._base_dir if self._base_dir is not None else gpm_base_dir(self.config)

    def configure(self) -> pathlib.Path:
        """Push credentials and the archive directory into the ``gpm`` configuration."""
        return configure_gpm(self.config, base_dir=self._base_dir)

    def use_gpm_package(self) -> bool:
        """True when granules come through the ``gpm`` package rather than GES DISC."""
        if self.backend == "gpm":
            return True
        if self.backend == "gesdisc":
            return False
        creds = self.config.credentials
        return creds.gpm_pps_username is not None and creds.gpm_pps_password is not None

    def covers(self, it: pd.Timestamp) -> bool:
        """True when the product was flying on the given day."""
        it = pd.Timestamp(it).normalize()
        if it < pd.Timestamp(self.start_date).normalize():
            return False
        return self.end_date is None or it <= pd.Timestamp(self.end_date).normalize()

    def missing_timesteps(self, desired: pd.DatetimeIndex) -> List[pd.Timestamp]:
        """Return the days not yet in the store.

        The store's time axis holds per-granule scan times, so a partition day is never
        literally one of its values. Presence has to be judged a day at a time, otherwise
        every run would re-download and re-append the whole archive.
        """
        missing = missing_periods(
            self.get_icechunk_repo(),
            list(desired),
            unit="D",
            append_dim=self.append_dim,
        )
        return [pd.Timestamp(t) for t in missing]

    def fetch_gesdisc(self, it: pd.Timestamp, temp_dir: pathlib.Path) -> List[str]:
        """Download one day's granules from GES DISC into ``temp_dir``."""
        # One session per provider: it keeps the Earthdata cookies, so only the first file
        # pays for a URS login (URS resets connections that log in once per file).
        sess = self._session
        names = gpm_hdf5.list_granules(sess, self.gesdisc_collection, it)
        # The listing is per day of the orbit's start; an orbit starting the previous day
        # straddles midnight, so the previous day's last granule is read too.
        prev = gpm_hdf5.list_granules(sess, self.gesdisc_collection, it - ONE_DAY)
        files = [(it, n) for n in names] + [(it - ONE_DAY, n) for n in prev[-1:]]

        def get(item):
            day, name = item
            return str(
                gpm_hdf5.download(sess, self.gesdisc_collection, day, name, temp_dir)
            )

        paths = [get(files[0])] if files else []
        with ThreadPoolExecutor(max_workers=self.download_workers) as pool:
            paths += list(pool.map(get, files[1:]))
        logger.info(f"{self.name}: {len(paths)} granule(s) for {it:%Y-%m-%d} from GES DISC")
        return paths

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        it = pd.Timestamp(it).normalize()
        if not self.covers(it):
            logger.debug(f"{self.name}: {it:%Y-%m-%d} is outside the product's lifetime")
            return []

        if not self.use_gpm_package():
            if temp_dir is None:
                raise ValueError("the GES DISC backend needs a temp_dir")
            return self.fetch_gesdisc(it, temp_dir)

        import gpm

        self.configure()
        start = it.to_pydatetime()
        end = (it + ONE_DAY).to_pydatetime()

        download_error: Exception | None = None
        try:
            gpm.download(
                product=self.product,
                product_type="RS",
                start_time=start,
                end_time=end,
                version=self.version,
                n_threads=self.n_threads,
                transfer_tool=self.transfer_tool,
                progress_bar=False,
                check_integrity=True,
                remove_corrupted=True,
                retry=2,
                verbose=False,
            )
        except Exception as exc:  # noqa: BLE001 - granules already on disk may still do
            download_error = exc
            logger.warning(f"{self.name}: download failed for {it:%Y-%m-%d}: {exc}")

        filepaths = gpm.find_files(
            storage="LOCAL",
            product=self.product,
            product_type="RS",
            start_time=start,
            end_time=end,
            version=self.version,
            verbose=False,
        )
        if not filepaths and download_error is not None:
            # An empty result means "no granules that day", which is a normal gap. But if
            # the transfer itself failed there is nothing to distinguish an outage or an
            # expired password from a gap, and a whole backfill would otherwise report
            # success while writing nothing.
            raise RuntimeError(
                f"{self.name}: download failed for {it:%Y-%m-%d} and no granules are on disk"
            ) from download_error

        logger.info(f"{self.name}: {len(filepaths)} granule(s) for {it:%Y-%m-%d}")
        return [str(p) for p in filepaths]

    def open_granule(self, filepath: str) -> xr.Dataset:
        """Open one granule's swath for the configured scan mode."""
        if not self.use_gpm_package():
            return gpm_hdf5.read_group(
                filepath, self.hdf5_group, self.variables or self.hdf5_variables
            )
        import gpm

        return gpm.open_granule_dataset(
            filepath,
            scan_mode=self.scan_mode,
            variables=self.variables,
            decode_cf=True,
            chunks={},
        )

    #: Scans per zarr chunk along ``time``.
    time_chunk = 1024
    #: Concurrent granule downloads from GES DISC.
    download_workers = 4

    def write_to_icechunk(self, repo, processed: xr.Dataset) -> bool:
        """Chunk so an append lines up with the store's chunk grid.

        Days hold an arbitrary number of scans, so a day's first chunk is cut short to
        finish the store's partly filled last chunk and the rest are whole chunks; zarr
        then never has two dask chunks writing one chunk.
        """
        try:
            group = zarr.open_group(repo.readonly_session("main").store, mode="r")
            stored = int(group[self.append_dim].shape[0])
        except Exception:  # noqa: BLE001 - empty store
            stored = 0
        n = processed.sizes[self.append_dim]
        first = min(n, self.time_chunk - stored % self.time_chunk)
        rest = n - first
        sizes = (first,) + (self.time_chunk,) * (rest // self.time_chunk)
        if rest % self.time_chunk:
            sizes += (rest % self.time_chunk,)
        processed = processed.chunk({self.append_dim: sizes})
        # zstd level 3: the default level 9 makes compression the bottleneck of a swath day.
        codec = zarr.codecs.BloscCodec(cname="zstd", clevel=3, shuffle="bitshuffle")
        self.encoding_overrides = {name: {"compressors": codec} for name in processed.data_vars}
        return super().write_to_icechunk(repo, processed)

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        it = pd.Timestamp(it).normalize()
        granules: list[xr.Dataset] = []
        for filepath in sorted(input_files):
            try:
                granules.append(self.open_granule(filepath))
            except Exception as exc:  # noqa: BLE001 - one bad granule must not lose the day
                logger.warning(f"{self.name}: could not open {filepath}: {exc}")

        if not granules:
            raise ValueError(f"{self.name}: no readable granules for {it:%Y-%m-%d}")

        dim = "along_track" if "along_track" in granules[0].dims else "time"
        ds = xr.concat(granules, dim=dim, coords="minimal", compat="override")
        ds = swath_to_time_series(ds, day=it)
        ds.attrs.update(
            {
                "title": self.__doc__.strip().splitlines()[0],
                "source": f"NASA GES DISC {self.gesdisc_collection}",
                "source_url": f"{gpm_hdf5.GESDISC_ROOT}/{self.gesdisc_collection}/",
                "license": (
                    "CC0-1.0. NASA EOSDIS data use policy: unless marked with a use restriction or "
                    "license, data from a NASA-led mission are licensed as Creative Commons Zero (CC0); "
                    "there are no restrictions on use, and users are very strongly urged to cite the data "
                    "(https://www.earthdata.nasa.gov/engage/open-data-services-software-policies/data-use-guidance)"
                ),
                "doi": f"https://doi.org/{self.doi}",
                "attribution": (
                    f"NASA GES DISC, GPM/TRMM missions. Cite DOI {self.doi}; "
                    "see https://disc.gsfc.nasa.gov/data-guidelines"
                ),
                "variable_subset": ", ".join(self.hdf5_variables) or "all",
            }
        )
        return ds


def swath_to_time_series(ds: xr.Dataset, day: pd.Timestamp | None = None) -> xr.Dataset:
    """Turn a level-2 swath into something appendable along ``time``.

    ``time`` is a coordinate on ``along_track`` in the source files. Promoting it to the
    dimension makes the store a continuous, sorted record that new days extend, which is
    what an append-along-time store needs.

    When ``day`` is given the result is clipped to that day: granules straddle midnight, so
    without clipping consecutive partitions would overlap and write the same scans twice.
    """
    if "time" not in ds.coords:
        raise ValueError("swath has no time coordinate to index by")

    if "along_track" in ds.dims and "time" not in ds.dims:
        ds = ds.swap_dims({"along_track": "time"})
    ds = ds.drop_vars("along_track", errors="ignore")

    times = pd.DatetimeIndex(ds["time"].values)
    keep = ~times.isna()
    if day is not None:
        day = pd.Timestamp(day).normalize()
        keep &= (times >= day) & (times < day + ONE_DAY)
    if not keep.any():
        raise ValueError(
            f"swath has no scans inside {day:%Y-%m-%d}"
            if day is not None
            else "swath has no valid times"
        )
    ds = _isel_time(ds, keep)

    if not pd.DatetimeIndex(ds["time"].values).is_monotonic_increasing:
        ds = ds.sortby("time")
    # Consecutive granules can repeat a scan at their shared boundary.
    unique = ~pd.DatetimeIndex(ds["time"].values).duplicated()
    if not unique.all():
        ds = _isel_time(ds, unique)
    return ds


def _isel_time(ds: xr.Dataset, keep: np.ndarray) -> xr.Dataset:
    """Select scans by a boolean mask, as a slice when they are contiguous.

    A slice keeps lazy (dask) data in its original chunks; a fancy index would reshuffle
    them.
    """
    if keep.all():
        return ds
    idx = np.flatnonzero(keep)
    if idx.size and idx[-1] - idx[0] + 1 == idx.size:
        return ds.isel(time=slice(int(idx[0]), int(idx[-1]) + 1))
    return ds.isel(time=idx)


#: Group-relative variables stored for CORRA by the direct reader: the surface retrievals,
#: the precipitation-rate and reflectivity profiles and the simulated brightness
#: temperatures, not the optimal-estimation internals.
CORRA_VARIABLES = (
    "estimSurfPrecipTotRate", "estimSurfPrecipLiqRate", "estimSurfPrecipTotRateSigma",
    "nearSurfPrecipTotRate", "nearSurfPrecipLiqRate", "nearSurfPrecipTotRateSigma",
    "pia", "skinTemperature", "surfaceAirTemperature", "surfaceAirPressure",
    "tenMeterWindSpeed", "sunLocalTime", "lowestEstimateBin", "lowestUnclutteredBin",
    "FLG/ioQuality", "FLG/multiScatCalc", "FLG/estimPrecipInClutter",
    "Input/precipitationFlag", "Input/precipitationType", "Input/surfaceType",
    "Input/snowIceCover", "Input/stormTopAltitude", "Input/zeroDegAltitude",
    "Input/surfaceElevation", "Input/surfaceRangeBin", "Input/localZenithAngle",
    "Input/sigmaZeroMeasured", "Input/piaEffective",
    "OptEst/OEcolumnWaterVapor", "OptEst/OEcolumnCloudLiqWater",
    "OptEst/OEcolumnCloudIceWater", "OptEst/OEestimSurfPrecipTotRate",
    "precipTotRate", "correctedReflectFactor", "simulatedBrightTemp",
)


class GPMCorraProvider(CorraProvider):
    """GPM DPR + GMI combined retrieval, 2014-03 onwards."""

    name = "gpm-corra"
    product = "2B-GPM-CORRA"
    scan_mode = "KuGMI"
    gesdisc_collection = "GPM_L2/GPM_2BCMB.07"
    doi = "10.5067/GPM/DPRGMI/CMB/2B/07"
    store_prefix = "bkr/gpm/corra_gpm.icechunk"
    start_date = pd.Timestamp("2014-03-09")
    hdf5_group = "KuGMI"
    hdf5_variables = CORRA_VARIABLES


class TRMMCorraProvider(CorraProvider):
    """TRMM PR + TMI combined retrieval, 1997-12 to the end of the mission in 2015-04."""

    name = "trmm-corra"
    product = "2B-TRMM-CORRA"
    scan_mode = "KuTMI"
    gesdisc_collection = "TRMM_L2/GPM_2BCMBTRMM.07"
    doi = "10.5067/GPM/PRTMI/TRMM/2B/07"
    store_prefix = "bkr/gpm/corra_trmm.icechunk"
    start_date = pd.Timestamp("1997-12-08")
    end_date = pd.Timestamp("2015-04-01")
    hdf5_group = "KuTMI"
    hdf5_variables = CORRA_VARIABLES


#: DPR 2A FS-swath variables stored (group-relative HDF5 paths): surface rain, type,
#: bright band and quality fields plus the rain-rate and reflectivity profiles. Other
#: per-bin products (DSD, water content, temperature) and instrument internals are left out.
DPR_VARIABLES = (
    "PRE/flagPrecip", "PRE/landSurfaceType", "PRE/elevation", "PRE/heightStormTop",
    "PRE/binStormTop", "PRE/binRealSurface", "PRE/binClutterFreeBottom",
    "PRE/ellipsoidBinOffset", "PRE/sigmaZeroMeasured", "PRE/localZenithAngle",
    "PRE/snowIceCover", "PRE/snRatioAtRealSurface",
    "SLV/precipRateNearSurface", "SLV/precipRateESurface", "SLV/precipRateAve24",
    "SLV/piaFinal", "SLV/zFactorFinalNearSurface", "SLV/zFactorFinalESurface",
    "SLV/phaseNearSurface", "SLV/qualitySLV", "SLV/binEchoBottom",
    "CSF/typePrecip", "CSF/qualityTypePrecip", "CSF/flagBB", "CSF/heightBB",
    "CSF/binBBPeak", "CSF/qualityBB", "CSF/flagShallowRain", "CSF/flagAnvil",
    "CSF/flagHail", "VER/heightZeroDeg", "VER/binZeroDeg", "FLG/qualityData",
    "SRT/PIAhybrid", "SRT/reliabFlagHY", "sunLocalTime",
    "SLV/precipRate", "SLV/zFactorFinal",
)


class DPRProvider(CorraProvider):
    """GPM DPR level-2A Ku/Ka full-swath radar profiles, 2014-03 onwards.

    The FS swath (49 Ku-matched footprints, Ku and Ka reflectivity) is stored with the
    surface rain products, precipitation type and bright-band diagnostics, and the
    attenuation-corrected profiles. The HS (Ka high-sensitivity) swath is not stored.
    """

    name = "gpm-dpr"
    product = "2A-DPR"
    scan_mode = "FS"
    gesdisc_collection = "GPM_L2/GPM_2ADPR.07"
    doi = "10.5067/GPM/DPR/GPM/2A/07"
    store_prefix = "bkr/gpm/dpr_2a.icechunk"
    start_date = pd.Timestamp("2014-03-09")
    hdf5_group = "FS"
    hdf5_variables = DPR_VARIABLES


#: Every CORRA provider, keyed by name, for the Dagster assets and the CLI.
PROVIDERS: dict[str, type[CorraProvider]] = {
    cls.name: cls for cls in (GPMCorraProvider, TRMMCorraProvider, DPRProvider)
}


__all__ = [
    "GESDISC_ROOT",
    "PROVIDERS",
    "CorraProvider",
    "CORRA_VARIABLES",
    "DPRProvider",
    "DPR_VARIABLES",
    "GPMCorraProvider",
    "TRMMCorraProvider",
    "configure_gpm",
    "gesdisc_download",
    "gpm_base_dir",
    "swath_to_time_series",
]
