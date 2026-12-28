"""CRA5: ERA5 compressed to neural-codec bitstreams, mirrored byte for byte.

CRA5 (Han et al., Communications Earth & Environment 2025, doi 10.57967/hf/8429; arXiv
2405.03376) is hourly ERA5, 1979-2023, compressed by a variational auto-encoder transformer
to one ``.bin`` per hour of about 2.4 MB. The files are entropy-coded bitstreams of
variable length, not arrays, so this store keeps each hour's bytes unchanged: ``payload``
is ``(time, byte)`` uint8, zero padded to :data:`PAYLOAD_WIDTH`, and ``nbytes`` is the true
length. Nothing is decoded here.

**The data is lossy.** Published reconstruction errors against ERA5 (README of the
dataset) include 2 m temperature 0.72 K, 10 m wind 0.37 m/s, mean sea level pressure
12.7 Pa, geopotential at 500 hPa 6.1 m2/s2 and surface pressure 480 Pa. Do not treat
decoded CRA5 as ERA5, nor as ground truth for surface fields.

Licence and attribution: the dataset is CC BY 4.0 (cite the paper and the DOI above). It
is derived from ERA5: "Contains modified Copernicus Climate Change Service information".
The authors' decoder code and weights carry no clear licence, are not mirrored, and are
not a dependency. Decoding to fields is an opt-in extra: :meth:`Cra5Reader.decode` works
only with the authors' ``cra5`` package and weights installed by the user.
"""

from __future__ import annotations

import pathlib
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import List

import numpy as np
import pandas as pd
import requests
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.config import Config, get_config

HF_REPO = "taohan10200/CRA5-Dataset"
#: Upstream commit the mirror was taken from, so a rerun reads the same bytes.
HF_REVISION = "0e83ac8c9973815078136dd54b1b59a80f0cdde1"
FIRST_HOUR = pd.Timestamp("1979-01-01T00:00")
LAST_HOUR = pd.Timestamp("2023-12-31T23:00")
#: 2.5 MiB. The largest upstream file is 2,539,292 bytes; the smallest 2,307,016.
PAYLOAD_WIDTH = 2_621_440
#: Hours fetched, written and committed together. One week is about 0.4 GB resident.
HOURS_PER_PARTITION = 168
MAX_WORKERS = 8

ATTRIBUTION = (
    "CRA5 dataset (CC BY 4.0): Han, T., Chen, Z., Guo, S., Xu, W., Bai, L. Climate science "
    "data can be compressed efficiently by dual-stage extreme compression with a "
    "variational auto-encoder transformer. Commun Earth Environ (2025), "
    "doi:10.1038/s43247-025-02903-z; arXiv:2405.03376; dataset doi:10.57967/hf/8429; "
    "https://huggingface.co/datasets/taohan10200/CRA5-Dataset. Derived from ERA5: "
    "Contains modified Copernicus Climate Change Service information."
)


class Cra5DecoderMissing(RuntimeError):
    """The authors' ``cra5`` package (and weights) are not installed."""


class Cra5FetchError(RuntimeError):
    """An hour could not be fetched from Hugging Face."""


def hf_path(stamp: pd.Timestamp) -> str:
    """Path of one hour inside the Hugging Face dataset, e.g. ``1979/1979-01-01T00:00:00.bin``."""
    stamp = pd.Timestamp(stamp)
    return f"{stamp.year}/{stamp:%Y-%m-%dT%H:%M:%S}.bin"


def hf_url(stamp: pd.Timestamp, revision: str = HF_REVISION) -> str:
    """Download URL of one hour."""
    return f"https://huggingface.co/datasets/{HF_REPO}/resolve/{revision}/{hf_path(stamp)}"


def hf_token() -> str | None:
    """The logged-in Hugging Face token, or None. Never logged or returned in errors."""
    try:
        from huggingface_hub import get_token

        return get_token()
    except ImportError:
        return None


def download_hour(
    stamp: pd.Timestamp,
    session: requests.Session | None = None,
    attempts: int = 8,
    token: str | None = None,
) -> bytes:
    """Fetch the bytes of one hour, backing off on 429 and 5xx (honouring Retry-After).

    Raises:
        Cra5FetchError: Missing upstream (404) or still failing after ``attempts``.
    """
    http = session or requests
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    for attempt in range(attempts):
        try:
            response = http.get(hf_url(stamp), headers=headers, timeout=120)
        except requests.RequestException as exc:
            wait = min(2.0**attempt, 120)
            logger.warning(f"cra5 {stamp}: {type(exc).__name__}, retry in {wait:.0f}s")
            time.sleep(wait)
            continue
        if response.status_code == 200:
            return response.content
        if response.status_code == 404:
            raise Cra5FetchError(f"{hf_path(stamp)} is not in the dataset")
        if response.status_code == 429 or response.status_code >= 500:
            try:
                wait = float(response.headers.get("Retry-After", ""))
            except ValueError:
                wait = min(2.0**attempt, 120)
            logger.warning(f"cra5 {stamp}: HTTP {response.status_code}, retry in {wait:.0f}s")
            time.sleep(min(wait, 600))
            continue
        raise Cra5FetchError(f"{hf_path(stamp)}: HTTP {response.status_code}")
    raise Cra5FetchError(f"{hf_path(stamp)}: gave up after {attempts} attempts")


def pack(blobs: List[bytes], width: int = PAYLOAD_WIDTH) -> tuple[np.ndarray, np.ndarray]:
    """Zero-pad ``blobs`` into a ``(n, width)`` uint8 array and return it with the lengths."""
    payload = np.zeros((len(blobs), width), dtype=np.uint8)
    lengths = np.zeros(len(blobs), dtype=np.int32)
    for row, blob in enumerate(blobs):
        if len(blob) > width:
            raise ValueError(f"{len(blob)} bytes exceeds the payload width {width}")
        payload[row, : len(blob)] = np.frombuffer(blob, dtype=np.uint8)
        lengths[row] = len(blob)
    return payload, lengths


class Cra5Provider(BaseProvider):
    """Mirror CRA5 ``.bin`` files, byte for byte, into one icechunk store.

    A partition is :attr:`hours_per_partition` consecutive hours starting at ``it``;
    partitions are appended in time order, one commit each, and a rerun skips what is
    stored. The sources are untrusted bytes: they are copied, never parsed or decoded.
    """

    name = "cra5"
    append_dim = "time"
    store_prefix = "bkr/ifs/cra5.icechunk"
    names_in_writer = True
    guard_memory = False

    def __init__(
        self,
        config: Config | None = None,
        hours_per_partition: int = HOURS_PER_PARTITION,
        workers: int = MAX_WORKERS,
        width: int = PAYLOAD_WIDTH,
    ):
        """Build the provider; ``workers`` is the download thread count, at most 8."""
        super().__init__(config=config)
        if not 1 <= workers <= MAX_WORKERS:
            raise ValueError(f"workers must be 1..{MAX_WORKERS}")
        self.hours_per_partition = hours_per_partition
        self.workers = workers
        self.width = width
        self._token = hf_token()
        self._local = threading.local()

    @property
    def encoding_overrides(self) -> dict[str, dict]:  # type: ignore[override]
        """Chunk ``payload`` one hour per chunk, and do not spend CPU on incompressible bytes."""
        import zarr

        return {
            "payload": {
                "chunks": (1, self.width),
                "compressors": zarr.codecs.ZstdCodec(level=1),
            },
        }

    def hours(self, it: pd.Timestamp) -> pd.DatetimeIndex:
        """The hours in the partition starting at ``it``, clipped to the archive."""
        hours = pd.date_range(it, periods=self.hours_per_partition, freq="h")
        return hours[(hours >= FIRST_HOUR) & (hours <= LAST_HOUR)]

    def _session(self) -> requests.Session:
        if not hasattr(self._local, "session"):
            self._local.session = requests.Session()
        return self._local.session

    def _fetch_one(self, stamp: pd.Timestamp, temp_dir: pathlib.Path) -> str:
        path = temp_dir / f"{stamp:%Y-%m-%dT%H%M%S}.bin"
        path.write_bytes(download_hour(stamp, self._session(), token=self._token))
        return str(path)

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the partition's hours into ``temp_dir``; the paths come back in time order."""
        if temp_dir is None:
            raise ValueError("temp_dir is required")
        hours = self.hours(it)
        with ThreadPoolExecutor(self.workers) as pool:
            return list(pool.map(lambda h: self._fetch_one(h, temp_dir), hours))

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Pack the downloaded bytes into ``payload`` and ``nbytes`` along ``time``."""
        hours = self.hours(it)
        if len(hours) != len(input_files):
            raise ValueError(f"{len(input_files)} files for {len(hours)} hours")
        payload, lengths = pack([pathlib.Path(p).read_bytes() for p in input_files], self.width)
        return xr.Dataset(
            {
                "payload": (("time", "byte"), payload),
                "nbytes": (("time",), lengths),
            },
            coords={"time": hours},
            attrs={
                "title": "CRA5 compressed ERA5 bitstreams, one per hour, unchanged",
                "attribution": ATTRIBUTION,
                "license": "CC BY 4.0",
                "source": hf_url(FIRST_HOUR).rsplit("/resolve/", 1)[0],
                "source_revision": HF_REVISION,
                "comment": (
                    "payload[i, :nbytes[i]] is the original .bin file. Lossy (e.g. t2m 0.72 K, "
                    "sp 480 Pa vs ERA5); decoding needs the authors' package and weights."
                ),
            },
        )


class Cra5Reader:
    """Lazy reader of CRA5 hours: the Icechunk mirror first, Hugging Face as the fallback.

    Args:
        config: Where the mirror lives; defaults to the process configuration. A local
            ``ICECHUNK_LOCAL_PATH`` is read as is, otherwise the bucket is read anonymously.
        hf_fallback: Fetch an hour that the mirror does not hold from Hugging Face.
    """

    def __init__(self, config: Config | None = None, hf_fallback: bool = True):
        """Build a reader; nothing is opened until the first read."""
        self.config = config or get_config()
        self.hf_fallback = hf_fallback
        self._dataset: xr.Dataset | None = None
        self._times: np.ndarray | None = None

    def _open(self) -> xr.Dataset | None:
        if self._dataset is not None:
            return self._dataset
        import icechunk

        prefix = Cra5Provider.store_prefix
        try:
            if self.config.use_local_store:
                storage = self.config.icechunk_storage(prefix)
            else:
                storage = icechunk.s3_storage(
                    bucket=self.config.bucket,
                    prefix=self.config.full_prefix(prefix),
                    region=self.config.region,
                    anonymous=True,
                    **self.config._s3_addressing(),
                )
            if not icechunk.Repository.exists(storage):
                return None
            session = icechunk.Repository.open(storage).readonly_session("main")
            self._dataset = xr.open_zarr(session.store, consolidated=False)
        except Exception as exc:  # noqa: BLE001 - an unreachable mirror falls back to HF
            logger.warning(f"cra5 mirror unavailable ({type(exc).__name__}: {exc})")
            return None
        self._times = self._dataset["time"].values
        return self._dataset

    def has(self, stamp: pd.Timestamp) -> bool:
        """True when the mirror holds ``stamp``."""
        ds = self._open()
        return ds is not None and bool(np.isin(np.datetime64(pd.Timestamp(stamp)), self._times))

    def read_bytes(self, stamp: pd.Timestamp) -> bytes:
        """The original ``.bin`` bytes for one hour.

        Raises:
            Cra5FetchError: The hour is in neither the mirror nor (when enabled) Hugging Face.
        """
        stamp = pd.Timestamp(stamp)
        ds = self._open()
        if ds is not None:
            index = np.flatnonzero(self._times == np.datetime64(stamp))
            if index.size:
                row = int(index[0])
                length = int(ds["nbytes"].values[row])
                return ds["payload"][row, :length].values.tobytes()
        if not self.hf_fallback:
            raise Cra5FetchError(f"{stamp} is not in the mirror")
        return download_hour(stamp, token=hf_token())

    def decode(self, stamp: pd.Timestamp):
        """Decode one hour to fields with the authors' package. OPT-IN.

        Needs the authors' ``cra5`` package and their pretrained weights, which this
        project neither ships nor depends on; install and licence-check them yourself. The
        result is the authors' normalised reconstruction, a lossy ERA5 (268 channels on
        721 x 1440); de-normalising is theirs to do.

        Raises:
            Cra5DecoderMissing: ``cra5`` is not importable.
        """
        try:
            from cra5.api import cra5_api
        except ImportError as exc:
            raise Cra5DecoderMissing(
                "decoding needs the authors' package (https://github.com/taohan10200/CRA5) "
                "and its weights, installed by you; planetary-datasets does not ship them"
            ) from exc
        import tempfile

        stamp = pd.Timestamp(stamp)
        data = self.read_bytes(stamp)
        api = cra5_api()
        with tempfile.TemporaryDirectory(prefix="cra5-") as tmp:
            path = pathlib.Path(tmp) / f"{stamp:%Y-%m-%dT%H:%M:%S}.bin"
            path.write_bytes(data)
            y_hat = api.bin_to_latent(bin_path=str(path))
            normalized = api.latent_to_reconstruction(y_hat=y_hat)
        return normalized
