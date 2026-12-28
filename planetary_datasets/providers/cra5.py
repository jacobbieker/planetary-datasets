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
from dataclasses import dataclass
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
#: Seconds an unreachable or absent mirror is left alone before it is tried again.
FAILED_OPEN_BACKOFF_S = 30.0

#: Plausible size of one hour. Upstream spans 2,307,016-2,539,292 bytes; this leaves
#: margin and still rejects an error page or a truncated body.
MIN_FILE_BYTES = 1_000_000
MAX_FILE_BYTES = PAYLOAD_WIDTH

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
    stamp = pd.Timestamp(stamp)
    if not FIRST_HOUR <= stamp <= LAST_HOUR or stamp != stamp.floor("h"):
        raise Cra5FetchError(f"{stamp} is not an hour in the archive ({FIRST_HOUR} to {LAST_HOUR})")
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
            size = len(response.content)
            if not MIN_FILE_BYTES <= size <= MAX_FILE_BYTES:
                raise Cra5FetchError(
                    f"{hf_path(stamp)}: {size} bytes is outside the expected "
                    f"{MIN_FILE_BYTES}-{MAX_FILE_BYTES}"
                )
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
        if response.status_code in (401, 403):
            raise Cra5FetchError(
                f"{hf_path(stamp)}: HTTP {response.status_code}; Hugging Face refused access. "
                "Log in with `hf auth login` (or set HF_TOKEN) and check the dataset is public."
            )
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


@dataclass(frozen=True)
class _Snapshot:
    """One immutable view of the mirror: swapped whole, never edited."""

    dataset: xr.Dataset
    times: np.ndarray
    nbytes: np.ndarray
    opened_at: float


class Cra5Reader:
    """Lazy reader of CRA5 hours: the Icechunk mirror first, Hugging Face as the fallback.

    Args:
        config: Where the mirror lives; defaults to the process configuration. A local
            ``ICECHUNK_LOCAL_PATH`` is read as is, otherwise the bucket is read anonymously.
        hf_fallback: Fetch an hour that the mirror does not hold from Hugging Face.

    The reader holds a snapshot of the mirror taken at the first read. A miss re-opens the
    mirror once before falling back to Hugging Face, and :meth:`refresh` drops the snapshot
    explicitly, so hours committed later are found by a long-lived reader.
    """

    def __init__(self, config: Config | None = None, hf_fallback: bool = True):
        """Build a reader; nothing is opened until the first read."""
        self.config = config or get_config()
        self.hf_fallback = hf_fallback
        self._snap: _Snapshot | None = None
        self._failed_at: float | None = None
        self._lock = threading.Lock()

    def _load(self) -> _Snapshot | None:
        """Open the mirror's latest commit as a new snapshot; None when absent or unreachable."""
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
            dataset = xr.open_zarr(session.store, consolidated=False)
            return _Snapshot(
                dataset, dataset["time"].values, dataset["nbytes"].values, time.monotonic()
            )
        except Exception as exc:  # noqa: BLE001
            if not self.hf_fallback:
                raise
            logger.warning(f"cra5 mirror unavailable ({type(exc).__name__}: {exc})")
            return None

    def _snapshot(self, reopen_if_older_than: float | None = None) -> _Snapshot | None:
        """The current snapshot, opening it if there is none.

        With ``reopen_if_older_than``, a snapshot older than that many seconds is replaced
        by a fresh one (the old one is kept if the reopen fails). An open that finds nothing
        is not retried for :data:`FAILED_OPEN_BACKOFF_S` seconds.
        """
        snap = self._snap
        if snap is not None and (
            reopen_if_older_than is None
            or time.monotonic() - snap.opened_at <= reopen_if_older_than
        ):
            return snap
        with self._lock:
            snap = self._snap
            now = time.monotonic()
            if snap is not None and (
                reopen_if_older_than is None or now - snap.opened_at <= reopen_if_older_than
            ):
                return snap
            if snap is None and self._failed_at is not None:
                if now - self._failed_at < FAILED_OPEN_BACKOFF_S:
                    return None
            fresh = self._load()
            if fresh is None:
                if snap is None:
                    self._failed_at = now
                return snap
            self._snap = fresh
            self._failed_at = None
            return fresh

    def refresh(self) -> None:
        """Forget the cached snapshot so the next read opens the mirror's latest commit."""
        with self._lock:
            self._snap = None
            self._failed_at = None

    @staticmethod
    def _find(snap: _Snapshot, stamp: pd.Timestamp) -> int | None:
        index = np.flatnonzero(snap.times == np.datetime64(stamp))
        return int(index[0]) if index.size else None

    def _locate(self, stamp: pd.Timestamp) -> tuple[_Snapshot, int] | None:
        """The snapshot and row holding ``stamp``, or None.

        One snapshot is used throughout, so a concurrent :meth:`refresh` cannot tear a read.
        On a miss the mirror is re-opened, since the hour may have been committed after the
        snapshot was taken, but at most once per :data:`FAILED_OPEN_BACKOFF_S` seconds and
        never for a stamp outside the archive.
        """
        snap = self._snapshot()
        if snap is None:
            return None
        row = self._find(snap, stamp)
        if row is not None:
            return snap, row
        if not FIRST_HOUR <= stamp <= LAST_HOUR:
            return None
        snap = self._snapshot(reopen_if_older_than=FAILED_OPEN_BACKOFF_S)
        row = None if snap is None else self._find(snap, stamp)
        return None if row is None else (snap, row)

    def has(self, stamp: pd.Timestamp) -> bool:
        """True when the mirror holds ``stamp``."""
        return self._locate(pd.Timestamp(stamp)) is not None

    def read_bytes(self, stamp: pd.Timestamp) -> bytes:
        """The original ``.bin`` bytes for one hour, reading a single chunk.

        Raises:
            Cra5FetchError: The hour is in neither the mirror nor (when enabled) Hugging Face,
                or is outside the archive range.
        """
        stamp = pd.Timestamp(stamp)
        found = self._locate(stamp)
        if found is not None:
            snap, row = found
            length = int(snap.nbytes[row])
            return snap.dataset["payload"].isel(time=row, byte=slice(0, length)).values.tobytes()
        if not self.hf_fallback:
            raise Cra5FetchError(f"{stamp} is not in the mirror")
        return download_hour(stamp, token=hf_token())

    def decode(self, stamp: pd.Timestamp):
        """Decode one hour to fields with the authors' package. OPT-IN.

        Needs the authors' ``cra5`` package and their pretrained weights, which this
        project neither ships nor depends on; install and licence-check them yourself. The
        result is the authors' normalised reconstruction, a lossy ERA5 on the
        authors' grid and channel set (see their README); de-normalising is theirs to do.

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
