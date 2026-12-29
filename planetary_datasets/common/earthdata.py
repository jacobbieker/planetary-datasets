"""NASA Earthdata: CMR granule search and temporary S3 credentials for Earthdata Cloud.

Earthdata Cloud buckets (``ob-cumulus-prod-public`` for OB.DAAC, ``asdc-prod-protected``
for LaRC ASDC, among others) are in
us-west-2 and cannot be read anonymously: a DAAC hands out S3 keys valid for an hour in
exchange for an Earthdata login (``EARTHDATA_USERNAME`` / ``EARTHDATA_PASSWORD``). They
are fetched here as needed and never written anywhere, stores included.

Source: https://cmr.earthdata.nasa.gov/search/site/docs/search/api.html
"""

from __future__ import annotations

import email.utils
import netrc
import threading
import time
from typing import Any, Iterator

import pandas as pd
import requests
from loguru import logger

from planetary_datasets.common.download import _with_retries
from planetary_datasets.config import Config, MissingCredential, get_config

CMR_GRANULES = "https://cmr.earthdata.nasa.gov/search/granules.json"
#: S3 credential endpoints per DAAC.
S3_CREDENTIALS = {
    "obdaac": "https://obdaac-tea.earthdatacloud.nasa.gov/s3credentials",
    # LaRC ASDC (TEMPO, ...): the ``asdc-prod-protected`` bucket.
    "asdc": "https://data.asdc.earthdata.nasa.gov/s3credentials",
    # MSFC GHRC (the LIS lightning archives): the ``ghrcw-protected`` bucket.
    "ghrc": "https://data.ghrc.earthdata.nasa.gov/s3credentials",
    # LP DAAC (VNP64A1, ...): the ``lp-prod-protected`` bucket.
    "lpdaac": "https://data.lpdaac.earthdatacloud.nasa.gov/s3credentials",
    # NSIDC (SMAP soil moisture, ...): the ``nsidc-cumulus-prod-protected`` bucket.
    "nsidc": "https://data.nsidc.earthdatacloud.nasa.gov/s3credentials",
    # GES DISC (MERRA-2, IMERG, ...): the ``gesdisc-cumulus-prod-protected`` bucket.
    "gesdisc": "https://data.gesdisc.earthdata.nasa.gov/s3credentials",
    # LAADS (MODIS and VIIRS atmosphere products): the ``prod-lads`` bucket.
    "laads": "https://data.laadsdaac.earthdatacloud.nasa.gov/s3credentials",
    # PO.DAAC (SMAP and SWOT ocean products): the ``podaac-ops-cumulus-protected`` bucket.
    "podaac": "https://archive.podaac.earthdata.nasa.gov/s3credentials",
}
URS_HOST = "urs.earthdata.nasa.gov"
#: Refresh S3 credentials this long before they expire.
REFRESH_MARGIN_S = 600
PAGE_SIZE = 2000
#: Reuse a signed download link this long (they last about an hour).
SIGNED_LINK_S = 1200
#: Base seconds of the exponential backoff between retries.
RETRY_BACKOFF_S = 2.0


def earthdata_login(config: Config | None = None) -> tuple[str, str]:
    """The Earthdata login: ``EARTHDATA_USERNAME``/``EARTHDATA_PASSWORD``, else ``~/.netrc``.

    Raises:
        MissingCredential: Neither holds a login.
    """
    cfg = config or get_config()
    if cfg.credentials.earthdata_username and cfg.credentials.earthdata_password:
        return cfg.credentials.earthdata_username, cfg.credentials.earthdata_password
    try:
        entry = netrc.netrc().authenticators(URS_HOST)
    except (OSError, netrc.NetrcParseError):
        entry = None
    if entry is None or not entry[0] or not entry[2]:
        raise MissingCredential(
            f"No Earthdata login: set EARTHDATA_USERNAME and EARTHDATA_PASSWORD, or a {URS_HOST} "
            "entry in ~/.netrc"
        )
    return entry[0], entry[2]


class EarthdataHTTPError(requests.HTTPError):
    """A 4xx answer; names the path and never the (possibly signed) URL."""

    def __init__(self, status: int, path: str):
        super().__init__(f"{status} for {path}")
        self.status = status


class EarthdataTransientError(requests.RequestException):
    """A failure worth retrying (connection, 5xx, expired signed link), with no URL in it."""


class _UrsSession(requests.Session):
    """A session that logs in to Earthdata Login (and only there) when redirected to it."""

    #: The login is only ever sent over this scheme (tests serve plain HTTP on localhost).
    auth_scheme = "https"

    def __init__(self, login: str, password: str):
        super().__init__()
        self._login = (login, password)
        self.trust_env = False
        self.headers["User-Agent"] = "planetary-datasets (earthdata)"

    def rebuild_auth(self, prepared_request, response):
        """Send the login to the Earthdata Login host and strip it everywhere else."""
        super().rebuild_auth(prepared_request, response)
        prepared_request.headers.pop("Authorization", None)
        target = requests.utils.urlparse(prepared_request.url)
        if target.hostname == URS_HOST and target.scheme == self.auth_scheme:
            prepared_request.prepare_auth(self._login)


class EarthdataHttpStore:
    """Read-only object store over an Earthdata Cloud HTTPS host, for ranges outside us-west-2.

    The temporary S3 credentials only work in us-west-2, so anywhere else a granule is read
    by byte range over HTTPS: the host redirects to Earthdata Login (the login above) and
    on to a signed link. Implements the ``obspec`` calls ``virtualizarr`` and its readers
    use, and the async range read of its manifest store.
    """

    def __init__(self, url: str, config: Config | None = None, attempts: int = 5):
        """Serve objects under ``url`` (an ``https://`` host and optional prefix)."""
        if attempts < 1:
            raise ValueError("attempts must be at least 1")
        self.url = url.rstrip("/")
        self.config = config or get_config()
        self.attempts = attempts
        self._local = threading.local()
        self._signed: dict[str, tuple[str, float]] = {}

    def _session(self) -> requests.Session:
        if getattr(self._local, "session", None) is None:
            self._local.session = _UrsSession(*earthdata_login(self.config))
        return self._local.session

    def _request(self, path: str, headers: dict[str, str]) -> requests.Response:
        """GET ``path``; the signed link its first read redirects to serves the next reads.

        Transient failures (connection errors, 5xx, an expired signed link) are retried with
        backoff by :func:`planetary_datasets.common.download._with_retries`; a 4xx is final.
        Errors name the path only: a signed link carries its credentials in the query string.

        Raises:
            EarthdataHTTPError: The host answered 4xx.
            EarthdataTransientError: Every attempt hit a transient failure.
        """
        url = f"{self.url}/{path.lstrip('/')}"
        final: list[EarthdataHTTPError] = []

        def once() -> requests.Response:
            signed = self._signed.get(path)
            fresh = signed is not None and time.time() - signed[1] < SIGNED_LINK_S
            try:
                response = self._session().get(
                    signed[0] if fresh else url, headers=headers, timeout=120
                )
            except requests.RequestException as exc:
                raise EarthdataTransientError(f"{type(exc).__name__} for {path}") from None
            status = response.status_code
            if fresh and status in (400, 401, 403):
                self._signed.pop(path, None)
                raise EarthdataTransientError(f"signed link for {path} refused ({status})")
            if status >= 500:
                raise EarthdataTransientError(f"{status} for {path}")
            if status >= 400:
                error = EarthdataHTTPError(status, path)
                final.append(error)
                raise error
            if not fresh and response.history:
                self._signed[path] = (response.url, time.time())
            return response

        response = _with_retries(
            once,
            path,
            retries=self.attempts,
            backoff=RETRY_BACKOFF_S,
            is_permanent=lambda exc: isinstance(exc, EarthdataHTTPError),
        )
        if response is None:
            raise final[-1]
        return response

    def head(self, path: str) -> dict[str, Any]:
        """The object size (and last_modified when sent), from a one-byte range read."""
        response = self._request(path, {"Range": "bytes=0-0"})
        total = response.headers.get("Content-Range", "").rpartition("/")[2]
        size = int(total) if total.isdigit() else int(response.headers["Content-Length"])
        out = {"path": path, "size": size}
        stamp = response.headers.get("Last-Modified")
        if stamp:
            try:
                out["last_modified"] = email.utils.parsedate_to_datetime(stamp)
            except (TypeError, ValueError):
                logger.warning(f"{path}: unreadable Last-Modified header, ignored")
        return out

    def get_range(self, path: str, *, start: int, end: int | None = None, length=None):
        """Bytes ``[start, end)`` (or ``length`` from ``start``) of the object."""
        stop = end if end is not None else start + length
        if stop <= start:
            return b""
        response = self._request(path, {"Range": f"bytes={start}-{stop - 1}"})
        if response.status_code != 206 and len(response.content) != stop - start:
            raise OSError(
                f"{path}: the server ignored the Range header ({response.status_code}, "
                f"{len(response.content)} bytes for {stop - start})"
            )
        return response.content

    async def get_range_async(self, path: str, start: int, end: int | None = None, **kw):
        """:meth:`get_range` off the event loop."""
        import asyncio

        return await asyncio.to_thread(self.get_range, path, start=start, end=end, **kw)

    def get_ranges(self, path: str, *, starts, ends=None, lengths=None):
        """Several ranges of one object."""
        stops = ends if ends is not None else [s + n for s, n in zip(starts, lengths)]
        return [self.get_range(path, start=s, end=e) for s, e in zip(starts, stops)]

    def get(self, path: str):
        """The whole object, as a one-chunk result."""
        data = self._request(path, {}).content

        class _Result:
            def bytes(self_inner):
                return data

            def __iter__(self_inner):
                yield data

        return _Result()


def download_object(store: EarthdataHttpStore, key: str, directory, chunk: int = 64 << 20):
    """Fetch ``key`` into ``directory`` by byte range, atomically.

    The bytes go to a private ``.part`` file that is renamed into place only once the byte
    count matches, so a killed run never leaves a short file under the real name and
    concurrent downloads of one key never remove each other's file.

    Returns:
        The path of the downloaded file, named as the last part of ``key``.
    """
    import os
    import pathlib
    import tempfile

    dest = pathlib.Path(directory) / key.rpartition("/")[2]
    size = store.head(key)["size"]
    written = 0
    handle = tempfile.NamedTemporaryFile(
        dir=dest.parent, prefix=f"{dest.name}.", suffix=".part", delete=False
    )
    partial = pathlib.Path(handle.name)
    try:
        with handle:
            for start in range(0, size, chunk):
                data = store.get_range(key, start=start, end=min(size, start + chunk))
                handle.write(data)
                written += len(data)
        if written != size:
            raise OSError(f"{dest.name}: got {written} of {size} bytes")
        os.replace(partial, dest)
    except BaseException:
        partial.unlink(missing_ok=True)
        raise
    return dest


class EarthdataS3:
    """Temporary S3 credentials for one DAAC, refreshed before they lapse. Thread-safe."""

    def __init__(self, daac: str = "obdaac", config: Config | None = None):
        """Use the configured Earthdata login against ``daac``'s credential endpoint."""
        self.url = S3_CREDENTIALS[daac]
        self.config = config or get_config()
        self._lock = threading.Lock()
        self._credentials: dict[str, str] | None = None
        self._expires = 0.0

    def credentials(self) -> dict[str, str]:
        """``accessKeyId``, ``secretAccessKey`` and ``sessionToken``, valid for a while yet."""
        with self._lock:
            if self._credentials is None or time.time() > self._expires - REFRESH_MARGIN_S:
                self._credentials, self._expires = self._fetch()
            return self._credentials

    def filesystem(self):
        """An ``s3fs`` filesystem on the current credentials."""
        import s3fs

        c = self.credentials()
        return s3fs.S3FileSystem(
            key=c["accessKeyId"], secret=c["secretAccessKey"], token=c["sessionToken"]
        )

    def _fetch(self) -> tuple[dict[str, str], float]:
        login, password = earthdata_login(self.config)
        session = requests.Session()
        session.trust_env = False
        session.auth = (login, password)
        response = session.get(self.url, timeout=60)
        if response.status_code in (401, 403):
            raise MissingCredential(f"Earthdata refused the configured login at {self.url}")
        response.raise_for_status()
        body = response.json()
        expires = pd.Timestamp(body["expiration"]).timestamp()
        logger.debug(f"earthdata: S3 credentials until {body['expiration']}")
        keys = ("accessKeyId", "secretAccessKey", "sessionToken")
        return {k: body[k] for k in keys}, expires


def granules(
    short_name: str,
    version: str,
    start: pd.Timestamp,
    end: pd.Timestamp,
    session: requests.Session | None = None,
) -> Iterator[dict[str, Any]]:
    """CMR granule entries of a collection starting in ``[start, end)``, every page."""
    http = session or requests.Session()
    if session is None:
        http.trust_env = False
    params = {
        "short_name": short_name,
        "version": version,
        "temporal": f"{start:%Y-%m-%dT%H:%M:%SZ},{end - pd.Timedelta(1, 's'):%Y-%m-%dT%H:%M:%SZ}",
        "page_size": PAGE_SIZE,
        "sort_key": "start_date",
    }
    headers: dict[str, str] = {}
    while True:
        response = _get_with_retries(http, params, headers)
        entries = response.json()["feed"]["entry"]
        for entry in entries:
            if start <= pd.Timestamp(entry["time_start"]).tz_convert(None) < end:
                yield entry
        after = response.headers.get("CMR-Search-After")
        if not after or len(entries) < PAGE_SIZE:
            return
        headers = {"CMR-Search-After": after}


def _get_with_retries(
    http: requests.Session, params: dict, headers: dict, attempts: int = 5, sleep=time.sleep
) -> requests.Response:
    """GET a CMR page, riding out its occasional 5xx and dropped connections."""
    for attempt in range(1, attempts + 1):
        try:
            response = http.get(CMR_GRANULES, params=params, headers=headers, timeout=120)
            if response.status_code < 500:
                response.raise_for_status()
                return response
            error: Exception = requests.HTTPError(f"CMR {response.status_code}")
        except (requests.ConnectionError, requests.Timeout) as exc:
            error = exc
        if attempt == attempts:
            raise error
        logger.debug(f"earthdata: CMR attempt {attempt} failed ({error}); retrying")
        sleep(5 * 2 ** (attempt - 1))
    raise AssertionError("unreachable")


def s3_url(entry: dict[str, Any]) -> str:
    """The granule's ``s3://`` data link."""
    for link in entry.get("links", []):
        href = link.get("href", "")
        if href.startswith("s3://") and href.endswith((".nc", ".h5", ".hdf")):
            return href
    raise ValueError(f"{entry.get('producer_granule_id')}: no s3:// data link")


__all__ = ["EarthdataHttpStore", "EarthdataS3", "earthdata_login", "granules", "s3_url"]
