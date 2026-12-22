"""Read zip members straight out of a remote archive with HTTP range requests."""

from __future__ import annotations

import io
import zipfile

import requests

USER_AGENT = "planetary-datasets"


class HttpRangeFile(io.RawIOBase):
    """Read-only seekable file over an HTTP URL using Range requests (for zip members)."""

    def __init__(self, url: str):
        from requests.adapters import HTTPAdapter
        from urllib3.util.retry import Retry

        self.url = url
        self.session = requests.Session()
        self.session.headers["User-Agent"] = USER_AGENT
        retry = Retry(
            total=6, backoff_factor=2, status_forcelist=[500, 502, 503, 504], allowed_methods=None
        )
        self.session.mount("https://", HTTPAdapter(max_retries=retry))
        head = self.session.head(url, allow_redirects=True, timeout=60)
        head.raise_for_status()
        self.size = int(head.headers["Content-Length"])
        self.pos = 0

    def seekable(self) -> bool:
        return True

    def readable(self) -> bool:
        return True

    def tell(self) -> int:
        return self.pos

    def seek(self, offset: int, whence: int = 0) -> int:
        self.pos = {0: offset, 1: self.pos + offset, 2: self.size + offset}[whence]
        return self.pos

    def read(self, n: int = -1) -> bytes:
        if n < 0 or self.pos + n > self.size:
            n = self.size - self.pos
        if n <= 0:
            return b""
        r = self.session.get(
            self.url, headers={"Range": f"bytes={self.pos}-{self.pos + n - 1}"}, timeout=300
        )
        r.raise_for_status()
        self.pos += len(r.content)
        return r.content

    def readinto(self, buffer) -> int:
        data = self.read(len(buffer))
        buffer[: len(data)] = data
        return len(data)


def open_export(url_or_path: str):
    """Open an export zip, remote (HTTP range reads) or local."""

    if url_or_path.startswith("http"):
        return zipfile.ZipFile(io.BufferedReader(HttpRangeFile(url_or_path), buffer_size=8 << 20))
    return zipfile.ZipFile(url_or_path)
