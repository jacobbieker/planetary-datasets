"""STAC client construction with request timeouts.

pystac-client sends requests without a timeout, so a socket that goes quiet blocks forever and
no retry logic ever sees an error. Every STAC client in the package is opened here.
"""

from __future__ import annotations

#: (connect, read) seconds for every STAC request: a socket that goes quiet raises (and is
#: retried where the caller retries) instead of hanging the run, which has happened.
STAC_TIMEOUT = (10.0, 120.0)


def open_client(url: str, headers: dict[str, str] | None = None):
    """A ``pystac_client.Client`` for ``url`` with :data:`STAC_TIMEOUT` on every request."""
    from pystac_client import Client

    return Client.open(url, headers=headers, timeout=STAC_TIMEOUT)
