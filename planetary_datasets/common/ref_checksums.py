"""Last-modified checksums for Icechunk virtual references.

A virtual reference fails to read when its source object was modified after the checksum time
stored with it, and Icechunk compares the two at whole-second precision. Writers set the time
either once per call (``ds.vz.to_icechunk(..., last_updated_at=...)``) or per reference
(``icechunk.VirtualChunkSpec(..., last_updated_at_checksum=...)``); both should take it from
here.

Icechunk enforces the checksum for S3 and local containers only, not for HTTP ones.
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Iterable


def checksum_time(t: dt.datetime) -> dt.datetime:
    """The UTC time ``t`` rounded up to the whole second, as Icechunk compares it.

    Args:
        t: A time; a naive one is taken as UTC.

    Returns:
        ``t`` unchanged when it is a whole second, else the next whole second.
    """
    if t.tzinfo is None:
        t = t.replace(tzinfo=dt.timezone.utc)
    t = t.astimezone(dt.timezone.utc)
    return t.replace(microsecond=0) + dt.timedelta(seconds=1 if t.microsecond else 0)


def listing_time(objects_modified: Iterable[dt.datetime] = ()) -> dt.datetime:
    """The checksum time for a listing: no earlier than now or any listed object's mtime.

    Call it just before listing. An object published between that moment and the listing has a
    later mtime than the stamp, so where the listing reports each object's last-modified time
    pass them all here.

    Args:
        objects_modified: The listed objects' last-modified times (naive ones are UTC).

    Returns:
        :func:`checksum_time` of the latest of now and ``objects_modified``.
    """
    times = [dt.datetime.now(dt.timezone.utc)]
    for t in objects_modified:
        times.append(t if t.tzinfo else t.replace(tzinfo=dt.timezone.utc))
    return checksum_time(max(times))
