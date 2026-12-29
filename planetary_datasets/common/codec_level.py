"""Opt-in Blosc zstd level for writes.

Every store built by :func:`~planetary_datasets.common.store.build_encoding` compresses
with Blosc zstd at ``clevel=9``. c-blosc maps that to zstd's maximum level (22), which
encodes at 3-9 MB/s per thread. It is most of the CPU time of the gridded backfills:
about 65 of the ~70 CPU seconds a SILAM dust step costs. ``clevel=8`` (zstd 15) encodes
4-7 times faster and ``clevel=6`` (zstd 11) 11-20 times faster. Both store 2-4% more
bytes, measured on SILAM dust fields in float32 and float16, and decode exactly the same
values at the same speed.

The level is a choice about bytes versus CPU, so nothing changes unless
:data:`WRITE_CLEVEL_ENV` is set. When it is set:

* a new store is created at that level, and
* before an append, the Blosc level recorded in the metadata of the arrays being appended
  to is set to it, so the append is encoded at it. Only that number in ``zarr.json``
  changes. Chunks already stored are not rewritten, and readers decode chunks of any
  level. The store keeps the new level, so later appends by writers without the variable
  set use it too.
"""

from __future__ import annotations

import json
import os
from typing import Iterable

from loguru import logger

#: Environment variable holding the Blosc ``clevel`` (1-9) to write at. Unset: the stores'
#: own levels, and :data:`DEFAULT_CLEVEL` for new ones.
WRITE_CLEVEL_ENV = "PLANETARY_DATASETS_ZSTD_CLEVEL"

#: Level new stores are created at when :data:`WRITE_CLEVEL_ENV` is unset.
DEFAULT_CLEVEL = 9


def write_clevel() -> int | None:
    """The level :data:`WRITE_CLEVEL_ENV` asks for, or None when it is unset or empty.

    Raises:
        ValueError: If it is set to anything but an integer from 1 to 9.
    """
    raw = os.environ.get(WRITE_CLEVEL_ENV, "").strip()
    if not raw:
        return None
    try:
        level = int(raw)
    except ValueError:
        raise ValueError(f"{WRITE_CLEVEL_ENV}={raw!r} is not an integer from 1 to 9") from None
    if not 1 <= level <= 9:
        raise ValueError(f"{WRITE_CLEVEL_ENV}={raw!r} is not an integer from 1 to 9")
    return level


def check_clevel(clevel: int) -> int:
    """Return ``clevel`` if it is a Blosc level (1-9).

    Raises:
        ValueError: If it is not.
    """
    if not 1 <= clevel <= 9:
        raise ValueError(f"Blosc clevel must be between 1 and 9, not {clevel}")
    return clevel


def set_codecs_zstd_level(codecs: list, clevel: int) -> bool:
    """Set every Blosc/zstd codec in a ``zarr.json`` codec list to ``clevel``, in place.

    Codecs nested in a sharding codec (its ``codecs`` and ``index_codecs``) are changed
    too. Blosc codecs using another compressor than zstd, and every other codec, are left
    alone.

    Returns:
        True if any level was changed.
    """
    changed = False
    for codec in codecs:
        config = codec.get("configuration") or {}
        if codec.get("name") == "blosc" and config.get("cname") == "zstd":
            if config.get("clevel") != clevel:
                config["clevel"] = clevel
                changed = True
        for key in ("codecs", "index_codecs"):
            if isinstance(config.get(key), list):
                changed |= set_codecs_zstd_level(config[key], clevel)
    return changed


def create_clevel(default: int = DEFAULT_CLEVEL) -> int:
    """Level a new store is created at: :func:`write_clevel` if set, else ``default``."""
    level = write_clevel()
    return default if level is None else level


def _metadata_key(group: str | None, name: str) -> str:
    prefix = (group or "").strip("/")
    return f"{prefix}/{name}/zarr.json" if prefix else f"{name}/zarr.json"


def set_blosc_level(store, names: Iterable[str], clevel: int, group: str | None = None) -> list:
    """Set the Blosc level in the ``zarr.json`` of each array in ``names``.

    Only the ``clevel`` of Blosc/zstd codecs, including those inside a sharding codec, is
    changed (:func:`set_codecs_zstd_level`); the rest of the document is written back as
    it was read. Arrays that are absent, use no Blosc/zstd codec or already use ``clevel``
    are left alone.

    Args:
        store: A writable zarr store, e.g. an icechunk session's.
        names: Array paths within ``group``.
        clevel: The Blosc level to record.
        group: The group the arrays are in; None for the root.

    Returns:
        The names whose metadata was changed.
    """
    from zarr.core.buffer import default_buffer_prototype
    from zarr.core.sync import sync

    prototype = default_buffer_prototype()
    changed = []
    for name in names:
        key = _metadata_key(group, str(name))
        buffer = sync(store.get(key, prototype=prototype))
        if buffer is None:
            continue
        document = json.loads(buffer.to_bytes())
        touched = set_codecs_zstd_level(document.get("codecs") or [], clevel)
        if touched:
            sync(store.set(key, prototype.buffer.from_bytes(json.dumps(document).encode())))
            changed.append(str(name))
    if changed:
        logger.info(f"Blosc level {clevel} recorded for {len(changed)} array(s) before appending")
    return changed
