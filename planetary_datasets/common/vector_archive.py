"""Single-file GeoParquet archives for static vector layers (grid lines, event tables).

Static layers have no time axis to append along, so each is one GeoParquet (or Parquet)
file plus sidecar text files carrying the licence and provenance::

    bkr/obs/grid/hifld_transmission_lines/transmission_lines.parquet
    bkr/obs/grid/hifld_transmission_lines/README.md
    bkr/obs/grid/hifld_transmission_lines/LICENSE.txt

Location follows :class:`~planetary_datasets.config.Config` (a local directory when
``ICECHUNK_LOCAL_PATH`` is set, otherwise the bucket). Writes are append-only: an existing
file is never replaced.
"""

from __future__ import annotations

import json
from typing import Mapping

import pyarrow as pa
import pyarrow.parquet as pq

from planetary_datasets.config import Config, get_config

#: Schema-metadata key holding the licence and provenance JSON.
META_KEY = b"planetary_datasets"


class AlreadyArchived(FileExistsError):
    """The target file exists; archives are append-only and never overwritten."""


def _fs(config: Config):
    import fsspec

    if config.use_local_store:
        return fsspec.filesystem("file")
    return fsspec.filesystem("s3", **config.fsspec_storage_options())


def _join(root: str, name: str) -> str:
    return f"{root.rstrip('/')}/{name}"


def write_archive(
    table: pa.Table,
    prefix: str,
    filename: str,
    attrs: Mapping[str, str],
    sidecars: Mapping[str, str] | None = None,
    config: Config | None = None,
) -> str:
    """Write ``table`` to ``<prefix>/<filename>`` with licence attrs and sidecar files.

    Args:
        table: Table to write. A GeoParquet ``geo`` schema key is kept if present.
        prefix: Directory relative to the bucket, e.g. ``bkr/obs/grid/osm_power_lines``.
        filename: Parquet file name inside the directory.
        attrs: Attributes (``license``, ``source``, ``source_url``, ``citation``, ...)
            stored in the Parquet schema metadata and echoed in ``README.md``.
        sidecars: Extra text files (name -> content), e.g. ``LICENSE.txt``.
        config: Configuration override.

    Returns:
        The path or URI written.

    Raises:
        AlreadyArchived: if the parquet file already exists.
    """
    config = config or get_config()
    root = config.store_path(prefix)
    fs = _fs(config)
    target = _join(root, filename)
    if fs.exists(target):
        raise AlreadyArchived(target)
    meta = dict(table.schema.metadata or {})
    meta[META_KEY] = json.dumps(dict(attrs), sort_keys=True).encode()
    table = table.replace_schema_metadata(meta)
    fs.makedirs(root, exist_ok=True)
    for name, text in {"README.md": _readme(attrs, filename), **(sidecars or {})}.items():
        with fs.open(_join(root, name), "w") as f:
            f.write(text)
    with fs.open(target, "wb") as f:
        pq.write_table(table, f, compression="zstd", row_group_size=50_000)
    return target


def _readme(attrs: Mapping[str, str], filename: str) -> str:
    lines = [f"# {attrs.get('title', filename)}", ""]
    lines += [f"- **{k}**: {v}" for k, v in attrs.items() if k != "title"]
    return "\n".join(lines) + "\n"


def open_archive(prefix: str, filename: str, config: Config | None = None):
    """Open an archive file for reading (e.g. ``geopandas.read_parquet(open_archive(...))``)."""
    config = config or get_config()
    return _fs(config).open(_join(config.store_path(prefix), filename), "rb")


def read_archive(prefix: str, filename: str, config: Config | None = None):
    """Read an archive back as ``(table, attrs)``."""
    with open_archive(prefix, filename, config) as f:
        table = pq.read_table(f)
    raw = (table.schema.metadata or {}).get(META_KEY, b"{}")
    return table, json.loads(raw)
