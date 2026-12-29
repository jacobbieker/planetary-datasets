r"""Index store of the NNJA BUFR dumps on AWS, and an on-demand reader.

Source: the anonymous NOAA Open Data bucket ``s3://noaa-reanalyses-pds`` (us-east-1), tree
``observations/reanalysis/``: the NOAA-NASA Joint Archive (NNJA) of observations for earth system
reanalysis. Under it, one folder per instrument (``cris``, ``atms``, ``amsua``, ``conv`` ...)
and feed (``crisf4``, ``1bamua``, ``prepbufr``, ``gpsro`` ...), then ``YYYY/MM/`` and the NCEP
GDAS dumps themselves, one per 6-hourly cycle: ``gdas.YYYYMMDD.tHHz.<feed>.tm00.bufr_d`` (or
``prepbufr.nr``; the NASA feeds name theirs ``<name>.YYYYMMDD.tHHz.bufr``). A dump is a
sequence of BUFR messages written by BUFRLIB. It opens with a few DX messages (data category 11)
that carry the dump's own Table B and D as text, because the messages use NCEP local descriptors
that no WMO table defines. Dumps run to 2 GB.

BUFR cannot be turned into Zarr chunks (messages are bit-packed, ragged and use local tables),
so nothing is copied and nothing is virtual. The store is an index into the dumps, and
:func:`read` decodes what the index selects by byte range.

Store, ``bkr/obs/nnja_bufr_index.icechunk``, three groups:

* ``files``: one row per dump object (and per revision of it): feed, cycle, key, size, etag and
  last-modified, the ``structure`` it has, its message and subset counts and its rows in
  ``runs``.
* ``runs``: one row per run of consecutive messages that share a type (data category and
  subcategories), edition, compression, master/local table version and section 1 reference
  hour, cut at 64 MB. Byte offset and length, message and subset counts, and the first and
  last reference time. A run is read with one ranged GET. Per-message rows would run to
  billions (messages are 10 to 200 kB and the archive is 117 TB), and nothing needs them: a
  message is identified by its run and its position in the run.
* ``dx_sets``: one row per set of DX messages in a dump (byte range, SHA-1 of the bytes,
  ``structure``). The DX runs are also in ``runs`` with ``is_dx``.

Root attributes: ``structures`` (per feed, each distinct DX table content with the first object
it appeared in and the first cycle of each message type seen in it; see below), ``revisions``
(an append-only log of every rewritten or vanished object), ``license``, ``source`` and
``citation``.

Structure changes. A feed's tables change over the years (new channels, new local descriptors,
a new satellite). Each object gets a ``structure`` id (per feed, in order of first appearance)
from the SHA-1 of its DX messages. A new id is appended to the root ``structures`` attribute
with the first key and cycle it was seen in, the pattern of the STOFS-2D store's ``encodings``.
Which message types a dump holds varies with the observations, so types do not make a new
structure: each structure lists every type seen in it with the first cycle it appeared (types
are only added). The reader takes the tables from the object it reads, so a changed table never
breaks a read; ``structures`` says where the change is.

A first build appends about 1.76 million dumps in a few thousand commits. Each commit rewrites
the last chunk of every array, so the repository keeps superseded chunks: after a big build run
``repo.expire_snapshots`` and ``repo.garbage_collect`` (the history of the build has no use).

Rewritten objects. NOAA does rewrite dumps (reprocessing). The index is append-only: an object
whose size or etag differs from the row held is scanned again and added as ``revision + 1``,
and the change is logged in ``revisions``. The old row stays. The reader uses the newest
revision unless asked for a ``revision``.

Licence: CC BY 4.0 (``LICENSE.md`` in the bucket). Cite Frolov et al. (2026), NNJA, BAMS
107(12), https://doi.org/10.1175/BAMS-D-25-0157.1; see https://psl.noaa.gov/data/nnja_obs/.

Decoder: pybufrkit (MIT), pure Python, using the DX tables of the dump
(:mod:`planetary_datasets.providers.observations.nnja_bufr_decode`).

    python -m planetary_datasets.providers.observations.nnja_bufr index \
        --feed cris/crisf4 --start 2018-01-16 --end 2018-01-18
    python -m planetary_datasets.providers.observations.nnja_bufr read \
        --feed gps/gpsro --start 2020-01-01T00 --end 2020-01-01T03 --category 3
"""

from __future__ import annotations

import argparse
import datetime
import functools
import json
import re
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Iterable, Iterator, Sequence

import pandas as pd
from loguru import logger

from planetary_datasets.providers.observations import nnja_bufr_decode as decode

BUCKET = "noaa-reanalyses-pds"
REGION = "us-east-1"
ROOT = "observations/reanalysis/"
USER_AGENT = "planetary-datasets (nnja-bufr-index)"
CLIENT_OPTIONS = {"user_agent": USER_AGENT, "timeout": "30min", "connect_timeout": "20s"}
STORE_PREFIX = "bkr/obs/nnja_bufr_index.icechunk"
LICENSE = "CC-BY-4.0"
SOURCE_URL = "https://psl.noaa.gov/data/nnja_obs/"
CITATION = (
    "Frolov, S., Knezha, J., Whitaker, J., Fredrick, S., Schneider, A., Winterbottom, H., "
    "De Souza, J., Woollen, J., Kleist, D., El Akkraoui, A., Cohen, S., Gelaro, R., "
    "Rothenberg, D., & Mohrmann, J. (2026). NNJA - A Curated Archive of Earth System "
    "Observations from the 1970s to the Present for Reanalysis and Data-Driven Model "
    "Development. Bulletin of the American Meteorological Society, 107(12), E3059-E3071. "
    "https://doi.org/10.1175/BAMS-D-25-0157.1"
)
#: Longest run, in bytes, before a run is cut; also the largest single ranged read.
MAX_RUN_BYTES = 64 << 20
#: Encoding of the time columns: whole seconds since the epoch, so appends never change units
#: (xarray otherwise picks units from the first batch, which can fail to decode later ones).
TIME_ENCODING = {
    "units": "seconds since 1970-01-01T00:00:00",
    "dtype": "int64",
    "_FillValue": -(2**63),
}
#: Most bytes between two messages of one run: BUFRLIB's pad, and the 4-byte record markers
#: that dumps before about 2013 carry around each message.
MAX_PAD = decode.MAX_GAP
#: How far observations in a dump lie from the message reference time.
OBS_MARGIN = pd.Timedelta(hours=3)
#: Chunk size of the object stream while scanning.
STREAM_CHUNK = 8 << 20
#: Objects scanned at once, and per commit.
WORKERS = 6
COMMIT_FILES = 1000
#: Chunk lengths of the three groups' arrays.
FILE_CHUNK = 20_000
RUN_CHUNK = 100_000

#: Cycle in a dump's name: ``gdas.20180116.t18z.crisf4...``, ``airs_disc_final.20020831.t00z...``
#: or ``sbuv_v87.19991015.00z.bufr``.
CYCLE_IN_NAME = re.compile(r"(\d{8})[._]t?(\d{2})z")
NOT_BUFR_SUFFIXES = (
    ".md",
    ".txt",
    ".nc",
    ".nc_",
    ".hdf",
    ".json",
    ".log",
    ".html",
    ".csh",
    ".parm",
)

#: Every feed of the tree whose objects are BUFR dumps (65 feeds, about 1.76 million objects).
#: Other folders (``adt``, ``icec``, ``insitu``, ``sst``, ``tcvitals``, ``ozone/nasa`` netCDF ...)
#: hold netCDF, text or HDF and are not indexed.
FEEDS = (
    "airs/airsev",
    "airs/nasa/aqua",
    "amsr2/nasa",
    "amsre/nasa",
    "amsua/1bamua",
    "amsua/nasa/aqua",
    "amsua/nasa/r21c_repro",
    "amsub/1bamub",
    "amv/merged",
    "amv/satwnd",
    "atms/atms",
    "avhrr/nasa/21cr_repro/avcsam",
    "avhrr/nasa/21cr_repro/avcspm",
    "conv/convbufr/adpsfc",
    "conv/convbufr/adpupa",
    "conv/convbufr/aircar",
    "conv/convbufr/aircft",
    "conv/convbufr/ascatt",
    "conv/convbufr/ascatw",
    "conv/convbufr/goesnd",
    "conv/convbufr/hdob",
    "conv/convbufr/proflr",
    "conv/convbufr/rassda",
    "conv/convbufr/satwnd",
    "conv/convbufr/sfcshp",
    "conv/convbufr/uprair",
    "conv/convbufr/vadwnd",
    "conv/convbufr/wdsatr",
    "conv/prepbufr",
    "conv/prepbufr.acft_profiles",
    "cris/cris",
    "cris/crisf4",
    "geo/ahicsr",
    "geo/geoimr",
    "geo/goesfv",
    "geo/goesnd",
    "geo/gsrasr",
    "geo/gsrcsr",
    "gmi/nasa/gmi_v7",
    "gps/eumetsat",
    "gps/gpsro",
    "hirs/1bhrs2",
    "hirs/1bhrs3",
    "hirs/1bhrs4",
    "hirs/eshrs3",
    "iasi/mtiasi",
    "mhs/1bmhs",
    "mhs/esmhs",
    "msu/1bmsu",
    "ozone/cfsr",
    "ozone/nasa/sbuv_v87",
    "ozone/ncep/gome",
    "ozone/ncep/mls",
    "ozone/ncep/omi",
    "ozone/ncep/ompslp",
    "ozone/ncep/ompsn8",
    "ozone/ncep/ompst8",
    "saphir/saphir",
    "seviri/sevasr",
    "seviri/sevcsr",
    "ssmi/eumetsat",
    "ssmi/ssmit",
    "ssmis/eumetsat",
    "ssmis/ssmisu",
    "ssu/1bssu",
)


@dataclass(frozen=True)
class ObjectInfo:
    """One object of the listing.

    Attributes:
        key: Object key.
        size: Size in bytes.
        etag: Entity tag.
        modified: Last-modified time.
        feed: Feed path under the tree, e.g. ``cris/crisf4`` or ``conv/convbufr/adpsfc``.
        cycle: Cycle time from the file name.
    """

    key: str
    size: int
    etag: str
    modified: pd.Timestamp
    feed: str
    cycle: pd.Timestamp


@dataclass
class ScanResult:
    """What scanning one dump found.

    Attributes:
        runs: One dict per run (columns of the ``runs`` group, without ``file``/``dx_set``).
        dx_sets: One dict per DX set: offset, length, n_messages, sha1.
        n_messages: Messages in the object.
        n_subsets: Subsets in the object's data messages.
        status: ``ok``, ``not_bufr``, ``corrupt`` (bad marker, length or end marker after
            valid messages) or ``truncated`` (cut short), each with ``: <reason>``.
        types: Sorted message types seen (category/subcategory/local subcategory).
    """

    runs: list[dict] = field(default_factory=list)
    dx_sets: list[dict] = field(default_factory=list)
    n_messages: int = 0
    n_subsets: int = 0
    status: str = "ok"
    types: list[str] = field(default_factory=list)

    @property
    def dx_sha1(self) -> str:
        """Hash of every DX set of the object, in order (empty if it has none)."""
        return "+".join(s["sha1"] for s in self.dx_sets)


# ---------------------------------------------------------------------------------------
# Listing
# ---------------------------------------------------------------------------------------


def source_store():
    """Anonymous obstore client for the NNJA bucket."""
    from obstore.store import S3Store

    return S3Store(
        BUCKET,
        region=REGION,
        skip_signature=True,
        client_options=CLIENT_OPTIONS,
        retry_config={"max_retries": 8, "retry_timeout": datetime.timedelta(minutes=10)},
    )


def feed_of(key: str) -> str | None:
    """Feed path of ``key`` (everything between the tree root and the year folder)."""
    parts = key.removeprefix(ROOT).split("/")
    for index, part in enumerate(parts):
        if re.fullmatch(r"(19|20)\d\d", part) and index >= 2:
            return "/".join(parts[:index])
    return None


def cycle_of(key: str) -> pd.Timestamp | None:
    """Cycle time in the name of ``key``, or None if the name has no valid one."""
    match = CYCLE_IN_NAME.search(key.rsplit("/", 1)[-1])
    if match is None:
        return None
    try:
        cycle = pd.Timestamp(
            datetime.datetime.strptime(match.group(1) + match.group(2), "%Y%m%d%H")
        )
    except ValueError:
        return None
    return cycle if 1900 <= cycle.year <= 2100 else None


def is_dump_name(key: str) -> bool:
    """Whether the object's name looks like a dump (a cycle in it, not a README or netCDF)."""
    return cycle_of(key) is not None and not key.endswith(NOT_BUFR_SUFFIXES)


def list_feed(
    store, feed: str, start=None, end=None, skipped: list | None = None
) -> list[ObjectInfo]:
    """List the dump objects of one feed, optionally restricted to a cycle window.

    Args:
        store: The source store.
        feed: Feed path, e.g. ``atms/atms``.
        start: First cycle to keep (inclusive); None for no limit.
        end: Last cycle to keep (inclusive); None for no limit.
        skipped: If given, receives ``(key, reason)`` for every listed object that is left
            out for its name (``no_cycle_in_name``, ``not_bufr_suffix``, ``other_feed``).

    Returns:
        The objects, sorted by cycle then key.
    """
    import obstore

    lower = pd.Timestamp(start) if start is not None else None
    upper = pd.Timestamp(end) if end is not None else None
    prefixes = [f"{ROOT}{feed}/"]
    if lower is not None and upper is not None:
        years = range(lower.year, upper.year + 1)
        prefixes = [f"{ROOT}{feed}/{year}/" for year in years]
    found = []
    for prefix in prefixes:
        for batch in obstore.list(store, prefix=prefix):
            for item in batch:
                key = item["path"]
                cycle = cycle_of(key)
                reason = None
                if cycle is None:
                    reason = "no_cycle_in_name"
                elif key.endswith(NOT_BUFR_SUFFIXES):
                    reason = "not_bufr_suffix"
                elif feed_of(key) != feed:
                    reason = "other_feed"
                if reason is not None:
                    if skipped is not None:
                        skipped.append((key, reason))
                    continue
                if (lower is not None and cycle < lower) or (upper is not None and cycle > upper):
                    continue
                found.append(
                    ObjectInfo(
                        key=key,
                        size=int(item["size"]),
                        etag=str(item.get("e_tag") or "").strip('"'),
                        modified=pd.Timestamp(item["last_modified"]).tz_convert(None),
                        feed=feed,
                        cycle=cycle,
                    )
                )
    return sorted(found, key=lambda o: (o.cycle, o.key))


# ---------------------------------------------------------------------------------------
# Scanning
# ---------------------------------------------------------------------------------------


def _run_key(header: decode.MessageHeader) -> tuple:
    return (
        header.is_dx,
        header.edition,
        header.type_key,
        header.compressed,
        header.master_version,
        header.local_version,
        None if pd.isna(header.time) else header.time.floor("h"),
    )


def runs_of(
    headers: Iterable[decode.MessageHeader], max_bytes: int = MAX_RUN_BYTES
) -> Iterator[dict]:
    """Group consecutive messages that share a type, time and format into runs.

    A run covers the bytes from its first message to the end of its last, including the pad
    bytes BUFRLIB leaves between messages (up to 16), so it is one contiguous byte range. A run
    is cut when it would pass ``max_bytes``.

    Args:
        headers: Message headers in file order.
        max_bytes: Longest run in bytes (a single longer message is a run of its own).

    Yields:
        One dict per run with the columns of the ``runs`` group.
    """
    current: dict | None = None
    key = None
    for header in headers:
        this = _run_key(header)
        if (
            current is not None
            and this == key
            and 0 <= header.offset - (current["offset"] + current["length"]) <= MAX_PAD
            and header.end - current["offset"] <= max_bytes
        ):
            current["length"] = header.end - current["offset"]
            current["n_messages"] += 1
            current["n_subsets"] += header.subsets
            if not pd.isna(header.time):
                current["time_min"] = min(current["time_min"], header.time)
                current["time_max"] = max(current["time_max"], header.time)
            continue
        if current is not None:
            yield current
        key = this
        current = {
            "offset": header.offset,
            "length": header.length,
            "n_messages": 1,
            "n_subsets": header.subsets,
            "edition": header.edition,
            "category": header.category,
            "subcategory": header.subcategory,
            "local_subcategory": header.local_subcategory,
            "master_version": header.master_version,
            "local_version": header.local_version,
            "compressed": header.compressed,
            "is_dx": header.is_dx,
            "time_min": header.time,
            "time_max": header.time,
        }
    if current is not None:
        yield current


def scan_stream(chunks: Iterable[bytes], max_bytes: int = MAX_RUN_BYTES) -> ScanResult:
    """Index one dump from its byte stream.

    Only headers are parsed and DX messages kept (the SHA-1 of a DX set), so the cost is one
    pass over the object's bytes. A dump that stops being BUFR part-way (a cut object) keeps
    the runs found so far and a ``truncated`` status.

    Args:
        chunks: The dump's bytes in order.
        max_bytes: Longest run before it is cut.

    Returns:
        The runs, DX sets and counts.
    """
    result = ScanResult()
    headers: list[decode.MessageHeader] = []
    dx_open: list[tuple[decode.MessageHeader, bytes]] = []
    types: set[str] = set()

    def close_set() -> None:
        if not dx_open:
            return
        first, last = dx_open[0][0], dx_open[-1][0]
        result.dx_sets.append(
            {
                "offset": first.offset,
                "length": last.end - first.offset,
                "n_messages": len(dx_open),
                "sha1": decode.dx_sha1(raw for _, raw in dx_open),
            }
        )
        dx_open.clear()

    try:
        for header, raw in decode.scan_messages(chunks):
            headers.append(header)
            result.n_messages += 1
            if header.is_dx:
                dx_open.append((header, raw))
                continue
            close_set()
            result.n_subsets += header.subsets
            types.add("/".join(str(v) for v in header.type_key))
    except decode.ScanError as error:
        if isinstance(error, decode.NotBufrError) and not headers:
            result.status = f"not_bufr: {error}"
        elif isinstance(error, decode.CorruptError):
            result.status = f"corrupt: {error}"
        elif not headers:
            result.status = f"not_bufr: {error}"
        else:
            result.status = f"truncated: {error}"
    close_set()
    result.types = sorted(types)
    result.runs = list(runs_of(headers, max_bytes))
    return result


@functools.lru_cache(maxsize=1)
def _default_source():
    """The anonymous bucket client of this process (built once per worker process)."""
    return source_store()


def scan_key(key: str) -> ScanResult:
    """Scan ``key`` of the NNJA bucket; the entry point of the worker processes."""
    return scan_object(_default_source(), key)


def scan_object(store, key: str) -> ScanResult:
    """Scan one dump object from the bucket as a single streamed GET."""
    import obstore

    response = obstore.get(store, key)
    return scan_stream(response.stream(min_chunk_size=STREAM_CHUNK))


# ---------------------------------------------------------------------------------------
# Store
# ---------------------------------------------------------------------------------------

FILE_COLUMNS = (
    "feed key etag status types dx_sha1".split()
    + "cycle last_modified size revision structure n_messages n_subsets n_runs run_start".split()
)


def open_repo(prefix: str = STORE_PREFIX):
    """Open or create the index repository through the configured store location."""
    from planetary_datasets.config import get_config

    return get_config().icechunk_repo(prefix)


def group_exists(session, group: str) -> bool:
    """Whether the index holds ``group`` yet."""
    import zarr
    import zarr.errors

    try:
        return group in zarr.open_group(session.store, mode="r")
    except zarr.errors.GroupNotFoundError:
        return False


def read_group(session, group: str):
    """Open one group of the index as an xarray dataset, or None if it does not exist yet.

    Only a missing group gives None; a group that exists but cannot be read raises, so a
    failure can never be mistaken for "new" and be overwritten.
    """
    import xarray as xr

    if not group_exists(session, group):
        return None
    return xr.open_zarr(session.store, group=group, consolidated=False, chunks=None)


def held_files(session) -> pd.DataFrame:
    """The ``files`` rows held (key, etag, size, revision, feed, cycle), empty if new."""
    columns = ["key", "etag", "size", "revision", "feed", "cycle", "status"]
    ds = read_group(session, "files")
    if ds is None:
        return pd.DataFrame(columns=columns)
    return ds[columns].to_dataframe()


def _group_length(session, group: str, dim: str) -> int:
    ds = read_group(session, group)
    return 0 if ds is None else int(ds.sizes[dim])


def _frame_to_dataset(frame: pd.DataFrame, dim: str):
    import xarray as xr

    data = {}
    for name in frame.columns:
        column = frame[name]
        if column.dtype == object:
            data[name] = (dim, column.astype(str).to_numpy(dtype=object))
        elif str(column.dtype).startswith("datetime64"):
            data[name] = (dim, column.to_numpy("datetime64[s]"))
        else:
            data[name] = (dim, column.to_numpy())
    return xr.Dataset(data)


def append_frame(session, group: str, dim: str, frame: pd.DataFrame, chunk: int) -> None:
    """Append rows to a group, creating it on the first call."""
    ds = _frame_to_dataset(frame, dim)
    if group_exists(session, group):
        ds.to_zarr(session.store, group=group, append_dim=dim, mode="a", consolidated=False)
        return
    encoding = {name: {"chunks": (chunk,)} for name in ds.data_vars}
    for name, variable in ds.variables.items():
        if variable.dtype.kind == "M":
            encoding[name] = {**TIME_ENCODING, "chunks": (chunk,)}
    ds.to_zarr(session.store, group=group, mode="w", encoding=encoding, consolidated=False)


def _json_attr(root, name: str, default):
    return json.loads(root.attrs[name]) if name in root.attrs else default


def ensure_root(session) -> None:
    """Write the store attributes and the first ``revisions`` entry when the store is new."""
    import zarr

    root = zarr.open_group(session.store, mode="a")
    if "revisions" in root.attrs:
        return
    root.update_attributes(
        {
            "title": "NNJA BUFR dump index (file, run and DX-table index of NOAA-NASA reanalysis "
            "observation dumps)",
            "license": LICENSE,
            "source": f"s3://{BUCKET}/{ROOT}",
            "source_url": SOURCE_URL,
            "citation": CITATION,
            "attribution": "NOAA-NASA Joint Archive (NNJA) of Observations for Earth System "
            "Reanalysis, CC BY 4.0",
            "note": "Data are read in place by byte range; this store holds only an index.",
            "structures": json.dumps({}),
            "revisions": json.dumps(
                [
                    {
                        "date": datetime.date.today().isoformat(),
                        "kind": "created",
                        "change": "store created: dumps appended in feed and cycle order",
                    }
                ]
            ),
        }
    )


def structure_id(root_state: dict, feed: str, info: ObjectInfo, scan: ScanResult) -> int:
    """Structure id of a scanned object within its feed, registering a new one.

    A structure is one content of the DX tables (the SHA-1 of the object's DX messages, in
    order). Which message types an object holds changes from cycle to cycle with the
    observations, so types do not define a structure; each structure instead records every
    type seen with the first cycle it was seen in (types are only ever added).

    Args:
        root_state: The decoded ``structures`` attribute (mutated).
        feed: Feed path.
        info: The object.
        scan: Its scan.

    Returns:
        The id: an index into the feed's list in order of first appearance, or -1 for an
        object without DX tables (nothing readable).
    """
    if not scan.dx_sets:
        return -1
    entries = root_state.setdefault(feed, [])
    entry = next((e for e in entries if e["dx_sha1"] == scan.dx_sha1), None)
    if entry is None:
        entry = {
            "id": len(entries),
            "dx_sha1": scan.dx_sha1,
            "first_key": info.key,
            "first_cycle": str(info.cycle),
            "types_first_seen": {},
        }
        entries.append(entry)
    for kind in scan.types:
        entry["types_first_seen"].setdefault(kind, str(info.cycle))
    return entry["id"]


def _worth_rescanning(held: pd.DataFrame, info: ObjectInfo, row) -> bool:
    """Whether a held unreadable dump should be scanned again.

    False when the status is ``ok``, or when the object (same etag and size) has already been
    scanned again and ended in the same status, so a dump that stays broken is not rescanned
    on every run.
    """
    status = str(getattr(row, "status", "ok"))
    if status == "ok":
        return False
    same = held[(held.key == info.key) & (held["size"] == info.size) & (held.status == status)]
    if info.etag:
        same = same[same.etag == info.etag]
    return len(same) < 2


def plan_objects(
    held: pd.DataFrame,
    listing: Sequence[ObjectInfo],
    feed: str,
    start=None,
    end=None,
    rescan: bool = False,
):
    """Split a listing into new objects, rewritten ones and held keys no longer listed.

    Args:
        held: Output of :func:`held_files`.
        listing: The objects now in the bucket, for the cycles ``start`` to ``end``.
        feed: The feed the listing is of.
        start: First cycle the listing covers (None for no limit).
        end: Last cycle the listing covers (None for no limit).
        rescan: Also plan objects held with a status other than ``ok`` (``truncated``,
            ``corrupt`` or ``not_bufr``) for a new revision, as if they had been rewritten.

    Returns:
        ``(new, rewritten, vanished)``: objects to append at revision 0, ``(object,
        old_row)`` to append at revision + 1, and keys of the feed in the store but not listed.
    """
    latest = {}
    if len(held):
        newest = held.sort_values("revision").groupby("key").tail(1)
        latest = {row.key: row for row in newest.itertuples()}
    new, rewritten = [], []
    for info in listing:
        row = latest.get(info.key)
        if row is None:
            new.append(info)
        elif int(row.size) != info.size or (row.etag and info.etag and row.etag != info.etag):
            rewritten.append((info, row))
        elif rescan and _worth_rescanning(held, info, row):
            rewritten.append((info, row))
    listed = {info.key for info in listing}
    lower = pd.Timestamp(start) if start is not None else pd.Timestamp.min
    upper = pd.Timestamp(end) if end is not None else pd.Timestamp.max
    vanished = [
        key
        for key, row in latest.items()
        if row.feed == feed and key not in listed and lower <= row.cycle <= upper
    ]
    return new, rewritten, vanished


def build_rows(
    scans: Sequence[tuple[ObjectInfo, ScanResult, int]],
    first_file: int,
    first_run: int,
    first_dx: int,
    structures: dict,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Turn scans into the rows of the three groups.

    Args:
        scans: ``(object, scan, revision)`` per object, in append order.
        first_file: Row number of the first ``files`` row to append.
        first_run: Row number of the first ``runs`` row.
        first_dx: Row number of the first ``dx_sets`` row.
        structures: The decoded ``structures`` attribute (mutated for new structures).

    Returns:
        The ``files``, ``runs`` and ``dx_sets`` frames.
    """
    files, runs, dx_rows = [], [], []
    run_at, dx_at = first_run, first_dx
    for number, (info, scan, revision) in enumerate(scans):
        structure = structure_id(structures, info.feed, info, scan)
        file_row = first_file + number
        dx_start = dx_at
        for entry in scan.dx_sets:
            dx_rows.append({"file": file_row, "structure": structure, **entry})
            dx_at += 1
        current_dx = -1
        set_ends = [(s["offset"], s["offset"] + s["length"]) for s in scan.dx_sets]
        for run in scan.runs:
            if run["is_dx"]:
                index = next((i for i, (a, b) in enumerate(set_ends) if a <= run["offset"] < b), -1)
                current_dx = dx_start + index if index >= 0 else -1
            runs.append({"file": file_row, "dx_set": current_dx, **run})
        files.append(
            {
                "feed": info.feed,
                "key": info.key,
                "etag": info.etag,
                "status": scan.status,
                "types": ",".join(scan.types),
                "dx_sha1": scan.dx_sha1,
                "cycle": info.cycle,
                "last_modified": info.modified,
                "size": info.size,
                "revision": revision,
                "structure": structure,
                "n_messages": scan.n_messages,
                "n_subsets": scan.n_subsets,
                "n_runs": len(scan.runs),
                "run_start": run_at,
            }
        )
        run_at += len(scan.runs)
    run_frame = pd.DataFrame(runs, columns=RUN_COLUMNS)
    dx_frame = pd.DataFrame(dx_rows, columns=DX_COLUMNS)
    return pd.DataFrame(files), run_frame, dx_frame


RUN_COLUMNS = (
    "file dx_set offset length n_messages n_subsets edition category subcategory "
    "local_subcategory master_version local_version compressed is_dx time_min time_max".split()
)
DX_COLUMNS = "file structure offset length n_messages sha1".split()
RUN_DTYPES = {
    "file": "int64",
    "dx_set": "int64",
    "offset": "int64",
    "length": "int64",
    "n_messages": "int32",
    "n_subsets": "int64",
    "edition": "int8",
    "category": "int16",
    "subcategory": "int16",
    "local_subcategory": "int16",
    "master_version": "int16",
    "local_version": "int16",
    "compressed": "bool",
    "is_dx": "bool",
}


def _typed_runs(frame: pd.DataFrame) -> pd.DataFrame:
    frame = frame.astype(RUN_DTYPES)
    for name in ("time_min", "time_max"):
        frame[name] = pd.to_datetime(frame[name]).astype("datetime64[s]")
    return frame


def _typed_files(frame: pd.DataFrame) -> pd.DataFrame:
    frame = frame.astype(
        {
            "size": "int64",
            "revision": "int16",
            "structure": "int16",
            "n_messages": "int64",
            "n_subsets": "int64",
            "n_runs": "int32",
            "run_start": "int64",
        }
    )
    frame["cycle"] = pd.to_datetime(frame["cycle"]).astype("datetime64[s]")
    frame["last_modified"] = pd.to_datetime(frame["last_modified"]).astype("datetime64[s]")
    return frame


def _same_object(info: ObjectInfo, row) -> bool:
    """Whether a held row describes the object as listed now (same size and etag)."""
    return int(row.size) == info.size and (not row.etag or not info.etag or row.etag == info.etag)


def _entry_id(entry: dict) -> tuple:
    """Identity of a log or ledger entry: what it is about, not when it was written."""
    return tuple(entry.get(k) for k in ("kind", "key", "revision", "reason"))


def commit_batch(
    repo,
    scans: Sequence[tuple[ObjectInfo, ScanResult, int]],
    revision_log: Sequence[dict],
    message: str,
    ledger: Sequence[dict] = (),
) -> None:
    """Append one batch of scanned objects to the store in a single commit.

    Entries of ``revision_log`` and ``ledger`` that the root attributes already hold (same
    kind, key and revision/reason) are not added again. Objects that scanned as anything but
    ``ok`` get a ledger entry of their own, flagged for rescan.
    """
    import icechunk
    import zarr

    ledger = list(ledger) + [
        {
            "date": datetime.date.today().isoformat(),
            "kind": scan.status.split(":")[0],
            "key": info.key,
            "revision": revision,
            "reason": scan.status.partition(": ")[2],
            "rescan": True,
        }
        for info, scan, revision in scans
        if scan.status != "ok"
    ]
    if not scans and not revision_log and not ledger:
        return
    session = repo.writable_session("main")
    ensure_root(session)
    root = zarr.open_group(session.store, mode="a")
    structures = _json_attr(root, "structures", {})
    files, runs, dx_sets = build_rows(
        scans,
        _group_length(session, "files", "file"),
        _group_length(session, "runs", "run"),
        _group_length(session, "dx_sets", "dx_set"),
        structures,
    )
    if len(files):
        append_frame(session, "files", "file", _typed_files(files), FILE_CHUNK)
    if len(runs):
        append_frame(session, "runs", "run", _typed_runs(runs), RUN_CHUNK)
    if len(dx_sets):
        dx_sets = dx_sets.astype(
            {"file": "int64", "structure": "int16", "offset": "int64", "length": "int64"}
        )
        append_frame(session, "dx_sets", "dx_set", dx_sets, FILE_CHUNK)
    root = zarr.open_group(session.store, mode="a")
    if structures != _json_attr(root, "structures", {}):
        root.attrs["structures"] = json.dumps(structures)
    for name, entries in (("revisions", revision_log), ("ledger", ledger)):
        held = _json_attr(root, name, [])
        seen = {_entry_id(entry) for entry in held}
        fresh = []
        for entry in entries:
            if _entry_id(entry) not in seen:
                seen.add(_entry_id(entry))
                fresh.append(entry)
        if fresh:
            root.attrs[name] = json.dumps(held + fresh)
    if not session.has_uncommitted_changes:
        return
    session.commit(message, rebase_with=icechunk.ConflictDetector())


def index_feed(
    repo,
    store,
    feed: str,
    start=None,
    end=None,
    workers: int = WORKERS,
    limit: int | None = None,
    rescan: bool = False,
) -> dict:
    """Index the dumps of one feed that the store does not hold (or holds under another etag).

    Args:
        repo: The index repository.
        store: Source store, or None for the anonymous NNJA bucket, in which case the dumps
            are scanned in ``workers`` processes (the scan is CPU-bound Python); a given
            store is scanned in threads.
        feed: Feed path.
        start: First cycle, or None.
        end: Last cycle, or None.
        workers: Objects scanned at once.
        limit: Stop after this many objects (for samples).
        rescan: Scan again the held dumps whose status is ``truncated`` or ``not_bufr`` (each
            becomes a new revision), e.g. after the object was completed.

    Returns:
        Counts: ``listed``, ``new``, ``rewritten``, ``vanished``, ``skipped`` (names left
            out), ``unreadable`` (objects scanned as ``truncated`` or ``not_bufr`` now) and
            ``bytes_streamed``. Skipped names and unreadable dumps are also written to the
            root ``ledger`` attribute, the latter flagged ``rescan``.
    """
    skipped: list[tuple[str, str]] = []
    listing = list_feed(store or source_store(), feed, start, end, skipped)
    session = repo.readonly_session("main")
    held = held_files(session)
    new, rewritten, vanished = plan_objects(held, listing, feed, start, end, rescan)
    todo = [(info, 0) for info in new] + [(info, int(row.revision) + 1) for info, row in rewritten]
    todo.sort(key=lambda item: (item[0].cycle, item[0].key))
    if limit is not None:
        todo = todo[:limit]
    counts = {
        "listed": len(listing),
        "new": len(new),
        "rewritten": len(rewritten),
        "vanished": len(vanished),
        "skipped": len(skipped),
        "unreadable": 0,
        "bytes_streamed": 0,
    }
    logger.info(
        f"{feed}: {len(listing)} listed, {len(new)} new, {len(rewritten)} rewritten, "
        f"{len(vanished)} vanished"
    )
    today = datetime.date.today().isoformat()
    log = [
        {
            "date": today,
            "kind": "rescanned" if _same_object(info, row) else "rewritten",
            "key": info.key,
            "revision": int(row.revision) + 1,
            "previous_etag": row.etag,
            "previous_size": int(row.size),
            "etag": info.etag,
            "size": info.size,
        }
        for info, row in rewritten
        if (info, int(row.revision) + 1) in todo
    ]
    last_revision = held.groupby("key").revision.max() if len(held) else {}
    log += [
        {"date": today, "kind": "vanished", "key": key, "revision": int(last_revision[key])}
        for key in vanished
    ]
    pending_log = log
    pending_ledger = [
        {"date": today, "kind": "skipped", "key": key, "reason": reason, "rescan": False}
        for key, reason in skipped
    ]
    for at in range(0, len(todo), COMMIT_FILES):
        batch = todo[at : at + COMMIT_FILES]
        keys = [info.key for info, _ in batch]
        if store is None:
            with ProcessPoolExecutor(workers) as pool:
                results = list(pool.map(scan_key, keys))
        else:
            with ThreadPoolExecutor(workers) as pool:
                results = list(pool.map(lambda key: scan_object(store, key), keys))
        scans = [(info, scan, revision) for (info, revision), scan in zip(batch, results)]
        counts["bytes_streamed"] += sum(info.size for info, _ in batch)
        commit_batch(
            repo,
            scans,
            pending_log,
            f"{feed}: {len(batch)} dumps {batch[0][0].cycle:%Y-%m-%d %Hz}.."
            f"{batch[-1][0].cycle:%Y-%m-%d %Hz}",
            pending_ledger,
        )
        counts["unreadable"] += sum(scan.status != "ok" for _, scan, _ in scans)
        pending_log, pending_ledger = [], []
        logger.info(f"{feed}: committed {at + len(batch)}/{len(todo)} dumps")
    if pending_log or pending_ledger:
        commit_batch(repo, [], pending_log, f"{feed}: log", pending_ledger)
    return counts


# ---------------------------------------------------------------------------------------
# Reader
# ---------------------------------------------------------------------------------------


def select_runs(
    session,
    feed: str,
    start,
    end,
    category: int | None = None,
    subcategory: int | None = None,
    revision: int | None = None,
):
    """Find the runs of a feed that may hold data in a window.

    Dumps hold observations within three hours of their cycle, and the run time is the message
    reference time, so a run is kept when its time is inside the window widened by
    ``OBS_MARGIN`` (three hours). Runs without a time are always kept.

    Args:
        session: A read session on the index.
        feed: Feed path.
        start: Window start.
        end: Window end.
        category: Keep only this data category (the NCEP message type, e.g. 21 for
            ``1bamua``; the type numbers are in the feed's ``types`` column), or all data
            categories if None.
        subcategory: Keep only this local subcategory, or all if None.
        revision: Revision of the objects to use; the newest if None.

    Returns:
        ``(files, runs, dx_sets)`` frames: the selected dumps (with their ``file`` row
        number as index), the data runs to fetch and the DX sets of those dumps.
    """
    start, end = pd.Timestamp(start), pd.Timestamp(end)
    files = read_group(session, "files")
    if files is None:
        raise LookupError("the index store is empty")
    frame = files[
        ["feed", "key", "cycle", "revision", "size", "run_start", "n_runs"]
    ].to_dataframe()
    frame = frame[
        (frame.feed == feed)
        & (frame.cycle >= start - pd.Timedelta(hours=4))
        & (frame.cycle <= end + pd.Timedelta(hours=4))
    ]
    if revision is None:
        frame = frame.sort_values("revision").groupby("key").tail(1)
    else:
        frame = frame[frame.revision == revision]
    runs_ds = read_group(session, "runs")
    pieces = []
    for number, row in frame.iterrows():
        block = runs_ds.isel(run=slice(int(row.run_start), int(row.run_start) + int(row.n_runs)))
        pieces.append(block.to_dataframe().assign(file=number))
    if not pieces:
        return frame, pd.DataFrame(columns=RUN_COLUMNS), pd.DataFrame()
    runs = pd.concat(pieces)
    runs = runs[~runs.is_dx & (runs.n_subsets > 0)]
    inside = (runs.time_max >= start - OBS_MARGIN) & (runs.time_min <= end + OBS_MARGIN)
    runs = runs[inside | runs.time_min.isna() | runs.time_max.isna()]
    if category is not None:
        runs = runs[runs.category == category]
    if subcategory is not None:
        runs = runs[runs.local_subcategory == subcategory]
    dx = read_group(session, "dx_sets").to_dataframe()
    return frame, runs, dx.loc[sorted(set(runs.dx_set[runs.dx_set >= 0]))]


def fetch_ranges(store, key: str, spans: Sequence[tuple[int, int]]) -> list[bytes]:
    """Fetch byte ranges ``(offset, length)`` of one object, in order."""
    import obstore

    starts = [offset for offset, _ in spans]
    ends = [offset + length for offset, length in spans]
    return [bytes(b) for b in obstore.get_ranges(store, key, starts=starts, ends=ends)]


def read(
    feed: str,
    start,
    end,
    category: int | None = None,
    subcategory: int | None = None,
    session=None,
    store=None,
    revision: int | None = None,
    max_runs: int | None = None,
    max_messages: int | None = None,
) -> pd.DataFrame:
    """Decode the BUFR messages of a feed in a time window, fetching only what is needed.

    For every selected dump it makes one ranged GET for its DX tables and one per selected run
    (neighbouring runs are not merged). Rows are filtered to the window by their observation
    time (``YEAR``/``MNTH``/``DAYS``/``HOUR`` elements); rows without a decodable time are
    dropped.

    Args:
        feed: Feed path, e.g. ``atms/atms``.
        start: Window start.
        end: Window end.
        category: Data category of the messages to read (None for all).
        subcategory: Local subcategory (None for all).
        session: Read session on the index; the configured store's ``main`` by default.
        store: Source store; the anonymous NNJA bucket by default.
        revision: Dump revision (None for the newest).
        max_runs: Read at most this many runs (for samples).
        max_messages: Decode at most this many messages of each run (for samples).

    Returns:
        One row per subset: ``key``, ``offset`` of its message, ``subset`` number, ``cycle``,
        ``time`` (observation time) and one column per element
        mnemonic. Elements that repeat inside a subset hold lists.
    """
    session = session or open_repo().readonly_session("main")
    store = store or source_store()
    files, runs, dx_sets = select_runs(session, feed, start, end, category, subcategory, revision)
    if max_runs is not None:
        runs = runs.iloc[:max_runs]
    frames = []
    for file_row, group in runs.groupby("file", sort=True):
        info = files.loc[file_row]
        frames.append(read_runs(store, info, group, dx_sets, max_messages))
    out = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
    if len(out):
        out = out.astype({"offset": "int64", "subset": "int32"})
        out["time"] = decode.observation_time(out)
        keep = (out["time"] >= pd.Timestamp(start)) & (out["time"] <= pd.Timestamp(end))
        out = out[keep].reset_index(drop=True)
    return out


def read_runs(
    store, info, runs: pd.DataFrame, dx_sets: pd.DataFrame, max_messages: int | None = None
) -> pd.DataFrame:
    """Fetch and decode the given runs of one dump.

    Args:
        store: Source store.
        info: The dump's ``files`` row (needs ``key`` and ``cycle``).
        runs: The runs to read, with their ``dx_set`` rows.
        dx_sets: The ``dx_sets`` frame covering them.
        max_messages: Decode at most this many messages from the start of each run (for
            samples; the whole run is still fetched).

    Returns:
        The decoded subsets of the runs, in file order.
    """
    out = []
    by_set = runs.groupby("dx_set", sort=True)
    for set_row, group in by_set:
        if set_row < 0 or set_row not in dx_sets.index:
            logger.warning(f"{info.key}: {len(group)} runs have no DX tables; skipped")
            continue
        dx = dx_sets.loc[set_row]
        spans = [(int(dx.offset), int(dx.length))] + [
            (int(r.offset), int(r.length)) for r in group.itertuples()
        ]
        blobs = fetch_ranges(store, info.key, spans)
        tables = decode.dx_tables([m for _, m in decode.split_messages(blobs[0], spans[0][0])])
        decoder = decode.BufrDecoder(tables)
        for (offset, _), blob in zip(spans[1:], blobs[1:]):
            messages = decode.split_messages(blob, offset)[:max_messages]
            frame = decode.decode_messages(decoder, messages)
            if frame.empty:
                continue
            frame.insert(0, "cycle", info.cycle)
            frame.insert(0, "key", info.key)
            out.append(frame)
    return pd.concat(out, ignore_index=True) if out else pd.DataFrame()


# ---------------------------------------------------------------------------------------
# Command line
# ---------------------------------------------------------------------------------------


def main(argv=None) -> None:
    """Command line: ``index`` a feed or ``read`` a window."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)
    index = sub.add_parser("index", help="index the dumps of a feed")
    index.add_argument("--feed", action="append", required=True)
    index.add_argument("--start")
    index.add_argument("--end")
    index.add_argument("--limit", type=int)
    index.add_argument("--workers", type=int, default=WORKERS)
    reader = sub.add_parser("read", help="decode a window")
    reader.add_argument("--feed", required=True)
    reader.add_argument("--start", required=True)
    reader.add_argument("--end", required=True)
    reader.add_argument("--category", type=int)
    reader.add_argument("--subcategory", type=int)
    reader.add_argument("--max-runs", type=int)
    reader.add_argument("--max-messages", type=int)
    args = parser.parse_args(argv)
    if args.command == "index":
        repo = open_repo()
        for feed in args.feed:
            print(index_feed(repo, None, feed, args.start, args.end, args.workers, args.limit))
    else:
        frame = read(
            args.feed,
            args.start,
            args.end,
            args.category,
            args.subcategory,
            max_runs=args.max_runs,
            max_messages=args.max_messages,
        )
        print(frame.iloc[:, :14].head(10).to_string())
        print(f"{len(frame)} subsets")


if __name__ == "__main__":
    main()
