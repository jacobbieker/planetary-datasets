"""Australian weather radar volumes (rq0 Level 1, ODIM_H5 PVOL) referenced in place.

Source: the Bureau of Meteorology / Monash University radar archive on NCI THREDDS,
``https://thredds.nci.org.au/thredds/fileServer/rq0/<site>/<year>/vol/
<site>_<YYYYMMDD>.pvol.zip``
(anonymous HTTPS with Range). One zip a day per radar (87 radars listed, 1993 on, about 3 days
behind), each holding one ODIM_H5 volume every 5 or 6 minutes as
``<site>_<YYYYMMDD>_<HHMMSS>.pvol.h5`` (``H5rad 2.4``, 12 quantities, 14 sweeps, every
quantity-sweep one whole-array deflate chunk; 5-6 MB each). Level 1 only: it is CC BY 4.0
(``rq0_level1_license-cc4.pdf``).
Level 2, which is CC BY-NC, is never read here.

The zip entries are deflated, so the HDF5 chunks inside them have no byte range of their own.
A quantity-sweep is therefore one virtual chunk covering the whole zip entry of its volume
(local header and deflate stream, found from the zip central directory), and the array's
``odim-zip-member`` codec inflates the entry, opens the HDF5 file in memory and returns the
codes of that quantity and sweep. Codes, gains and offsets stay the source's; nothing is
quantized or masked. Stores are laid out like the other ODIM stores
(:mod:`planetary_datasets.providers.odim.pvol`): per radar one
``bkr/precipradar/rq0/<site>.icechunk``, ``<site>`` being the NCI radar number.

Reading one quantity-sweep costs the whole volume entry (about 4 MB: one range GET, one
inflate and one HDF5 open); the store records this in its ``read_cost`` attribute. A reader
must import this module (it registers the codec) before opening the store.

Attribution: "Australian Bureau of Meteorology and Monash University, rq0 Level 1 radar
volumes, NCI Australia, CC BY 4.0 (https://doi.org/10.25914/508X-9A12)".
"""

from __future__ import annotations

import argparse
import datetime as dt
import io
import os
import re
import struct
import urllib.error
import urllib.request
import zlib
from collections.abc import Callable
from dataclasses import dataclass, field
from xml.etree import ElementTree

import numpy as np
import pandas as pd
from loguru import logger

from planetary_datasets.providers.nexrad import ledger
from planetary_datasets.providers.odim import pvol

HOST = "https://thredds.nci.org.au/thredds"
SOURCE = f"{HOST}/fileServer/rq0/"
CATALOG = f"{HOST}/catalog/rq0/"
STORE = "bkr/precipradar/rq0/{site}.icechunk"
CODEC = "odim-zip-member"
LICENSE = "CC-BY-4.0"
ATTRIBUTION = (
    "Australian Bureau of Meteorology and Monash University, rq0 Level 1 radar volumes, "
    "NCI Australia, CC BY 4.0 (https://doi.org/10.25914/508X-9A12)"
)
READ_COST = (
    "every quantity-sweep is one virtual chunk spanning its volume's whole zip entry "
    "(about 4 MB): one range GET, an inflate and an in-memory HDF5 open per read, whichever "
    "quantity or sweep is wanted"
)
FORWARD_START = pd.Timestamp("2027-01-01T00:00:00")
#: A day's zip is indexed once it was last modified this long ago (it is written whole,
#: about a day after the day ends); a zip rewritten later breaks its references' checksums.
FORWARD_SETTLE = dt.timedelta(hours=6)
FORWARD_START_DAYS = 6
FORWARD_RELIST_DAYS = 6
SITE = re.compile(r"^\d{1,3}$")
MEMBER = re.compile(r"^(?P<site>\d+)_(?P<day>\d{8})_(?P<time>\d{6})\.pvol\.h5$")
ZIP_NAME = re.compile(r"^(?P<site>\d+)_(?P<day>\d{8})\.pvol\.zip$")
LOCAL_HEADER = struct.Struct("<4s2xHH4xIIIHH")
TAIL = 65536
#: Most simultaneous connections to the server; the radar ingest never opens more.
MAX_WORKERS = 20
USER_AGENT = ledger.USER_AGENT


class ZipError(ValueError):
    """The zip archive is not one this module can reference."""


@dataclass(frozen=True)
class Entry:
    """One zip entry: where its local header starts and what the entry spans."""

    offset: int
    length: int
    size: int
    method: int


@dataclass
class Source:
    """The anonymous HTTPS client, with the catalogue and zip directories it has read."""

    timeout: float = 120.0
    sites: list[str] | None = None
    zips: dict[str, dict[str, tuple[pd.Timestamp, dict[str, Entry]]]] = field(default_factory=dict)
    catalogs: dict[tuple[str, int], dict[str, pd.Timestamp]] = field(default_factory=dict)

    def request(
        self, url: str, byte_range: str | None = None, method: str = "GET"
    ) -> tuple[bytes, dict]:
        """One GET (or HEAD) with the answer's headers; ``RuntimeError`` carries a failed status."""
        headers = {"User-Agent": USER_AGENT}
        if byte_range:
            headers["Range"] = f"bytes={byte_range}"

        def once():
            try:
                with urllib.request.urlopen(
                    urllib.request.Request(url, headers=headers, method=method),
                    timeout=self.timeout,
                ) as response:
                    if byte_range and method == "GET" and response.status != 206:
                        raise RuntimeError(f"{url}: status {response.status} for a range")
                    return response.read(), dict(response.headers)
            except urllib.error.HTTPError as exc:
                raise RuntimeError(f"{url}: status {exc.code}") from exc

        return ledger.with_retries(once, tries=10, cap=60.0)


def store_prefix(site: str) -> str:
    """The store prefix of one radar (its NCI radar number)."""
    if not SITE.fullmatch(site):
        raise ValueError(f"not an rq0 radar number: {site!r}")
    return STORE.format(site=site)


def open_site_repo(site: str, config=None, create: bool = True):
    """Open (or create) the store of one radar with its anonymous HTTPS container."""
    from planetary_datasets.providers.virtualized.virtual_repo import open_virtual_repo

    register_codec()
    return open_virtual_repo(
        store_prefix(site),
        virtual_buckets=SOURCE,
        split_size=288,
        split_dim="time",
        config=config,
        create=create,
    )


def list_sites(source: Source) -> list[str]:
    """The radar numbers of the Level 1 catalogue."""
    if source.sites is None:
        body, _ = source.request(f"{CATALOG}catalog.xml")
        found = re.findall(rb'ID="rq0/(\d+)"', body)
        source.sites = sorted({f.decode() for f in found}, key=int)
    return source.sites


def _year_catalog(source: Source, site: str, year: int) -> dict[str, pd.Timestamp]:
    """The zip names of ``site`` in ``year`` with their modified times (empty if none)."""
    if (site, year) not in source.catalogs:
        try:
            body, _ = source.request(f"{CATALOG}{site}/{year}/vol/catalog.xml")
        except RuntimeError as exc:
            if "status 404" not in str(exc):
                raise
            body = b""
        found = {}
        for element in ElementTree.fromstring(body).iter() if body else ():
            name = element.get("name", "")
            if not element.tag.endswith("dataset") or not name.endswith(".pvol.zip"):
                continue
            dates = [
                d.text for d in element if d.tag.endswith("date") and d.get("type") == "modified"
            ]
            if len(dates) == 1 and dates[0]:
                found[name] = pd.Timestamp(dates[0]).tz_localize(None)
        source.catalogs[(site, year)] = found
    return source.catalogs[(site, year)]


def read_directory(source: Source, url: str) -> dict[str, Entry]:
    """The entries of a remote zip from its central directory (two range GETs at most).

    Raises:
        ZipError: The archive is zip64, encrypted, or its directory is not where it says.
    """
    _, headers = source.request(url, method="HEAD")
    total = int({k.lower(): v for k, v in headers.items()}["content-length"])
    tail, _ = source.request(url, f"{max(total - TAIL, 0)}-{total - 1}")
    at = tail.rfind(b"PK\x05\x06")
    if at < 0:
        raise ZipError(f"{url}: no end of central directory")
    count, cd_size, cd_offset = struct.unpack("<HII", tail[at + 10 : at + 20])
    if 0xFFFFFFFF in (cd_size, cd_offset) or count == 0xFFFF:
        raise ZipError(f"{url}: zip64 is not referenced")
    start = total - len(tail)
    if cd_offset >= start:
        directory = tail[cd_offset - start : cd_offset - start + cd_size]
    else:
        directory, _ = source.request(url, f"{cd_offset}-{cd_offset + cd_size - 1}")
    entries = []
    at = 0
    while at < len(directory):
        if directory[at : at + 4] != b"PK\x01\x02":
            break
        flags, method = struct.unpack("<HH", directory[at + 8 : at + 12])
        compressed, size, name_len, extra_len, comment_len = struct.unpack(
            "<IIHHH", directory[at + 20 : at + 34]
        )
        (offset,) = struct.unpack("<I", directory[at + 42 : at + 46])
        if flags & 1:
            raise ZipError(f"{url}: encrypted entry")
        if 0xFFFFFFFF in (compressed, size, offset):
            raise ZipError(f"{url}: zip64 entry")
        name = directory[at + 46 : at + 46 + name_len].decode("utf-8", "replace")
        entries.append((offset, name, size, method))
        at += 46 + name_len + extra_len + comment_len
    if len(entries) != count:
        raise ZipError(f"{url}: directory lists {len(entries)} entries, header says {count}")
    entries.sort()
    ends = [e[0] for e in entries[1:]] + [cd_offset]
    return {
        name: Entry(offset, end - offset, size, method)
        for (offset, name, size, method), end in zip(entries, ends)
    }


def inflate_entry(raw: bytes, name: str | None = None) -> bytes:
    """The file inside bytes that start at a zip local header and end at or after its data.

    The inflated size and CRC-32 are checked against the entry's own (local header, or the
    data descriptor after the deflate stream), so a damaged or swapped entry raises.

    Raises:
        ZipError: The bytes do not start with a local header, use a method but deflate and
            store, are truncated, or do not match the entry's size or CRC-32.
    """
    if len(raw) < LOCAL_HEADER.size:
        raise ZipError("short zip entry")
    signature, flags, method, crc, _, size, name_len, extra_len = LOCAL_HEADER.unpack(
        raw[: LOCAL_HEADER.size]
    )
    if signature != b"PK\x03\x04":
        raise ZipError("not a zip local header")
    if flags & 1:
        raise ZipError("encrypted entry")
    if name is not None and raw[LOCAL_HEADER.size : LOCAL_HEADER.size + name_len] != name.encode():
        raise ZipError(f"the entry is not {name}")
    data = raw[LOCAL_HEADER.size + name_len + extra_len :]
    if method == 0:
        if flags & 8:
            raise ZipError("stored entry with a data descriptor")
        out, rest = data[:size], b""
        if len(out) != size:
            raise ZipError("truncated stored entry")
    elif method == 8:
        inflater = zlib.decompressobj(-15)
        try:
            out = inflater.decompress(data)
        except zlib.error as exc:
            raise ZipError(f"corrupt deflate stream: {exc}") from exc
        if not inflater.eof:
            raise ZipError("truncated deflate stream")
        rest = inflater.unused_data
    else:
        raise ZipError(f"zip method {method}")
    if flags & 8:
        if rest[:4] == b"PK\x07\x08":
            rest = rest[4:]
        if len(rest) < 12:
            raise ZipError("truncated data descriptor")
        crc, _, size = struct.unpack("<III", rest[:12])
    if len(out) != size:
        raise ZipError(f"inflated {len(out)} bytes, the entry says {size}")
    if zlib.crc32(out) != crc:
        raise ZipError("CRC-32 of the inflated entry does not match")
    return out


def _entry_key(site: str, day: str, member: str) -> str:
    return f"{site}/{day[:4]}/vol/{site}_{day}.pvol.zip#{member}"


def list_site_days(site: str, days, source: Source | None = None) -> pd.DataFrame:
    """The volumes of ``site`` in the zips of the given UTC days, time ascending.

    ``key`` is ``<zip path under the source>#<entry name>``; ``size`` is the file's
    inflated size and ``last_modified`` the zip's. Entries that are not volumes
    (``_file_list``) are left out. Days without a zip are skipped.
    """
    source = source if source is not None else Source()
    rows = []
    for day in days:
        name = f"{site}_{day:%Y%m%d}.pvol.zip"
        modified = _year_catalog(source, site, day.year).get(name)
        if modified is None:
            continue
        url = f"{SOURCE}{site}/{day.year}/vol/{name}"
        held = source.zips.setdefault(site, {}).get(name)
        if held is None or held[0] != modified:
            held = (modified, read_directory(source, url))
            source.zips[site][name] = held
        for member, entry in held[1].items():
            match = MEMBER.fullmatch(member)
            if not match or match["site"] != site or match["day"] != f"{day:%Y%m%d}":
                continue
            time = dt.datetime.strptime(match["day"] + match["time"], "%Y%m%d%H%M%S")
            rows.append(
                {
                    "key": _entry_key(site, match["day"], member),
                    "time": pd.Timestamp(time),
                    "size": entry.size,
                    "last_modified": modified.floor("s"),
                }
            )
    frame = pd.DataFrame(rows, columns=["key", "time", "size", "last_modified"])
    return frame.sort_values(["time", "key"]).reset_index(drop=True)


def _entry(source: Source, key: str) -> Entry:
    path, _, member = key.partition("#")
    site, _, _ = path.partition("/")
    name = path.rpartition("/")[2]
    try:
        return source.zips[site][name][1][member]
    except KeyError:
        url = f"{SOURCE}{path}"
        directory = read_directory(source, url)
        source.zips.setdefault(site, {})[name] = (pd.Timestamp(0), directory)
        return directory[member]


def fetch(key: str, source: Source) -> bytes:
    """The inflated ODIM_H5 file of a listed volume (one range GET of its zip entry)."""
    path, _, _ = key.partition("#")
    entry = _entry(source, key)
    last = entry.offset + entry.length - 1
    raw, _ = source.request(f"{SOURCE}{path}", f"{entry.offset}-{last}")
    return inflate_entry(raw, key.partition("#")[2])


def index_row(row, source: Source, fetcher: Callable = fetch) -> pvol.Indexed:
    """:func:`pvol.index_row` with every quantity-sweep one chunk over the volume's zip entry."""
    entry = _entry(source, row.key)

    def index(raw: bytes) -> pvol.VolumeIndex:
        volume = pvol.index_volume(raw)
        for sweep in volume.sweeps:
            for name, held in sweep.quantities.items():
                sweep.quantities[name] = pvol.QuantityIndex(
                    dtype=held.dtype,
                    chunks=(sweep.nrays, sweep.nbins),
                    filters=((pvol.ZIP_MEMBER, ()),),
                    fill_value=held.fill_value,
                    scale=held.scale,
                    refs=[(0, 0, entry.offset, entry.length)],
                )
        return volume

    return pvol.index_row(row, source, fetcher, index=index)


def read_quantity(
    raw: bytes, quantity: str, elangle: str, rscale: float, nrays: int = 0, nbins: int = 0
) -> np.ndarray:
    """The codes of one quantity of the sweep at ``elangle`` (``%05.2f`` text) and ``rscale``.

    ``nrays`` and ``nbins``, when not 0, also have to match (the sweep group variant).

    Raises:
        ZipError: No sweep, or more than one, matches, or the sweep lacks the quantity.
    """
    import h5py

    with h5py.File(io.BytesIO(raw), "r") as h5:
        found = []
        for name in h5:
            if not re.fullmatch(r"dataset\d+", name):
                continue
            where = h5[name]["where"].attrs
            if f"{float(where['elangle']):05.2f}" != elangle or float(where["rscale"]) != rscale:
                continue
            if (nrays and int(where["nrays"]) != nrays) or (nbins and int(where["nbins"]) != nbins):
                continue
            for data_name in h5[name]:
                if not data_name.startswith("data"):
                    continue
                label = h5[name][data_name]["what"].attrs["quantity"]
                if pvol._text(label) == quantity:
                    found.append(h5[name][data_name]["data"][:])
        if len(found) != 1:
            raise ZipError(f"{len(found)} sweeps of {elangle} deg {rscale} m hold {quantity}")
        return found[0]


def _codec_class():
    from dataclasses import replace

    from zarr.abc.codec import ArrayBytesCodec
    from zarr.core.buffer import NDBuffer

    @dataclass(frozen=True)
    class OdimZipMember(ArrayBytesCodec):
        """Decode-only Zarr v3 codec: one quantity-sweep out of a zipped ODIM_H5 volume."""

        quantity: str = "DBZH"
        elangle: str = "00.50"
        rscale: float = 250.0
        nrays: int = 0
        nbins: int = 0
        is_fixed_size = False

        @classmethod
        def from_dict(cls, data: dict) -> "OdimZipMember":
            config = dict(data.get("configuration", {}))
            return cls(
                quantity=str(config["quantity"]),
                elangle=str(config["elangle"]),
                rscale=float(config["rscale"]),
                nrays=int(config.get("nrays", 0)),
                nbins=int(config.get("nbins", 0)),
            )

        def to_dict(self) -> dict:
            return {
                "name": CODEC,
                "configuration": {
                    "quantity": self.quantity,
                    "elangle": self.elangle,
                    "rscale": self.rscale,
                    "nrays": self.nrays,
                    "nbins": self.nbins,
                },
            }

        def evolve_from_array_spec(self, array_spec) -> "OdimZipMember":
            return replace(self)

        async def _decode_single(self, chunk_bytes, chunk_spec) -> NDBuffer:
            shape = tuple(chunk_spec.shape)
            codes = read_quantity(
                inflate_entry(chunk_bytes.to_bytes()),
                self.quantity,
                self.elangle,
                self.rscale,
                self.nrays,
                self.nbins,
            )
            dtype = chunk_spec.dtype.to_native_dtype()
            if codes.shape != shape[-2:] or codes.dtype != dtype:
                raise ZipError(f"{self.quantity}: {codes.shape} {codes.dtype}, array {shape}")
            return chunk_spec.prototype.nd_buffer.from_numpy_array(codes.reshape(shape))

        async def _encode_single(self, chunk_array, chunk_spec):
            raise NotImplementedError(f"{CODEC} is decode-only: chunks are zip entries")

        def compute_encoded_size(self, input_byte_length: int, chunk_spec) -> int:
            raise NotImplementedError

    return OdimZipMember


_CODEC_CLASS = None


def register_codec():
    """Register the ``odim-zip-member`` codec with zarr (once); returns the class."""
    global _CODEC_CLASS
    from zarr.registry import get_codec_class
    from zarr.registry import register_codec as register

    if _CODEC_CLASS is None:
        try:
            _CODEC_CLASS = get_codec_class(CODEC)
        except (KeyError, ValueError):
            _CODEC_CLASS = _codec_class()
            register(CODEC, _CODEC_CLASS)
    return _CODEC_CLASS


def member_codec(group_name: str, quantity: str, layout: dict):
    """The codec of ``quantity`` in the sweep group ``sweep_<elangle>_<rscale>m[_vN]``."""
    match = re.fullmatch(r"sweep_(-?\d+\.\d\d)_([0-9.e+-]+)m(?:_v\d+)?", group_name)
    if not match:
        raise ValueError(f"not a sweep group name: {group_name!r}")
    return register_codec()(
        quantity=quantity,
        elangle=match[1],
        rscale=float(layout.get("rscale", match[2])),
        nrays=int(layout.get("nrays", 0)),
        nbins=int(layout.get("nbins", 0)),
    )


def _set_attribution(repo, site: str) -> None:
    import zarr

    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="a")
    wanted = {
        "license": LICENSE,
        "attribution": ATTRIBUTION,
        "source": SOURCE,
        "level": "Level 1 (CC BY 4.0); Level 2 (CC BY-NC) is not included",
        "radar_number": site,
        "read_cost": READ_COST,
        "codec": f"{CODEC} (planetary_datasets.providers.odim.rq0.register_codec)",
    }
    if all(root.attrs.get(k) == v for k, v in wanted.items()):
        return
    root.attrs.update(wanted)
    session.commit("rq0 attribution")


def check_workers(workers: int) -> int:
    """``workers`` if it is 1..MAX_WORKERS, else ValueError."""
    if not 1 <= workers <= MAX_WORKERS:
        raise ValueError(f"workers must be 1..{MAX_WORKERS}, not {workers}")
    return workers


def forward(
    site: str,
    repo=None,
    now: dt.datetime | None = None,
    source: Source | None = None,
    lister: Callable = list_site_days,
    fetcher: Callable = fetch,
    start=FORWARD_START,
    workers: int = 16,
    retry_problems: bool = False,
    retry_read_failed: bool = False,
) -> dict:
    """Reference the settled days of ``site`` after its store's newest volume, a commit a day.

    Lists from the day of the newest volume (the last :data:`FORWARD_START_DAYS` days for a
    new store), never before ``start``, and indexes the zips last modified at least
    :data:`FORWARD_SETTLE` ago; the :data:`FORWARD_RELIST_DAYS` days before the newest
    volume's day are listed again, so volumes that arrive late reach ``/late``.

    Raises:
        ValueError: The store records another start, or holds volumes and records none.
    """
    import zarr
    from zarr.errors import GroupNotFoundError

    check_workers(workers)
    now = now or dt.datetime.now(dt.timezone.utc)
    today = now.date()
    repo = repo or open_site_repo(site)
    try:
        pvol.refuse_start(zarr.open_group(repo.readonly_session("main").store, mode="r"), start)
    except GroupNotFoundError:
        pass
    last = pvol.last_volume(repo)
    if last is None:
        first = max(today - dt.timedelta(days=FORWARD_START_DAYS), pd.Timestamp(start).date())
    else:
        newest = dt.datetime.fromtimestamp(last[0], dt.timezone.utc).date()
        first = max(newest - dt.timedelta(days=FORWARD_RELIST_DAYS), pd.Timestamp(start).date())
    empty = {"volumes": 0, "referenced": 0, "sweeps": 0, "refs": 0, "late": 0}
    if first > today:
        return {**empty, "before_start": 0}
    source = source if source is not None else Source()
    days = [first + dt.timedelta(days=i) for i in range((today - first).days + 1)]
    settled = pd.Timestamp(now - FORWARD_SETTLE).tz_convert("UTC").tz_localize(None)
    rows = lister(site, days, source)
    rows = rows[rows["last_modified"] <= settled]
    out = pvol.ingest_rows(
        rows,
        repo,
        SOURCE,
        source,
        fetcher,
        start=start,
        batch_volumes=None,
        workers=workers,
        now=now,
        indexer=index_row,
        retry_problems=retry_problems,
        retry_read_failed=retry_read_failed,
    )
    _set_attribution(repo, site)
    return out


def main(argv=None) -> None:
    """Index a time range of one radar, then optionally read some volumes back."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--site", required=True, help="NCI radar number, e.g. 2")
    parser.add_argument("--start", required=True, help="first volume time, ISO (UTC)")
    parser.add_argument("--end", required=True, help="end (exclusive), ISO (UTC)")
    parser.add_argument("--workers", type=int, default=16, help=f"at most {MAX_WORKERS}")
    parser.add_argument("--readback", type=int, default=0, help="volumes to compare")
    parser.add_argument(
        "--per-volume",
        type=int,
        default=8,
        help="quantity-sweeps compared per volume (each read costs a whole volume)",
    )
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument("--retry-problems", action="store_true")
    parser.add_argument("--retry-read-failed", action="store_true")
    args = parser.parse_args(argv)
    start, end = pd.Timestamp(args.start), pd.Timestamp(args.end)
    check_workers(args.workers)
    if start < FORWARD_START and not os.environ.get("ICECHUNK_LOCAL_PATH"):
        raise SystemExit(
            f"{args.start} is before {FORWARD_START:%Y-%m-%d}: the shared stores are forward-only; "
            "a pilot of earlier days goes to a local store (set ICECHUNK_LOCAL_PATH)"
        )
    source = Source()
    repo = open_site_repo(args.site)
    days = pd.date_range(start.floor("D"), end - pd.Timedelta("1ns"), freq="D").date
    rows = list_site_days(args.site, days, source)
    rows = rows[(rows["time"] >= start) & (rows["time"] < end)]
    out = pvol.ingest_rows(
        rows,
        repo,
        SOURCE,
        source,
        fetch,
        batch_volumes=None,
        workers=args.workers,
        indexer=index_row,
        retry_problems=args.retry_problems,
        retry_read_failed=args.retry_read_failed,
    )
    _set_attribution(repo, args.site)
    logger.info(f"{args.site}: {out}")
    if args.readback:
        sample = rows.sample(min(args.readback, len(rows)), random_state=args.seed)
        result = pvol.readback(repo, sample, source, fetch, per_volume=args.per_volume)
        logger.info(
            f"readback {result['volumes']} volumes, {result['quantities']} quantity sweeps, "
            f"{len(result['mismatches'])} mismatches: {result['mismatches'][:20]}"
        )


if __name__ == "__main__":
    main()
