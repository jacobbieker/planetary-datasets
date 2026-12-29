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
import email.utils
import functools
import io
import os
import re
import socket
import struct
import urllib.error
import urllib.request
import uuid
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
                    body = response.read()
                    answer = dict(response.headers)
                    if byte_range and method == "GET":
                        if response.status != 206:
                            raise RuntimeError(f"{url}: status {response.status} for a range")
                        check_range(url, byte_range, answer, len(body))
                    return body, answer
            except urllib.error.HTTPError as exc:
                raise RuntimeError(f"{url}: status {exc.code}") from exc

        return ledger.with_retries(once, tries=10, cap=60.0)


def check_range(url: str, byte_range: str, headers: dict, length: int) -> None:
    """Raise unless the answer covers exactly the requested ``first-last`` bytes.

    Raises:
        RuntimeError: ``Content-Range`` is missing or another range, or the body is not as
            long as the range.
    """
    first, _, last = byte_range.partition("-")
    answer = {k.lower(): v for k, v in headers.items()}.get("content-range", "")
    match = re.fullmatch(r"bytes (\d+)-(\d+)/(\d+|\*)", answer)
    if not match or (int(match[1]), int(match[2])) != (int(first), int(last)):
        raise RuntimeError(f"{url}: status 206 with Content-Range {answer!r} for {byte_range}")
    if length != int(last) - int(first) + 1:
        raise RuntimeError(f"{url}: {length} bytes for {byte_range}")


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


def _end_of_directory(tail: bytes) -> int:
    """Where the end-of-central-directory record starts in ``tail``, a zip comment allowed.

    A candidate counts only if its comment length runs exactly to the end of the file, so a
    comment that contains the signature cannot be taken for the record.
    """
    at = len(tail)
    while (at := tail.rfind(b"PK\x05\x06", 0, at)) >= 0:
        if at + 22 <= len(tail) and at + 22 + struct.unpack("<H", tail[at + 20 : at + 22])[
            0
        ] == len(tail):
            return at
    raise ZipError("no end of central directory")


def read_directory(
    source: Source, url: str, modified: pd.Timestamp | None = None
) -> dict[str, Entry]:
    """The entries of a remote zip from its central directory (two range GETs at most).

    With ``modified`` (the catalogue's date) the zip's own ``Last-Modified`` has to be the
    same second, so a zip rewritten after it was listed is refused.

    Raises:
        ZipError: The archive is zip64 or encrypted, its directory is not where it says,
            an entry lies outside the file, or its Last-Modified differs from ``modified``.
    """
    _, headers = source.request(url, method="HEAD")
    headers = {k.lower(): v for k, v in headers.items()}
    total = int(headers["content-length"])
    if modified is not None:
        stamp = headers.get("last-modified")
        served = None
        if stamp:
            when = email.utils.parsedate_to_datetime(stamp).astimezone(dt.timezone.utc)
            served = pd.Timestamp(when).tz_localize(None)
        if served is None or served.floor("s") != pd.Timestamp(modified).floor("s"):
            raise ZipError(f"{url}: Last-Modified {stamp} is not the catalogue's {modified}")
    first_byte = max(total - TAIL, 0)
    tail, _ = source.request(url, f"{first_byte}-{total - 1}")
    try:
        at = _end_of_directory(tail)
    except ZipError as exc:
        raise ZipError(f"{url}: {exc}") from exc
    count, cd_size, cd_offset = struct.unpack("<HII", tail[at + 10 : at + 20])
    if 0xFFFFFFFF in (cd_size, cd_offset) or count == 0xFFFF:
        raise ZipError(f"{url}: zip64 is not referenced")
    if cd_offset + cd_size > first_byte + at:
        raise ZipError(f"{url}: the central directory does not end before its end record")
    if cd_offset >= first_byte:
        directory = tail[cd_offset - first_byte : cd_offset - first_byte + cd_size]
    else:
        directory, _ = source.request(url, f"{cd_offset}-{cd_offset + cd_size - 1}")
    if len(directory) != cd_size:
        raise ZipError(f"{url}: short central directory")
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
        if offset + 30 + name_len > cd_offset:
            raise ZipError(f"{url}: entry {name} starts outside the file data")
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


def entry_name(raw: bytes) -> str:
    """The name in the local header at the start of ``raw``.

    Raises:
        ZipError: The bytes do not start with a local header.
    """
    if len(raw) < LOCAL_HEADER.size or raw[:4] != b"PK\x03\x04":
        raise ZipError("not a zip local header")
    name_len = LOCAL_HEADER.unpack(raw[: LOCAL_HEADER.size])[6]
    return raw[LOCAL_HEADER.size : LOCAL_HEADER.size + name_len].decode("utf-8", "replace")


def zip_path(key: str) -> str:
    """The zip a ``<zip path>#<entry>`` key is in, the object its chunks are read from."""
    return key.partition("#")[0]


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
            held = (modified, read_directory(source, url, modified))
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
        pvol.number_occurrences(volume.sweeps)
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
    raw: bytes,
    quantity: str,
    elangle: str,
    rscale: float,
    nrays: int = 0,
    nbins: int = 0,
    nth: int = 0,
    member: str | None = None,
) -> np.ndarray:
    """The codes of one quantity of a sweep of the volume in ``raw``.

    The sweep is the ``nth`` (0 first, in dataset order) at ``elangle`` (``%05.2f`` text) and
    ``rscale``. ``nrays`` and ``nbins``, when not 0, have to match its shape. With ``member``
    (the zip entry name) the file's own date and time must be within ten minutes of the one
    in the name, so an entry swapped for another volume's is refused.

    Raises:
        ZipError: No such sweep, the sweep lacks the quantity (or holds it twice), its shape
            differs, or the entry is not the volume its name says.
    """
    import h5py

    with h5py.File(io.BytesIO(raw), "r") as h5:
        if member is not None:
            match = MEMBER.fullmatch(member)
            what = h5["what"].attrs
            if "date" not in what or "time" not in what:
                raise ZipError(f"{member} has no date and time of its own")
            stamp = pvol._text(what["date"]) + pvol._text(what["time"])
            if not match:
                raise ZipError(f"{member} is not a volume entry name")
            named = dt.datetime.strptime(match["day"] + match["time"], "%Y%m%d%H%M%S")
            held = dt.datetime.strptime(stamp, "%Y%m%d%H%M%S")
            if abs(named - held) > dt.timedelta(minutes=10):
                raise ZipError(f"{member} holds the volume of {held}")
        sweeps = []
        for name in sorted(
            (k for k in h5 if re.fullmatch(r"dataset\d+", k)), key=lambda k: int(k[7:])
        ):
            where = h5[name]["where"].attrs
            if f"{float(where['elangle']):05.2f}" == elangle and float(where["rscale"]) == rscale:
                sweeps.append(name)
        if nth >= len(sweeps):
            raise ZipError(f"sweep {nth} of {elangle} deg {rscale} m: the volume has {len(sweeps)}")
        group = h5[sweeps[nth]]
        where = group["where"].attrs
        if (nrays and int(where["nrays"]) != nrays) or (nbins and int(where["nbins"]) != nbins):
            raise ZipError(
                f"{sweeps[nth]} is {where['nrays']}x{where['nbins']}, not {nrays}x{nbins}"
            )
        found = [
            group[k]["data"][:]
            for k in group
            if k.startswith("data") and pvol._text(group[k]["what"].attrs["quantity"]) == quantity
        ]
        if len(found) != 1:
            raise ZipError(f"{len(found)} arrays of {quantity} in {sweeps[nth]}")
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
        nth: int = 0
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
                nth=int(config.get("nth", 0)),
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
                    "nth": self.nth,
                },
            }

        def evolve_from_array_spec(self, array_spec) -> "OdimZipMember":
            return replace(self)

        async def _decode_single(self, chunk_bytes, chunk_spec) -> NDBuffer:
            shape = tuple(chunk_spec.shape)
            entry = chunk_bytes.to_bytes()
            codes = read_quantity(
                inflate_entry(entry),
                self.quantity,
                self.elangle,
                self.rscale,
                self.nrays,
                self.nbins,
                self.nth,
                entry_name(entry),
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
    match = re.fullmatch(r"sweep_(-?\d+\.\d\d)_([0-9.e+-]+)m(?:_n(\d+))?(?:_v\d+)?", group_name)
    if not match:
        raise ValueError(f"not a sweep group name: {group_name!r}")
    return register_codec()(
        quantity=quantity,
        elangle=match[1],
        rscale=float(layout.get("rscale", match[2])),
        nrays=int(layout.get("nrays", 0)),
        nbins=int(layout.get("nbins", 0)),
        nth=int(match[3] or 0),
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


WRITER = "rq0"
WRITE = functools.partial(pvol.write_batch, locate=zip_path)


def claim_name() -> str:
    """A writer claim name ``rq0@host:pid:token``, unique to this run."""
    return f"{WRITER}@{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:8]}"


def writer_claim(repo):
    """The store's writer claim, under a name no other run shares, for the block.

    A run that dies without releasing leaves its claim, which stays until released with
    :func:`pvol.release_writer`.
    """
    return pvol.writer_claim(repo, claim_name())


def store_exists(site: str, config=None) -> bool:
    """Whether the radar's store exists (nothing is created)."""
    import icechunk

    from planetary_datasets.config import get_config

    cfg = config if config is not None else get_config()
    prefix = store_prefix(site)
    if cfg.use_local_store:
        import pathlib

        return pathlib.Path(cfg.store_path(prefix)).is_dir()
    return icechunk.Repository.exists(cfg.icechunk_storage(prefix))


def claim_holder(site: str) -> str | None:
    """The writer claim held on the radar's store (root attribute ``writer``), if any."""
    import zarr

    if not store_exists(site):
        return None
    repo = open_site_repo(site, create=False)
    return zarr.open_group(repo.readonly_session("main").store, mode="r").attrs.get("writer")


def store_start(repo):
    """The start a store records, or None for a new store or one without a start."""
    import zarr
    from zarr.errors import GroupNotFoundError

    try:
        root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except GroupNotFoundError:
        return None
    return root.attrs.get("start") or None


def held_zips(repo) -> set[str]:
    """The zips (paths under the source) of the volumes the store has, late ones included."""
    return {zip_path(key) for key in pvol._held_keys(repo)}


def unrecorded_days(
    held: set[str], source: Source, site: str, start, before: dt.date
) -> list[dt.date]:
    """Days from ``start`` to ``before`` whose catalogued zip is not in ``held``.

    A zip that was not settled, or only appeared (or was refused) after the relist window had
    passed, is found here, so no zip is dropped without a trace: listing it again either
    indexes it or, if it is behind the newest volume, records it in ``/late``. A zip with
    no volume entries stays unrecorded and is listed again on each pass. The check is per zip: a
    zip with any volume in the store counts as recorded, and the entries of it that were
    refused are in ``/skipped`` or ``/volumes`` with their problem.
    """
    first = pd.Timestamp(start).date()
    days = []
    for year in range(first.year, before.year + 1):
        for name in _year_catalog(source, site, year):
            match = ZIP_NAME.fullmatch(name)
            if not match or match["site"] != site:
                continue
            day = dt.datetime.strptime(match["day"], "%Y%m%d").date()
            if first <= day < before and f"{site}/{year}/vol/{name}" not in held:
                days.append(day)
    return sorted(days)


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
    start=None,
    workers: int = 16,
    retry_problems: bool = False,
    retry_read_failed: bool = False,
) -> dict:
    """Reference the settled days of ``site`` after its store's newest volume, a commit a day.

    Lists from the day of the newest volume (the last :data:`FORWARD_START_DAYS` days for a
    new store, plus every catalogued zip since ``start`` that the store lacks), never before
    ``start``, and indexes the zips last modified at least
    :data:`FORWARD_SETTLE` ago; the :data:`FORWARD_RELIST_DAYS` days before the newest
    volume's day are listed again, so volumes that arrive late reach ``/late``. Older days
    whose catalogued zip has no volume in the store are listed too (:func:`unrecorded_days`),
    so an unsettled or late-appearing zip is never dropped silently. ``start``
    defaults to the store's recorded start, else :data:`FORWARD_START`.

    A radar without a store gets one only once it has settled volumes to write: the store is
    not created for a radar whose zips are all unsettled, empty or absent.

    Raises:
        ValueError: The store records another start, or holds volumes and records none.
        pvol.WriterError: Another run holds the store's writer claim.
    """
    import zarr
    from zarr.errors import GroupNotFoundError

    check_workers(workers)
    now = now or dt.datetime.now(dt.timezone.utc)
    today = now.date()
    if repo is None and store_exists(site):
        repo = open_site_repo(site, create=False)
    stored = start if start is not None else (store_start(repo) if repo is not None else None)
    start = pd.Timestamp(stored or FORWARD_START)
    start = start.tz_convert(None) if start.tz is not None else start
    last, held = None, set()
    if repo is not None:
        try:
            pvol.refuse_start(zarr.open_group(repo.readonly_session("main").store, mode="r"), start)
        except GroupNotFoundError:
            pass
        last = pvol.last_volume(repo)
        held = held_zips(repo)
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
    days = unrecorded_days(held, source, site, start, first) + days
    settled = pd.Timestamp(now - FORWARD_SETTLE).tz_convert("UTC").tz_localize(None)

    def settled_rows():
        rows = lister(site, days, source)
        return rows[(rows["last_modified"] <= settled) & (rows["time"].dt.date < today)]

    rows = None
    if repo is None:
        rows = settled_rows()
        if rows.empty:
            return {**empty, "before_start": 0}
        repo = open_site_repo(site)
    with writer_claim(repo):
        rows = settled_rows() if rows is None else rows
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
            writer=WRITE,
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
    now = dt.datetime.now(dt.timezone.utc)
    settled = pd.Timestamp(now - FORWARD_SETTLE).tz_convert("UTC").tz_localize(None)
    days = pd.date_range(start.floor("D"), end - pd.Timedelta("1ns"), freq="D").date
    with writer_claim(repo):
        rows = list_site_days(args.site, days, source)
        rows = rows[(rows["time"] >= start) & (rows["time"] < end)]
        rows = rows[(rows["last_modified"] <= settled) & (rows["time"].dt.date < now.date())]
        out = pvol.ingest_rows(
            rows,
            repo,
            SOURCE,
            source,
            fetch,
            start=store_start(repo) or min(start, FORWARD_START),
            batch_volumes=None,
            workers=args.workers,
            indexer=index_row,
            writer=WRITE,
            retry_problems=args.retry_problems,
            retry_read_failed=args.retry_read_failed,
        )
        _set_attribution(repo, args.site)
    logger.info(f"{args.site}: {out}")
    if args.readback:
        sample = rows.sample(min(args.readback, len(rows)), random_state=args.seed)
        result = pvol.readback(
            repo, sample, source, fetch, per_volume=args.per_volume, number_sweeps=True
        )
        logger.info(
            f"readback {result['volumes']} volumes, {result['quantities']} quantity sweeps, "
            f"{len(result['mismatches'])} mismatches: {result['mismatches'][:20]}"
        )


if __name__ == "__main__":
    main()
