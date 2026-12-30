"""Chunk references for HDF5/netCDF4 files on object storage, in a few round trips.

VirtualiZarr's HDF parser walks a dataset's chunk index one node at a time, and an HDF5
version-1 B-tree is scattered through the file, so the GOES 0.5 km ``Rad`` index cost 160
sequential range reads (17 s on plive, 2026-12-30). :class:`RemoteFile` instead reads the
file's head in one request, then fetches each level of the B-tree in one batch of
concurrent ranges (:func:`prefetch_chunk_index`). h5py's own ``chunk_iter`` then reads the
index from that cache, so the parsing of the index is still h5py's; the prefetch only
decides which bytes to fetch. Whatever it misses, h5py still reads, one block at a time.

Only the index and small variables are read. Chunk data never is.
"""

from __future__ import annotations

import bisect
import dataclasses
import io
import struct
from typing import Any

import numpy as np

#: The head of every file is read in one request: the superblock, the object headers and
#: the small variables of a GOES/GK-2A file all sit in its first MiB.
HEAD_BYTES = 1 << 20
#: Reads outside the cache fetch this much at a time.
BLOCK_BYTES = 64 << 10
#: A version-1 B-tree node for a 2-D chunked dataset with the default K (32) is 2,616
#: bytes; 3-D adds 8 bytes an entry. Fetching this much covers both.
NODE_FETCH_BYTES = 4096
_TREE = b"TREE"


class RemoteFile(io.RawIOBase):
    """A read-only, seekable file over one object, cached by byte range.

    Args:
        store: an obstore store.
        path: the object's key in ``store``.
        size: the object's size in bytes, from the listing.
        head: bytes read up front from offset 0.
        block: size of the reads made for bytes not already cached.
    """

    def __init__(
        self, store: Any, path: str, size: int, head: int = HEAD_BYTES, block: int = BLOCK_BYTES
    ) -> None:
        super().__init__()
        self.store, self.path, self.size, self.block = store, path, int(size), block
        self.pos = 0
        self.requests = 0
        self.bytes_read = 0
        self._starts: list[int] = []
        self._segments: list[bytes] = []
        self.trace: list[tuple[int, int]] | None = None
        if self.size:
            self.fetch([(0, min(head, self.size))])

    def _covering(self, pos: int) -> tuple[int, bytes] | None:
        # Segments are kept disjoint (merged on insert), so one bisect finds the only one
        # that can hold pos.
        i = bisect.bisect_right(self._starts, pos) - 1
        if i >= 0:
            start, seg = self._starts[i], self._segments[i]
            if pos < start + len(seg):
                return start, seg
        return None

    def _insert(self, start: int, data: bytes) -> None:
        end = start + len(data)
        i = bisect.bisect_right(self._starts, start) - 1
        if i >= 0 and self._starts[i] + len(self._segments[i]) >= start:
            lo = i  # overlaps or touches the segment before
        else:
            lo = i + 1
        hi = lo
        while hi < len(self._starts) and self._starts[hi] <= end:
            hi += 1
        if lo == hi:
            self._starts.insert(lo, start)
            self._segments.insert(lo, data)
            return
        new_start = min(start, self._starts[lo])
        last_end = max(end, self._starts[hi - 1] + len(self._segments[hi - 1]))
        buf = bytearray(last_end - new_start)
        for j in range(lo, hi):
            s0 = self._starts[j] - new_start
            buf[s0 : s0 + len(self._segments[j])] = self._segments[j]
        buf[start - new_start : end - new_start] = data
        self._starts[lo:hi] = [new_start]
        self._segments[lo:hi] = [bytes(buf)]

    def fetch(self, ranges: list[tuple[int, int]]) -> None:
        """Fetch ``(start, end)`` ranges not already cached, concurrently.

        ``requests`` counts round trips: one per call that fetched anything.
        """
        import obstore

        todo = []
        for start, end in ranges:
            end = min(end, self.size)
            if start >= end:
                continue
            hit = self._covering(start)
            if hit is not None and start + (end - start) <= hit[0] + len(hit[1]):
                continue
            todo.append((start, end))
        if not todo:
            return
        starts = [s for s, _ in todo]
        ends = [e for _, e in todo]
        if len(todo) == 1:
            datas = [obstore.get_range(self.store, self.path, start=starts[0], end=ends[0])]
        else:
            datas = _gather_ranges(self.store, self.path, starts, ends)
        self.requests += 1
        for start, data in zip(starts, datas):
            data = bytes(data)
            self.bytes_read += len(data)
            self._insert(start, data)

    def readable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return True

    def seek(self, offset: int, whence: int = 0) -> int:
        if whence == 0:
            self.pos = offset
        elif whence == 1:
            self.pos += offset
        else:
            self.pos = self.size + offset
        return self.pos

    def tell(self) -> int:
        return self.pos

    def readinto(self, b: Any) -> int:
        n = min(len(b), self.size - self.pos)
        if n <= 0:
            return 0
        if self.trace is not None:
            self.trace.append((self.pos, n))
        out = memoryview(b).cast("B")
        got = 0
        while got < n:
            pos = self.pos + got
            hit = self._covering(pos)
            if hit is None:
                start = (pos // self.block) * self.block
                self.fetch([(start, start + self.block)])
                hit = self._covering(pos)
                if hit is None:  # pragma: no cover - fetch always covers pos
                    raise OSError(f"could not read {self.path} at {pos}")
            start, seg = hit
            k = min(n - got, start + len(seg) - pos)
            out[got : got + k] = seg[pos - start : pos - start + k]
            got += k
        self.pos += n
        return n

    def peek(self, pos: int, n: int) -> bytes | None:
        """Cached bytes at ``pos``, or None if they are not all cached."""
        hit = self._covering(pos)
        if hit is None:
            return None
        start, seg = hit
        if pos + n > start + len(seg):
            return None
        return seg[pos - start : pos - start + n]


#: Ranges in flight at once for one file's index level.
RANGE_CONCURRENCY = 64


def _gather_ranges(store: Any, path: str, starts: list[int], ends: list[int]) -> list[Any]:
    """Fetch many small ranges at once. ``obstore.get_ranges`` took 2.5 s for 158 of
    them (it coalesces and limits its own concurrency); this takes one round trip."""
    import asyncio

    import obstore

    async def run() -> list[Any]:
        sem = asyncio.Semaphore(RANGE_CONCURRENCY)

        async def one(start: int, end: int) -> Any:
            async with sem:
                return await obstore.get_range_async(store, path, start=start, end=end)

        return await asyncio.gather(*(one(s, e) for s, e in zip(starts, ends)))

    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(run())
    # Called from inside an event loop (a test, a notebook): run it on a thread.
    import concurrent.futures

    with concurrent.futures.ThreadPoolExecutor(1) as pool:
        return pool.submit(asyncio.run, run()).result()


def _children(node: bytes, ndims: int) -> tuple[int, list[int]] | None:
    """Level and child addresses of a version-1 raw-data-chunk B-tree node."""
    if node[:4] != _TREE or node[4] != 1:
        return None
    level = node[5]
    (used,) = struct.unpack_from("<H", node, 6)
    key = 8 + 8 * (ndims + 1)
    pos = 24 + key
    children = []
    for _ in range(used):
        if pos + 8 > len(node):
            return None
        (addr,) = struct.unpack_from("<Q", node, pos)
        children.append(addr)
        pos += 8 + key
    return level, children


def _read(f: RemoteFile, pos: int, n: int) -> bytes:
    n = max(0, min(n, f.size - pos))
    data = f.peek(pos, n)
    if data is None:
        f.fetch([(pos, pos + max(n, NODE_FETCH_BYTES))])
        data = f.peek(pos, n)
    if data is None:  # pragma: no cover - fetch always covers it
        raise OSError(f"could not read {f.path} at {pos}")
    return data


def _layout_messages(f: RemoteFile, addr: int) -> list[bytes]:
    """Data Layout messages (type 8) of the object header at ``addr``, version 1 or 2."""
    found: list[bytes] = []
    blocks: list[tuple[int, int, int]] = []  # (start, length, header version)
    head = _read(f, addr, 16)
    if head[:4] == b"OHDR":
        flags = head[5]
        pos = addr + 6 + (16 if flags & 0x20 else 0) + (4 if flags & 0x10 else 0)
        width = 1 << (flags & 0x03)
        size = int.from_bytes(_read(f, pos, width), "little")
        blocks.append((pos + width, size, 2))
        creation_order = bool(flags & 0x04)
    elif head[0] == 1:
        (size,) = struct.unpack_from("<I", head, 8)
        blocks.append((addr + 16, size, 1))
        creation_order = False
    else:
        return found
    seen = 0
    while blocks and seen < 64:
        seen += 1
        start, length, version = blocks.pop(0)
        data = _read(f, start, length)
        pos = 0
        if version == 2 and data[:4] == b"OCHK":
            pos = 4
        end = length - (4 if version == 2 else 0)
        while pos + (4 if version == 2 else 8) <= end:
            if version == 1:
                mtype, msize = struct.unpack_from("<HH", data, pos)
                body = pos + 8
            else:
                mtype = data[pos]
                (msize,) = struct.unpack_from("<H", data, pos + 1)
                body = pos + 4 + (2 if creation_order else 0)
            payload = data[body : body + msize]
            if mtype == 8:
                found.append(payload)
            elif mtype == 0x10 and len(payload) >= 16:
                caddr, clen = struct.unpack_from("<QQ", payload, 0)
                blocks.append((caddr, clen, version))
            pos = body + msize
    return found


_UNDEFINED = 0xFFFFFFFFFFFFFFFF


def _find_root(f: RemoteFile, dataset: Any) -> int | None:
    """Address of the dataset's version-1 B-tree root, from its Data Layout message.

    Looking a chunk up through HDF5 to find it walks the leaves in order on these files
    (8 s and 85 reads for the centre chunk of a GOES 0.5 km file), so the header is read
    directly instead. None for any other chunk index (layout version 4's own indexes).
    """
    # The address comes from the parent group's link: h5o.get_info computes the
    # object's metadata size, which walks the whole chunk index (17 s, 166 reads).
    try:
        name = dataset.name.rsplit("/", 1)[-1].encode()
        parent = dataset.parent  # held: a temporary group's id is closed at once
        addr = parent.id.links.get_info(name).u
    except Exception:  # noqa: BLE001 - only a hint; h5py still reads the index itself
        return None
    for payload in _layout_messages(f, addr):
        if len(payload) >= 11 and payload[0] == 3 and payload[1] == 2:
            (root,) = struct.unpack_from("<Q", payload, 3)
            if root == _UNDEFINED:  # no chunk written yet: the dataset is all fill
                return None
            node = _read(f, root, 8)
            if node[:4] == _TREE and node[4] == 1:
                return root
    return None


def prefetch_chunk_index(f: RemoteFile, dataset: Any) -> int:
    """Fetch the whole chunk index of ``dataset`` level by level. Returns round trips."""
    if dataset.chunks is None:
        return 0
    root = _find_root(f, dataset)
    if root is None:
        return 0
    trips = 0
    level_nodes = [root]
    ndims = dataset.ndim
    while level_nodes:
        f.fetch([(a, a + NODE_FETCH_BYTES) for a in level_nodes])
        trips += 1
        nxt = []
        for a in level_nodes:
            node = f.peek(a, min(NODE_FETCH_BYTES, f.size - a))
            if node is None:
                continue
            parsed = _children(node, ndims)
            if parsed is None:
                continue
            level, children = parsed
            if level > 0:
                nxt.extend(children)
        level_nodes = nxt
    return trips


@dataclasses.dataclass
class ChunkRefs:
    """Every stored chunk of one dataset, in C order of the chunk grid.

    ``offsets``/``lengths`` are 0 for chunks the file does not store (they read as the
    fill value). ``grid`` is the chunk grid's shape.
    """

    grid: tuple[int, ...]
    offsets: np.ndarray
    lengths: np.ndarray
    filter_masks: np.ndarray

    @property
    def stored(self) -> int:
        return int((self.lengths > 0).sum())


def chunk_refs(f: RemoteFile, dataset: Any, *, prefetch: bool = True) -> ChunkRefs:
    """Byte ranges of every chunk of a chunked dataset."""
    if dataset.chunks is None:
        raise ValueError(f"{dataset.name} is not chunked")
    if prefetch:
        prefetch_chunk_index(f, dataset)
    grid = tuple(-(-s // c) for s, c in zip(dataset.shape, dataset.chunks))
    n = int(np.prod(grid))
    offsets = np.zeros(n, dtype=np.uint64)
    lengths = np.zeros(n, dtype=np.uint64)
    masks = np.zeros(n, dtype=np.uint32)
    strides = np.array([int(np.prod(grid[i + 1 :])) for i in range(len(grid))])
    chunks = np.array(dataset.chunks)

    def visit(info: Any) -> None:
        idx = int((np.array(info.chunk_offset) // chunks * strides).sum())
        offsets[idx] = info.byte_offset
        lengths[idx] = info.size
        masks[idx] = info.filter_mask

    dataset.id.chunk_iter(visit)
    return ChunkRefs(grid, offsets, lengths, masks)


def signature(dataset: Any) -> dict[str, Any]:
    """What a dataset's chunks must share to be referenced from one Zarr array."""
    plist = dataset.id.get_create_plist()
    filters = []
    for i in range(plist.get_nfilters()):
        code, _flags, values, _name = plist.get_filter(i)
        filters.append([int(code), [int(v) for v in values]])
    fill = dataset.fillvalue
    return {
        "dtype": dataset.dtype.str,
        "shape": list(dataset.shape),
        "chunks": list(dataset.chunks) if dataset.chunks else None,
        "filters": filters,
        "fill": fill.item() if hasattr(fill, "item") else fill,
    }


def open_remote(store: Any, path: str, size: int, **kwargs: Any) -> tuple[RemoteFile, Any]:
    """Open ``path`` with h5py over a :class:`RemoteFile`. Close the h5py file when done."""
    import h5py

    raw = RemoteFile(store, path, size, **kwargs)
    return raw, h5py.File(raw, "r")
