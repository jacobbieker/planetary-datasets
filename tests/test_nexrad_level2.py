"""NEXRAD Level II sweep parser, codec and per-radar virtual store, on synthetic volumes."""

import bz2
import datetime as dt
import gzip
import struct
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest
import zarr

from planetary_datasets.providers.nexrad import level2 as l2
from planetary_datasets.providers.nexrad import sweeps

REF = (1832, 2125, 250, 8, 2.0, 66.0)
ZDR = (1192, 2125, 250, 16, 16.0, 128.0)
CFP = (1832, 2125, 250, 8, 1.0, 8.0)
START_MS = 1_750_000_000_000
RAYS_PER_RECORD = 120


def _block_moment(name, gates, first, spacing, bits, scale, offset, codes, short=0):
    head = b"D" + name.encode()
    head += struct.pack(">IHhHhhBB", 0, gates, first, spacing, 16, 16, 0, bits)
    head += struct.pack(">ff", scale, offset)
    data = codes.astype(">u1" if bits == 8 else ">u2").tobytes()
    return head + (data[:-short] if short else data)


def _block_vol(vcp):
    body = b"RVOL" + struct.pack(">BB", 2, 0) + struct.pack(">H", 44)
    body += struct.pack(">ffh", 35.33, -97.28, 370) + bytes(22)
    body += struct.pack(">H", vcp) + bytes(2)
    return body


def _block_rad():
    return b"RRAD" + struct.pack(">H", 28) + struct.pack(">h", 1173) + bytes(8)


def _radial(ms, azimuth, number, elevation, moments, vcp, rng, status=1, extra=None, short=0):
    blocks = [_block_vol(vcp), b"RELV" + bytes(8), _block_rad() + struct.pack(">h", 2860)]
    blocks[2] += bytes(28 - len(blocks[2]))
    codes = {}
    for name, (gates, first, spacing, bits, scale, offset) in moments.items():
        top = 255 if bits == 8 else 1023
        values = rng.integers(0, top + 1, gates)
        codes[name] = values
        block = _block_moment(name, gates, first, spacing, bits, scale, offset, values, short)
        blocks.append(block)
    if extra is not None:
        blocks.append(extra)
    pointers_at = 32
    table = 32 + 4 * len(blocks)
    pointers, position = [], table
    for block in blocks:
        pointers.append(position)
        position += len(block)
    head = b"KTLX" + struct.pack(">IHHf", ms % 86_400_000, ms // 86_400_000 + 1, 1, azimuth)
    head += struct.pack(">BBHBBBBf", 0, 0, 0, 1, status, number, 1, elevation)
    head += struct.pack(">BBH", 0, 0, len(blocks))
    assert len(head) == pointers_at
    body = head + struct.pack(f">{len(blocks)}I", *pointers) + b"".join(blocks)
    if len(body) % 2:
        body += b"\0"
    header = struct.pack(">HBBHHIHH", (16 + len(body)) // 2, 0, 31, 0, 0, 0, 1, 1)
    return bytes(12) + header + body, codes


def _other_message(kind, body=b""):
    header = struct.pack(">HBBHHIHH", 1208, 0, kind, 0, 0, 0, 1, 1)
    return (bytes(12) + header + body).ljust(l2.SEGMENT, b"\0")


def _msg5(vcp, cuts):
    """A Message 5 body defining each cut number's angle and waveform."""
    table = {number: (angle, waveform) for number, angle, _, _, waveform in cuts}
    count = max(table)
    body = struct.pack(">HHHHH", 0, 2, vcp, count, 1) + bytes(12)
    for number in range(1, count + 1):
        angle, waveform = table.get(number, (0.0, 0))
        code = round(angle * 65536 / 360)
        body += struct.pack(">HBBB", code, 2, waveform, 11).ljust(46, b"\0")
    return body


def coded(angle):
    """The angle as Message 5 codes it."""
    return round(angle * 65536 / 360) * 360 / 65536


def _record(payload):
    packed = bz2.compress(payload)
    return struct.pack(">i", len(packed)) + packed


METADATA_SEGMENTS = 134


def _status(ray, rays, position, cuts):
    """Radial status: 3/0 begin volume/elevation, 1 intermediate, 2/4 end elevation/volume."""
    if ray == 0:
        return 3 if position == 0 else 0
    if ray == rays - 1:
        return 4 if position == cuts - 1 else 2
    return 1


def build_volume(
    cuts,
    vcp=212,
    seed=0,
    interleave=False,
    jitter=0.0,
    start_ms=START_MS,
    extra_block=None,
    short_codes=0,
):
    """A synthetic Archive II volume and, per cut, the codes written, in file order.

    ``cuts`` are ``(number, angle, rays, moments, waveform)``; the radials' measured
    elevation is the angle plus ``jitter``. ``extra_block`` is appended to every radial and
    ``short_codes`` bytes are cut from the end of every moment block.
    """
    rng = np.random.default_rng(seed)
    out = b"AR2V0006.001" + struct.pack(">II", 20_000, 0) + b"KTLX"
    metadata = [
        _other_message(k, _msg5(vcp, cuts) if k == 5 else b"") for k in (15, 13, 18, 3, 5, 2)
    ]
    # The metadata record is 134 segments; the rest are empty, as in the archive.
    out += _record(b"".join(metadata).ljust(METADATA_SEGMENTS * l2.SEGMENT, b"\0"))
    written, records = [], []
    ms = start_ms
    for position, (number, angle, rays, moments, _) in enumerate(cuts):
        elevation = angle + jitter
        cut = {"azimuth": [], "codes": {name: [] for name in moments}}
        radials = []
        for ray in range(rays):
            azimuth = (37.25 + ray * 360.0 / rays) % 360.0
            status = _status(ray, rays, position, len(cuts))
            message, codes = _radial(
                ms, azimuth, number, elevation, moments, vcp, rng, status, extra_block, short_codes
            )
            ms += 20
            radials.append(message)
            cut["azimuth"].append(np.float32(azimuth))
            for name, values in codes.items():
                cut["codes"][name].append(values)
        for first in range(0, rays, RAYS_PER_RECORD):
            records.append(_record(b"".join(radials[first : first + RAYS_PER_RECORD])))
        written.append(cut)
    if interleave:
        records[5], records[6] = records[6], records[5]
    return out + b"".join(records), written


def _five_minutes(index):
    """The start of the ``index``-th synthetic volume, five minutes apart."""
    return START_MS + 300_000 * index


CUTS = [
    (1, 0.48, 720, {"REF": REF, "ZDR": ZDR, "CFP": CFP}, 1),
    (2, 0.48, 720, {"REF": REF}, 2),
    (3, 1.32, 360, {"REF": REF, "ZDR": ZDR}, 4),
]


@pytest.fixture(scope="module")
def volume():
    return build_volume(CUTS)


def _expected(cut, name, gates, dtype, sort_rays=True, mask=True):
    order = np.argsort(np.array(cut["azimuth"]), kind="stable") if sort_rays else None
    rows = [cut["codes"][name][i] for i in (order if sort_rays else range(len(cut["azimuth"])))]
    out = np.zeros((len(rows), gates), dtype=dtype)
    for row, values in enumerate(rows):
        out[row, : len(values)] = values
    if mask:
        out[out < l2.RESERVED_BELOW.get(name, 2)] = 0
    return out


def test_index_finds_every_sweep_as_one_span(volume):
    raw, written = volume
    index = l2.index_volume(raw)
    assert index.problem is None
    assert (index.site, index.vcp) == ("KTLX", 212)
    assert index.latitude == pytest.approx(35.33)
    assert [s.elevation_number for s in index.sweeps] == [1, 2, 3]
    assert [s.rays for s in index.sweeps] == [720, 720, 360]
    ends = [s.offset + s.length for s in index.sweeps]
    assert ends[-1] == len(raw)
    assert [s.offset for s in index.sweeps[1:]] == ends[:-1]
    first = index.sweeps[0]
    assert (index.msg5_vcp, len(index.cuts)) == (212, 3)
    assert first.cut.angle == pytest.approx(coded(0.48)) and first.cut.waveform == 1
    assert [s.cut.waveform for s in index.sweeps] == [1, 2, 4]
    assert first.moments["ZDR"] == l2.MomentLayout(*ZDR)
    assert first.nyquist_ms == pytest.approx(28.60)
    assert first.unambiguous_range_m == pytest.approx(117_300.0)
    np.testing.assert_allclose(first.azimuth, written[0]["azimuth"])


@pytest.mark.parametrize("sort_rays", [True, False])
@pytest.mark.parametrize("mask", [True, False])
def test_decode_returns_the_written_codes(volume, sort_rays, mask):
    raw, written = volume
    sweep = l2.index_volume(raw).sweeps[0]
    span = raw[sweep.offset : sweep.offset + sweep.length]
    for name, dtype in (("REF", "uint8"), ("ZDR", "uint16"), ("CFP", "uint8")):
        got = l2.decode_sweep(span, name, (720, 1832), dtype, sort_rays, mask)
        want = _expected(written[0], name, 1832, dtype, sort_rays, mask)
        np.testing.assert_array_equal(got, want)


def test_cfp_masks_its_clutter_flags(volume):
    raw, _ = volume
    sweep = l2.index_volume(raw).sweeps[0]
    span = raw[sweep.offset : sweep.offset + sweep.length]
    codes = l2.decode_sweep(span, "CFP", (720, 1832), "uint8")
    assert codes[(codes > 0)].min() == 8
    assert l2.decode_sweep(span, "REF", (720, 1832), "uint8")[...].min() == 0


def test_decode_refuses_a_span_that_does_not_fit(volume):
    raw, _ = volume
    sweep = l2.index_volume(raw).sweeps[0]
    span = raw[sweep.offset : sweep.offset + sweep.length]
    with pytest.raises(l2.SpanError):
        l2.decode_sweep(span, "REF", (360, 1832), "uint8")
    with pytest.raises(l2.SpanError):
        l2.decode_sweep(span, "REF", (720, 100), "uint8")
    with pytest.raises(l2.SpanError):
        l2.decode_sweep(span[:-5], "REF", (720, 1832), "uint8")
    with pytest.raises(l2.SpanError):
        l2.decode_sweep(span, "VEL", (720, 1832), "uint8")


def test_unreferenceable_volumes_are_reported_not_raised(volume):
    raw, _ = volume
    assert l2.index_volume(gzip.compress(raw)).problem == "whole-file gzip"
    assert l2.index_volume(bz2.compress(raw)).problem == "whole-file bzip2"
    assert l2.index_volume(b"junk" * 10).problem == "not an Archive II object"
    split, _ = build_volume(CUTS, interleave=True)
    assert "not adjacent" in l2.index_volume(split).problem


def test_codec_round_trips_its_configuration():
    codec = l2.register_codec()
    assert l2.register_codec() is codec
    instance = codec(moment="SW", sort_rays=False, mask_reserved=True)
    data = instance.to_dict()
    assert data == {
        "name": "nexrad-msg31-sweep",
        "configuration": {"moment": "SW", "sort_rays": False, "mask_reserved": True},
    }
    assert codec.from_dict(data) == instance


class Fetcher:
    """Serves synthetic objects by key."""

    def __init__(self, objects):
        self.objects = objects
        self.calls = []

    def __call__(self, key, store):
        self.calls.append(key)
        return self.objects[key]


def _rows(objects):
    """Ledger-like rows of ``{key: raw}`` objects, the volume time read from the key."""
    out = []
    # Virtual refs are checked against the object's mtime: the files are written just now.
    modified = pd.Timestamp.now(tz="UTC").tz_localize(None).floor("s") + pd.Timedelta("1h")
    for key, raw in objects.items():
        suffix = key.rsplit("_", 1)[-1]
        out.append(
            SimpleNamespace(
                key=key,
                time=pd.Timestamp(key.split("/")[-1][4:19].replace("_", "T")),
                size=len(raw),
                last_modified=modified,
                suffix="_" + suffix if not key.endswith(".gz") else "_V06.gz",
                site="KTLX",
            )
        )
    return out


@pytest.fixture
def site_repo(tmp_path, monkeypatch):
    import icechunk

    monkeypatch.setenv("ICECHUNK_LOCAL_PATH", str(tmp_path / "store"))
    root = tmp_path / "objects"
    root.mkdir()
    storage = icechunk.local_filesystem_storage(str(tmp_path / "site.icechunk"))
    config = icechunk.RepositoryConfig.default()
    config.set_virtual_chunk_container(
        icechunk.VirtualChunkContainer(
            f"file://{root}/", icechunk.local_filesystem_store(str(root))
        )
    )
    credentials = icechunk.containers_credentials({f"file://{root}/": None})
    repo = icechunk.Repository.create(storage, config, authorize_virtual_chunk_access=credentials)
    monkeypatch.setattr(sweeps, "SOURCE", f"file://{root}/")
    return repo, root


def _write_objects(root, objects):
    for key, raw in objects.items():
        path = root / key
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(raw)


def test_store_reads_back_the_written_values(site_repo):
    repo, root = site_repo
    first, written = build_volume(CUTS, seed=1)
    second, written2 = build_volume(CUTS, seed=2, start_ms=_five_minutes(1))
    objects = {
        "2025/06/15/KTLX/KTLX20250615_000000_V06": first,
        "2025/06/15/KTLX/KTLX20250615_000500_V06": second,
        "2025/06/15/KTLX/KTLX20250615_001000_V06_MDM": b"AR2V",
        "2025/06/15/KTLX/KTLX20250615_001500_V06.gz": gzip.compress(first),
    }
    _write_objects(root, objects)
    rows = _rows(objects)
    rows[2].suffix = "_V06_MDM"
    fetcher = Fetcher(objects)
    batch = [sweeps.index_row(r, None, fetcher) for r in rows]
    out = sweeps.write_batch(repo, "KTLX", batch, "test")
    assert out == {
        "volumes": 4,
        "referenced": 2,
        "sweeps": 6,
        "refs": 12,
        "groups": 3,
        "late": 0,
    }
    assert fetcher.calls == list(objects)[:2]
    group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert sorted(group.group_keys()) == [
        "sweep_00.48_cdw",
        "sweep_00.48_cs",
        "sweep_01.32_batch",
        "volumes",
    ]
    sweep = group["sweep_00.48_cs"]
    assert list(sweep["vcp"][:]) == [212, 212] and list(sweep["elevation_number"][:]) == [1, 1]
    assert sweep["DBZH"].shape == (2, 720, 1832)
    assert sweep["ZDR"].shape == (2, 720, 1192)
    np.testing.assert_array_equal(sweep["DBZH"][1], _expected(written2[0], "REF", 1832, "uint8"))
    np.testing.assert_array_equal(sweep["ZDR"][0], _expected(written[0], "ZDR", 1192, "uint16"))
    np.testing.assert_array_equal(sweep["ray_azimuth"][0], np.sort(written[0]["azimuth"]))
    assert sweep["range_1"][0] == 2125.0 and sweep["range"].shape == (1832,)
    assert sweep["DBZH"].attrs["scale_factor"] == 0.5
    assert sweep["DBZH"].attrs["add_offset"] == -33.0
    volumes = group["volumes"]
    assert list(volumes["status"][:]) == [0, 0, 1, 1]
    assert list(volumes["sweeps"][:]) == [3, 3, 0, 0]
    assert "metadata-only" in str(volumes["problem"][2])
    assert (group.attrs["latitude"], group.attrs["altitude"]) == (pytest.approx(35.33), 370.0)
    assert list(volumes["unknown_blocks"][:]) == ["", "", "", ""]


def test_a_layout_change_gets_its_own_group(site_repo):
    repo, root = site_repo
    first, _ = build_volume(CUTS[:1], seed=1)
    other = [(1, 0.48, 720, {"REF": (1840, 2125, 250, 8, 2.0, 66.0)}, 1)]
    second, _ = build_volume(other, seed=2)
    objects = {
        "2025/06/15/KTLX/KTLX20250615_000000_V06": first,
        "2025/06/15/KTLX/KTLX20250615_000500_V06": second,
    }
    _write_objects(root, objects)
    batch = [sweeps.index_row(r, None, Fetcher(objects)) for r in _rows(objects)]
    sweeps.write_batch(repo, "KTLX", batch, "test")
    group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert group["sweep_00.48_cs"]["DBZH"].shape == (1, 720, 1832)
    assert group["sweep_00.48_cs_v2"]["DBZH"].shape == (1, 720, 1840)


def test_a_short_or_failed_read_raises_and_writes_nothing(site_repo):
    """A read that is short or fails is retried by a rerun, never recorded as a problem."""
    repo, root = site_repo
    raw, _ = build_volume(CUTS[:1])
    objects = {_key(0): raw}
    _write_objects(root, objects)
    rows = pd.DataFrame([vars(row) for row in _rows(objects)])
    rows.loc[0, "size"] = len(raw) + 1
    before = repo.lookup_branch("main")
    with pytest.raises(sweeps.ReadError, match="listing says"):
        sweeps.ingest_rows("KTLX", rows, repo=repo, fetcher=Fetcher(objects))

    def failing(key, store):
        raise OSError("connection reset")

    with pytest.raises(sweeps.ReadError, match="connection reset"):
        sweeps.index_row(_rows(objects)[0], None, failing)
    assert repo.lookup_branch("main") == before
    rows.loc[0, "size"] = len(raw)
    out = sweeps.ingest_rows("KTLX", rows, repo=repo, fetcher=Fetcher(objects))
    assert out["referenced"] == 1


def test_store_prefix_refuses_odd_sites():
    assert sweeps.store_prefix("KTLX") == "bkr/precipradar/nexrad_level2/KTLX.icechunk"
    with pytest.raises(ValueError):
        sweeps.store_prefix("../x")


def test_elevation_jitter_stays_in_one_group(site_repo):
    repo, root = site_repo
    first, _ = build_volume([(1, 0.48, 720, {"REF": REF}, 1)], seed=1, jitter=-0.04)
    second, _ = build_volume(
        [(1, 0.48, 720, {"REF": REF}, 1)], seed=2, jitter=0.08, start_ms=_five_minutes(1)
    )
    objects = {
        "2025/06/15/KTLX/KTLX20250615_000000_V06": first,
        "2025/06/15/KTLX/KTLX20250615_000500_V06": second,
    }
    _write_objects(root, objects)
    batch = [sweeps.index_row(r, None, Fetcher(objects)) for r in _rows(objects)]
    sweeps.write_batch(repo, "KTLX", batch, "test")
    group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    sweep = group["sweep_00.48_cs"]
    assert "sweep_00.48_cs_v2" not in group
    np.testing.assert_allclose(sweep["fixed_angle"][:], [coded(0.48)] * 2, rtol=1e-6)
    np.testing.assert_allclose(sweep["ray_elevation"][:, 0], [0.44, 0.56], rtol=1e-6)


def test_sweeps_are_filed_by_commanded_cut_not_number(site_repo):
    repo, root = site_repo
    sails = [
        (1, 0.48, 720, {"REF": REF}, 1),
        (2, 1.32, 360, {"REF": REF}, 4),
        (3, 0.48, 720, {"REF": REF}, 1),
    ]
    plain = [(1, 0.48, 720, {"REF": REF}, 1), (3, 1.32, 360, {"REF": REF}, 4)]
    objects = {
        "2025/06/15/KTLX/KTLX20250615_000000_V06": build_volume(sails, seed=1)[0],
        "2025/06/15/KTLX/KTLX20250615_000500_V06": build_volume(
            plain, vcp=35, seed=2, start_ms=START_MS + 300_000
        )[0],
    }
    _write_objects(root, objects)
    batch = [sweeps.index_row(r, None, Fetcher(objects)) for r in _rows(objects)]
    sweeps.write_batch(repo, "KTLX", batch, "test")
    group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    low, high = group["sweep_00.48_cs"], group["sweep_01.32_batch"]
    assert list(low["elevation_number"][:]) == [1, 3, 1]
    assert list(low["vcp"][:]) == [212, 212, 35]
    assert (np.diff(low["time"][:]) > 0).all()
    assert list(high["elevation_number"][:]) == [2, 3]


def test_forward_indexes_settled_volumes_and_records_late_ones(site_repo):
    repo, root = site_repo
    keys = [
        "2025/06/15/KTLX/KTLX20250615_000000_V06",
        "2025/06/15/KTLX/KTLX20250615_010000_V06",
        "2025/06/15/KTLX/KTLX20250615_020000_V06",
    ]
    objects = {
        k: build_volume(CUTS[:1], start_ms=_five_minutes(12 * i))[0] for i, k in enumerate(keys)
    }
    raw = objects[keys[0]]
    _write_objects(root, objects)
    listed = dict(objects)

    def lister(site, days, store):
        frame = pd.DataFrame(
            [
                {"key": k, "time": pd.Timestamp(k[-19:-4].replace("_", "T")), "suffix": "_V06"}
                for k in listed
            ]
        )
        frame["size"] = [len(listed[k]) for k in frame["key"]]
        frame["last_modified"] = _rows(listed)[0].last_modified
        assert days[-1] == dt.date(2025, 6, 15)
        return frame.sort_values("time").reset_index(drop=True)

    now = dt.datetime(2025, 6, 15, 3, 30, tzinfo=dt.timezone.utc)
    fetcher = Fetcher(objects)
    out = sweeps.forward(
        "KTLX", repo=repo, now=now, lister=lister, fetcher=fetcher, start="2025-06-15", daily=False
    )
    assert (out["volumes"], out["late"]) == (2, 0)
    late_key = "2025/06/15/KTLX/KTLX20250615_003000_V06"
    listed[late_key] = objects[late_key] = raw
    later = now + dt.timedelta(hours=2)
    out = sweeps.forward(
        "KTLX",
        repo=repo,
        now=later,
        lister=lister,
        fetcher=fetcher,
        start="2025-06-15",
        daily=False,
    )
    assert (out["volumes"], out["late"]) == (1, 1)
    assert sweeps.last_volume(repo)[1] == keys[2]
    late = sweeps.late_volumes(repo)
    assert list(late["key"]) == [late_key]
    assert "arrived after the newer volume" in late["reason"][0]
    out = sweeps.forward(
        "KTLX",
        repo=repo,
        now=later,
        lister=lister,
        fetcher=fetcher,
        start="2025-06-15",
        daily=False,
    )
    assert (out["volumes"], out["late"]) == (0, 0)
    assert len(sweeps.late_volumes(repo)) == 1


def test_a_volume_whose_sweeps_go_back_in_time_is_skipped(site_repo):
    repo, root = site_repo
    cut = [(1, 0.48, 720, {"REF": REF}, 1)]
    objects = {
        "2025/06/15/KTLX/KTLX20250615_000000_V06": build_volume(cut, start_ms=START_MS)[0],
        "2025/06/15/KTLX/KTLX20250615_000500_V06": build_volume(cut, start_ms=START_MS)[0],
        "2025/06/15/KTLX/KTLX20250615_001000_V06": build_volume(cut, start_ms=START_MS + 1)[0],
    }
    _write_objects(root, objects)
    batch = [sweeps.index_row(r, None, Fetcher(objects)) for r in _rows(objects)]
    out = sweeps.write_batch(repo, "KTLX", batch, "test")
    assert (out["referenced"], out["sweeps"]) == (2, 2)
    group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert list(group["volumes"]["status"][:]) == [0, 1, 0]
    assert "does not start after" in str(group["volumes"]["problem"][1])


ONE_CUT = [(1, 0.48, 720, {"REF": REF, "CFP": CFP}, 1)]


def _store(repo, root, volumes, now=None):
    """Write synthetic ``{key: raw}`` objects, index them and write one batch."""
    _write_objects(root, volumes)
    batch = [sweeps.index_row(r, None, Fetcher(volumes)) for r in _rows(volumes)]
    return sweeps.write_batch(repo, "KTLX", batch, "test", now=now), batch


def _key(minute):
    return f"2025/06/15/KTLX/KTLX20250615_00{minute:02d}00_V06"


def test_readback_matches_xradar_and_reports_a_corrupted_code(site_repo):
    pytest.importorskip("xradar")
    repo, root = site_repo
    objects = {_key(0): build_volume(CUTS, seed=1)[0]}
    _store(repo, root, objects)
    rows = _rows(objects)
    clean = sweeps.readback(repo, rows, fetcher=Fetcher(objects))
    assert clean["mismatches"] == [] and (clean["sweeps"], clean["moments"]) == (3, 6)

    def corrupted(raw):
        found = sweeps.xradar_sweeps(raw)
        found[0]["CCORH"] = found[0]["CCORH"].copy()
        found[0]["CCORH"][5, 7] = 99.0
        return found

    out = sweeps.readback(repo, rows, fetcher=Fetcher(objects), reference=corrupted)
    assert out["mismatches"] == [f"{_key(0)} sweep_00.48_cs/CCORH: values differ"]


def test_readback_reports_a_moment_only_one_side_holds(site_repo):
    repo, root = site_repo
    objects = {_key(0): build_volume(ONE_CUT)[0]}
    _store(repo, root, objects)

    def reference(raw):
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")["sweep_00.48_cs"]
        return [
            {
                "azimuth": group["ray_azimuth"][0],
                "DBZH": sweeps.physical(group, "DBZH", 0),
                "ZDR": np.zeros((720, 10)),
            }
        ]

    out = sweeps.readback(repo, _rows(objects), fetcher=Fetcher(objects), reference=reference)
    assert sorted(out["mismatches"]) == [
        f"{_key(0)} sweep_00.48_cs/CCORH: only in the store",
        f"{_key(0)} sweep_00.48_cs/ZDR: only in the reference",
    ]


def test_physical_reads_reserved_codes_as_missing():
    group = zarr.open_group(zarr.storage.MemoryStore(), mode="w")
    for name, scale, offset in (("DBZH", 2.0, 66.0), ("CCORH", 1.0, 8.0)):
        array = group.create_array(name, shape=(1, 1, 4), dtype="uint8", fill_value=0)
        array[0, 0] = [0, 1, 7, 8]
        array.attrs.update({"scale_factor": 1 / scale, "add_offset": -offset / scale})
    reflectivity = sweeps.physical(group, "DBZH", 0)[0]
    assert np.isnan(reflectivity[:2]).all() and reflectivity[2:].tolist() == [-29.5, -29.0]
    clutter = sweeps.physical(group, "CCORH", 0)[0]
    assert np.isnan(clutter[:3]).all() and clutter[3] == 0.0


def test_a_row_not_after_the_newest_goes_to_the_late_table(site_repo):
    repo, root = site_repo
    objects = {
        _key(0): build_volume(ONE_CUT)[0],
        _key(5): build_volume(ONE_CUT, start_ms=_five_minutes(1))[0],
    }
    _store(repo, root, {_key(5): objects[_key(5)]})
    _write_objects(root, objects)
    batch = [sweeps.index_row(r, None, Fetcher(objects)) for r in _rows(objects)]
    now = pd.Timestamp("2025-06-15 03:00")
    out = sweeps.write_batch(repo, "KTLX", batch, "again", now=now)
    assert (out["volumes"], out["late"]) == (0, 2)
    late = sweeps.late_volumes(repo)
    assert list(late["key"]) == [_key(0), _key(5)]
    assert (late["arrival"] == now.value // 10**9).all()
    assert all("not after the store's newest volume" in r for r in late["reason"])


def test_a_malformed_volume_is_recorded_and_the_batch_goes_on(site_repo, monkeypatch):
    repo, root = site_repo
    objects = {
        _key(0): build_volume(ONE_CUT)[0],
        _key(5): build_volume(ONE_CUT, start_ms=_five_minutes(1), short_codes=3)[0],
        _key(10): build_volume(ONE_CUT, start_ms=_five_minutes(2))[0],
    }
    out, batch = _store(repo, root, objects)
    assert out["referenced"] == 2
    assert "lists 1832 gates" in batch[1].problem

    def broken(raw):
        raise RuntimeError("boom")

    monkeypatch.setattr(l2, "index_volume", broken)
    item = sweeps.index_row(_rows(objects)[0], None, Fetcher(objects))
    assert item.problem == "index failed: RuntimeError: boom"


def test_short_blocks_and_bodies_raise():
    raw, _ = build_volume(ONE_CUT, short_codes=3)
    sweep_span = raw[l2.split_records(raw, l2.VOLUME_HEADER)[1][0] :]
    with pytest.raises(l2.SpanError, match="lists 1832 gates"):
        l2.decode_sweep(sweep_span, "REF", (720, 1832), "uint8")
    with pytest.raises(l2.SpanError):
        l2.radial(memoryview(bytes(20)))
    with pytest.raises(l2.SpanError):
        l2.parse_msg5(memoryview(bytes(10)))


def test_a_skipped_volume_does_not_raise_the_time_floor(site_repo):
    repo, root = site_repo
    low, middle, high = (
        (1, 0.48, 720, {"REF": REF}, 1),
        (2, 0.88, 720, {"REF": REF}, 1),
        (3, 1.32, 720, {"REF": REF}, 1),
    )
    objects = {
        # sweep_00.48 at +0 s, sweep_00.88 at +14.4 s, sweep_01.32 at +28.8 s.
        _key(0): build_volume([low, middle, high])[0],
        # sweep_00.48 at +1 s is fine; sweep_01.32 at +15.4 s is not after +28.8 s.
        _key(5): build_volume([low, high], start_ms=START_MS + 1000)[0],
        # sweep_00.48 at +0.5 s is after the store's +0 s, though not after the skipped +1 s.
        _key(10): build_volume([low], start_ms=START_MS + 500)[0],
    }
    out, batch = _store(repo, root, objects)
    assert [b.problem is None for b in batch] == [True, False, True]
    assert out["referenced"] == 2


def test_variant_groups_are_capped(site_repo):
    repo, root = site_repo
    objects = {
        _key(i): build_volume(
            [(1, 0.48, 720, {"REF": (1832 - i, 2125, 250, 8, 2.0, 66.0)}, 1)],
            start_ms=_five_minutes(i),
        )[0]
        for i in range(sweeps.MAX_VARIANTS + 1)
    }
    out, batch = _store(repo, root, objects)
    assert out["referenced"] == sweeps.MAX_VARIANTS
    assert batch[-1].problem == f"sweep_00.48_cs: more than {sweeps.MAX_VARIANTS} layouts"
    group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert f"sweep_00.48_cs_v{sweeps.MAX_VARIANTS}" in group


def test_a_lost_commit_race_writes_nothing_and_a_rerun_writes_once(site_repo, monkeypatch):
    import icechunk

    repo, root = site_repo
    objects = {_key(5 * i): build_volume(ONE_CUT, start_ms=_five_minutes(i))[0] for i in range(3)}
    _write_objects(root, objects)
    rows = pd.DataFrame([vars(r) for r in _rows(objects)])
    sweeps.write_batch(repo, "KTLX", [], "empty")
    real = sweeps._commit

    def racing(session, message):
        other = repo.writable_session("main")
        zarr.open_group(other.store, mode="r+").attrs["racer"] = True
        other.commit("a concurrent writer")
        return real(session, message)

    monkeypatch.setattr(sweeps, "_commit", racing)
    with pytest.raises(icechunk.ConflictError):
        sweeps.ingest_rows("KTLX", rows, repo, store=object(), fetcher=Fetcher(objects))
    assert sweeps.last_volume(repo) is None
    monkeypatch.setattr(sweeps, "_commit", real)
    out = sweeps.ingest_rows("KTLX", rows, repo, store=object(), fetcher=Fetcher(objects))
    again = sweeps.ingest_rows("KTLX", rows, repo, store=object(), fetcher=Fetcher(objects))
    assert (out["referenced"], again["volumes"], again["late"]) == (3, 0, 0)
    group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert list(group["volumes"]["key"][:]) == list(objects)


def test_a_vcp_change_between_volumes_keeps_the_groups(site_repo):
    repo, root = site_repo
    objects = {
        _key(0): build_volume(CUTS, vcp=212)[0],
        _key(5): build_volume(CUTS, vcp=35, start_ms=_five_minutes(1))[0],
    }
    _store(repo, root, objects)
    group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    for name in ("sweep_00.48_cs", "sweep_00.48_cdw", "sweep_01.32_batch"):
        assert list(group[name]["vcp"][:]) == [212, 35]
    assert not any("_v" in name for name in group.group_keys())


def test_unknown_blocks_are_recorded(site_repo):
    repo, root = site_repo
    extra = b"DXYZ" + bytes(28)
    objects = {_key(0): build_volume(ONE_CUT, extra_block=extra)[0]}
    out, _ = _store(repo, root, objects)
    assert out["referenced"] == 1
    group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert list(group["volumes"]["unknown_blocks"][:]) == ["DXYZ"]


def test_two_new_sweeps_of_one_base_with_different_layouts_get_two_groups(site_repo):
    repo, root = site_repo
    wide = (1, 0.48, 720, {"REF": REF}, 1)
    narrow = (2, 0.48, 720, {"REF": (1500, 2125, 250, 8, 2.0, 66.0)}, 1)
    objects = {_key(0): build_volume([wide, narrow])[0]}
    out, batch = _store(repo, root, objects)
    assert batch[0].problem is None and out["sweeps"] == 2
    group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert group["sweep_00.48_cs"]["DBZH"].shape == (1, 720, 1832)
    assert group["sweep_00.48_cs_v2"]["DBZH"].shape == (1, 720, 1500)
    assert group["sweep_00.48_cs_v2"].attrs["layout"]["moments"]["DBZH"][0] == 1500


def test_forward_starts_at_the_forward_start_and_records_it(site_repo):
    """Volumes before the start are left out and the store records its start."""
    repo, root = site_repo
    objects = {
        _key(minute): build_volume(ONE_CUT, start_ms=_five_minutes(minute // 5))[0]
        for minute in (0, 5, 10)
    }
    _write_objects(root, objects)
    rows = pd.DataFrame([vars(row) for row in _rows(objects)])
    fetcher = Fetcher(objects)
    out = sweeps.ingest_rows("KTLX", rows, repo=repo, fetcher=fetcher, start="2025-06-15 00:05")
    assert (out["volumes"], out["before_start"]) == (2, 1)
    group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert group.attrs["start"] == "2025-06-15T00:05:00Z"
    assert group["volumes/time"].shape == (2,)
    with pytest.raises(ValueError, match="starts at"):
        sweeps.ingest_rows("KTLX", rows, repo=repo, fetcher=fetcher, start="2025-06-15")


def test_forward_lists_nothing_before_the_forward_start(site_repo):
    """A new store waits for the forward start instead of indexing older days."""
    repo, _ = site_repo
    assert sweeps.FORWARD_START == pd.Timestamp("2027-01-01")

    def lister(site, days, store):
        raise AssertionError("listed before the start")

    now = dt.datetime(2026, 12, 29, 12, tzinfo=dt.timezone.utc)
    out = sweeps.forward("KTLX", repo=repo, now=now, lister=lister)
    assert out["volumes"] == 0
    seen = []

    def lister_after(site, days, store):
        seen.extend(days)
        return pd.DataFrame(columns=["key", "time", "suffix", "size", "last_modified"])

    now = dt.datetime(2027, 1, 2, 12, tzinfo=dt.timezone.utc)
    sweeps.forward("KTLX", repo=repo, now=now, lister=lister_after)
    assert min(seen) == dt.date(2027, 1, 1)


def test_the_ray_encoding_is_lossless_through_the_store(site_repo):
    """Ray geometry written with the encoding reads back bit for bit."""
    repo, root = site_repo
    objects = {
        _key(5 * i): build_volume(CUTS, seed=i, jitter=0.013 * i, start_ms=_five_minutes(i))[0]
        for i in range(3)
    }
    _store(repo, root, objects)
    group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    for name in ("sweep_00.48_cs", "sweep_01.32_batch"):
        sweep = group[name]
        assert sweep.attrs["ray_encoding"] == sweeps.RAY_ENCODING
        assert [type(f).__name__ for f in sweep["ray_time"].filters] == ["Delta"]
        for index, raw in enumerate(objects.values()):
            found = [s for s in l2.index_volume(raw).sweeps if sweeps.group_base(s) == name][0]
            order = np.argsort(found.azimuth, kind="stable")
            start = int(found.time_ms.min())
            for array, expected in (
                ("ray_azimuth", found.azimuth[order].astype("float32")),
                ("ray_elevation", found.elevation[order].astype("float32")),
                ("ray_time", (found.time_ms[order] - start).astype("int32")),
            ):
                stored = sweep[array][index]
                assert stored.dtype == expected.dtype
                assert stored.tobytes() == expected.tobytes(), (name, array, index)


def _snapshot(repo):
    return repo.lookup_branch("main")


def _frame(objects):
    return pd.DataFrame([vars(row) for row in _rows(objects)])


def test_a_store_with_volumes_and_no_start_is_refused_unchanged(site_repo):
    """A pilot store never adopts a start; the refusal writes nothing."""
    repo, root = site_repo
    objects = {_key(0): build_volume(ONE_CUT)[0]}
    _store(repo, root, objects)
    before = _snapshot(repo)
    later = {_key(5): build_volume(ONE_CUT, start_ms=_five_minutes(1))[0]}
    _write_objects(root, later)
    fetcher = Fetcher(later)
    with pytest.raises(ValueError, match="records no start"):
        sweeps.ingest_rows("KTLX", _frame(later), repo=repo, fetcher=fetcher, start="2025-06-15")
    with pytest.raises(ValueError, match="records no start"):
        sweeps.forward("KTLX", repo=repo, lister=None, fetcher=fetcher, start="2025-06-15")
    batch = [sweeps.index_row(r, None, fetcher) for r in _rows(later)]
    with pytest.raises(ValueError, match="records no start"):
        sweeps.write_batch(repo, "KTLX", batch, "test", start="2025-06-15")
    assert _snapshot(repo) == before
    group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert "start" not in group.attrs


def test_a_start_mismatch_is_refused_and_leaves_the_store_unchanged(site_repo):
    """ingest_rows and write_batch both refuse a start other than the recorded one."""
    repo, root = site_repo
    objects = {_key(0): build_volume(ONE_CUT)[0]}
    _write_objects(root, objects)
    sweeps.ingest_rows(
        "KTLX", _frame(objects), repo=repo, fetcher=Fetcher(objects), start="2025-06-15"
    )
    before = _snapshot(repo)
    later = {_key(5): build_volume(ONE_CUT, start_ms=_five_minutes(1))[0]}
    _write_objects(root, later)
    fetcher = Fetcher(later)
    with pytest.raises(ValueError, match="starts at"):
        sweeps.ingest_rows("KTLX", _frame(later), repo=repo, fetcher=fetcher, start="2025-06-14")
    batch = [sweeps.index_row(r, None, fetcher) for r in _rows(later)]
    with pytest.raises(ValueError, match="starts at"):
        sweeps.write_batch(repo, "KTLX", batch, "test", start="2025-06-14")
    assert _snapshot(repo) == before
    out = sweeps.write_batch(repo, "KTLX", batch, "test", start="2025-06-15")
    assert out["volumes"] == 1


def test_a_late_volume_after_the_start_goes_to_the_late_table(site_repo):
    """A volume after the start but behind the newest is recorded in /late."""
    repo, root = site_repo
    objects = {
        _key(minute): build_volume(ONE_CUT, start_ms=_five_minutes(minute // 5))[0]
        for minute in (0, 5, 10)
    }
    _write_objects(root, objects)
    rows = _frame(objects)
    fetcher = Fetcher(objects)
    kwargs = {"repo": repo, "fetcher": fetcher, "start": "2025-06-15 00:01"}
    out = sweeps.ingest_rows("KTLX", rows[rows["key"] != _key(5)], **kwargs)
    assert (out["volumes"], out["before_start"]) == (1, 1)
    out = sweeps.ingest_rows("KTLX", rows[rows["key"] == _key(5)], **kwargs)
    assert (out["volumes"], out["late"], out["before_start"]) == (0, 1, 0)
    assert list(sweeps.late_volumes(repo)["key"]) == [_key(5)]


def test_appending_keeps_the_group_codecs_and_ray_encoding(site_repo):
    """A second batch appends with the codecs the group was created with."""
    repo, root = site_repo
    _store(repo, root, {_key(0): build_volume(CUTS, seed=1)[0]})

    def codecs():
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
        sweep = group["sweep_00.48_cs"]
        arrays = {
            name: (
                [type(f).__name__ for f in sweep[name].filters],
                [c.to_dict() for c in sweep[name].compressors],
            )
            for name in ("ray_azimuth", "ray_elevation", "ray_time")
        }
        return sweep.attrs["ray_encoding"], arrays, sweep["ray_time"].shape[0]

    encoding, first, count = codecs()
    _store(repo, root, {_key(5): build_volume(CUTS, seed=2, start_ms=_five_minutes(1))[0]})
    again, second, appended = codecs()
    assert (again, second, appended) == (encoding, first, count + 1)
    assert encoding == sweeps.RAY_ENCODING
    assert first["ray_time"][0] == ["Delta"]


def test_daily_forward_commits_each_settled_day_once(site_repo):
    """By default only days that ended FORWARD_SETTLE ago are indexed, a commit a day."""
    repo, root = site_repo
    keys = [
        "2025/06/15/KTLX/KTLX20250615_000000_V06",
        "2025/06/15/KTLX/KTLX20250615_010000_V06",
        "2025/06/16/KTLX/KTLX20250616_000000_V06",
        "2025/06/16/KTLX/KTLX20250616_010000_V06",
        "2025/06/17/KTLX/KTLX20250617_000000_V06",
    ]
    objects = {
        k: build_volume(CUTS[:1], start_ms=_five_minutes(12 * i))[0] for i, k in enumerate(keys)
    }
    _write_objects(root, objects)
    rows = pd.DataFrame([vars(row) for row in _rows(objects)])

    def commits():
        return [c.message for c in repo.ancestry(branch="main") if "volumes" in c.message]

    fetcher = Fetcher(objects)
    kwargs = {"repo": repo, "lister": lambda *_: rows, "fetcher": fetcher, "start": "2025-06-15"}
    before = len(commits())
    now = dt.datetime(2025, 6, 17, 1, 30, tzinfo=dt.timezone.utc)
    assert sweeps.forward("KTLX", now=now, **kwargs)["volumes"] == 2
    assert len(commits()) - before == 1
    now = dt.datetime(2025, 6, 17, 2, 30, tzinfo=dt.timezone.utc)
    assert sweeps.forward("KTLX", now=now, **kwargs)["volumes"] == 2
    assert len(commits()) - before == 2
    assert sweeps.last_volume(repo)[1] == keys[3]


def test_readback_retries_storage_errors_and_reports_them(site_repo, monkeypatch):
    """Only transient StorageErrors are retried, counted and listed; others raise at once."""
    import icechunk

    pytest.importorskip("xradar")
    repo, root = site_repo
    objects = {_key(0): build_volume(ONE_CUT)[0]}
    _store(repo, root, objects)
    rows = _rows(objects)
    real = sweeps._readback_volume
    calls = []

    def failing_with(*errors):
        def read(*args):
            calls.append(1)
            if len(calls) <= len(errors):
                raise errors[len(calls) - 1]
            return real(*args)

        return read

    timeout = icechunk.StorageError("dispatch failure: HTTP connect timeout occurred after 3.1s")
    monkeypatch.setattr(sweeps, "_readback_volume", failing_with(timeout))
    out = sweeps.readback(repo, rows, None, Fetcher(objects), backoff=0)
    assert (out["volumes"], out["retries"], out["mismatches"], len(calls)) == (1, 1, [], 2)
    assert "connect timeout" in out["retried"][0]

    calls.clear()
    missing = icechunk.StorageError("error fetching virtual reference: 404 Not Found NoSuchKey")
    monkeypatch.setattr(sweeps, "_readback_volume", failing_with(missing, missing))
    with pytest.raises(icechunk.StorageError, match="404"):
        sweeps.readback(repo, rows, None, Fetcher(objects), backoff=0)
    assert len(calls) == 1

    calls.clear()
    monkeypatch.setattr(sweeps, "_readback_volume", failing_with(*[timeout] * 5))
    with pytest.raises(icechunk.StorageError, match="timeout"):
        sweeps.readback(repo, rows, None, Fetcher(objects), retries=2, backoff=0)
    assert len(calls) == 3

    calls.clear()
    monkeypatch.setattr(sweeps, "_readback_volume", failing_with(ValueError("bad sweep")))
    with pytest.raises(ValueError, match="bad sweep"):
        sweeps.readback(repo, rows, None, Fetcher(objects), backoff=0)
    assert len(calls) == 1


def test_storage_error_kinds():
    """Timeouts, connection errors, 5xx and throttling are transient; 404 and auth are not."""
    transient = sweeps.transient_storage_error
    assert transient(OSError("HTTP connect timeout occurred after 3.1s"))
    assert transient(OSError("status 503 Service Unavailable"))
    assert transient(OSError("SlowDown: please reduce your request rate"))
    assert not transient(OSError("404 Not Found"))
    assert not transient(OSError("Access Denied (403) after connection reset"))
    assert not transient(OSError("checksum mismatch"))


def test_daily_forward_records_late_volumes_of_an_earlier_day(site_repo):
    """With the default daily cadence a late upload for an indexed day reaches /late."""
    repo, root = site_repo
    keys = [
        "2025/06/15/KTLX/KTLX20250615_000000_V06",
        "2025/06/15/KTLX/KTLX20250615_010000_V06",
        "2025/06/16/KTLX/KTLX20250616_000000_V06",
    ]
    objects = {
        k: build_volume(CUTS[:1], start_ms=_five_minutes(12 * i))[0] for i, k in enumerate(keys)
    }
    _write_objects(root, objects)
    kwargs = {"repo": repo, "fetcher": Fetcher(objects), "start": "2025-06-15"}

    def lister(site, days, store):
        frame = pd.DataFrame([vars(row) for row in _rows(objects)])
        return frame[frame["time"].dt.date.isin(days)].reset_index(drop=True)

    now = dt.datetime(2025, 6, 17, 3, tzinfo=dt.timezone.utc)
    assert sweeps.forward("KTLX", now=now, lister=lister, **kwargs)["volumes"] == 3
    late_key = "2025/06/15/KTLX/KTLX20250615_003000_V06"
    objects[late_key] = build_volume(CUTS[:1], start_ms=_five_minutes(6))[0]
    _write_objects(root, objects)
    out = sweeps.forward("KTLX", now=now, lister=lister, **kwargs)
    assert (out["volumes"], out["late"]) == (0, 1)
    assert list(sweeps.late_volumes(repo)["key"]) == [late_key]
    with pytest.raises(ValueError, match="daily=False"):
        sweeps.forward("KTLX", now=now, lister=lister, batch_volumes=10, **kwargs)
