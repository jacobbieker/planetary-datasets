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


def _block_moment(name, gates, first, spacing, bits, scale, offset, codes):
    head = b"D" + name.encode()
    head += struct.pack(">IHhHhhBB", 0, gates, first, spacing, 16, 16, 0, bits)
    head += struct.pack(">ff", scale, offset)
    return head + codes.astype(">u1" if bits == 8 else ">u2").tobytes()


def _block_vol(vcp):
    body = b"RVOL" + struct.pack(">BB", 2, 0) + struct.pack(">H", 44)
    body += struct.pack(">ffh", 35.33, -97.28, 370) + bytes(22)
    body += struct.pack(">H", vcp) + bytes(2)
    return body


def _block_rad():
    return b"RRAD" + struct.pack(">H", 28) + struct.pack(">h", 1173) + bytes(8)


def _radial(ms, azimuth, number, elevation, moments, vcp, rng):
    blocks = [_block_vol(vcp), b"RELV" + bytes(8), _block_rad() + struct.pack(">h", 2860)]
    blocks[2] += bytes(28 - len(blocks[2]))
    codes = {}
    for name, (gates, first, spacing, bits, scale, offset) in moments.items():
        top = 255 if bits == 8 else 1023
        values = rng.integers(0, top + 1, gates)
        codes[name] = values
        blocks.append(_block_moment(name, gates, first, spacing, bits, scale, offset, values))
    pointers_at = 32
    table = 32 + 4 * len(blocks)
    pointers, position = [], table
    for block in blocks:
        pointers.append(position)
        position += len(block)
    head = b"KTLX" + struct.pack(">IHHf", ms % 86_400_000, ms // 86_400_000 + 1, 1, azimuth)
    head += struct.pack(">BBHBBBBf", 0, 0, 0, 1, 1, number, 1, elevation)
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


def build_volume(cuts, vcp=212, seed=0, interleave=False, jitter=0.0, start_ms=START_MS):
    """A synthetic Archive II volume and, per cut, the codes written, in file order.

    ``cuts`` are ``(number, angle, rays, moments, waveform)``; the radials' measured
    elevation is the angle plus ``jitter``.
    """
    rng = np.random.default_rng(seed)
    out = b"AR2V0006.001" + struct.pack(">II", 20_000, 0) + b"KTLX"
    metadata = [
        _other_message(k, _msg5(vcp, cuts) if k == 5 else b"") for k in (15, 13, 18, 3, 5, 2)
    ]
    out += _record(b"".join(metadata))
    written, records = [], []
    ms = start_ms
    for number, angle, rays, moments, _ in cuts:
        elevation = angle + jitter
        cut = {"azimuth": [], "codes": {name: [] for name in moments}}
        radials = []
        for ray in range(rays):
            azimuth = (37.25 + ray * 360.0 / rays) % 360.0
            message, codes = _radial(ms, azimuth, number, elevation, moments, vcp, rng)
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


def _rows(objects, base=dt.datetime(2025, 6, 15)):
    out = []
    # Virtual refs are checked against the object's mtime: the files are written just now.
    modified = pd.Timestamp.now(tz="UTC").tz_localize(None).floor("s") + pd.Timedelta("1h")
    for i, (key, raw) in enumerate(objects.items()):
        suffix = key.rsplit("_", 1)[-1]
        out.append(
            SimpleNamespace(
                key=key,
                time=pd.Timestamp(base + dt.timedelta(minutes=5 * i)),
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
    second, written2 = build_volume(CUTS, seed=2)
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
    assert out == {"volumes": 4, "referenced": 2, "sweeps": 6, "refs": 12, "groups": 3}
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
    with pytest.raises(ValueError, match="not after"):
        sweeps.write_batch(repo, "KTLX", batch[:1], "again")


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


def test_a_short_read_is_recorded_not_referenced(site_repo):
    repo, root = site_repo
    raw, _ = build_volume(CUTS[:1])
    objects = {"2025/06/15/KTLX/KTLX20250615_000000_V06": raw}
    rows = _rows(objects)
    rows[0].size = len(raw) + 1
    item = sweeps.index_row(rows[0], None, Fetcher(objects))
    assert item.problem.startswith("read ")
    assert sweeps.write_batch(repo, "KTLX", [item], "test")["referenced"] == 0


def test_store_prefix_refuses_odd_sites():
    assert sweeps.store_prefix("KTLX") == "bkr/precipradar/nexrad_level2/KTLX.icechunk"
    with pytest.raises(ValueError):
        sweeps.store_prefix("../x")


def test_elevation_jitter_stays_in_one_group(site_repo):
    repo, root = site_repo
    first, _ = build_volume([(1, 0.48, 720, {"REF": REF}, 1)], seed=1, jitter=-0.04)
    second, _ = build_volume([(1, 0.48, 720, {"REF": REF}, 1)], seed=2, jitter=0.08)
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


def test_forward_indexes_settled_volumes_and_counts_late_ones(site_repo):
    repo, root = site_repo
    raw, _ = build_volume(CUTS[:1])
    keys = [
        "2025/06/15/KTLX/KTLX20250615_000000_V06",
        "2025/06/15/KTLX/KTLX20250615_010000_V06",
        "2025/06/15/KTLX/KTLX20250615_020000_V06",
    ]
    objects = {k: raw for k in keys}
    _write_objects(root, objects)
    listed = dict(objects)

    def lister(site, days, store):
        frame = pd.DataFrame(
            [
                {"key": k, "time": pd.Timestamp(k[-19:-4].replace("_", "T")), "suffix": "_V06"}
                for k in listed
            ]
        )
        frame["size"] = len(raw)
        frame["last_modified"] = _rows(listed)[0].last_modified
        assert days[-1] == dt.date(2025, 6, 15)
        return frame.sort_values("time").reset_index(drop=True)

    now = dt.datetime(2025, 6, 15, 3, 30, tzinfo=dt.timezone.utc)
    fetcher = Fetcher(objects)
    out = sweeps.forward("KTLX", repo=repo, now=now, lister=lister, fetcher=fetcher)
    assert (out["volumes"], out["late"]) == (2, 0)
    late_key = "2025/06/15/KTLX/KTLX20250615_003000_V06"
    listed[late_key] = objects[late_key] = raw
    later = now + dt.timedelta(hours=2)
    out = sweeps.forward("KTLX", repo=repo, now=later, lister=lister, fetcher=fetcher)
    assert (out["volumes"], out["late"]) == (1, 1)
    assert sweeps.last_volume(repo)[1] == keys[2]


def test_a_volume_whose_sweeps_go_back_in_time_is_skipped(site_repo):
    repo, root = site_repo
    cut = [(1, 0.48, 720, {"REF": REF}, 1)]
    objects = {
        "2025/06/15/KTLX/KTLX20250615_000000_V06": build_volume(cut, start_ms=START_MS)[0],
        "2025/06/15/KTLX/KTLX20250615_000500_V06": build_volume(cut, start_ms=START_MS - 1)[0],
        "2025/06/15/KTLX/KTLX20250615_001000_V06": build_volume(cut, start_ms=START_MS + 1)[0],
    }
    _write_objects(root, objects)
    batch = [sweeps.index_row(r, None, Fetcher(objects)) for r in _rows(objects)]
    out = sweeps.write_batch(repo, "KTLX", batch, "test")
    assert (out["referenced"], out["sweeps"]) == (2, 2)
    group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert list(group["volumes"]["status"][:]) == [0, 1, 0]
    assert "starts before" in str(group["volumes"]["problem"][1])
