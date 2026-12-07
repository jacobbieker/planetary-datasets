"""MTG Lightning Imager L2 products copied from the Data Store into one store."""

from __future__ import annotations

import datetime as dt
import io
import zipfile

import h5netcdf
import numpy as np
import pytest
import xarray as xr

from planetary_datasets.providers.eumetsat import mtg_li

START = dt.datetime(2026, 12, 1, 12)
NOW = dt.datetime(2026, 12, 3)
EPOCH = "seconds since 2000-01-01 00:00:00.0"
PACKED_LAT = {"scale_factor": np.float32(0.0027), "add_offset": np.float32(0.0)}


def _seconds(when: dt.datetime) -> float:
    return (when - dt.datetime(2000, 1, 1)).total_seconds()


def _globals(f, when: dt.datetime) -> None:
    f.attrs["time_coverage_start"] = f"{when:%Y%m%d%H%M%S}"
    f.attrs["time_coverage_end"] = f"{when + dt.timedelta(minutes=10):%Y%m%d%H%M%S}"
    f.attrs["platform"] = "MTI1"


def _var(group, name, dims, values, **attrs):
    var = group.create_variable(name, dims, data=values, fillvalue=attrs.pop("_FillValue", None))
    for key, value in attrs.items():
        var.attrs[key] = value
    return var


def lfl_body(when: dt.datetime, flashes: int) -> bytes:
    """A flashes body: one flat list of flashes and per-file scalars."""
    buf = io.BytesIO()
    with h5netcdf.File(buf, "w") as f:
        _globals(f, when)
        f.dimensions = {"flashes": flashes, "truncated_flash": 1, "auxiliary_dataset": 2}
        _var(f, "l1b_missing_warning", (), np.int8(0), long_name="missing")
        _var(f, "auxiliary_dataset_status", ("auxiliary_dataset",), np.array([1, 0], "int8"))
        _var(
            f,
            "flash_time",
            ("flashes",),
            _seconds(when) + np.arange(flashes, dtype="float64"),
            units=EPOCH,
        )
        _var(
            f,
            "latitude",
            ("flashes",),
            np.arange(flashes, dtype="int16") * 100,
            _FillValue=np.int16(-32767),
            units="degrees_north",
            **PACKED_LAT,
        )
        _var(f, "flash_id", ("flashes",), np.arange(flashes, dtype="uint32"))
        _var(f, "truncated_flashes", ("truncated_flash",), np.array([flashes - 1], "uint16"))
    return buf.getvalue()


def lef_body(when: dt.datetime, events: dict[str, int]) -> bytes:
    """An events body: events split between optical channels, each with its own epoch."""
    buf = io.BytesIO()
    with h5netcdf.File(buf, "w") as f:
        _globals(f, when)
        f.dimensions = {"auxiliary_dataset": 2}
        processor = f.create_group("state").create_group("processor")
        _var(processor, "auxiliary_dataset_status", ("auxiliary_dataset",), np.zeros(2, "int8"))
        data = f.create_group("data")
        _var(data, "yaw_flip_summer", (), np.uint8(1), _FillValue=np.uint8(255))
        for i, (camera, n) in enumerate(events.items()):
            g = data.create_group(camera)
            g.dimensions = {"events": n}
            _var(g, "detector", (), np.uint8(i), _FillValue=np.uint8(255))
            _var(g, "epoch_time", (), np.float64(_seconds(when) + i), units=EPOCH)
            _var(g, "time_offset", ("events",), np.linspace(0, 1, n).astype("float32"))
            _var(
                g,
                "latitude",
                ("events",),
                np.full(n, 10 * (i + 1), "int16"),
                _FillValue=np.int16(-32767),
                **PACKED_LAT,
            )
    return buf.getvalue()


def af_body(when: dt.datetime, pixels: int) -> bytes:
    """An accumulated-flashes body: pixels of 20 accumulations, offsets into them."""
    buf = io.BytesIO()
    with h5netcdf.File(buf, "w") as f:
        _globals(f, when)
        f.dimensions = {"pixels": pixels, "accumulations": 20}
        _var(f, "mtg_geos_projection", (), np.int32(-2147483647))
        _var(
            f,
            "accumulation_start_times",
            ("accumulations",),
            _seconds(when) + 30.0 * np.arange(20),
            units=EPOCH,
        )
        _var(f, "accumulation_offsets", ("accumulations",), np.arange(20, dtype="uint32"))
        _var(
            f,
            "x",
            ("pixels",),
            np.arange(pixels, dtype="int16"),
            scale_factor=np.float64(-5.58871526031607e-05),
            add_offset=np.float64(0.155617776423501),
        )
        _var(
            f,
            "flash_accumulation",
            ("pixels",),
            np.ones(pixels, "uint16"),
            _FillValue=np.uint16(65535),
            scale_factor=np.float64(0.001),
        )
    return buf.getvalue()


class FakeProduct:
    def __init__(self, kind: str, when: dt.datetime, body: bytes, minutes: int = 10):
        self.sensing_start = when
        self.sensing_end = when + dt.timedelta(minutes=minutes)
        self.name = (
            f"W_XX-EUMETSAT-Darmstadt,IMG+SAT,MTI1+LI-2-{kind}--FD--x-x--ARC-x_C_EUMT_"
            f"{when:%Y%m%d%H%M%S}_L2PF_OPE_{when:%Y%m%d%H%M%S}_N__O_0001_0000"
        )
        self.body = body
        self.opened = 0

    def __str__(self) -> str:
        return self.name

    def open(self):
        self.opened += 1
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as zf:
            zf.writestr(self.name.replace("x-x--ARC-x", "CHK-BODY--ARC-NC4E") + ".nc", self.body)
            zf.writestr(self.name.replace("x-x--ARC-x", "CHK-TRAIL--ARC-NC4E") + ".nc", b"x")
            zf.writestr("manifest.xml", b"<xml/>")
        buf.seek(0)
        return buf


class FakeCollection:
    def __init__(self, products):
        self.products = products

    def search(self, dtstart, dtend):
        return [p for p in self.products if p.sensing_end > dtstart and p.sensing_start < dtend]


class FakeStore:
    def __init__(self, by_group: dict[str, list[FakeProduct]]):
        self.collections = {
            mtg_li.PRODUCTS[group][0]: FakeCollection(products)
            for group, products in by_group.items()
        }

    def get_collection(self, collection_id):
        return self.collections.get(collection_id, FakeCollection([]))


def _open(config, group: str) -> xr.Dataset:
    store = mtg_li.open_repo(config).readonly_session("main").store
    return xr.open_zarr(store, group=group, consolidated=False)


def test_flashes_append_with_their_files_times_and_packing(local_config):
    products = [
        FakeProduct("LFL", START + dt.timedelta(minutes=10 * i), lfl_body(START, 3 + i))
        for i in range(3)
    ]
    written = mtg_li.run_group(
        "lfl", local_config, START, START + dt.timedelta(hours=6), NOW, FakeStore({"lfl": products})
    )
    assert written == 3
    ds = _open(local_config, "lfl")
    assert ds.sizes["flash"] == 3 + 4 + 5
    assert ds.sizes["file"] == 3
    assert list(ds.flash_file_index.values) == [0] * 3 + [1] * 4 + [2] * 5
    # Packed as published, decoded on read.
    assert ds.latitude.encoding["dtype"] == np.dtype("int16")
    np.testing.assert_allclose(ds.latitude.values[:3], [0, 0.27, 0.54], atol=1e-6)
    assert ds.flash_time.values[0] == np.datetime64("2026-12-01T12:00:00")
    assert list(ds.truncated_flashes.values) == [2, 3, 4]
    assert list(ds.platform.values) == ["MTI1"] * 3
    assert ds.l1b_missing_warning.dims == ("file",)
    assert ds.auxiliary_dataset_status.dims == ("file", "auxiliary_dataset")


def test_events_of_the_four_channels_are_one_list_with_their_channel(local_config):
    counts = {"north": 2, "south": 0, "east": 5, "west": 1}
    product = FakeProduct("LEF", START, lef_body(START, counts))
    mtg_li.run_group(
        "lef",
        local_config,
        START,
        START + dt.timedelta(hours=1),
        NOW,
        FakeStore({"lef": [product]}),
    )
    ds = _open(local_config, "lef")
    assert ds.sizes["event"] == 8
    assert list(ds.event_camera.values) == [0, 0, 2, 2, 2, 2, 2, 3]
    assert ds.event_camera.attrs["flag_meanings"] == "north south east west"
    assert ds.epoch_time.dims == ("file", "camera")
    assert list(ds.detector.values[0]) == [0, 1, 2, 3]
    np.testing.assert_allclose(ds.latitude.values, [0.027] * 2 + [0.081] * 5 + [0.108])
    assert ds.yaw_flip_summer.dims == ("file",)


def test_a_channel_missing_from_a_file_is_filled(local_config):
    product = FakeProduct("LEF", START, lef_body(START, {"north": 1, "west": 2}))
    mtg_li.run_group(
        "lef",
        local_config,
        START,
        START + dt.timedelta(hours=1),
        NOW,
        FakeStore({"lef": [product]}),
    )
    ds = _open(local_config, "lef")
    assert list(ds.event_camera.values) == [0, 3, 3]
    detector = ds.detector.values[0]
    assert detector[0] == 0 and np.isnan(detector[1]) and np.isnan(detector[2])


def test_accumulated_grids_keep_their_accumulations_and_pixels(local_config):
    products = [
        FakeProduct("AF", START + dt.timedelta(minutes=10 * i), af_body(START, 4)) for i in range(2)
    ]
    mtg_li.run_group(
        "af", local_config, START, START + dt.timedelta(hours=6), NOW, FakeStore({"af": products})
    )
    ds = _open(local_config, "af")
    assert ds.sizes["pixel"] == 8
    assert ds.sizes["accumulation"] == 40
    assert list(ds.accumulation_file_index.values) == [0] * 20 + [1] * 20
    assert ds.x.encoding["dtype"] == np.dtype("int16")
    np.testing.assert_allclose(ds.flash_accumulation.values, 0.001)


def test_partitions_are_kept_to_their_window_and_written_once(local_config):
    inside = FakeProduct("LFL", START + dt.timedelta(minutes=50), lfl_body(START, 2))
    # Sensed in the previous partition, though its window reaches into this one.
    before = FakeProduct("LFL", START - dt.timedelta(minutes=5), lfl_body(START, 9))
    store = FakeStore({"lfl": [before, inside]})
    end = START + dt.timedelta(hours=6)
    assert mtg_li.run_group("lfl", local_config, START, end, NOW, store) == 1
    assert _open(local_config, "lfl").sizes["flash"] == 2
    assert mtg_li.run_group("lfl", local_config, START, end, NOW, store) == 0
    assert inside.opened == 1


def test_a_reprocessed_product_is_taken_once():
    first = FakeProduct("LFL", START, b"")
    later = FakeProduct("LFL", START, b"")
    later.name = first.name.replace("_C_EUMT_2026", "_C_EUMT_2027")
    found = mtg_li.search(
        FakeStore({"lfl": [later, first]}), "lfl", START, START + dt.timedelta(hours=1)
    )
    assert found == [later]


def test_an_old_empty_partition_is_ledgered_and_a_recent_one_is_not(local_config):
    old = dt.datetime(2026, 11, 1)
    recent = NOW - dt.timedelta(days=1)
    for start in (old, recent):
        mtg_li.run_group(
            "lfl", local_config, start, start + dt.timedelta(hours=6), NOW, FakeStore({})
        )
    done = mtg_li.points.written_partitions(mtg_li.open_repo(local_config), "lfl")
    assert done == {"2026-11-01T00"}


def test_a_product_that_never_downloads_leaves_the_partition_for_later(local_config, monkeypatch):
    monkeypatch.setattr(mtg_li.time, "sleep", lambda s: None)
    product = FakeProduct("LFL", START, lfl_body(START, 2))
    product.open = lambda: (_ for _ in ()).throw(ConnectionError("reset"))
    store = FakeStore({"lfl": [product]})
    assert (
        mtg_li.run_group("lfl", local_config, START, START + dt.timedelta(hours=6), NOW, store) == 0
    )
    repo = mtg_li.open_repo(local_config)
    assert "2026-12-01T12" not in mtg_li.points.written_partitions(repo, "lfl")


def test_partitions_settle_and_go_recent_first_then_oldest_first():
    now = dt.datetime(2026, 12, 10, 3)
    starts = mtg_li.settled_partitions("lfl", dt.datetime(2026, 11, 1), now, now)
    labels = [mtg_li.partition_label(s) for s in starts]
    # 2026-12-10T00 ends at 06:00: not settled.
    assert labels[0] == "2026-12-09T00"
    assert "2026-12-10T00" not in labels
    assert labels[-1] == "2026-12-02T18"
    assert labels[4:6] == ["2026-12-08T00", "2026-12-08T06"]
    assert mtg_li.settled_partitions("lfl", dt.datetime(2020, 1, 1), dt.datetime(2024, 7, 5), now)[
        0
    ] == dt.datetime(2024, 7, 4, 12)


def test_unknown_products_are_refused():
    with pytest.raises(SystemExit):
        mtg_li.main(["--products", "lfl,glm"])
