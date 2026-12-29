"""The DWD-to-archive ICON mirror, against a fake server and bucket, without the network."""

# ruff: noqa: D102, D103, D107 - test names say what each test checks

from __future__ import annotations

import json

import pandas as pd
import pytest

from planetary_datasets.providers import icon_v1_mirror as mod
from planetary_datasets.providers.icon_d2_ruc_mirror import Field

RUN = pd.Timestamp("2026-10-22T06:00")
STEPS = ("PT000H00M.grib2", "PT001H00M.grib2", "PT120H00M.grib2")
MANIFEST = "bucket/bkr/icon/icon-art/manifests/2026-10-22T06:00.json"


def grib(payload: bytes) -> bytes:
    """A GRIB2 message wrapping ``payload``: header, declared length and end marker."""
    length = 16 + len(payload) + 4
    return b"GRIB\0\0\0\x02" + length.to_bytes(8, "big") + payload + b"7777"


class FakeBucket:
    """The few s3fs calls the mirror makes, over a dict of key -> bytes."""

    def __init__(self):
        self.objects: dict[str, bytes] = {}

    def ls(self, prefix, detail=False):
        keys = [k for k in self.objects if k.startswith(prefix.rstrip("/") + "/")]
        if not keys:
            raise FileNotFoundError(prefix)
        return keys

    def pipe_file(self, key, data):
        self.objects[key] = data

    def cat_file(self, key):
        if key not in self.objects:
            raise FileNotFoundError(key)
        return self.objects[key]


@pytest.fixture
def mirror(monkeypatch):
    unpublished: set[str] = set()
    #: url -> bodies the server answers with, one per request, before the real file.
    bad: dict[str, list[bytes]] = {}

    def read_bytes(url, **kwargs):
        if url in unpublished:
            return None
        if bad.get(url):
            return bad[url].pop(0)
        return grib(url.encode())

    monkeypatch.setattr(mod, "read_bytes", read_bytes)
    m = mod.ArchiveMirror("icon-art", FakeBucket(), archive_root="s3://bucket/bkr/icon")
    m.fields = [Field("T_2M", STEPS), Field("T/lvt1/150/lv1/40", STEPS[:2])]
    m.unpublished = unpublished
    m.bad = bad
    #: What the server lists under a run directory; every step unless set per directory.
    m.listings = {}
    m.list_dir = lambda relative: m.listings.get(relative.strip("/"), list(STEPS))
    m.now = lambda: RUN + pd.Timedelta(14, "h")
    return m


def test_every_step_is_mirrored_not_only_the_first_hour():
    assert mod.ALL_STEPS > pd.Timedelta(180, "h")


def test_a_run_is_copied_into_the_archive_layout(mirror):
    assert mirror.mirror_run(RUN) == (5, 0)
    key = "bucket/bkr/icon/icon-art/p/T_2M/r/2026-10-22T06:00/s/PT120H00M.grib2"
    assert b"/T_2M/r/2026-10-22T06%3A00/s/PT120H00M.grib2" in mirror.fs.objects[key]
    assert RUN in mirror.complete


def test_only_what_the_archive_lacks_is_copied(mirror):
    have = "bucket/bkr/icon/icon-art/p/T_2M/r/2026-10-22T06:00/s/PT000H00M.grib2"
    mirror.fs.objects[have] = b"already"
    assert mirror.mirror_run(RUN) == (4, 0)
    assert mirror.fs.objects[have] == b"already"


def test_a_file_not_yet_published_is_left_for_the_next_pass(mirror):
    late = mirror.url(mirror.fields[0], RUN, STEPS[-1])
    mirror.unpublished.add(late)
    assert mirror.mirror_run(RUN) == (4, 1)
    assert RUN not in mirror.complete

    mirror.unpublished.clear()
    assert mirror.mirror_run(RUN) == (1, 0)
    assert RUN in mirror.complete


def test_an_ensemble_member_keeps_its_member_level_in_the_archive(mirror):
    mirror.fields = [Field("T_2M", STEPS[:1], "07")]
    assert mirror.mirror_run(RUN) == (1, 0)
    key = "bucket/bkr/icon/icon-art/p/T_2M/r/2026-10-22T06:00/e/07/s/PT000H00M.grib2"
    assert b"/T_2M/r/2026-10-22T06%3A00/e/07/s/PT000H00M.grib2" in mirror.fs.objects[key]
    assert mirror.mirror_run(RUN) == (0, 0)


def test_a_settled_run_expects_only_the_steps_the_server_lists(mirror):
    # A 06/18Z run stops earlier than the 00/12Z runs the steps were discovered from.
    mirror.listings["T_2M/r/2026-10-22T06%3A00/s"] = list(STEPS[:2])
    assert mirror.mirror_run(RUN) == (4, 0)
    assert RUN in mirror.complete
    late = mirror.url(mirror.fields[0], RUN, STEPS[-1]).encode()
    assert not any(late in body for body in mirror.fs.objects.values())


def test_a_field_the_settled_run_does_not_publish_is_not_missing(mirror):
    mirror.listings["T/lvt1/150/lv1/40/r/2026-10-22T06%3A00/s"] = []
    assert mirror.mirror_run(RUN) == (3, 0)
    assert RUN in mirror.complete


def test_a_recent_run_still_expects_every_discovered_step(mirror):
    mirror.now = lambda: RUN + pd.Timedelta(3, "h")
    mirror.listings["T_2M/r/2026-10-22T06%3A00/s"] = list(STEPS[:2])
    late = mirror.url(mirror.fields[0], RUN, STEPS[-1])
    mirror.unpublished.add(late)
    assert mirror.mirror_run(RUN) == (4, 1)
    assert RUN not in mirror.complete


def test_grib2_messages_counts_whole_messages():
    assert mod.grib2_messages(grib(b"x")) == 1
    assert mod.grib2_messages(grib(b"x") + grib(b"yy")) == 2


@pytest.mark.parametrize(
    "data",
    [b"", b"<html>404</html>", grib(b"abc")[:-3], grib(b"abc") + b"GRIB", grib(b"a") + b"\0"],
    ids=["empty", "html", "truncated", "appended-partial", "trailing-byte"],
)
def test_grib2_messages_rejects_anything_but_whole_messages(data):
    with pytest.raises(mod.InvalidGrib):
        mod.grib2_messages(data)


def test_a_truncated_read_is_fetched_again_and_never_written_partial(mirror):
    url = mirror.url(mirror.fields[0], RUN, STEPS[0])
    mirror.bad[url] = [grib(b"whole")[:-10]]
    assert mirror.mirror_run(RUN) == (5, 0)
    key = mirror.key(mirror.fields[0], RUN, STEPS[0])
    assert mod.grib2_messages(mirror.fs.objects[key]) == 1


def test_a_file_that_stays_invalid_is_left_missing(mirror):
    url = mirror.url(mirror.fields[0], RUN, STEPS[0])
    mirror.bad[url] = [b"<html>busy</html>"] * mod.INVALID_RETRIES
    assert mirror.mirror_run(RUN) == (4, 1)
    assert mirror.key(mirror.fields[0], RUN, STEPS[0]) not in mirror.fs.objects
    assert RUN not in mirror.complete


def test_a_settled_run_gets_a_manifest_of_what_it_lacks(mirror):
    mirror.unpublished.add(mirror.url(mirror.fields[0], RUN, STEPS[-1]))
    mirror.mirror_run(RUN)
    manifest = json.loads(mirror.fs.objects[MANIFEST])
    assert manifest["complete"] is False
    assert manifest["expected_files"] == 5 and manifest["missing_files"] == 1
    assert manifest["missing"] == {"T_2M/r/2026-10-22T06:00/s": [STEPS[-1]]}
    steps = manifest["step_sets"][manifest["fields"]["T/lvt1/150/lv1/40/r/2026-10-22T06:00/s"]]
    assert steps == list(STEPS[:2])

    mirror.unpublished.clear()
    mirror.mirror_run(RUN)
    assert json.loads(mirror.fs.objects[MANIFEST])["complete"] is True


def test_a_recent_run_gets_no_manifest_yet(mirror):
    mirror.now = lambda: RUN + pd.Timedelta(3, "h")
    mirror.mirror_run(RUN)
    assert MANIFEST not in mirror.fs.objects


def test_a_run_its_manifest_calls_complete_is_not_listed_again(mirror):
    mirror.fs.objects[MANIFEST] = json.dumps({"complete": True}).encode()
    mirror.runs = lambda: [RUN]
    mirror.lacking = lambda run: pytest.fail("listed a run its manifest calls complete")
    assert mirror.run_pass() == {}
    assert RUN in mirror.complete


def test_one_failing_run_does_not_stop_the_others(mirror):
    later = RUN + pd.Timedelta(6, "h")
    mirror.runs = lambda: [RUN, later]
    lacking = mirror.lacking

    def flaky(run):
        if run == RUN:
            raise mod.ListingError("server busy")
        return lacking(run)

    mirror.lacking = flaky
    assert list(mirror.run_pass()) == [later]


def test_runs_at_risk_and_lost_are_reported(mirror):
    messages = []
    sink = mod.logger.add(lambda m: messages.append(m.record["message"]), level="WARNING")
    mirror.now = lambda: RUN + mod.AT_RISK_AGE
    try:
        mirror.unpublished.add(mirror.url(mirror.fields[0], RUN, STEPS[-1]))
        mirror.runs = lambda: [RUN]
        mirror.run_pass()
        assert any("AT RISK" in m for m in messages)
        mirror.runs = lambda: [RUN + pd.Timedelta(6, "h")]
        mirror.run_pass()
        assert any("LOST" in m and "1 file(s)" in m for m in messages)
    finally:
        mod.logger.remove(sink)


def test_fields_are_cached_for_a_restart(mirror, tmp_path):
    mirror.fields = [Field("T_2M", STEPS), Field("T_2M", STEPS[:1], "03")]
    path = tmp_path / "icon-art.fields.json"
    mirror.save_fields(path)
    fresh = mod.ArchiveMirror("icon-art", mirror.fs, archive_root="s3://bucket/bkr/icon")
    assert fresh.load_fields(path, max_age=3600)
    assert fresh.fields == mirror.fields
    assert fresh.load_fields(path, max_age=-1) is None


def test_the_archive_filesystem_has_a_connection_per_worker(monkeypatch):
    seen = {}
    monkeypatch.setattr(mod.fsspec, "filesystem", lambda proto, **kw: seen.update(kw))
    mod.archive_filesystem_rw(32)
    assert seen["config_kwargs"]["max_pool_connections"] == 64


def test_a_step_the_server_has_deleted_still_counts_once_archived(mirror):
    have = mirror.key(mirror.fields[0], RUN, STEPS[-1])
    mirror.fs.objects[have] = grib(b"copied earlier")
    mirror.listings["T_2M/r/2026-10-22T06%3A00/s"] = list(STEPS[:2])
    fields = {field.path: steps for field, steps, _ in mirror.lacking(RUN)}
    assert fields["T_2M"] == STEPS


def test_a_run_dwd_may_be_deleting_gets_no_manifest(mirror):
    mirror.now = lambda: RUN + mod.MANIFEST_BEFORE
    mirror.listings["T_2M/r/2026-10-22T06%3A00/s"] = list(STEPS[:1])
    mirror.mirror_run(RUN)
    assert MANIFEST not in mirror.fs.objects
