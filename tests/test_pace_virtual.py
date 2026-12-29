"""PACE references: synthetic contiguous granules referenced from a local container."""

from __future__ import annotations

import datetime
import pathlib

import icechunk
import numpy as np
import pytest
import xarray as xr

from planetary_datasets.providers.polar.pace_virtual import (
    PaceVirtualProvider,
    VirtualProduct,
    describe_granule,
)

FILL = np.int16(-32767)
PRODUCT = VirtualProduct("harp2_l1b", "PACE_HARP2_L1B_SCI", "4", "swath_lines", 4)


def write_granule(directory: pathlib.Path, name: str, lines: int) -> pathlib.Path:
    """HARP2 L1B-shaped: views first, then the track, all contiguous and unfiltered."""
    path = directory / name
    geo = xr.Dataset(
        {
            "latitude": (
                ("views", "swath_lines", "swath_pixels"),
                np.arange(2 * lines * 3, dtype="float32").reshape(2, lines, 3),
            )
        }
    )
    obs = xr.Dataset(
        {
            "i": (
                ("views", "swath_lines", "swath_pixels"),
                np.arange(2 * lines * 3, dtype="int16").reshape(2, lines, 3) + 100,
            ),
            "view_angle": ("views", np.array([-50.0, 50.0], dtype="float32")),
        }
    )
    obs["i"].values[0, 0, 0] = FILL
    obs["i"].encoding.update({"_FillValue": FILL, "contiguous": True})
    geo["latitude"].encoding["contiguous"] = True
    geo.to_netcdf(path, group="geolocation_data", engine="h5netcdf")
    obs.to_netcdf(path, group="observation_data", engine="h5netcdf", mode="a")
    import h5py

    with h5py.File(path, "a") as f:
        # Set after writing: xarray would otherwise apply it to the values on the way out.
        f["observation_data/i"].attrs["scale_factor"] = np.float32(0.5)
    return path


@pytest.fixture
def provider(local_config, monkeypatch, tmp_path):
    source = tmp_path / "granules"
    source.mkdir()
    made = PaceVirtualProvider(config=local_config, products=[])
    prefix = f"file://{source}/"
    monkeypatch.setattr(
        type(made),
        "virtual_container",
        lambda self: icechunk.VirtualChunkContainer(
            url_prefix=prefix, store=icechunk.local_filesystem_store(str(source))
        ),
    )
    made.source = source
    made.prefix = prefix
    return made


def reference(provider, name: str, lines: int):
    import h5py

    path = write_granule(provider.source, name, lines)
    with h5py.File(path, "r") as f:
        granule = describe_granule(f, provider.prefix + name, PRODUCT)
    granule.modified = datetime.datetime.fromtimestamp(path.stat().st_mtime, datetime.timezone.utc)
    return granule


def open_store(provider, **kwargs) -> xr.Dataset:
    repo = icechunk.Repository.open(
        provider.config.icechunk_storage(provider.store_prefix),
        authorize_virtual_chunk_access=icechunk.containers_credentials({provider.prefix: None}),
    )
    return xr.open_zarr(repo.readonly_session("main").store, consolidated=False, **kwargs)


def test_granules_are_referenced_cut_to_the_common_length(provider):
    batch = [
        reference(provider, "a.nc", 5),
        reference(provider, "b.nc", 4),
        reference(provider, "c.nc", 3),
    ]
    assert provider._write(PRODUCT, batch) == 3
    raw = open_store(provider, mask_and_scale=False)
    i = raw["harp2_l1b_i"]
    assert i.dims == (
        "harp2_l1b_granule",
        "harp2_l1b_views",
        "harp2_l1b_swath_lines",
        "harp2_l1b_swath_pixels",
    )
    assert i.shape == (3, 2, 4, 3)
    full = np.arange(2 * 5 * 3, dtype="int16").reshape(2, 5, 3) + 100
    full[0, 0, 0] = FILL
    np.testing.assert_array_equal(i.values[0], full[:, :4])
    assert raw["harp2_l1b_rows"].values.tolist() == [5, 4, 3]
    assert raw["harp2_l1b_granule_name"].values.tolist() == ["a.nc", "b.nc", "c.nc"]


def test_a_short_granule_reads_as_fill_and_scale_factors_decode(provider):
    provider._write(PRODUCT, [reference(provider, "b.nc", 4), reference(provider, "c.nc", 3)])
    ds = open_store(provider)
    assert np.isnan(ds["harp2_l1b_i"].values[0, 0, 0, 0])
    assert ds["harp2_l1b_i"].values[0, 0, 0, 1] == pytest.approx(101 * 0.5)
    assert np.isnan(ds["harp2_l1b_i"].values[1]).all()
    np.testing.assert_array_equal(ds["harp2_l1b_view_angle"].values, [[-50.0, 50.0], [-50.0, 50.0]])


def test_only_track_arrays_are_references(provider):
    granule = reference(provider, "a.nc", 4)
    assert granule.variables["i"].offset is not None
    assert granule.variables["latitude"].offset is not None
    assert granule.variables["view_angle"].values is not None


def test_the_store_holds_no_credentials(provider):
    provider._write(PRODUCT, [reference(provider, "a.nc", 4)])
    config = icechunk.Repository.fetch_config(
        provider.config.icechunk_storage(provider.store_prefix)
    )
    containers = config.virtual_chunk_containers
    assert list(containers) == [provider.prefix]


def test_a_granule_changed_after_it_was_described_fails_to_read(provider):
    """References carry the granule's last-modified time as checksum."""
    import os

    provider._write(PRODUCT, [reference(provider, "a.nc", 4), reference(provider, "b.nc", 4)])
    path = provider.source / "a.nc"
    later = path.stat().st_mtime + 120
    os.utime(path, (later, later))
    i = open_store(provider, mask_and_scale=False)["harp2_l1b_i"]
    assert i.isel(harp2_l1b_granule=1).values.shape == (2, 4, 3)
    with pytest.raises(Exception, match="checksum"):
        i.isel(harp2_l1b_granule=0).values


def test_a_granule_without_a_modification_time_is_ledgered_and_the_rest_written(provider):
    """Every reference must be checkable: an unchecked granule is refused, not the batch."""
    from planetary_datasets.providers.polar.pace_virtual import REFUSED_ATTR

    unchecked = reference(provider, "a.nc", 4)
    unchecked.modified = None
    assert provider._write(PRODUCT, [unchecked, reference(provider, "b.nc", 4)]) == 1
    ds = open_store(provider)
    assert ds["harp2_l1b_granule_name"].values.tolist() == ["b.nc"]
    refused = ds.attrs[REFUSED_ATTR][PRODUCT.prefix]
    assert [(r["granule"], r["reason"]) for r in refused] == [("a.nc", "no_last_modified")]


def test_refusals_are_recorded_once(provider):
    """Refusing the same granule for the same reason again commits nothing."""
    from planetary_datasets.providers.polar.pace_virtual import _refusal

    refusal = _refusal("a.nc", provider.prefix + "a.nc", "unreadable", "OSError: x")
    assert provider._record_refused(PRODUCT, [refusal]) == 1
    repo = provider.get_icechunk_repo()
    before = repo.lookup_branch("main")
    assert provider._record_refused(PRODUCT, [refusal]) == 0
    assert repo.lookup_branch("main") == before


def test_describe_takes_the_checksums_from_the_bucket(provider, monkeypatch):
    """The ETag and last-modified time come from the object's own metadata."""
    path = write_granule(provider.source, "a.nc", 4)
    modified = datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc)

    class Bucket:
        """The S3 calls ``_describe`` makes, served from the local file."""

        def info(self, url):
            return {"LastModified": modified, "ETag": '"abc"', "size": path.stat().st_size}

        def open(self, url, mode, block_size=None):
            return open(path, mode)

    class Earthdata:
        """Stands in for ``EarthdataS3``: hands out the bucket above."""

        def filesystem(self):
            return Bucket()

    monkeypatch.setattr(type(provider), "s3", property(lambda self: Earthdata()))
    granule = provider._describe("s3://ob-cumulus-prod-public/a.nc", PRODUCT)
    assert granule.modified == modified and granule.etag == '"abc"'


def _bucket(provider, monkeypatch, info, fail=False):
    """Serve ``_describe``'s S3 calls from a local granule; count the ``info`` calls."""
    path = write_granule(provider.source, "a.nc", 4)
    calls = []

    class Bucket:
        """``info`` returns ``info``; ``open`` reads the local file (or fails)."""

        def info(self, url):
            calls.append(url)
            return info

        def open(self, url, mode, block_size=None):
            if fail:
                raise OSError("connection reset")
            return open(path, mode)

    class Earthdata:
        """Stands in for ``EarthdataS3``."""

        def filesystem(self):
            return Bucket()

    monkeypatch.setattr(type(provider), "s3", property(lambda self: Earthdata()))
    return calls


def test_a_missing_last_modified_is_refused_without_retrying(provider, monkeypatch):
    """No retry can make the metadata appear, so the granule is refused at once."""
    calls = _bucket(provider, monkeypatch, {"ETag": '"abc"'})
    refusal = provider._describe("s3://ob-cumulus-prod-public/a.nc", PRODUCT)
    assert refusal["reason"] == "no_last_modified" and len(calls) == 1


def test_an_unreadable_granule_is_refused_after_retries(provider, monkeypatch):
    """Read errors are retried, then the granule is refused with the error."""
    modified = datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc)
    calls = _bucket(provider, monkeypatch, {"LastModified": modified}, fail=True)
    refusal = provider._describe("s3://ob-cumulus-prod-public/a.nc", PRODUCT)
    assert refusal["reason"] == "unreadable" and "connection reset" in refusal["detail"]
    assert len(calls) == 3


def test_error_details_are_redacted_before_they_reach_the_store(provider, monkeypatch):
    """A presigned URL and a session token in the error never reach the store attributes."""
    from planetary_datasets.providers.polar.pace_virtual import REFUSED_ATTR

    token = "IQoJb3JpZ2luX2VjEJr" + "A" * 120 + "=="
    message = (
        "HTTP 403 for https://ob-cumulus.s3.us-west-2.amazonaws.com/PACE/a.nc"
        "?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=ASIAEXAMPLEKEY%2F20261220"
        f"&X-Amz-Security-Token={token}&X-Amz-Signature=9b2cf535f27731c974343645a3985328abcdef"
        f" token={token} Authorization: AWS4-HMAC-SHA256 Credential=ASIAEXAMPLEKEY/x,"
        " Signature=0123456789abcdef0123456789abcdef"
    )

    class Bucket:
        """An S3 whose ``info`` always fails with ``message``."""

        def info(self, url):
            raise PermissionError(message)

    class Earthdata:
        """Stands in for ``EarthdataS3``."""

        def filesystem(self):
            return Bucket()

    monkeypatch.setattr(type(provider), "s3", property(lambda self: Earthdata()))
    refusal = provider._describe("s3://ob-cumulus-prod-public/PACE/a.nc", PRODUCT)
    detail = refusal["detail"]
    assert detail.startswith("PermissionError: HTTP 403 for https://")
    for secret in (token, "ASIAEXAMPLEKEY", "9b2cf535", "X-Amz", "Signature=", "AWS4-HMAC", "?"):
        assert secret not in detail
    assert provider._record_refused(PRODUCT, [refusal]) == 1
    attrs = open_store(provider).attrs
    assert attrs[REFUSED_ATTR][PRODUCT.prefix][0]["detail"] == detail
    assert token not in str(attrs)


def test_a_refused_granule_written_later_is_marked_resolved_not_deleted(provider):
    """The refusal stays in the ledger and gains a ``resolved_by`` record."""
    from planetary_datasets.providers.polar.pace_virtual import REFUSED_ATTR, _refusal

    refusal = _refusal("b.nc", provider.prefix + "b.nc", "unreadable", "OSError: x")
    provider._record_refused(PRODUCT, [refusal])
    assert "resolved_by" not in open_store(provider).attrs[REFUSED_ATTR][PRODUCT.prefix][0]
    provider._write(PRODUCT, [reference(provider, "a.nc", 4), reference(provider, "b.nc", 4)])
    (entry,) = open_store(provider).attrs[REFUSED_ATTR][PRODUCT.prefix]
    assert entry["granule"] == "b.nc" and entry["reason"] == "unreadable"
    resolved = entry["resolved_by"]
    assert resolved["granule_index"] == 1
    datetime.datetime.fromisoformat(resolved["written_at"])
    assert provider._record_refused(PRODUCT, [refusal]) == 0


def test_a_multipart_etag_is_passed_through_unchanged(provider, monkeypatch):
    """Quotes and the ``-N`` part count stay in ``etag_checksum``."""
    etag = '"9b2cf535f27731c974343645a3985328-12"'
    seen = []
    real = icechunk.VirtualChunkSpec

    def spy(*args, **kwargs):
        seen.append(kwargs.get("etag_checksum"))
        return real(*args, **kwargs)

    monkeypatch.setattr(icechunk, "VirtualChunkSpec", spy)
    granule = reference(provider, "a.nc", 4)
    granule.etag = etag
    provider._write(PRODUCT, [granule])
    assert seen and set(seen) == {etag}


def test_redaction_covers_quoted_keys_key_ids_and_url_safe_runs():
    """Dict or JSON keys, AWS key ids and URL-safe base64 runs are all removed."""
    from planetary_datasets.providers.polar.pace_virtual import redact

    url_safe = "abc-DEF_" * 6
    message = (
        "{'token': 'abc123', \"AccessKeyId\": \"ASIAABCDEFGHIJKLMNOP\","
        " 'x': 'AKIAABCDEFGHIJKLMNOP'}"
        f" run {url_safe} end"
    )
    cleaned = redact(message)
    for secret in ("abc123", "ASIAABCDEFGHIJKLMNOP", "AKIAABCDEFGHIJKLMNOP", url_safe):
        assert secret not in cleaned
    assert cleaned.endswith("end") and "run" in cleaned
