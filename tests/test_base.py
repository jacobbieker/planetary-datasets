"""The BaseProvider lifecycle, exercised with a fake provider against a local store."""

from __future__ import annotations

import contextlib
import inspect
import pathlib

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets import config as config_module
from planetary_datasets.base import BaseProvider

THREE_HOURS = pd.DatetimeIndex(["2026-01-01T00:00", "2026-01-01T01:00", "2026-01-01T02:00"])


class FakeProvider(BaseProvider):
    """A provider that invents its data instead of downloading it."""

    name = "fake"
    append_dim = "time"
    store_prefix = "test/fake.icechunk"

    def __init__(self, config=None, inputs=("one.grib",)):
        super().__init__(config=config)
        self.inputs = list(inputs)
        self.fetch_calls: list[pd.Timestamp] = []
        self.process_calls: list[pd.Timestamp] = []

    def fetch(self, it, temp_dir=None, **kwargs):
        self.fetch_calls.append(it)
        return list(self.inputs)

    def process(self, input_files, it, temp_dir=None, **kwargs):
        self.process_calls.append(it)
        return xr.Dataset(
            {"temperature": (("time", "x"), np.zeros((1, 3), dtype="float32"))},
            coords={"time": pd.DatetimeIndex([it]), "x": np.arange(3)},
        )


@pytest.fixture
def provider(local_config):
    return FakeProvider(config=local_config)


def test_run_partition_writes_data(provider):
    assert provider.run_partition(pd.Timestamp("2026-01-01T00:00")) is True
    assert provider.process_calls == [pd.Timestamp("2026-01-01T00:00")]


def test_rerunning_the_same_partition_skips_before_fetching(provider):
    stamp = pd.Timestamp("2026-01-01T00:00")
    provider.run_partition(stamp)
    assert provider.run_partition(stamp) is False
    # The second call must not re-download.
    assert provider.fetch_calls == [stamp]


def test_no_inputs_is_not_a_failure(local_config):
    empty = FakeProvider(config=local_config, inputs=())
    assert empty.run_partition(pd.Timestamp("2026-01-01T00:00")) is False
    assert empty.process_calls == []


def test_missing_timesteps_reflects_the_store(provider):
    wanted = pd.DatetimeIndex(["2026-01-01T00:00", "2026-01-01T01:00"])
    assert len(provider.missing_timesteps(wanted)) == 2
    provider.run_partition(wanted[0])
    assert provider.missing_timesteps(wanted) == [pd.Timestamp("2026-01-01T01:00")]


def test_run_range_writes_every_missing_partition(provider):
    assert provider.run_range(THREE_HOURS) == 3
    assert provider.missing_timesteps(THREE_HOURS) == []


def test_run_range_continues_past_a_failing_partition(local_config):
    class Flaky(FakeProvider):
        def process(self, input_files, it, temp_dir=None, **kwargs):
            if it == pd.Timestamp("2026-01-01T01:00"):
                raise RuntimeError("bad partition")
            return super().process(input_files, it, temp_dir=temp_dir, **kwargs)

    assert Flaky(config=local_config).run_range(THREE_HOURS) == 2


def test_local_tempdir_exists_inside_the_block_and_is_cleaned_up():
    with BaseProvider.local_tempdir() as td:
        # Regression: a bare TemporaryDirectory() whose handle goes out of scope is
        # finalised immediately, deleting the directory before the caller can use it.
        assert isinstance(td, pathlib.Path)
        (td / "scratch.txt").write_text("still here")
    assert not td.exists()


def test_fetch_receives_a_usable_temp_dir(local_config):
    seen = []

    class Checking(FakeProvider):
        def fetch(self, it, temp_dir=None, **kwargs):
            seen.append(temp_dir is not None and temp_dir.is_dir())
            return ["one.grib"]

    Checking(config=local_config).run_partition(pd.Timestamp("2026-01-01T00:00"))
    assert seen == [True]


def test_memory_guard_can_be_disabled(local_config, monkeypatch):
    # The guard reads the ceiling from the process-wide config, which local_config has
    # already loaded, so the cache has to be dropped for the tighter ceiling to apply.
    monkeypatch.setenv("MEMORY_CEILING_GB", "0.000001")
    config_module.reset_config_cache()

    unguarded = FakeProvider(config=local_config)
    unguarded.guard_memory = False
    assert unguarded.run_partition(pd.Timestamp("2026-01-01T00:00")) is True


def test_repo_handle_is_reused_across_partitions(provider, monkeypatch):
    """Regression: run_range reopened the store for every partition."""
    from planetary_datasets.config import Config

    opens = []
    original = Config.icechunk_repo

    def counting(self, prefix, config=None):
        opens.append(prefix)
        return original(self, prefix, config=config)

    monkeypatch.setattr(Config, "icechunk_repo", counting)
    provider.run_range(THREE_HOURS)
    assert len(opens) == 1
    assert provider.get_icechunk_repo() is provider.get_icechunk_repo()


def test_run_range_does_not_recheck_each_partition(provider):
    """run_range filters once; run_partition should not re-query per timestep."""
    calls = []
    original = provider.missing_timesteps

    def counting(desired):
        calls.append(list(desired))
        return original(desired)

    provider.missing_timesteps = counting
    provider.run_range(pd.DatetimeIndex(["2026-01-01T00:00", "2026-01-01T01:00"]))
    assert len(calls) == 1


def test_a_scalar_append_coordinate_is_accepted(local_config):
    """Regression: the commit message indexed values[0] on a scalar and raised IndexError."""

    class ScalarTime(FakeProvider):
        def process(self, input_files, it, temp_dir=None, **kwargs):
            ds = super().process(input_files, it, temp_dir=temp_dir, **kwargs)
            # Squeeze time to a scalar coordinate, which the writer tolerates.
            return ds.isel(time=0)

    assert ScalarTime(config=local_config).run_partition(pd.Timestamp("2026-01-01T00:00")) is True


def _provider_subclasses() -> list[type[BaseProvider]]:
    """Every BaseProvider subclass importing the providers package brings in."""
    import importlib
    import pkgutil

    import planetary_datasets.providers as providers_pkg

    for info in pkgutil.walk_packages(providers_pkg.__path__, f"{providers_pkg.__name__}."):
        if info.name.rsplit(".", 1)[-1].startswith("_"):
            continue
        # A provider whose optional dependency is absent is covered by other tests.
        with contextlib.suppress(Exception):
            importlib.import_module(info.name)

    seen: list[type[BaseProvider]] = []
    stack = [BaseProvider]
    while stack:
        for sub in stack.pop().__subclasses__():
            if sub not in seen:
                seen.append(sub)
                stack.append(sub)
    return seen


def test_every_run_partition_override_accepts_check_present():
    """Regression: three providers overrode ``run_partition(self, it)``.

    ``run_range`` calls ``self.run_partition(it, check_present=False)``, so an override
    without the parameter raises TypeError on every partition — swallowed by
    ``run_range``'s blanket handler, which for a year-long backfill logged 8,760
    tracebacks, wrote nothing, and returned 0.
    """
    subclasses = _provider_subclasses()
    assert subclasses, "found no providers; the package layout must have moved"

    offenders = [
        f"{cls.__module__}.{cls.__qualname__}"
        for cls in subclasses
        if (override := cls.__dict__.get("run_partition")) is not None
        and "check_present" not in inspect.signature(override).parameters
    ]

    assert not offenders, "run_partition override(s) missing check_present:\n" + "\n".join(
        f"  {name}" for name in sorted(offenders)
    )


def test_run_range_releases_freed_heap_after_each_partition(provider, monkeypatch):
    """Every partition's freed heap goes back to the OS before the next starts."""
    import planetary_datasets.base as base

    calls = []
    monkeypatch.setattr(base, "release_freed_memory", lambda **kw: calls.append(kw))
    assert provider.run_range(THREE_HOURS) == 3
    assert calls == [{"log": False}] * 3


def _count_releases(monkeypatch) -> list:
    from planetary_datasets import base

    calls: list = []
    monkeypatch.setattr(base, "release_freed_memory", lambda **kw: calls.append(kw))
    return calls


def test_a_caller_looping_run_partition_releases_heap_each_time(provider, monkeypatch):
    """Lane drivers call run_partition in their own loop; each partition is released."""
    calls = _count_releases(monkeypatch)
    for stamp in THREE_HOURS:
        provider.run_partition(stamp)
    assert len(calls) == 3


def test_a_failing_partition_still_releases(local_config, monkeypatch):
    class Broken(FakeProvider):
        def process(self, input_files, it, temp_dir=None, **kwargs):
            raise RuntimeError("bad file")

    calls = _count_releases(monkeypatch)
    with pytest.raises(RuntimeError, match="bad file"):
        Broken(config=local_config).run_partition(THREE_HOURS[0])
    assert len(calls) == 1


def test_run_range_releases_once_per_partition(provider, monkeypatch):
    calls = _count_releases(monkeypatch)
    assert provider.run_range(THREE_HOURS) == 3
    assert len(calls) == 3
    # The switch is restored, so a later direct call releases again.
    provider.run_partition(pd.Timestamp("2026-01-01T05:00"))
    assert len(calls) == 4
