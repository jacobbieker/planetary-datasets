"""Maintenance scripts open stores that must exist and refuse a missing prefix."""

from __future__ import annotations

import importlib.util
import pathlib

import pytest

HERE = pathlib.Path(__file__).parent


def _load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_scripts_refuse_a_missing_prefix_and_create_nothing(tmp_path, monkeypatch, capsys):
    """A mistyped prefix is refused by each maintenance script and no repository appears."""
    from planetary_datasets import config as cfg

    monkeypatch.setenv("ICECHUNK_LOCAL_PATH", str(tmp_path))
    cfg.reset_config_cache()
    densify = _load("densify_stores", HERE.parent / "scripts" / "densify_stores.py")
    attrs = _load("attrs_script", HERE.parent / "scripts" / "apply_regional_attr_fixes.py")
    pad = _load("pad_script", HERE.parent / "scripts" / "pad_incomplete_stores.py")
    for module, argv in (
        (densify, ["--apply", "dmi/nope"]),
        (attrs, ["--apply", "dmi/nope"]),
        (pad, ["--apply", "bkr/dmi/nope.icechunk"]),
    ):
        monkeypatch.setattr("sys.argv", [module.__name__, *argv])
        assert module.main() == 1
        assert "REFUSED" in capsys.readouterr().out
    assert [f for f in tmp_path.rglob("*") if f.is_file()] == []  # no repository was written
    with pytest.raises(cfg.StoreMissing):
        cfg.get_config().icechunk_repo_existing("bkr/dmi/nope.icechunk")
    cfg.reset_config_cache()
