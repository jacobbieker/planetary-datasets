"""Offline tests for the ICON v1 ensembles: ICON-EPS, ICON-ART-EPS and ICON-ART-EU-EPS.

The fake schemas, listings and GRIB reads of ``test_icon_v1`` are reused; the ensemble
schemas add a member count and their own variables, and every store is local.
"""

# ruff: noqa: D102, D103, D107 - test names say what they check, as elsewhere in tests/

from __future__ import annotations

import dataclasses
import json

import numpy as np
import pandas as pd
import pytest
import xarray as xr
from test_icon_v1 import (
    LATITUDE,
    N_CELLS,
    RUN_00,
    RUN_06,
    FakeSource,
    field_value,
    load_backfill_script,
    open_store,
    schema_data,
    young_live_run,
)

from planetary_datasets.providers import icon_v1
from planetary_datasets.providers import icon_v1_catalog as cat
from planetary_datasets.providers.icon_v1 import ICONV1Provider, IncompleteRun, plan_variables

MODEL = "icon-art-eu-eps"
VARIANT = "art_eu_eps"
MEMBERS = 2

#: A run from before the ensembles' reference start, and one after it.
LEGACY_RUN = pd.Timestamp("2025-10-01T00:00")
NEW_RUN = pd.Timestamp("2026-12-19T12:00")

#: Runs on and after the reference start, which are never checked against the schema.
E00 = pd.Timestamp("2026-12-20T00:00")
E06 = pd.Timestamp("2026-12-20T06:00")


def ensemble_schema_data(model: str = MODEL, members: int = MEMBERS) -> dict:
    """The miniature schema of ``test_icon_v1`` cut down to what an ensemble publishes.

    No ``T`` on model levels, no ``W``, no ``W_SO`` and no backscatter: an ensemble store
    holds its own variables only. ``T`` on 50000 hPa is published at steps 0 and 3 of the
    00/12Z runs only, as ICON-ART-EPS publishes its upper pressure levels.
    """
    data = schema_data("icon-art-eu")
    data["model"] = model
    data["members"] = members
    era = cat.current_era(model)
    data["grid_number"] = era.grid_number
    keep = {("HHL", 150), ("HSURF", None), ("T", 100), ("TOT_PREC", None), ("T_2M", None)}
    data["variables"] = [v for v in data["variables"] if (v["param"], v["level_type"]) in keep]
    data["step_sets"] = {**data["step_sets"], "s3": [0, 3], "s4": []}
    for v in data["variables"]:
        if v["param"] == "T":
            v["level_steps"] = {"50000": {"00": "s3", "06": "s4", "12": "s3", "18": "s4"}}
    return data


@pytest.fixture
def ensemble(monkeypatch, local_config):
    """The fake source of ``test_icon_v1`` with a two-member ICON-ART-EU-EPS added."""
    schemas = {
        (model, era.grid_number): cat.ICONSchema(schema_data(model, era))
        for model in cat.MODELS
        for era in cat.ERAS[model]
    }
    era = cat.current_era(MODEL)
    schemas[(MODEL, era.grid_number)] = cat.ICONSchema(ensemble_schema_data())
    spec = dataclasses.replace(cat.model_spec(MODEL), members=MEMBERS)
    monkeypatch.setitem(cat._ALL_MODELS, MODEL, spec)
    fake = FakeSource(schemas)
    monkeypatch.setattr(icon_v1, "load_era_schema", fake.load_era_schema)
    monkeypatch.setattr(icon_v1, "choose_source", lambda model, it, **kw: "archive")
    monkeypatch.setattr(icon_v1, "read_bytes", fake.read_bytes)
    monkeypatch.setattr(icon_v1, "decode_grib_field", fake.decode)
    monkeypatch.setattr(icon_v1, "grib_field_info", fake.info)
    monkeypatch.setattr(icon_v1, "get_lister", fake.lister)

    def no_headers(model, src):
        raise AssertionError("a run from the reference start on is never checked")

    monkeypatch.setattr(icon_v1, "header_reader", no_headers)
    return fake


def uri(param, level_type, level, step, it, member, src="archive"):
    key = cat.FieldKey(param, level_type, level, step, member=member)
    return cat.field_uri(MODEL, key, it, src)


def every_field(provider: ICONV1Provider, it: pd.Timestamp, src: str = "archive") -> set[str]:
    schema = provider.plan_for(it).schema
    return {
        cat.field_uri(provider.model, key, it, src)
        for key in schema.expected_fields(it) + schema.coordinate_fields()
    }


# -- catalog ------------------------------------------------------------------------------


def test_ensembles_are_registered_apart_from_the_deterministic_models():
    assert set(cat.MODELS) == {"icon", "icon-art", "icon-art-eu"}
    assert cat.members_of("icon") == 0
    assert {m: cat.members_of(m) for m in cat.ENSEMBLE_MODELS} == {
        "icon-eps": 40,
        "icon-art-eps": 10,
        "icon-art-eu-eps": 10,
    }
    assert icon_v1.VARIANT_MODELS["eps"] == "icon-eps"
    assert icon_v1.STORE_PREFIXES["art_eps"] == "bkr/icon/icon_global_art_eps.icechunk"
    assert icon_v1.STORE_PREFIXES["art_eu_eps"] == "bkr/icon/icon_eu_art_eps.icechunk"
    assert icon_v1.ARCHIVE_STARTS["eps"] == pd.Timestamp("2026-12-19T12:00")


def test_member_paths_are_addressed_and_checked():
    key = cat.FieldKey("T", 100, "85000", 3, member=7)
    assert (
        cat.field_path("icon-eps", key, NEW_RUN)
        == "p/T/lvt1/100/lv1/85000/r/2026-12-19T12:00/e/07/s/PT003H00M.grib2"
    )
    assert cat.field_uri("icon-eps", key, NEW_RUN, "live").endswith(
        "/r/2026-12-19T12%3A00/e/07/s/PT003H00M.grib2"
    )
    # Deterministic paths are as they were.
    plain = cat.FieldKey("T", 100, "85000", 3)
    assert cat.field_path("icon", plain, NEW_RUN).endswith("/r/2026-12-19T12:00/s/PT003H00M.grib2")
    with pytest.raises(ValueError, match="members"):
        cat.field_path("icon", key, NEW_RUN)
    with pytest.raises(ValueError, match="members"):
        cat.field_path("icon-eps", plain, NEW_RUN)
    with pytest.raises(ValueError, match="members"):
        cat.field_path("icon-art-eps", dataclasses.replace(key, member=11), NEW_RUN)
    with pytest.raises(ValueError, match="member must be positive"):
        cat.FieldKey("T_2M", None, None, 0, member=0)


def test_expected_fields_cover_every_member_and_level_schedules():
    schema = cat.ICONSchema(ensemble_schema_data(members=3))
    assert schema.members == 3 and schema.member_axis == (1, 2, 3)
    fields = schema.expected_fields(RUN_00)
    per_member = [k for k in fields if k.member == 1]
    assert len(fields) == 3 * len(per_member)
    assert {k.member for k in fields} == {1, 2, 3}
    # T at 50000 hPa: steps 0 and 3 at 00Z, nothing at 06Z; 85000 hPa follows the variable.
    t500 = sorted(k.step for k in per_member if k.param == "T" and k.level == "50000")
    assert t500 == [0, 3]
    assert not [k for k in schema.expected_fields(RUN_06) if k.level == "50000"]
    assert len([k for k in schema.expected_fields(RUN_06) if k.level == "85000"]) == 3 * 3
    assert schema.steps_for_cycle("T", 100, 0) == (0, 1, 2, 3)
    assert schema.steps_for_cycle("T", 100, 0, level="50000") == (0, 3)
    assert [k.member for k in schema.coordinate_fields()] == [1, 1]
    # A deterministic schema has no members and no member keys.
    plain = cat.ICONSchema(schema_data("icon-art-eu"))
    assert plain.members == 0 and {k.member for k in plain.expected_fields(RUN_00)} == {None}


def test_level_steps_must_name_known_levels_and_steps():
    data = ensemble_schema_data()
    data["variables"][2]["level_steps"] = {"1000": {"00": "s3", "06": "s4", "12": "s3", "18": "s4"}}
    with pytest.raises(ValueError, match="not one of its levels"):
        cat.ICONSchema(data)
    data = ensemble_schema_data()
    data["step_sets"]["s5"] = [7]
    data["variables"][2]["level_steps"]["50000"]["00"] = "s5"
    with pytest.raises(ValueError, match="steps the variable does not"):
        cat.ICONSchema(data)


class TreeLister:
    """A lister over a fixed set of model-relative file paths, with index.html noise."""

    def __init__(self, paths) -> None:
        self.tree: dict[str, set[str]] = {}
        for path in paths:
            parts = path.split("/")
            for i in range(1, len(parts)):
                self.tree.setdefault("/".join(parts[:i]), set()).add(parts[i])
        self.listed: list[str] = []

    def __call__(self, directory: str) -> list[str]:
        self.listed.append(directory)
        directory = directory.strip("/")
        if directory not in self.tree:
            raise FileNotFoundError(directory)
        return sorted(self.tree[directory]) + ["index.html"]


REFERENCE_RUNS = [pd.Timestamp(f"2026-12-20T{h:02d}:00") for h in (0, 6)] + [
    pd.Timestamp(f"2026-12-19T{h:02d}:00") for h in (12, 18)
]


def ensemble_tree(model: str, runs, *, extra: bool = False) -> list[str]:
    """Paths of a small ensemble tree: T_2M, FI on two levels, CLAT/CLON; two members.

    FI at 100 hPa is published at steps 0 and 3 of the 00/12Z runs only. ``extra`` adds a
    parameter (QV) and a level (FI at 500 hPa) for the runs given.
    """
    paths = []
    for run in runs:
        name = run.strftime("%Y-%m-%dT%H:%M")
        long = run.hour in (0, 12)
        for member in ("01", "02"):
            base = f"r/{name}/e/{member}/s"
            for param in ("CLAT", "CLON"):
                paths.append(f"p/{param}/{base}/PT000H00M.grib2")
            for step in range(4 if long else 3):
                paths.append(f"p/T_2M/{base}/PT{step:03d}H00M.grib2")
                paths.append(f"p/FI/lvt1/100/lv1/30000/{base}/PT{step:03d}H00M.grib2")
            for step in (0, 3) if long else ():
                paths.append(f"p/FI/lvt1/100/lv1/10000/{base}/PT{step:03d}H00M.grib2")
            if extra:
                paths.append(f"p/QV/{base}/PT000H00M.grib2")
                paths.append(f"p/FI/lvt1/100/lv1/50000/{base}/PT000H00M.grib2")
    return paths


def test_discovery_lists_member_one_and_records_level_schedules():
    lister = TreeLister(ensemble_tree("icon-eps", REFERENCE_RUNS))
    data = cat.discover_schema(
        "icon-eps", REFERENCE_RUNS, "archive", lister=lister, check_grid=False, strict=True
    )
    assert data["members"] == 40 and data["model"] == "icon-eps"
    steps_dirs = [d for d in lister.listed if d.endswith("/s")]
    assert steps_dirs and all("/e/01/s" in d for d in steps_dirs)
    schema = cat.ICONSchema(data)
    assert {(v.param, v.level_type) for v in schema.variables} == {("T_2M", None), ("FI", 100)}
    fi = schema.variable("FI", 100)
    assert fi.levels == ("10000", "30000")
    assert schema.steps_for_cycle("FI", 100, 0, level="10000") == (0, 3)
    assert schema.steps_for_cycle("FI", 100, 6, level="10000") == ()
    assert schema.steps_for_cycle("FI", 100, 0, level="30000") == (0, 1, 2, 3)
    assert "level_steps" not in next(v for v in data["variables"] if v["param"] == "T_2M")


def test_unexpected_directories_find_what_an_old_run_has_beyond_the_schema():
    reference = cat.ICONSchema(
        cat.discover_schema(
            "icon-eps",
            REFERENCE_RUNS,
            "archive",
            lister=TreeLister(ensemble_tree("icon-eps", REFERENCE_RUNS)),
            check_grid=False,
        )
    )
    old_same, old_extra = pd.Timestamp("2026-11-01T00:00"), pd.Timestamp("2026-11-02T00:00")
    paths = ensemble_tree("icon-eps", REFERENCE_RUNS + [old_same])
    paths += ensemble_tree("icon-eps", [old_extra], extra=True)
    lister = TreeLister(paths)
    found = cat.unexpected_directories("icon-eps", "archive", old_extra, reference, lister=lister)
    assert found == ["FI@100/50000", "QV"]
    assert (
        cat.unexpected_directories("icon-eps", "archive", old_same, reference, lister=lister) == []
    )
    only = cat.unexpected_directories(
        "icon-eps", "archive", old_extra, reference, lister=lister, params={"T_2M"}
    )
    assert only == []


@pytest.mark.parametrize("model", sorted(cat.ENSEMBLE_MODELS))
def test_committed_ensemble_schemas_are_their_own(model):
    schema = cat.load_schema(model)
    assert schema.members == cat.members_of(model)
    assert schema.n_cells == cat.model_spec(model).n_cells
    assert {v.dtype for v in schema.variables} <= {"float16", "float32"}
    for v in schema.variables:
        if cat.is_full_precision(v.param):
            assert v.dtype == "float32", v
    assert min(schema.reference_runs) >= cat.ENSEMBLE_REFERENCE_STARTS[model]
    layout = plan_variables(schema)
    names = [v.name for v in layout.variables]
    assert len(names) == len(set(names))
    assert all(v.dims[:2] == ("init_time", "member") for v in layout.variables)
    if model == "icon-eps":
        # ICON-EPS publishes a few surface fields, not ICON-Global's hundreds.
        assert len(schema.variables) < len(cat.load_schema("icon").variables) / 4


# -- provider -----------------------------------------------------------------------------


def test_processed_run_has_a_member_dim_and_deterministic_sized_chunks(ensemble):
    provider = ICONV1Provider(VARIANT)
    assert provider.members == MEMBERS and "member" in provider.alignment_coords
    ds = provider.process(provider.fetch(E00), E00)
    # Exactly the variables the ensemble's catalog lists, nothing padded in.
    expected = {v.name for v in plan_variables(provider.schema).variables}
    assert set(ds.data_vars) == expected == {"hhl_ml", "hsurf", "t", "tot_prec", "t_2m"}
    assert ds["member"].values.tolist() == [1, 2]
    assert ds["member"].dtype == np.int64
    deterministic = ICONV1Provider("eu_art").process(ICONV1Provider("eu_art").fetch(RUN_00), RUN_00)
    for name in ds.data_vars:
        dims = ds[name].dims
        assert dims[:2] == ("init_time", "member")
        chunks = {d: max(c) for d, c in zip(dims, ds[name].chunks)}
        assert chunks["member"] == 1 and chunks["init_time"] == 1
        same = deterministic[name]
        assert tuple(d for d in dims if d != "member") == same.dims
        assert [chunks[d] for d in same.dims] == [max(c) for c in same.chunks]


def test_completeness_counts_every_member(ensemble):
    provider = ICONV1Provider(VARIANT)
    files = provider.fetch(E00)
    listed = provider.completeness[E00]
    per_member = len(provider.schema.expected_fields(E00)) // MEMBERS
    assert listed.expected == MEMBERS * per_member and listed.fraction == 1.0
    assert len(files) == listed.expected + 2
    assert not ensemble.reads

    # Member 2 lacks its T_2M: the run is short by exactly those fields.
    gone = {u for u in every_field(provider, E00) if "/p/T_2M/" in u and "/e/02/" in u}
    ensemble.missing |= gone
    provider.fetch(E00)
    listed = provider.completeness[E00]
    assert listed.present == listed.expected - len(gone)
    assert listed.missing_by_param == {"T_2M": len(gone)}


def test_prefer_archive_waits_for_every_members_files(ensemble, monkeypatch):
    it = young_live_run()
    provider = ICONV1Provider(VARIANT, prefer_archive=True)
    archived = every_field(provider, it, "archive")
    lacking = next(u for u in sorted(archived) if "/e/02/" in u and "/p/T_2M/" in u)
    ensemble.missing.add(lacking)
    with pytest.raises(IncompleteRun, match="mirror is still copying"):
        provider.fetch(it)
    ensemble.missing.discard(lacking)
    assert set(provider.fetch(it)) == archived

    # A live run is not published until every member's last files are.
    probes = provider._probe_fields(it)
    assert {k.member for k in probes} == {1, 2}
    live_probe = cat.field_uri(MODEL, probes[-1], it, "live")
    ensemble.missing.add(live_probe)
    with pytest.raises(IncompleteRun, match="not fully published"):
        provider.fetch(it)


def test_an_ensemble_run_is_written_member_by_member_in_one_commit(ensemble, local_config):
    provider = ICONV1Provider(VARIANT)
    assert provider.run_partition(E00) is True
    assert provider.run_partition(E06) is True
    assert provider.store_prefix == "bkr/icon/icon_eu_art_eps.icechunk"
    ds = open_store(local_config, provider.store_prefix)
    assert list(ds.sizes.items())[:2] == [("init_time", 2), ("member", 2)]
    assert ds["member"].values.tolist() == [1, 2]
    np.testing.assert_array_equal(ds["latitude"].values, LATITUDE)
    assert ds["t"].dims == ("init_time", "member", "step", "isobaricInhPa", "values")
    assert ds["t"].encoding["chunks"] == (1, 1, provider.step_chunk, 1, N_CELLS)
    assert ds["hsurf"].encoding["chunks"] == (1, 1, N_CELLS)

    def at(name, run, member, **index):
        return ds[name].sel(init_time=run, member=member).isel(**index).values

    for run in (E00, E06):
        for member in (1, 2):
            np.testing.assert_array_equal(
                at("tot_prec", run, member, step=2),
                field_value(uri("TOT_PREC", None, None, 2, run, member)),
            )
            np.testing.assert_array_equal(
                at("t", run, member, step=1, isobaricInhPa=1),
                field_value(uri("T", 100, "85000", 1, run, member)),
            )
    assert not np.array_equal(at("tot_prec", E00, 1, step=2), at("tot_prec", E00, 2, step=2))
    # The 500 hPa level is published only at steps 0 and 3 of 00/12Z runs.
    assert np.isfinite(at("t", E00, 2, step=3, isobaricInhPa=0)).all()
    assert np.isnan(at("t", E00, 2, step=1, isobaricInhPa=0)).all()
    assert np.isnan(at("t", E06, 1, step=0, isobaricInhPa=0)).all()
    assert np.isnan(at("t_2m", E06, 1, step=3)).all()
    assert len(ensemble.reads) == len(set(ensemble.reads))

    repo = local_config.icechunk_repo(provider.store_prefix)
    commits = [c.metadata for c in repo.ancestry(branch="main") if c.metadata.get("init_time")]
    assert sorted(m["init_time"] for m in commits) == [E00.isoformat(), E06.isoformat()]
    assert {m["members"] for m in commits} == {MEMBERS}
    # The second run is recognised as stored.
    assert provider.run_partition(E06) is False


def test_members_per_write_does_not_change_what_is_stored(ensemble, local_config, monkeypatch):
    slices = []
    real = icon_v1.to_icechunk

    def spy(obj, session, **kwargs):
        slices.append(kwargs.get("region"))
        return real(obj, session, **kwargs)

    monkeypatch.setattr(icon_v1, "to_icechunk", spy)
    ICONV1Provider(VARIANT, members_per_write=2).run_partition(E00)
    assert slices == [{"init_time": slice(0, 1), "member": slice(0, 2)}]
    slices.clear()
    ICONV1Provider(VARIANT).run_partition(E06)
    assert slices == [
        {"init_time": slice(1, 2), "member": slice(0, 1)},
        {"init_time": slice(1, 2), "member": slice(1, 2)},
    ]
    with pytest.raises(ValueError, match="members_per_write"):
        ICONV1Provider(VARIANT, members_per_write=0)


# -- runs from before the reference schema -----------------------------------------------


@pytest.fixture
def headers(monkeypatch, ensemble):
    """Fake GRIB headers: every run is on the schema's grid unless listed in ``old``."""
    era = cat.current_era(MODEL)
    state = {"old": set(), "extra": {}}

    def reader(model, src):
        return lambda path: path.encode()

    def parse(header: bytes):
        path = header.decode()
        if any(run.strftime("%Y-%m-%dT%H:%M") in path for run in state["old"]):
            return 571_088, 51
        return N_CELLS, era.grid_number

    def extra(model, src, it, schema, **kwargs):
        return state["extra"].get(it, [])

    monkeypatch.setattr(icon_v1, "header_reader", reader)
    monkeypatch.setattr(icon_v1, "parse_grib2_grid", parse)
    monkeypatch.setattr(icon_v1, "unexpected_directories", extra)
    return state


def test_an_older_run_on_another_grid_is_skipped_not_written(headers, ensemble, local_config):
    headers["old"].add(LEGACY_RUN)
    provider = ICONV1Provider(VARIANT)
    assert provider.predates_schema(LEGACY_RUN) and not provider.predates_schema(NEW_RUN)
    assert provider.run_partition(LEGACY_RUN) is False
    listed = provider.completeness[LEGACY_RUN]
    assert "grid 51" in listed.mismatch
    assert not ensemble.listings and not ensemble.reads, "refused before listing the run"
    assert provider.generations() == []


def test_an_older_run_with_other_fields_is_skipped_and_a_matching_one_written(
    headers, ensemble, local_config
):
    provider = ICONV1Provider(VARIANT)
    extra_run = LEGACY_RUN + pd.Timedelta(6, "h")
    headers["extra"][extra_run] = ["QV"]
    assert provider.run_partition(extra_run) is False
    assert "QV" in provider.completeness[extra_run].mismatch

    lacking_run = LEGACY_RUN + pd.Timedelta(12, "h")
    ensemble.missing |= {
        u for u in every_field(provider, lacking_run) if "/p/T/lvt1/100/lv1/50000/" in u
    }
    assert provider.run_partition(lacking_run) is False
    # T on 50000 hPa, absent for both members: two directories.
    assert "no files in 2 of" in provider.completeness[lacking_run].mismatch

    # An older run that matches is written like any other, and newer runs are not checked.
    assert provider.run_partition(LEGACY_RUN) is True
    headers["extra"][NEW_RUN] = ["QV"]
    assert provider.run_partition(NEW_RUN) is True
    ds = open_store(local_config, provider.store_prefix)
    assert sorted(pd.DatetimeIndex(ds["init_time"].values)) == [LEGACY_RUN, NEW_RUN]
    assert provider.generations() == [provider.store_prefix]


def test_an_older_run_missing_a_member_is_skipped_not_padded(headers, ensemble, local_config):
    """Member 2 absent: every other directory is there, but the run is not written."""
    provider = ICONV1Provider(VARIANT)
    ensemble.missing |= {u for u in every_field(provider, LEGACY_RUN) if "/e/02/" in u}
    assert provider.run_partition(LEGACY_RUN) is False
    mismatch = provider.completeness[LEGACY_RUN].mismatch
    assert "member 2" in mismatch and "member 1" not in mismatch
    assert provider.generations() == []

    # One directory of one member is enough to refuse it.
    other = LEGACY_RUN + pd.Timedelta(6, "h")
    ensemble.missing |= {
        u for u in every_field(provider, other) if "/e/01/" in u and "/p/TOT_PREC/" in u
    }
    assert provider.run_partition(other) is False
    assert "TOT_PREC member 1" in provider.completeness[other].mismatch
    assert provider.generations() == []


def test_backfill_records_mismatched_runs_and_leaves_them_out(
    headers, ensemble, monkeypatch, local_config, tmp_path
):
    script = load_backfill_script()
    runs = [LEGACY_RUN, NEW_RUN]
    monkeypatch.setattr(script, "list_runs", lambda model, src: runs)
    headers["old"].add(LEGACY_RUN)
    log = tmp_path / "skipped.tsv"

    assert script.main([VARIANT, "--dry-run", "--skipped-log", str(log)]) == 0
    assert not log.exists() and not ensemble.reads

    assert script.main([VARIANT, "--skipped-log", str(log), "--in-process", "--archive-only"]) == 0
    rows = [row.split("\t") for row in log.read_text().splitlines()]
    assert len(rows) == 2 and rows[1][1] == LEGACY_RUN.isoformat()
    assert rows[1][6].startswith("schema mismatch: grid 51")
    assert script.skipped_archive_runs(log, 0.5) == {LEGACY_RUN}
    ds = open_store(local_config, "bkr/icon/icon_eu_art_eps.icechunk")
    assert pd.DatetimeIndex(ds["init_time"].values).tolist() == [NEW_RUN]
    assert ds.sizes["member"] == MEMBERS


def test_ensemble_schema_json_round_trips():
    data = ensemble_schema_data()
    text = cat.dump_schema(data)
    again = cat.ICONSchema(json.loads(text))
    assert again.members == MEMBERS
    assert again.steps_for_cycle("T", 100, 12, level="50000") == (0, 3)


def test_member_coordinate_is_stored_as_integers(ensemble, local_config):
    provider = ICONV1Provider(VARIANT)
    provider.run_partition(E00)
    repo = local_config.icechunk_repo(provider.store_prefix)
    raw = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert raw["member"].dtype.kind == "i"
    assert raw["member"].attrs["long_name"] == "ensemble member"


@pytest.mark.store_names
def test_ensemble_stores_take_the_deterministic_stores_readable_names(ensemble, local_config):
    provider = ICONV1Provider(VARIANT)
    assert provider.run_partition(E00) is True
    ds = open_store(local_config, provider.store_prefix)
    assert {"2m_temperature", "total_precipitation", "orography"} <= set(ds.data_vars)
    assert "t_2m" not in ds.data_vars
    assert ds["2m_temperature"].dims == ("init_time", "member", "step", "values")
    assert "pressure_level" in ds.dims and ds.sizes["member"] == MEMBERS

    later = ICONV1Provider(VARIANT)
    assert later.generations() == [provider.store_prefix]
    assert later.missing_timesteps(pd.DatetimeIndex([E00, E06])) == [E06]
    assert later.run_partition(E06) is True
    ds = open_store(local_config, provider.store_prefix)
    assert ds.sizes["init_time"] == 2


def test_precision_keeps_a_dtype_when_nothing_was_sampled(tmp_path, monkeypatch):
    """A measurement that decoded no field must not overwrite the schema's dtype."""
    data = ensemble_schema_data()
    for v in data["variables"]:
        v["dtype"] = "float16" if v["param"] in {"TOT_PREC", "T_2M"} else "float32"
        v["precision"] = {"reason": "earlier"}
    paths = {MODEL: tmp_path / f"{MODEL}.json"}
    paths[MODEL].write_text(cat.dump_schema(data), encoding="utf-8")
    reference = {"variables": [{"param": "HSURF", "level_type": None, "dtype": "float32"}]}
    for model in cat.MODELS:
        paths[model] = tmp_path / f"{model}.json"
        paths[model].write_text(json.dumps(reference), encoding="utf-8")
    monkeypatch.setattr(cat, "schema_path", lambda model, era=None: paths[model])

    def measured(model, runs, source, *, schema, max_workers, only):
        # T_2M was sampled; TOT_PREC was not found in any sampled run.
        stats = cat.PrecisionStats()
        for value in (250.0, 300.0):
            stats.add(np.full(4, value, dtype=np.float32))
        return {("T_2M", None, None): stats}

    monkeypatch.setattr(cat, "measure_precision", measured)
    era = cat.current_era(MODEL)
    assert cat._old_era_precision(MODEL, era, [E00], "archive", 1, reason="test") == 0
    written = {v["param"]: v for v in json.loads(paths[MODEL].read_text())["variables"]}
    assert written["TOT_PREC"]["dtype"] == "float16"
    assert written["TOT_PREC"]["precision"] == {"reason": "earlier"}
    assert written["T_2M"]["precision"]["samples"] == 2
    assert written["HSURF"]["precision"]["reason"] == "test"
