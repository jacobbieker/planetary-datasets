"""Choose and check bit-rounding keepbits for the two CAMS composition-extra stores.

    cd SCRATCH && python /path/to/scripts/cams_extra_keepbits.py [--measure]

It reads ``samples/`` and writes ``keepbits/`` in the working directory. ``samples/``
holds the ADS bundles fetched for the analysis, all from the 00Z run: ``season_sl``,
``season_pl`` and ``season_ml`` (lead 0) and ``season_sl_fc`` (lead 6 h, since the
accumulated fluxes are zero at lead 0) for 2025-03-15, 2025-06-15 and 2025-09-15, and
``dec_ml`` (lead 0) for 2026-12-20; the model-level ones are on every tenth level and
level 137. All eight steps of 2026-12-29 are read from the published store as well.

For every variable the keepbits holding 99% of the real information
(:mod:`planetary_datasets.common.bitinfo`) is computed for every 2-D field (each sample,
level and step) and the largest is kept, never below :data:`FLOOR`. A species of the
model-level store keeps at least as many bits as it needed on pressure levels and at the
lowest model level.

The held-out check uses 2026-12-28 18Z (the +6 h forecast of the 12Z run), a day not
sampled, from the published store, and the December model-level sample for the
model-level store: the keepbits each field would need on its own, the largest relative
error, the change of the area-weighted global mean and of the vertical integral, and that
NaN and zero stay so. ``--measure`` also writes 2026-12-29 twice to local stores, as is
and rounded, and reports the stored size of each.

Writes ``keepbits.json``, ``check.json`` and ``keepbits_module.py`` (the source of
:mod:`planetary_datasets.providers.cams_composition_extra_keepbits`) to ``keepbits/``.
"""

from __future__ import annotations

import json
import pathlib
import sys
import tempfile
import zipfile
from concurrent.futures import ThreadPoolExecutor

import numpy as np
import xarray as xr
from loguru import logger

from planetary_datasets.common.bitinfo import keepbits
from planetary_datasets.common.store import bitround
from planetary_datasets.providers import cams_composition_extra as extra
from planetary_datasets.providers.cams import float16_unsafe

FLOOR = 7
SAMPLES_DIR = "samples"
OUT_DIR = "keepbits"
BUNDLES = ("season_sl", "season_sl_fc", "season_pl", "season_ml", "dec_ml")
HELD_OUT_DAY = "2026-12-28"
#: Raised by hand to what the held-out day needed, where that was more than the samples:
#: large-scale wet deposition of dust is zero nearly everywhere on the sampled days.
RAISED_AFTER_CHECK = {
    "wet_deposition_of_dust_aerosol_0_03_to_0_55um_by_large_scale_precipitation": 17,
    "wet_deposition_of_dust_aerosol_0_55_to_9um_by_large_scale_precipitation": 16,
}
#: numpy's bitwise work releases the GIL, so fields go through a few threads.
POOL = ThreadPoolExecutor(4)
PUBLISHED = "bkr/cams/cams_global_composition_extra.icechunk"
DEC_DAY = "2026-12-29"


def _open_bundle(samples: pathlib.Path, key: str, workdir: pathlib.Path) -> xr.Dataset:
    """The NetCDF inside sample bundle ``key`` (one of :data:`BUNDLES`)."""
    if key not in BUNDLES:
        raise ValueError(f"unknown sample {key!r}")
    with zipfile.ZipFile(samples / f"{key}.nc.zip") as archive:
        member = [n for n in archive.namelist() if n.endswith(".nc")][0]
        target = workdir / f"{key}.nc"
        target.write_bytes(archive.read(member))
    return xr.open_dataset(target, decode_timedelta=True)


def _by_name(ds: xr.Dataset, table: dict[str, int]) -> dict[str, xr.DataArray]:
    by_id = {pid: name for name, pid in table.items()}
    return {by_id[int(ds[v].attrs["GRIB_paramId"])]: ds[v] for v in ds.data_vars}


def _fields(array: xr.DataArray) -> np.ndarray:
    """2-D (latitude, longitude) fields of ``array``, over every other dimension."""
    other = [d for d in array.dims if d not in ("latitude", "longitude")]
    stacked = array.transpose(*other, "latitude", "longitude").values
    return stacked.reshape(-1, array.sizes["latitude"], array.sizes["longitude"])


def published_day(date: str) -> xr.Dataset:
    """One day of the published store, read anonymously."""
    import icechunk

    storage = icechunk.s3_storage(
        bucket="us-west-2.opendata.source.coop",
        prefix=PUBLISHED,
        region="us-west-2",
        anonymous=True,
    )
    session = icechunk.Repository.open(storage).readonly_session("main")
    ds = xr.open_zarr(session.store, consolidated=False)
    day = ds["time"].dt.floor("D") == np.datetime64(date)
    return ds.isel(time=np.flatnonzero(day.values)).sortby("time")


def choose(samples: pathlib.Path, workdir: pathlib.Path, december: xr.Dataset) -> dict:
    """Keepbits per variable of both stores: ``{"extra": {...}, "ml": {...}}``.

    Bundles missing from ``samples`` are skipped, so a first pass can run on December alone.
    """
    bundles = {
        k: _open_bundle(samples, k, workdir) for k in BUNDLES if (samples / f"{k}.nc.zip").exists()
    }
    per_field: dict[str, dict[str, list[int]]] = {"extra": {}, "ml": {}}

    def add(store: str, name: str, array) -> None:
        fields = _fields(array)
        each = POOL.map(lambda f: keepbits(f, floor=FLOOR), fields)
        per_field[store].setdefault(name, []).extend(each)
        logger.info(f"{store} {name}: {len(fields)} fields, up to {max(per_field[store][name])}")

    for name in extra.SINGLE_LEVEL:
        add("extra", extra.store_name(name, "single"), december[extra.store_name(name, "single")])
    for name in extra.PRESSURE_LEVEL:
        add(
            "extra",
            extra.store_name(name, "pressure"),
            december[extra.store_name(name, "pressure")],
        )
    for name in extra.MODEL_LEVEL:
        add("extra", extra.store_name(name, "model"), december[extra.store_name(name, "model")])
    tables = {
        "season_sl": extra.SINGLE_LEVEL,
        "season_sl_fc": extra.SINGLE_LEVEL,
        "season_pl": extra.PRESSURE_LEVEL,
    }
    for key, table in tables.items():
        if key in bundles:
            level = "pressure" if key == "season_pl" else "single"
            for name, array in _by_name(bundles[key], table).items():
                add("extra", extra.store_name(name, level), array)
    for key in ("season_ml", "dec_ml"):
        if key in bundles:
            for name, array in _by_name(bundles[key], extra.MODEL_LEVEL).items():
                add("ml", extra.store_name(name, "pressure"), array)
                lowest = array.isel(model_level=int(np.argmax(array["model_level"].values)))
                add("extra", extra.store_name(name, "model"), lowest)
    chosen = {s: {k: max(v) for k, v in d.items()} for s, d in per_field.items()}
    # The model-level store also takes, per species, the most the same field needed on
    # pressure levels and at the lowest model level: those were sampled at every step
    # and in every season, the model-level samples at lead 0 only.
    model_level_only = dict(chosen["ml"])
    for name in extra.MODEL_LEVEL:
        plain = extra.store_name(name, "pressure")
        related = [
            chosen["extra"].get(plain, FLOOR),
            chosen["extra"][extra.store_name(name, "model")],
        ]
        chosen["ml"][plain] = max([chosen["ml"].get(plain, FLOOR), *related])
    return {
        "extra": chosen["extra"],
        "ml": chosen["ml"],
        "ml_from_model_level_samples": model_level_only,
        "samples": sorted(bundles),
    }


def check(step: xr.Dataset, bits: dict[str, int]) -> dict:
    """Error of rounding ``step`` (one time) to ``bits``, per variable.

    The vertical integral is weighted by layer thickness in pressure on pressure levels
    and is a plain sum over the sampled model levels.
    """
    weights = np.cos(np.deg2rad(step["latitude"]))
    unsafe = float16_unsafe(step)
    report = {}
    for name, k in bits.items():
        if name not in step:
            continue
        original = step[name].astype(np.float32)
        x = original.values
        r = bitround(x, k)
        nonzero = np.isfinite(x) & (x != 0)
        rel = np.abs(r[nonzero] - x[nonzero]) / np.abs(x[nonzero])
        rounded = original.copy(data=r)
        mean_x = float(original.weighted(weights).mean())
        mean_r = float(rounded.weighted(weights).mean())
        entry = {
            "keepbits": k,
            "own_keepbits": max(keepbits(f, floor=0) for f in _fields(original)),
            "max_rel_error": float(rel.max()) if rel.size else 0.0,
            "mean_rel_change": abs(mean_r - mean_x) / abs(mean_x) if mean_x else 0.0,
            "nan_preserved": bool(np.array_equal(np.isnan(x), np.isnan(r))),
            "zeros_preserved": bool(np.array_equal(x == 0, r == 0)),
            "float16_range_ok": name not in unsafe,
        }
        for dim in ("pressure_level", "model_level"):
            if dim not in original.dims:
                continue
            if dim == "pressure_level":
                dp = np.abs(np.gradient(original[dim].values * 100.0))
            else:
                dp = np.ones(original.sizes[dim])
            thickness = xr.DataArray(dp, dims=dim)
            col_x = (original * thickness).sum(dim)
            col_r = (rounded * thickness).sum(dim)
            change = (abs(col_r - col_x) / abs(col_x)).where(col_x != 0)
            entry["column_max_rel_change"] = float(change.max())
        report[name] = entry
    return report


def ml_step(samples: pathlib.Path, workdir: pathlib.Path) -> xr.Dataset | None:
    """The December model-level sample under the model-level store's variable names."""
    if not (samples / "dec_ml.nc.zip").exists():
        return None
    arrays = _by_name(_open_bundle(samples, "dec_ml", workdir), extra.MODEL_LEVEL)
    renamed = {extra.store_name(n, "pressure"): a.squeeze(drop=True) for n, a in arrays.items()}
    return xr.Dataset(renamed).load()


def measure(day: xr.Dataset, bits: dict[str, int], workdir: pathlib.Path, chunks: dict) -> dict:
    """Stored GB of ``day`` as is and rounded, zstd at the configured level."""
    import icechunk

    from planetary_datasets.common.store import bitround_dataset, build_encoding

    day = day.drop_encoding()
    sizes = {}
    for label, ds in (("as_is", day), ("rounded", bitround_dataset(day, lambda n: bits.get(n)))):
        path = workdir / f"store_{label}_{len(sizes)}_{id(day)}"
        repo = icechunk.Repository.create(icechunk.local_filesystem_storage(str(path)))
        session = repo.writable_session("main")
        ds.chunk(chunks).to_zarr(
            session.store, mode="w", consolidated=False, encoding=build_encoding(ds)
        )
        session.commit(label)
        sizes[label] = sum(p.stat().st_size for p in path.rglob("*") if p.is_file()) / 1e9
    return sizes


MODULE_HEADER = '''"""Bit-rounding keepbits of the CAMS composition-extra stores.

Generated by ``scripts/cams_extra_keepbits.py`` from these samples:

{samples}

For each variable, the mantissa bits holding 99% of its real information (Klöwer et al. 2021,
:mod:`planetary_datasets.common.bitinfo`), the largest over the samples, never fewer
than :data:`KEEPBITS_FLOOR`. Variables not listed keep the floor. A species of the
model-level store keeps at least what it needed on pressure levels and at the lowest model
level, which were sampled at every step and season. Two large-scale dust wet-deposition
entries were raised to what the held-out check day needed (``RAISED_AFTER_CHECK``).
"""

#: Fewest mantissa bits any variable keeps: a value is good to one part in 256.
KEEPBITS_FLOOR = {floor}

#: Attribute explaining :data:`~planetary_datasets.common.store.KEEPBITS_ATTR`.
KEEPBITS_NOTE_ATTR = "bitround_note"
KEEPBITS_NOTE = (
    "float32 mantissa rounded (round to nearest, ties to even) to bitround_keepbits bits, "
    "the bits holding 99% of the real information (Klower et al. 2021) on sample days "
    "across seasons and levels, at least {floor}; relative error at most "
    "2**-(bitround_keepbits+1). NaN and zero are unchanged."
)

'''


def render_module(bits: dict) -> str:
    """Source of ``planetary_datasets/providers/cams_composition_extra_keepbits.py``."""
    dates = {
        "season_sl": "2025-03-15/06-15/09-15 single level",
        "season_sl_fc": "2025-03-15/06-15/09-15 single level at +6 h",
        "season_pl": "2025-03-15/06-15/09-15 pressure levels",
        "season_ml": "2025-03-15/06-15/09-15 model levels",
        "dec_ml": "2026-12-20 model levels",
    }
    samples = [dates[k] for k in bits["samples"]] + ["2026-12-29 all steps, single and pressure"]
    out = MODULE_HEADER.format(samples="\n".join(f"- {x}" for x in samples), floor=FLOOR)
    for label, key, store in (
        ("EXTRA_KEEPBITS", "extra", "bkr/cams/cams_global_composition_extra.icechunk"),
        ("ML_KEEPBITS", "ml", "bkr/cams/cams_global_composition_extra_ml.icechunk"),
    ):
        out += f"#: Variables of {store} that keep more than the floor.\n"
        out += f"{label}: dict[str, int | None] = {{\n"
        table = dict(bits[key])
        if key == "extra":
            table.update({n: max(table[n], k) for n, k in RAISED_AFTER_CHECK.items()})
        for name, k in sorted(table.items()):
            if k > FLOOR:
                out += f'    "{name}": {k},\n'
        out += "}\n\n"
    return out.rstrip() + "\n"


def main(argv) -> int:
    """Run the analysis; see the module docstring for the arguments."""
    samples, out = pathlib.Path(SAMPLES_DIR), pathlib.Path(OUT_DIR)
    out.mkdir(parents=True, exist_ok=True)
    december = published_day(DEC_DAY)
    held_out = published_day(HELD_OUT_DAY)
    with tempfile.TemporaryDirectory(dir=out) as tmp:
        bits = choose(samples, pathlib.Path(tmp), december)
        (out / "keepbits.json").write_text(json.dumps(bits, indent=1, sort_keys=True))
        (out / "keepbits_module.py").write_text(render_module(bits))
        # 18Z of a day not sampled: the +6 h forecast of the 12Z run.
        report = {"check": check(held_out.isel(time=6).load(), bits["extra"])}
        ml = ml_step(samples, pathlib.Path(tmp))
        if ml is not None:
            report["check_ml"] = check(ml, bits["ml"])
        if "--measure" in argv:
            report["gb_per_day"] = measure(december, bits["extra"], pathlib.Path(tmp), {"time": 1})
            if ml is not None:
                # 15 of the 137 levels at one step: scale by 137 / 15 * 8 for a day.
                report["gb_ml_sample"] = measure(
                    ml.expand_dims(time=1), bits["ml"], pathlib.Path(tmp), {"model_level": -1}
                )
    (out / "check.json").write_text(json.dumps(report, indent=1, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
