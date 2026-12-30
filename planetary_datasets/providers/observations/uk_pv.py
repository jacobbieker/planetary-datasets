"""Open Climate Fix UK domestic PV generation (Sheffield Solar), read in place from Hugging Face.

Source: ``datasets/openclimatefix/uk_pv`` on the Hugging Face Hub (gated with automatic
approval, CC BY 4.0, doi:10.57967/hf/0878). ~30,000 metered rooftop PV systems in Great
Britain, 2010-11 on; 6 GB of Hive-partitioned Parquet::

    30_minutely/year=YYYY/month=MM/data.parquet   all systems, cumulative-meter energy
    5_minutely/year=YYYY/month=MM/data.parquet    ~1,300 systems, instantaneous readings
    metadata.csv                                  location (~1 km), orientation, tilt, kWp
    bad_data.csv                                  periods the publisher says to drop

The dataset is gated, so no public copy is made and nothing is written to a store: this
module is a lazy reader that opens the files on the Hub with the caller's own Hugging Face
credential (``hf auth login`` or ``HF_TOKEN``, resolved by ``huggingface_hub``; it is never
read or logged here) and pushes the system and time filters down to Parquet row-group
statistics, so a query fetches only the months and row groups it needs.

Conventions, as documented in the dataset card:

* ``datetime_GMT`` is UTC and marks the END of the period (a 12:00 row in the 30-minute
  files is the energy from 11:30 to 12:00).
* ``generation_Wh`` is energy in the period in watt-hours; mean power in watts is
  ``Wh * 2`` for 30-minute rows and ``Wh * 12`` for 5-minute rows.
* Rows with NaN and 30-minute rows above 100,000 Wh are already dropped by the publisher.
* ``bad_data.csv`` rows are applied by default (start and end inclusive; a blank end means
  until the end of the dataset). The other cleaning steps the card recommends (negative
  values, ``kWp * 750`` cap, night and daytime-zero days) are not applied here.

5-minute caveat: the publisher describes the 5-minute readings as instantaneous and noisy
(the 30-minute series is a true meter accumulation and is preferred), yet also gives
``Wh * 12`` as the power conversion. ``power_W`` follows the card; for 5-minute data it is
not a period mean. Gating: the Hub API reports ``gated='auto'`` (automatic approval).
The real Parquet files store ``datetime_GMT`` as ``timestamp[ns, tz=UTC]``; tz-naive files
are also handled.

Attribution: Open Climate Fix, "uk_pv", Hugging Face, doi:10.57967/hf/0878, made possible by
Sheffield Solar. CC BY 4.0, https://creativecommons.org/licenses/by/4.0/.

    from planetary_datasets.providers.observations import uk_pv
    df = uk_pv.read("30_minutely", "2020-06-01", "2020-06-08", ss_ids=[2405])
    ds = uk_pv.to_dataset(df, uk_pv.metadata())
"""

from __future__ import annotations

import contextlib
import io
import re
from typing import Iterable

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

REPO_ID = "openclimatefix/uk_pv"
HUB_ROOT = f"datasets/{REPO_ID}"
SOURCE_URL = f"https://huggingface.co/datasets/{REPO_ID}"
LICENSE = "CC BY 4.0"
CITATION = (
    "Open Climate Fix, uk_pv, Hugging Face, doi:10.57967/hf/0878, "
    "https://huggingface.co/datasets/openclimatefix/uk_pv; made possible by Sheffield Solar"
)
RESOLUTIONS = {"30_minutely": 30, "5_minutely": 5}
#: Multiplier from ``generation_Wh`` to mean power in watts, per resolution.
POWER_FACTOR = {"30_minutely": 2.0, "5_minutely": 12.0}
FIVE_MIN_CAVEAT = (
    "publisher describes 5-minute readings as instantaneous/noisy; power = Wh*12 per the card; "
    "prefer 30_minutely"
)
COLUMNS = ["ss_id", "datetime_GMT", "generation_Wh"]
_PARTITION = re.compile(r"year=(\d{4})/month=(\d{1,2})/")


class HubAccessError(PermissionError):
    """The Hub refused access, or the repo listing was empty; the message says what to do."""


_GUIDANCE = (
    "Accept the dataset terms for openclimatefix/uk_pv on huggingface.co (it is gated with "
    "automatic approval) and sign in with `hf auth login`, or set HF_TOKEN."
)


@contextlib.contextmanager
def _hub_errors():
    """Re-raise gated or 401/403 Hub errors as :class:`HubAccessError` with guidance."""
    try:
        yield
    except HubAccessError:
        raise
    except Exception as err:
        try:
            from huggingface_hub.errors import GatedRepoError, HfHubHTTPError
        except ImportError:
            raise err from None
        status = getattr(getattr(err, "response", None), "status_code", None)
        if isinstance(err, GatedRepoError) or (
            isinstance(err, HfHubHTTPError) and status in (401, 403)
        ):
            raise HubAccessError(f"Access to {REPO_ID} was refused. {_GUIDANCE}") from None
        raise


def filesystem():
    """Hugging Face filesystem using the caller's default credential."""
    from huggingface_hub import HfFileSystem

    return HfFileSystem()


def _resolve(fs, root: str | None):
    if fs is None and root is None:
        return filesystem(), HUB_ROOT
    if fs is None:
        import pyarrow.fs as pafs

        return pafs.LocalFileSystem(), str(root)
    return fs, root or HUB_ROOT


def _read_bytes(fs, path: str) -> bytes:
    with _hub_errors():
        if hasattr(fs, "cat_file"):
            return fs.cat_file(path)
        with fs.open_input_stream(path) as handle:
            return handle.read()


def metadata(root: str | None = None, fs=None) -> pd.DataFrame:
    """Per-system table from ``metadata.csv``, indexed by ``ss_id``.

    Columns: ``start_datetime_GMT`` and ``end_datetime_GMT`` (first and last 30-minute
    observation, UTC, tz-naive), ``latitude_rounded`` and ``longitude_rounded`` (about
    1 km), ``orientation`` (degrees), ``tilt`` (degrees from horizontal) and ``kWp``.
    """
    fs, root = _resolve(fs, root)
    frame = pd.read_csv(io.BytesIO(_read_bytes(fs, f"{root}/metadata.csv")))
    for column in ("start_datetime_GMT", "end_datetime_GMT"):
        frame[column] = pd.to_datetime(frame[column], utc=True).dt.tz_localize(None)
    return frame.set_index("ss_id").sort_index()


def bad_data(root: str | None = None, fs=None) -> pd.DataFrame:
    """Periods to drop from ``bad_data.csv``: ``ss_id``, ``start``, ``end`` (UTC, tz-naive).

    A blank end in the source (drop until the end of the dataset) is ``NaT`` here.
    """
    fs, root = _resolve(fs, root)
    frame = pd.read_csv(io.BytesIO(_read_bytes(fs, f"{root}/bad_data.csv")))
    return pd.DataFrame(
        {
            "ss_id": frame["ss_id"].astype("int64"),
            "start": pd.to_datetime(frame["start_datetime_GMT"], utc=True).dt.tz_localize(None),
            "end": pd.to_datetime(frame["end_datetime_GMT"], utc=True).dt.tz_localize(None),
            "reason": frame["reason"].fillna(""),
        }
    )


def apply_bad_data(frame: pd.DataFrame, bad: pd.DataFrame) -> pd.DataFrame:
    """Drop rows of ``frame`` (``ss_id``, tz-naive ``datetime_GMT``) inside any bad period.

    Only the periods of systems present in ``frame`` are considered.
    """
    bad = bad[bad["ss_id"].isin(frame["ss_id"].unique())] if not frame.empty else bad
    if frame.empty or bad.empty:
        return frame
    rows = frame[["ss_id", "datetime_GMT"]].rename_axis("row").reset_index()
    joined = rows.merge(bad[["ss_id", "start", "end"]], on="ss_id")
    inside = (joined["datetime_GMT"] >= joined["start"]) & (
        joined["end"].isna() | (joined["datetime_GMT"] <= joined["end"])
    )
    return frame.drop(index=joined.loc[inside, "row"].unique()).reset_index(drop=True)


def partitions(
    resolution: str,
    start: pd.Timestamp | str | None = None,
    end: pd.Timestamp | str | None = None,
    root: str | None = None,
    fs=None,
) -> list[str]:
    """Monthly Parquet files of a resolution that can overlap ``[start, end]``, sorted."""
    if resolution not in RESOLUTIONS:
        raise ValueError(f"resolution must be one of {sorted(RESOLUTIONS)}, got {resolution!r}")
    fs, root = _resolve(fs, root)
    with _hub_errors():
        if hasattr(fs, "find"):
            listed = fs.find(f"{root}/{resolution}")
        else:
            import pyarrow.fs as pafs

            listed = [
                i.path
                for i in fs.get_file_info(
                    pafs.FileSelector(f"{root}/{resolution}", recursive=True, allow_not_found=True)
                )
                if i.is_file
            ]
    if not listed:
        hint = f" {_GUIDANCE}" if root == HUB_ROOT else ""
        raise HubAccessError(f"No files listed under {root}/{resolution}.{hint}")
    # A period-ending stamp at 00:00 on the 1st may sit in the previous month's file.
    first = _utc(start).tz_localize(None).to_period("M") - 1 if start is not None else None
    last = _utc(end).tz_localize(None).to_period("M") if end is not None else None
    out = []
    for path in listed:
        match = _PARTITION.search(path)
        if match is None or not path.endswith(".parquet"):
            continue
        month = pd.Period(year=int(match[1]), month=int(match[2]), freq="M")
        if (first is None or month >= first) and (last is None or month <= last):
            out.append(path)
    return sorted(out)


def read(
    resolution: str = "30_minutely",
    start: pd.Timestamp | str | None = None,
    end: pd.Timestamp | str | None = None,
    ss_ids: Iterable[int] | None = None,
    mask_bad: bool = True,
    root: str | None = None,
    fs=None,
) -> pd.DataFrame:
    """Rows ``(ss_id, datetime_GMT, generation_Wh)`` for ``start <= datetime_GMT <= end``.

    Args:
        resolution: ``30_minutely`` (preferred; cumulative-meter energy) or ``5_minutely``
            (instantaneous readings, noisy, ~1,300 systems).
        start: First period end, UTC. None for the start of the dataset.
        end: Last period end, inclusive, UTC. None for the end of the dataset.
        ss_ids: Sheffield Solar system ids to keep; None for all systems.
        mask_bad: Drop the ``bad_data.csv`` periods.
        root: Local directory laid out like the Hub repo, in place of the Hub (tests, or a
            copy the caller already holds).
        fs: Filesystem override; defaults to the Hub with the caller's credential.

    Returns:
        A frame with ``datetime_GMT`` as tz-naive UTC and ``generation_Wh`` float32, sorted by
        system then time. Empty when nothing matches.
    """
    import pyarrow as pa
    import pyarrow.dataset as pads

    fs, root = _resolve(fs, root)
    files = partitions(resolution, start, end, root, fs)
    empty = pd.DataFrame(
        {
            "ss_id": pd.Series(dtype="int32"),
            "datetime_GMT": pd.Series(dtype="datetime64[ns]"),
            "generation_Wh": pd.Series(dtype="float32"),
        }
    )
    if not files:
        return empty
    with _hub_errors():
        dataset = pads.dataset(files, filesystem=_arrow_fs(fs), format="parquet")
        zone = dataset.schema.field("datetime_GMT").type.tz
        kind = pa.timestamp("ns", tz=zone)

        def stamp(value):
            utc = _utc(value)
            return pa.scalar(utc if zone else utc.tz_localize(None), kind)

        field = pads.field("datetime_GMT")
        conditions = []
        if start is not None:
            conditions.append(field >= stamp(start))
        if end is not None:
            conditions.append(field <= stamp(end))
        if ss_ids is not None:
            ids = sorted({int(i) for i in ss_ids})
            conditions.append(pads.field("ss_id").isin(pa.array(ids, pa.int32())))
        expr = None
        for condition in conditions:
            expr = condition if expr is None else expr & condition
        table = dataset.to_table(columns=COLUMNS, filter=expr)
    frame = table.to_pandas()
    if frame.empty:
        return empty
    if frame["datetime_GMT"].dt.tz is not None:
        frame["datetime_GMT"] = frame["datetime_GMT"].dt.tz_convert("UTC").dt.tz_localize(None)
    frame["generation_Wh"] = frame["generation_Wh"].astype("float32")
    frame = frame.sort_values(["ss_id", "datetime_GMT"]).reset_index(drop=True)
    if mask_bad:
        frame = apply_bad_data(frame, bad_data(root, fs))
    return frame


def _utc(value) -> pd.Timestamp:
    stamp = pd.Timestamp(value)
    return stamp.tz_localize("UTC") if stamp.tzinfo is None else stamp.tz_convert("UTC")


def _arrow_fs(fs):
    import pyarrow.fs as pafs

    if isinstance(fs, pafs.FileSystem):
        return fs
    return pafs.PyFileSystem(pafs.FSSpecHandler(fs))


def to_dataset(
    frame: pd.DataFrame,
    meta: pd.DataFrame | None = None,
    *,
    resolution: str,
) -> xr.Dataset:
    """Dense ``(time, ss_id)`` dataset from :func:`read` rows, with licence and citation attrs.

    ``generation_Wh`` is the energy in the period ending at ``time``; for 30-minute data
    ``power_W`` is the mean power over it. For 5-minute data ``power_W`` is ``Wh * 12`` as the
    card gives, but those readings are instantaneous and noisy, so it is not a period mean.
    Missing readings are NaN; duplicate ``(ss_id, time)`` rows keep the last. With ``meta``
    (from :func:`metadata`), the system location, orientation, tilt and ``kWp`` are
    coordinates on ``ss_id``.

    Args:
        frame: Rows from :func:`read`.
        meta: Optional :func:`metadata` table.
        resolution: ``30_minutely`` or ``5_minutely``; required, and checked against the
            smallest time step in ``frame``.

    Raises:
        ValueError: when ``resolution`` is unknown or disagrees with the data spacing.
    """
    if resolution not in RESOLUTIONS:
        raise ValueError(f"resolution must be one of {sorted(RESOLUTIONS)}, got {resolution!r}")
    frame = frame.drop_duplicates(["ss_id", "datetime_GMT"], keep="last")
    times = np.sort(frame["datetime_GMT"].unique())
    if len(times) > 1:
        step = int(np.diff(times).min() / np.timedelta64(1, "m"))
        if step != RESOLUTIONS[resolution]:
            raise ValueError(f"data spacing is {step} min but resolution is {resolution!r}")
    instantaneous = resolution == "5_minutely"
    wide = frame.pivot(index="datetime_GMT", columns="ss_id", values="generation_Wh").sort_index()
    wide = wide.sort_index(axis=1).astype("float32")
    energy = wide.to_numpy()
    out = xr.Dataset(
        {
            "generation_Wh": (
                ("time", "ss_id"),
                energy,
                {
                    "long_name": "AC energy generated in the period ending at time",
                    "units": "Wh",
                    **(
                        {}
                        if instantaneous
                        else {"cell_methods": "time: sum (interval: end of period)"}
                    ),
                },
            ),
            "power_W": (
                ("time", "ss_id"),
                energy * np.float32(POWER_FACTOR[resolution]),
                {
                    "long_name": (
                        "AC power, generation_Wh scaled by 12 (5-minute)"
                        if instantaneous
                        else "mean AC power over the period ending at time"
                    ),
                    "units": "W",
                    **({"comment": FIVE_MIN_CAVEAT} if instantaneous else {}),
                },
            ),
        },
        coords={
            "time": ("time", wide.index.to_numpy().astype("datetime64[ns]")),
            "ss_id": ("ss_id", wide.columns.to_numpy().astype("int32")),
        },
        attrs={
            "title": "UK domestic PV generation (Sheffield Solar), Open Climate Fix uk_pv",
            "source": SOURCE_URL,
            "license": LICENSE,
            "citation": CITATION,
            "attribution": CITATION,
            "time_zone": "UTC (datetime_GMT)",
            "time_convention": "timestamps mark the end of the averaging/accumulation period",
            "temporal_resolution_minutes": RESOLUTIONS[resolution],
            "privacy": "off",
            "privacy_note": "per-system series keyed by ss_id (anonymised at source)",
            **({"caveat": FIVE_MIN_CAVEAT} if instantaneous else {}),
        },
    )
    out["time"].attrs["standard_name"] = "time"
    if meta is not None:
        info = meta.reindex(out["ss_id"].to_numpy())
        for column, name, units in (
            ("latitude_rounded", "latitude", "degrees_north"),
            ("longitude_rounded", "longitude", "degrees_east"),
            ("orientation", "orientation", "degree"),
            ("tilt", "tilt", "degree"),
            ("kWp", "kWp", "kW"),
        ):
            out = out.assign_coords({name: ("ss_id", info[column].to_numpy(), {"units": units})})
    return out


def drop_implausible(
    frame: pd.DataFrame, meta: pd.DataFrame, max_wh_per_kwp: float = 750.0
) -> pd.DataFrame:
    """Opt-in cleaning from the card: drop negative values and rows above ``kWp * max_wh_per_kwp``.

    Meant for 30-minute rows (the card's 750 is for that series). Systems missing from
    ``meta`` have no cap, so only their negative values are dropped. NaN rows are kept.
    Not applied by :func:`read`.
    """
    cap = frame["ss_id"].map(meta["kWp"]) * max_wh_per_kwp
    keep = ~(frame["generation_Wh"] < 0) & ~(frame["generation_Wh"] > cap)
    return frame[keep].reset_index(drop=True)


#: Hard floor on the number of reporting systems behind any published aggregate value.
MIN_SYSTEMS_FLOOR = 20


def aggregate(
    frame: pd.DataFrame,
    meta: pd.DataFrame,
    *,
    resolution: str = "30_minutely",
    cell_degrees: float = 1.0,
    min_systems: int = MIN_SYSTEMS_FLOOR,
    clean: bool = True,
    privacy: bool = True,
) -> xr.Dataset:
    """Capacity-normalised yield per grid cell, published only where enough systems report.

    Systems are grouped by the ``cell_degrees`` cell that contains their rounded location
    (integer cell index ``floor(coordinate / cell_degrees)``). For each ``(time, cell)`` the
    output is ``yield_Wh_per_kWp``: summed energy over summed ``kWp`` of the distinct systems
    that reported at that time. The value is set to NaN where fewer than ``min_systems``
    distinct systems reported at that time, and cells with no remaining valid time are
    dropped. Only that one variable is published: system counts, summed energy and summed
    capacity are not, because their changes over time would reveal single systems joining or
    leaving. The output has no system identifiers, and its cell coordinates are cell
    lower-left corners, not system positions. Re-identification is not otherwise ruled out;
    the guarantee is the per-time minimum number of reporting systems behind each value.

    With ``privacy=False`` (explicit opt-out; the default stays private) ``min_systems`` may be
    any value from 1, and ``n_systems``, ``capacity_kWp`` and the summed ``generation_Wh`` are
    also output. Every output then carries the attribute ``privacy="off"`` (``"on"`` otherwise),
    so it is labelled. The source dataset is already anonymised and CC BY 4.0, so privacy-off
    outputs may be stored like any other output; they still contain no system identifiers.

    Args:
        frame: Rows from :func:`read`.
        meta: :func:`metadata` table, indexed by ``ss_id``.
        resolution: ``30_minutely`` or ``5_minutely``.
        cell_degrees: Cell size in degrees (any positive value).
        min_systems: Minimum distinct reporting systems per ``(time, cell)``; at least
            :data:`MIN_SYSTEMS_FLOOR`, or at least 1 when ``privacy`` is False.
        clean: Apply :func:`drop_implausible` to the rows first (default). Rows of systems
            missing from ``meta`` or with ``kWp <= 0``, NaN values and duplicates are always
            dropped.
        privacy: Keyword-only. False lifts the floor and adds the count, capacity and energy
            variables; the output is labelled ``privacy="off"``.

    Raises:
        ValueError: on an unknown resolution, non-positive ``cell_degrees`` or
            ``min_systems`` below the floor (below 1 with ``privacy=False``).
    """
    if resolution not in RESOLUTIONS:
        raise ValueError(f"resolution must be one of {sorted(RESOLUTIONS)}, got {resolution!r}")
    if not cell_degrees > 0:
        raise ValueError("cell_degrees must be positive")
    floor = MIN_SYSTEMS_FLOOR if privacy else 1
    if min_systems < floor:
        raise ValueError(f"min_systems must be at least {floor}, got {min_systems}")
    if not privacy:
        logger.info(f"uk_pv.aggregate: privacy off, min_systems={min_systems}")
    info = meta[["latitude_rounded", "longitude_rounded", "kWp"]].dropna()
    info = info[info["kWp"] > 0]
    work = frame.drop_duplicates(["ss_id", "datetime_GMT"], keep="last")
    work = work[work["generation_Wh"].notna()]
    if clean:
        work = drop_implausible(work, meta)
    work = work[work["ss_id"].isin(info.index)]
    ilat = np.floor(info["latitude_rounded"] / cell_degrees).astype("int64")
    ilon = np.floor(info["longitude_rounded"] / cell_degrees).astype("int64")
    work = work.assign(
        ilat=work["ss_id"].map(ilat),
        ilon=work["ss_id"].map(ilon),
        kWp=work["ss_id"].map(info["kWp"]),
    )
    grouped = work.groupby(["datetime_GMT", "ilat", "ilon"]).agg(
        energy=("generation_Wh", "sum"), capacity=("kWp", "sum"), n=("ss_id", "size")
    )
    grouped = grouped[grouped["n"] >= min_systems]
    yield_series = grouped["energy"] / grouped["capacity"]
    wide = yield_series.unstack(["ilat", "ilon"]).sort_index()
    wide = wide.sort_index(axis=1)
    cells = list(wide.columns)
    shape = (len(wide), len(cells))
    data_vars = {
        "yield_Wh_per_kWp": (
            ("time", "cell"),
            wide.to_numpy("float64").reshape(shape),
            {
                "units": "Wh kW-1",
                "long_name": "energy per installed kWp over the period ending at time",
            },
        )
    }
    if not privacy:
        for column, name, units, dtype in (
            ("n", "n_systems", "1", "float64"),
            ("capacity", "capacity_kWp", "kW", "float64"),
            ("energy", "generation_Wh", "Wh", "float64"),
        ):
            values = grouped[column].unstack(["ilat", "ilon"]).reindex(index=wide.index)
            values = values.reindex(columns=wide.columns)
            data_vars[name] = (
                ("time", "cell"),
                values.to_numpy(dtype).reshape(shape),
                {"units": units},
            )
    out = xr.Dataset(
        data_vars,
        coords={
            "time": ("time", wide.index.to_numpy().astype("datetime64[ns]")),
            "cell_lat": ("cell", np.array([c[0] * cell_degrees for c in cells], "float64")),
            "cell_lon": ("cell", np.array([c[1] * cell_degrees for c in cells], "float64")),
        },
        attrs={
            "title": "UK domestic PV generation, capacity-normalised yield by grid cell",
            "source": SOURCE_URL,
            "license": LICENSE,
            "citation": CITATION,
            "attribution": CITATION,
            "time_zone": "UTC (datetime_GMT)",
            "time_convention": "timestamps mark the end of the accumulation period",
            "temporal_resolution_minutes": RESOLUTIONS[resolution],
            "cell_degrees": cell_degrees,
            "min_systems_per_cell_and_time": min_systems,
            "privacy": "on" if privacy else "off",
            "privacy_note": (
                "no system identifiers or locations; values are NaN unless at least "
                "min_systems_per_cell_and_time distinct systems reported"
                if privacy
                else "privacy off: count, capacity and energy are included and "
                "min_systems_per_cell_and_time may be below 20; no system identifiers"
            ),
        },
    )
    out["cell_lat"].attrs["units"] = "degrees_north"
    out["cell_lon"].attrs["units"] = "degrees_east"
    return out
