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

Attribution: Open Climate Fix, "uk_pv", Hugging Face, doi:10.57967/hf/0878, made possible by
Sheffield Solar. CC BY 4.0, https://creativecommons.org/licenses/by/4.0/.

    from planetary_datasets.providers.observations import uk_pv
    df = uk_pv.read("30_minutely", "2020-06-01", "2020-06-08", ss_ids=[2405])
    ds = uk_pv.to_dataset(df, uk_pv.metadata())
"""

from __future__ import annotations

import io
import re
from typing import Iterable

import numpy as np
import pandas as pd
import xarray as xr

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
COLUMNS = ["ss_id", "datetime_GMT", "generation_Wh"]
_PARTITION = re.compile(r"year=(\d{4})/month=(\d{1,2})/")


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
    """Drop rows of ``frame`` (``ss_id``, tz-naive ``datetime_GMT``) inside any bad period."""
    if frame.empty or bad.empty:
        return frame
    drop = np.zeros(len(frame), dtype=bool)
    for period in bad.itertuples(index=False):
        hit = (frame["ss_id"] == period.ss_id) & (frame["datetime_GMT"] >= period.start)
        if not pd.isna(period.end):
            hit &= frame["datetime_GMT"] <= period.end
        drop |= hit.to_numpy()
    return frame[~drop].reset_index(drop=True)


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
    if hasattr(fs, "find"):
        listed = fs.find(f"{root}/{resolution}")
    else:
        import pyarrow.fs as pafs

        listed = [
            i.path
            for i in fs.get_file_info(pafs.FileSelector(f"{root}/{resolution}", recursive=True))
            if i.is_file
        ]
    first = pd.Timestamp(start).to_period("M") if start is not None else None
    last = pd.Timestamp(end).to_period("M") if end is not None else None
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
    expr = None

    def both(left, right):
        return right if left is None else left & right

    field = pads.field("datetime_GMT")
    if start is not None:
        expr = both(expr, field >= pa.scalar(_utc(start), pa.timestamp("ns", tz="UTC")))
    if end is not None:
        expr = both(expr, field <= pa.scalar(_utc(end), pa.timestamp("ns", tz="UTC")))
    ids = None if ss_ids is None else sorted({int(i) for i in ss_ids})
    if ids is not None:
        expr = both(expr, pads.field("ss_id").isin(pa.array(ids, pa.int32())))
    table = pads.dataset(files, filesystem=_arrow_fs(fs), format="parquet").to_table(
        columns=COLUMNS, filter=expr
    )
    frame = table.to_pandas()
    if frame.empty:
        return empty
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
    resolution: str = "30_minutely",
) -> xr.Dataset:
    """Dense ``(time, ss_id)`` dataset from :func:`read` rows, with licence and citation attrs.

    ``generation_Wh`` is the energy in the period ending at ``time``; ``power_W`` is the mean
    power over it. Missing readings are NaN. With ``meta`` (from :func:`metadata`), the
    system location, orientation, tilt and ``kWp`` are coordinates on ``ss_id``.
    """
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
                    "cell_methods": "time: sum (interval: end of period)",
                },
            ),
            "power_W": (
                ("time", "ss_id"),
                energy * np.float32(POWER_FACTOR[resolution]),
                {
                    "long_name": "mean AC power over the period ending at time",
                    "units": "W",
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
