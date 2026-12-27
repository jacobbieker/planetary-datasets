"""Read CloudSEN12+ cloud and cloud-shadow labels in place from the Hugging Face TACO files.

CloudSEN12+ (Aybar et al., 50,247 expert-labelled Sentinel-2 patches in the ``l2a`` mode,
509 x 509 or 2000 x 2000 pixels at 10 m, padded to 512 / 2048) is published as
cloud-native TACO files (``tacofoundation/cloudsen12`` on Hugging Face, ``cloudsen12-l1c``, ``cloudsen12-l2a`` and
``cloudsen12-extra``), with HTTP range reads into ~20 GB part files. The metadata table loads
in seconds and each patch is then read with a ranged ``/vsisubfile`` request, so the data are
read where they are and nothing is copied. They are not on Source Cooperative.

The files are TACO v1 (``.part.taco``), which only ``tacoreader`` below 1.0 reads
(``pip install "tacoreader<1.0"``; version 2 refuses them). It is imported on first use.

Labels (``target``): 0 clear, 1 thick cloud, 2 thin cloud, 3 cloud shadow.

Licence: CC0 1.0 (public domain). Citation: Aybar, C. et al., CloudSEN12+: The largest
dataset of expert-labeled pixels for cloud and cloud shadow detection in Sentinel-2, Data in
Brief, 2024, https://doi.org/10.1016/j.dib.2024.110852; https://cloudsen12.github.io/.
"""

from __future__ import annotations

import functools
from typing import Any, Sequence

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.common.download import with_retries

DATASET = "tacofoundation:cloudsen12-{mode}"
MODES = ("l1c", "l2a", "extra")
LABEL_CLASSES = {0: "clear", 1: "thick cloud", 2: "thin cloud", 3: "cloud shadow"}
LABEL_TYPES = ("high", "scribble", "nolabel")
ATTEMPTS = 4
BACKOFF = 2.0
LICENSE = "CC0 1.0 (public domain)"
CITATION = (
    "Aybar, C. et al., CloudSEN12+: The largest dataset of expert-labeled pixels for cloud and "
    "cloud shadow detection in Sentinel-2, Data in Brief, 2024, "
    "https://doi.org/10.1016/j.dib.2024.110852; https://cloudsen12.github.io/"
)
_NEEDS_TACOREADER = (
    "CloudSEN12+ is stored as TACO v1 files; install the reader with "
    "`pip install 'tacoreader<1.0'` (tacoreader 2 cannot read them)"
)


def _tacoreader():
    try:
        import tacoreader
    except ImportError as exc:  # pragma: no cover - exercised through a stub in tests
        raise ImportError(_NEEDS_TACOREADER) from exc
    return tacoreader


def _retry(attempt, what: str):
    """Retry ``attempt`` on network errors (``OSError``); raise anything else at once."""
    fatal: list[BaseException] = []

    def is_permanent(exc: BaseException) -> bool:
        if isinstance(exc, OSError):
            return False
        fatal.append(exc)
        return True

    result = with_retries(
        attempt, what, retries=ATTEMPTS, backoff=BACKOFF, is_permanent=is_permanent
    )
    if fatal:
        raise fatal[0]
    return result


@functools.lru_cache(maxsize=4)
def _load_table(mode: str):
    """The TACO metadata table of one mode, loaded once per process."""
    reader = _tacoreader()
    name = DATASET.format(mode=mode)
    return _retry(lambda: reader.load(name), name)


def _centroid(text: str) -> tuple[float, float]:
    """``(lon, lat)`` of a ``POINT (lon lat)`` string."""
    lon, lat = text.removeprefix("POINT (").removesuffix(")").split()
    return float(lon), float(lat)


def cloudsen12_index(
    mode: str = "l2a",
    *,
    bbox: Sequence[float] | None = None,
    start: str | pd.Timestamp | None = None,
    end: str | pd.Timestamp | None = None,
    label_type: Sequence[str] | None = ("high",),
    split: str | None = None,
    taco: Any = None,
) -> pd.DataFrame:
    """The patches of CloudSEN12+ matching the filters, from the metadata alone.

    Args:
        mode: ``"l2a"`` or ``"l1c"`` (patches with the image of that level) or ``"extra"``.
        bbox: ``(west, south, east, north)`` in degrees, on the patch centroid.
        start: Earliest acquisition time.
        end: Latest acquisition time.
        label_type: Keep ``high`` (full expert labels), ``scribble`` and/or ``nolabel``;
            ``None`` keeps all.
        split: ``train``, ``validation`` or ``test``.
        taco: A loaded TACO table, for tests; default loads it from Hugging Face.

    Returns:
        One row per patch: ``id``, ``roi_id``, ``lon``, ``lat``, ``time``, ``crs``, ``split``,
        ``label_type``, ``s2_id``, the cloud/shadow/clear percentages and ``position``, the
        row to pass to :func:`read_patch`.
    """
    if mode not in MODES:
        raise ValueError(f"mode must be one of {MODES}, not {mode!r}")
    table = taco if taco is not None else _load_table(mode)
    centroids = [_centroid(text) for text in table["stac:centroid"]]
    index = pd.DataFrame(
        {
            "id": table["tortilla:id"].to_numpy(),
            "mode": mode,
            "roi_id": table["roi_id"].to_numpy(),
            "lon": [c[0] for c in centroids],
            "lat": [c[1] for c in centroids],
            "time": pd.to_datetime(table["stac:time_start"].to_numpy(), unit="s"),
            "crs": table["stac:crs"].to_numpy(),
            "split": table["tortilla:data_split"].to_numpy(),
            "label_type": table["label_type"].to_numpy(),
            "s2_id": table["s2_id"].to_numpy(),
            "thick_percentage": table["thick_percentage"].to_numpy(),
            "thin_percentage": table["thin_percentage"].to_numpy(),
            "cloud_shadow_percentage": table["cloud_shadow_percentage"].to_numpy(),
            "clear_percentage": table["clear_percentage"].to_numpy(),
            "position": np.arange(len(table)),
        }
    )
    keep = pd.Series(True, index=index.index)
    if bbox is not None:
        west, south, east, north = bbox
        keep &= index.lon.between(west, east) & index.lat.between(south, north)
    if start is not None:
        keep &= index.time >= pd.Timestamp(start)
    if end is not None:
        keep &= index.time <= pd.Timestamp(end)
    if label_type is not None:
        keep &= index.label_type.isin(list(label_type))
    if split is not None:
        keep &= index.split == split
    logger.info(f"cloudsen12: {int(keep.sum())} of {len(index)} patches match")
    out = index[keep].reset_index(drop=True)
    out.attrs.update({"license": LICENSE, "citation": CITATION, "mode": mode})
    return out


def _read_tif(path: str):
    import rasterio

    with rasterio.open(path) as src:
        return src.read(), src.transform, src.crs, list(src.descriptions)


def read_patch(
    patch: int | pd.Series | dict,
    *,
    mode: str = "l2a",
    image: bool = False,
    taco: Any = None,
) -> xr.Dataset:
    """One patch: its cloud/shadow ``label`` (and optionally the Sentinel-2 ``image``).

    Args:
        patch: A row of :func:`cloudsen12_index` (its ``mode`` and ``id`` are checked against
            the table, so a row from another mode is refused), or just its ``position``
            together with ``mode``.
        mode: The mode the position belongs to; ignored when ``patch`` is a row.
        image: Also read the Sentinel-2 image (14 bands) of the patch.
        taco: A loaded TACO table, for tests; the real table is loaded once per process.

    Returns:
        A dataset with ``y`` and ``x`` (projected metres), ``label`` (uint8 classes in
        :data:`LABEL_CLASSES`) and, if asked, ``image`` (band, y, x) in the patch's CRS.

    Raises:
        ValueError: For an unknown mode, or a row whose id is not at its position in the
            table of its mode.
    """
    expected_id = None
    if isinstance(patch, (int, np.integer)):
        position = int(patch)
    else:
        position, mode, expected_id = int(patch["position"]), patch["mode"], patch["id"]
    if mode not in MODES:
        raise ValueError(f"mode must be one of {MODES}, not {mode!r}")
    if taco is None:
        taco = _load_table(mode)
    if not 0 <= position < len(taco):
        raise ValueError(f"position {position} is outside the {mode} table of {len(taco)} patches")
    patch_id = str(taco.iloc[position]["tortilla:id"])
    if expected_id is not None and patch_id != expected_id:
        raise ValueError(
            f"row {expected_id!r} is not at position {position} of the {mode} table "
            f"({patch_id!r}); the index was made with another mode or table version"
        )
    files = _retry(lambda: taco.read(position), f"patch {position}")
    names = list(files["tortilla:id"])
    image_name = next((n for n in names if n.startswith("s2")), None)

    def read(name: str):
        path = files.read(names.index(name))
        return _retry(lambda: _read_tif(path), str(path))

    label, transform, crs, _ = read("target")
    height, width = label.shape[-2:]
    xs = transform.c + transform.a * (np.arange(width) + 0.5)
    ys = transform.f + transform.e * (np.arange(height) + 0.5)
    ds = xr.Dataset({"label": (("y", "x"), label[0].astype("uint8"))}, coords={"y": ys, "x": xs})
    if image:
        if image_name is None:
            raise LookupError("this mode carries no Sentinel-2 image")
        data, _, _, _ = read(image_name)
        ds["image"] = (("band", "y", "x"), data)
    ds["label"].attrs.update(
        {
            "flag_values": list(LABEL_CLASSES),
            "flag_meanings": " ".join(m.replace(" ", "_") for m in LABEL_CLASSES.values()),
        }
    )
    ds = ds.assign_coords(spatial_ref=0)
    ds["spatial_ref"].attrs["crs_wkt"] = crs.to_wkt()
    ds.attrs.update(
        {
            "title": "CloudSEN12+ patch",
            "source": "https://huggingface.co/datasets/tacofoundation/cloudsen12",
            "license": LICENSE,
            "citation": CITATION,
            "patch_id": patch_id,
        }
    )
    return ds


__all__ = ["cloudsen12_index", "read_patch", "LABEL_CLASSES"]
