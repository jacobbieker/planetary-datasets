"""Cloudnet cloud-classification profiles, reduced to hourly per-site profiles.

Cloudnet (ACTRIS Cloud Remote Sensing, CLU) publishes per-day NetCDF products for
its sites. The ``classification`` product labels every 30 s profile/height cell with a
target class (clear, droplets, drizzle/rain, ice, melting ice, aerosol, insects, ...).
The full product is ~170 kB/day/site and is not kept here; instead each site-hour is
reduced to the fraction of profiles in each class per 250 m height-above-ground bin,
with the file's identity (uuid, handle PID, checksum, version) kept on every row so the
store doubles as an index of the source files.

Access. The Cloudnet API (:data:`API`) is open: ``files`` lists products, ``download``
returns one file; no key is needed. Only sites whose type includes ``cloudnet`` are read
(ARM, campaign and weather-radar sites are skipped), only files whose ``errorLevel`` is
not ``error``, and only the latest version of each site-day (what the listing returns).

Licence. Cloudnet data are CC BY 4.0 (https://docs.cloudnet.fmi.fi/, "License": "Cloudnet data is
licensed under a Creative Commons Attribution 4.0 international licence"; the files carry no
``license`` attribute). Cite the ACTRIS Cloud Remote Sensing Unit and the
file's PID.

Layout. One flat ``time`` dimension (UTC hour start; sites share timestamps), with
``height`` (250 m bins of height above ground) and ``target_class`` (0..10) dimensions.
Partitions are calendar months; a month is skipped when the store already holds any of its
rows, so re-running is safe.
"""

from __future__ import annotations

import json
import pathlib
from typing import Dict, List

import numpy as np
import pandas as pd
import requests
import xarray as xr
from loguru import logger

from planetary_datasets.common.download import download_one
from planetary_datasets.providers.observations._points import (
    STRING_WIDTH,
    PointObservationProvider,
    naive_utc,
)

API = "https://cloudnet.fmi.fi/api"
STORE_PREFIX = "bkr/obs/cloudnet.icechunk"
#: First month with classification products in the archive.
FIRST_MONTH = "2004-10-01"
PRODUCT = "classification"
LICENSE = "CC BY 4.0"
LICENSE_URL = "https://creativecommons.org/licenses/by/4.0/"
#: Height-above-ground bins: 250 m, to 15 km.
BIN_M = 250.0
N_BINS = 60
N_CLASSES = 11
#: Classes counted as cloud (droplets, drizzle + droplets, ice, ice + droplets, melting,
#: melting + droplets); drizzle/rain alone (2), aerosol (8, 10) and insects (9) are not.
CLOUD_CLASSES = (1, 3, 4, 5, 6, 7)
HTTP_HEADERS = {"User-Agent": "planetary-datasets (cloudnet)"}

CLASS_NAMES = [
    "clear sky",
    "cloud liquid droplets only",
    "drizzle or rain",
    "drizzle or rain coexisting with cloud liquid droplets",
    "ice particles",
    "ice coexisting with supercooled liquid droplets",
    "melting ice particles",
    "melting ice particles coexisting with cloud liquid droplets",
    "aerosol particles, no cloud or precipitation",
    "insects, no cloud or precipitation",
    "aerosol coexisting with insects, no cloud or precipitation",
]


def list_sites(session=requests) -> Dict[str, dict]:
    """Sites of type ``cloudnet``, by id."""
    resp = session.get(f"{API}/sites", headers=HTTP_HEADERS, timeout=60)
    resp.raise_for_status()
    return {s["id"]: s for s in resp.json() if "cloudnet" in (s.get("type") or [])}


def month_files(month: pd.Timestamp, session=requests) -> List[dict]:
    """Classification files of cloudnet sites measured in ``month`` (error-free only)."""
    start = naive_utc(month).normalize().replace(day=1)
    end = start + pd.offsets.MonthEnd(0)
    resp = session.get(
        f"{API}/files",
        params={
            "product": PRODUCT,
            "dateFrom": f"{start:%Y-%m-%d}",
            "dateTo": f"{end:%Y-%m-%d}",
        },
        headers=HTTP_HEADERS,
        timeout=120,
    )
    resp.raise_for_status()
    sites = list_sites(session)
    out = [
        f
        for f in resp.json()
        if f["site"]["id"] in sites
        and f.get("errorLevel") != "error"
        and not f.get("tombstoneReason")
    ]
    return sorted(out, key=lambda f: (f["measurementDate"], f["site"]["id"]))


def _str(values: list, width: int = STRING_WIDTH) -> np.ndarray:
    return np.array([str(v or "")[:width] for v in values], dtype=f"<U{width}")


def hourly_profile(ds: xr.Dataset, altitude: float, day: pd.Timestamp) -> dict | None:
    """Reduce one classification file to 24 hourly rows (hours without profiles dropped).

    Returns a dict with ``hour`` (datetime64 array), ``class_fraction`` ``(hour, class,
    height)`` in percent (uint8), ``cloud_fraction`` ``(hour)`` in percent of profiles
    with any cloud cell, ``cloud_base`` ``(hour)`` the median lowest-cloud height above
    ground in m (NaN without cloud) and ``n_profiles`` ``(hour)``.
    """
    cls = np.asarray(ds["target_classification"].values, dtype="float64")
    if cls.ndim != 2 or cls.shape[0] == 0:
        return None
    hrs = np.asarray(ds["time"].values, dtype="float64")  # decimal hours UTC
    height = np.asarray(ds["height"].values, dtype="float64") - altitude
    hour = np.floor(hrs).astype(int)
    bins = np.floor(height / BIN_M).astype(int)
    keep = (bins >= 0) & (bins < N_BINS)
    cls_ok = np.isfinite(cls)
    valid = np.where(cls_ok, cls, -1).astype(int)
    is_cloud = np.isin(valid, CLOUD_CLASSES)
    hours = sorted({h for h in hour if 0 <= h < 24})
    if not hours:
        return None
    frac = np.zeros((len(hours), N_CLASSES, N_BINS), dtype="uint8")
    cf = np.full(len(hours), np.nan, dtype="float32")
    base = np.full(len(hours), np.nan, dtype="float32")
    npro = np.zeros(len(hours), dtype="int32")
    for i, h in enumerate(hours):
        rows = hour == h
        n = int(rows.sum())
        npro[i] = n
        sub = valid[rows][:, keep]
        sub_b = bins[keep]
        counts = np.bincount(sub_b, minlength=N_BINS) * float(n)
        for c in range(N_CLASSES):
            per_bin = np.bincount(sub_b, weights=(sub == c).sum(axis=0), minlength=N_BINS)
            with np.errstate(invalid="ignore", divide="ignore"):
                f = np.where(counts > 0, per_bin / counts, 0.0)
            frac[i, c] = np.round(100 * f).astype("uint8")
        cloudy = is_cloud[rows]
        cf[i] = 100.0 * cloudy.any(axis=1).mean()
        hgt = np.where(cloudy, height[None, :], np.inf).min(axis=1)
        hgt = hgt[np.isfinite(hgt)]
        if hgt.size:
            base[i] = np.median(hgt)
    stamps = np.datetime64(f"{day:%Y-%m-%d}", "ns") + np.array(hours, dtype="timedelta64[h]")
    return {
        "hour": stamps,
        "class_fraction": frac,
        "cloud_fraction": cf,
        "cloud_base": base,
        "n_profiles": npro,
    }


def month_table(rows: List[dict]) -> xr.Dataset:
    """Concatenate per-file reductions (each with its ``meta``) along ``time``."""
    parts = []
    for r in rows:
        n = len(r["hour"])
        m = r["meta"]
        parts.append(
            dict(
                time=r["hour"],
                site_id=[m["site"]["id"]] * n,
                latitude=[m["site"]["latitude"]] * n,
                longitude=[m["site"]["longitude"]] * n,
                altitude=[m["site"]["altitude"]] * n,
                file_uuid=[m["uuid"]] * n,
                file_pid=[m.get("pid")] * n,
                file_checksum=[m.get("checksum")] * n,
                file_version=[m.get("version")] * n,
                class_fraction=r["class_fraction"],
                cloud_fraction=r["cloud_fraction"],
                cloud_base=r["cloud_base"],
                n_profiles=r["n_profiles"],
            )
        )
    cat = lambda k: np.concatenate([np.asarray(p[k]) for p in parts])  # noqa: E731
    order = np.argsort(cat("time"), kind="stable")
    take = lambda k: cat(k)[order]  # noqa: E731
    ds = xr.Dataset(
        {
            "site_id": ("time", _str(take("site_id").tolist(), 32)),
            "latitude": ("time", take("latitude").astype("float32")),
            "longitude": ("time", take("longitude").astype("float32")),
            "altitude": ("time", take("altitude").astype("float32")),
            "file_uuid": ("time", _str(take("file_uuid").tolist(), 36)),
            "file_pid": ("time", _str(take("file_pid").tolist())),
            "file_checksum": ("time", _str(take("file_checksum").tolist())),
            "file_version": ("time", _str(take("file_version").tolist(), 32)),
            "class_fraction": (("time", "target_class", "height"), take("class_fraction")),
            "cloud_fraction": ("time", take("cloud_fraction")),
            "cloud_base": ("time", take("cloud_base")),
            "n_profiles": ("time", take("n_profiles")),
        },
        coords={
            "time": take("time").astype("datetime64[ns]"),
            "target_class": np.arange(N_CLASSES, dtype="int8"),
            "height": (np.arange(N_BINS) + 0.5) * BIN_M,
        },
    )
    ds["height"].attrs = {"units": "m", "long_name": "bin centre, height above ground"}
    ds["class_fraction"].attrs = {
        "units": "percent",
        "long_name": "share of the hour's profiles in each target class per height bin",
        "class_names": "; ".join(f"{i}={n}" for i, n in enumerate(CLASS_NAMES)),
    }
    ds["cloud_fraction"].attrs = {
        "units": "percent",
        "long_name": f"share of profiles with any cloud cell (classes {CLOUD_CLASSES})",
    }
    ds["cloud_base"].attrs = {"units": "m", "long_name": "median lowest cloud height above ground"}
    ds["altitude"].attrs = {"units": "m", "long_name": "site altitude above sea level"}
    ds["file_pid"].attrs = {"long_name": "handle PID of the source Cloudnet file"}
    ds.attrs.update(
        title="Cloudnet classification, hourly per-site profiles",
        source="Cloudnet / ACTRIS Cloud Remote Sensing Unit (CLU)",
        source_url="https://cloudnet.fmi.fi",
        license=LICENSE,
        license_url=LICENSE_URL,
        license_source="https://docs.cloudnet.fmi.fi/ (License section), accessed 2026-12-22",
        attribution=(
            "Cloudnet data from the ACTRIS Cloud Remote Sensing Unit (CLU), CC BY 4.0; "
            "cite the file PIDs in file_pid."
        ),
    )
    return ds


class CloudnetProvider(PointObservationProvider):
    """One month of Cloudnet classification files reduced to hourly site profiles."""

    name = "cloudnet"
    append_dim = "time"
    partition_freq = "MS"
    store_prefix = STORE_PREFIX
    workers = 2

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The month's classification files, downloaded with their listing entries."""
        month = naive_utc(it).normalize().replace(day=1)
        temp_dir = pathlib.Path(temp_dir or self.config.data_dir / "cloudnet")
        temp_dir.mkdir(parents=True, exist_ok=True)
        files = month_files(month)
        logger.info(f"{self.name}: {len(files)} file(s) listed for {month:%Y-%m}")
        paths: List[str] = []
        for f in files:
            dest = temp_dir / f["filename"]
            got = download_one(
                f["downloadUrl"], dest, retries=5, backoff=5.0, overwrite=True, timeout=300
            )
            if got is None:
                raise RuntimeError(f"{self.name}: could not download {f['downloadUrl']}")
            (temp_dir / (f["filename"] + ".json")).write_text(json.dumps(f))
            paths.append(str(got))
        return paths

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """The month reduced to hourly per-site profiles."""
        rows = []
        for path in input_files:
            p = pathlib.Path(path)
            meta = json.loads(p.with_name(p.name + ".json").read_text())
            try:
                with xr.open_dataset(p, decode_times=False) as ds:
                    day = pd.Timestamp(meta["measurementDate"])
                    red = hourly_profile(ds, float(meta["site"]["altitude"] or 0.0), day)
            except (OSError, ValueError, KeyError) as exc:
                logger.warning(f"{self.name}: skipped unreadable {p.name}: {exc}")
                continue
            if red:
                red["meta"] = meta
                rows.append(red)
        if not rows:
            return xr.Dataset()
        return month_table(rows)
