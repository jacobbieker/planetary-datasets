"""Normalisers and readers turning the ``bkr/obs/energy`` asset registers into gridding tables.

Each ``normalise_*`` takes the raw table of one store (plain DataFrame / GeoDataFrame, column
names as written by the providers) and returns the standard table of
:data:`planetary_datasets.assets.gridding.ASSET_COLUMNS`, ready for
:func:`planetary_datasets.assets.gridding.installed_capacity`. The ``load_*`` functions read a
store (read-only) and normalise it.

Dates: ``start`` is the commissioning date (a commissioning *year* counts from 1 July of that
year), ``end`` the retirement date. Rows without a position are dropped; rows that are planned
or retired with no date are dropped (their timing is unknown). Counts are in
``df.attrs["dropped"]``.

Licences: ODbL sources (UKPVGeo, OSM power features) are share-alike and load only with
``include_odbl=True``; Global Renewables Watch (ambiguous licence) only with ``include_grw=True``.
"""

from __future__ import annotations

import re
from typing import Mapping, Sequence

import numpy as np
import pandas as pd

from planetary_datasets.assets.gridding import standardise

STORES = {
    "eia860": "bkr/obs/energy/eia860.icechunk",
    "uswtdb": "bkr/obs/energy/uswtdb.icechunk",
    "uspvdb": "bkr/obs/energy/uspvdb.icechunk",
    "mastr_wind": "bkr/obs/energy/mastr_wind.icechunk",
    "mastr_solar": "bkr/obs/energy/mastr_solar.icechunk",
    "mastr_storage": "bkr/obs/energy/mastr_storage.icechunk",
    "uk_repd": "bkr/obs/energy/uk_repd.icechunk",
    "dk_ens_wind": "bkr/obs/energy/dk_ens_wind.icechunk",
    "uk_pv_geo": "bkr/obs/energy/uk_pv_geo.icechunk",
}
ARCHIVES = {
    "global_renewables_watch": "bkr/obs/energy/global_renewables_watch",
    "kruitwagen_pv": "bkr/obs/energy/kruitwagen_pv",
    "osm_power_features": "bkr/obs/energy/osm_power_features",
}
ODBL = ("uk_pv_geo", "osm_power_features")
DEFAULT_SOURCES = (
    "eia860",
    "uswtdb",
    "uspvdb",
    "mastr_wind",
    "mastr_solar",
    "mastr_storage",
    "uk_repd",
    "dk_ens_wind",
    "kruitwagen_pv",
)

#: Assumptions for sources without a capacity (flagged ``capacity_estimated``).
SOLAR_MW_PER_M2 = 4e-5
WIND_MW_PER_TURBINE = 2.5

_TECH_WORDS = (
    ("wind", "wind"),
    ("solar thermal", "csp"),
    ("photovolt", "solar"),
    ("solar", "solar"),
    ("batter", "storage"),
    ("storage", "storage"),
    ("speicher", "storage"),
    ("pumped", "pumped_hydro"),
    ("hydro", "hydro"),
    ("biomass", "biomass"),
)


def technology(text) -> str:
    """Technology slug (``solar``, ``wind``, ``storage``, ...) from a register's free text."""
    low = str(text).lower()
    for word, slug in _TECH_WORDS:
        if word in low:
            return slug
    return re.sub(r"\W+", "_", low).strip("_")


def _year_start(year) -> pd.Series:
    y = pd.to_numeric(year, errors="coerce")
    ok = y.between(1800, 2200)
    out = pd.to_datetime(
        pd.DataFrame({"year": y.where(ok, 1970), "month": 7, "day": 1}), errors="coerce"
    )
    return out.where(ok)


def _finish(frame: pd.DataFrame, source: str, dropped: Mapping[str, int]) -> pd.DataFrame:
    frame = frame.assign(source=source)
    out = standardise(frame)
    keep = out["lon"].notna() & out["lat"].notna() & out["capacity_mw"].notna()
    out.attrs["dropped"] = {**dropped, "no_position_or_capacity": int((~keep).sum())}
    return out[keep].reset_index(drop=True)


def _str(col: pd.Series) -> pd.Series:
    return col.astype(object).where(col.notna(), "").astype(str)


def normalise_eia860(raw: pd.DataFrame, solar_dc: bool = False) -> pd.DataFrame:
    """EIA-860/860M generators (``bkr/obs/energy/eia860``), grouped by plant and technology.

    Args:
        raw: Store table (``time``/``snapshot_date`` = snapshot month).
        solar_dc: Use ``net_capacity_mwdc`` for solar where present instead of AC nameplate.
    """
    status = _str(raw["operational_status"]).str.lower()
    tech = _str(raw["technology_description"]).map(technology)
    cap = raw["capacity_mw"].astype(float)
    if solar_dc and "net_capacity_mwdc" in raw:
        cap = cap.where(
            ~((tech == "solar") & raw["net_capacity_mwdc"].notna()), raw["net_capacity_mwdc"]
        )
    plant = _str(raw["plant_id_eia"].map(lambda v: "" if pd.isna(v) else str(int(v))))
    out = pd.DataFrame(
        {
            "source_id": plant + "/" + _str(raw["generator_id"]),
            "technology": tech,
            "subtype": np.where(
                _str(raw["technology_description"]).str.contains("Offshore"), "offshore", ""
            ),
            "country": "US",
            "capacity_mw": cap,
            "lon": raw["longitude"],
            "lat": raw["latitude"],
            "start": raw["generator_operating_date"],
            "end": raw["generator_retirement_date"],
            "snapshot_date": raw.get("snapshot_date", raw.get("time")),
            "group_id": np.where(plant != "", "eia:" + plant, ""),
            "link_id": np.where(plant != "", "eia:" + plant, ""),
        }
    )
    planned = status.str.contains("propos|plan", regex=True)
    retired_undated = status.str.contains("retired") & raw["generator_retirement_date"].isna()
    out = out[~(planned | retired_undated).to_numpy()]
    return _finish(
        out, "eia860", {"planned_or_undated_retired": int((planned | retired_undated).sum())}
    )


def normalise_uswtdb(raw: pd.DataFrame) -> pd.DataFrame:
    """USWTDB turbines (``bkr/obs/energy/uswtdb``), grouped to projects (EIA plant id when known)."""
    plant = raw["eia_id"].map(lambda v: "" if pd.isna(v) or v < 0 else f"eia:{int(v)}")
    proj = raw["usgs_pr_id"].map(lambda v: "" if pd.isna(v) else f"uswtdb:{int(v)}")
    out = pd.DataFrame(
        {
            "source_id": raw["case_id"].astype("Int64").astype(str),
            "technology": "wind",
            "subtype": np.where(raw["t_offshore"].fillna(0) > 0, "offshore", "onshore"),
            "country": "US",
            "capacity_mw": raw["t_cap"].astype(float) / 1000.0,
            "lon": raw["xlong"],
            "lat": raw["ylat"],
            "start": _year_start(raw["p_year"]),
            "snapshot_date": raw.get("snapshot_date", raw.get("time")),
            "group_id": np.where(plant != "", plant, proj),
            "link_id": plant,
            "hub_height_m": raw["t_hh"],
            "rotor_diameter_m": raw["t_rd"],
        }
    )
    out["group_id"] = out["group_id"].where(out["group_id"] != "", "")
    return _finish(out, "uswtdb", {})


def _tracking(axis: pd.Series) -> pd.Series:
    low = _str(axis).str.lower()
    return pd.Series(
        np.select(
            [low.str.contains("dual"), low.str.contains("single"), low.str.contains("fixed")],
            ["dual", "single", "fixed"],
            "",
        ),
        index=axis.index,
    )


def normalise_uspvdb(raw: pd.DataFrame, dc: bool = False) -> pd.DataFrame:
    """USPVDB facilities (``bkr/obs/energy/uspvdb``): AC (``dc=True``: DC) capacity, tilt, azimuth."""
    plant = raw["eia_id"].map(lambda v: "" if pd.isna(v) or v < 0 else f"eia:{int(v)}")
    out = pd.DataFrame(
        {
            "source_id": raw["case_id"].astype("Int64").astype(str),
            "technology": "solar",
            "country": "US",
            "capacity_mw": raw["p_cap_dc" if dc else "p_cap_ac"],
            "lon": raw["xlong"],
            "lat": raw["ylat"],
            "area_m2": raw["p_area"],
            "start": _year_start(raw["p_year"]),
            "snapshot_date": raw.get("snapshot_date", raw.get("time")),
            "link_id": plant,
            "tilt_deg": raw["p_tilt"],
            "azimuth_deg": raw["p_azimuth"],
            "tracking": _tracking(raw["p_axis"]) if "p_axis" in raw else "",
        }
    )
    return _finish(out, "uspvdb", {})


_AZIMUTH = {
    "nord": 0.0,
    "nord-ost": 45.0,
    "ost": 90.0,
    "süd-ost": 135.0,
    "sued-ost": 135.0,
    "süd": 180.0,
    "sued": 180.0,
    "süd-west": 225.0,
    "sued-west": 225.0,
    "west": 270.0,
    "nord-west": 315.0,
}


def _tilt_class(text: str) -> float:
    low = str(text).lower()
    if "fassade" in low:
        return 90.0
    nums = [float(n) for n in re.findall(r"\d+(?:[.,]\d+)?", low.replace(",", "."))]
    if not nums:
        return np.nan
    if "<" in low:
        return nums[0] / 2
    if ">" in low:
        return (nums[0] + 90.0) / 2
    return float(np.mean(nums[:2]))


def _mastr_common(raw: pd.DataFrame, source: str, tech: str) -> pd.DataFrame:
    status = _str(raw["operating_status"]).str.lower()
    cap = raw["net_power_kw"].where(raw["net_power_kw"].notna(), raw["gross_power_kw"]) / 1000.0
    planned = status.str.contains("planung")
    retired_undated = status.str.contains("endg") & raw["decommissioned"].isna()
    out = pd.DataFrame(
        {
            "source_id": _str(raw["mastr_id"]),
            "technology": tech,
            "country": "DE",
            "capacity_mw": cap,
            "lon": raw["longitude"],
            "lat": raw["latitude"],
            "start": raw["commissioned"],
            "end": raw["decommissioned"],
            "snapshot_date": raw.get("snapshot_date", raw.get("time")),
        }
    )
    drop = (planned | retired_undated).to_numpy()
    return out[~drop], {"planned_or_undated_retired": int(drop.sum())}, ~drop


def normalise_mastr_wind(raw: pd.DataFrame) -> pd.DataFrame:
    """MaStR wind units (``bkr/obs/energy/mastr_wind``)."""
    out, dropped, mask = _mastr_common(raw, "mastr_wind", "wind")
    raw = raw[mask]
    out["subtype"] = np.where(
        _str(raw["land_or_sea"]).str.lower().str.contains("see"), "offshore", "onshore"
    )
    out["hub_height_m"] = raw["hub_height_m"]
    out["rotor_diameter_m"] = raw["rotor_diameter_m"]
    return _finish(out, "mastr_wind", dropped)


def normalise_mastr_solar(raw: pd.DataFrame) -> pd.DataFrame:
    """MaStR PV units (``bkr/obs/energy/mastr_solar``); tilt/azimuth from the orientation classes."""
    out, dropped, mask = _mastr_common(raw, "mastr_solar", "solar")
    raw = raw[mask]
    orient = _str(raw["main_orientation"]).str.lower()
    out["azimuth_deg"] = orient.map(_AZIMUTH)
    tilt = _str(raw["main_tilt"])
    out["tilt_deg"] = tilt.map(_tilt_class)
    tracked = orient.str.contains("nachgef") | tilt.str.lower().str.contains("nachgef")
    out["tracking"] = np.where(tracked, "tracking", "")
    out["subtype"] = _str(raw["use_area"])
    return _finish(out, "mastr_solar", dropped)


def normalise_mastr_storage(raw: pd.DataFrame) -> pd.DataFrame:
    """MaStR storage units (``bkr/obs/energy/mastr_storage``); capacity is the power in MW."""
    out, dropped, mask = _mastr_common(raw, "mastr_storage", "storage")
    out["subtype"] = _str(raw[mask]["battery_technology"])
    return _finish(out, "mastr_storage", dropped)


def normalise_uk_repd(raw: pd.DataFrame) -> pd.DataFrame:
    """REPD projects (``bkr/obs/energy/uk_repd``): operational ones, from the ``operational`` date."""
    status = _str(raw["status"]).str.lower()
    retired = status.str.contains("decommission|abandon")
    operating = status.str.contains("operational") & ~retired
    out = pd.DataFrame(
        {
            "source_id": _str(raw["ref_id"]),
            "technology": _str(raw["technology"]).map(technology),
            "subtype": np.where(_str(raw["technology"]).str.contains("Offshore"), "offshore", ""),
            "country": "GB",
            "capacity_mw": raw["capacity_mw"],
            "lon": raw["longitude"],
            "lat": raw["latitude"],
            "area_m2": raw["solar_area_m2"],
            "start": raw["operational"],
            "snapshot_date": raw.get("snapshot_date", raw.get("time")),
            "link_id": "repd:" + _str(raw["ref_id"]),
        }
    )
    return _finish(
        out[operating.to_numpy()], "uk_repd", {"not_operational": int((~operating).sum())}
    )


def normalise_dk_ens_wind(raw: pd.DataFrame) -> pd.DataFrame:
    """Danish Energy Agency turbines (``bkr/obs/energy/dk_ens_wind``), connection to de-registration."""
    out = pd.DataFrame(
        {
            "source_id": _str(raw["gsrn"]),
            "technology": "wind",
            "subtype": np.where(
                _str(raw["placement"]).str.lower().str.contains("hav|sea|offshore"),
                "offshore",
                "onshore",
            ),
            "country": "DK",
            "capacity_mw": raw["capacity_kw"] / 1000.0,
            "lon": raw["longitude"],
            "lat": raw["latitude"],
            "start": raw["connected"],
            "end": raw["deregistered"],
            "snapshot_date": raw.get("snapshot_date", raw.get("time")),
            "hub_height_m": raw["hub_height_m"],
            "rotor_diameter_m": raw["rotor_diameter_m"],
        }
    )
    return _finish(out, "dk_ens_wind", {})


def _geometry_columns(gdf) -> pd.DataFrame:
    """Centroid lon/lat, footprint polygons (None for points) and area (m2, local scale)."""
    import shapely

    geom = np.asarray(gdf.geometry.values, dtype=object)
    cen = shapely.centroid(geom)
    lon, lat = shapely.get_x(cen), shapely.get_y(cen)
    poly = np.isin(shapely.get_type_id(geom), (3, 6))
    area = shapely.area(geom) * (111_320.0**2) * np.cos(np.radians(lat))
    return pd.DataFrame(
        {
            "lon": lon,
            "lat": lat,
            "geometry": np.where(poly, geom, None),
            "area_m2": np.where(poly, area, np.nan),
        },
        index=gdf.index,
    )


def normalise_grw(
    raw,
    layer: str,
    solar_mw_per_m2: float = SOLAR_MW_PER_M2,
    wind_mw_per_turbine: float = WIND_MW_PER_TURBINE,
) -> pd.DataFrame:
    """Global Renewables Watch GeoDataFrame of one layer (``solar`` polygons or ``wind`` points).

    Capacity is estimated (``capacity_estimated``): polygon area times ``solar_mw_per_m2``, or
    ``wind_mw_per_turbine`` per turbine. Construction year 2017 means built by the 2017Q4
    baseline, so it has no start date. ``construction_quarter`` is used when present.
    """
    geo = _geometry_columns(raw)
    year = pd.to_numeric(raw["construction_year"], errors="coerce")
    start = _year_start(year.where(year > 2017))
    if "construction_quarter" in raw:
        q = pd.to_numeric(raw["construction_quarter"], errors="coerce")
        ok = year.notna() & q.between(1, 4) & (year > 2017)
        qs = pd.to_datetime(
            pd.DataFrame({"year": year.where(ok, 1970), "month": 3 * q.where(ok, 1) - 2, "day": 1}),
            errors="coerce",
        )
        start = qs.where(ok, start)
    out = pd.DataFrame(
        {
            "source_id": raw.index.astype(str),
            "technology": layer,
            "country": _str(raw["COUNTRY"]) if "COUNTRY" in raw else "",
            "capacity_estimated": True,
            "start": start,
            **{c: geo[c] for c in geo},
        }
    )
    if layer == "solar":
        out["capacity_mw"] = out["area_m2"] * solar_mw_per_m2
    else:
        out["capacity_mw"] = wind_mw_per_turbine
    return _finish(out, "global_renewables_watch", {})


def normalise_kruitwagen(raw) -> pd.DataFrame:
    """Kruitwagen et al. polygons (``predicted_set``): state at end 2018, ``capacity_mw``.

    ``install_date`` (when present) gives the start; rows without it count at all dates.
    """
    geo = _geometry_columns(raw)
    out = pd.DataFrame(
        {
            "source_id": _str(raw["unique_id"]) if "unique_id" in raw else raw.index.astype(str),
            "technology": "solar",
            "country": _str(raw["country"]) if "country" in raw else "",
            "capacity_mw": raw["capacity_mw"],
            "start": pd.to_datetime(raw["install_date"], errors="coerce")
            if "install_date" in raw
            else pd.NaT,
            **{c: geo[c] for c in geo},
        }
    )
    return _finish(out, "kruitwagen_pv", {})


def normalise_uk_pv_geo(raw: pd.DataFrame, mw_per_m2: float | None = None) -> pd.DataFrame:
    """UKPVGeo features (ODbL): ``capacity_repd_MWp`` else ``capacity_osm_MWp``.

    Features that carry a ``repd_id`` link to the REPD record. Features without any capacity
    are dropped, or estimated from ``area_sqm`` when ``mw_per_m2`` is given.
    """
    import shapely

    cap = raw["capacity_repd_MWp"].where(raw["capacity_repd_MWp"].notna(), raw["capacity_osm_MWp"])
    est = cap.isna()
    if mw_per_m2 is not None:
        cap = cap.where(~est, raw["area_sqm"] * mw_per_m2)
    geom = np.array(
        [shapely.from_wkt(w) if isinstance(w, str) and w else None for w in raw["geometry_wkt"]]
        if "geometry_wkt" in raw
        else [None] * len(raw),
        dtype=object,
    )
    poly = np.array([g is not None and g.geom_type in ("Polygon", "MultiPolygon") for g in geom])
    repd = raw["repd_id"].map(lambda v: "" if pd.isna(v) else f"repd:{int(v)}")
    out = pd.DataFrame(
        {
            "source_id": _str(raw["osm_id"]),
            "technology": "solar",
            "country": "GB",
            "capacity_mw": cap,
            "capacity_estimated": est & (mw_per_m2 is not None),
            "lon": raw["longitude"],
            "lat": raw["latitude"],
            "geometry": np.where(poly, geom, None),
            "area_m2": raw["area_sqm"].where(poly),
            "snapshot_date": raw.get("snapshot_date", raw.get("time")),
            "link_id": repd,
        }
    )
    return _finish(out, "uk_pv_geo", {})


def normalise_osm_power(raw) -> pd.DataFrame:
    """OSM power generators/plants (ODbL): rated ``output_w``; technology from the source tags."""
    src = _str(raw["generator:source"]).where(
        _str(raw["generator:source"]) != "", _str(raw["plant:source"])
    )
    keep = _str(raw["power"]).isin(["generator", "plant"]).to_numpy()
    geo = _geometry_columns(raw) if hasattr(raw, "geometry") else None
    out = pd.DataFrame(
        {
            "source_id": _str(raw["osm_type"]).str[:1] + _str(raw["osm_id"]),
            "technology": src.map(technology),
            "capacity_mw": raw["output_w"] / 1e6,
            "lon": raw["lon"] if geo is None else geo["lon"],
            "lat": raw["lat"] if geo is None else geo["lat"],
            "start": pd.to_datetime(_str(raw["start_date"]).str.slice(0, 10), errors="coerce")
            if "start_date" in raw
            else pd.NaT,
        }
    )
    if geo is not None:
        out["geometry"], out["area_m2"] = geo["geometry"], geo["area_m2"]
    return _finish(out[keep], "osm_power_features", {})


NORMALISERS = {
    "eia860": normalise_eia860,
    "uswtdb": normalise_uswtdb,
    "uspvdb": normalise_uspvdb,
    "mastr_wind": normalise_mastr_wind,
    "mastr_solar": normalise_mastr_solar,
    "mastr_storage": normalise_mastr_storage,
    "uk_repd": normalise_uk_repd,
    "dk_ens_wind": normalise_dk_ens_wind,
    "uk_pv_geo": normalise_uk_pv_geo,
    "kruitwagen_pv": normalise_kruitwagen,
    "osm_power_features": normalise_osm_power,
}


def snapshots_needed(
    available: Sequence, dates: Sequence, before_first: str = "earliest"
) -> np.ndarray:
    """Snapshots to read for ``dates``: latest at or before each (the first for earlier dates)."""
    avail = np.sort(np.unique(np.asarray(available, "datetime64[ns]")))
    want = []
    for d in pd.to_datetime(list(dates)):
        pos = np.searchsorted(avail, np.datetime64(d, "ns"), side="right") - 1
        if pos < 0 and before_first == "none":
            continue
        want.append(avail[max(pos, 0)])
    return np.unique(np.asarray(want, "datetime64[ns]"))


def read_register(
    store: str,
    dates: Sequence | None = None,
    *,
    before_first: str = "earliest",
    columns: Sequence[str] | None = None,
    config=None,
) -> pd.DataFrame:
    """Raw rows of a dated register store, only the snapshots ``dates`` need (all if ``None``).

    Args:
        store: Key of :data:`STORES` or an ``*.icechunk`` prefix.
        dates: Target dates, mapped to the latest snapshot at or before each.
        before_first: ``"earliest"`` or ``"none"`` for dates before the first snapshot.
        columns: Variables to read (default all).
        config: ``planetary_datasets.config.Config`` (default ``get_config()``).

    Returns:
        Table with a ``snapshot_date`` column. The store is opened read-only and never created.
    """
    import icechunk
    import xarray as xr

    from planetary_datasets.common.store import quiet_timedelta_decoding
    from planetary_datasets.config import get_config

    config = config or get_config()
    storage = config.icechunk_storage(STORES.get(store, store))
    if not icechunk.Repository.exists(storage):
        raise FileNotFoundError(f"no store at {STORES.get(store, store)}")
    session = icechunk.Repository.open(storage).readonly_session("main")
    with quiet_timedelta_decoding():
        ds = xr.open_zarr(session.store, consolidated=False)
    dim = next(iter(ds.dims))
    stamps = ds[dim].values
    if dates is not None:
        want = snapshots_needed(stamps, dates, before_first)
        rows = np.flatnonzero(np.isin(stamps, want))
        ds = ds.isel({dim: rows})
    if columns is not None:
        ds = ds[list(columns)]
    frame = ds.load().to_dataframe().reset_index(drop=True)
    frame["snapshot_date"] = ds[dim].values
    return frame


def _read_parquet(prefix: str, name: str, config, geo: bool = True):
    import fsspec

    from planetary_datasets.config import get_config

    config = config or get_config()
    root = config.store_path(prefix).rstrip("/")
    fs = (
        fsspec.filesystem("file")
        if config.use_local_store
        else fsspec.filesystem("s3", **config.fsspec_storage_options())
    )
    if geo:
        import geopandas as gpd

        with fs.open(f"{root}/{name}", "rb") as f:
            return gpd.read_parquet(f)
    import pyarrow.parquet as pq

    with fs.open(f"{root}/{name}", "rb") as f:
        return pq.read_table(f).to_pandas()


def load_source(
    name: str,
    dates: Sequence | None = None,
    *,
    config=None,
    include_odbl: bool = False,
    include_grw: bool = False,
    before_first: str = "earliest",
    **kwargs,
) -> pd.DataFrame:
    """Read and normalise one ``bkr/obs/energy`` source.

    Args:
        name: A key of :data:`NORMALISERS`, or ``global_renewables_watch_solar`` / ``_wind``.
        dates: Dates the snapshot registers must cover (reads only those snapshots).
        config: ``Config`` override.
        include_odbl: Required to read ODbL sources (``uk_pv_geo``, ``osm_power_features``);
            ODbL is share-alike for databases built from them.
        include_grw: Required for Global Renewables Watch (ambiguous licence, research opt-in).
        before_first: See :func:`planetary_datasets.assets.gridding.select_snapshot`.
        **kwargs: Passed to the normaliser (e.g. ``solar_mw_per_m2``).

    Returns:
        Standard asset table.

    Raises:
        PermissionError: An opt-in source was requested without its flag.
    """
    base = name.split("_solar")[0] if name.startswith("global_renewables_watch") else name
    if name.startswith("global_renewables_watch"):
        if not include_grw:
            raise PermissionError(
                "Global Renewables Watch has an ambiguous licence: pass include_grw=True"
            )
        layer = "wind" if name.endswith("_wind") else "solar"
        return normalise_grw(
            _read_parquet(ARCHIVES[base], f"{layer}.parquet", config), layer, **kwargs
        )
    if name in ODBL and not include_odbl:
        raise PermissionError(f"{name} is ODbL (share-alike): pass include_odbl=True")
    if name == "kruitwagen_pv":
        return normalise_kruitwagen(_read_parquet(ARCHIVES[name], "predicted_set.parquet", config))
    if name == "osm_power_features":
        return _load_osm(dates, config, before_first, **kwargs)
    if name not in STORES:
        raise KeyError(f"unknown source {name!r}")
    return NORMALISERS[name](
        read_register(name, dates, before_first=before_first, config=config), **kwargs
    )


def _load_osm(dates, config, before_first, regions: Sequence[str] | None = None) -> pd.DataFrame:
    import fsspec

    from planetary_datasets.config import get_config

    config = config or get_config()
    root = config.store_path(ARCHIVES["osm_power_features"]).rstrip("/")
    fs = (
        fsspec.filesystem("file")
        if config.use_local_store
        else fsspec.filesystem("s3", **config.fsspec_storage_options())
    )
    files = [p for p in fs.glob(f"{root}/snapshot=*/*.parquet")]
    by_snap: dict[str, list[str]] = {}
    for p in files:
        snap = re.search(r"snapshot=([^/]+)/", p).group(1)
        if regions is None or p.rsplit("/", 1)[1][:-8] in regions:
            by_snap.setdefault(snap, []).append(p)
    if not by_snap:
        return standardise(pd.DataFrame())
    stamps = pd.to_datetime(list(by_snap), errors="coerce")
    want = snapshots_needed(
        stamps.to_numpy("datetime64[ns]"), dates or [stamps.max()], before_first
    )
    parts = []
    import geopandas as gpd

    for snap, paths in by_snap.items():
        if np.datetime64(pd.to_datetime(snap), "ns") not in want:
            continue
        for p in paths:
            with fs.open(p, "rb") as f:
                g = gpd.read_parquet(f)
            parts.append(normalise_osm_power(g).assign(snapshot_date=pd.to_datetime(snap)))
    return (
        standardise(pd.concat(parts, ignore_index=True)) if parts else standardise(pd.DataFrame())
    )


def load_sources(
    dates: Sequence,
    names: Sequence[str] | None = None,
    *,
    include_odbl: bool = False,
    include_grw: bool = False,
    config=None,
    **kwargs,
) -> dict[str, pd.DataFrame]:
    """Standard tables for several sources, ready for ``installed_capacity``.

    Args:
        dates: Dates to be gridded (decides which snapshots are read).
        names: Sources (default :data:`DEFAULT_SOURCES`; ODbL / GRW layers are added when their
            flag is set and ``names`` is ``None``).
        include_odbl: Add ``uk_pv_geo`` and ``osm_power_features``.
        include_grw: Add the Global Renewables Watch solar and wind layers.
        config: ``Config`` override.
        **kwargs: ``before_first`` and normaliser options for :func:`load_source`.

    Returns:
        ``{source: table}``; GRW layers are merged under ``global_renewables_watch``.
    """
    if names is None:
        names = list(DEFAULT_SOURCES)
        if include_odbl:
            names += list(ODBL)
        if include_grw:
            names += ["global_renewables_watch_solar", "global_renewables_watch_wind"]
    out: dict[str, pd.DataFrame] = {}
    for name in names:
        table = load_source(
            name, dates, config=config, include_odbl=include_odbl, include_grw=include_grw, **kwargs
        )
        key = "global_renewables_watch" if name.startswith("global_renewables_watch") else name
        out[key] = pd.concat([out[key], table], ignore_index=True) if key in out else table
    return out
