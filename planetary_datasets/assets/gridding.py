"""Asset registers to model grid cells: time-varying installed capacity per technology.

Reader-side only: nothing here writes to a store or keeps an aggregate. Input is one
standardised table per source (see :mod:`planetary_datasets.assets.registers` for the
normalisers and store loaders); output is an ``xarray.Dataset`` of capacity per date,
technology and cell.

Pipeline for each requested date:

1. **Snapshot** per source: a snapshot register is a step function, so the latest snapshot at
   or before the date is used (``before_first="earliest"`` falls back to the first snapshot for
   earlier dates; ``"none"`` gives nothing).
2. **Active**: commissioning ``start`` <= date < retirement ``end``. A missing ``start`` means
   present since forever, a missing ``end`` still operating.
3. **Groups**: rows sharing ``group_id`` (plant, project) are collapsed to one capacity-weighted
   asset.
4. **Dedup** across sources by region priority (see :data:`PRIORITY`): a lower-priority asset is
   dropped when a kept asset of the same technology is within ``radius_m`` (or the footprint
   radius of either, for polygons) and the capacity ratio is in ``ratio``; or when both share a
   ``link_id`` (e.g. the EIA plant id). Exact capacities match one-to-one; when either side's
   capacity is an estimate (``capacity_estimated``) the ratio test is skipped and one kept asset
   may absorb several. The kept row records the dropped ones in ``duplicates`` and takes missing
   hub height / rotor diameter / tilt / azimuth / tracking from them.
5. **Grid**: points go to one cell; polygons are split across cells by area fraction.

Capacities are MW as registered (AC nameplate where a register gives both); an estimated
capacity (satellite polygons, turbine counts) is flagged in ``capacity_estimated``.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable, Mapping, Sequence

import numpy as np
import pandas as pd
import xarray as xr

#: Standard asset columns every source is normalised to.
ASSET_COLUMNS = (
    "source",
    "source_id",
    "technology",
    "subtype",
    "country",
    "capacity_mw",
    "capacity_estimated",
    "lon",
    "lat",
    "geometry",
    "area_m2",
    "start",
    "end",
    "snapshot_date",
    "group_id",
    "link_id",
    "hub_height_m",
    "rotor_diameter_m",
    "tilt_deg",
    "azimuth_deg",
    "tracking",
)
ATTRIBUTES = ("hub_height_m", "rotor_diameter_m", "tilt_deg", "azimuth_deg")
EARTH_RADIUS_M = 6_371_008.8

#: Source priority per region; sources not listed follow in alphabetical order.
PRIORITY: dict[str, tuple[str, ...]] = {
    "US": ("eia860", "uspvdb", "uswtdb", "global_renewables_watch", "kruitwagen_pv"),
    "DE": (
        "mastr_wind",
        "mastr_solar",
        "mastr_storage",
        "global_renewables_watch",
        "kruitwagen_pv",
        "osm_power_features",
    ),
    "DK": (
        "dk_ens_wind",
        "mastr_wind",
        "mastr_solar",
        "mastr_storage",
        "global_renewables_watch",
        "kruitwagen_pv",
        "osm_power_features",
    ),
    "GB": (
        "uk_repd",
        "global_renewables_watch",
        "kruitwagen_pv",
        "uk_pv_geo",
        "osm_power_features",
    ),
    "ROW": ("global_renewables_watch", "kruitwagen_pv", "osm_power_features"),
}
#: Licence notes of the sources whose terms restrict use; the others carry their own
#: ``license`` attribute in their stores.
LICENCE_NOTES = {
    "uk_pv_geo": "ODbL 1.0 (share-alike on derived databases; (c) OpenStreetMap contributors)",
    "osm_power_features": "ODbL 1.0 (share-alike on derived databases; (c) OpenStreetMap "
    "contributors)",
    "global_renewables_watch": "ambiguous licence, research use only",
}
#: Sources whose position/outline replaces a higher-priority asset's point when they match.
LOCATION_FROM_DUPLICATES = ("uswtdb", "uspvdb")

# Rough boxes (lon0, lon1, lat0, lat1), tried in order; used only when a row has no usable
# ``country``. They decide which priority list applies, never whether a row is kept.
_REGION_BOXES = (
    ("GB", (-9.0, 2.0, 49.8, 61.0)),
    ("DK", (8.0, 15.3, 54.55, 57.8)),
    ("DE", (5.8, 15.1, 47.2, 55.1)),
    ("US", (-125.0, -66.5, 24.0, 49.6)),
    ("US", (-170.0, -129.0, 51.0, 72.0)),
    ("US", (-161.0, -154.0, 18.5, 22.5)),
    ("US", (-68.0, -65.0, 17.5, 18.6)),
)
_COUNTRY = {
    "US": "US",
    "USA": "US",
    "UNITED STATES": "US",
    "GB": "GB",
    "GBR": "GB",
    "UK": "GB",
    "UNITED KINGDOM": "GB",
    "DE": "DE",
    "DEU": "DE",
    "GERMANY": "DE",
    "DK": "DK",
    "DNK": "DK",
    "DENMARK": "DK",
}


def region_of(lon: np.ndarray, lat: np.ndarray, country: Iterable | None = None) -> np.ndarray:
    """Priority region (``US``, ``DE``, ``DK``, ``GB``, ``ROW``) per asset.

    Args:
        lon: Longitudes, degrees east.
        lat: Latitudes.
        country: Optional country names or ISO codes; recognised ones win over the boxes.

    Returns:
        Object array of region keys of :data:`PRIORITY`.
    """
    lon = np.asarray(lon, float)
    lat = np.asarray(lat, float)
    out = np.full(lon.shape, "ROW", dtype=object)
    for name, (x0, x1, y0, y1) in _REGION_BOXES[::-1]:
        out[(lon >= x0) & (lon <= x1) & (lat >= y0) & (lat <= y1)] = name
    if country is not None:
        keys = pd.Series(list(country), dtype=object).astype(str).str.strip().str.upper()
        mapped = keys.map(_COUNTRY).to_numpy(object)
        known = pd.notna(mapped)
        out[known] = mapped[known]
    return out


def standardise(frame: pd.DataFrame) -> pd.DataFrame:
    """Add missing standard columns and fix dtypes (in :data:`ASSET_COLUMNS` order, extras last)."""
    out = frame.copy()
    for col in ASSET_COLUMNS:
        if col not in out:
            out[col] = np.nan
    for col in ("source", "source_id", "technology", "subtype", "country", "group_id", "link_id"):
        out[col] = out[col].astype(object).where(out[col].notna(), "").astype(str)
    out["tracking"] = out["tracking"].astype(object).where(out["tracking"].notna(), "").astype(str)
    for col in ("start", "end", "snapshot_date"):
        out[col] = pd.to_datetime(out[col], errors="coerce").astype("datetime64[ns]")
    for col in ("capacity_mw", "lon", "lat", "area_m2", *ATTRIBUTES):
        out[col] = pd.to_numeric(out[col], errors="coerce").astype("float64")
    est = out["capacity_estimated"].astype(object)
    out["capacity_estimated"] = est.where(est.notna(), False).astype(bool)
    out["geometry"] = out["geometry"].astype(object).where(out["geometry"].notna(), None)
    extra = [c for c in out.columns if c not in ASSET_COLUMNS]
    return out[[*ASSET_COLUMNS, *extra]].reset_index(drop=True)


def select_snapshot(
    table: pd.DataFrame, date: pd.Timestamp, before_first: str = "earliest"
) -> pd.DataFrame:
    """Rows of the latest snapshot at or before ``date`` (step function), one source's table.

    Args:
        table: Standardised table; ``snapshot_date`` NaT everywhere means a single frozen table.
        date: Target date.
        before_first: ``"earliest"`` uses the first snapshot for dates before it, ``"none"``
            returns nothing.

    Returns:
        The selected rows.
    """
    snaps = table["snapshot_date"]
    if snaps.isna().all():
        return table
    avail = np.sort(snaps.dropna().unique())
    date64 = np.datetime64(pd.Timestamp(date), "ns")
    pos = np.searchsorted(avail, date64, side="right") - 1
    if pos < 0:
        if before_first == "none":
            return table.iloc[:0]
        pos = 0
    return table[snaps == avail[pos]]


def active(table: pd.DataFrame, date: pd.Timestamp) -> pd.DataFrame:
    """Rows with ``start <= date < end`` (missing start: always; missing end: still operating)."""
    date = pd.Timestamp(date)
    keep = (table["start"].isna() | (table["start"] <= date)) & (
        table["end"].isna() | (table["end"] > date)
    )
    keep &= table["capacity_mw"].notna() & table["lon"].notna() & table["lat"].notna()
    return table[keep]


def _wmean(frame: pd.DataFrame, col: str, w: pd.Series, keys: list[str]) -> pd.Series:
    ok = frame[col].notna()
    num = (frame[col].where(ok, 0.0) * w).groupby([frame[k] for k in keys]).sum()
    den = w.where(ok, 0.0).groupby([frame[k] for k in keys]).sum()
    return (num / den.where(den > 0)).rename(col)


def collapse_groups(table: pd.DataFrame) -> pd.DataFrame:
    """Merge rows sharing ``(source, group_id, technology)`` into one capacity-weighted asset.

    Rows without a ``group_id`` pass through. Capacity is summed; position and attributes are
    capacity-weighted means; tracking is that of the largest member; the first polygon is kept.
    """
    has = table["group_id"] != ""
    if not has.any():
        return table
    grouped = table[has].copy()
    keys = ["source", "group_id", "technology"]
    cap = grouped["capacity_mw"].clip(lower=0.0)
    w = cap.where(cap.groupby([grouped[k] for k in keys]).transform("sum") > 0, 1.0)
    by = [grouped[k] for k in keys]
    out = pd.DataFrame({"capacity_mw": grouped["capacity_mw"].groupby(by).sum()})
    for col in ("lon", "lat", *ATTRIBUTES):
        out[col] = _wmean(grouped, col, w, keys)
    ordered = grouped.assign(_w=w).sort_values("_w", ascending=False, kind="stable")
    first = ordered.groupby(keys, sort=True)
    out["area_m2"] = grouped["area_m2"].groupby(by).sum(min_count=1)
    out["capacity_estimated"] = grouped["capacity_estimated"].groupby(by).any()
    out["start"] = grouped["start"].groupby(by).min()
    out["n_members"] = grouped.groupby(keys).size()
    for col in (
        "subtype",
        "country",
        "snapshot_date",
        "link_id",
        "geometry",
    ):
        out[col] = first[col].agg(lambda s: next((v for v in s if _present(v)), None))
    out["tracking"] = first["tracking"].agg(lambda s: next((v for v in s if v), ""))
    out["end"] = pd.NaT
    out = out.reset_index().rename(columns={"group_id": "source_id"})
    out["group_id"] = out["source_id"]
    out["link_id"] = out["link_id"].fillna("")
    merged = pd.concat([table[~has], out], ignore_index=True)
    return standardise(merged)


def _present(v) -> bool:
    if v is None:
        return False
    if isinstance(v, str):
        return bool(v)
    try:
        return not pd.isna(v)
    except (TypeError, ValueError):
        return True


def _xyz(lon: np.ndarray, lat: np.ndarray) -> np.ndarray:
    lam, phi = np.radians(lon), np.radians(lat)
    return EARTH_RADIUS_M * np.column_stack(
        [np.cos(phi) * np.cos(lam), np.cos(phi) * np.sin(lam), np.sin(phi)]
    )


def _footprint_radius(area_m2: np.ndarray, cap_m: float = 5000.0) -> np.ndarray:
    area = np.nan_to_num(np.asarray(area_m2, float), nan=0.0)
    return np.minimum(np.sqrt(np.maximum(area, 0.0) / np.pi), cap_m)


def _match(
    kept: pd.DataFrame,
    cand: pd.DataFrame,
    radius_m: float,
    ratio: tuple[float, float],
) -> list[tuple[int, int]]:
    """Pairs ``(kept row, candidate row)`` (positional) judged to be the same asset."""
    from scipy.spatial import cKDTree

    pairs: dict[int, int] = {}
    scored: list[tuple[float, int, int, bool]] = []
    # Explicit shared ids first (no distance or ratio test; one kept asset may absorb several).
    kept_link = {v: i for i, v in enumerate(kept["link_id"].to_numpy(object)) if v}
    for j, v in enumerate(cand["link_id"].to_numpy(object)):
        if v and v in kept_link:
            scored.append((-1.0, kept_link[v], j, True))
    rk = _footprint_radius(kept["area_m2"].to_numpy())
    rc = _footprint_radius(cand["area_m2"].to_numpy())
    tree = cKDTree(_xyz(kept["lon"].to_numpy(float), kept["lat"].to_numpy(float)))
    cx = _xyz(cand["lon"].to_numpy(float), cand["lat"].to_numpy(float))
    reach = np.maximum(radius_m, np.maximum(rc, rk.max() if len(rk) else 0.0))
    near = tree.query_ball_point(cx, reach)
    kcap = kept["capacity_mw"].to_numpy(float)
    ccap = cand["capacity_mw"].to_numpy(float)
    kest = kept["capacity_estimated"].to_numpy(bool)
    cest = cand["capacity_estimated"].to_numpy(bool)
    for j, idx in enumerate(near):
        for i in idx:
            d = float(np.linalg.norm(tree.data[i] - cx[j]))
            if d > max(radius_m, rk[i], rc[j]):
                continue
            many = bool(kest[i] or cest[j])
            if not many:
                r = ccap[j] / kcap[i] if kcap[i] > 0 else np.inf
                if not ratio[0] <= r <= ratio[1]:
                    continue
            scored.append((d, int(i), j, many))
    scored.sort(key=lambda t: t[0])
    used: set[int] = set()
    for _, i, j, many in scored:
        if j in pairs or (i in used and not many):
            continue
        pairs[j] = i
        used.add(i)
    return [(i, j) for j, i in pairs.items()]


def dedup(
    assets: pd.DataFrame,
    priority: Mapping[str, Sequence[str]] | None = None,
    radius_m: float = 500.0,
    ratio: tuple[float, float] = (0.5, 2.0),
    location_from: Sequence[str] = LOCATION_FROM_DUPLICATES,
) -> pd.DataFrame:
    """Drop assets registered by several sources, keeping the highest-priority record.

    Args:
        assets: Active assets of all sources at one date (standardised, ``source`` set).
        priority: Region -> source order (default :data:`PRIORITY`).
        radius_m: Match distance (polygons: also their footprint radius, capped at 5 km).
        ratio: Accepted ``capacity_low / capacity_kept`` range; skipped when either capacity is
            an estimate.
        location_from: Sources whose lon/lat/polygon replace a matched kept asset's.

    Returns:
        The kept assets with ``duplicates`` (``source:id`` of dropped records, ``;``-joined),
        ``sources`` (contributing sources) and ``region`` columns. Capacity never counted twice.
    """
    priority = PRIORITY if priority is None else priority
    assets = standardise(assets)
    assets["region"] = region_of(assets["lon"], assets["lat"], assets["country"])
    assets["duplicates"] = ""
    assets["sources"] = assets["source"]
    assets["location_source"] = assets["source"]
    kept_parts = []
    for region, part in assets.groupby("region", sort=False):
        order = list(priority.get(region, priority.get("ROW", ())))
        order += sorted(set(part["source"]) - set(order))
        kept_parts.append(_dedup_region(part, order, radius_m, ratio, location_from))
    if not kept_parts:
        return assets.iloc[:0]
    return pd.concat(kept_parts, ignore_index=True)


def _dedup_region(part, order, radius_m, ratio, location_from) -> pd.DataFrame:
    rank = {s: k for k, s in enumerate(order)}
    kept = part.iloc[:0].copy()
    pending: dict[int, pd.Series] = {}
    for src in sorted(part["source"].unique(), key=lambda s: rank[s]):
        cand = part[part["source"] == src].reset_index(drop=True)
        if kept.empty:
            kept = cand
            continue
        keep_mask = np.ones(len(cand), bool)
        kept = kept.reset_index(drop=True)
        for tech in cand["technology"].unique():
            ci = np.flatnonzero((cand["technology"] == tech).to_numpy())
            ki = np.flatnonzero((kept["technology"] == tech).to_numpy())
            if not len(ki):
                continue
            for i, j in _match(kept.iloc[ki], cand.iloc[ci], radius_m, ratio):
                ki_, cj = ki[i], ci[j]
                keep_mask[cj] = False
                _absorb(kept, ki_, cand.iloc[cj], location_from, pending)
        kept = pd.concat([kept, cand[keep_mask]], ignore_index=True)
    at = kept.columns.get_loc
    for (
        i,
        dup,
    ) in pending.items():  # after matching, so later sources still see the register position
        for col in ("lon", "lat", "geometry", "area_m2"):
            if _present(dup[col]):
                kept.iat[i, at(col)] = dup[col]
        kept.iat[i, at("location_source")] = dup["source"]
    return kept


def _absorb(
    kept: pd.DataFrame, i: int, dup: pd.Series, location_from: Sequence[str], pending: dict
) -> None:
    """Record ``dup`` on kept row ``i``, fill its missing attributes, queue a location move."""
    at = kept.columns.get_loc
    tag = f"{dup['source']}:{dup['source_id']}"
    kept.iat[i, at("duplicates")] = ";".join(t for t in (kept["duplicates"].iat[i], tag) if t)
    srcs = set(kept["sources"].iat[i].split("+")) | {dup["source"]}
    kept.iat[i, at("sources")] = "+".join(sorted(srcs))
    for col in ATTRIBUTES:
        if pd.isna(kept[col].iat[i]) and pd.notna(dup[col]):
            kept.iat[i, at(col)] = dup[col]
    if not kept["tracking"].iat[i] and dup["tracking"]:
        kept.iat[i, at("tracking")] = dup["tracking"]
    if dup["source"] in location_from and kept["location_source"].iat[i] not in location_from:
        pending.setdefault(i, dup)


@dataclass
class RegularGrid:
    """Regular lat/lon grid from cell edges (either orientation).

    Attributes:
        lon_edges: ``nx + 1`` longitude edges.
        lat_edges: ``ny + 1`` latitude edges (descending allowed).
    """

    lon_edges: np.ndarray
    lat_edges: np.ndarray

    def __post_init__(self):
        self.lon_edges = np.asarray(self.lon_edges, float)
        self.lat_edges = np.asarray(self.lat_edges, float)

    @classmethod
    def from_centres(cls, lon: Sequence[float], lat: Sequence[float]) -> "RegularGrid":
        """Grid whose cells are centred on ``lon`` / ``lat`` (monotonic, edges at midpoints)."""
        return cls(_edges(np.asarray(lon, float)), _edges(np.asarray(lat, float)))

    @property
    def lon(self) -> np.ndarray:
        """Cell-centre longitudes."""
        return (self.lon_edges[1:] + self.lon_edges[:-1]) / 2

    @property
    def lat(self) -> np.ndarray:
        """Cell-centre latitudes."""
        return (self.lat_edges[1:] + self.lat_edges[:-1]) / 2

    @property
    def shape(self) -> tuple[int, int]:
        """``(ny, nx)``."""
        return len(self.lat_edges) - 1, len(self.lon_edges) - 1


def _edges(c: np.ndarray) -> np.ndarray:
    if len(c) < 2:
        raise ValueError("need at least two cell centres to infer edges")
    mid = (c[1:] + c[:-1]) / 2
    return np.concatenate([[c[0] - (mid[0] - c[0])], mid, [c[-1] + (c[-1] - mid[-1])]])


def _axis_index(edges: np.ndarray, x: np.ndarray) -> np.ndarray:
    """Cell index along one axis (``-1`` outside), edges ascending or descending."""
    n = len(edges) - 1
    desc = edges[0] > edges[-1]
    asc = edges[::-1] if desc else edges
    i = np.where(x == asc[-1], n - 1, np.searchsorted(asc, x, side="right") - 1)
    ok = (x >= asc[0]) & (x <= asc[-1]) & (i >= 0) & (i < n)
    if desc:
        i = n - 1 - i
    return np.where(ok, i, -1)


def _wrap(lon: np.ndarray, edges: np.ndarray) -> np.ndarray:
    lo, hi = edges.min(), edges.max()
    lon = np.where(lon < lo, lon + 360.0, lon)
    return np.where(lon > hi, lon - 360.0, lon)


def regular_weights(
    assets: pd.DataFrame, grid: RegularGrid
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Split assets over a regular grid.

    Returns:
        ``(asset_row, flat_cell, fraction)``; ``flat_cell = j * nx + i``. A point is one cell
        (weight 1); a polygon is split by area fraction. Fractions of an asset sum to at most 1
        (less when it overlaps the grid edge).
    """
    import shapely

    ny, nx = grid.shape
    lon = _wrap(assets["lon"].to_numpy(float), grid.lon_edges)
    lat = assets["lat"].to_numpy(float)
    ix = _axis_index(grid.lon_edges, lon)
    iy = _axis_index(grid.lat_edges, lat)
    rows = np.arange(len(assets))
    geoms = assets["geometry"].to_numpy(object)
    is_poly = np.array([g is not None for g in geoms], bool)
    shift = lon - assets["lon"].to_numpy(float)
    single = ~is_poly
    out_r, out_c, out_f = [], [], []
    if is_poly.any():
        pi = np.flatnonzero(is_poly)
        b = shapely.bounds(geoms[pi].astype(object))
        x0 = _axis_index(grid.lon_edges, np.clip(b[:, 0] + shift[pi], *_span(grid.lon_edges)))
        x1 = _axis_index(grid.lon_edges, np.clip(b[:, 2] + shift[pi], *_span(grid.lon_edges)))
        y0 = _axis_index(grid.lat_edges, np.clip(b[:, 1], *_span(grid.lat_edges)))
        y1 = _axis_index(grid.lat_edges, np.clip(b[:, 3], *_span(grid.lat_edges)))
        inside = (b[:, 0] + shift[pi] <= grid.lon_edges.max()) & (
            b[:, 2] + shift[pi] >= grid.lon_edges.min()
        )
        inside &= (b[:, 1] <= grid.lat_edges.max()) & (b[:, 3] >= grid.lat_edges.min())
        for k, a in enumerate(pi):
            if not inside[k]:
                continue
            if x0[k] == x1[k] and y0[k] == y1[k] and x0[k] >= 0 and y0[k] >= 0:
                out_r.append([a])
                out_c.append([y0[k] * nx + x0[k]])
                out_f.append([1.0])
                continue
            g = shapely.make_valid(geoms[a])
            area = shapely.area(g)
            if not area > 0:
                single[a] = True
                continue
            if shift[a]:
                g = shapely.transform(g, lambda c, s=shift[a]: c + [s, 0.0])
            i0, i1 = sorted((x0[k], x1[k]))
            j0, j1 = sorted((y0[k], y1[k]))
            cells, flat = [], []
            for j in range(j0, j1 + 1):
                for i in range(i0, i1 + 1):
                    xa, xb = sorted(grid.lon_edges[i : i + 2])
                    ya, yb = sorted(grid.lat_edges[j : j + 2])
                    cells.append(shapely.box(xa, ya, xb, yb))
                    flat.append(j * nx + i)
            frac = shapely.area(shapely.intersection(g, np.array(cells))) / area
            keep = frac > 0
            out_r.append(np.full(int(keep.sum()), a))
            out_c.append(np.array(flat)[keep])
            out_f.append(frac[keep])
    ok = single & (ix >= 0) & (iy >= 0)
    out_r.append(rows[ok])
    out_c.append(iy[ok] * nx + ix[ok])
    out_f.append(np.ones(int(ok.sum())))
    return _cat(out_r, int), _cat(out_c, int), _cat(out_f, float)


def _span(edges: np.ndarray) -> tuple[float, float]:
    return float(edges.min()), float(edges.max())


def _cat(parts: list, dtype) -> np.ndarray:
    parts = [np.asarray(p, dtype) for p in parts if len(p)]
    return np.concatenate(parts) if parts else np.zeros(0, dtype)


def polygon_weights(
    assets: pd.DataFrame, cells: Sequence
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Split assets over arbitrary cell polygons (``cells``: shapely polygons).

    Points go to the first cell containing them; polygon assets are shared across the cells
    they intersect by area fraction of the asset (the part outside every cell is lost). Overlapping
    cells would count capacity twice, so pass disjoint cells.

    Returns:
        ``(asset_row, cell_index, fraction)``.
    """
    import shapely

    cells = np.asarray(list(cells), dtype=object)
    tree = shapely.STRtree(cells)
    geoms = assets["geometry"].to_numpy(object)
    is_poly = np.array([g is not None for g in geoms], bool)
    rows, cidx, frac = [], [], []
    if is_poly.any():
        pi = np.flatnonzero(is_poly)
        g = shapely.make_valid(geoms[pi])
        area = shapely.area(g)
        a_idx, c_idx = tree.query(g, predicate="intersects")
        f = shapely.area(shapely.intersection(g[a_idx], cells[c_idx])) / np.where(
            area[a_idx] > 0, area[a_idx], np.inf
        )
        ok = f > 0
        rows.append(pi[a_idx[ok]])
        cidx.append(c_idx[ok])
        frac.append(f[ok])
        degenerate = pi[area <= 0]
        is_poly[degenerate] = False
    pt = np.flatnonzero(~is_poly)
    if len(pt):
        pts = shapely.points(assets["lon"].to_numpy(float)[pt], assets["lat"].to_numpy(float)[pt])
        a_idx, c_idx = tree.query(pts, predicate="intersects")
        first = pd.Series(c_idx).groupby(a_idx).first()
        rows.append(pt[first.index.to_numpy()])
        cidx.append(first.to_numpy())
        frac.append(np.ones(len(first)))
    return _cat(rows, int), _cat(cidx, int), _cat(frac, float)


def _bin_index(values: pd.Series, spec: Sequence) -> tuple[np.ndarray, list[str]]:
    """Bin per asset (last bin is "missing") and bin labels, numeric edges or category labels."""
    if len(spec) and isinstance(spec[0], str):
        labels = [str(s) for s in spec]
        lookup = {s: k for k, s in enumerate(labels)}
        idx = values.astype(object).map(lookup)
        other = len(labels)
        idx = idx.where(idx.notna() & (values.astype(object) != ""), other).astype(int)
        return idx.to_numpy(), [*labels, "missing"]
    edges = np.asarray(spec, float)
    v = pd.to_numeric(values, errors="coerce").to_numpy(float)
    k = np.searchsorted(edges, v, side="right") - 1
    n = len(edges) - 1
    k = np.where(np.isnan(v) | (v < edges[0]) | (v >= edges[-1]), n, k)
    labels = [f"[{edges[i]:g},{edges[i + 1]:g})" for i in range(n)]
    return k.astype(int), [*labels, "missing"]


def unique_assets(
    sources: Mapping[str, pd.DataFrame],
    date: pd.Timestamp,
    before_first: str = "earliest",
    **dedup_kwargs,
) -> pd.DataFrame:
    """Deduplicated assets installed at ``date``, from per-source standardised tables.

    Args:
        sources: Source name -> table (see :func:`standardise`); ``source`` is set from the key.
        date: Target date.
        before_first: See :func:`select_snapshot`.
        **dedup_kwargs: Passed to :func:`dedup`.

    Returns:
        Kept assets with their ``duplicates`` and ``sources``.
    """
    parts = []
    for name, table in sources.items():
        sel = collapse_groups(active(select_snapshot(table, date, before_first), date))
        parts.append(sel.assign(source=name))
    parts = [p for p in parts if len(p)]
    if not parts:
        return standardise(pd.DataFrame(columns=list(ASSET_COLUMNS)))
    return dedup(pd.concat(parts, ignore_index=True), **dedup_kwargs)


def installed_capacity(
    sources: Mapping[str, pd.DataFrame],
    dates: Sequence,
    *,
    grid: RegularGrid | None = None,
    cells: Sequence | None = None,
    technologies: Sequence[str] = ("solar", "wind"),
    hist: Mapping[str, Sequence] | None = None,
    before_first: str = "earliest",
    **dedup_kwargs,
) -> xr.Dataset:
    """Capacity-weighted installed capacity per date, technology and cell.

    Args:
        sources: Source name -> standardised table (loaders in
            :mod:`planetary_datasets.assets.registers`).
        dates: Dates to evaluate (any times; a register is a step function between snapshots).
        grid: Regular lat/lon grid (give this or ``cells``).
        cells: Shapely polygons for arbitrary cells; polygon assets are area-weighted across them.
        technologies: Technologies to keep (``solar``, ``wind``, ``storage``, ...).
        hist: Optional capacity-weighted histograms: variable -> numeric bin edges or category
            labels, e.g. ``{"hub_height_m": [0, 80, 120, 300], "tracking": ["fixed", "single"]}``;
            one output per variable, ``<var>_bin`` last-but-cells with a final ``missing`` bin.
        before_first: See :func:`select_snapshot`.
        **dedup_kwargs: ``priority``, ``radius_m``, ``ratio``, ``location_from`` for :func:`dedup`.

    Returns:
        Dataset with ``capacity_mw`` and ``n_assets`` (date, technology, lat, lon | cell) and
        ``capacity_mw_by_<var>`` per histogram variable.
    """
    if (grid is None) == (cells is None):
        raise ValueError("give exactly one of grid or cells")
    dates = pd.DatetimeIndex(pd.to_datetime(list(dates)))
    techs = list(technologies)
    ncell = grid.shape[0] * grid.shape[1] if grid is not None else len(cells)
    hist = dict(hist or {})
    cap = np.zeros((len(dates), len(techs), ncell))
    cnt = np.zeros_like(cap)
    hists: dict[str, np.ndarray] = {}
    labels: dict[str, list[str]] = {}
    cache: dict[tuple, tuple] = {}
    for d, date in enumerate(dates):
        key = tuple(
            (n, _signature(active(select_snapshot(t, date, before_first), date)))
            for n, t in sources.items()
        )
        if key not in cache:
            cache.clear()
            uniq = unique_assets(sources, date, before_first, **dedup_kwargs)
            uniq = uniq[uniq["technology"].isin(techs)].reset_index(drop=True)
            w = regular_weights(uniq, grid) if grid is not None else polygon_weights(uniq, cells)
            cache[key] = (uniq, w)
        uniq, (a, c, f) = cache[key]
        if not len(a):
            continue
        t = uniq["technology"].map({k: i for i, k in enumerate(techs)}).to_numpy()[a]
        w_cap = uniq["capacity_mw"].to_numpy(float)[a] * f
        flat = t * ncell + c
        cap[d] += np.bincount(flat, w_cap, len(techs) * ncell).reshape(len(techs), ncell)
        cnt[d] += np.bincount(flat, f, len(techs) * ncell).reshape(len(techs), ncell)
        for var, spec in hist.items():
            b, labs = _bin_index(uniq[var], spec)
            nb = len(labs)
            if var not in hists:
                hists[var] = np.zeros((len(dates), len(techs), nb, ncell))
                labels[var] = labs
            idx = (t * nb + b[a]) * ncell + c
            hists[var][d] += np.bincount(idx, w_cap, len(techs) * nb * ncell).reshape(
                len(techs), nb, ncell
            )
    return _to_dataset(dates, techs, grid, cells, cap, cnt, hists, labels, hist, sources)


def _signature(table: pd.DataFrame) -> tuple:
    idx = table.index.to_numpy()
    return len(idx), hash(idx.tobytes()), str(table["snapshot_date"].max())


def _to_dataset(dates, techs, grid, cells, cap, cnt, hists, labels, hist, sources) -> xr.Dataset:
    coords = {"date": dates, "technology": techs}
    if grid is not None:
        ny, nx = grid.shape
        coords |= {"lat": grid.lat, "lon": grid.lon}
        reshape = lambda a: a.reshape(*a.shape[:-1], ny, nx)  # noqa: E731
        cell_dims = ("lat", "lon")
    else:
        coords["cell"] = np.arange(len(cells))
        cell_dims = ("cell",)
        reshape = lambda a: a  # noqa: E731
    ds = xr.Dataset(
        {
            "capacity_mw": (("date", "technology", *cell_dims), reshape(cap)),
            "n_assets": (("date", "technology", *cell_dims), reshape(cnt)),
        },
        coords=coords,
    )
    ds["capacity_mw"].attrs["units"] = "MW"
    ds["n_assets"].attrs["long_name"] = "assets (polygons split by area fraction)"
    for var in hist:
        name = f"{var}_bin"
        if var not in hists:
            continue
        ds[f"capacity_mw_by_{var}"] = (
            ("date", "technology", name, *cell_dims),
            reshape(hists[var]),
        )
        ds = ds.assign_coords({name: labels[var]})
        ds[f"capacity_mw_by_{var}"].attrs["units"] = "MW"
    ds.attrs["sources"] = ",".join(sources)
    ds.attrs["source_licenses"] = "; ".join(
        f"{name}: {LICENCE_NOTES.get(name, 'see the source store license attribute')}"
        for name in sources
    )
    ds.attrs["license"] = (
        "Derived from the listed sources; each source's licence applies to the capacities "
        "taken from it (see source_licenses). Where ODbL sources are listed the result is a "
        "derived database under the ODbL (share-alike, attribution to OpenStreetMap "
        "contributors)."
    )
    ds.attrs["note"] = (
        "installed capacity by commissioning/retirement date; deduplicated across sources"
    )
    return ds


def grid_regular(
    sources: Mapping[str, pd.DataFrame],
    dates: Sequence,
    lon_edges: Sequence[float] | None = None,
    lat_edges: Sequence[float] | None = None,
    lon: Sequence[float] | None = None,
    lat: Sequence[float] | None = None,
    **kwargs,
) -> xr.Dataset:
    """:func:`installed_capacity` on a regular grid given by edges or by cell centres."""
    if lon_edges is not None and lat_edges is not None:
        grid = RegularGrid(np.asarray(lon_edges), np.asarray(lat_edges))
    elif lon is not None and lat is not None:
        grid = RegularGrid.from_centres(lon, lat)
    else:
        raise ValueError("give lon_edges and lat_edges, or lon and lat centres")
    return installed_capacity(sources, dates, grid=grid, **kwargs)


def grid_polygons(
    sources: Mapping[str, pd.DataFrame], dates: Sequence, cells: Sequence, **kwargs
) -> xr.Dataset:
    """:func:`installed_capacity` on arbitrary cell polygons (area-weighted)."""
    return installed_capacity(sources, dates, cells=cells, **kwargs)
