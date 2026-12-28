"""Offline tests for the asset-register gridding helpers (synthetic registers)."""

import numpy as np
import pandas as pd
import pytest
import shapely
import xarray as xr

from planetary_datasets.assets import gridding as g
from planetary_datasets.assets import registers as r

T = pd.Timestamp


def table(source, rows, **common):
    df = pd.DataFrame(rows)
    for k, v in common.items():
        df[k] = v
    df["source"] = source
    return g.standardise(df)


def test_snapshot_is_step_function_and_commissioning_drives_capacity():
    rows = [
        {
            "source_id": "a",
            "technology": "wind",
            "capacity_mw": 2.0,
            "lon": 1.0,
            "lat": 1.0,
            "start": T("2010-01-01"),
            "end": T("2020-01-01"),
            "snapshot_date": T("2015-01-01"),
        },
        {
            "source_id": "b",
            "technology": "wind",
            "capacity_mw": 3.0,
            "lon": 2.0,
            "lat": 1.0,
            "start": T("2012-01-01"),
            "snapshot_date": T("2015-01-01"),
        },
        {
            "source_id": "b",
            "technology": "wind",
            "capacity_mw": 4.0,
            "lon": 2.0,
            "lat": 1.0,
            "start": T("2012-01-01"),
            "snapshot_date": T("2022-01-01"),
        },
    ]
    t = table("x", rows)
    sel = g.select_snapshot(t, T("2022-06-01"))
    assert sel["snapshot_date"].unique().tolist() == [T("2022-01-01")]
    early = g.select_snapshot(t, T("2005-01-01"))
    assert (early["snapshot_date"] == T("2015-01-01")).all()
    assert g.select_snapshot(t, T("2005-01-01"), before_first="none").empty
    assert g.active(early, T("2005-01-01")).empty
    assert g.active(early, T("2013-01-01"))["capacity_mw"].sum() == 5.0
    assert (
        g.active(g.select_snapshot(t, T("2016-01-01")), T("2020-01-01"))["capacity_mw"].sum() == 3.0
    )


def test_dedup_us_priority_link_and_estimated_polygon():
    eia = table(
        "eia860",
        [
            {
                "source_id": "p1",
                "technology": "wind",
                "capacity_mw": 100.0,
                "lon": -100.0,
                "lat": 40.0,
                "link_id": "eia:1",
            }
        ],
        country="US",
    )
    wt = table(
        "uswtdb",
        [
            {
                "source_id": "t1",
                "technology": "wind",
                "capacity_mw": 98.0,
                "lon": -100.01,
                "lat": 40.02,
                "link_id": "eia:1",
                "hub_height_m": 90.0,
            }
        ],
        country="US",
    )
    grw = table(
        "global_renewables_watch",
        [
            {
                "source_id": "g1",
                "technology": "wind",
                "capacity_mw": 2.5,
                "lon": -100.0001,
                "lat": 40.0,
                "capacity_estimated": True,
            },
            {
                "source_id": "g2",
                "technology": "wind",
                "capacity_mw": 2.5,
                "lon": -90.0,
                "lat": 35.0,
                "capacity_estimated": True,
            },
        ],
        country="US",
    )
    out = g.dedup(pd.concat([grw, wt, eia], ignore_index=True))
    assert out["capacity_mw"].sum() == 102.5
    kept = out[out["source"] == "eia860"].iloc[0]
    assert kept["hub_height_m"] == 90.0
    assert set(kept["duplicates"].split(";")) == {"uswtdb:t1", "global_renewables_watch:g1"}
    assert kept["sources"] == "eia860+global_renewables_watch+uswtdb"
    assert (out["source"] == "global_renewables_watch").sum() == 1


def test_dedup_ratio_technology_and_one_to_one():
    mastr = table(
        "mastr_wind",
        [{"source_id": "m1", "technology": "wind", "capacity_mw": 3.0, "lon": 9.0, "lat": 50.0}],
        country="DE",
    )
    osm = table(
        "osm_power_features",
        [
            {
                "source_id": "o1",
                "technology": "wind",
                "capacity_mw": 3.3,
                "lon": 9.0,
                "lat": 50.001,
            },
            {
                "source_id": "o2",
                "technology": "wind",
                "capacity_mw": 3.0,
                "lon": 9.0,
                "lat": 50.002,
            },
            {"source_id": "o3", "technology": "solar", "capacity_mw": 3.0, "lon": 9.0, "lat": 50.0},
        ],
        country="DE",
    )
    out = g.dedup(pd.concat([osm, mastr], ignore_index=True))
    # o1 matches m1; o2 (exact capacities) cannot reuse m1; o3 is another technology
    assert sorted(out["source_id"]) == ["m1", "o2", "o3"]
    far = osm.assign(capacity_mw=[9.0, 9.0, 9.0], lat=50.0005)  # ratio 3 -> kept
    assert len(g.dedup(pd.concat([far, mastr], ignore_index=True))) == 4
    wide = osm.assign(lat=50.01)  # 1.1 km away
    assert len(g.dedup(pd.concat([wide, mastr], ignore_index=True))) == 4


def test_dedup_dk_prefers_ens_over_mastr_and_uses_polygon_location():
    ens = table(
        "dk_ens_wind",
        [{"source_id": "e", "technology": "wind", "capacity_mw": 3.0, "lon": 10.0, "lat": 56.0}],
        country="DK",
    )
    ma = table(
        "mastr_wind",
        [{"source_id": "m", "technology": "wind", "capacity_mw": 3.0, "lon": 10.0, "lat": 56.0}],
        country="DK",
    )
    out = g.dedup(pd.concat([ma, ens], ignore_index=True))
    assert out["source"].tolist() == ["dk_ens_wind"]
    poly = shapely.box(-100.0, 40.0, -99.99, 40.01)
    eia = table(
        "eia860",
        [
            {
                "source_id": "p",
                "technology": "solar",
                "capacity_mw": 50.0,
                "lon": -100.5,
                "lat": 40.0,
                "area_m2": np.nan,
            }
        ],
        country="US",
    )
    pv = table(
        "uspvdb",
        [
            {
                "source_id": "q",
                "technology": "solar",
                "capacity_mw": 48.0,
                "lon": -99.995,
                "lat": 40.005,
                "geometry": poly,
                "area_m2": 1e6,
                "link_id": "",
            }
        ],
        country="US",
    )
    pv["link_id"] = "x"
    eia["link_id"] = "x"
    out = g.dedup(pd.concat([eia, pv], ignore_index=True))
    assert len(out) == 1 and out["geometry"].iat[0] is poly and out["lon"].iat[0] == -99.995


def test_collapse_groups_weighted():
    t = table(
        "uswtdb",
        [
            {
                "source_id": "1",
                "technology": "wind",
                "capacity_mw": 1.0,
                "lon": 0.0,
                "lat": 0.0,
                "group_id": "P",
                "hub_height_m": 80.0,
            },
            {
                "source_id": "2",
                "technology": "wind",
                "capacity_mw": 3.0,
                "lon": 4.0,
                "lat": 0.0,
                "group_id": "P",
                "hub_height_m": 100.0,
            },
            {"source_id": "3", "technology": "wind", "capacity_mw": 2.0, "lon": 9.0, "lat": 9.0},
        ],
    )
    out = g.collapse_groups(t)
    grp = out[out["group_id"] == "P"].iloc[0]
    assert grp["capacity_mw"] == 4.0 and grp["lon"] == 3.0 and grp["hub_height_m"] == 95.0
    assert len(out) == 2


def two_sources():
    eia = table(
        "eia860",
        [
            {
                "source_id": "a",
                "technology": "solar",
                "capacity_mw": 10.0,
                "lon": 0.5,
                "lat": 0.5,
                "start": T("2018-01-01"),
            },
            {
                "source_id": "b",
                "technology": "solar",
                "capacity_mw": 20.0,
                "lon": 1.5,
                "lat": 0.5,
                "start": T("2022-01-01"),
                "tilt_deg": 20.0,
                "tracking": "single",
            },
            {
                "source_id": "c",
                "technology": "wind",
                "capacity_mw": 5.0,
                "lon": 1.5,
                "lat": 1.5,
                "hub_height_m": 100.0,
                "end": T("2021-01-01"),
            },
        ],
        country="US",
    )
    poly = shapely.box(0.5, 1.2, 1.5, 1.4)  # straddles two cells, 50/50
    grw = table(
        "global_renewables_watch",
        [
            {
                "source_id": "p",
                "technology": "solar",
                "capacity_mw": 8.0,
                "lon": 1.0,
                "lat": 1.3,
                "geometry": poly,
                "area_m2": 1.0,
                "capacity_estimated": True,
            },
        ],
        country="ROW",
    )
    return {"eia860": eia, "global_renewables_watch": grw}


def test_regular_grid_over_time_with_polygon_split_and_histograms():
    ds = g.grid_regular(
        two_sources(),
        ["2019-01-01", "2023-01-01"],
        lon_edges=[0, 1, 2],
        lat_edges=[0, 1, 2],
        technologies=("solar", "wind"),
        hist={"hub_height_m": [0, 80, 120], "tracking": ["fixed", "single"]},
    )
    cap = ds["capacity_mw"]
    assert cap.dims == ("date", "technology", "lat", "lon")
    s19 = cap.sel(date="2019-01-01", technology="solar")
    assert s19.values.tolist() == [[10.0, 0.0], [4.0, 4.0]]
    s23 = cap.sel(date="2023-01-01", technology="solar")
    assert s23.values.tolist() == [[10.0, 20.0], [4.0, 4.0]]
    assert cap.sel(date="2019-01-01", technology="wind").values.tolist() == [[0, 0], [0, 5.0]]
    assert cap.sel(date="2023-01-01", technology="wind").sum() == 0  # retired 2021
    h = ds["capacity_mw_by_hub_height_m"].sel(date="2019-01-01", technology="wind")
    assert h.sel(hub_height_m_bin="[80,120)").sum() == 5.0
    t = ds["capacity_mw_by_tracking"].sel(date="2023-01-01", technology="solar")
    assert (
        t.sel(tracking_bin="single").sum() == 20.0 and t.sel(tracking_bin="missing").sum() == 18.0
    )
    assert float(cap.sel(date="2023-01-01").sum()) == 10 + 20 + 8


def test_grid_from_centres_descending_lat_and_dateline():
    t = table(
        "eia860",
        [{"source_id": "a", "technology": "solar", "capacity_mw": 1.0, "lon": -179.5, "lat": 10.5}],
        country="US",
    )
    ds = g.grid_regular({"eia860": t}, ["2020-01-01"], lon=[179.5, 180.5], lat=[11.5, 10.5])
    assert ds["capacity_mw"].sel(technology="solar").values.tolist() == [[[0.0, 0.0], [0.0, 1.0]]]
    assert ds["lat"].values.tolist() == [11.5, 10.5]


def test_polygon_cells_area_weighted_and_points():
    cells = [shapely.box(0, 0, 1, 1), shapely.box(1, 0, 2, 1)]
    ds = g.grid_polygons(two_sources(), ["2023-01-01"], cells, technologies=("solar",))
    assert ds["capacity_mw"].dims == ("date", "technology", "cell")
    assert ds["capacity_mw"].sel(technology="solar").values.tolist() == [
        [10.0, 20.0]
    ]  # polygon at lat 1.3 is outside
    big = shapely.box(0.5, 0.2, 1.5, 0.4)
    t = table(
        "global_renewables_watch",
        [
            {
                "source_id": "p",
                "technology": "solar",
                "capacity_mw": 8.0,
                "lon": 1.0,
                "lat": 0.3,
                "geometry": big,
                "area_m2": 1.0,
            }
        ],
    )
    ds = g.grid_polygons(
        {"global_renewables_watch": t}, ["2023-01-01"], cells, technologies=("solar",)
    )
    assert ds["capacity_mw"].sel(technology="solar").values.tolist() == [[4.0, 4.0]]
    assert ds["n_assets"].sum() == pytest.approx(1.0)
    with pytest.raises(ValueError):
        g.installed_capacity({}, ["2020-01-01"])


def test_no_double_count_over_time():
    eia = table(
        "eia860",
        [
            {
                "source_id": "a",
                "technology": "wind",
                "capacity_mw": 3.0,
                "lon": 5.0,
                "lat": 5.0,
                "start": T("2020-01-01"),
            }
        ],
        country="US",
    )
    grw = table(
        "global_renewables_watch",
        [
            {
                "source_id": "a",
                "technology": "wind",
                "capacity_mw": 2.5,
                "lon": 5.0,
                "lat": 5.0,
                "start": T("2019-01-01"),
                "capacity_estimated": True,
            }
        ],
        country="US",
    )
    ds = g.grid_regular(
        {"eia860": eia, "global_renewables_watch": grw},
        ["2019-06-01", "2021-01-01"],
        lon_edges=[0, 10],
        lat_edges=[0, 10],
        technologies=("wind",),
    )
    assert ds["capacity_mw"].values.ravel().tolist() == [2.5, 3.0]


def test_normalisers():
    eia = pd.DataFrame(
        {
            "plant_id_eia": [1.0, 1.0, 2.0],
            "generator_id": ["1", "2", "3"],
            "technology_description": [
                "Onshore Wind Turbine",
                "Onshore Wind Turbine",
                "Solar Photovoltaic",
            ],
            "operational_status": ["existing", "existing", "proposed"],
            "capacity_mw": [2.0, 3.0, 50.0],
            "latitude": [40.0, 40.0, 41.0],
            "longitude": [-100.0] * 3,
            "generator_operating_date": pd.to_datetime(["2010-05-01", None, None]),
            "generator_retirement_date": pd.to_datetime([None] * 3),
            "snapshot_date": pd.to_datetime(["2020-01-01"] * 3),
        }
    )
    out = r.normalise_eia860(eia)
    assert len(out) == 2 and out["group_id"].tolist() == ["eia:1", "eia:1"]
    assert out.attrs["dropped"]["planned_or_undated_retired"] == 1

    wt = pd.DataFrame(
        {
            "case_id": [1, 2],
            "eia_id": [7.0, -1.0],
            "usgs_pr_id": [5.0, 6.0],
            "t_cap": [2000.0, 3000.0],
            "xlong": [-100.0, -101.0],
            "ylat": [40.0, 41.0],
            "p_year": [2012.0, 2016.0],
            "t_hh": [80.0, 90.0],
            "t_rd": [100.0, 110.0],
            "t_offshore": [0, 0],
            "time": pd.to_datetime(["2020-01-01"] * 2),
        }
    )
    out = r.normalise_uswtdb(wt)
    assert out["capacity_mw"].tolist() == [2.0, 3.0]
    assert out["group_id"].tolist() == ["eia:7", "uswtdb:6"]
    assert out["start"].iat[0] == T("2012-07-01")

    pv = pd.DataFrame(
        {
            "case_id": [1],
            "eia_id": [7.0],
            "p_cap_ac": [30.0],
            "p_cap_dc": [40.0],
            "xlong": [-100.0],
            "ylat": [40.0],
            "p_area": [1e5],
            "p_year": [2020.0],
            "p_tilt": [25.0],
            "p_azimuth": [180.0],
            "p_axis": ["single-axis"],
            "time": pd.to_datetime(["2024-01-01"]),
        }
    )
    out = r.normalise_uspvdb(pv)
    assert out["tracking"].iat[0] == "single" and out["capacity_mw"].iat[0] == 30.0
    assert r.normalise_uspvdb(pv, dc=True)["capacity_mw"].iat[0] == 40.0

    ma = pd.DataFrame(
        {
            "mastr_id": ["S1", "S2", "S3"],
            "operating_status": ["In Betrieb", "In Planung", "Endgültig stillgelegt"],
            "net_power_kw": [10.0, 5.0, 8.0],
            "gross_power_kw": [11.0, 6.0, 9.0],
            "latitude": [50.0] * 3,
            "longitude": [9.0] * 3,
            "commissioned": pd.to_datetime(["2015-03-01", None, "2005-01-01"]),
            "decommissioned": pd.to_datetime([None, None, "2019-01-01"]),
            "main_orientation": ["Süd", "Ost", "Nachgeführt"],
            "main_tilt": ["20 - 40 Grad", "< 20 Grad", "Nachgeführt"],
            "use_area": ["Dach", "Dach", "Freifläche"],
            "snapshot_date": pd.to_datetime(["2024-01-01"] * 3),
        }
    )
    out = r.normalise_mastr_solar(ma)
    assert out["capacity_mw"].tolist() == [0.01, 0.008]
    assert out["azimuth_deg"].iat[0] == 180.0 and out["tilt_deg"].iat[0] == 30.0
    assert out["tracking"].iat[1] == "tracking"

    repd = pd.DataFrame(
        {
            "ref_id": ["1", "2"],
            "technology": ["Wind Onshore", "Solar Photovoltaics"],
            "status": ["Operational", "Awaiting Construction"],
            "capacity_mw": [10.0, 5.0],
            "latitude": [55.0, 55.0],
            "longitude": [-3.0, -3.0],
            "solar_area_m2": [np.nan, 1e4],
            "operational": pd.to_datetime(["2010-01-01", None]),
        }
    )
    out = r.normalise_uk_repd(repd)
    assert out["source_id"].tolist() == ["1"] and out["link_id"].iat[0] == "repd:1"

    dk = pd.DataFrame(
        {
            "gsrn": ["x"],
            "capacity_kw": [3000.0],
            "latitude": [56.0],
            "longitude": [10.0],
            "connected": pd.to_datetime(["2000-01-01"]),
            "deregistered": pd.to_datetime([None]),
            "placement": ["Land"],
            "hub_height_m": [80.0],
            "rotor_diameter_m": [90.0],
        }
    )
    assert r.normalise_dk_ens_wind(dk)["capacity_mw"].iat[0] == 3.0


def test_geometry_sources_and_odbl_normalisers():
    gpd = pytest.importorskip("geopandas")
    sq = shapely.box(10.0, 50.0, 10.001, 50.001)
    grw = gpd.GeoDataFrame(
        {"construction_year": [2017.0, 2021.0], "COUNTRY": ["DEU", "DEU"]},
        geometry=[sq, shapely.box(11, 50, 11.001, 50.001)],
        crs=4326,
    )
    out = r.normalise_grw(grw, "solar")
    assert out["start"].isna().tolist() == [True, False] and out["capacity_estimated"].all()
    assert out["capacity_mw"].iat[0] == pytest.approx(out["area_m2"].iat[0] * r.SOLAR_MW_PER_M2)
    wind = gpd.GeoDataFrame(
        {"construction_year": [2020.0]}, geometry=[shapely.Point(1, 2)], crs=4326
    )
    w = r.normalise_grw(wind, "wind", wind_mw_per_turbine=3.0)
    assert w["capacity_mw"].iat[0] == 3.0 and w["geometry"].iat[0] is None
    kr = gpd.GeoDataFrame({"capacity_mw": [12.0], "unique_id": [7]}, geometry=[sq], crs=4326)
    assert r.normalise_kruitwagen(kr)["capacity_mw"].iat[0] == 12.0

    ukpv = pd.DataFrame(
        {
            "osm_id": ["n1", "w2"],
            "repd_id": [3.0, np.nan],
            "capacity_repd_MWp": [5.0, np.nan],
            "capacity_osm_MWp": [np.nan, 0.01],
            "area_sqm": [100.0, 50.0],
            "latitude": [52.0, 52.1],
            "longitude": [-1.0, -1.1],
            "geometry_wkt": ["POINT (-1 52)", ""],
        }
    )
    out = r.normalise_uk_pv_geo(ukpv)
    assert out["capacity_mw"].tolist() == [5.0, 0.01] and out["link_id"].tolist() == ["repd:3", ""]
    osm = gpd.GeoDataFrame(
        {
            "osm_id": [1, 2],
            "osm_type": ["node", "way"],
            "power": ["generator", "substation"],
            "generator:source": ["wind", None],
            "plant:source": [None, None],
            "output_w": [3e6, np.nan],
            "lon": [8.0, 8.0],
            "lat": [50.0, 50.0],
            "start_date": ["2012-04", None],
        },
        geometry=[shapely.Point(8, 50), shapely.Point(8, 50)],
        crs=4326,
    )
    out = r.normalise_osm_power(osm)
    assert out["technology"].tolist() == ["wind"] and out["capacity_mw"].iat[0] == 3.0


def test_odbl_and_grw_gates(local_config):
    with pytest.raises(PermissionError, match="ODbL"):
        r.load_source("uk_pv_geo", ["2020-01-01"])
    with pytest.raises(PermissionError, match="ODbL"):
        r.load_source("osm_power_features")
    with pytest.raises(PermissionError, match="ambiguous"):
        r.load_source("global_renewables_watch_solar")
    with pytest.raises(FileNotFoundError):
        r.read_register("uk_repd", config=local_config)
    assert "uk_pv_geo" not in r.DEFAULT_SOURCES and "osm_power_features" not in r.DEFAULT_SOURCES


def test_read_register_picks_snapshots(local_config):
    icechunk_xarray = pytest.importorskip("icechunk.xarray")
    prefix = r.STORES["uk_repd"]
    repo = local_config.icechunk_repo(prefix)
    stamps = np.array(["2025-01-01"] * 2 + ["2026-01-01"] * 3, "datetime64[ns]")
    ds = xr.Dataset(
        {
            "capacity_mw": ("snapshot_date", np.arange(5.0)),
            "ref_id": ("snapshot_date", np.array(list("abcde"), object)),
        },
        coords={"snapshot_date": stamps},
    )
    session = repo.writable_session("main")
    icechunk_xarray.to_icechunk(ds, session, mode="w")
    session.commit("t")
    first = r.read_register("uk_repd", ["2025-06-01"], config=local_config)
    assert first["ref_id"].tolist() == ["a", "b"]
    later = r.read_register("uk_repd", ["2025-06-01", "2027-01-01"], config=local_config)
    assert len(later) == 5
    early = r.read_register("uk_repd", ["2020-01-01"], config=local_config)
    assert len(early) == 2
    assert r.read_register(
        "uk_repd", ["2020-01-01"], before_first="none", config=local_config
    ).empty
    assert len(r.read_register("uk_repd", config=local_config, columns=["capacity_mw"])) == 5


def test_odbl_sources_rank_last_and_licences_are_recorded():
    for order in g.PRIORITY.values():
        listed = [x for x in order if x not in g.LICENCE_NOTES or x == "global_renewables_watch"]
        odbl = [x for x in order if x in ("uk_pv_geo", "osm_power_features")]
        assert order[len(order) - len(odbl) :] == tuple(odbl)
        assert listed == [x for x in order if x not in odbl]
    t = table(
        "eia860",
        [{"source_id": "a", "technology": "solar", "capacity_mw": 1.0, "lon": 0.5, "lat": 10.5}],
        country="US",
    )
    ds = g.grid_regular({"eia860": t}, ["2020-01-01"], lon=[0.5, 1.5], lat=[10.5, 9.5])
    assert "eia860: see the source store license attribute" in ds.attrs["source_licenses"]
    assert "ODbL" in ds.attrs["license"]
