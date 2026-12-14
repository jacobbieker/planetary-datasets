"""NIFC perimeters (WFIGS, GeoMAC, the history view) into the shared fire layout."""

from __future__ import annotations

import datetime as dt

import numpy as np
import pandas as pd
from shapely.geometry import box

from planetary_datasets.fire import schema, store
from planetary_datasets.providers.fire import agency, nifc

NOW = dt.datetime(2026, 12, 14, 6)


def ms(text):
    return pd.Timestamp(text).value // 1_000_000


def wfigs_frame(rows):
    return pd.DataFrame(
        [
            {
                "OBJECTID": oid,
                "GlobalID": f"g{oid}",
                "poly_SourceGlobalID": f"{{S{oid}}}",
                "poly_IRWINID": irwin,
                "attr_UniqueFireIdentifier": "2026-CACDD-011663",
                "poly_IncidentName": "PULLEN CREEK",
                "poly_PolygonDateTime": when,
                "attr_FireDiscoveryDateTime": ms("2026-07-01T10:00"),
                "poly_FeatureCategory": category,
                "poly_MapMethod": method,
                "poly_GISAcres": 100.0,
                "attr_IncidentTypeCategory": "WF",
                "poly_DateCurrent": None,
                "Shape__Area": area,
                "Shape__Length": 1.0,
            }
            for oid, irwin, when, category, method, area in rows
        ]
    )


def test_wfigs_rows_map_ids_times_kinds_and_methods():
    frame = wfigs_frame(
        [
            (
                1,
                "{efb046e9-ce8c}",
                ms("2026-07-02T03:00"),
                "Wildfire Daily Fire Perimeter",
                "IR Image Interpretation",
                0.5,
            ),
            (2, None, -55_000_000_000_000, "Wildfire Final Fire Perimeter", "GPS-Walked", 0.5),
            (3, " ", ms("2030-07-02"), "Prescribed Fire", "GPS-Flight", 0.5),
        ]
    )
    frame.columns = [c.lower() for c in frame.columns]
    rows = nifc.wfigs_rows(frame, "WFIGS_Interagency_Perimeters", NOW)
    assert list(rows["fire_id"]) == ["EFB046E9-CE8C", "2026-CACDD-011663", "2026-CACDD-011663"]
    assert rows["time"].iloc[0] == pd.Timestamp("2026-07-02T03:00")
    # Year 0202 and 2030 are slips: no time rather than a wrong one.
    assert rows["time"].iloc[1:].isna().all()
    assert list(rows["kind"]) == [0, 1, 0]
    assert list(rows["method"]) == [
        schema.METHODS["airborne_infrared"],
        schema.METHODS["ground"],
        schema.METHODS["unknown"],
    ]
    assert np.isclose(rows["area_km2_reported"].iloc[0], 0.40468564224)
    assert rows["src_version"].nunique() == 3


def test_history_dates_are_strings_and_rows_final():
    frame = pd.DataFrame(
        {
            "IRWINID": [None, None],
            "UNQE_FIRE_ID": ["2013-NMLNF-000015", "2013-NMLNF-000016"],
            "INCIDENT": ["Read", "Other"],
            "GIS_ACRES": [10.92, 1.0],
            "DATE_CUR": ["20140201000000", "99991231000000"],
            "FIRE_YEAR_INT": [2013, None],
            "FEATURE_CA": ["Wildfire Final Fire Perimeter", "Wildfire"],
            "MAP_METHOD": ["GPS - Uncorrected Data", "Infrared Interpretation"],
            "GlobalID": ["a", "b"],
        }
    )
    frame.columns = [c.lower() for c in frame.columns]
    rows = nifc.history_rows(frame, "History", NOW)
    assert rows["time"].iloc[0] == pd.Timestamp("2014-02-01") and pd.isna(rows["time"].iloc[1])
    assert (rows["kind"] == schema.PERIMETER_KINDS["final"]).all()
    assert list(rows["method"]) == [schema.METHODS["ground"], schema.METHODS["airborne_infrared"]]
    assert list(rows["src_fire_year"]) == [2013, -1]


def fake_service(monkeypatch, frames):
    """Serve ``frames[i]`` on the i-th listing; shapes are unit boxes by object id."""
    calls = iter(frames)
    current = {}
    shape_requests = []

    def object_ids(layer, where="1=1", session=None):
        current["frame"] = next(calls)
        return "OBJECTID", sorted(current["frame"]["OBJECTID"])

    def attributes(layer, ids, fields="*", session=None):
        return current["frame"].copy()

    def shapes(layer, id_field, ids, session=None):
        shape_requests.append(list(ids))
        yield {oid: (None if oid == 99 else box(-120, 40, -119.9, 40.1)) for oid in ids}

    monkeypatch.setattr(agency.arcgis, "object_ids", object_ids)
    monkeypatch.setattr(agency.arcgis, "attributes", attributes)
    monkeypatch.setattr(agency.arcgis, "shapes", shapes)
    return shape_requests


def test_live_copy_keeps_each_version_once(local_config, monkeypatch):
    first = wfigs_frame(
        [
            (1, "{A}", ms("2026-07-02"), "Wildfire Daily Fire Perimeter", "Mixed Methods", 0.5),
            (99, "{B}", ms("2026-07-02"), "Wildfire Daily Fire Perimeter", "Mixed Methods", 0.5),
        ]
    )
    # Next copy: fire A grew (same row, new time and shape); B still has no shape.
    second = wfigs_frame(
        [
            (1, "{A}", ms("2026-07-03"), "Wildfire Final Fire Perimeter", "Mixed Methods", 0.9),
            (99, "{B}", ms("2026-07-02"), "Wildfire Daily Fire Perimeter", "Mixed Methods", 0.5),
        ]
    )
    requested = fake_service(monkeypatch, [first, second, second])
    assert nifc.run("wfigs", local_config, NOW) == 1
    assert nifc.run("wfigs", local_config, NOW + dt.timedelta(hours=6)) == 1
    assert nifc.run("wfigs", local_config, NOW + dt.timedelta(hours=12)) == 0
    # B, shapeless, is asked for each time; A's unchanged version is not asked for again.
    assert requested == [[1, 99], [1, 99], [99]]
    repo = store.repo("perimeters", "wfigs", local_config)
    ds = store.open_layer(repo)
    assert list(ds["fire_id"].values) == ["A", "A"]
    assert list(ds["kind"].values) == [0, 1]
    assert {"2026-12-14T06", "2026-12-14T12", "2026-12-14T18"} <= store.written(repo)
    assert ds.attrs["source"] == "wfigs"


def test_frozen_source_is_copied_once_per_service(local_config, monkeypatch):
    frame = pd.DataFrame(
        {
            "OBJECTID": [1, 2],
            "incidentname": ["Ant Park", "Other"],
            "uniquefireidentifier": ["2003-MTLCF-000047", "2003-MTLCF-000048"],
            "perimeterdatetime": [ms("2003-08-27T14:00"), ms("2003-08-28")],
            "gisacres": [5546.3, 1.0],
            "mapmethod": ["GPS-Unknown Travel Method", "Infrared Image"],
            "latest": ["Y", "N"],
        }
    )
    monkeypatch.setattr(
        nifc,
        "SOURCES",
        {
            **nifc.SOURCES,
            "geomac": nifc.dataclasses.replace(
                nifc.SOURCES["geomac"], services=("Historic_Geomac_Perimeters_2003",)
            ),
        },
    )
    fake_service(monkeypatch, [frame])
    assert nifc.run("geomac", local_config, NOW) == 2
    assert nifc.run("geomac", local_config, NOW) == 0  # no listing asked for: ledgered
    ds = store.open_layer(store.repo("perimeters", "geomac", local_config))
    assert list(ds["fire_id"].values) == ["2003-MTLCF-000047", "2003-MTLCF-000048"]
    assert list(ds["src_latest"].values) == ["Y", "N"]
    assert ds["time"].values[0] == np.datetime64("2003-08-27T14:00")
