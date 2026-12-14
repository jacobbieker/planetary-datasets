"""CAL FIRE FRAP perimeters into the shared fire layout."""

from __future__ import annotations

import datetime as dt

import numpy as np
import pandas as pd
from shapely.geometry import box

from planetary_datasets.fire import schema
from planetary_datasets.providers.fire import frap

NOW = dt.datetime(2026, 12, 14)


def ms(text):
    return pd.Timestamp(text).value // 1_000_000


def test_rows_map_ids_dates_and_collection_methods():
    frame = pd.DataFrame(
        {
            "OBJECTID": [1, 2, 3],
            "YEAR_": [2025, 1950, None],
            "UNIT_ID": ["LPF", "LAC", ""],
            "FIRE_NAME": ["GIFFORD", "OLD", "NAMELESS"],
            "INC_NUM": ["00002181", None, None],
            "IRWINID": ["{08a6358f-8301}", None, None],
            "ALARM_DATE": [ms("2025-08-01"), None, None],
            "CONT_DATE": [ms("2025-10-14"), None, None],
            "C_METHOD": [3, 1, None],
            "CAUSE": [14, 1, None],
            "OBJECTIVE": [1, 1, None],
            "AGENCY": ["USF", "CCO", None],
            "GIS_ACRES": [131613.5, 10.0, 1.0],
            "Shape__Area": [7.9e8, 4.0e4, 4.0e3],
        }
    )
    frame.columns = [c.lower() for c in frame.columns]
    rows = frap.perimeter_rows(frame, NOW)
    assert list(rows["fire_id"]) == ["08A6358F-8301", "1950|OLD", "-1|NAMELESS"]
    assert rows["time"].iloc[0] == pd.Timestamp("2025-10-14") and rows["time"].isna().sum() == 2
    assert rows["time_start"].iloc[0] == pd.Timestamp("2025-08-01")
    assert list(rows["method"]) == [
        schema.METHODS["airborne_infrared"],
        schema.METHODS["ground"],
        schema.METHODS["unknown"],
    ]
    assert np.isclose(rows["area_km2_reported"].iloc[0], 131613.5 * 0.0040468564224)
    assert rows["src_version"].nunique() == 3
    ds = schema.perimeters_dataset(rows, [box(-120, 34, -119.9, 34.1)] * 3, "frap")
    assert (ds["kind"].values == schema.PERIMETER_KINDS["final"]).all()
