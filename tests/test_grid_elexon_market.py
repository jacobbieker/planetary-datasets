"""Elexon market stores: settlement-period time, price frames, stack summaries, vintages, offline."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from planetary_datasets.providers.grid import elexon_market as m


def periods(date: str, count: int) -> list[dict]:
    start = m.sp_start_utc([date], [1]).iloc[0]
    return [
        {
            "settlementDate": date,
            "settlementPeriod": i + 1,
            "startTime": f"{start + i * m.HALF_HOUR:%Y-%m-%dT%H:%M:%S}Z",
            "systemSellPrice": 50.0 + i,
            "systemBuyPrice": 50.0 + i,
            "netImbalanceVolume": 10.0 * i,
            "bsadDefaulted": False,
            "priceDerivationCode": "N",
        }
        for i in range(count)
    ]


@pytest.mark.parametrize(
    ("date", "count", "first", "last"),
    [
        ("2024-03-31", 46, "2024-03-31 00:00", "2024-03-31 22:30"),
        ("2024-10-27", 50, "2024-10-26 23:00", "2024-10-27 23:30"),
        ("2024-07-01", 48, "2024-06-30 23:00", "2024-07-01 22:30"),
    ],
)
def test_settlement_period_start_on_clock_change_days(date, count, first, last):
    sp = m.sp_start_utc([date] * count, range(1, count + 1))
    assert sp.iloc[0] == pd.Timestamp(first)
    assert sp.iloc[-1] == pd.Timestamp(last)
    assert sp.is_unique


def test_system_price_frame_keeps_every_period_of_a_50_period_day():
    frame = m.system_price_frame(periods("2024-10-27", 50))
    assert len(frame) == 50 and frame["settlement_period"].max() == 50
    assert frame["ssp"].iloc[0] == 50.0 and frame["niv"].iloc[1] == 10.0
    assert frame.index.is_unique


def test_netbsad_and_mid_frames():
    nb = m.netbsad_frame(
        [{"settlementDate": "2024-10-27", "settlementPeriod": 50, "buyPricePriceAdjustment": 1.5}]
    )
    assert nb.index[0] == pd.Timestamp("2024-10-27 23:30")
    assert nb["netbsad_buy_price_adjustment"].iloc[0] == 1.5
    mid = m.mid_frame(
        [
            {
                "startTime": "2024-01-01T00:00:00Z",
                "dataProvider": "APXMIDP",
                "price": 49.5,
                "volume": 10.0,
            },
            {
                "startTime": "2024-01-01T00:00:00Z",
                "dataProvider": "N2EXMIDP",
                "price": 0.0,
                "volume": 0.0,
            },
            {
                "startTime": "2024-01-01T00:00:00Z",
                "dataProvider": "OTHER",
                "price": 9.0,
                "volume": 9.0,
            },
        ]
    )
    assert mid.loc["2024-01-01", "mid_apx_price"] == 49.5 and mid["mid_n2ex_volume"].iloc[0] == 0.0
    assert set(mid.columns) == {
        f"mid_{p}_{k}" for p in ("apx", "n2ex") for k in ("price", "volume")
    }


def test_stack_stats_orders_each_side_and_reads_cumulative_price():
    price = np.array([30.0, 10.0, 20.0])
    volume = np.array([600.0, 500.0, 400.0])
    offers = m.stack_stats(price, volume, ascending=True)
    assert offers["price_min"] == 10.0 and offers["price_max"] == 30.0 and offers["mw"] == 1500.0
    assert offers["price_at_1000mw"] == 30.0
    bids = m.stack_stats(price, volume, ascending=False)
    assert bids["price_at_1000mw"] == 20.0 and bids["price_at_5000mw"] != bids["price_at_5000mw"]
    empty = m.stack_stats(np.array([99999.0]), np.array([5.0]), ascending=True)
    assert empty["mw"] == 0.0 and np.isnan(empty["price_min"])


def test_bod_summary_steps_levels_and_drops_placeholders():
    def row(unit, pair, level, offer, bid):
        return {
            "bmUnit": unit, "pairId": pair, "levelFrom": level, "levelTo": level,
            "timeFrom": "2024-01-01T00:00:00Z", "offer": offer, "bid": bid,
        }  # fmt: skip

    rows = [
        row("A", 1, 100, 40.0, 20.0), row("A", 2, 250, 60.0, 20.0),
        row("A", -1, -50, 40.0, 25.0), row("A", -2, -80, 40.0, 10.0),
        row("B", 1, 10, 99999.0, -99999.0),
    ]  # fmt: skip
    out = m.bod_summary(rows + rows[:1]).loc[pd.Timestamp("2024-01-01")]
    assert out["bod_offer_mw"] == 250.0 and out["bod_offer_units"] == 1.0
    assert out["bod_offer_price_min"] == 40.0 and out["bod_offer_price_max"] == 60.0
    assert out["bod_bid_mw"] == 80.0 and out["bod_bid_price_max"] == 25.0


def test_boalf_summary_counts_by_period_of_time_from():
    rows = [
        {"acceptanceNumber": 1, "bmUnit": "A", "timeFrom": "2024-01-01T00:10:00Z", "levelFrom": 0, "levelTo": 10, "soFlag": True},
        {"acceptanceNumber": 2, "bmUnit": "B", "timeFrom": "2024-01-01T00:20:00Z", "levelFrom": 5, "levelTo": -5, "soFlag": False},
        {"acceptanceNumber": 3, "bmUnit": "A", "timeFrom": "2024-01-01T00:40:00Z", "levelFrom": 0, "levelTo": 1, "soFlag": False},
    ]  # fmt: skip
    out = m.boalf_summary(rows)
    first = out.loc[pd.Timestamp("2024-01-01 00:00")]
    assert first["boalf_acceptances"] == 2 and first["boalf_units"] == 2
    assert first["boalf_so_flagged"] == 1 and first["boalf_abs_delta_mw"] == 20


def test_prices_dataset_has_46_periods_on_spring_day_and_nan_gaps():
    start, end = pd.Timestamp("2024-03-31 00:00"), pd.Timestamp("2024-03-31 23:00")
    frame = m.system_price_frame(periods("2024-03-31", 46))
    ds = m.build_prices_dataset(start, end, {"disebsp": frame})
    assert ds.sizes["time"] == 46 and np.isfinite(ds["ssp"].values).all()
    assert (ds["settlement_period"].values == np.arange(1, 47)).all()
    assert ds["ssp"].attrs["units"] == "GBP/MWh" and "BMRS" in ds.attrs["attribution"]
    wider = m.build_prices_dataset(start, end + pd.Timedelta(1, "h"), {"disebsp": frame})
    assert wider.sizes["time"] == 48 and np.isnan(wider["ssp"].values[-1])


def test_forecast_rows_per_dataset():
    ndf = m.forecast_rows(
        "NDF",
        [{"publishTime": "2024-03-31T09:46:00Z", "startTime": "2024-03-31T10:00:00Z", "demand": 22700, "settlementPeriod": 21}],
    )  # fmt: skip
    assert ndf["series"].iloc[0] == "ndf_demand" and ndf["publish_time"].iloc[0] == pd.Timestamp(
        "2024-03-31 09:46"
    )
    lolp = m.forecast_rows(
        "LOLPDRM",
        [{"publishTime": "2024-03-31T08:35:06Z", "startTime": "2024-03-31T22:00:00Z", "lossOfLoadProbability": 0.1, "deratedMargin": 5000.0, "settlementPeriod": 45}],
    )  # fmt: skip
    assert sorted(lolp["series"]) == ["derated_margin", "lolp"]
    ocn = m.forecast_rows(
        "OCNMFD2",
        [{"publishTime": "2024-03-31T09:00:00Z", "forecastDate": "2024-04-02", "margin": 11780}],
    )
    assert (
        ocn["target_time"].iloc[0] == pd.Timestamp("2024-04-02")
        and ocn["series"].iloc[0] == "ocnmfd2_margin"
    )
    dgws = m.forecast_rows(
        "DGWS",
        [{"publishTime": "2024-03-30T16:45:09Z", "startTime": "2024-03-31T23:30:00Z", "psrType": "Wind Offshore", "quantity": 5456.6, "documentRevisionNumber": 2, "settlementPeriod": 2}],
    )  # fmt: skip
    assert dgws["series"].iloc[0] == "dgws_wind_offshore" and dgws["revision"].iloc[0] == 2
    assert m.forecast_rows("WINDFOR", []).empty


def test_forecast_dataset_keeps_vintages_dedupes_and_clips_to_month():
    def vintage(pub, demand):
        return {
            "publishTime": pub,
            "startTime": "2024-03-31T10:00:00Z",
            "demand": demand,
            "settlementPeriod": 21,
        }

    rows = [
        vintage("2024-03-31T08:46:00Z", 22000),
        vintage("2024-03-31T09:16:00Z", 22500),
        vintage("2024-03-31T09:16:00Z", 22500),
        vintage("2024-04-01T00:16:00Z", 22700),
    ]
    table = m.forecast_rows("NDF", rows)
    ds = m.build_forecast_dataset(pd.Timestamp("2024-03-01"), pd.Timestamp("2024-04-01"), table)
    assert ds.sizes["time"] == 2
    assert list(ds["value"].values) == [22000.0, 22500.0]
    assert (ds["target_time"].values == np.datetime64("2024-03-31T10:00")).all()
    assert ds["time"].values[0] < ds["time"].values[1]
    assert "license" in ds.attrs and "series_units" in ds.attrs


def test_remit_dataset_keeps_every_revision():
    base = {
        "mrid": "M1", "publishTime": "2024-03-31T08:48:08Z", "assetId": "T_X", "fuelType": "Fossil Gas",
        "normalCapacity": 465.0, "availableCapacity": 0.0, "unavailableCapacity": 424.0,
        "eventStartTime": "2024-03-31T10:36:28Z", "eventEndTime": "2024-03-31T16:39:50Z",
    }  # fmt: skip
    rows = [
        {**base, "revisionNumber": 4},
        {
            **base,
            "revisionNumber": 5,
            "publishTime": "2024-03-31T08:49:10Z",
            "availableCapacity": 40.0,
        },
        {
            **base,
            "revisionNumber": 5,
            "publishTime": "2024-03-31T08:49:10Z",
            "availableCapacity": 40.0,
        },
    ]
    ds = m.build_remit_dataset(pd.Timestamp("2024-03-01"), pd.Timestamp("2024-04-01"), rows)
    assert list(ds["revision"].values) == [4, 5]
    assert list(ds["available_capacity_mw"].values) == [0.0, 40.0]
    assert ds["event_start"].values[0] == np.datetime64("2024-03-31T10:36:28")
    assert ds["asset_id"].dtype.kind == "U"


def test_prices_provider_rejects_a_partial_month(monkeypatch, tmp_path):
    start = pd.Timestamp("2024-03-01")
    frame = m.system_price_frame(periods("2024-03-30", 48))
    pd.to_pickle({"disebsp": frame}, tmp_path / "x.pkl")
    provider = m.ElexonPricesProvider.__new__(m.ElexonPricesProvider)
    with pytest.raises(m.IncompleteMonthError):
        provider.process([str(tmp_path / "x.pkl")], start)


def test_before_history_nothing_to_fetch(tmp_path):
    for cls in (m.ElexonPricesProvider, m.ElexonForecastsProvider, m.ElexonRemitProvider):
        assert cls.__new__(cls).fetch(pd.Timestamp("2015-06-01"), tmp_path) == []


def test_bod_non_monotone_levels_add_no_volume():
    def row(pair, level, offer):
        return {"bmUnit": "A", "pairId": pair, "levelFrom": level, "levelTo": level, "timeFrom": "2024-01-01T00:00:00Z", "offer": offer, "bid": 0.0}  # fmt: skip

    out = m.bod_summary([row(1, 9, 10.0), row(2, 40, 20.0), row(3, 34, 30.0), row(4, 50, 40.0)])
    assert out["bod_offer_mw"].iloc[0] == 50.0
    assert out["bod_offer_price_max"].iloc[0] == 40.0


def test_boalf_counts_acceptances_not_level_rows():
    row = {"acceptanceNumber": 1, "bmUnit": "A", "timeFrom": "2024-01-01T00:00:00Z", "soFlag": True}
    out = m.boalf_summary(
        [{**row, "levelFrom": 0, "levelTo": 5}, {**row, "levelFrom": 5, "levelTo": 9}]
    )
    assert out["boalf_acceptances"].iloc[0] == 1 and out["boalf_so_flagged"].iloc[0] == 1


def test_early_month_without_bod_still_has_the_full_schema():
    start, end = pd.Timestamp("2016-01-05"), pd.Timestamp("2016-01-06")
    ds = m.build_prices_dataset(
        start, end, {"disebsp": m.system_price_frame(periods("2016-01-05", 48))}
    )
    assert set(m.PRICE_COLUMNS) <= set(ds.data_vars)
    assert np.isnan(ds["bod_offer_mw"].values).all()


def test_tail_gap_rejects_the_month(tmp_path):
    frame = m.system_price_frame(periods("2024-03-30", 48)).iloc[:-30]
    path = tmp_path / "x.pkl"
    pd.to_pickle({"disebsp": frame}, path)
    provider = m.ElexonPricesProvider.__new__(m.ElexonPricesProvider)
    with pytest.raises(m.IncompleteMonthError):
        provider.process([str(path)], pd.Timestamp("2024-03-30"))
