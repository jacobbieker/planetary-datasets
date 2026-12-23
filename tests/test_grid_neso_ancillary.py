"""NESO ancillary results and balancing costs: era parsers, UTC/EFA mapping, merge, offline."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from planetary_datasets.providers.grid import neso_ancillary as m


def write(path, header, rows):
    path.write_text(header + "\n" + "\n".join(",".join(map(str, r)) for r in rows) + "\n")
    return path


EAC_UNIT = "registeredAuctionParticipant,auctionUnit,serviceType,auctionProduct,executedQuantity,clearingPrice,deliveryStart,deliveryEnd,technologyType,postCode,unitResultID"
EAC_SUM = "auctionID,auctionProduct,serviceType,deliveryStart,deliveryEnd,clearedVolume,clearingPrice,linkedServiceWindowID"
OLD_SUM = "Service,EFA Date,Delivery Start,Delivery End,EFA,Cleared Volume,Clearing Price"
OLD_UNIT = "Company,Unit Name,EFA Date,Delivery Start,Delivery End,EFA,Service,Cleared Volume,Clearing Price,Technology Type,Location,Cancelled"
BIDS = "Market Name,Delivery Date,Unique bid number,Response Unit,Unit type,Agent or Applicant,Related Entity,Volume offered,Volume Accepted,Delivery Start UTC,Delivery End UTC,Service Duration,Availability Fee,Total Cost,RTM or no RTM,Accepted or Rejected,Rejection code,Technology Type"


def test_local_to_utc_on_clock_change_days():
    got = m.local_to_utc(["2022-03-27 23:00", "2022-10-30 03:00", "2022-01-10 23:00"])
    assert list(got) == [
        pd.Timestamp("2022-03-27 22:00"),
        pd.Timestamp("2022-10-30 03:00"),
        pd.Timestamp("2022-01-10 23:00"),
    ]


def test_efa_block_and_date_follow_local_time():
    start = pd.Series(
        pd.to_datetime(
            ["2025-10-25 22:00", "2025-10-26 03:00", "2025-10-26 19:00", "2025-12-01 23:00"]
        )
    )
    date, block = m.efa_of(start)
    assert list(block) == [1, 2, 6, 1]
    assert list(date) == [
        pd.Timestamp(d) for d in ("2025-10-26", "2025-10-26", "2025-10-26", "2025-12-02")
    ]


def test_eac_unit_and_summary_rows(tmp_path):
    unit = write(
        tmp_path / "u.csv", EAC_UNIT,
        [["ACME LTD", "U-1", "Quick Reserve", "PQR", "12.5", "3.25", "2026-04-01T06:00:00", "2026-04-01T06:30:00", "Battery", "AB1 2CD", "2661#||#565#||#PQR#||#9"]],
    )  # fmt: skip
    df = m.read_eac(unit, "unit", "eac")
    assert df.loc[0, "auction_id"] == 2661 and df.loc[0, "volume_mw"] == 12.5
    assert df.loc[0, "unit"] == "U-1" and df.loc[0, "row_type"] == "unit"
    summ = write(
        tmp_path / "s.csv",
        EAC_SUM,
        [
            [
                "2661",
                "DRH",
                "Response",
                "2026-03-31T22:00:00",
                "2026-04-01T02:00:00",
                "500",
                "-9.19",
                "",
            ]
        ],
    )
    s = m.read_eac(summ, "summary", "eac")
    assert s.loc[0, "price"] == -9.19 and s.loc[0, "time"] == pd.Timestamp("2026-03-31 22:00")


def test_2021_results_are_local_time_converted(tmp_path):
    summ = write(
        tmp_path / "s.csv",
        OLD_SUM,
        [["DCH", "2021-09-16", "2021-09-15T23:00:00", "2021-09-16T03:00:00", "1", "100", "17"]],
    )
    df = m.read_dc_results(summ, "summary")
    assert df.loc[0, "time"] == pd.Timestamp("2021-09-15 22:00")
    assert df.loc[0, "delivery_end"] == pd.Timestamp("2021-09-16 02:00")
    assert df.loc[0, "service"] == "Response"
    unit = write(
        tmp_path / "u.csv",
        OLD_UNIT,
        [
            [
                "ACME",
                "U-1",
                "2021-12-10",
                "2021-12-09T23:00:00",
                "2021-12-10T03:00:00",
                "1",
                "DCL",
                "5",
                "17",
                "NA",
                "",
                "",
            ]
        ],
    )
    u = m.read_dc_results(unit, "unit")
    assert (
        u.loc[0, "time"] == pd.Timestamp("2021-12-09 23:00") and u.loc[0, "participant"] == "ACME"
    )


def test_dc_bids_accepted_and_rejected(tmp_path):
    path = write(
        tmp_path / "b.csv", BIDS,
        [["DC LF", "2021-03-28", "id1", "U", "BM", "Agent", "N/A", "49", "49", "2021-03-27T23:00:00", "2021-03-28T22:00:00", "23", "15.03", "1000", "RTM", "Accepted", "", "Battery"],
         ["Withdraw", "2021-03-28", "id2", "U", "BM", "Agent", "N/A", "10", "0", "2021-03-27T23:00:00", "2021-03-28T22:00:00", "23", "0", "0", "RTM", "Rejected", "", "Battery"]],
    )  # fmt: skip
    df = m.read_dc_bids(path)
    assert list(df["product"]) == ["DCL", "Withdraw"] and list(df["accepted"]) == [1, 0]
    assert df.loc[0, "offered_mw"] == 49 and df.loc[0, "price"] == 15.03


def test_build_dataset_dedups_clips_and_guards_widths(tmp_path):
    summ = write(
        tmp_path / "s.csv", EAC_SUM,
        [["1", "DCH", "Response", "2026-04-01T02:00:00", "2026-04-01T06:00:00", "5", "1.5", ""],
         ["1", "DCH", "Response", "2026-04-01T02:00:00", "2026-04-01T06:00:00", "5", "1.5", ""],
         ["1", "DCH", "Response", "2026-05-01T02:00:00", "2026-05-01T06:00:00", "5", "1.5", ""]],
    )  # fmt: skip
    rows = m.read_eac(summ, "summary", "eac")
    ds = m.build_ancillary_dataset(
        pd.Timestamp("2026-04-01"), pd.Timestamp("2026-05-01"), rows.iloc[:2]
    )
    assert ds.sizes["time"] == 1 and ds["efa_block"].item() == 2 and ds["product"].item() == "DCH"
    assert ds["price"].dtype == np.float32
    bad = rows.iloc[:1].copy()
    bad["unit"] = "x" * 100
    with pytest.raises(ValueError):
        m.build_ancillary_dataset(pd.Timestamp("2026-04-01"), pd.Timestamp("2026-05-01"), bad)


@pytest.mark.parametrize(
    ("date", "count", "last"),
    [
        ("2024-03-31", 46, "2024-03-31 22:30"),
        ("2024-10-27", 50, "2024-10-27 23:30"),
        ("2024-07-01", 48, "2024-07-01 22:30"),
    ],
)
def test_settlement_periods_to_utc(date, count, last):
    sp = m.sp_start_utc([date] * count, range(1, count + 1))
    assert sp.is_unique and sp.iloc[-1] == pd.Timestamp(last)


def test_bm_cost_columns_in_both_spellings(tmp_path):
    cost = write(
        tmp_path / "c.csv",
        "SETT_DATE,SETT_PERIOD,Energy Imbalance,Frequency Control,Positive Reserve,Constraints,Negative Reserve,Other",
        [["2024-10-27", 50, 1, 2, 3, 4, 5, 6]],
    )
    df = m.read_bm_costs(cost, "cost")
    assert (
        df.loc[0, "time"] == pd.Timestamp("2024-10-27 23:30") and df.loc[0, "cost_constraints"] == 4
    )
    vol = write(
        tmp_path / "v.csv",
        "SETT_DATE,SETT_PERIOD,Energy Imbalance MWh,Constraint Offers MWh",
        [["2024-10-27", 1, 7, 8]],
    )
    v = m.read_bm_costs(vol, "volume")
    assert v.loc[0, "volume_constraint_offers"] == 8
    new = write(
        tmp_path / "n.csv",
        "Settlement Date,Settlement Period,BSUoS Tariff_GBP per MWh,Volume_MWh,BSUoS Total Recovery_GBP,Run Type,Actual BSUoS Cost_GBP",
        [["2026-04-01", 1, 13.74, 100, 1374, "II", 2000]],
    )
    n = m.read_bm_costs(new, "bsuos")
    assert (
        n.loc[0, "bsuos_price_ii"] == pytest.approx(13.74)
        and n.loc[0, "bsuos_actual_cost_ii"] == 2000
    )
    old = write(
        tmp_path / "o.csv",
        "Settlement Day,Settlement Period,BSUoS Price GBP per MWh,Half-hourly Charge,Total Daily BSUoS Charge,Run Type",
        [["2017-04-01T00:00:00", 1, 1.68, 36104.62, 1946056.15, "RF"]],
    )
    o = m.read_bm_costs(old, "bsuos")
    assert o.loc[0, "bsuos_charge_rf"] == pytest.approx(36104.62) and "bsuos_price_rf" in o


def test_bm_costs_provider_merges_runs_and_flags_incomplete(tmp_path, local_config):
    times = pd.date_range("2024-01-01", "2024-02-01", freq="30min", inclusive="left")
    days = times.normalize()
    periods = ((times - days) // pd.Timedelta(30, "min")) + 1
    frame = pd.DataFrame({"SETT_DATE": days.strftime("%Y-%m-%d"), "SETT_PERIOD": periods})
    for c in (
        "Energy Imbalance",
        "Frequency Control",
        "Positive Reserve",
        "Constraints",
        "Negative Reserve",
        "Other",
    ):
        frame[c] = 1.0
    costs = tmp_path / "cost__a.csv"
    frame.to_csv(costs, index=False)
    ii = pd.DataFrame(
        {
            "Settlement Date": frame["SETT_DATE"],
            "Settlement Period": periods,
            "BSUoS Tariff_GBP per MWh": 9.5,
            "Run Type": "II",
        }
    )
    ii_path = tmp_path / "bsuos__b.csv"
    ii.to_csv(ii_path, index=False)
    provider = m.NesoBmCostsProvider()
    ds = provider.process([str(costs), str(ii_path)], pd.Timestamp("2024-01-01"))
    assert ds.sizes["time"] == len(times) and int(ds["published"].sum()) == len(times)
    assert (
        float(ds["bsuos_price_ii"].mean()) == pytest.approx(9.5)
        and np.isnan(ds["bsuos_price_rf"]).all()
    )
    short = tmp_path / "short" / "cost__a.csv"
    short.parent.mkdir()
    frame.iloc[:100].to_csv(short, index=False)
    with pytest.raises(m.IncompleteMonthError):
        provider.process([str(short)], pd.Timestamp("2024-01-01"))


def test_ancillary_provider_incomplete_month(tmp_path, local_config):
    summ = write(
        tmp_path / "summary__eac__x.csv",
        EAC_SUM,
        [["1", "DCH", "Response", "2026-04-01T02:00:00", "2026-04-01T06:00:00", "5", "1.5", ""]],
    )
    with pytest.raises(m.IncompleteMonthError):
        m.NesoAncillaryProvider().process([str(summ)], pd.Timestamp("2026-04-01"))
    late = write(
        tmp_path / "summary__eac__y.csv",
        EAC_SUM,
        [["1", "DCH", "Response", "2026-04-30T19:00:00", "2026-04-30T23:00:00", "5", "1.5", ""]],
    )
    ds = m.NesoAncillaryProvider().process([str(late)], pd.Timestamp("2026-04-01"))
    assert ds.sizes["time"] == 1


def test_half_hour_duration_survives_store_round_trip(local_config, tmp_path):
    """The first chunk holding only hour-aligned ends must not pin an hourly encoding."""
    first = write(
        tmp_path / "a.csv",
        EAC_SUM,
        [["1", "DCH", "Response", "2026-04-02T02:00:00", "2026-04-02T06:00:00", "5", "1.5", ""]],
    )
    second = write(
        tmp_path / "b.csv",
        EAC_SUM,
        [
            [
                "2",
                "PQR",
                "Quick Reserve",
                "2026-05-02T06:00:00",
                "2026-05-02T06:30:00",
                "5",
                "1.5",
                "",
            ]
        ],
    )
    provider = m.NesoAncillaryProvider()
    for path, month in ((first, "2026-04-01"), (second, "2026-05-01")):
        rows = m.read_eac(path, "summary", "eac")
        provider.write_to_icechunk(
            provider.get_icechunk_repo(),
            m.build_ancillary_dataset(
                pd.Timestamp(month), pd.Timestamp(month) + pd.offsets.MonthBegin(1), rows
            ),
        )
    import xarray as xr

    ds = xr.open_zarr(
        provider.get_icechunk_repo().readonly_session("main").store, consolidated=False
    )
    assert list(ds["duration_min"].values.astype(float)) == [240, 30]


def test_same_key_from_two_eras_keeps_the_priority_source():
    def rows(source, price):
        df = m._frame(
            1, row_type="summary", product="DCH", service="Response", source=source,
            time=pd.Timestamp("2023-11-02 23:00"), delivery_end=pd.Timestamp("2023-11-03 03:00"),
            price=price, volume_mw=5.0, auction_id=np.int32(1),
        )  # fmt: skip
        return df

    both = pd.concat([rows("dc_2021_2023", 9.0), rows("eac", 1.5)], ignore_index=True)
    ds = m.build_ancillary_dataset(pd.Timestamp("2023-11-01"), pd.Timestamp("2023-12-01"), both)
    assert ds.sizes["time"] == 1 and ds["source"].item() == "eac" and ds["price"].item() == 1.5


def test_cancelled_dc_unit_rows_are_dropped(tmp_path):
    row = ["ACME", "U-1", "2021-12-10", "2021-12-09T23:00:00", "2021-12-10T03:00:00", "1", "DCL", "5", "17", "NA", "", ""]
    cancelled = [*row[:-1], "TRUE"]
    path = write(tmp_path / "u.csv", OLD_UNIT, [row, cancelled])
    assert len(m.read_dc_results(path, "unit")) == 1


def test_local_times_in_the_repeated_hour_are_dropped_not_fatal(tmp_path):
    path = write(
        tmp_path / "s.csv", OLD_SUM,
        [["DCH", "2022-10-30", "2022-10-30T01:30:00", "2022-10-30T03:00:00", "1", "100", "17"],
         ["DCH", "2022-10-30", "2022-10-30T03:00:00", "2022-10-30T07:00:00", "2", "100", "17"]],
    )  # fmt: skip
    df = m.read_dc_results(path, "summary")
    assert list(df["time"]) == [pd.Timestamp("2022-10-30 03:00")]


def test_missing_delivery_end_is_flagged_not_fatal():
    df = m._frame(
        1, row_type="bid", product="DCL", service="Response", source="dc_bids_2020",
        time=pd.Timestamp("2020-10-01 22:00"), delivery_end=pd.NaT,
    )  # fmt: skip
    ds = m.build_ancillary_dataset(pd.Timestamp("2020-10-01"), pd.Timestamp("2020-11-01"), df)
    assert ds["duration_min"].item() == -1


def test_unexpected_bsuos_run_type_raises(tmp_path):
    header = "Settlement Date,Settlement Period,BSUoS Tariff_GBP per MWh,Run Type"
    odd = write(tmp_path / "o.csv", header, [["2026-04-01", 1, 13.74, "Interim"]])
    with pytest.raises(ValueError, match="run type"):
        m.read_bm_costs(odd, "bsuos")
    none = write(tmp_path / "n.csv", header.replace(",Run Type", ""), [["2026-04-01", 1, 13.74]])
    with pytest.raises(ValueError, match="Run Type"):
        m.read_bm_costs(none, "bsuos")


def test_distinct_rows_of_one_source_with_the_same_key_are_kept():
    def row(volume):
        return m._frame(
            1, row_type="unit", product="DCL", service="Response", source="dc_2021_2023",
            unit="U-1", time=pd.Timestamp("2021-12-09 23:00"),
            delivery_end=pd.Timestamp("2021-12-10 03:00"), volume_mw=volume, auction_id=np.int32(-1),
        )  # fmt: skip

    both = pd.concat([row(5.0), row(7.0)], ignore_index=True)
    ds = m.build_ancillary_dataset(pd.Timestamp("2021-12-01"), pd.Timestamp("2022-01-01"), both)
    assert ds.sizes["time"] == 2


def test_mixed_bsuos_run_types_in_one_file_raise(tmp_path):
    header = "Settlement Date,Settlement Period,BSUoS Tariff_GBP per MWh,Run Type"
    mixed = write(tmp_path / "m.csv", header, [["2026-04-01", 1, 1.0, "II"], ["2026-04-01", 2, 1.0, "SF"]])
    with pytest.raises(ValueError, match="several"):
        m.read_bm_costs(mixed, "bsuos")
