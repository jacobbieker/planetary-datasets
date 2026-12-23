"""Offline tests for the OpenFEMA providers. No network: API pages are synthesised."""

from __future__ import annotations

import pandas as pd
import pytest
from helpers import read_store

from planetary_datasets.providers.observations import openfema

CLAIMS = [
    {
        "id": 3,
        "dateOfLoss": "2017-08-30T00:00:00.000Z",
        "yearOfLoss": 2017,
        "state": "TX",
        "countyCode": "48201",
        "amountPaidOnBuildingClaim": 25000.5,
        "primaryResidenceIndicator": True,
        "waterDepth": 12,
        "latitude": 29.8,
        "longitude": -95.4,
        "asOfDate": "2026-11-16T00:00:00.000Z",
        "causeOfDamage": "1",
    },
    {
        "id": 1,
        "dateOfLoss": "2017-02-01T00:00:00.000Z",
        "yearOfLoss": 2017,
        "state": "LA",
        "primaryResidenceIndicator": False,
        "amountPaidOnBuildingClaim": None,
    },
    # Outside the partition year: clipped.
    {"id": 2, "dateOfLoss": "2018-01-02T00:00:00.000Z", "yearOfLoss": 2018, "state": "FL"},
    # No date of loss: dropped.
    {"id": 4, "dateOfLoss": None, "yearOfLoss": 2017, "state": "MS"},
]
DECLARATIONS = [
    {
        "femaDeclarationString": "DR-4332-TX",
        "disasterNumber": 4332,
        "state": "TX",
        "declarationType": "DR",
        "declarationDate": "2017-08-25T00:00:00.000Z",
        "ihProgramDeclared": True,
        "paProgramDeclared": False,
        "designatedArea": "Harris (County)",
        "lastIAFilingDate": None,
        "id": "aaa",
    }
]


def write_pages(provider, tmp_path, rows):
    path = tmp_path / "in.jsonl"
    import json

    path.write_text("\n".join(json.dumps(r) for r in rows))
    return [str(path)]


def test_snake_case():
    assert openfema.snake("amountPaidOnIncreasedCostOfComplianceClaim") == (
        "amount_paid_on_increased_cost_of_compliance_claim"
    )
    assert openfema.snake("ihProgramDeclared") == "ih_program_declared"
    assert openfema.snake("nfipRatedCommunityNumber") == "nfip_rated_community_number"


def test_claims_round_trip(local_config, tmp_path):
    provider = openfema.NfipClaimsProvider()
    year = pd.Timestamp("2017-01-01")
    ds = provider.process(write_pages(provider, tmp_path, CLAIMS), year)
    assert ds.sizes["time"] == 2  # the 2018 row is outside the partition, the undated one dropped
    assert ds["id"].values.tolist() == [1, 3]  # sorted by time
    assert ds["state"].values.tolist() == ["LA", "TX"]
    assert ds["primary_residence_indicator"].values.tolist() == [0, 1]
    assert ds["amount_paid_on_building_claim"].values[1] == 25000.5
    assert pd.isna(ds["amount_paid_on_building_claim"].values[0])
    assert pd.isna(ds["most_recent_payment_date"].values[0])
    assert ds["latitude"].attrs["units"] == "degrees_north"
    assert "not endorsed by FEMA" in ds.attrs["attribution"]
    assert "statistical research" in ds.attrs["license"]
    provider.write_to_icechunk(provider.get_icechunk_repo(), ds)
    stored = read_store(provider)
    assert dict(stored.sizes) == {"time": 2}
    assert provider.missing_timesteps([year, pd.Timestamp("2018-01-01")]) == [
        pd.Timestamp("2018-01-01")
    ]


def test_claims_columns_are_stable(tmp_path):
    """A year whose records lack most fields still has every column."""
    provider = openfema.NfipClaimsProvider()
    sparse = [{"id": 9, "dateOfLoss": "2020-03-03T00:00:00.000Z", "yearOfLoss": 2020}]
    one = provider.process(write_pages(provider, tmp_path, sparse), pd.Timestamp("2020-01-01"))
    full = provider.process(write_pages(provider, tmp_path, CLAIMS), pd.Timestamp("2017-01-01"))
    assert set(one.data_vars) == set(full.data_vars)
    assert {one[v].dtype for v in one.data_vars} == {full[v].dtype for v in full.data_vars}
    assert all(one[v].dtype == full[v].dtype for v in one.data_vars)


def test_declarations_round_trip(local_config, tmp_path):
    provider = openfema.DisasterDeclarationsProvider()
    ds = provider.process(write_pages(provider, tmp_path, DECLARATIONS), pd.Timestamp("2017-01-01"))
    assert ds["fema_declaration_string"].values.tolist() == ["DR-4332-TX"]
    assert ds["ih_program_declared"].values.tolist() == [1]
    assert ds["pa_program_declared"].values.tolist() == [0]
    assert pd.isna(ds["last_ia_filing_date"].values[0])
    provider.write_to_icechunk(provider.get_icechunk_repo(), ds)
    assert dict(read_store(provider).sizes) == {"time": 1}


def test_fetch_pages_and_filters(local_config, tmp_path, monkeypatch):
    calls = []
    count_error = 5
    page = [{"id": i, "dateOfLoss": "2017-01-05T00:00:00.000Z"} for i in range(openfema.PAGE)]

    def fake_get(url, params, **kwargs):
        calls.append((url, params))
        body = {"NfipClaims": page if params["$skip"] == 0 else page[:5]}
        return {"metadata": {"count": openfema.PAGE + count_error}, **body}

    monkeypatch.setattr(openfema, "_get", fake_get)
    provider = openfema.NfipClaimsProvider()
    files = provider.fetch(pd.Timestamp("2017-01-01"), tmp_path)
    assert len(calls) == 2 and calls[1][1]["$skip"] == openfema.PAGE
    assert calls[0][0].endswith("/v3/NfipClaims")
    assert "'2017-01-01T00:00:00.000Z'" in calls[0][1]["$filter"]
    assert "'2018-01-01T00:00:00.000Z'" in calls[0][1]["$filter"]
    assert len(open(files[0]).readlines()) == openfema.PAGE + 5


def test_fetch_empty_year(local_config, tmp_path, monkeypatch):
    monkeypatch.setattr(openfema, "_get", lambda *a, **k: {"NfipClaims": []})
    assert openfema.NfipClaimsProvider().fetch(pd.Timestamp("1950-01-01"), tmp_path) == []


def test_fetch_refuses_short_count(local_config, tmp_path, monkeypatch):
    """A response shorter than the API's own count is an error, not a finished year."""
    page = [{"id": i, "dateOfLoss": "2017-01-05T00:00:00.000Z"} for i in range(3)]
    monkeypatch.setattr(
        openfema, "_get", lambda *a, **k: {"metadata": {"count": 7}, "NfipClaims": page}
    )
    with pytest.raises(RuntimeError, match="counted 7"):
        openfema.NfipClaimsProvider().fetch(pd.Timestamp("2017-01-01"), tmp_path)


def test_time_chunk_is_fixed_and_appends_are_aligned(local_config, tmp_path, monkeypatch):
    """The first small partition does not set the chunk size, and a large append is aligned."""
    import zarr

    monkeypatch.setattr(openfema.NfipClaimsProvider, "time_chunk", 4)
    provider = openfema.NfipClaimsProvider()

    def rows(year, n):
        return [
            {"id": i, "dateOfLoss": f"{year}-03-{1 + i % 28:02d}T00:00:00.000Z", "state": "TX"}
            for i in range(n)
        ]

    for year, n in ((2017, 3), (2018, 11)):
        ds = provider.process(
            write_pages(provider, tmp_path, rows(year, n)), pd.Timestamp(f"{year}-01-01")
        )
        assert provider.write_to_icechunk(provider.get_icechunk_repo(), ds)
    group = zarr.open_group(provider.get_icechunk_repo().readonly_session("main").store, mode="r")
    assert group["state"].shape == (14,) and group["state"].chunks == (4,)
    assert group["time"].chunks == (4,)
    assert dict(read_store(provider).sizes) == {"time": 14}
