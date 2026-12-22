"""Offline tests for the PIREP/AIREP providers. No network: responses are synthesised."""

from __future__ import annotations

import json

import numpy as np
import pandas as pd
import pytest
from helpers import read_store

from planetary_datasets.common import aircraft_ids
from planetary_datasets.config import MissingCredential
from planetary_datasets.providers.observations import pireps

IEM_CSV = """VALID,URGENT,AIRCRAFT,REPORT,ICING,TURBULENCE,ATRCC,PRODUCT_ID,FL,LAT,LON
202406010000,F,B738,MKL UA /OV MKL360020/TM 0000/FL320/TP B738/TA M09/IC LGT RIME 290-320/RM ZME ZZZ101,LGT RIME 290-320,None,ZME,None,32000,35.9,-88.9
202406010005,T,E75S,POU UUA /OV PWL115012/TM 0005/FL100/TP E75S/TB MOD-SEV,None,MOD-SEV,ZBW,None,10000,41.7,-73.4
202405312359,F,C172,XXX UA /OV XXX/TM 2359/FL050/TP C172/TB NEG,None,NEG,ZAU,None,None,41.0,-88.0
"""

AIREP = {
    "receiptTime": "2026-12-20T12:05:00.000Z",
    "obsTime": int(pd.Timestamp("2026-12-20T12:04:00").timestamp()),
    "qcField": 0,
    "icaoId": "",
    "acType": "XXX01A",
    "lat": 51.5,
    "lon": -22.7,
    "fltLvl": 370,
    "fltLvlType": "OTHER",
    "clouds": None,
    "temp": -53,
    "wdir": 246,
    "wspd": 57,
    "pirepType": "AIREP",
    "rawOb": "ARP XXX01A 5134N02241W 0856 F370 5200N02000W 0907 LIMRI MS53 246/57 KT GZZZZ DDL",
}
PIREP = {
    "receiptTime": "2026-12-20T12:16:00.000Z",
    "obsTime": int(pd.Timestamp("2026-12-20T12:15:00").timestamp()),
    "qcField": 0,
    "icaoId": "KSEA",
    "acType": "B738",
    "lat": 47.4,
    "lon": -122.3,
    "fltLvl": 280,
    "fltLvlType": "DURC",
    "clouds": [{"cover": "OVC", "base": 1000, "top": 2200}],
    "tbInt1": "LGT-MOD",
    "tbType1": "CHOP",
    "tbFreq1": "CONT",
    "tbBas1": 100,
    "tbTop1": 280,
    "pirepType": "Urgent PIREP",
    "rawOb": "SEA UUA /OV SEA160020/TM 1215/FL280/TP B738/TB LGT-MOD 100-280/RM N00000 ZZZ9",
}


def test_strip_remarks_drops_the_rm_group():
    text, had = pireps.strip_remarks("SEA UA /OV SEA/TM 1800/FL280/TP B738/RM DURC ZZZ102")
    assert text == "SEA UA /OV SEA/TM 1800/FL280/TP B738" and had
    assert pireps.strip_remarks("SEA UA /OV SEA/TB NEG") == ("SEA UA /OV SEA/TB NEG", False)
    assert pireps.strip_remarks("SEA UA /TB MOD /RMTHN CI ZZZ103") == ("SEA UA /TB MOD", True)


@pytest.mark.parametrize(
    "text,scale,code",
    [
        ("CONS LGT OCNL MOD CHOP", pireps.TURBULENCE_SCALE, 2),
        ("NEG", pireps.TURBULENCE_SCALE, 0),
        ("MOD-SEV", pireps.TURBULENCE_SCALE, 3),
        ("None", pireps.TURBULENCE_SCALE, -1),
        ("TRACE-LGT RIME", pireps.ICING_SCALE, 2),
        ("TRACE", pireps.ICING_SCALE, 1),
    ],
)
def test_intensity_code_takes_the_highest(text, scale, code):
    assert pireps.intensity_code(text, scale) == code


def test_layer_bounds():
    base, top = pireps.layer_bounds("LGT RIME 290-320")
    assert base == pytest.approx(29000 * 0.3048) and top == pytest.approx(32000 * 0.3048)
    base, top = pireps.layer_bounds("LGT 170")
    assert base == pytest.approx(17000 * 0.3048) and np.isnan(top)
    assert np.isnan(pireps.layer_bounds("NEG")).all()


def test_hash_is_keyed_and_stable():
    a = aircraft_ids.hash_aircraft_id("xxx01a ", b"salt-one")
    assert a == aircraft_ids.hash_aircraft_id("XXX01A", b"salt-one")
    assert a != aircraft_ids.hash_aircraft_id("XXX01A", b"salt-two")
    assert len(a) == aircraft_ids.HASH_LENGTH and "XXX" not in a
    assert aircraft_ids.hash_aircraft_id("", b"s") == ""


def test_salt_is_required(local_config):
    with pytest.raises(MissingCredential):
        aircraft_ids.aircraft_id_salt()


def test_awc_needs_its_own_salt(local_config, tmp_path, monkeypatch):
    """AWC hashing reads PIREP_ID_SALT only; AIRCRAFT_ID_SALT alone is refused."""
    from planetary_datasets import config as config_module

    monkeypatch.setenv("AIRCRAFT_ID_SALT", "other-family-salt")
    config_module.reset_config_cache()
    path = tmp_path / "w.json"
    path.write_text(json.dumps([AIREP]))
    with pytest.raises(MissingCredential, match="PIREP_ID_SALT"):
        pireps.AWCAircraftReportProvider().process([str(path)], pd.Timestamp("2026-12-20T12:00"))
    monkeypatch.setenv("PIREP_ID_SALT", "pirep-salt")
    config_module.reset_config_cache()
    ds = pireps.AWCAircraftReportProvider().process([str(path)], pd.Timestamp("2026-12-20T12:00"))
    assert ds["flight_id_hash"].values[0] == aircraft_ids.hash_aircraft_id("XXX01A", b"pirep-salt")
    assert ds["flight_id_hash"].values[0] != aircraft_ids.hash_aircraft_id("XXX01A", b"other-family-salt")


def test_iem_month_round_trip(local_config, tmp_path):
    path = tmp_path / "in.csv"
    path.write_text(IEM_CSV)
    provider = pireps.IEMPirepProvider()
    ds = provider.process([str(path)], pd.Timestamp("2024-06-01"))
    assert ds.sizes["time"] == 2  # the May row is outside the partition
    assert "ZZZ101" not in "".join(ds["report"].values) and ds["has_remarks"].values[0]
    assert ds["urgent"].values.tolist() == [False, True]
    assert ds["turbulence_intensity"].values.tolist() == [-1, 3]
    assert ds["icing_top"].values[0] == pytest.approx(32000 * 0.3048, rel=1e-6)
    provider.write_to_icechunk(provider.get_icechunk_repo(), ds)
    stored = read_store(provider)
    assert dict(stored.sizes) == {"time": 2}
    assert provider.missing_timesteps([pd.Timestamp("2024-06-01"), pd.Timestamp("2024-07-01")]) == [
        pd.Timestamp("2024-07-01")
    ]


def test_iem_no_results_is_empty(tmp_path):
    path = tmp_path / "e.csv"
    path.write_text("ERROR: no results found for your query")
    assert pireps.read_iem_csv(path).empty


def test_awc_hashes_identifiers_and_drops_airep_text(local_config, tmp_path, monkeypatch):
    monkeypatch.setenv("PIREP_ID_SALT", "test-salt")
    from planetary_datasets import config as config_module

    config_module.reset_config_cache()
    path = tmp_path / "w.json"
    path.write_text(json.dumps([AIREP, PIREP, AIREP]))
    provider = pireps.AWCAircraftReportProvider()
    ds = provider.process([str(path)], pd.Timestamp("2026-12-20T12:00"))
    assert ds.sizes["time"] == 2  # the repeated AIREP is kept once
    dump = json.dumps({k: [str(v) for v in ds[k].values] for k in ds.data_vars})
    for clear in ("XXX01A", "GZZZZ", "N00000", "ZZZ9"):
        assert clear not in dump
    salt = b"test-salt"
    assert ds["flight_id_hash"].values[0] == aircraft_ids.hash_aircraft_id("XXX01A", salt)
    assert ds["tail_hash"].values[0] == aircraft_ids.hash_aircraft_id("GZZZZ", salt)
    assert ds["report"].values[0] == "" and ds["aircraft_type"].values[1] == "B738"
    assert ds["flight_id_hash"].values[1] == ""
    assert ds["turbulence_intensity_1"].values[1] == 2
    assert ds["turbulence_top_1"].values[1] == pytest.approx(28000 * 0.3048, rel=1e-6)
    assert ds["cloud_top_1"].values[1] == pytest.approx(2200 * 0.3048, rel=1e-6)
    assert ds["temperature"].values[0] == pytest.approx(220.15)
    provider.write_to_icechunk(provider.get_icechunk_repo(), ds)
    assert read_store(provider).sizes["time"] == 2


def test_awc_window_splits_a_capped_box(monkeypatch):
    calls = []

    class Answer:
        status_code = 200
        content = b"x"
        text = ""

        def __init__(self, reports):
            self._reports = reports

        def json(self):
            return self._reports

    def fake_get(url, params, timeout=120, retries=4):
        calls.append(params["bbox"])
        if params["bbox"] == "-90,-180,90,180":
            return Answer([{"obsTime": i, "rawOb": "x", "lat": 0} for i in range(400)])
        return Answer([{"obsTime": 1, "rawOb": params["bbox"], "lat": 0}])

    monkeypatch.setattr(pireps, "_get", fake_get)
    reports = pireps.awc_window(pd.Timestamp("2026-12-20T12:15"))
    assert len(calls) == 5 and len(reports) == 4


def test_iem_reads_unquoted_commas_and_quotes(tmp_path):
    """Old IEM rows carry bare quotes and commas inside REPORT."""
    header = IEM_CSV.splitlines()[0]
    row = '200011282055,T,MO20,AVP UUA /OV LHY/TP MO20/IC "HVY, CLR ICE,"HVY CLR ICE,None,ZNY,None,None,41.3,-75.5'
    path = tmp_path / "q.csv"
    path.write_text(header + "\n" + row + "\n")
    df = pireps.read_iem_csv(path)
    assert len(df) == 1
    assert df["REPORT"].iloc[0] == 'AVP UUA /OV LHY/TP MO20/IC "HVY, CLR ICE'
    assert df["LON"].iloc[0] == "-75.5"
