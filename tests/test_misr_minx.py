"""MISR MINX plume index: records to rows, the monthly append, the service client, the reader."""

from __future__ import annotations

import json
import pathlib

import numpy as np
import pandas as pd
import pytest

from planetary_datasets.providers.polar import misr_minx as m

SAMPLE = pathlib.Path(__file__).parent / "data" / "misr" / "plume_sample.txt"
NOW = pd.Timestamp("2026-12-28")


def record(pid: int, stamp: str, **over) -> dict:
    """A plume record as the service returns it."""
    base = {
        "id": pid,
        "p_name": f"O{pid:06d}-B039-SPWR02",
        "p_url": f"https://asdc.larc.nasa.gov/documents/misr/plume/x/{pid}/Plumes_{pid}.txt",
        "p_date": stamp,
        "p_num_hts": 6,
        "p_src_long": "130.085",
        "p_src_lat": "63.518",
        "p_long_rng": ["130.078", "130.239"],
        "p_lat_rng": ["63.482", "63.589"],
        "p_region_id": 4,
        "p_biome_id": 3,
        "p_perimeter": 36,
        "p_length": 12,
        "p_area": 88,
        "p_terr_mean_ht": "49.562",
        "p_terr_max_ht": 56,
        "p_terr_min_ht": 39,
        "p_terr_med_ht": 49,
        "p_fire_ht": 48,
        "p_med_ht": 1030,
        "p_max_ht": 1749,
        "p_min_ht": 617,
        "p_dev_ht": 519.0,
        "p_local_var_ht": 12.0,
        "p_dir": 0.0,
        "p_wind_dir_diff": 6,
        "p_avg_ss_albedo": [0.9795, 0.9875, 0.99575, 0.997],
        "p_ss_albedo": "0.988",
        "p_avg_opt_depth": None,
        "p_opt_depth": "0.000",
        "p_num_fire_pts": 6,
        "p_total_frp": 166,
        "p_max_frp": None,
        "p_avg_frp": None,
        "p_max_angstrom": 0.0,
        "p_avg_angstrom": None,
        "p_clouds": False,
    }
    return {**base, **over}


MONTH = [
    record(2, "2017-08-03T03:04:44Z", p_med_ht=None),
    record(1, "2017-08-01T10:00:00Z"),
    record(3, "2017-08-31T23:59:59Z", p_clouds=True),
]


def test_records_become_sorted_rows_with_the_raw_record_kept():
    """Rows are in acquisition order; text numbers are float64; nulls are NaN; raw round-trips."""
    ds = m.index_records(MONTH, "2026-12-28")
    assert ds.id.values.tolist() == [1, 2, 3]
    assert ds.time.values[0] == np.datetime64("2017-08-01T10:00:00")
    assert ds.src_lat.dtype == np.float64 and ds.src_lat.values[0] == 63.518
    assert np.isnan(ds.med_ht.values[1]) and ds.med_ht.values[0] == 1030
    assert ds.avg_ss_albedo.shape == (3, 4) and np.isnan(ds.avg_opt_depth.values).all()
    assert ds.long_rng.values[0].tolist() == [130.078, 130.239]
    assert ds.clouds.values.tolist() == [False, False, True]
    assert json.loads(ds.raw.values[1]) == MONTH[0]
    assert ds.attrs["fetched"] == "2026-12-28" and "query/?q=" in ds.attrs["api_url_pattern"]


def test_repeated_ids_and_overlong_text_are_refused_not_cut():
    """A repeated id, or a text field over its width, raises."""
    with pytest.raises(ValueError, match="repeat"):
        m.index_records([MONTH[1], MONTH[1]], "x")
    with pytest.raises(ValueError, match="p_name"):
        m.index_records([record(9, "2017-08-02T00:00:00Z", p_name="x" * 41)], "x")
    with pytest.raises(ValueError, match="raw"):
        m.index_records([record(9, "2017-08-02T00:00:00Z", extra="x" * 5000)], "x")


def test_append_month_is_idempotent_and_refuses_plumes_outside_the_month(local_config):
    """A month is written once; a settled month is left alone; stray rows raise first."""
    repo = local_config.icechunk_repo("test/misr.icechunk")
    assert m.append_month(repo, pd.Timestamp("2017-08-15"), records=MONTH, now=NOW) == 3
    assert m.append_month(repo, pd.Timestamp("2017-08-15"), records=MONTH, now=NOW) == 0
    with pytest.raises(ValueError, match="outside the month"):
        m.append_month(
            repo,
            pd.Timestamp("2017-09-01"),
            records=[record(7, "2017-08-31T12:00:00Z")],
            now=NOW,
        )
    assert m.append_month(repo, pd.Timestamp("2017-09-01"), records=[], now=NOW) == 0
    from planetary_datasets.common.period_index import read_ledger

    ledger = read_ledger(repo)
    assert ledger["2017-08"] == {"rows": 3, "complete": True, "late": 0}
    assert ledger["2017-09"]["rows"] == 0 and ledger["2017-09"]["complete"]


def test_verify_compares_each_day_with_the_service_counts(local_config):
    """Differences are listed per day; matching counts give none."""
    repo = local_config.icechunk_repo("test/misr_verify.icechunk")
    m.append_month(repo, pd.Timestamp("2017-08-01"), records=MONTH, now=NOW)
    hist = {"dates": ["2017-08-01", "2017-08-03", "2017-08-31"], "counts": [1, 1, 1]}
    assert m.verify(repo, hist) == {"rows": 3, "expected": 3, "differences": {}}
    hist["counts"][1] = 2
    assert m.verify(repo, hist)["differences"] == {"2017-08-03": (1, 2)}


class Reply:
    """A minimal ``requests`` response."""

    def __init__(self, status: int, body: bytes = b"[]", headers: dict | None = None):
        """A reply with a status, a body and headers."""
        self.status_code, self.content, self.headers = status, body, headers or {}
        self.text = body.decode()

    def raise_for_status(self):
        """Raise for an error status."""
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


class Session:
    """Replies in turn and keeps what it was asked."""

    def __init__(self, *replies: Reply):
        """A session that returns ``replies`` in order."""
        self.replies, self.seen = list(replies), []

    def get(self, url, headers=None, timeout=None):
        """The next reply, noting the request."""
        self.seen.append((url, headers))
        return self.replies.pop(0)


def test_get_sends_a_generic_user_agent_and_backs_off_on_429_and_5xx():
    """429 honours Retry-After, 5xx grows the pause, and the call then succeeds."""
    pauses = []
    session = Session(
        Reply(429, headers={"Retry-After": "7"}), Reply(503), Reply(200, b'[{"id": 1}]')
    )
    assert json.loads(m.get("query/?q=x", session, pauses.append)) == [{"id": 1}]
    assert pauses == [7.0, 20.0]
    assert all(h["User-Agent"] == m.USER_AGENT for _, h in session.seen)
    assert "@" not in m.USER_AGENT


def test_a_login_or_a_non_json_reply_stops_instead_of_retrying():
    """401/403 and an HTML page raise LoginRequired on the first reply."""
    for reply in (Reply(403), Reply(401), Reply(200, b"<html>login</html>")):
        session = Session(reply, Reply(200))
        with pytest.raises(m.LoginRequired):
            m.get("hist/", session, lambda s: None)
        assert len(session.seen) == 1


def test_a_plume_file_parses_to_header_and_tables_as_published():
    """The header lines and the POLYGON, DIRECTION and RESULTS tables keep the file's numbers."""
    parsed = m.parse_plume(SAMPLE.read_text())
    header = parsed["header"]
    assert header["Orbit number"] == "93750" and header["Region name"] == "O093750-B039-SPWR02"
    assert header["MINX version"] == "V4.0" and header["Geographic region"] == "BorealEurasia, 4"
    tables = parsed["tables"]
    assert {k: v.sizes["point"] for k, v in tables.items()} == {
        "POLYGON": 8,
        "DIRECTION": 2,
        "RESULTS": 64,
    }
    results = tables["RESULTS"]
    assert list(results.data_vars) == list(m.RESULT_COLUMNS)
    assert results.longitude.values[0] == 130.11 and results.latitude.values[0] == 63.482
    assert results.height_nownd_m.values[0] == 422 and results.height_wind_m.values[0] == -9999
    assert (
        results.height_wind_m.values[24] == 1820 and results.optical_depth_blue.values[0] == -9.999
    )


def test_read_plume_fetches_the_url_and_parses_it():
    """read_plume asks for the plume's own URL with the generic agent."""
    session = Session(Reply(200, SAMPLE.read_bytes()))
    pauses = []
    plume = m.read_plume("https://example.test/p.txt", session, pauses.append)
    assert pauses == [m.PAUSE]
    assert plume["tables"]["RESULTS"].sizes["point"] == 64
    assert session.seen[0][0] == "https://example.test/p.txt"
    assert session.seen[0][1]["User-Agent"] == m.USER_AGENT


def test_read_plume_backs_off_and_refuses_a_login_page():
    """The plume reader shares the client: 429 backs off, an HTML page or a 403 stops."""
    pauses = []
    session = Session(Reply(429, headers={"Retry-After": "3"}), Reply(200, SAMPLE.read_bytes()))
    assert m.read_plume("https://example.test/p.txt", session, pauses.append)["header"]
    assert pauses == [3.0, m.PAUSE]
    for reply in (Reply(200, b"  <!DOCTYPE html><title>Login</title>"), Reply(403)):
        with pytest.raises(m.LoginRequired):
            m.read_plume("https://example.test/p.txt", Session(reply), lambda s: None)


def test_the_json_sniff_ignores_a_bom_and_leading_whitespace():
    """A BOM or blank lines before the JSON are not mistaken for a login page."""
    body = b"\xef\xbb\xbf \n" + json.dumps([{"id": 1}]).encode()
    assert m.query(
        pd.Timestamp("2017-08-01"), pd.Timestamp("2017-08-31"), Session(Reply(200, body))
    )
    assert json.loads(m.get("hist/", Session(Reply(200, body))).lstrip(m._BOM)) == [{"id": 1}]


def test_a_month_queries_its_first_and_last_day_and_main_defaults_to_the_service_range(
    local_config, monkeypatch
):
    """The query spans day 1 to the last day inclusive; main runs 2008-01 to 2018-08."""
    session = Session(Reply(200, b"[]"))
    m.append_month(
        local_config.icechunk_repo("test/misr_q.icechunk"),
        pd.Timestamp("2016-02-10"),
        now=NOW,
        session=session,
        sleep=lambda s: None,
    )
    url = session.seen[0][0]
    assert url.endswith(",2016-02-01,2016-02-29") and url.startswith(m.API + "query/?q=eb,er,")
    months = []
    monkeypatch.setattr(m, "append_month", lambda repo, month, **kw: months.append(month) or 0)
    m.main([])
    assert months[0] == pd.Timestamp("2008-01-01") and months[-1] == pd.Timestamp("2018-08-01")
    assert len(months) == 128


def test_attrs_carry_a_separate_citation_and_the_dataset_doi_note():
    """Kahn et al., Val Martin et al. and Nelson et al. are cited; no dataset DOI is listed."""
    attrs = m.index_records(MONTH, "2026-12-28").attrs
    for part in ("Val Martin", "Kahn", "Nelson", "10.3390/rs10101609", "10.1029/2007GL032165"):
        assert part in attrs["citation"]
    assert "none" in attrs["dataset_doi"]


def test_a_record_missing_a_field_or_a_limit_names_the_plume():
    """Missing name, url, date or a null range limit raises a ValueError with the plume id."""
    for over, text in (
        ({"p_name": None}, "p_name"),
        ({"p_url": ""}, "p_url"),
        ({"p_date": None}, "p_date"),
        ({"p_lat_rng": ["1", None]}, "p_lat_rng"),
        ({"p_long_rng": None}, "p_long_rng"),
    ):
        with pytest.raises(ValueError, match=rf"plume id 42.*{text}"):
            m.index_records([record(42, "2017-08-02T00:00:00Z", **over)], "x")
