r"""MISR Plume Height Project 2 (MINX): an index of smoke plumes and an in-place plume reader.

The MISR Plume Height Project is a public database of wildfire smoke plume heights that MISR
science team members and interns digitised with the MINX software from MISR stereo imagery. It
holds the digitisable smoke plumes MISR saw worldwide for 2008-2011 and the summers of 2017 and
2018 (the service lists 2008-01 to 2018-08). The ASDC serves it through MERLIN, a web tool whose
own page calls a plain JSON service::

    https://l0dup05.larc.nasa.gov/merlin/merlin/hist/
    https://l0dup05.larc.nasa.gov/merlin/merlin/query/?q=eb,er,<max ht>,<min ht>,<max FRP>,
        <min FRP>,<max AOD>,<min AOD>,<max SSA>,<min SSA>,<first day>,<last day>

``query`` returns one JSON record per plume, whose ``p_url`` is a small text file (about 16 kB)
with the plume's MINX header and per-point retrievals, served anonymously by the ASDC. The
service is undocumented, so requests are serial, paused, backed off on 429/5xx and sent with a
generic User-Agent; a login, a captcha or a reply that is not JSON stops the run.

* :func:`append_month` writes one month of plume records into
  ``bkr/polar/misr_minx_plumes_index.icechunk``: one row per plume at its acquisition time, the
  record's fields as columns (numbers as float64) and the record itself, complete and unparsed,
  in ``raw``. Nothing is copied: the plume text files stay at the ASDC.
* :func:`read_plume` reads one plume file by URL into its header and tables, as published
  (fill values such as ``-9999`` kept).
* :func:`verify` compares the stored rows per day with the service's ``hist/`` counts.

Licence: NASA ASDC public data, free to use with citation. Cite the MISR Plume Height Project
(Val Martin, M., Kahn, R. A. and Tosca, M. G., 2018, Remote Sensing 10(10), 1609,
doi:10.3390/rs10101609; Kahn, R. A. et al., 2008, Geophys. Res. Lett. 35, L04809,
doi:10.1029/2007GL032165) and MINX (Nelson, D. L., Garay, M. J., Kahn, R. A. and Dunst, B. A.,
2013, Remote Sensing 5(9), 4593, doi:10.3390/rs5094593).

    python -m planetary_datasets.providers.polar.misr_minx --start 2008-01 --end 2018-08
"""

from __future__ import annotations

import argparse
import json
import re
import time
from collections.abc import Sequence
from typing import Any

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.common.period_index import append_period, read_ledger, record_empty

API = "https://l0dup05.larc.nasa.gov/merlin/merlin/"
PREFIX = "bkr/polar/misr_minx_plumes_index.icechunk"
USER_AGENT = "planetary-datasets-index/1.0"
FIRST_MONTH = "2008-01"
#: Seconds between requests, and tries per request.
PAUSE = 2.0
TRIES = 5
#: Widths of the fixed-width string columns; a longer value is refused, never cut.
NAME_WIDTH = 40
URL_WIDTH = 200
RAW_WIDTH = 4096
LICENSE = "NASA ASDC public data (MISR Plume Height Project 2), free to use with citation"
CITATION = (
    "Val Martin, M., Kahn, R. A. and Tosca, M. G. (2018), A global analysis of wildfire smoke "
    "injection heights derived from space-based multi-angle imaging, Remote Sensing 10(10), 1609, "
    "doi:10.3390/rs10101609; Kahn, R. A. et al. (2008), Wildfire smoke injection heights: two "
    "perspectives from space, Geophys. Res. Lett. 35, L04809, doi:10.1029/2007GL032165; "
    "Nelson, D. L., Garay, M. J., Kahn, R. A. and Dunst, B. A. (2013), Stereoscopic height and "
    "wind retrievals for aerosol plumes with the MISR INteractive eXplorer (MINX), Remote "
    "Sensing 5(9), 4593, doi:10.3390/rs5094593"
)
#: Query ranges that include every plume (the service filters on all of them).
_WIDE = "100000,-100000,100000000000,-100000000,100,-100,100,-100"
#: JSON fields kept as float64 columns (the ``p_`` prefix stripped).
SCALARS = (
    "num_hts",
    "region_id",
    "biome_id",
    "perimeter",
    "length",
    "area",
    "terr_mean_ht",
    "terr_max_ht",
    "terr_min_ht",
    "terr_med_ht",
    "fire_ht",
    "med_ht",
    "max_ht",
    "min_ht",
    "dev_ht",
    "local_var_ht",
    "dir",
    "wind_dir_diff",
    "ss_albedo",
    "opt_depth",
    "num_fire_pts",
    "total_frp",
    "max_frp",
    "avg_frp",
    "max_angstrom",
    "avg_angstrom",
    "src_lat",
    "src_long",
)
#: Fields holding four band values (blue, green, red, NIR) or two limits.
BANDS = ("avg_ss_albedo", "avg_opt_depth")
RANGES = ("long_rng", "lat_rng")
#: Columns of the plume file tables, in file order.
POINT_COLUMNS = ("pt", "longitude", "latitude", "block", "sample", "line")
RESULT_COLUMNS = (
    *POINT_COLUMNS,
    "km_from_point_1",
    "dg_cw_rel_north",
    "terrain_elevation_m",
    "height_nownd_m",
    "height_wind_m",
    "height_filtered_m",
    "windspeed_across_ms",
    "windspeed_along_ms",
    "windspeed_total_ms",
    *(f"optical_depth_{b}" for b in ("blue", "green", "red", "nir")),
    *(f"ssa_{b}" for b in ("blue", "green", "red", "nir")),
    *(f"tau_fraction_{p}" for p in ("small", "medium", "large", "spherical")),
    "angstrom_exponent",
    "power_mw",
)


class LoginRequired(Exception):
    """The service asked for a login or a captcha, or answered something that is not JSON."""


_BOM = b"\xef\xbb\xbf \t\r\n"


def get(
    path: str, session=None, sleep=time.sleep, url: str | None = None, kind: str = "json"
) -> bytes:
    """One GET of the service (or of ``url``), retried with growing pauses on 429, 5xx and errors.

    Args:
        path: Path under :data:`API`.
        session: A ``requests``-like object (default: ``requests``).
        sleep: The pause function.
        url: A full URL instead of ``path`` (a plume file).
        kind: ``"json"`` (the reply must start with ``[`` or ``{``) or ``"text"`` (it must not
            be an HTML page).

    Raises:
        LoginRequired: 401, 403, or a reply of the wrong kind (a login or captcha page).
    """
    import requests

    session = session or requests
    target = url or API + path
    for attempt in range(1, TRIES + 1):
        try:
            reply = session.get(target, headers={"User-Agent": USER_AGENT}, timeout=120)
        except requests.RequestException:
            if attempt == TRIES:
                raise
            sleep(10 * attempt)
            continue
        if reply.status_code in (401, 403):
            raise LoginRequired(f"{target}: HTTP {reply.status_code}")
        if reply.status_code == 429 or reply.status_code >= 500:
            if attempt == TRIES:
                reply.raise_for_status()
            sleep(float(reply.headers.get("Retry-After", 10 * attempt)))
            continue
        reply.raise_for_status()
        head = reply.content.lstrip(_BOM)[:1]
        wrong = head not in (b"[", b"{") if kind == "json" else head in (b"<", b"")
        if wrong:
            raise LoginRequired(f"{target}: the reply is not {kind} ({reply.content[:60]!r})")
        return reply.content
    raise AssertionError("unreachable")


def query(first: pd.Timestamp, last: pd.Timestamp, session=None, sleep=time.sleep) -> list[dict]:
    """The plume records acquired from ``first`` to ``last`` (days, both inclusive)."""
    q = f"eb,er,{_WIDE},{first:%Y-%m-%d},{last:%Y-%m-%d}"
    return json.loads(get(f"query/?q={q}", session, sleep).lstrip(_BOM))


def _number(value: Any) -> float:
    return np.nan if value is None else float(value)


def _text(label: str, value: str, width: int) -> str:
    if len(value) > width:
        raise ValueError(f"{label} is {len(value)} characters, over the {width} column width")
    return value


def _check_record(record: dict) -> None:
    """Raise a clear error, naming the plume, for a record the index cannot hold."""
    label = f"plume id {record.get('id')!r}"
    for key in ("id", "p_name", "p_url", "p_date"):
        if record.get(key) in (None, ""):
            raise ValueError(f"{label}: missing {key}")
    for field in RANGES:
        limits = record.get(f"p_{field}")
        if not isinstance(limits, (list, tuple)) or len(limits) != 2 or None in limits:
            raise ValueError(f"{label}: p_{field} is missing or has a null limit: {limits!r}")


def index_records(records: list[dict], fetched: str) -> xr.Dataset:
    """Plume records as an index dataset sorted by (acquisition time, id).

    Raises:
        ValueError: There are no records, an id repeats, or a text field is too long.
    """
    if not records:
        raise ValueError("no plume records")
    for record in records:
        _check_record(record)
    rows = sorted(records, key=lambda r: (r["p_date"], r["id"]))
    ids = [int(r["id"]) for r in rows]
    if len(set(ids)) != len(ids):
        raise ValueError("plume ids repeat within the period")
    data: dict[str, Any] = {
        "id": ("time", np.array(ids, dtype="int64")),
        "name": (
            "time",
            np.array([_text("p_name", r["p_name"], NAME_WIDTH) for r in rows], dtype="<U40"),
        ),
        "url": (
            "time",
            np.array([_text("p_url", r["p_url"], URL_WIDTH) for r in rows], dtype="<U200"),
        ),
        "raw": (
            "time",
            np.array(
                [_text("raw", json.dumps(r, sort_keys=True), RAW_WIDTH) for r in rows],
                dtype="<U4096",
            ),
        ),
        "clouds": ("time", np.array([bool(r.get("p_clouds")) for r in rows])),
    }
    for field in SCALARS:
        data[field] = ("time", np.array([_number(r.get(f"p_{field}")) for r in rows]))
    for field in RANGES:
        values = [[_number(x) for x in r[f"p_{field}"]] for r in rows]
        data[field] = (("time", "limit"), np.array(values))
    for field in BANDS:
        values = [[_number(x) for x in (r.get(f"p_{field}") or [None] * 4)] for r in rows]
        data[field] = (("time", "band"), np.array(values))
    times = pd.to_datetime([r["p_date"] for r in rows], utc=True).tz_convert(None)
    ds = xr.Dataset(data, coords={"time": times.to_numpy("datetime64[ns]")})
    ds.attrs = {
        "title": "MISR Plume Height Project 2 (MINX) smoke plume index",
        "source": f"{API}query/ (MERLIN, NASA ASDC); plume files at the p_url of each row",
        "api_url_pattern": f"{API}query/?q=eb,er,{_WIDE},<first day>,<last day>",
        "fetched": fetched,
        "license": LICENSE,
        "citation": CITATION,
        "dataset_doi": "none listed on the MISR (JPL) or ASDC pages",
        "note": "An index only: no plume file is copied. One row per plume at its acquisition "
        "time; raw holds the service's record unparsed; read the plume file with "
        "planetary_datasets.providers.polar.misr_minx.read_plume. Band order of avg_*: "
        "blue, green, red, NIR; limit order of *_rng: as published.",
    }
    return ds


def append_month(
    repo, month: pd.Timestamp, records=None, now=None, session=None, sleep=time.sleep
) -> int:
    """Append one month's plumes (queried unless ``records`` are given); returns rows added."""
    first = pd.Timestamp(month).normalize().replace(day=1)
    end = first + pd.offsets.MonthBegin(1)
    now = now or pd.Timestamp.now("UTC").tz_localize(None)
    if records is None:
        records = query(first, end - pd.Timedelta(days=1), session, sleep)
        sleep(PAUSE)
    key = f"{first:%Y-%m}"
    if not records:
        record_empty(repo, key, end, now=now)
        return 0
    ds = index_records(records, f"{now:%Y-%m-%d}")
    inside = (ds.time.values >= first.to_datetime64()) & (ds.time.values < end.to_datetime64())
    if not inside.all():
        raise ValueError(f"{key}: the service returned plumes outside the month")
    return append_period(
        repo, ds, key, end, "id", f"misr minx plumes {key}", period_start=first, now=now
    )


def verify(repo, hist: dict | None = None) -> dict:
    """Stored rows per day against the service's ``hist/`` counts.

    Returns:
        ``{"rows": n, "expected": n, "differences": {day: (stored, expected)}}``.
    """
    if hist is None:
        hist = json.loads(get("hist/").lstrip(_BOM))
    expected: dict[str, int] = {}
    for day, count in zip(hist["dates"], hist["counts"]):
        expected[day] = expected.get(day, 0) + int(count)
    stamps = xr.open_zarr(repo.readonly_session("main").store, consolidated=False).time.values
    stored = pd.Series(stamps).dt.strftime("%Y-%m-%d").value_counts().to_dict()
    differences = {
        day: (stored.get(day, 0), expected.get(day, 0))
        for day in sorted(set(stored) | set(expected))
        if stored.get(day, 0) != expected.get(day, 0)
    }
    return {
        "rows": int(sum(stored.values())),
        "expected": sum(expected.values()),
        "differences": differences,
    }


def read_plume(url: str, session=None, sleep=time.sleep) -> dict:
    """One plume text file, as published: ``{"header": {...}, "tables": {name: Dataset}}``.

    ``header`` maps each ``label : value`` line of the file to its text. ``tables`` holds the
    ``POLYGON``, ``DIRECTION`` and ``RESULTS`` tables with the file's own numbers (fills such as
    ``-9999`` kept).
    """
    text = get("", session, sleep, url=url, kind="text").decode("utf-8", "replace")
    sleep(PAUSE)
    return parse_plume(text)


def parse_plume(text: str) -> dict:
    """Parse the text of a plume file (see :func:`read_plume`).

    Raises:
        ValueError: A table row does not have the expected columns.
    """
    lines = text.splitlines()
    header: dict[str, str] = {}
    tables: dict[str, xr.Dataset] = {}
    i = 0
    while i < len(lines):
        line = lines[i]
        start = re.match(r"^([A-Z]+):\s+(\d+) points", line)
        if start:
            name, count = start[1], int(start[2])
            while not lines[i].lstrip().startswith("---"):
                i += 1
            rows = [lines[i + 1 + k].split() for k in range(count)]
            names = RESULT_COLUMNS if name == "RESULTS" else POINT_COLUMNS
            if any(len(r) != len(names) for r in rows):
                raise ValueError(f"{name}: expected {len(names)} columns per row")
            columns = np.array(rows, dtype="float64").reshape(count, len(names))
            tables[name] = xr.Dataset({c: ("point", columns[:, k]) for k, c in enumerate(names)})
            i += count + 1
            continue
        if ":" in line and not line.startswith(" "):
            label, _, value = line.partition(":")
            header[label.strip()] = value.strip()
        i += 1
    return {"header": header, "tables": tables}


def main(argv: Sequence[str] | None = None) -> None:
    """Append every month from ``--start`` to ``--end`` oldest first, or ``--verify``."""
    from planetary_datasets.config import get_config

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--start", default=FIRST_MONTH)
    parser.add_argument("--end", default="2018-08")
    parser.add_argument("--verify", action="store_true")
    args = parser.parse_args(argv)
    repo = get_config().icechunk_repo(PREFIX)
    if args.verify:
        result = verify(repo)
        logger.info(f"misr minx verify: {result}")
        if result["differences"] or result["rows"] != result["expected"]:
            raise SystemExit("stored rows differ from the service's counts")
        return
    for month in pd.date_range(args.start, args.end, freq="MS"):
        if read_ledger(repo).get(f"{month:%Y-%m}", {}).get("complete"):
            continue
        logger.info(f"misr minx {month:%Y-%m}: {append_month(repo, month)}")


if __name__ == "__main__":
    main()
