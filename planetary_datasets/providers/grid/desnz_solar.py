"""DESNZ solar photovoltaics deployment in the UK: monthly capacity and count by size band.

DESNZ (Energy Trends table ET 6.3, the successor of "Solar photovoltaics deployment") publishes
monthly cumulative installed solar PV capacity (MW, DC) and number of installations from January
2010 for GB, Northern Ireland and the UK by size band, by region of the UK, and the domestic
total by parliamentary constituency. Each workbook is a dated vintage that restates earlier
months (the latest quarter is provisional), so every vintage is its own Zarr group,
``release_<YYYYMM>``, of one store; nothing is rewritten when a new one appears.

Size bands: ``0 to < 4 kW``, ``4 <= to < 10 kW``, ``10 <= to < 50 kW``, ``50 kW <= to < 5 MW``,
``5 <= to < 25 MW``, ``>= 25 MW``, plus ``pre_2009_estimate`` (UK), ``total`` and ``domestic``
(UK, "of which"). ``release`` is the first day of the data month named on the workbook's cover.

Licence: Open Government Licence v3.0 (the GOV.UK page footer); contains public sector
information licensed under the OGL v3.0. Source:
https://www.gov.uk/government/statistics/energy-trends-section-6-renewables

Only the current vintage can be fetched: the GOV.UK page links one workbook and older ones are
not listed, so earlier vintages exist in the store only if they were ingested while current (the
workbook also embeds the three previous versions of Table 1, which are not read).

Environment: none. The workbook is read with the standard library only.
"""

from __future__ import annotations

import io
import json
import pathlib
import re
import urllib.error
import urllib.request
import zipfile
from xml.etree import ElementTree as ET

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common.download import PERMANENT_ERRORS, with_retries
from planetary_datasets.common.store import holds_data

PAGE_API = "https://www.gov.uk/api/content/government/statistics/energy-trends-section-6-renewables"
SOURCE_URL = "https://www.gov.uk/government/statistics/energy-trends-section-6-renewables"
LICENSE_URL = "https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/"
ATTRIBUTION = (
    "Contains public sector information licensed under the Open Government Licence v3.0. "
    "Source: Department for Energy Security and Net Zero (DESNZ), Solar photovoltaics deployment "
    "(Energy Trends table ET 6.3)."
)
STORE_PREFIX = "bkr/obs/grid/desnz_solar.icechunk"
USER_AGENT = "planetary-datasets (desnz-solar)"
WORKBOOK = re.compile(r"ET_6\.3_SOLAR_PV_[A-Z]{3}_\d{2}\.xlsx$")
NS = {"m": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}
REL_NS = "{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id"

SHEETS = {
    "size": "Table_1_by_Capacity",
    "region": "Table_4_by_Region",
    "constituency": "Table_3_dom_by_PC",
}
AREAS = ("GB", "NI", "UK")
SIZE_BANDS = {
    "0 to < 4 kW": "0 to < 4 kW",
    "4 ≤ to < 10 kW": "4 to < 10 kW",
    "10 ≤ to < 50 kW": "10 to < 50 kW",
    "50 kW ≤ to < 5 MW": "50 kW to < 5 MW",
    "5 ≤ to < 25 MW": "5 to < 25 MW",
    "≥ 25 MW": ">= 25 MW",
    "Pre 2009 estimate": "pre_2009_estimate",
    "TOTAL": "total",
    "of which: domestic": "domestic",
}


def get_bytes(url: str, timeout: float = 300.0) -> bytes:
    """Fetch ``url``; a 4xx raises, other failures are retried."""

    def attempt() -> bytes:
        request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                return response.read()
        except urllib.error.HTTPError as exc:
            if exc.code in (401, 403, 404, 410):
                raise FileNotFoundError(f"{url}: HTTP {exc.code}") from exc
            raise

    errors: list[BaseException] = []

    def permanent(exc: BaseException) -> bool:
        if isinstance(exc, PERMANENT_ERRORS):
            errors.append(exc)
            return True
        return False

    data = with_retries(attempt, url, retries=4, backoff=5.0, is_permanent=permanent)
    if errors:
        raise errors[0]
    if data is None:  # pragma: no cover - permanent errors are re-raised above
        raise FileNotFoundError(url)
    return data


def workbook_url(page: dict) -> str | None:
    """The ET 6.3 workbook (``.xlsx``) URL in the GOV.UK content item, or None."""
    text = json.dumps(page)
    urls = sorted(
        set(re.findall(r"https://assets\.publishing\.service\.gov\.uk/[^\"\\ ]+\.xlsx", text))
    )
    return next((u for u in urls if WORKBOOK.search(u)), None)


def read_sheets(data: bytes) -> dict[str, list[list]]:
    """Every worksheet of an ``.xlsx`` as rows of cell values (strings, floats or None)."""
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        strings: list[str] = []
        if "xl/sharedStrings.xml" in archive.namelist():
            root = ET.fromstring(archive.read("xl/sharedStrings.xml"))
            strings = ["".join(t.text or "" for t in si.iter(f"{{{NS['m']}}}t")) for si in root]
        book = ET.fromstring(archive.read("xl/workbook.xml"))
        rels = ET.fromstring(archive.read("xl/_rels/workbook.xml.rels"))
        target = {r.get("Id"): r.get("Target") for r in rels}
        sheets: dict[str, list[list]] = {}
        for sheet in book.find("m:sheets", NS):
            path = target[sheet.get(REL_NS)].lstrip("/")
            path = path if path.startswith("xl/") else f"xl/{path}"
            rows: list[list] = []
            for row in ET.fromstring(archive.read(path)).iter(f"{{{NS['m']}}}row"):
                cells: dict[int, object] = {}
                for cell in row.findall("m:c", NS):
                    column = column_index(cell.get("r"))
                    value = cell.find("m:v", NS)
                    kind = cell.get("t")
                    if kind == "inlineStr":
                        cells[column] = "".join(t.text or "" for t in cell.iter(f"{{{NS['m']}}}t"))
                    elif value is None or value.text is None:
                        continue
                    elif kind == "s":
                        cells[column] = strings[int(value.text)]
                    elif kind in ("str", "e", "b"):
                        cells[column] = value.text
                    else:
                        cells[column] = float(value.text)
                width = max(cells, default=-1) + 1
                rows.append([cells.get(i) for i in range(width)])
            sheets[sheet.get("name")] = rows
    return sheets


def column_index(reference: str) -> int:
    """Zero-based column of a cell reference such as ``AB12``."""
    letters = re.match(r"[A-Z]+", reference).group()
    index = 0
    for letter in letters:
        index = index * 26 + ord(letter) - 64
    return index - 1


def release_month(sheets: dict[str, list[list]]) -> pd.Timestamp:
    """The data month named on the cover sheet (``... in the UK - November 2026``)."""
    for row in sheets["Cover_sheet"]:
        for cell in row:
            match = isinstance(cell, str) and re.search(
                r"([A-Z][a-z]+ \d{4})\s*$", cell.split("\n")[0]
            )
            if match:
                return pd.Timestamp(pd.to_datetime(match.group(1), format="%B %Y"))
    raise ValueError("no data month on the cover sheet")


def month_header(cell) -> pd.Timestamp:
    """A header such as "Jan 2010" (month, newline, year) as 2010-01-01."""
    text = " ".join(str(cell).split()).replace("Sept ", "Sep ")
    return pd.Timestamp(pd.to_datetime(text, format="%b %Y"))


def _blocks(rows: list[list]) -> dict[str, tuple[list[pd.Timestamp], list[list]]]:
    """The CUMULATIVE CAPACITY / COUNT blocks of a month-column table.

    Returns ``{"capacity": (months, rows), "count": (months, rows)}``; a block runs from its
    header row to the next blank row.
    """
    out = {}
    start = None
    for i, row in enumerate(rows + [[None]]):
        label = row[0] if row else None
        head = isinstance(label, str) and label.upper().startswith("CUMULATIVE")
        if head or label is None:
            if start is not None:
                name = "capacity" if "CAPACITY" in str(rows[start][0]).upper() else "count"
                months = [month_header(c) for c in rows[start][1:] if c is not None]
                out[name] = (months, rows[start + 1 : i])
                start = None
            if head:
                start = i
    if set(out) != {"capacity", "count"}:
        raise ValueError(f"expected capacity and count blocks, found {sorted(out)}")
    return out


def _values(rows: list[list], width: int) -> np.ndarray:
    return np.array(
        [
            [np.nan if v is None else float(v) for v in (r + [None] * width)[1 : 1 + width]]
            for r in rows
        ],
        dtype="float32",
    )


def build_size(rows: list[list]) -> dict[str, tuple]:
    """Capacity and count by area and size band; rows outside GB, NI and UK are ignored."""
    data = {}
    for kind, (months, block) in _blocks(rows).items():
        area, picked = None, {}
        for row in block:
            label = row[0]
            if label in AREAS:
                area = label
            elif area and isinstance(label, str):
                key = next((v for k, v in SIZE_BANDS.items() if label.startswith(k)), None)
                if key:
                    picked[(area, key)] = row
        areas = [a for a in AREAS if any(k[0] == a for k in picked)]
        bands = list(dict.fromkeys(k[1] for k in picked))
        array = np.full((1, len(areas), len(bands), len(months)), np.nan, dtype="float32")
        for (a, b), row in picked.items():
            array[0, areas.index(a), bands.index(b)] = _values([row], len(months))[0]
        data[kind] = (months, areas, bands, array)
    return data


def build_region(rows: list[list]) -> dict[str, tuple]:
    """Capacity and count by region of the UK."""
    data = {}
    for kind, (months, block) in _blocks(rows).items():
        block = [r for r in block if isinstance(r[0], str) and not r[0].upper().startswith("TOTAL")]
        data[kind] = (months, [r[0] for r in block], _values(block, len(months))[None])
    return data


def build_constituency(rows: list[list]) -> xr.Dataset:
    """Domestic capacity (MW) and installations by parliamentary constituency."""
    header = next(i for i, r in enumerate(rows) if r and r[0] == "Constituency Code")
    keep = [
        r
        for r in ([*row, None, None, None, None, None][:5] for row in rows[header + 1 :])
        if r[0]
        and r[2]
        and r[3] is not None
        and isinstance(r[0], str)
        and r[0].startswith(("E14", "W07", "S14", "N06"))
    ]
    codes = np.array([r[0] for r in keep], dtype=object)
    return xr.Dataset(
        {
            "domestic_capacity_mw": (
                ("release", "constituency"),
                np.array([[float(r[3]) for r in keep]], "float32"),
                {"units": "MW"},
            ),
            "domestic_count": (
                ("release", "constituency"),
                np.array([[float(r[4]) for r in keep]], "float32"),
                {"units": "1"},
            ),
        },
        coords={
            "constituency": codes,
            "constituency_name": ("constituency", np.array([r[2] for r in keep], dtype=object)),
        },
    )


def constituency_boundaries(sheets: dict[str, list[list]]) -> str:
    """The boundary set the vintage's constituency codes follow, from Note 3 of its Notes sheet."""
    for row in sheets.get("Notes", []):
        for cell in row:
            match = isinstance(cell, str) and re.search(r"(\d{4}) General\s+Election", cell, re.I)
            if match:
                return (
                    f"parliamentary constituencies as used in the {match.group(1)} General Election"
                )
    return "unstated in the vintage's Notes sheet"


def to_dataset(sheets: dict[str, list[list]], release: pd.Timestamp) -> xr.Dataset:
    """One vintage as an xarray dataset: size band, region and constituency tables."""
    parts = []
    size = build_size(sheets[SHEETS["size"]])
    for kind, name, units in (("capacity", "capacity_mw", "MW"), ("count", "count", "1")):
        months, areas, bands, array = size[kind]
        parts.append(
            xr.Dataset(
                {
                    f"{name}_by_size": (
                        ("release", "area", "size_band", "month"),
                        array,
                        {"units": units},
                    )
                },
                coords={
                    "area": areas,
                    "size_band": bands,
                    "month": pd.DatetimeIndex(months).to_numpy(dtype="datetime64[ns]"),
                },
            )
        )
    region = build_region(sheets[SHEETS["region"]])
    for kind, name, units in (("capacity", "capacity_mw", "MW"), ("count", "count", "1")):
        months, names, array = region[kind]
        parts.append(
            xr.Dataset(
                {f"{name}_by_region": (("release", "region", "month"), array, {"units": units})},
                coords={
                    "region": names,
                    "month": pd.DatetimeIndex(months).to_numpy(dtype="datetime64[ns]"),
                },
            )
        )
    month_axes = [p["month"].values for p in parts if "month" in p.coords]
    if any(not np.array_equal(month_axes[0], other) for other in month_axes[1:]):
        raise ValueError("the size band and region tables cover different months")
    parts.append(build_constituency(sheets[SHEETS["constituency"]]))
    ds = xr.merge(parts, join="outer").assign_coords(release=[release])
    ds.attrs = {
        "title": f"DESNZ solar photovoltaics deployment in the UK, vintage {release:%B %Y}",
        "source": "DESNZ, Energy Trends table ET 6.3 (Solar photovoltaics deployment)",
        "source_url": SOURCE_URL,
        "license": "Open Government Licence v3.0",
        "license_url": LICENSE_URL,
        "attribution": ATTRIBUTION,
        "citation": ATTRIBUTION,
        "release": f"{release:%Y-%m}",
        "capacity_basis": "cumulative installed DC capacity (total installed capacity), MW",
        "revisions": "each vintage restates earlier months; vintages sit side by side as groups",
        "month_convention": "month is the first day; values are cumulative to month end",
        "constituency_boundaries": constituency_boundaries(sheets),
        "domestic_definition": "recorded as domestic by MCS or the Central FiT register",
    }
    return ds


class DesnzSolarProvider(BaseProvider):
    """One DESNZ vintage per partition (``it`` = the data month); each is its own group."""

    name = "grid-desnz-solar"
    store_prefix = STORE_PREFIX
    append_dim = "release"
    alignment_coords = ()
    guard_memory = False
    names_in_writer = True

    def group_for(self, it) -> str:
        """Zarr group for the vintage whose data month is ``it``."""
        return f"release_{pd.Timestamp(it):%Y%m}"

    def missing_timesteps(self, desired):
        """Vintages of ``desired`` not yet in the store."""
        repo = self.get_icechunk_repo()
        session = repo.readonly_session("main")
        return [t for t in desired if not holds_data(repo, self.group_for(t), session=session)]

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> list[str]:
        """Download the current workbook if it is the vintage ``it`` names; else []."""
        page = json.loads(get_bytes(PAGE_API))
        url = workbook_url(page)
        if url is None:
            logger.info(f"{self.name}: no ET 6.3 workbook on the page")
            return []
        dest = pathlib.Path(temp_dir) / "et63.xlsx"
        dest.write_bytes(get_bytes(url))
        if (
            release_month(read_sheets(dest.read_bytes()))
            != pd.Timestamp(it).to_period("M").to_timestamp()
        ):
            logger.info(
                f"{self.name}: the current workbook is not the {pd.Timestamp(it):%Y-%m} vintage"
            )
            return []
        return [str(dest)]

    def process(
        self, input_files, it, temp_dir: pathlib.Path | None = None, **kwargs
    ) -> xr.Dataset:
        """Assemble the vintage."""
        sheets = read_sheets(pathlib.Path(input_files[0]).read_bytes())
        release = release_month(sheets)
        self.group = self.group_for(release)
        return to_dataset(sheets, release)

    def write_to_icechunk(self, repo, processed):
        """Write the vintage into its group (set by :meth:`process`)."""
        from planetary_datasets.common.store import write_to_icechunk

        return write_to_icechunk(
            repo,
            processed,
            append_dim=self.append_dim,
            message=f"{self.name}: vintage {processed['release'].values[0]}",
            alignment_coords=self.alignment_coords,
            group=self.group,
        )
