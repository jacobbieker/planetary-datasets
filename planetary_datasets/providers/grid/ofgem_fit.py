"""Ofgem Feed-in Tariff installation reports, aggregated to LSOA cells.

Ofgem publishes a quarterly register of every installation on the Feed-in Tariff (solar PV,
wind, hydro, anaerobic digestion, micro CHP; commissioned 2010-2019 and still paid) as three
``.xlsx`` parts of one row per installation. Only aggregates are stored, in two tables of each
report. ``llsoa_*`` (axis ``llsoa_cell``): installations up to 50 kW by 2011 lower-layer super
output area, commissioning year, technology, domestic or other, extension flag and capacity band.
``la_*`` (axis ``la_cell``): all installations, including those above 50 kW, by local authority,
commissioning month, technology, installation type, extension flag and band. No row, postcode,
tariff code or FIT ID is kept; each cell is a count and sums over one or more installations.

Each quarterly report restates the register (installations are added late, capacities
corrected), so each report is its own Zarr group, ``report_<YYYYMMDD>`` (the quarter end), of one
store, with a one-element ``release`` axis. The cell axes are ragged and differ between reports.
Each table has ``count``, ``installed_kw`` and ``declared_net_kw`` variables.

Capacity bands (installed capacity, kW): ``<=4``, ``4-10``, ``10-50``, ``50-250``, ``>250``;
a missing capacity is ``unknown``. Rows without an LLSOA code (for example Northern Ireland or
unmatched postcodes) are kept under ``unknown``, as are blank local authorities. The ``FIT ID``
of every row is held in memory only, to refuse a report whose parts overlap (the same
installation in two parts); it is never written. Rows with no commissioning date are dropped and
counted in the ``dropped_without_date`` attribute.

Licence: Open Government Licence v3.0 (Ofgem website, Crown copyright); contains public sector
information licensed under the OGL v3.0. Source:
https://www.ofgem.gov.uk/environmental-and-social-schemes/feed-tariffs-fit/feed-tariff-installation-reports

The reports are read as a stream, so memory is bounded by the number of cells, not rows.

Environment: none. Workbooks are read with the standard library only.
"""

from __future__ import annotations

import pathlib
import re
import urllib.parse
import zipfile
from collections import defaultdict
from collections.abc import Iterator
from xml.etree import ElementTree as ET

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common.store import holds_data
from planetary_datasets.providers.grid.desnz_solar import column_index, get_bytes

SOURCE_URL = (
    "https://www.ofgem.gov.uk/environmental-and-social-schemes/feed-tariffs-fit/"
    "feed-tariff-installation-reports"
)
REPORT_URL = "https://www.ofgem.gov.uk/transparency-document/feed-tariff-installation-report-"
SITE = "https://www.ofgem.gov.uk"
LICENSE_URL = "https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/"
ATTRIBUTION = (
    "Contains public sector information licensed under the Open Government Licence v3.0. "
    "Source: Ofgem, Feed-in Tariff installation report."
)
STORE_PREFIX = "bkr/obs/grid/ofgem_fit.icechunk"
USER_AGENT = "planetary-datasets (ofgem-fit)"
NS = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"
EXCEL_EPOCH = pd.Timestamp("1899-12-30")
BAND_EDGES = ((4.0, "<=4"), (10.0, "4-10"), (50.0, "10-50"), (250.0, "50-250"))
BAND_TOP = ">250"
UNKNOWN = "unknown"
SMALL_BANDS = ("<=4", "4-10", "10-50")
REQUIRED = {
    "extension": "extension (y/n)",
    "technology": "technology",
    "installed": "installed capacity",
    "declared": "declared net capacity",
    "commissioned": "commissioning date",
    "type": "installation type",
    "llsoa": "llsoa code",
    "local_authority": "local authority",
}
FIT_ID = "fit id"
MONTHS = (
    "january february march april may june july august september october november december"
).split()
QUARTER_ENDS = ((3, 31), (6, 30), (9, 30), (12, 31))


def report_slug(quarter_end: pd.Timestamp) -> str:
    """The Ofgem page slug of the report for the quarter ending ``quarter_end``."""
    ts = pd.Timestamp(quarter_end)
    return f"{ts.day}-{MONTHS[ts.month - 1]}-{ts.year}"


def is_quarter_end(it) -> bool:
    """Whether ``it`` is 31 March, 30 June, 30 September or 31 December."""
    ts = pd.Timestamp(it)
    return (ts.month, ts.day) in QUARTER_ENDS


def part_urls(page: str) -> list[str]:
    """The ``.xlsx`` part URLs linked from a report page, in part order, absolute."""
    links = re.findall(r'href="([^"]+\.xlsx)"', page)
    urls = sorted({urllib.parse.urljoin(SITE, link.replace("&amp;", "&")) for link in links})

    def part(url: str) -> int:
        match = re.search(r"part[ _]?(\d)", urllib.parse.unquote(url), re.IGNORECASE)
        return int(match.group(1)) if match else 0

    return sorted(urls, key=part)


def capacity_band(kw: float | None) -> str:
    """The capacity band label of an installed capacity in kW."""
    if kw is None or kw != kw:
        return UNKNOWN
    for edge, label in BAND_EDGES:
        if kw <= edge:
            return label
    return BAND_TOP


def _strings(archive: zipfile.ZipFile) -> list[str]:
    strings: list[str] = []
    if "xl/sharedStrings.xml" not in archive.namelist():
        return strings
    with archive.open("xl/sharedStrings.xml") as handle:
        for _, element in ET.iterparse(handle):
            if element.tag == f"{NS}si":
                strings.append("".join(t.text or "" for t in element.iter(f"{NS}t")))
                element.clear()
    return strings


def iter_rows(path: str | pathlib.Path) -> Iterator[list]:
    """Rows of the first worksheet of an ``.xlsx``, streamed (strings, floats or None)."""
    with zipfile.ZipFile(path) as archive:
        strings = _strings(archive)
        sheets = sorted(
            n for n in archive.namelist() if re.fullmatch(r"xl/worksheets/sheet\d+\.xml", n)
        )
        with archive.open(sheets[0]) as handle:
            for _, row in ET.iterparse(handle):
                if row.tag != f"{NS}row":
                    continue
                cells: dict[int, object] = {}
                for cell in row.findall(f"{NS}c"):
                    value = cell.find(f"{NS}v")
                    kind = cell.get("t")
                    if kind == "inlineStr":
                        cells[column_index(cell.get("r"))] = "".join(
                            t.text or "" for t in cell.iter(f"{NS}t")
                        )
                    elif value is None or value.text is None:
                        continue
                    elif kind == "s":
                        cells[column_index(cell.get("r"))] = strings[int(value.text)]
                    elif kind in ("str", "e", "b"):
                        cells[column_index(cell.get("r"))] = value.text
                    else:
                        cells[column_index(cell.get("r"))] = float(value.text)
                row.clear()
                yield [cells.get(i) for i in range(max(cells, default=-1) + 1)]


def locate_columns(header: list) -> dict[str, int] | None:
    """Column positions by field if ``header`` is the table header row, else None."""
    names = {str(v).strip().lower(): i for i, v in enumerate(header) if isinstance(v, str)}
    if not all(wanted in names for wanted in REQUIRED.values()):
        return None
    columns = {key: names[wanted] for key, wanted in REQUIRED.items()}
    if FIT_ID in names:
        columns["fit_id"] = names[FIT_ID]
    return columns


def month_of(value) -> pd.Timestamp | None:
    """First day of the month of an Excel serial or a date string, or None."""
    if value is None or value == "":
        return None
    if isinstance(value, float):
        stamp = EXCEL_EPOCH + pd.Timedelta(days=value)
    else:
        stamp = pd.to_datetime(str(value), errors="coerce", dayfirst=True)
    if pd.isna(stamp):
        return None
    return pd.Timestamp(year=stamp.year, month=stamp.month, day=1)


def _clean(value) -> str:
    text = "" if value is None else str(value).strip()
    return text if text else UNKNOWN


def _kw(value) -> float:
    if isinstance(value, float):
        return value
    try:
        return float(str(value).replace(",", ""))
    except ValueError:
        return float("nan")


class Aggregate:
    """Running sums of installations in the two published tables.

    ``llsoa`` table: (llsoa, calendar year, technology, domestic or other, extension, band) for
    installations up to 50 kW; ``la`` table: (local authority, month, technology, installation
    type, extension, band) for all installations, which is where those above 50 kW appear.
    """

    def __init__(self) -> None:
        """Start with no cells and no header seen."""
        self.llsoa: dict[tuple, list[float]] = defaultdict(lambda: [0.0, 0.0, 0.0])
        self.la: dict[tuple, list[float]] = defaultdict(lambda: [0.0, 0.0, 0.0])
        self.rows = 0
        self.dropped_without_date = 0
        self.fit_ids: set[float] = set()
        self.columns: dict[str, int] | None = None

    def add(self, row: list) -> None:
        """Fold one worksheet row in (header and title rows are recognised and skipped)."""
        if self.columns is None:
            self.columns = locate_columns(row)
            return
        columns = self.columns

        def get(key):
            return row[columns[key]] if columns[key] < len(row) else None

        technology = get("technology")
        if technology is None or str(technology).strip() == "":
            return
        self.rows += 1
        if "fit_id" in columns and get("fit_id") is not None:
            fit_id = get("fit_id")
            if fit_id in self.fit_ids:
                raise ValueError(f"FIT ID {fit_id} appears twice: the report parts overlap")
            self.fit_ids.add(fit_id)
        month = month_of(get("commissioned"))
        if month is None:
            self.dropped_without_date += 1
            return
        installed = _kw(get("installed"))
        declared = _kw(get("declared"))
        band = capacity_band(installed)
        technology = _clean(technology)
        kind = _clean(get("type"))
        extension = _clean(get("extension"))
        values = (
            1.0,
            0.0 if installed != installed else installed,
            0.0 if declared != declared else declared,
        )
        keys = [
            (self.la, (_clean(get("local_authority")), month, technology, kind, extension, band))
        ]
        if band in SMALL_BANDS:
            domestic = "domestic" if kind.lower() == "domestic" else "other"
            keys.append(
                (
                    self.llsoa,
                    (_clean(get("llsoa")), month.year, technology, domestic, extension, band),
                )
            )
        for table, key in keys:
            cell = table[key]
            for i, value in enumerate(values):
                cell[i] += value

    def read(self, path: str | pathlib.Path) -> None:
        """Fold in every row of one report part."""
        self.columns = None
        for row in iter_rows(path):
            self.add(row)
        if self.columns is None:
            raise ValueError(f"{path}: no header row with {sorted(REQUIRED.values())}")


def _table(cells: dict[tuple, list[float]], prefix: str, dims: tuple[str, ...]) -> xr.Dataset:
    """One aggregate table as variables on the ``<prefix>_cell`` axis, sorted by key."""
    if not cells:
        raise ValueError(f"the report has no installations for the {prefix} table")
    keys = sorted(cells)
    values = np.array([cells[k] for k in keys])
    columns = list(zip(*keys, strict=True))
    axis = f"{prefix}_cell"
    data = {}
    for name, column in zip(dims, columns, strict=True):
        dtype = "datetime64[ns]" if name == "month" else "int16" if name == "year" else str
        data[f"{prefix}_{name}"] = (axis, np.array(column, dtype=dtype))
    data[f"{prefix}_count"] = (
        ("release", axis),
        values[:, 0].astype("int32")[None],
        {"units": "1"},
    )
    data[f"{prefix}_installed_kw"] = (("release", axis), values[:, 1][None], {"units": "kW"})
    data[f"{prefix}_declared_net_kw"] = (("release", axis), values[:, 2][None], {"units": "kW"})
    return xr.Dataset(data, coords={axis: np.arange(len(keys), dtype="int32")})


def to_dataset(agg: Aggregate, quarter_end: pd.Timestamp) -> xr.Dataset:
    """One report as an xarray dataset with an ``llsoa_cell`` and a ``la_cell`` table."""
    llsoa_dims = ("llsoa", "year", "technology", "kind", "extension", "band")
    la_dims = ("local_authority", "month", "technology", "installation_type", "extension", "band")
    ds = xr.merge(
        [_table(agg.llsoa, "llsoa", llsoa_dims), _table(agg.la, "la", la_dims)]
    ).assign_coords(release=[pd.Timestamp(quarter_end)])
    ds.attrs = {
        "title": f"Ofgem Feed-in Tariff installation report {pd.Timestamp(quarter_end):%d %B %Y}"
        ", aggregated",
        "source": "Ofgem, Feed-in Tariff installation report (register of installations)",
        "source_url": SOURCE_URL,
        "license": "Open Government Licence v3.0",
        "license_url": LICENSE_URL,
        "attribution": ATTRIBUTION,
        "citation": ATTRIBUTION,
        "report_date": f"{pd.Timestamp(quarter_end):%Y-%m-%d}",
        "aggregation": "sum and count of installations per cell; no individual rows are stored",
        "llsoa_table": "installations up to 50 kW by 2011 LLSOA and commissioning year",
        "la_table": "all installations by local authority and commissioning month",
        "month_convention": "month is the first day of the commissioning month",
        "capacity_bands_kw": "<=4, 4-10, 10-50, 50-250, >250 on installed capacity",
        "installations": int(sum(v[0] for v in agg.la.values())),
        "dropped_without_date": agg.dropped_without_date,
    }
    return ds


class OfgemFitProvider(BaseProvider):
    """One quarterly report per partition (``it`` = quarter end); each is its own group."""

    name = "grid-ofgem-fit"
    store_prefix = STORE_PREFIX
    append_dim = "release"
    alignment_coords = ()
    guard_memory = False
    names_in_writer = True

    def group_for(self, it) -> str:
        """Zarr group for the report of quarter end ``it``."""
        return f"report_{pd.Timestamp(it):%Y%m%d}"

    def missing_timesteps(self, desired):
        """Quarter ends of ``desired`` not yet in the store."""
        repo = self.get_icechunk_repo()
        session = repo.readonly_session("main")
        return [t for t in desired if not holds_data(repo, self.group_for(t), session=session)]

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> list[str]:
        """Download the three parts of the report for quarter end ``it``; [] if not published."""
        if not is_quarter_end(it):
            logger.info(f"{self.name}: {pd.Timestamp(it):%Y-%m-%d} is not a quarter end")
            return []
        try:
            page = get_bytes(REPORT_URL + report_slug(it)).decode("utf-8", "replace")
        except FileNotFoundError:
            logger.info(f"{self.name}: no report for {pd.Timestamp(it):%Y-%m-%d}")
            return []
        urls = part_urls(page)
        if not urls:
            logger.info(f"{self.name}: the report page for {it} links no workbook")
            return []
        paths = []
        for n, url in enumerate(urls, 1):
            dest = pathlib.Path(temp_dir) / f"part{n}.xlsx"
            dest.write_bytes(get_bytes(url, timeout=900.0))
            paths.append(str(dest))
        return paths

    def process(
        self, input_files, it, temp_dir: pathlib.Path | None = None, **kwargs
    ) -> xr.Dataset:
        """Aggregate every part into the report's dataset."""
        agg = Aggregate()
        for path in input_files:
            agg.read(path)
        self.group = self.group_for(it)
        return to_dataset(agg, pd.Timestamp(it))

    def write_to_icechunk(self, repo, processed):
        """Write the report into its group (set by :meth:`process`)."""
        from planetary_datasets.common.store import write_to_icechunk

        return write_to_icechunk(
            repo,
            processed,
            append_dim=self.append_dim,
            message=f"{self.name}: report {processed['release'].values[0]}",
            alignment_coords=self.alignment_coords,
            group=self.group,
        )
