"""Minimal streaming reader for OpenDocument spreadsheets (``.ods``), without ``odfpy``.

Government statistics workbooks (DfT, DESNZ) are published as ODS. Only cell values are
needed, so the ``content.xml`` part is streamed row by row instead of loading the whole
tree: ``VEH0142`` holds ~26,000 rows by ~270 columns.
"""

from __future__ import annotations

import zipfile
from typing import Iterator
from xml.etree import ElementTree as ET

_TABLE = "{urn:oasis:names:tc:opendocument:xmlns:table:1.0}"
_OFFICE = "{urn:oasis:names:tc:opendocument:xmlns:office:1.0}"
_TEXT = "{urn:oasis:names:tc:opendocument:xmlns:text:1.0}"
_MAX_REPEAT = 1024


def _cell_value(cell: ET.Element):
    """The value of one cell: float for numbers, else its text, or None when empty."""
    if cell.get(_OFFICE + "value-type") in ("float", "percentage", "currency"):
        return float(cell.get(_OFFICE + "value"))
    text = "\n".join("".join(p.itertext()) for p in cell.findall(_TEXT + "p")).strip()
    return text or None


def sheet_names(path: str) -> list[str]:
    """Names of the worksheets, in workbook order."""
    names = []
    with zipfile.ZipFile(path) as zf, zf.open("content.xml") as fh:
        for _, elem in ET.iterparse(fh, events=("start",)):
            if elem.tag == _TABLE + "table":
                names.append(elem.get(_TABLE + "name"))
    return names


def read_rows(path: str, sheet: str) -> Iterator[list]:
    """Stream the rows of ``sheet``; wholly empty rows are skipped, trailing blanks trimmed."""
    with zipfile.ZipFile(path) as zf, zf.open("content.xml") as fh:
        in_sheet = False
        for event, elem in ET.iterparse(fh, events=("start", "end")):
            if elem.tag == _TABLE + "table":
                if event == "start":
                    in_sheet = elem.get(_TABLE + "name") == sheet
                elif in_sheet:
                    return
                continue
            if event != "end" or not in_sheet or elem.tag != _TABLE + "table-row":
                continue
            row: list = []
            for cell in elem:
                if cell.tag not in (_TABLE + "table-cell", _TABLE + "covered-table-cell"):
                    continue
                repeat = int(cell.get(_TABLE + "number-columns-repeated", 1))
                row.extend([_cell_value(cell)] * min(repeat, _MAX_REPEAT))
            elem.clear()
            while row and row[-1] is None:
                row.pop()
            if row:
                yield row
