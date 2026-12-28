"""Besselian elements of solar eclipses, 1901 to 2100 (NASA GSFC, Fred Espenak).

For every solar eclipse of the 20th and 21st centuries, the polynomial Besselian elements
(``x``, ``y``, ``d``, ``l1``, ``l2``, ``mu``) that give the Moon's shadow geometry at any
instant, plus the eclipse constants and the point of greatest eclipse. They are what is needed
to compute the obscuration at a place and time, for example to test solar generation estimates
against a known irradiance deficit.

Source: the static pages ``https://eclipse.gsfc.nasa.gov/SEbeselm/SEbeselm<1901|2001>/`` linked
from the Five Millennium Catalog of Solar Eclipses (``SEcat5/SE<1901-2000|2001-2100>.html``), one
HTML page per eclipse. Not on Source Cooperative or dynamical.org (searched 2026-12-28). The
catalogue lists the eclipses; a partition is refused (nothing written, retried on the next run)
when any catalogued page, other than one listed in ``KNOWN_MISSING``, cannot be fetched.
The calculations are NASA's (VSOP87/ELP2000); nothing is recomputed here.

Store ``bkr/obs/astronomy/solar_eclipse_besselian.icechunk``: ``eclipse`` is the instant of greatest
eclipse, UT, and one partition is a 50-year block (1901, 1951, 2001, 2051), the server's page
folders. ``besselian_coefficients`` has dims
``(eclipse, element, order)``: element ``x y d l1 l2 mu``, order 0 to 3, giving
``a = sum(a_n * t**n)`` with ``t`` in hours from ``t0_tdt`` (TDT); orders a page does not give
are NaN. ``delta_t_s`` converts between TDT and UT.

Licence: NASA GSFC eclipse web site, "Permission is freely granted to reproduce this data when
accompanied by an acknowledgment: "Eclipse Predictions by Fred Espenak, NASA's GSFC""
(each eclipse page; NASA copyright information: https://eclipse.gsfc.nasa.gov/SEpubs/copyright.html).

Environment: none.
"""

from __future__ import annotations

import html
import pathlib
import re
import time
import urllib.error
import urllib.request

import numpy as np
import pandas as pd
import xarray as xr

from planetary_datasets.base import BaseProvider
from planetary_datasets.common.download import PERMANENT_ERRORS, with_retries
from planetary_datasets.common.store import existing_times

BASE = "https://eclipse.gsfc.nasa.gov"
SOURCE_URL = "https://eclipse.gsfc.nasa.gov/SEcat5/SE.html"
LICENSE_URL = "https://eclipse.gsfc.nasa.gov/SEpubs/copyright.html"
ACKNOWLEDGEMENT = "Eclipse Predictions by Fred Espenak, NASA's GSFC"
PERMISSION = (
    "Permission is freely granted to reproduce this data when accompanied by an acknowledgment"
)
LICENSE_TEXT = (
    f'NASA GSFC eclipse web site: "{PERMISSION}: "{ACKNOWLEDGEMENT}"" (NASA material is not'
    " protected by copyright unless noted; https://eclipse.gsfc.nasa.gov/SEpubs/copyright.html)"
)
STORE_PREFIX = "bkr/obs/astronomy/solar_eclipse_besselian.icechunk"
USER_AGENT = "planetary-datasets (eclipse-besselian)"
REQUEST_GAP = 0.5
BLOCKS = (1901, 1951, 2001, 2051)
SPAN = 50
ELEMENTS = ("x", "y", "d", "l1", "l2", "mu")
ORDERS = 4
#: Values on each order row of the polynomial table (x y d l1 l2 mu, then fewer at higher order).
ROW_VALUES = {0: 6, 1: 6, 2: 5, 3: 2}
#: Catalogued pages known to be absent from the server (none; 452 of 452 were fetched).
KNOWN_MISSING: frozenset[str] = frozenset()
KINDS = {"T": "total", "A": "annular", "H": "hybrid", "P": "partial"}

PLOT = re.compile(r"SEplot/SEplot(\d{4})/(SE\d{4}[A-Z][a-z]{2}\d{2}[TAHP])\.GIF")
NUMBER = r"([-+]?\d+(?:\.\d+)?)"


class IncompleteBlockError(RuntimeError):
    """A catalogued page of a block could not be fetched, so the block is not written."""


class PageNotPublished(FileNotFoundError):
    """The server answered 404 for a page."""


def block_of(it) -> int:
    """First year (1901, 1951, 2001 or 2051) of the 50-year block holding ``it``.

    The server keeps its Besselian pages in 50-year folders; the catalogue pages are centuries.
    """
    year = pd.Timestamp(it).year
    block = 1901 + SPAN * ((year - 1901) // SPAN)
    if block not in BLOCKS:
        raise ValueError(f"{year} is outside 1901-2100")
    return block


def catalog_url(block: int) -> str:
    """The Five Millennium Catalog page (a century) holding the 50-year ``block``."""
    century = 1901 + 100 * ((block - 1901) // 100)
    return f"{BASE}/SEcat5/SE{century}-{century + 99}.html"


def page_url(block: int, name: str) -> str:
    """The Besselian elements page of the eclipse ``name`` (``SE2026Aug12T``)."""
    return f"{BASE}/SEbeselm/SEbeselm{block}/{name}beselm.html"


def get_text(url: str, timeout: float = 120.0) -> str | None:
    """The text of ``url``; None for a 404, other failures are retried and then raised."""

    def attempt() -> str:
        request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                return response.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                raise PageNotPublished(url) from exc
            if exc.code in (401, 403, 410):
                raise PermissionError(f"{url}: HTTP {exc.code}") from exc
            raise

    errors: list[BaseException] = []

    def permanent(exc: BaseException) -> bool:
        if isinstance(exc, PERMANENT_ERRORS):
            errors.append(exc)
            return True
        return False

    text = with_retries(attempt, url, retries=4, backoff=5.0, is_permanent=permanent)
    if errors:
        if isinstance(errors[0], PageNotPublished):
            return None
        raise errors[0]
    return text


def catalog_names(text: str, block: int | None = None) -> list[str]:
    """Eclipse page names (``SE2026Aug12T``) in catalogue order, those of ``block`` if given."""
    names = list(dict.fromkeys(m.group(2) for m in PLOT.finditer(text)))
    if block is not None:
        names = [n for n in names if block <= int(n[2:6]) < block + SPAN]
    if not names:
        raise ValueError("no eclipses found on the catalogue page")
    return names


def plain(page: str) -> str:
    """The text of an HTML page with tags removed and entities decoded."""
    return html.unescape(re.sub(r"<[^>]+>", "", page))


def angle(text: str) -> float:
    """Degrees from ``+14°48'04.5"``, ``0°59'45.1"`` or ``15'47.0"`` (a leading minus negates)."""
    sign = -1.0 if text.strip().startswith("-") else 1.0
    parts = [float(p) for p in re.findall(r"\d+(?:\.\d+)?", text)]
    if "°" not in text:
        parts = [0.0, *parts]
    return sign * sum(p / 60.0**i for i, p in enumerate(parts))


def hms(text: str) -> float:
    """Decimal hours from ``17:45:53.8``."""
    h, m, s = text.split(":")
    return int(h) + int(m) / 60 + float(s) / 3600


def _float(pattern: str, text: str) -> float:
    match = re.search(pattern, text)
    return float(match.group(1)) if match else np.nan


def parse_page(page: str, name: str) -> dict:
    """The elements and constants of one eclipse page as a flat dict.

    Raises:
        ValueError: The page lacks the greatest-eclipse block or the polynomial table.
    """
    text = plain(page)
    date = pd.to_datetime(name[2:-1], format="%Y%b%d")
    out: dict = {"name": name, "kind": KINDS[name[-1]]}

    greatest = re.search(
        r"Instant of\s+(\d\d:\d\d:\d\d\.\d)\s+TDT\s+J\.D\. =\s+(\d+\.\d+)\s+"
        r"Greatest Eclipse:\s+\(=(\d\d:\d\d:\d\d\.\d) UT\)",
        text,
    )
    if greatest is None:
        raise ValueError(f"{name}: no greatest-eclipse block")
    out["jd_greatest_tdt"] = float(greatest.group(2))
    out["jd_equatorial_conjunction_tdt"] = _float(
        r"Equatorial Conjunction:\s+\d\d:\d\d:\d\d\.\d TDT\s+J\.D\. =\s+(\d+\.\d+)", text
    )
    out["jd_ecliptic_conjunction_tdt"] = _float(
        r"Ecliptic Conjunction:\s+\d\d:\d\d:\d\d\.\d TDT\s+J\.D\. =\s+(\d+\.\d+)", text
    )
    for key, pattern in (
        ("gamma", rf"Gamma =\s*{NUMBER}"),
        ("magnitude", rf"Eclipse Magnitude =\s*{NUMBER}"),
        ("delta_t_s", rf"ΔT =\s*{NUMBER} s"),
        ("lunation", rf"Lunation No\. =\s*{NUMBER}"),
        ("k1", rf"k1 =\s*{NUMBER}"),
        ("k2", rf"k2 =\s*{NUMBER}"),
        ("delta_b_arcsec", rf"Δb =\s*{NUMBER}"),
        ("delta_l_arcsec", rf"Δl =\s*{NUMBER}"),
        ("tan_f1", rf"Tan ƒ1 =\s*{NUMBER}"),
        ("tan_f2", rf"Tan ƒ2 =\s*{NUMBER}"),
    ):
        out[key] = _float(pattern, text)
    saros = re.search(r"Saros Series =\s*(\d+) \((\d+)/(\d+)\)", text)
    out["saros"], out["saros_member"], out["saros_members"] = (
        tuple(float(g) for g in saros.groups()) if saros else (np.nan,) * 3
    )
    ephemerides = re.search(r"Ephemerides =\s*(\S+)", text)
    out["ephemerides"] = ephemerides.group(1) if ephemerides else ""

    ras = re.findall(r"R\.A\. =\s*(\d+)h(\d+)m([\d.]+)s", text)
    decs = re.findall(r"Dec\. =\s*([-+]\d+°\d+'[\d.]+\")", text)
    sds = re.findall(r"Semi-Diameter =\s*(\d+'[\d.]+\")", text)
    pars = re.findall(r"Eq\.Hor\.Par\. =\s*([\d°']*[\d.]+\")", text)
    for i, key in enumerate(("sun", "moon")):
        if len(ras) > i:
            h, m, s = ras[i]
            out[f"{key}_ra_deg"] = 15.0 * (int(h) + int(m) / 60 + float(s) / 3600)
        else:
            out[f"{key}_ra_deg"] = np.nan
        out[f"{key}_dec_deg"] = angle(decs[i]) if len(decs) > i else np.nan
        out[f"{key}_semidiameter_deg"] = angle(sds[i]) if len(sds) > i else np.nan
        out[f"{key}_horizontal_parallax_deg"] = angle(pars[i]) if len(pars) > i else np.nan

    poly = re.search(
        r"Polynomial Besselian Elements for:\s+(\d{4} \w{3} \d+)\s+(\d\d:\d\d:\d\d\.\d) TDT"
        r"\s+\(=t0\)"
        r"\s+n\s+x\s+y\s+d\s+l1\s+l2\s+μ\s+((?:\s*\d +[-+\d. ]+\n?){2,4})",
        text,
    )
    if poly is None:
        raise ValueError(f"{name}: no polynomial table")
    out["t0_tdt"] = pd.Timestamp(pd.to_datetime(poly.group(1), format="%Y %b %d")) + pd.Timedelta(
        hours=hms(poly.group(2))
    )
    coefficients = np.full((len(ELEMENTS), ORDERS), np.nan)
    for row in poly.group(3).strip().splitlines():
        values = row.split()
        order = int(values[0])
        if len(values) - 1 != ROW_VALUES.get(order):
            raise ValueError(
                f"{name}: order {order} row has {len(values) - 1} values, expected "
                f"{ROW_VALUES.get(order)}"
            )
        for element, value in enumerate(values[1:]):
            coefficients[element, order] = float(value)
    out["coefficients"] = coefficients

    point = re.search(
        r"Greatest Eclipse:\s+Time =\s+\d\d:\d\d:\d\d\.\d UT\s+Lat =\s*(\d+)°\s*([\d.]+)'([NS])\s+"
        r"Long =\s*(\d+)°\s*([\d.]+)'([EW])\s+\(GE\)\s+Sun Altitude =\s*" + NUMBER + "°",
        text,
    )
    if point:
        lat = int(point.group(1)) + float(point.group(2)) / 60
        lon = int(point.group(4)) + float(point.group(5)) / 60
        out["greatest_lat"] = lat if point.group(3) == "N" else -lat
        out["greatest_lon"] = lon if point.group(6) == "E" else -lon
        out["sun_altitude_deg"] = float(point.group(7))
    central = re.search(
        r"\(GE\)\s+Sun Altitude =\s*[-+\d.]+°\s+Path Width =\s*" + NUMBER + r" km\s+"
        r"Sun Azimuth =\s*" + NUMBER + r"°\s+Central Duration =\s*(\d+)m([\d.]+)s",
        text,
    )
    if central:
        out["path_width_km"] = float(central.group(1))
        out["sun_azimuth_deg"] = float(central.group(2))
        out["central_duration_s"] = 60 * int(central.group(3)) + float(central.group(4))
    out["non_central"] = "Non-Central Eclipse" in text

    ut = pd.Timestamp(date + pd.Timedelta(hours=hms(greatest.group(3))))
    # The name carries the TDT-based calendar date; the UT clock can fall on the next or
    # previous day, which the Julian date settles.
    jd_ut = pd.Timestamp("2000-01-01 12:00") + pd.Timedelta(days=out["jd_greatest_tdt"] - 2451545.0)
    jd_ut -= pd.Timedelta(seconds=out["delta_t_s"])
    ut += pd.Timedelta(days=int(round((jd_ut - ut).total_seconds() / 86400)))
    out["time_greatest_ut"] = ut
    return out


SCALARS = {
    "gamma": ("1", "least distance of the shadow axis from Earth's centre, Earth radii"),
    "magnitude": ("1", "eclipse magnitude at greatest eclipse"),
    "delta_t_s": ("s", "TT minus UT used"),
    "lunation": ("1", "lunation number"),
    "saros": ("1", "saros series"),
    "saros_member": ("1", "member number in the saros series"),
    "saros_members": ("1", "members in the saros series"),
    "k1": ("1", "Moon/Earth radius ratio for the penumbra"),
    "k2": ("1", "Moon/Earth radius ratio for the umbra"),
    "delta_b_arcsec": ("arcsec", "shift in lunar position, latitude"),
    "delta_l_arcsec": ("arcsec", "shift in lunar position, longitude"),
    "tan_f1": ("1", "tangent of the penumbral cone half-angle"),
    "tan_f2": ("1", "tangent of the umbral cone half-angle"),
    "jd_greatest_tdt": ("day", "Julian date of greatest eclipse, TDT"),
    "jd_equatorial_conjunction_tdt": ("day", "Julian date of conjunction in right ascension, TDT"),
    "jd_ecliptic_conjunction_tdt": ("day", "Julian date of conjunction in ecliptic longitude, TDT"),
    "sun_ra_deg": ("degree", "Sun right ascension at greatest eclipse"),
    "sun_dec_deg": ("degree", "Sun declination at greatest eclipse"),
    "sun_semidiameter_deg": ("degree", "Sun semi-diameter"),
    "sun_horizontal_parallax_deg": ("degree", "Sun equatorial horizontal parallax"),
    "moon_ra_deg": ("degree", "Moon right ascension at greatest eclipse"),
    "moon_dec_deg": ("degree", "Moon declination at greatest eclipse"),
    "moon_semidiameter_deg": ("degree", "Moon semi-diameter"),
    "moon_horizontal_parallax_deg": ("degree", "Moon equatorial horizontal parallax"),
    "greatest_lat": ("degree_north", "latitude of the point of greatest eclipse"),
    "greatest_lon": ("degree_east", "longitude of the point of greatest eclipse"),
    "sun_altitude_deg": ("degree", "Sun altitude at the point of greatest eclipse"),
    "sun_azimuth_deg": ("degree", "Sun azimuth at the point of greatest eclipse (central only)"),
    "path_width_km": ("km", "width of the central path at greatest eclipse (central only)"),
    "central_duration_s": ("s", "duration of totality or annularity at greatest eclipse"),
}


def to_dataset(parsed: list[dict]) -> xr.Dataset:
    """The eclipses as one dataset on the ``eclipse`` axis, ascending in time."""
    parsed = sorted(parsed, key=lambda p: p["time_greatest_ut"])
    data: dict = {
        key: (
            ("eclipse",),
            np.array([p.get(key, np.nan) for p in parsed], dtype="float64"),
            {"units": units, "long_name": long_name},
        )
        for key, (units, long_name) in SCALARS.items()
    }
    data["besselian_coefficients"] = (
        ("eclipse", "element", "order"),
        np.stack([p["coefficients"] for p in parsed]),
        {
            "units": "1",
            "long_name": (
                "polynomial Besselian element coefficients a_n for n = order, t in hours from "
                "t0_tdt; x, y, l1, l2 in Earth radii, d and mu in degrees"
            ),
        },
    )
    data["t0_tdt"] = (
        ("eclipse",),
        np.array([p["t0_tdt"] for p in parsed], dtype="datetime64[ns]"),
        {"long_name": "epoch t0 of the polynomials, TDT"},
    )
    data["kind"] = (("eclipse",), np.array([p["kind"] for p in parsed], dtype="<U8"))
    data["non_central"] = (("eclipse",), np.array([p["non_central"] for p in parsed], dtype=bool))
    data["page"] = (("eclipse",), np.array([p["name"] for p in parsed], dtype="<U16"))
    data["ephemerides"] = (("eclipse",), np.array([p["ephemerides"] for p in parsed], dtype="<U24"))
    return xr.Dataset(
        data,
        coords={
            "eclipse": np.array([p["time_greatest_ut"] for p in parsed], dtype="datetime64[ns]"),
            "element": np.array(ELEMENTS, dtype="<U2"),
            "order": np.arange(ORDERS),
        },
        attrs={
            "title": "Besselian elements of solar eclipses 1901-2100",
            "source": "NASA GSFC, Fred Espenak, Five Millennium Catalog of Solar Eclipses",
            "source_url": SOURCE_URL,
            "license": LICENSE_TEXT,
            "license_url": LICENSE_URL,
            "attribution": ACKNOWLEDGEMENT,
            "citation": ACKNOWLEDGEMENT,
            "time_convention": "eclipse = instant of greatest eclipse, UT; elements in TDT",
            "coverage": "1901-2100, one partition per 50-year block of the server's page folders",
        },
    )


class SolarEclipseBesselianProvider(BaseProvider):
    """Besselian elements of the solar eclipses of one 50-year block per partition."""

    name = "astronomy-eclipse-besselian"
    store_prefix = STORE_PREFIX
    append_dim = "eclipse"
    alignment_coords = ("element", "order")
    guard_memory = False
    names_in_writer = True

    def missing_timesteps(self, desired):
        """Blocks of ``desired`` with no eclipse stored in their years."""
        have = pd.DatetimeIndex(np.asarray(existing_times(self.get_icechunk_repo(), "eclipse")))
        out = []
        for it in desired:
            block = block_of(it)
            inside = (have >= pd.Timestamp(f"{block}-01-01")) & (
                have < pd.Timestamp(f"{block + SPAN}-01-01")
            )
            if not inside.any():
                out.append(it)
        return out

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> list[str]:
        """Download the block's catalogue page and every eclipse page into ``temp_dir``."""
        block = block_of(it)
        catalogue = get_text(catalog_url(block))
        if catalogue is None:
            return []
        directory = pathlib.Path(temp_dir)
        paths, missing = [], []
        names = catalog_names(catalogue, block)
        for name in names:
            time.sleep(REQUEST_GAP)
            page = get_text(page_url(block, name))
            if page is None:
                missing.append(name)
                continue
            path = directory / f"{name}.html"
            path.write_text(page)
            paths.append(str(path))
        unexpected = sorted(set(missing) - KNOWN_MISSING)
        if unexpected:
            raise IncompleteBlockError(
                f"{self.name}: {len(paths)} of {len(names)} catalogued pages of {block} fetched; "
                f"missing {unexpected[:10]}"
            )
        return paths

    def process(self, input_files, it, temp_dir=None, **kwargs) -> xr.Dataset:
        """Parse the block's pages into one dataset."""
        parsed = [
            parse_page(pathlib.Path(p).read_text(), pathlib.Path(p).stem) for p in input_files
        ]
        return to_dataset(parsed)

    def write_to_icechunk(self, repo, processed):
        """Write the block, then put the eclipse axis back in order.

        Blocks may be written in any order; the sort follows each write so the axis is always
        ascending. It remaps chunk references only, and this store has a single writer.
        """
        written = super().write_to_icechunk(repo, processed)
        if written and not self.axis_sorted():
            self.sort_axis()
        return written
