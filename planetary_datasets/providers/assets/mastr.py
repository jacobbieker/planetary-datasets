"""German Marktstammdatenregister (MaStR) unit registers as dated snapshots.

Three stores of Bundesnetzagentur's "Gesamtdatenexport", one row per unit (Einheit), appended
per export date along the ragged ``snapshot_date`` dimension (see
:mod:`planetary_datasets.providers.assets._register`):

* ``bkr/obs/energy/mastr_wind.icechunk``: wind turbines (EinheitenWind): power, rotor diameter,
  hub height, make/type, land or sea, wind park, position, commissioning and shutdown dates.
* ``bkr/obs/energy/mastr_solar.icechunk``: PV units (EinheitenSolar), rooftop included: power,
  inverter power, modules, orientation and tilt classes, use area, commissioning dates, municipality
  and postcode, position where the register publishes one.
* ``bkr/obs/energy/mastr_storage.icechunk``: electricity storage units (EinheitenStromSpeicher),
  with the usable capacity (kWh) joined from AnlagenStromSpeicher.

Snapshots are the quarterly "Stichtag" exports (2023-04-01 onwards, one per partition month) and
the current daily export. Members are read straight out of the remote zip with HTTP range
requests (only the needed XML files are transferred) and parsed as a stream. Coded fields
(operating status, energy source, orientation class, ...) are replaced by their Katalogwerte text
(German); unresolved codes are kept as the number. Booleans are int64 (1 yes, 0 no, -1 unknown).

Left out on purpose: street, house number, field/parcel text, free-text unit names (may name
private persons) and operator ids. Not ingested: the other unit types (biomass, hydro, combustion,
nuclear, geothermal, gas, consumers), market actors, locations and grid connection points.

Licence: the download page states "Lizenz: Datenlizenz Deutschland - Namensnennung - Version 2.0"
(dl-de/by-2.0, https://www.govdata.de/dl-de/by-2-0); attribution: "Bundesnetzagentur |
marktstammdatenregister.de" (the licence requires naming the provider and the source).
"""

from __future__ import annotations

import pathlib
import re
from typing import List

import pandas as pd
import requests
import xarray as xr
from loguru import logger

from planetary_datasets.providers.assets._httpzip import open_export
from planetary_datasets.providers.assets._register import RegisterProvider, frame_to_dataset

PAGE_URL = "https://www.marktstammdatenregister.de/MaStR/Datendownload"
USER_AGENT = "planetary-datasets (mastr)"
EXPORT_RE = re.compile(
    r'href="(https://download\.marktstammdatenregister\.de/(?:Stichtag/)?'
    r'Gesamtdatenexport_(\d{8})_([\d.]+)(?:_[0-9a-f]+)?\.zip)"'
)
LICENSE = (
    "Datenlizenz Deutschland - Namensnennung - Version 2.0 (dl-de/by-2.0), "
    "https://www.govdata.de/dl-de/by-2-0 . The MaStR download page "
    "(https://www.marktstammdatenregister.de/MaStR/Datendownload) states for every export: "
    "'Lizenz: Datenlizenz Deutschland - Namensnennung - Version 2.0'."
)
ATTRS = {
    "source": "Bundesnetzagentur, Marktstammdatenregister (Gesamtdatenexport)",
    "source_url": PAGE_URL,
    "license": LICENSE,
    "citation": "Bundesnetzagentur | marktstammdatenregister.de, Gesamtdatenexport",
    "attribution": "Bundesnetzagentur | marktstammdatenregister.de, dl-de/by-2.0",
    "coded_fields": "Katalogwerte text (German); unresolved codes kept as the number",
    "boolean_fields": "int64: 1 yes, 0 no, -1 unknown",
}

NS_MIN = pd.Timestamp("1700-01-01")
NS_MAX = pd.Timestamp("2200-01-01")
# column kinds: t text, c code (Katalogwerte), n number, d date, dt datetime, b boolean
COMMON = {
    "EinheitMastrNummer": ("mastr_id", "t"),
    "DatumLetzteAktualisierung": ("last_updated", "dt"),
    "Registrierungsdatum": ("registered", "d"),
    "Inbetriebnahmedatum": ("commissioned", "d"),
    "GeplantesInbetriebnahmedatum": ("planned_commissioning", "d"),
    "DatumEndgueltigeStilllegung": ("decommissioned", "d"),
    "DatumBeginnVoruebergehendeStilllegung": ("paused_from", "d"),
    "DatumWiederaufnahmeBetrieb": ("resumed", "d"),
    "EinheitBetriebsstatus": ("operating_status", "c"),
    "Energietraeger": ("energy_source", "c"),
    "Bruttoleistung": ("gross_power_kw", "n"),
    "Nettonennleistung": ("net_power_kw", "n"),
    "Bundesland": ("state", "c"),
    "Landkreis": ("district", "t"),
    "Gemeinde": ("municipality", "t"),
    "Gemeindeschluessel": ("municipality_key", "t"),
    "Postleitzahl": ("postcode", "t"),
    "Ort": ("city", "t"),
    "Laengengrad": ("longitude", "n"),
    "Breitengrad": ("latitude", "n"),
    "EegMaStRNummer": ("eeg_id", "t"),
    "LokationMaStRNummer": ("location_id", "t"),
    "Einspeisungsart": ("feed_in_type", "c"),
    "AnschlussAnHoechstOderHochSpannung": ("high_voltage_connection", "b"),
    "FernsteuerbarkeitNb": ("remote_control_grid_operator", "b"),
    "FernsteuerbarkeitDv": ("remote_control_direct_marketer", "b"),
}
WIND = COMMON | {
    "Rotordurchmesser": ("rotor_diameter_m", "n"),
    "Nabenhoehe": ("hub_height_m", "n"),
    "Hersteller": ("manufacturer", "c"),
    "Typenbezeichnung": ("model", "t"),
    "WindAnLandOderAufSee": ("land_or_sea", "c"),
    "Technologie": ("technology", "c"),
    "NameWindpark": ("wind_park", "t"),
    "Seelage": ("sea_location", "c"),
    "Wassertiefe": ("water_depth_m", "n"),
    "Kuestenentfernung": ("coast_distance_km", "n"),
    "Buergerenergie": ("citizen_energy", "b"),
    "Rotorblattenteisungssystem": ("blade_deicing", "b"),
}
SOLAR = COMMON | {
    "ArtDerSolaranlage": ("solar_type", "c"),
    "ZugeordneteWirkleistungWechselrichter": ("inverter_power_kw", "n"),
    "AnzahlModule": ("n_modules", "n"),
    "Hauptausrichtung": ("main_orientation", "c"),
    "HauptausrichtungNeigungswinkel": ("main_tilt", "c"),
    "Nebenausrichtung": ("secondary_orientation", "c"),
    "NebenausrichtungNeigungswinkel": ("secondary_tilt", "c"),
    "EinheitlicheAusrichtungUndNeigungswinkel": ("uniform_orientation_tilt", "b"),
    "Leistungsbegrenzung": ("power_limit", "c"),
    "Nutzungsbereich": ("use_area", "c"),
    "SpeicherAmGleichenOrt": ("storage_on_site", "b"),
    "NameDesSolarparks": ("solar_park", "t"),
    "Buergerenergie": ("citizen_energy", "b"),
}
STORAGE = COMMON | {
    "Technologie": ("technology", "c"),
    "Batterietechnologie": ("battery_technology", "c"),
    "ZugeordnenteWirkleistungWechselrichter": ("inverter_power_kw", "n"),
    "AcDcKoppelung": ("ac_dc_coupling", "c"),
    "Pumpspeichertechnologie": ("pumped_storage_technology", "c"),
    "PumpbetriebLeistungsaufnahme": ("pumping_power_kw", "n"),
    "SpeMastrNummer": ("storage_id", "t"),
}
UNITS = {
    "gross_power_kw": "kW",
    "net_power_kw": "kW",
    "inverter_power_kw": "kW",
    "pumping_power_kw": "kW",
    "usable_capacity_kwh": "kWh",
    "rotor_diameter_m": "m",
    "hub_height_m": "m",
    "water_depth_m": "m",
    "coast_distance_km": "km",
    "latitude": "degrees_north",
    "longitude": "degrees_east",
}


def exports_from_page(html: str) -> dict[pd.Timestamp, str]:
    """Export date -> zip URL from the download page (newest version where a date repeats)."""
    best: dict[pd.Timestamp, tuple[tuple, str]] = {}
    for url, day, version in EXPORT_RE.findall(html):
        key = tuple(int(x) for x in version.split("."))
        stamp = pd.Timestamp(day)
        if stamp not in best or key > best[stamp][0]:
            best[stamp] = (key, url)
    return {stamp: url for stamp, (_, url) in sorted(best.items())}


def read_catalog(zf) -> dict[str, str]:
    """Katalogwerte Id -> Wert."""
    from lxml import etree

    values = {}
    with zf.open("Katalogwerte.xml") as f:
        for _, el in etree.iterparse(f, tag="Katalogwert"):
            row = {c.tag: c.text for c in el}
            values[row["Id"]] = row["Wert"]
            el.clear()
    return values


def members(zf, prefix: str) -> List[str]:
    """Zip member names ``<prefix>.xml`` or ``<prefix>_<n>.xml``, numerically ordered."""
    pattern = re.compile(rf"^{prefix}(?:_(\d+))?\.xml$")
    found = [
        (int(m.group(1) or 0), i.filename)
        for i in zf.infolist()
        if (m := pattern.match(i.filename))
    ]
    return [name for _, name in sorted(found)]


def iter_records(zf, member: str, record_tag: str):
    """Yield ``{tag: text}`` for each ``record_tag`` element of one XML member."""
    from lxml import etree

    with zf.open(member) as f:
        for _, el in etree.iterparse(f, tag=record_tag):
            yield {c.tag: c.text for c in el if c.text and c.text.strip()}
            el.clear()


def _convert(raw: pd.Series, kind: str, catalog: dict[str, str]) -> pd.Series:
    if kind == "n":
        return pd.to_numeric(raw, errors="coerce").astype("float64")
    if kind in ("d", "dt"):
        width = 10 if kind == "d" else 19
        parsed = pd.to_datetime(raw.str.slice(0, width), errors="coerce", format="ISO8601")
        # Placeholder dates (e.g. year 9999) overflow datetime64[ns]: treat as missing.
        return parsed.where(parsed.between(NS_MIN, NS_MAX)).astype("datetime64[ns]")
    if kind == "b":
        return raw.map({"1": 1, "0": 0, "true": 1, "false": 0}).fillna(-1).astype("int64")
    if kind == "c":
        return raw.map(lambda v: catalog.get(v, v) if isinstance(v, str) else "").astype("category")
    return raw.fillna("").astype("category")


def table(zf, prefix: str, record_tag: str, spec: dict, catalog: dict[str, str]) -> pd.DataFrame:
    """All members of one table as a typed DataFrame (text columns categorical)."""
    parts = []
    names = members(zf, prefix)
    for number, member in enumerate(names, 1):
        rows = [{tag: rec.get(tag) for tag in spec} for rec in iter_records(zf, member, record_tag)]
        raw = pd.DataFrame(rows, columns=list(spec), dtype=object)
        parts.append(
            pd.DataFrame(
                {dst: _convert(raw[src], kind, catalog) for src, (dst, kind) in spec.items()}
            )
        )
        logger.info(f"mastr {prefix}: member {number}/{len(names)}, {len(rows)} rows")
    frame = pd.concat(parts, ignore_index=True)
    for col in frame.columns:  # concat of differing categories falls back to object
        if frame[col].dtype == object:
            frame[col] = frame[col].astype("category")
    return frame


class MaStRProvider(RegisterProvider):
    """One MaStR unit table per store; partition = a month holding an export date.

    Subclasses set ``name``, ``store_prefix``, ``unit_table``, ``record_tag``, ``spec`` and
    ``title``.
    """

    unit_table: str
    record_tag: str
    spec: dict
    title: str

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Export URL (and its date) for the partition's month; ``[]`` when there is none."""
        page = requests.get(PAGE_URL, headers={"User-Agent": USER_AGENT}, timeout=60)
        page.raise_for_status()
        start, end = self.partition_bounds(it)
        inside = [(d, u) for d, u in exports_from_page(page.text).items() if start <= d < end]
        if not inside:
            return []
        day, url = inside[-1]
        return [url, str(day.date())]

    def extra(self, zf, frame: pd.DataFrame) -> pd.DataFrame:
        """Hook for a technology to join further tables onto the unit table."""
        return frame

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Stream the unit table out of the export zip into the snapshot dataset."""
        url, day = input_files
        zf = open_export(url)
        frame = table(zf, self.unit_table, self.record_tag, self.spec, read_catalog(zf))
        frame = self.extra(zf, frame)
        attrs = ATTRS | {"title": f"{self.title} (Marktstammdatenregister)", "export_url": url}
        return frame_to_dataset(frame, pd.Timestamp(day), attrs, UNITS)


class MaStRWindProvider(MaStRProvider):
    """Wind turbines."""

    name = "mastr-wind"
    store_prefix = "bkr/obs/energy/mastr_wind.icechunk"
    unit_table = "EinheitenWind"
    record_tag = "EinheitWind"
    spec = WIND
    title = "Germany wind turbines"


class MaStRSolarProvider(MaStRProvider):
    """Photovoltaic units, rooftop included."""

    name = "mastr-solar"
    store_prefix = "bkr/obs/energy/mastr_solar.icechunk"
    unit_table = "EinheitenSolar"
    record_tag = "EinheitSolar"
    spec = SOLAR
    title = "Germany photovoltaic units"


class MaStRStorageProvider(MaStRProvider):
    """Electricity storage units with usable capacity joined from the storage systems table."""

    name = "mastr-storage"
    store_prefix = "bkr/obs/energy/mastr_storage.icechunk"
    unit_table = "EinheitenStromSpeicher"
    record_tag = "EinheitStromSpeicher"
    spec = STORAGE
    title = "Germany electricity storage units"

    def extra(self, zf, frame: pd.DataFrame) -> pd.DataFrame:
        """Add ``usable_capacity_kwh`` from AnlagenStromSpeicher via ``storage_id``."""
        capacity = {}
        for member in members(zf, "AnlagenStromSpeicher"):
            for rec in iter_records(zf, member, "AnlageStromSpeicher"):
                value = rec.get("NutzbareSpeicherkapazitaet")
                if value is not None and rec.get("MaStRNummer"):
                    capacity[rec["MaStRNummer"]] = float(value)
        frame["usable_capacity_kwh"] = (
            frame["storage_id"].astype(object).map(capacity).astype("float64")
        )
        return frame
