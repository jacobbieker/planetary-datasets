"""Offline tests for the EBAS aerosol store: the catalogue and downloads are replaced by fakes.

The NetCDF files are synthetic but laid out like NILU's exports: ``time`` with
``time_bnds``, a variable per component and statistic with extra dimensions
(``Wavelength``, ``Location``), a ``<var>_qc`` flag array and a ``<var>_ebasmetadata`` JSON
array, with the metadata in variable attributes (current files) or only in the JSON
(older files).
"""

from __future__ import annotations

import json
import os
import pathlib
import shutil

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.common import multidim
from planetary_datasets.providers.observations import ebas
from planetary_datasets.providers.observations.ebas import (
    EMPTY_SOURCE,
    Catalog,
    EBASProvider,
    component_family,
    is_candidate,
    open_ebas,
    parse_catalog,
    parse_name,
    read_file,
    settled,
)

NEPH = (
    "ES0022R.{start}.20160707000000.nephelometer..pm10.1y.1h."
    "ES05L_Ecotech_Aurora_3000_MSA.ES05L_neph_control_lev2.lev2.nc"
)
FILTER = (
    "NO0762R.19890101070000.20181210133000.filter_3pack...2y.1d.NO01L_f3p_d_0762.NO01L_IC.lev2.nc"
)
NRT = (
    "AT0034G.20241217110000.20261117085001.nephelometer...23mo.1h."
    "AT04L_neph_NRT.AT04L_neph.lev1.5.nc"
)
OZONE = (
    "AM0001R.20081231200000.20140501000000.uv_abs.ozone.air.4y.1h.AM01L_uv_abs_02.AM01L_uv_abs..nc"
)


def _days(times: pd.DatetimeIndex) -> np.ndarray:
    return ((times - pd.Timestamp("1900-01-01")) / pd.Timedelta("1D")).to_numpy()


def neph_file(
    path: pathlib.Path, year: int, license: str = "https://creativecommons.org/licenses/by/4.0/"
):
    """A current-format nephelometer file: scattering at three wavelengths and pressure."""
    times = pd.date_range(f"{year}-01-01", periods=48, freq="h")
    wavelengths = np.array([450.0, 550.0, 700.0])
    scat = np.arange(3 * 48, dtype="float64").reshape(3, 48) / 10 + 0.05
    scat[1, 5] = np.nan  # a missing value: not stored
    qc = np.full((3, 2, 48), np.nan)
    qc[:, 0, 7] = 456  # a flagged, still valid value
    qc[:, 1, 7] = 659
    pressure = np.full((1, 48), 913.25)
    common = {
        "ebas_station_code": "ES0022R",
        "ebas_station_name": "Montsec",
        "ebas_station_latitude": "42.05",
        "ebas_station_longitude": "0.44",
        "ebas_station_altitude": "1570.0 m",
        "ebas_instrument_type": "nephelometer",
        "ebas_laboratory_code": "ES05L",
        "ebas_data_level": "2",
        "ebas_framework_acronym": "ACTRIS, GAW-WDCA",
        "ebas_data_license": license,
    }
    ds = xr.Dataset(
        {
            "time_bnds": (
                ("time", "tbnds"),
                np.stack([_days(times), _days(times + pd.Timedelta("1h"))], 1),
            ),
            "aerosol_light_scattering_coefficient_amean": (
                ("Wavelength", "time"),
                scat,
                {
                    "units": "1/Mm",
                    **common,
                    "ebas_component": "aerosol_light_scattering_coefficient",
                    "ebas_matrix": "pm10",
                    "ebas_unit": "1/Mm",
                    "ebas_statistics": "arithmetic mean",
                },
            ),
            "aerosol_light_scattering_coefficient_amean_qc": (
                ("Wavelength", "aerosol_light_scattering_coefficient_amean_qc_flags", "time"),
                qc,
            ),
            "aerosol_light_scattering_coefficient_amean_ebasmetadata": (
                ("Wavelength", "metadata_time"),
                np.array(
                    [
                        [json.dumps({"ebas_characteristic Wavelength": f"{w} nm"})]
                        for w in wavelengths
                    ]
                ),
            ),
            "pressure": (
                ("Location", "time"),
                pressure,
                {
                    **common,
                    "ebas_component": "pressure",
                    "ebas_matrix": "instrument",
                    "ebas_unit": "hPa",
                },
            ),
            "pressure_qc": (("Location", "pressure_qc_flags", "time"), np.full((1, 1, 48), np.nan)),
        },
        coords={
            "time": (
                "time",
                _days(times + pd.Timedelta("30min")),
                {"units": "days since 1900-01-01 00:00:00", "bounds": "time_bnds"},
            ),
            "Wavelength": wavelengths,
            "Location": ["instrument internal"],
        },
        attrs={
            "license": "ACTRIS: data policy",
            "doi": "https://doi.org/10.48597/TEST",
            "citation": "Someone, 2016",
        },
    )
    ds["time_bnds"].attrs["units"] = "days since 1900-01-01 00:00:00"
    ds.to_netcdf(path)
    return path


def filter_file(path: pathlib.Path):
    """An old-format filter-pack file: metadata only in the JSON, a gas and an aerosol."""
    times = pd.date_range("1989-12-30T07:00", periods=4, freq="D")
    meta = {
        "Station code": "NO0762R",
        "Station name": "Søgne 1",
        "Station latitude": "58.116667",
        "Station longitude": "7.850001",
        "Station altitude": "15.0 m",
        "Data level": "2",
        "Instrument type": "filter_3pack",
        "Frameworks": "NILU",
        "Statistics": "arithmetic mean",
    }
    ds = xr.Dataset(
        {
            "time_bnds": (
                ("time", "tbnds"),
                np.stack([_days(times), _days(times + pd.Timedelta("1D"))], 1),
            ),
            "sulphate_total": ("time", np.array([0.88, 4.14, np.nan, 1.5]), {"units": "ug S/m3"}),
            "sulphate_total_qc": (
                ("sulphate_total_qc_flags", "time"),
                np.array([[np.nan, 147, 999, np.nan]]),
            ),
            "sulphate_total_ebasmetadata": (
                ("metadata_time",),
                [
                    json.dumps(
                        {
                            **meta,
                            "Component": "sulphate_total",
                            "Matrix": "aerosol",
                            "Unit": "ug S/m3",
                        }
                    )
                ],
            ),
            "sulphur_dioxide": ("time", np.array([0.1, 0.2, 0.3, 0.4]), {"units": "ug S/m3"}),
            "sulphur_dioxide_ebasmetadata": (
                ("metadata_time",),
                [
                    json.dumps(
                        {**meta, "Component": "sulphur_dioxide", "Matrix": "air", "Unit": "ug S/m3"}
                    )
                ],
            ),
        },
        coords={
            "time": (
                "time",
                _days(times + pd.Timedelta("12h")),
                {"units": "days since 1900-01-01 00:00:00", "bounds": "time_bnds"},
            )
        },
        attrs={"license": "NILU: Public open access (fair use data policy)."},
    )
    ds["time_bnds"].attrs["units"] = "days since 1900-01-01 00:00:00"
    ds.to_netcdf(path)
    return path


def catalog_xml(names) -> bytes:
    items = "\n".join(
        f'<dataset name="{n}" ID="EBAS/{n}" urlPath="ebas/{n}">'
        '<dataSize units="Kbytes">12.5</dataSize>'
        f'<date type="modified">2026-01-01T00:00:00Z</date></dataset>'
        for n in names
    )
    return (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        '<catalog xmlns="http://www.unidata.ucar.edu/namespaces/thredds/InvCatalog/v1.0" '
        'xmlns:xlink="http://www.w3.org/1999/xlink" version="1.2">'
        f'<dataset name="EBAS">{items}</dataset></catalog>'
    ).encode()


class FakeCatalog(Catalog):
    def __init__(self, names):
        super().__init__()
        self._files = parse_catalog(catalog_xml(names))
        self._fetched = float("inf")

    def files(self):
        return self._files


@pytest.fixture
def archive(tmp_path, monkeypatch):
    """Two nephelometer years, a 1989-90 filter pack, and a fake download into the cache."""
    source = tmp_path / "source"
    source.mkdir()
    names = [
        NEPH.format(start="20150101000000"),
        NEPH.format(start="20160101000000"),
        FILTER,
        NRT,
        OZONE,
    ]
    neph_file(source / names[0], 2015)
    neph_file(source / names[1], 2016)
    filter_file(source / FILTER)
    downloaded = []

    def fake_download_many(urls, dest_dir, workers=4, **kwargs):
        dest_dir = pathlib.Path(dest_dir)
        dest_dir.mkdir(parents=True, exist_ok=True)
        out = []
        for url in urls:
            name = url.rsplit("/", 1)[-1]
            downloaded.append(name)
            if (source / name).exists():
                shutil.copy(source / name, dest_dir / name)
                out.append(dest_dir / name)
        return out

    monkeypatch.setattr(ebas, "download_many", fake_download_many)
    monkeypatch.setattr(ebas, "settled", lambda year, now=None: year < 2026)
    return FakeCatalog(names), downloaded


def test_names_are_parsed_with_their_period_and_level():
    entry = parse_name(NEPH.format(start="20150101000000"))
    assert (entry.instrument, entry.component, entry.matrix, entry.level) == (
        "nephelometer",
        "",
        "pm10",
        "lev2",
    )
    assert entry.start == pd.Timestamp("2015-01-01") and entry.end == pd.Timestamp("2016-01-01")
    assert parse_name(NRT).level == "lev1.5"
    assert parse_name(OZONE).level == ""
    assert parse_name("catalog.xml") is None


def test_only_aerosol_files_at_final_levels_are_candidates():
    assert is_candidate(parse_name(NEPH.format(start="20150101000000")))
    assert is_candidate(parse_name(FILTER))
    assert not is_candidate(parse_name(NRT))
    assert not is_candidate(parse_name(OZONE))


@pytest.mark.parametrize(
    "component, family",
    [
        ("aerosol_light_scattering_coefficient", "optical"),
        ("equivalent_black_carbon", "optical"),
        ("particle_number_size_distribution", "number"),
        ("cloud_condensation_nuclei_number_concentration", "number"),
        ("pm10_mass", "composition"),
        ("sulphate_total", "composition"),
        ("pressure", None),
    ],
)
def test_components_fall_into_families(component, family):
    assert component_family(component) == family


def test_a_year_settles_on_the_first_of_october_after():
    assert not settled(2025, now=pd.Timestamp("2026-09-30"))
    assert settled(2025, now=pd.Timestamp("2026-10-01"))


def test_a_current_file_is_read_per_wavelength_with_flags(tmp_path):
    path = neph_file(tmp_path / NEPH.format(start="20150101000000"), 2015)
    family, rows, series = read_file(path, pd.Timestamp("2015-01-01"), pd.Timestamp("2016-01-01"))
    assert family == "optical"
    assert len(series) == 4  # three wavelengths and the instrument pressure
    scat = series[series["component"] == "aerosol_light_scattering_coefficient"]
    assert sorted(scat["wavelength"]) == [450.0, 550.0, 700.0]
    assert set(scat["license"]) == {"https://creativecommons.org/licenses/by/4.0/"}
    assert set(scat["doi"]) == {"https://doi.org/10.48597/TEST"}
    assert scat["latitude"].iloc[0] == 42.05 and scat["altitude"].iloc[0] == 1570.0
    assert series.loc[series["component"] == "pressure", "location"].item() == "instrument internal"
    assert len(rows) == 4 * 48 - 1  # the missing value is dropped
    first = rows[rows["time"] == pd.Timestamp("2015-01-01T07:00")]
    assert set(first["flag_1"]) == {456, 0} and set(first["flag_2"]) == {659, 0}
    assert (rows["time_end"] - rows["time"] == pd.Timedelta("1h")).all()


def test_an_old_file_takes_its_metadata_from_the_json_and_drops_gases(tmp_path):
    path = filter_file(tmp_path / FILTER)
    family, rows, series = read_file(path, pd.Timestamp("1989-01-01"), pd.Timestamp("1990-01-01"))
    assert family == "composition"
    assert list(series["component"]) == ["sulphate_total"]
    assert series["station_code"].item() == "NO0762R"
    assert series["frameworks"].item() == "NILU"
    assert series["license"].item().startswith("NILU")
    assert list(rows["value"]) == [0.88, 4.14]
    assert list(rows["flag_1"]) == [0, 147]


def test_years_are_written_to_family_groups_with_a_root_ledger(local_config, archive):
    catalog, _ = archive
    provider = EBASProvider(catalog=catalog)
    for year in (1989, 1990, 2015, 2016):
        assert provider.run_partition(pd.Timestamp(f"{year}-01-01"))
    repo = provider.get_icechunk_repo()
    assert multidim.ledger(repo) == {"1989", "1990", "2015", "2016"}
    assert multidim.ledger(repo, "optical") == {"2015", "2016"}
    assert multidim.ledger(repo, "composition") == {"1989", "1990"}
    optical = xr.open_zarr(repo.readonly_session("main").store, group="optical", consolidated=False)
    assert optical.sizes["series"] == 8  # four per file: series are per file
    assert optical.sizes["observation"] == 2 * (4 * 48 - 1)
    assert optical["day_count"].values.sum() == optical.sizes["observation"]
    assert optical.attrs["title"].startswith("EBAS")
    assert not provider.run_partition(pd.Timestamp("2015-01-01"))


def test_a_year_without_files_is_recorded(local_config, archive):
    catalog, _ = archive
    provider = EBASProvider(catalog=catalog)
    assert provider.fetch(pd.Timestamp("1970-01-01")) == [EMPTY_SOURCE]
    assert not provider.run_partition(pd.Timestamp("1970-01-01"))
    assert multidim.ledger(provider.get_icechunk_repo()) == {"1970"}
    assert provider.missing_timesteps([pd.Timestamp("1970-01-01"), pd.Timestamp("1971-01-01")]) == [
        pd.Timestamp("1971-01-01")
    ]


def test_an_unsettled_year_is_not_fetched(local_config, archive):
    catalog, downloaded = archive
    assert EBASProvider(catalog=catalog).fetch(pd.Timestamp("2026-01-01")) == []
    assert downloaded == []


def test_a_missing_download_fails_the_year(local_config, archive, monkeypatch):
    catalog, _ = archive
    monkeypatch.setattr(ebas, "download_many", lambda urls, dest_dir, **kw: [])
    with pytest.raises(RuntimeError, match="downloaded 0 of"):
        EBASProvider(catalog=catalog).fetch(pd.Timestamp("2015-01-01"))


def test_a_year_interrupted_between_groups_is_finished_without_duplicates(
    local_config, archive, monkeypatch
):
    catalog, _ = archive
    provider = EBASProvider(catalog=catalog)
    real = multidim.mark_written
    calls = []

    def failing_mark(repo, partition, label="store", group=None):
        calls.append(partition)
        if len(calls) == 1:
            raise RuntimeError("killed")
        return real(repo, partition, label=label, group=group)

    monkeypatch.setattr(multidim, "mark_written", failing_mark)
    with pytest.raises(RuntimeError, match="killed"):
        provider.run_partition(pd.Timestamp("2015-01-01"))
    assert provider.missing_timesteps([pd.Timestamp("2015-01-01")]) == [pd.Timestamp("2015-01-01")]
    assert not provider.run_partition(pd.Timestamp("2015-01-01"))  # rows already in the group
    repo = provider.get_icechunk_repo()
    assert multidim.ledger(repo) == {"2015"}
    optical = xr.open_zarr(repo.readonly_session("main").store, group="optical", consolidated=False)
    assert optical.sizes["observation"] == 4 * 48 - 1


def test_cached_files_that_ended_or_left_the_catalogue_are_pruned(local_config, archive):
    catalog, _ = archive
    provider = EBASProvider(catalog=catalog)
    provider.fetch(pd.Timestamp("2015-01-01"))
    stale = provider.cache_dir / "XX0000R.20000101000000.20000101000000.cpc..pm10.1y.1h.a.b.lev2.nc"
    stale.write_bytes(b"old")
    provider.fetch(pd.Timestamp("2016-01-01"))
    cached = {p.name for p in provider.cache_dir.glob("*.nc")}
    assert cached == {NEPH.format(start="20160101000000")}


def test_open_ebas_selects_by_time_component_and_box(local_config, archive):
    catalog, _ = archive
    provider = EBASProvider(catalog=catalog)
    for year in (2015, 2016):
        provider.run_partition(pd.Timestamp(f"{year}-01-01"))
    repo = provider.get_icechunk_repo()
    out = open_ebas("2016-01-01T10:00", "2016-01-01T12:00", repo=repo)
    assert out.sizes["observation"] == 2 * 4
    assert (np.diff(out["time"].values) >= np.timedelta64(0, "ns")).all()
    scat = open_ebas(
        "2015-01-01", "2017-01-01", component="aerosol_light_scattering_coefficient", repo=repo
    )
    assert set(scat["component"].values) == {"aerosol_light_scattering_coefficient"}
    assert scat.sizes["observation"] == 2 * (3 * 48 - 1)
    assert (
        open_ebas("2015-01-01", "2017-01-01", bbox=(10, 50, 20, 60), repo=repo).sizes["observation"]
        == 0
    )
    with pytest.raises(ValueError, match="group"):
        open_ebas("2015-01-01", "2016-01-01", group="gas", repo=repo)


@pytest.mark.integration
@pytest.mark.skipif(
    not os.environ.get("RUN_INTEGRATION"), reason="network test; set RUN_INTEGRATION=1"
)
def test_the_live_catalogue_lists_aerosol_files():
    catalog = Catalog()
    files = catalog.files()
    assert len(files) > 10_000
    assert len(catalog.files_for(2015)) > 100
