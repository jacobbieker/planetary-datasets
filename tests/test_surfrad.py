"""Offline checks for the SURFRAD provider's metadata."""

from planetary_datasets.providers.observations.surfrad import (
    SITES,
    SurfradProvider,
    file_url,
)


def test_attrs_record_licence_and_source():
    attrs = SurfradProvider().dataset_attrs()
    assert attrs["network"] == "surfrad"
    assert attrs["license"].startswith("Public domain")
    assert attrs["source"].startswith("https://gml.noaa.gov/")
    assert "attribution" in attrs


def test_file_url_and_roster():
    import pandas as pd

    assert file_url("bon", pd.Timestamp("2020-02-01")).endswith("/bon/2020/bon20032.dat")
    assert "slv" in SITES
