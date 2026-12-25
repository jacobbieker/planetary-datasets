from planetary_datasets.providers.observations.solrad import SITES, SolradProvider


def test_attrs_record_licence_and_source():
    attrs = SolradProvider().dataset_attrs()
    assert attrs["network"] == "solrad"
    assert attrs["license"].startswith("CC0")
    assert attrs["source"].startswith("https://gml.noaa.gov/")
    assert "attribution" in attrs


def test_roster_and_variables():
    assert "tlh" in SITES
    assert "dpir" in SolradProvider.variables
