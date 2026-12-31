#!/usr/bin/env python

from pathlib import Path

from setuptools import find_packages, setup

this_directory = Path(__file__).parent
long_description = (this_directory / "README.md").read_text()
install_requires = (this_directory / "requirements.txt").read_text().splitlines()
# grib_refs imports the codec at top level, so it is a hard requirement. It lives in
# packages/eccodes-grib: install that first (pixi and the Dockerfile do) or from PyPI.
install_requires.append("eccodes-grib-codec>=0.1")

setup(
    name="planetary_datasets",
    version="0.0.355",
    description="Datasets for ML models for planetary use-cases (e.g. solar mapping, land use, forecasting)",
    author="Jacob Bieker",
    author_email="jacob@bieker.tech",
    url="https://github.com/jacobbieker/planetary-datasets",
    install_requires=install_requires,
    # CALIPSO files are HDF4.
    extras_require={
        "calipso": ["pyhdf"],
        "nexrad": ["xradar>=0.14,<0.15"],
        # ecCodes (Apache-2.0) decodes the CORe and other GRIB stores; the C library with
        # libaec (CCSDS/AEC) comes from conda-forge `eccodes`, not from pip.
        "grib": ["eccodes>=2.44"],
    },
    long_description=long_description,
    long_description_content_type="text/markdown",
    # Scoped deliberately: a bare find_packages() also picks up dags/, which would put a
    # top-level "dags" module into every environment that installs this.
    packages=find_packages(include=["planetary_datasets", "planetary_datasets.*"]),
    # The backfills' skip list; without it an installed copy would skip nothing.
    package_data={
        "planetary_datasets": ["known_bad.json", "providers/grid/ODbL-1.0.txt"],
    },
    python_requires=">=3.12",
)
