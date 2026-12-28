"""OpenFEMA point records: NFIP flood insurance claims and disaster declarations.

Two stores, one row per record along a ragged ``time`` dimension, fetched from the
OpenFEMA API (``https://www.fema.gov/api/open``) one calendar year per partition:

``bkr/obs/impacts/nfip_claims.icechunk`` (:class:`NfipClaimsProvider`)
    NFIP Redacted Claims v3 (``/v3/NfipClaims``), every National Flood Insurance Program
    claim since 1978, about 2.7 million rows, ``time`` the date of loss (claims without one are
    dropped; none had one in December 2026). Carries the paid and insured amounts, flood
    zone, water depth, cause of damage, building characteristics, community, state,
    county, census block group and a latitude/longitude FEMA rounds to 0.1 degrees. The
    v2 endpoint retires in 2026, so v3 is used. FEMA revises claims in later monthly
    refreshes; a year already written is not re-read, so the store is a snapshot of each
    year as it was first ingested (``as_of_date`` says when).

``bkr/obs/openfema_disaster_declarations.icechunk`` (:class:`DisasterDeclarationsProvider`)
    Disaster Declarations Summaries v2 (``/v2/DisasterDeclarationsSummaries``), one row per
    declared county (designated area) of each federal disaster declaration since 1953,
    ``time`` the declaration date.

Columns keep the API's names in snake_case. Numbers are float64 (NaN missing), indicators
int8 (1 true, 0 false, -1 missing), dates datetime64 (NaT missing), text variable-length
strings (empty when missing). Money is US dollars, depths inches, elevations feet, as in
the OpenFEMA data dictionaries.

Not ingested: NFIP policies (``/v3/NfipPolicies``, 75 million rows) and the individual
assistance registrant tables (6 million rows each), which this scheme does not size for.

Licence: OpenFEMA is US Government data. Its terms
(https://www.fema.gov/about/openfema/terms-conditions) set no licence or end-use
control but ask that the data be used "solely for statistical research or as a reporting
record", not be used to reidentify individuals or "to make determinations that might
affect an individual's rights or eligibility for benefits", and be cited with the
endpoint URL, the access date and the statement "This product uses the Federal Emergency
Management Agency's OpenFEMA API, but is not endorsed by FEMA." The store attrs carry
all of it.
"""

from __future__ import annotations

import json
import pathlib
import re
import time
from typing import List

import numpy as np
import pandas as pd
import requests
import xarray as xr
from loguru import logger

from planetary_datasets.providers.observations._points import (
    PointObservationProvider,
    clip_to_window,
)

API = "https://www.fema.gov/api/open"
#: Rows per zarr chunk along ``time`` (2 MB of float64), fixed when the store is created.
TIME_CHUNK = 262_144
USER_AGENT = "planetary-datasets (openfema)"
TERMS_URL = "https://www.fema.gov/about/openfema/terms-conditions"
DISCLAIMER = (
    "This product uses the Federal Emergency Management Agency's OpenFEMA API, "
    "but is not endorsed by FEMA."
)
LICENSE = (
    "US Government data from OpenFEMA; no end-use controls, but per the OpenFEMA terms "
    "the data is to be used solely for statistical research or as a reporting record, "
    "not to reidentify individuals or to make determinations affecting an individual's "
    "rights or eligibility for benefits. " + DISCLAIMER
)
#: Rows per API request (the OpenFEMA maximum).
PAGE = 10_000

#: First year of loss in NFIP claims.
NFIP_START = pd.Timestamp("1978-01-01")
#: First declaration year in the disaster declarations summaries.
DECLARATIONS_START = pd.Timestamp("1953-01-01")

NFIP_CLAIMS_TEXT = (
    "elevationCertificateIndicator ratedFloodZone rateMethod buildingDeductibleCode causeOfDamage "
    "condominiumCoverageTypeCode contentsDeductibleCode eventDesignationNumber floodEvent "
    "nfipRatedCommunityNumber nfipCommunityNumberCurrent nfipCommunityName "
    "nonPaymentReasonContents nonPaymentReasonBuilding replacementCostBasis floodZoneCurrent "
    "state reportedCity reportedZipCode countyCode censusGeoid foundationType"
).split()
NFIP_CLAIMS_BOOL = (
    "smallBusinessIndicatorBuilding agricultureStructureIndicator elevatedBuildingIndicator "
    "houseWorship nonProfitIndicator postFIRMConstructionIndicator primaryResidenceIndicator "
    "floodproofedIndicator stateOwnedIndicator rentalPropertyIndicator preFirmIndicator"
).split()
NFIP_CLAIMS_DATE = (
    "asOfDate dateOfLoss originalConstructionDate originalNBDate openDate mostRecentRecoveryDate "
    "mostRecentPaymentDate"
).split()
NFIP_CLAIMS_NUMBER = (
    "floodCharacteristicsIndicator floodWaterDuration basementEnclosureCrawlspaceType policyCount "
    "lowestAdjacentGrade totalBuildingInsuranceCoverage totalContentsInsuranceCoverage yearOfLoss "
    "crsClassCode elevationDifference baseFloodElevation locationOfContents lowestFloorElevation "
    "numberOfFloorsInTheInsuredBuilding obstructionType occupancyType amountPaidOnBuildingClaim "
    "amountPaidOnContentsClaim amountPaidOnIncreasedCostOfComplianceClaim buildingDamageAmount "
    "netBuildingPaymentAmount buildingPropertyValue contentsDamageAmount netContentsPaymentAmount "
    "contentsPropertyValue disasterAssistanceCoverageRequired ficoNumber iccCoverage "
    "netIccPaymentAmount numberOfUnits buildingReplacementCost contentsReplacementCost waterDepth "
    "buildingDescriptionCode latitude longitude exteriorWaterDepth interiorWaterDepth "
    "totalSalvageRecovery totalBldgClaimPmtRecovery totalContentsClaimPmtRecovery "
    "totalIccClaimPmtRecovery totalSubrogationRecovery"
).split()

DECLARATIONS_TEXT = (
    "femaDeclarationString state declarationType incidentType declarationTitle fipsStateCode "
    "fipsCountyCode placeCode designatedArea declarationRequestNumber incidentId "
    "designatedIncidentTypes hash id"
).split()
DECLARATIONS_BOOL = (
    "ihProgramDeclared iaProgramDeclared paProgramDeclared hmProgramDeclared tribalRequest"
).split()
DECLARATIONS_DATE = (
    "declarationDate incidentBeginDate incidentEndDate disasterCloseoutDate "
    "declarationRequestDate lastIAFilingDate lastRefresh"
).split()
DECLARATIONS_NUMBER = "disasterNumber fyDeclared region".split()

UNITS = {
    "latitude": "degrees_north",
    "longitude": "degrees_east",
    "waterDepth": "inch",
    "exteriorWaterDepth": "inch",
    "interiorWaterDepth": "inch",
    "lowestAdjacentGrade": "ft",
    "lowestFloorElevation": "ft",
    "baseFloodElevation": "ft",
}


def snake(name: str) -> str:
    """``camelCase`` to ``snake_case``, keeping acronym runs together (``censusGeoid``)."""
    return re.sub(r"(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])", "_", name).lower()


def _get(url: str, params: dict, timeout: float = 300, retries: int = 5) -> dict:
    """GET JSON with a generic User-Agent, retrying 5xx, 429 and transport errors."""
    for attempt in range(retries):
        try:
            response = requests.get(
                url, params=params, timeout=timeout, headers={"User-Agent": USER_AGENT}
            )
            if response.status_code == 200:
                return response.json()
            reason = f"HTTP {response.status_code}: {response.text[:200]}"
            if response.status_code < 500 and response.status_code != 429:
                raise RuntimeError(f"{url} {params}: {reason}")
        except requests.RequestException as exc:
            reason = f"{type(exc).__name__}: {exc}"
        if attempt + 1 < retries:
            logger.warning(f"{url}: {reason}, retrying")
            time.sleep(5 * 2**attempt)
    raise RuntimeError(f"{url} {params} failed after {retries} attempts: {reason}")


def _dates(values) -> np.ndarray:
    parsed = pd.to_datetime(pd.Series(values, dtype=object), errors="coerce", utc=True)
    return parsed.dt.tz_localize(None).to_numpy("datetime64[ns]")


def _flags(values) -> np.ndarray:
    series = pd.Series(values, dtype=object)
    return series.map({True: 1, False: 0}).fillna(-1).to_numpy("int8")


def _numbers(values) -> np.ndarray:
    return pd.to_numeric(pd.Series(values, dtype=object), errors="coerce").to_numpy("float64")


def _text(values) -> np.ndarray:
    return pd.Series(values, dtype=object).fillna("").astype(str).to_numpy(dtype=object)


def records_to_dataset(
    records: pd.DataFrame | List[dict],
    time_field: str,
    text: List[str],
    flags: List[str],
    dates: List[str],
    numbers: List[str],
    attrs: dict,
) -> xr.Dataset:
    """Shape API records into the store's layout, sorted by time.

    Every column is always present, whatever the records hold, so appends match the store.
    Records without a ``time_field`` are dropped.
    """
    frame = records if isinstance(records, pd.DataFrame) else pd.DataFrame.from_records(records)
    for name in (*text, *flags, *dates, *numbers):
        if name not in frame:
            frame[name] = None
    stamps = _dates(frame[time_field])
    keep = ~np.isnat(stamps)
    order = np.flatnonzero(keep)[np.argsort(stamps[keep], kind="stable")]
    data = {}
    for names, build in ((text, _text), (flags, _flags), (dates, _dates), (numbers, _numbers)):
        for name in names:
            data[snake(name)] = ("time", build(frame[name])[order])
    ds = xr.Dataset(data, coords={"time": ("time", stamps[order])}, attrs=attrs)
    for name, unit in UNITS.items():
        if snake(name) in ds:
            ds[snake(name)].attrs["units"] = unit
    return ds


class _OpenFemaProvider(PointObservationProvider):
    """One calendar year of an OpenFEMA dataset per partition."""

    append_dim = "time"
    partition_freq = "YS"
    chunk_rows = TIME_CHUNK
    align_chunks = True
    #: ``/<version>/<entity>`` under :data:`API`.
    endpoint: str
    entity: str
    #: Field the year window filters on.
    filter_field: str

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Page the year's records into one JSON-lines file; ``[]`` when there are none."""
        start, end = self.partition_bounds(it)
        dest_dir = pathlib.Path(temp_dir) if temp_dir is not None else self.local_dir(self.name)
        dest = dest_dir / f"{self.name}_{start:%Y}.jsonl"
        dest.parent.mkdir(parents=True, exist_ok=True)
        flt = (
            f"{self.filter_field} ge '{start:%Y-%m-%dT%H:%M:%S}.000Z' and "
            f"{self.filter_field} lt '{end:%Y-%m-%dT%H:%M:%S}.000Z'"
        )
        total, expected = 0, None
        with dest.open("w") as out:
            while True:
                body = _get(
                    f"{API}/{self.endpoint}/{self.entity}",
                    {
                        "$filter": flt,
                        "$orderby": "id",
                        "$top": PAGE,
                        "$skip": total,
                        "$count": "true" if total == 0 else "false",
                    },
                )
                rows = body[self.entity]
                if total == 0:
                    expected = body.get("metadata", {}).get("count")
                for row in rows:
                    out.write(json.dumps(row) + "\n")
                total += len(rows)
                logger.debug(f"{self.entity} {start:%Y}: {total} records so far")
                if len(rows) < PAGE:
                    break
        if expected is not None and total != expected:
            raise RuntimeError(
                f"{self.entity} {start:%Y}: fetched {total} records, the API counted {expected}"
            )
        if total == 0:
            logger.info(f"{self.entity} holds no records for {start:%Y}")
            return []
        logger.info(f"{self.entity} {start:%Y}: {total} records")
        return [str(dest)]

    def load(self, input_files: List[str]) -> pd.DataFrame:
        """The fetched JSON-lines files as one frame, values unconverted."""
        frames = [
            pd.read_json(path, lines=True, dtype=False, convert_dates=False) for path in input_files
        ]
        return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()

    def attrs(self) -> dict:
        today = pd.Timestamp.now("UTC").strftime("%Y-%m-%d")
        return {
            "source": f"OpenFEMA {self.entity} ({self.endpoint})",
            "source_url": f"{API}/{self.endpoint}/{self.entity}",
            "terms_url": TERMS_URL,
            "license": LICENSE,
            "attribution": DISCLAIMER + f" Endpoint {API}/{self.endpoint}/{self.entity}.",
            "licence_caveat": (
                "Not a formal open licence: OpenFEMA asks for statistical-research or "
                "reporting use only and no reidentification; check the terms before reuse."
            ),
            "last_written": today,
        }


class NfipClaimsProvider(_OpenFemaProvider):
    """NFIP redacted claims v3, one year of loss per partition."""

    name = "nfip_claims"
    store_prefix = "bkr/obs/impacts/nfip_claims.icechunk"
    endpoint = "v3"
    entity = "NfipClaims"
    filter_field = "dateOfLoss"

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Claims of the year as a dataset, clipped to the partition window."""
        rows = self.load(input_files)
        if rows.empty:
            raise ValueError(f"{input_files} hold no claims")
        ds = records_to_dataset(
            rows,
            "dateOfLoss",
            [*NFIP_CLAIMS_TEXT],
            NFIP_CLAIMS_BOOL,
            NFIP_CLAIMS_DATE,
            # The v3 claim id is an integer (checked against the live API), so it is a number.
            ["id", *NFIP_CLAIMS_NUMBER],
            self.attrs(),
        )
        start, end = self.partition_bounds(it)
        ds = clip_to_window(ds, start, end)
        return ds.chunk({"time": min(200_000, max(1, ds.sizes["time"]))})


class DisasterDeclarationsProvider(_OpenFemaProvider):
    """Disaster declarations summaries v2, one declaration year per partition."""

    name = "openfema_disaster_declarations"
    store_prefix = "bkr/obs/openfema_disaster_declarations.icechunk"
    endpoint = "v2"
    entity = "DisasterDeclarationsSummaries"
    filter_field = "declarationDate"

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Declarations of the year as a dataset, clipped to the partition window."""
        rows = self.load(input_files)
        if rows.empty:
            raise ValueError(f"{input_files} hold no declarations")
        ds = records_to_dataset(
            rows,
            "declarationDate",
            DECLARATIONS_TEXT,
            DECLARATIONS_BOOL,
            DECLARATIONS_DATE,
            DECLARATIONS_NUMBER,
            self.attrs(),
        )
        start, end = self.partition_bounds(it)
        ds = clip_to_window(ds, start, end)
        return ds.chunk({"time": min(200_000, max(1, ds.sizes["time"]))})
