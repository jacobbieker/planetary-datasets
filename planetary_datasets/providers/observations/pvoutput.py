"""PVOutput rooftop PV system output, 5-minute live data, through the PVOutput API.

PVOutput (https://pvoutput.org) collects live output from privately owned PV systems: its
owners' inverters or loggers upload a status every 5 (or 10, 15) minutes with the energy
generated so far that day, the instantaneous power and, for some systems, consumption,
temperature and voltage. This provider copies a set of systems' statuses, one local day at
a time, into ``bkr/obs/pvoutput.icechunk``.

Terms (read before running). PVOutput is free for personal use only, and its terms forbid
redistributing what the API returns:

    "PVOutput is free for personal use. For services using the PVOutput API for
    commercial purposes in a production environment, please consider a Subscription to
    the Commercial Use service." (https://pvoutput.org/help/commercial_use.html)

    "Unless we expressly state otherwise, your rights do not include: Using any data
    mining, robots or similar data gathering or extraction methods; Downloading (other
    than page caching) of any portion of the Service or any information contained
    therein" and "Unless we expressly state otherwise, you may not: [...] Redistribute or
    resell the source data retrieved from the Data Service or standard APIs."
    (https://pvoutput.org/help/terms_of_service.html, last updated 2 December 2026)

    "Circumvent or attempt to circumvent any filtering, security measures, rate limits
    or other features designed to protect the Service" is likewise not allowed.

So the store is for private, non-commercial use under the account holder's own
agreement with PVOutput, and must not be published: the provider refuses to write to the
public default bucket unless constructed with ``allow_public_bucket=True`` (which would
need PVOutput's written permission, e.g. a Data Service subscription, whose terms allow
republishing "in written form, for academic and commercial purposes with citation to
PVOUTPUT.ORG"). It is not run as a backfill lane, and its Dagster asset is manual.

Access. Every request carries the ``X-Pvoutput-Apikey`` and ``X-Pvoutput-SystemId``
headers (``PVOUTPUT_API_KEY`` and ``PVOUTPUT_SYSTEM_ID`` in the environment or ``.env``).
Without donation mode an account can read only its own system; with it, ``sid1`` reads any
system's generation (not consumption). The systems to read are given to the provider
(``system_ids``); by default only the account's own.

Rate limits. 60 requests an hour per key (300 in donation mode, 900 with a Data Service
subscription). Every request asks for the ``X-Rate-Limit-*`` headers; when the hour's
allowance is spent the client sleeps until ``X-Rate-Limit-Reset``, and a request refused
with "Exceeded number requests per hour" is retried after the reset. A day costs one
``getstatus`` request per system, plus one ``getsystem`` per system per provider instance.

Layout. Flat and ragged, like :mod:`.openaq`, with three growing dimensions written in one
commit per day:

* ``observation`` -- one row per status: ``time`` (UTC), ``utc_offset_minutes`` (the
  system's offset from UTC then, so local time can be recovered), ``system_index`` (row
  on ``system``) and the status values (:data:`STATUS_COLUMNS`), NaN where the system
  did not report one. Rows are ordered by system, then time.
* ``system`` -- one row per system, written when first seen and never changed:
  ``system_id``, ``system_name``, ``system_size`` (W), postcode, panels, inverter,
  ``orientation``, ``tilt``, ``shade``, ``install_date``, ``latitude``/``longitude``
  (the system's own if it gave them, else its postcode's, as PVOutput returns them),
  ``status_interval`` (minutes) and ``timezone``.
* ``day`` -- ``day_date``, ``day_start`` and ``day_count``, so :func:`open_pvoutput` reads
  only the days asked for.

A day is the systems' local date (PVOutput dates statuses in the system's time zone), so
its rows span about a day either side of that UTC day. A system without a time zone is
taken to report in UTC, as PVOutput itself does for such systems, and is logged.

Settling. Owners may upload or correct statuses for up to 14 days (90 in donation mode), so
a day is attempted only :data:`SETTLE_DAYS` after it; later corrections are not picked up.
A settled day with no statuses from any system is recorded in the ledger without rows
once the store exists.
"""

from __future__ import annotations

import pathlib
import tempfile
import time
from typing import Callable, Dict, Iterable, List, Sequence

import icechunk
import numpy as np
import pandas as pd
import requests
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common import multidim
from planetary_datasets.common.store import STORE_READ_ERRORS
from planetary_datasets.config import DEFAULT_BUCKET, MissingCredential
from planetary_datasets.providers.observations._points import naive_utc

BASE_URL = "https://pvoutput.org/service/r2"
STORE_PREFIX = "bkr/obs/pvoutput.icechunk"
#: Days after a local date that it is fetched: every time zone has finished it by then and
#: most owners' uploads have caught up. Uploads up to 14 days late are allowed upstream.
SETTLE_DAYS = 2
#: The first day the Dagster partitions offer; PVOutput started in 2010. Systems installed
#: later are not asked for days before their install date.
FIRST_DAY = "2010-01-01"
#: Statuses a day holds at most, PVOutput's limit on one history request.
MAX_STATUSES = 288
#: :meth:`PVOutputProvider.fetch`'s input for a settled day no system reported on.
EMPTY_SOURCE = "empty:"
#: Attempts at a request failing with a 5xx or a transport error.
REQUEST_ATTEMPTS = 4
#: Requests a hour's allowance is not spent below, for a person using the same key.
RATE_RESERVE = 1
#: Longest wait for a rate-limit reset; a key's allowance is per hour.
MAX_RATE_WAIT = 3700.0

STORE_ATTRS = {
    "title": "PVOutput live PV system output (5-minute statuses)",
    "source": "https://pvoutput.org (API r2: getstatus, getsystem)",
    "license": (
        "PVOutput terms of service: free for personal, non-commercial use; data mining "
        "and downloading need PVOutput's permission, and data from the API may not be "
        "redistributed or resold. Not for publication. "
        "https://pvoutput.org/help/terms_of_service.html"
    ),
    "terms_flags": "non-commercial, registration-required, no-redistribution",
}

#: getstatus history fields after date and time, as (stored name, attributes).
STATUS_COLUMNS: Dict[str, Dict[str, str]] = {
    "energy_generation": {"long_name": "energy generated so far this local day", "units": "Wh"},
    "energy_efficiency": {"long_name": "energy generated per system size", "units": "kWh/kW"},
    "instantaneous_power": {"long_name": "instantaneous generation power", "units": "W"},
    "average_power": {"long_name": "average generation power over the interval", "units": "W"},
    "normalised_output": {"long_name": "power per system size", "units": "kW/kW"},
    "energy_consumption": {"long_name": "energy consumed so far this local day", "units": "Wh"},
    "power_consumption": {"long_name": "consumption power", "units": "W"},
    "temperature": {"long_name": "temperature reported by the system", "units": "degC"},
    "voltage": {"long_name": "voltage reported by the system", "units": "V"},
}
#: Donation-mode extended values ``v7``..``v12``; their meaning is set by each owner.
EXTENDED_COLUMNS: Dict[str, Dict[str, str]] = {
    f"extended_v{n}": {"long_name": f"owner-defined extended value v{n}"} for n in range(7, 13)
}

#: getsystem fields, in order, as (stored name, dtype) with ``tz=1`` and no extra arrays.
SYSTEM_FIELDS: Dict[str, str] = {
    "system_name": "str",
    "system_size": "float",
    "postcode": "str",
    "panels": "float",
    "panel_power": "float",
    "panel_brand": "str",
    "inverters": "float",
    "inverter_power": "float",
    "inverter_brand": "str",
    "orientation": "str",
    "tilt": "float",
    "shade": "str",
    "install_date": "date",
    "latitude": "float",
    "longitude": "float",
    "status_interval": "float",
    "timezone": "str",
}
SYSTEM_COLUMNS = ("system_id", *SYSTEM_FIELDS)

DESCRIPTIONS: Dict[str, Dict[str, str]] = {
    "time": {"long_name": "status time, UTC"},
    "utc_offset_minutes": {
        "long_name": "UTC offset of the system's local time",
        "units": "minutes",
    },
    "system_index": {"long_name": "row of this status's system on the system dimension"},
    **STATUS_COLUMNS,
    **EXTENDED_COLUMNS,
    "system_id": {"long_name": "PVOutput system id"},
    "system_name": {"long_name": "system name, as its owner gave it"},
    "system_size": {"long_name": "system size (panel nameplate total)", "units": "W"},
    "postcode": {"long_name": "postcode or zipcode of the system"},
    "panels": {"long_name": "number of panels"},
    "panel_power": {"long_name": "power of one panel", "units": "W"},
    "panel_brand": {"long_name": "panel brand"},
    "inverters": {"long_name": "number of inverters"},
    "inverter_power": {"long_name": "inverter power", "units": "W"},
    "inverter_brand": {"long_name": "inverter brand"},
    "orientation": {"long_name": "array orientation (N, NE, ..., EW)"},
    "tilt": {"long_name": "array tilt", "units": "degree"},
    "shade": {"long_name": "shading, as its owner gave it"},
    "install_date": {"long_name": "install date"},
    "latitude": {
        "units": "degrees_north",
        "long_name": "system latitude, or its postcode's where the owner gave none",
    },
    "longitude": {
        "units": "degrees_east",
        "long_name": "system longitude, or its postcode's where the owner gave none",
    },
    "status_interval": {"long_name": "status upload interval", "units": "minutes"},
    "timezone": {"long_name": "system time zone; empty if PVOutput has none (UTC assumed)"},
    "day_date": {"long_name": "local date of this day's statuses"},
    "day_start": {"long_name": "first row of this day on the observation dimension"},
    "day_count": {"long_name": "rows of this day on the observation dimension"},
}


class PVOutputError(RuntimeError):
    """PVOutput refused a request for a reason a retry will not fix."""


class PublicStoreRefused(RuntimeError):
    """The store would be written to the public bucket, which PVOutput's terms forbid."""


def settled(day: pd.Timestamp, now: pd.Timestamp | None = None) -> bool:
    """Whether ``day`` (a local date) is at least :data:`SETTLE_DAYS` old."""
    now = naive_utc(pd.Timestamp.now(tz="UTC") if now is None else now)
    return now - naive_utc(day).normalize() >= pd.Timedelta(SETTLE_DAYS, "D")


class PVOutputClient:
    """Authenticated GETs to the PVOutput API within the key's hourly allowance.

    Args:
        api_key: The account's API key.
        system_id: The account's system id.
        session: A ``requests.Session``-like object; a new session by default.
        sleep: Called with seconds to wait; ``time.sleep`` by default.
        clock: Returns the current Unix time; ``time.time`` by default.
        timeout: Seconds per request.
    """

    def __init__(
        self,
        api_key: str,
        system_id: str,
        session=None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.time,
        timeout: float = 60.0,
    ):
        """A client for one account; see the class docstring for the arguments."""
        self.system_id = str(system_id)
        self.session = session if session is not None else requests.Session()
        self.headers = {
            "X-Pvoutput-Apikey": api_key,
            "X-Pvoutput-SystemId": self.system_id,
            "X-Rate-Limit": "1",
        }
        self.sleep = sleep
        self.clock = clock
        self.timeout = timeout
        #: Requests left this hour and when the hour resets (Unix time), from the last
        #: response's headers; None until a response has carried them.
        self.remaining: int | None = None
        self.reset: float | None = None
        self.requests_sent = 0

    def _note_limits(self, headers) -> None:
        try:
            if "X-Rate-Limit-Remaining" in headers:
                self.remaining = int(headers["X-Rate-Limit-Remaining"])
            if "X-Rate-Limit-Reset" in headers:
                self.reset = float(headers["X-Rate-Limit-Reset"])
        except (TypeError, ValueError):
            logger.warning(f"pvoutput: unreadable rate-limit headers {dict(headers)}")

    def _wait_for_reset(self, why: str) -> None:
        now = self.clock()
        reset = self.reset if self.reset is not None and self.reset > now else now + 3600
        wait = min(reset - now + 1.0, MAX_RATE_WAIT)
        logger.info(f"pvoutput: {why}; waiting {wait:.0f} s for the hourly reset")
        self.sleep(wait)
        self.remaining = None

    def get(self, service: str, params: Dict[str, object]) -> str | None:
        """The body of ``service`` (e.g. ``getstatus.jsp``) for ``params``.

        Returns:
            The response text, or None when PVOutput answers that there is no data
            ("No status found" and other 400s naming missing data).

        Raises:
            PVOutputError: Credentials refused, a donation-only request without donation
                mode, any other 4xx, or a 5xx or transport error on every attempt.
        """
        url = f"{BASE_URL}/{service}"
        attempt = 0
        rate_waits = 0
        while True:
            if self.remaining is not None and self.remaining <= RATE_RESERVE:
                self._wait_for_reset(f"{self.remaining} request(s) left this hour")
            attempt += 1
            try:
                response = self.session.get(
                    url, params=params, headers=self.headers, timeout=self.timeout
                )
            except requests.RequestException as exc:
                if attempt >= REQUEST_ATTEMPTS:
                    raise PVOutputError(f"pvoutput: {service} failed: {exc}") from exc
                self.sleep(2.0**attempt)
                continue
            self.requests_sent += 1
            self._note_limits(response.headers)
            body = response.text.strip()
            status = response.status_code
            if status == 200:
                return body
            if status == 403 and "exceeded" in body.lower():
                rate_waits += 1
                if rate_waits > 2:
                    raise PVOutputError(f"pvoutput: still rate limited after waiting: {body}")
                self.remaining = 0
                self._wait_for_reset(body)
                attempt = 0
                continue
            if status == 400 and ("no status" in body.lower() or "no output" in body.lower()):
                return None
            if status >= 500 and attempt < REQUEST_ATTEMPTS:
                self.sleep(2.0**attempt)
                continue
            raise PVOutputError(f"pvoutput: {service} {params} answered {status}: {body}")


def _float(text: str) -> float:
    try:
        return float(text)
    except ValueError:
        return np.nan


def parse_status_history(text: str | None, extended: bool = False) -> pd.DataFrame:
    """A ``getstatus`` history response (``h=1``) as one row per status.

    Records are separated by ``;`` and their fields by ``,``: date (``yyyymmdd``), time
    (``hh:mm``, local), then :data:`STATUS_COLUMNS` and, with ``extended``,
    :data:`EXTENDED_COLUMNS`. ``NaN`` and empty fields become NaN. A record with an
    unreadable date or time is dropped.

    Returns:
        Columns ``local_time`` (naive datetime64[ns]) and the value columns, float64.
    """
    names = list(STATUS_COLUMNS) + (list(EXTENDED_COLUMNS) if extended else [])
    rows = []
    for record in (text or "").split(";"):
        fields = [f.strip() for f in record.strip().split(",")]
        if len(fields) < 2 or not fields[0]:
            continue
        stamp = pd.to_datetime(f"{fields[0]} {fields[1]}", format="%Y%m%d %H:%M", errors="coerce")
        if pd.isna(stamp):
            logger.warning(f"pvoutput: dropped a status with unreadable time {record!r}")
            continue
        values = [_float(f) for f in fields[2 : 2 + len(names)]]
        rows.append([stamp, *values, *[np.nan] * (len(names) - len(values))])
    frame = pd.DataFrame(rows, columns=["local_time", *names])
    frame["local_time"] = frame["local_time"].astype("datetime64[ns]")
    return frame.astype({n: "float64" for n in names})


def parse_system(text: str, system_id: int) -> Dict[str, object]:
    """A ``getsystem`` response (``tz=1``) as :data:`SYSTEM_COLUMNS`.

    Only the first ``;`` section is read. A name containing commas (PVOutput does not
    quote) is put back together: every other field has a fixed position from the end.
    """
    fields = text.split(";")[0].split(",")
    names = list(SYSTEM_FIELDS)
    # Without tz=1 (or for an old response) the time zone field is absent.
    if len(fields) < len(names):
        fields = fields + [""] * (len(names) - len(fields))
    extra = len(fields) - len(names)
    fields = [",".join(fields[: extra + 1]), *fields[extra + 1 :]]
    out: Dict[str, object] = {"system_id": int(system_id)}
    for name, raw in zip(names, fields):
        raw = raw.strip()
        kind = SYSTEM_FIELDS[name]
        if kind == "float":
            out[name] = _float(raw)
        elif kind == "date":
            out[name] = pd.to_datetime(raw, format="%Y%m%d", errors="coerce")
        else:
            out[name] = raw
    return out


def localise(local: pd.Series, timezone: str) -> tuple[np.ndarray, np.ndarray]:
    """Local status times in ``timezone`` as UTC times and UTC offsets in minutes.

    An empty or unknown time zone is taken as UTC. A time repeated when clocks go back is
    taken as the daylight-saving one (PVOutput keeps one status per local time); a time
    skipped when they go forward is moved forward.
    """
    stamps = pd.DatetimeIndex(local)
    if not timezone:
        return stamps.to_numpy("datetime64[ns]"), np.zeros(len(stamps), dtype="int16")
    try:
        aware = stamps.tz_localize(timezone, ambiguous=True, nonexistent="shift_forward")
    except (KeyError, ValueError) as exc:  # pytz/zoneinfo raise these for unknown zones
        logger.warning(f"pvoutput: unknown time zone {timezone!r} ({exc}); taken as UTC")
        return stamps.to_numpy("datetime64[ns]"), np.zeros(len(stamps), dtype="int16")
    utc = aware.tz_convert("UTC").tz_localize(None)
    offset = (stamps - utc) // pd.Timedelta(1, "min")
    return utc.to_numpy("datetime64[ns]"), np.asarray(offset, dtype="int16")


def _system_frame(systems: Sequence[Dict[str, object]]) -> pd.DataFrame:
    frame = pd.DataFrame(list(systems), columns=list(SYSTEM_COLUMNS))
    for name, kind in SYSTEM_FIELDS.items():
        if kind == "float":
            frame[name] = frame[name].astype("float64")
        elif kind == "date":
            frame[name] = pd.to_datetime(frame[name]).astype("datetime64[ns]")
        else:
            frame[name] = frame[name].fillna("").astype(object)
    frame["system_id"] = frame["system_id"].astype("int64")
    return frame


def day_table(
    statuses: Dict[int, pd.DataFrame],
    systems: Dict[int, Dict[str, object]],
    day: str,
    extended: bool = False,
) -> xr.Dataset:
    """A day's statuses on ``row``, and the systems that reported on ``seen``.

    Args:
        statuses: ``{system id: parse_status_history(...)}``.
        systems: ``{system id: parse_system(...)}``, covering every key of ``statuses``.
        day: The local date, ``YYYY-MM-DD``.
        extended: Whether the extended values are kept.
    """
    values = list(STATUS_COLUMNS) + (list(EXTENDED_COLUMNS) if extended else [])
    frames = []
    for sid, frame in sorted(statuses.items()):
        if frame.empty:
            continue
        frame = frame.sort_values("local_time").drop_duplicates("local_time", keep="first")
        utc, offset = localise(frame["local_time"], str(systems[sid].get("timezone") or ""))
        frames.append(
            pd.DataFrame(
                {
                    "time": utc,
                    "utc_offset_minutes": offset,
                    "system_id": np.full(len(frame), sid, dtype="int64"),
                    **{v: frame[v].to_numpy("float64") for v in values},
                }
            )
        )
    obs = (
        pd.concat(frames, ignore_index=True)
        if frames
        else pd.DataFrame(
            {
                "time": pd.Series(dtype="datetime64[ns]"),
                "utc_offset_minutes": pd.Series(dtype="int16"),
                "system_id": pd.Series(dtype="int64"),
                **{v: pd.Series(dtype="float64") for v in values},
            }
        )
    )
    seen = _system_frame([systems[sid] for sid in sorted({int(s) for s in obs["system_id"]})])
    ds = xr.Dataset(
        {
            "time": ("row", obs["time"].to_numpy("datetime64[ns]")),
            "utc_offset_minutes": ("row", obs["utc_offset_minutes"].to_numpy("int16")),
            "system_id": ("row", obs["system_id"].to_numpy("int64")),
            **{v: ("row", obs[v].to_numpy("float64")) for v in values},
            **{f"seen_{c}": ("seen", seen[c].to_numpy()) for c in SYSTEM_COLUMNS},
        }
    )
    ds.attrs["pvoutput_day"] = day
    return ds


def to_dataset(table: xr.Dataset, stored_ids: np.ndarray, start: int) -> xr.Dataset:
    """A :func:`day_table` in the store's layout, given the system ids the store has.

    Args:
        table: The day, from :func:`day_table`.
        stored_ids: ``system_id`` as stored, in order.
        start: The store's length on ``observation``, where the day's rows will begin.

    Returns:
        Variables on ``observation``, on ``system`` (systems new to the store only) and on
        ``day`` (one row). The store's attributes are set on the first write.
    """
    day = table.attrs["pvoutput_day"]
    known = pd.Index(stored_ids)
    seen_ids = table["seen_system_id"].values
    new = np.flatnonzero(~pd.Index(seen_ids).isin(known))
    index = known.append(pd.Index(seen_ids[new]))
    if not index.is_unique:
        raise ValueError(f"pvoutput: duplicate system ids in the store's system table ({day})")
    system_index = index.get_indexer(table["system_id"].values)
    if (system_index < 0).any():
        raise ValueError(f"pvoutput: statuses of a system not in the day's systems ({day})")
    obs = "observation"
    values = [v for v in (*STATUS_COLUMNS, *EXTENDED_COLUMNS) if v in table]
    ds = xr.Dataset(
        {
            "time": (obs, table["time"].values),
            "utc_offset_minutes": (obs, table["utc_offset_minutes"].values),
            "system_index": (obs, system_index.astype("int32")),
            **{v: (obs, table[v].values) for v in values},
            **{c: ("system", table[f"seen_{c}"].values[new]) for c in SYSTEM_COLUMNS},
            "day_date": ("day", np.array([np.datetime64(day, "ns")])),
            "day_start": ("day", np.array([start], dtype="int64")),
            "day_count": ("day", np.array([table.sizes["row"]], dtype="int64")),
        }
    )
    for name, attrs in DESCRIPTIONS.items():
        if name in ds:
            ds[name].attrs.update(attrs)
    ds.attrs.update(STORE_ATTRS)
    return ds


def _stored(repo: icechunk.Repository) -> tuple[np.ndarray, int]:
    """The store's ``system_id`` and its length on ``observation``; empty if not created."""
    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        return np.array([], dtype="int64"), 0
    if "system_id" not in group:
        return np.array([], dtype="int64"), 0
    return np.asarray(group["system_id"][:], dtype="int64"), int(group["time"].shape[0])


class PVOutputProvider(BaseProvider):
    """One local day of a set of PVOutput systems into ``bkr/obs/pvoutput.icechunk``.

    Not for publication: see the module docstring for PVOutput's terms.

    Args:
        config: Optional configuration; the process-wide one by default.
        system_ids: Systems to read. Defaults to the account's own
            (``PVOUTPUT_SYSTEM_ID``); any other needs donation mode on the account.
        client: A :class:`PVOutputClient`; built from the configured credentials when
            first needed by default.
        extended: Keep the extended values ``v7``-``v12`` (donation mode only).
        allow_public_bucket: Write even when the store would land in the public default
            bucket. Only with PVOutput's written permission to republish.
    """

    name = "pvoutput"
    append_dim = "observation"
    store_prefix = STORE_PREFIX
    #: Written by :func:`multidim.append_partition`, with names and values as published.
    names_in_writer = True

    def __init__(
        self,
        config=None,
        system_ids: Iterable[int] | None = None,
        client: PVOutputClient | None = None,
        extended: bool = False,
        allow_public_bucket: bool = False,
    ):
        """A provider for ``system_ids``; see the class docstring for the arguments."""
        super().__init__(config=config)
        self._system_ids = [int(s) for s in system_ids] if system_ids is not None else None
        self._client = client
        self.extended = extended
        self.allow_public_bucket = allow_public_bucket
        #: getsystem responses, by system id, kept for the provider's lifetime.
        self.systems: Dict[int, Dict[str, object]] = {}

    @property
    def client(self) -> PVOutputClient:
        """The API client, built from ``PVOUTPUT_API_KEY`` and ``PVOUTPUT_SYSTEM_ID``.

        Raises:
            MissingCredential: Either is not configured.
        """
        if self._client is None:
            key, sid = self.config.credentials.require("pvoutput_api_key", "pvoutput_system_id")
            self._client = PVOutputClient(key, sid)
        return self._client

    @property
    def system_ids(self) -> List[int]:
        """The systems read, the account's own by default."""
        if self._system_ids is None:
            try:
                own = int(self.client.system_id)
            except ValueError as exc:
                raise MissingCredential(
                    f"PVOUTPUT_SYSTEM_ID must be a number, got {self.client.system_id!r}"
                ) from exc
            self._system_ids = [own]
        return self._system_ids

    def check_destination(self) -> None:
        """Refuse a store in the public default bucket unless explicitly allowed.

        Raises:
            PublicStoreRefused: The store is not local, is in the public bucket and
                ``allow_public_bucket`` is False.
        """
        cfg = self.config
        if cfg.use_local_store or self.allow_public_bucket or cfg.bucket != DEFAULT_BUCKET:
            return
        raise PublicStoreRefused(
            f"{self.name}: PVOutput's terms forbid redistributing its data, and "
            f"{cfg.store_path(self.store_prefix)} is a public bucket. Set ICECHUNK_BUCKET "
            "(or ICECHUNK_LOCAL_PATH) to a private destination."
        )

    def get_icechunk_repo(self) -> icechunk.Repository:
        """The store, once :meth:`check_destination` has allowed it (opening creates it)."""
        self.check_destination()
        return super().get_icechunk_repo()

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Days not in the store's ledger."""
        done = multidim.ledger(self.get_icechunk_repo())
        return [it for it in desired if f"{naive_utc(it):%Y-%m-%d}" not in done]

    def _params(self, sid: int, **params) -> Dict[str, object]:
        if str(sid) != self.client.system_id:
            params["sid1"] = sid
        return params

    def system(self, sid: int) -> Dict[str, object]:
        """A system's ``getsystem`` metadata, requested once per provider."""
        if sid not in self.systems:
            text = self.client.get("getsystem.jsp", self._params(sid, tz=1))
            if text is None:
                raise PVOutputError(f"pvoutput: no system information for {sid}")
            self.systems[sid] = parse_system(text, sid)
        return self.systems[sid]

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Each system's statuses for the local day, saved under ``temp_dir``.

        Returns:
            One ``status-<id>.txt`` path per system that reported, :data:`EMPTY_SOURCE` if
            none did, or nothing before the day has settled.
        """
        day = naive_utc(it).normalize()
        if not settled(day):
            logger.debug(f"{self.name}: {day:%Y-%m-%d} has not settled yet")
            return []
        self.check_destination()
        out_dir = pathlib.Path(temp_dir or tempfile.mkdtemp(prefix="pvoutput-"))
        out_dir.mkdir(parents=True, exist_ok=True)
        paths = []
        for sid in self.system_ids:
            installed = self.system(sid)["install_date"]
            if pd.notna(installed) and pd.Timestamp(installed) > day:
                continue
            params = self._params(
                sid,
                d=f"{day:%Y%m%d}",
                h=1,
                asc=1,
                limit=MAX_STATUSES,
                **({"ext": 1} if self.extended else {}),
            )
            text = self.client.get("getstatus.jsp", params)
            if not text:
                continue
            path = out_dir / f"status-{sid}.txt"
            path.write_text(text)
            paths.append(str(path))
        logger.info(
            f"{self.name}: {len(paths)} of {len(self.system_ids)} system(s) reported on "
            f"{day:%Y-%m-%d}; {self.client.remaining} request(s) left this hour"
        )
        return paths or [EMPTY_SOURCE]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Parse the day's status files into a :func:`day_table`.

        Which systems are new depends on the store, so the system table is finished by
        :meth:`write_to_icechunk`.
        """
        day = f"{naive_utc(it):%Y-%m-%d}"
        statuses: Dict[int, pd.DataFrame] = {}
        for path in input_files:
            if path == EMPTY_SOURCE:
                continue
            sid = int(pathlib.Path(path).stem.split("-", 1)[1])
            statuses[sid] = parse_status_history(pathlib.Path(path).read_text(), self.extended)
        systems = {sid: self.system(sid) for sid in statuses}
        table = day_table(statuses, systems, day, extended=self.extended)
        logger.info(f"{self.name}: {table.sizes['row']} status(es) for {day}")
        return table

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append the day's rows, its new systems and its index row, with the ledger.

        Returns:
            True if rows were written; False for an empty day, recorded or not.
        """
        self.check_destination()
        day = processed.attrs["pvoutput_day"]
        if processed.sizes.get("row", 0) == 0:
            # A ledger on an empty group would be replaced by the first append.
            if multidim.ledger(repo):
                multidim.mark_written(repo, day, label=self.name)
                logger.info(f"{self.name}: no statuses on {day}; recorded as empty")
            return False
        stored_ids, start = _stored(repo)
        return multidim.append_partition(
            repo, to_dataset(processed, stored_ids, start), day, label=self.name
        )


def open_pvoutput(
    start,
    end,
    bbox: tuple[float, float, float, float] | None = None,
    system_ids: Iterable[int] | None = None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """Statuses between two times, with their systems' attributes, as one table.

    Only the days that can hold such times are read, through the ``day`` index.

    Args:
        start: First time, UTC, inclusive.
        end: Last time, UTC, exclusive.
        bbox: Keep only systems inside ``(west, south, east, north)``, degrees.
        system_ids: Keep only these systems.
        repo: The store; defaults to :data:`STORE_PREFIX` under the configured bucket.

    Returns:
        A dataset on ``observation`` with ``time``, ``utc_offset_minutes``, the status
        values and the system's attributes, sorted by time.
    """
    if repo is None:
        from planetary_datasets.config import get_config

        repo = get_config().icechunk_repo(STORE_PREFIX)
    start, end = naive_utc(pd.Timestamp(start)), naive_utc(pd.Timestamp(end))
    session = repo.readonly_session("main")
    group = zarr.open_group(session.store, mode="r")
    store = xr.open_zarr(session.store, consolidated=False)
    days = store["day_date"].values
    # Local day D spans UTC from D - 14 h to D + 36 h.
    lowest = (start - pd.Timedelta(36, "h")).floor("D")
    wanted = (days >= np.datetime64(lowest, "ns")) & (
        days < np.datetime64(end + pd.Timedelta(14, "h"), "ns")
    )
    first = np.asarray(group["day_start"][:])[wanted]
    count = np.asarray(group["day_count"][:])[wanted]
    rows = np.concatenate(
        [np.arange(a, a + n, dtype="int64") for a, n in zip(first, count)]
        or [np.array([], "int64")]
    )
    obs = store[[v for v in store.data_vars if store[v].dims == ("observation",)]]
    obs = obs.isel(observation=rows).load() if rows.size else obs.isel(observation=slice(0, 0))
    times = obs["time"].values
    keep = (times >= np.datetime64(start, "ns")) & (times < np.datetime64(end, "ns"))
    systems = store[list(SYSTEM_COLUMNS)].load()
    index = obs["system_index"].values.astype("int64")
    if bbox is not None:
        west, south, east, north = bbox
        lat, lon = systems["latitude"].values[index], systems["longitude"].values[index]
        keep &= (lat >= south) & (lat <= north) & (lon >= west) & (lon <= east)
    if system_ids is not None:
        keep &= np.isin(systems["system_id"].values[index], [int(s) for s in system_ids])
    obs = obs.isel(observation=np.flatnonzero(keep))
    attrs = systems.isel(system=obs["system_index"].values.astype("int64")).rename(
        system="observation"
    )
    out = xr.merge([obs.drop_vars("system_index"), attrs], combine_attrs="override")
    return out.isel(observation=np.argsort(out["time"].values, kind="stable"))


__all__ = [
    "EMPTY_SOURCE",
    "FIRST_DAY",
    "PVOutputClient",
    "PVOutputError",
    "PVOutputProvider",
    "PublicStoreRefused",
    "SETTLE_DAYS",
    "STORE_PREFIX",
    "open_pvoutput",
    "parse_status_history",
    "parse_system",
    "settled",
]
