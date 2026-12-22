"""Salted one-way hashes for aircraft identifiers.

Flight numbers, callsigns and tail registrations are never written to a store in clear.
Each is replaced at ingest by a keyed hash (HMAC-SHA256 under a secret salt, truncated to
64 bits): one aircraft still maps to one value, so reports can be linked to each other,
but the value cannot be turned back into the identifier without the salt.

The salt is ``AIRCRAFT_ID_SALT`` (``PIREP_ID_SALT`` for the PIREP/AIREP stores), from the
environment or ``.env``. It must be the same on
every host writing a store, or the same aircraft hashes differently from one partition to
the next, and it must never be committed. There is no default: an ingest that needs it
raises :class:`~planetary_datasets.config.MissingCredential` instead of hashing under a
guessable key.
"""

from __future__ import annotations

import hashlib
import hmac
from typing import Iterable

import numpy as np

from planetary_datasets.config import Config, get_config

#: Hex characters kept from the digest: 64 bits.
HASH_LENGTH = 16


def aircraft_id_salt(config: Config | None = None) -> bytes:
    """The configured salt, raising MissingCredential when it is unset."""
    (salt,) = (config or get_config()).credentials.require("aircraft_id_salt")
    return salt.encode()


def pirep_id_salt(config: Config | None = None) -> bytes:
    """The PIREP/AIREP family's salt (``PIREP_ID_SALT``), raising MissingCredential when unset.

    It is separate from ``AIRCRAFT_ID_SALT`` because the two families were first written
    under different keys, and never falls back to it.
    """
    (salt,) = (config or get_config()).credentials.require("pirep_id_salt")
    return salt.encode()


def hash_aircraft_id(value: str | None, salt: bytes) -> str:
    """Keyed hash of one identifier; ``""`` for a missing one.

    The identifier is upper-cased and stripped first, so ``"xxx01a "`` and ``"XXX01A"``
    hash alike.
    """
    text = (value or "").strip().upper()
    if not text or text in ("NONE", "NAN"):
        return ""
    return hmac.new(salt, text.encode(), hashlib.sha256).hexdigest()[:HASH_LENGTH]


def hash_aircraft_ids(values: Iterable[str | None], salt: bytes) -> np.ndarray:
    """:func:`hash_aircraft_id` over many identifiers, as a variable-length string array."""
    return np.array([hash_aircraft_id(v, salt) for v in values], dtype=object)
