"""Byte-for-byte mirror of Google's OpenContrails dataset (TFRecords) into the bkr bucket.

Source: public GCS bucket ``gs://goes_contrails_dataset`` (anonymous). Licence CC BY 4.0
(see the LICENSE object in the bucket). Citation: Ng et al. 2024, IEEE TGRS 62, 1-14,
doi:10.1109/TGRS.2023.3345226 (arXiv:2304.02122).

Run: ``python -m planetary_datasets.providers.observations.opencontrails 20250305``
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import logging
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

from planetary_datasets.config import get_config

log = logging.getLogger(__name__)

SRC_BUCKET = "goes_contrails_dataset"
LIST_URL = f"https://storage.googleapis.com/storage/v1/b/{SRC_BUCKET}/o"
OBJ_URL = f"https://storage.googleapis.com/{SRC_BUCKET}/"
DEST_PREFIX = "bkr/obs/opencontrails"
VERSIONS = ("20250305", "20230419")
USER_AGENT = "planetary-datasets (opencontrails)"
CHUNK = 16 * 1024 * 1024

PROVENANCE = """# OpenContrails (mirror)

Byte-for-byte mirror of the OpenContrails dataset (GOES-16 ABI contrail labels, TFRecords).

- Source: gs://goes_contrails_dataset (https://storage.googleapis.com/goes_contrails_dataset/)
- Versions mirrored under `<version>/`, same relative paths as the source (incl. the
  upstream LICENSE, README.md and GOES16_acknowledgement.txt).
- Licence: Creative Commons Attribution 4.0 International (CC BY 4.0),
  https://creativecommons.org/licenses/by/4.0/ . GOES-16 data carries no restrictions.
- Citation: Ng, J. Y.-H., McCloskey, K., Cui, J., Meijer, V. R., Brand, E., Sarna, A.,
  Goyal, N., Van Arsdale, C., Geraedts, S. (2024). Contrail Detection on GOES-16 ABI With
  the OpenContrails Dataset. IEEE Transactions on Geoscience and Remote Sensing, 62, 1-14.
  doi:10.1109/TGRS.2023.3345226 (arXiv:2304.02122).
- Mirrored by planetary-datasets (`planetary_datasets.providers.observations.opencontrails`)
  on {date}. No modifications were made to the data.
"""


def _get(url: str):
    return urllib.request.urlopen(
        urllib.request.Request(url, headers={"User-Agent": USER_AGENT}), timeout=120
    )


def list_source(version: str) -> list[dict]:
    """List ``<version>/`` objects: dicts with name, size, md5Hash (base64)."""
    out, token = [], None
    while True:
        q = {"prefix": f"{version}/", "fields": "nextPageToken,items(name,size,md5Hash)"}
        if token:
            q["pageToken"] = token
        with _get(LIST_URL + "?" + urllib.parse.urlencode(q)) as r:
            d = json.load(r)
        out += [o for o in d.get("items", []) if not o["name"].endswith("/")]
        token = d.get("nextPageToken")
        if not token:
            return out


class _Hashing:
    """File-like wrapper that md5s and counts what boto3 reads."""

    def __init__(self, r):
        self.r, self.md5, self.n = r, hashlib.md5(), 0

    def read(self, n=-1):
        b = self.r.read(n if n and n > 0 else CHUNK)
        self.md5.update(b)
        self.n += len(b)
        return b


def _head_size(s3, bucket: str, key: str) -> int | None:
    try:
        return s3.head_object(Bucket=bucket, Key=key)["ContentLength"]
    except Exception as e:  # noqa: BLE001
        if getattr(e, "response", {}).get("Error", {}).get("Code") in (
            "404",
            "NoSuchKey",
            "NotFound",
        ):
            return None
        raise


def _transfer(s3, bucket: str, key: str, obj: dict) -> str:
    """Stream one object GCS->S3 (multipart, no local file), verifying size and md5."""
    size = int(obj["size"])
    have = _head_size(s3, bucket, key)
    if have is not None:
        if have == size:
            return "skipped"
        raise RuntimeError(f"{key} exists with different size; refusing to overwrite")
    url = OBJ_URL + urllib.parse.quote(obj["name"])
    with _get(url) as r:
        h = _Hashing(r)
        s3.upload_fileobj(h, bucket, key)
    if h.n != size or (
        obj.get("md5Hash") and base64.b64encode(h.md5.digest()).decode() != obj["md5Hash"]
    ):
        s3.delete_object(Bucket=bucket, Key=key)
        raise RuntimeError(f"{obj['name']}: size/md5 mismatch (got {h.n} of {size})")
    if _head_size(s3, bucket, key) != size:
        s3.delete_object(Bucket=bucket, Key=key)
        raise RuntimeError(f"{key}: written size mismatch")
    return "copied"


def _s3_client(cfg):
    import boto3
    from boto3.s3.transfer import TransferConfig  # noqa: F401
    from botocore.config import Config as BotoConfig

    creds = cfg.credentials
    kw = {}
    if creds.aws_profile:
        sess = boto3.Session(profile_name=creds.aws_profile)
    elif creds.aws_access_key_id and creds.aws_secret_access_key:
        sess = boto3.Session(
            aws_access_key_id=creds.aws_access_key_id,
            aws_secret_access_key=creds.aws_secret_access_key,
        )
    else:
        sess = boto3.Session()
    if cfg.endpoint_url:
        kw["endpoint_url"] = cfg.endpoint_url
    return sess.client(
        "s3",
        region_name=cfg.region,
        config=BotoConfig(retries={"max_attempts": 8}, max_pool_connections=32),
        **kw,
    )


def mirror(
    version: str, workers: int = 2, limit: int | None = None, only: list[str] | None = None, s3=None
) -> dict:
    """Mirror one version. Existing same-size objects are skipped; nothing is overwritten.

    Args: version (e.g. "20250305"), workers (<=2), limit (first N objects, for tests),
    only (name substrings to select), s3 (boto3-like client; default from get_config()).
    """
    if version not in VERSIONS:
        raise ValueError(f"unknown version {version!r}")
    cfg = get_config()
    s3 = s3 or _s3_client(cfg)
    objs = list_source(version)
    if only:
        objs = [o for o in objs if any(x in o["name"] for x in only)]
    objs = objs[:limit] if limit else objs
    stats = {"copied": 0, "skipped": 0, "bytes": 0}

    def one(o):
        for attempt in range(4):
            try:
                res = _transfer(s3, cfg.bucket, f"{DEST_PREFIX}/{o['name']}", o)
                break
            except Exception:
                if attempt == 3:
                    raise
                log.warning("retrying %s", o["name"], exc_info=True)
        log.info("%s %s", res, o["name"])
        return res, int(o["size"])

    with ThreadPoolExecutor(max_workers=min(workers, 2)) as ex:
        for res, size in ex.map(one, objs):
            stats[res] += 1
            stats["bytes"] += size if res == "copied" else 0
    key = f"{DEST_PREFIX}/README.md"
    if _head_size(s3, cfg.bucket, key) is None:
        body = PROVENANCE.format(date=datetime.now(timezone.utc).date().isoformat()).encode()
        s3.put_object(Bucket=cfg.bucket, Key=key, Body=body)
    return stats


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("version", choices=VERSIONS)
    p.add_argument("--limit", type=int)
    p.add_argument("--only", nargs="*")
    a = p.parse_args(argv)
    logging.basicConfig(level=logging.INFO)
    print(mirror(a.version, limit=a.limit, only=a.only))


if __name__ == "__main__":
    main()
