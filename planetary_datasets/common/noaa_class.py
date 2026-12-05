"""Client for NOAA's Comprehensive Large Array-data Stewardship System (CLASS).

CLASS (https://www.class.noaa.gov) is the archive for NOAA satellite data that is not on
the NODD cloud buckets — the GVAR-era GOES imagery (GOES-8 to GOES-15), POES, DMSP and
more. It has no public API: data is searched and ordered through the web site, and an
order is delivered later as files to download. This module drives the site the way a
browser does.

**The flow.**

1. :meth:`ClassClient.search` posts the product family's search form and reads every page
   of results. Searching needs no account.
2. :meth:`ClassClient.place_order` logs in, empties the shopping cart, adds the chosen
   granules, sets the per-item output options (format, resolution, ...) and submits the
   order. It returns the order number.
3. :meth:`ClassClient.wait_for_order` polls the order status page until the order is
   complete, then :meth:`ClassClient.order_files` lists the files to download.

**What is verified.** The search form, the result pages and the anonymous shopping cart
were checked against the live site (December 2026; the fixtures under
``tests/data/noaa_class`` are trimmed copies). Logging in, placing an order and reading
an order's status and files need an account and were written from the site's forms and
documentation but not yet run against it. Each of those steps raises :class:`ClassError`
naming the page it could not understand, rather than guessing.

Credentials come from ``CLASS_USERNAME`` / ``CLASS_PASSWORD``
(:attr:`planetary_datasets.config.Credentials.class_username`).
"""

from __future__ import annotations

import contextlib
import datetime
import json
import os
import pathlib
import re
import tempfile
import time
from dataclasses import dataclass, field
from typing import Dict, Iterable, List, Mapping, Optional, Sequence
from urllib.parse import urljoin

import lxml.html
import requests
from loguru import logger

from planetary_datasets.config import Config, get_config

BASE_URL = "https://www.class.noaa.gov"

#: Where completed orders are served from, when the order pages do not link the files.
DOWNLOAD_URL = "https://download.class.noaa.gov/download"

#: The result pager's value for "last page"; never a real page number.
_LAST_PAGE = 1073741823


class ClassError(RuntimeError):
    """CLASS answered with something this client does not understand, or refused."""


@dataclass(frozen=True)
class Granule:
    """One search result (CLASS calls it a dataset).

    Attributes:
        uuid: Identifier the cart uses.
        inventory_id: CLASS inventory number, as shown in the results.
        start: Coverage start, naive UTC.
        end: Coverage end, naive UTC.
        attributes: The product-specific result columns, e.g. ``{"Satellite": "G13",
            "Coverage": "Full Disk (FD)"}``.
    """

    uuid: str
    inventory_id: str
    start: datetime.datetime
    end: datetime.datetime
    attributes: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class OrderItem:
    """One line item of an order: one granule, delivered as one or more files.

    ``name`` is the first file; ``files`` the rest. ``links`` has every file's link.
    """

    number: str
    name: str
    status: str
    links: List[str] = field(default_factory=list)
    files: List[str] = field(default_factory=list)


@dataclass
class OrderStatus:
    """What the order details page says about one order."""

    order: str
    state: str
    done: bool
    failed: bool
    links: List[str] = field(default_factory=list)
    items: List[OrderItem] = field(default_factory=list)


def _parse_time(text: str) -> datetime.datetime:
    text = text.strip()
    for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.datetime.strptime(text, fmt)
        except ValueError:
            continue
    raise ClassError(f"unrecognised time {text!r} in the search results")


def _text(el) -> str:
    # itertext, not text_content: adjacent table cells must not run together.
    return re.sub(r"\s+", " ", " ".join(el.itertext())).strip()


def _form(doc, *, name: Optional[str] = None, form_id: Optional[str] = None, what: str):
    for form in doc.forms:
        if (name and form.get("name") == name) or (form_id and form.get("id") == form_id):
            return form
    raise ClassError(f"no {what} form on the page")


def _form_fields(form) -> List[tuple]:
    """The fields a browser would submit for ``form``, buttons excluded, in order."""
    fields = []
    for el in form.inputs:
        name = el.get("name")
        if not name:
            continue
        tag = el.tag
        kind = (el.get("type") or "").lower()
        if tag == "button" or kind in ("submit", "image", "reset", "button"):
            continue
        if kind in ("checkbox", "radio"):
            if el.checked:
                fields.append((name, el.get("value") or "on"))
        elif tag == "select":
            values = el.value if el.multiple else [el.value]
            fields.extend((name, v) for v in values if v is not None)
        else:
            fields.append((name, el.value or ""))
    return fields


def parse_csrf(html: str) -> str:
    """The page's ``_csrf`` token."""
    match = re.search(r'name="_csrf"\s+value="([^"]+)"', html)
    if not match:
        raise ClassError("no _csrf token on the page")
    return match.group(1)


def parse_results(html: str) -> List[Granule]:
    """The granules on one page of search results."""
    doc = lxml.html.fromstring(html)
    granules: List[Granule] = []
    for table in doc.iter("table"):
        header = None
        for row in table.findall("tr"):
            ths = row.findall("th")
            if ths:
                header = [_text(th) for th in ths]
                continue
            uuid = row.xpath(".//input[contains(@name, '.uuid')]/@value")
            if not uuid or header is None:
                continue
            cells = [_text(td) for td in row.findall("td")]
            # The header's first two columns are the details link and the cart checkbox.
            values = dict(zip(header[2:], cells[2:]))
            try:
                granules.append(
                    Granule(
                        uuid=uuid[0],
                        inventory_id=values.pop("Inventory ID"),
                        start=_parse_time(values.pop("Start Time")),
                        end=_parse_time(values.pop("End Time")),
                        attributes=values,
                    )
                )
            except KeyError as exc:
                raise ClassError(f"search results have no {exc} column") from exc
    return granules


def parse_page_count(html: str) -> int:
    """How many pages of results there are (1 when the pager is absent)."""
    doc = lxml.html.fromstring(html)
    pages = [
        int(v)
        for v in doc.xpath("//select[@data-base-url]/option/@value")
        if v.isdigit() and int(v) != _LAST_PAGE
    ]
    return max(pages, default=1)


def parse_order_number(html: str) -> str:
    """The order number in the page shown after an order is submitted.

    CLASS words it "Your confirmation number is: 8590167539".
    """
    text = _text(lxml.html.fromstring(html))
    match = re.search(r"\b(?:confirmation|order)\s+number\D{0,10}(\d{6,})", text, re.I)
    if not match:
        start = max(text.find("Confirmation"), 0)
        raise ClassError(
            "no order number on the order confirmation page; the order may still have been "
            f"placed, check the order status page: {text[start : start + 300]!r}"
        )
    return match.group(1)


def _int(text: str) -> int:
    match = re.search(r"\d+", text)
    return int(match.group()) if match else 0


def parse_order_status(html: str, order: str, base_url: str = BASE_URL) -> OrderStatus:
    """The status of ``order`` from its order details page (``/order_details``).

    The page has a table of label/value pairs (``Order Status:``, ``Total Items:``,
    ``Available Items:``, ``Failed Items:``, ...) and a row per line item with its
    status and, once ready, its download link. The order is done when every item is
    available or delivered, bar failed ones, and at least one is; it has failed when
    every item failed or CLASS cancelled or expired it.
    """
    doc = lxml.html.fromstring(html)
    if order not in _text(doc):
        raise ClassError(f"order {order} is not on its order details page")
    fields: Dict[str, str] = {}
    for th in doc.iter("th"):
        label = _text(th)
        value = th.getnext()
        if label.endswith(":") and value is not None and value.tag == "td":
            fields[label[:-1]] = _text(value)
    items: List[OrderItem] = []
    for row in doc.iter("tr"):
        cells = row.findall("td")
        if row.find(".//tr") is not None or len(cells) < 5:
            continue
        number = _text(cells[0])
        # An item delivered as several files has a row per file; only the first is numbered.
        if not number.isdigit() and not (items and not number):
            continue
        # Links are in data-url (opened by script); the ftp twin of each is skipped.
        links = [
            urljoin(base_url, url)
            for url in cells[4].xpath(".//a/@data-url | .//a/@href")
            if url.startswith(("http", "/"))
        ]
        name = "".join(cells[1].itertext()).strip()
        if number:
            items.append(OrderItem(number, name, _text(cells[3]), links))
        else:
            items[-1].files.append(name)
            items[-1].links.extend(links)
    state = fields.get("Order Status", "")
    total = _int(fields.get("Total Items", "")) or len(items)
    ready = _int(fields.get("Available Items", "")) + _int(fields.get("Delivered Items", ""))
    failed_items = _int(fields.get("Failed Items", ""))
    lower = state.lower()
    stopped = any(w in lower for w in ("cancel", "expired"))
    return OrderStatus(
        order=order,
        state=f"{state}: {ready}/{total} ready, {failed_items} failed",
        done=total > 0 and ready > 0 and ready + failed_items >= total,
        failed=stopped or (total > 0 and failed_items >= total),
        links=[link for item in items for link in item.links],
        items=items,
    )


def parse_listing(html: str, url: str) -> List[str]:
    """File URLs in a directory listing, subdirectories excluded."""
    doc = lxml.html.fromstring(html)
    out = []
    for href in doc.xpath("//a/@href"):
        if href.startswith(("?", "#", "/")) or href.endswith("/") or href.startswith(".."):
            continue
        out.append(urljoin(url if url.endswith("/") else url + "/", href))
    return out


@contextlib.contextmanager
def _file_lock(path: pathlib.Path):
    """Hold an exclusive lock on ``path`` (created if missing) across processes."""
    import fcntl

    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


class OrderLedger:
    """Orders already placed, so a retried partition does not order its data again.

    Kept as JSON under ``<data_dir>/noaa_class/orders.json``, keyed by a caller-chosen tag
    such as ``GVAR_IMG:goes13:2010-06-01``.
    """

    def __init__(self, path: pathlib.Path):
        """Use the ledger file at ``path``."""
        self.path = path

    def _load(self) -> Dict[str, dict]:
        if not self.path.exists():
            return {}
        return json.loads(self.path.read_text())

    def get(self, tag: str) -> Optional[dict]:
        """The order recorded for ``tag``, if any."""
        return self._load().get(tag)

    def put(self, tag: str, order: str, inventory_ids: Sequence[str]) -> None:
        """Record ``order`` for ``tag``."""
        entry = {
            "order": order,
            "placed": datetime.datetime.now(datetime.timezone.utc).isoformat(),
            "inventory_ids": list(inventory_ids),
        }
        with self._locked() as entries:
            entries[tag] = entry

    def drop(self, tag: str) -> None:
        """Forget the order for ``tag``, e.g. after it failed."""
        with self._locked() as entries:
            entries.pop(tag, None)

    @contextlib.contextmanager
    def _locked(self):
        """The entries, read and written back under a lock shared by every writer."""
        with _file_lock(self.path.with_suffix(".lock")):
            entries = self._load()
            yield entries
            fd, tmp = tempfile.mkstemp(dir=self.path.parent, prefix=self.path.name)
            with os.fdopen(fd, "w") as handle:
                json.dump(entries, handle, indent=1)
            os.replace(tmp, self.path)


class ClassClient:
    """A browser session on the CLASS web site.

    Args:
        username: CLASS account name; needed only to order.
        password: CLASS password.
        base_url: Site root.
        timeout: Seconds per request.
        session: A ``requests.Session`` to use (tests pass a fake).
    """

    def __init__(
        self,
        username: Optional[str] = None,
        password: Optional[str] = None,
        *,
        base_url: str = BASE_URL,
        timeout: float = 120.0,
        session: Optional[requests.Session] = None,
    ):
        """Open a session; nothing is requested until a method needs it."""
        self.username = username
        self.password = password
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.session = session or requests.Session()
        self.session.headers.setdefault("User-Agent", "planetary-datasets (noaa-class client)")
        self._logged_in = False

    @classmethod
    def from_config(cls, config: Optional[Config] = None, **kwargs) -> "ClassClient":
        """A client with the configured credentials (which may be unset for searching)."""
        creds = (config or get_config()).credentials
        return cls(creds.class_username, creds.class_password, **kwargs)

    def _url(self, path: str) -> str:
        return urljoin(self.base_url + "/", path.lstrip("/"))

    def _get(self, path: str) -> str:
        resp = self.session.get(self._url(path), timeout=self.timeout)
        resp.raise_for_status()
        return resp.text

    def _post(self, path: str, data) -> requests.Response:
        resp = self.session.post(self._url(path), data=data, timeout=self.timeout)
        resp.raise_for_status()
        return resp

    def login(self) -> None:
        """Log in, once per client. Raises :class:`ClassError` if CLASS refuses."""
        if self._logged_in:
            return
        if not (self.username and self.password):
            from planetary_datasets.config import MissingCredential

            raise MissingCredential(
                "Ordering from NOAA CLASS needs CLASS_USERNAME and CLASS_PASSWORD."
            )
        page = self._get("/login")
        resp = self._post(
            "/login",
            {"_csrf": parse_csrf(page), "username": self.username, "password": self.password},
        )
        if 'name="frmLogin"' in resp.text or "/login?error" in resp.url:
            raise ClassError("CLASS refused the login; check CLASS_USERNAME/CLASS_PASSWORD")
        self._logged_in = True

    def search(
        self,
        family: str,
        start: datetime.datetime,
        end: datetime.datetime,
        criteria: Optional[Mapping[str, Sequence[str]]] = None,
        *,
        bbox: tuple = (90.0, -180.0, 180.0, -90.0),
    ) -> List[Granule]:
        """Every granule of ``family`` overlapping ``start``..``end``.

        Args:
            family: Product family, e.g. ``GVAR_IMG``.
            start: Range start, naive UTC.
            end: Range end, naive UTC. CLASS caps a search at 366 days.
            criteria: The family's advanced-search fields, by the label CLASS uses, e.g.
                ``{"Satellite": ["G13"], "Coverage": ["FD"]}``.
            bbox: ``(north, west, east, south)``.
        """
        if end - start > datetime.timedelta(days=366):
            raise ValueError("CLASS searches are limited to 366 days")
        page = self._get(f"/search/{family}")
        form = _form(lxml.html.fromstring(page), form_id="search_frm", what="search")
        data = [(k, v) for k, v in _form_fields(form) if not k.startswith("criteria[")]
        overrides = {
            "datatypeFamily": family,
            "nlat": str(bbox[0]),
            "wlon": str(bbox[1]),
            "elon": str(bbox[2]),
            "slat": str(bbox[3]),
            "startDate": f"{start:%Y-%m-%d}",
            "startTime": f"{start:%H:%M:%S}",
            "endDate": f"{end:%Y-%m-%d}",
            "endTime": f"{end:%H:%M:%S}",
            # The times bound the whole range, not each day.
            "betweenThrough": "T",
        }
        data = [(k, overrides.pop(k, v)) for k, v in data] + list(overrides.items())
        for label, values in (criteria or {}).items():
            data.extend((f"criteria[{label}]", v) for v in values)
        data.append(("searchMode", "search"))
        resp = self._post(f"/search/{family}", data)
        if f"/results/{family}/" not in resp.url:
            raise ClassError(f"the {family} search did not return results ({resp.url})")
        granules = parse_results(resp.text)
        for number in range(2, parse_page_count(resp.text) + 1):
            granules.extend(parse_results(self._get(f"/results/{family}/{number}")))
        logger.debug(f"CLASS {family} {start}..{end}: {len(granules)} granule(s)")
        return granules

    def _fill_cart(self, family: str, wanted: Iterable[str]) -> int:
        """Put exactly the granules ``wanted`` (by uuid) of the last search in the cart."""
        wanted = set(wanted)
        first = self._get(f"/results/{family}/1")
        self._post(f"/results/{family}/1", {"_csrf": parse_csrf(first), "cartAction": "removeAll"})
        added = 0
        for number in range(1, parse_page_count(first) + 1):
            page = self._get(f"/results/{family}/{number}")
            data = [("_csrf", parse_csrf(page))]
            for i, granule in enumerate(parse_results(page)):
                data.append((f"items[{i}].uuid", granule.uuid))
                data.append((f"_items[{i}].ordered", "on"))
                if granule.uuid in wanted:
                    data.append((f"items[{i}].ordered", "true"))
                    added += 1
            data.append(("update_action", ""))
            self._post(f"/results/{family}/{number}", data)
        return added

    def place_order(
        self,
        family: str,
        granules: Sequence[Granule],
        options: Optional[Mapping[str, object]] = None,
        *,
        email: str = "",
        comment: str = "",
    ) -> str:
        """Order ``granules`` (from this client's last :meth:`search` of ``family``).

        Args:
            family: Product family.
            granules: What to order.
            options: Per-item output options by the cart's column name, applied to every
                item, e.g. ``{"format": "NetCDF", "bits": "16", "vis": "4"}``. A list
                value sets a multi-select such as ``bands``.
            email: Notification address; empty for none.
            comment: Order comment, shown in the order list.

        Returns:
            The order number.
        """
        self.login()
        # The cart belongs to the account, not the session: two orders filled at once
        # would each submit the other's granules.
        with self._cart_lock():
            return self._order(family, granules, options or {}, email, comment)

    def _cart_lock(self):
        return _file_lock(get_config().data_dir / "noaa_class" / "cart.lock")

    def _order(
        self,
        family: str,
        granules: Sequence[Granule],
        options: Mapping[str, object],
        email: str,
        comment: str,
    ) -> str:
        added = self._fill_cart(family, (g.uuid for g in granules))
        if added != len(granules):
            raise ClassError(
                f"only {added} of {len(granules)} granule(s) were on the result pages; "
                "search again before ordering"
            )
        page = self._get("/shopping_cart")
        form = _form(lxml.html.fromstring(page), name="shop", what="shopping cart")
        item = re.compile(rf"^items\['{re.escape(family)}'\]\[(\d+)\]\.(\w+)$")
        data, items = [], set()
        for name, value in _form_fields(form):
            match = item.match(name)
            if match:
                items.add(match.group(1))
                if match.group(2) in options:
                    continue
            if name == "notificationEmail" and email:
                value = email
            elif name == "orderComment":
                value = comment
            data.append((name, value))
        for index in sorted(items, key=int):
            for option, value in options.items():
                values = value if isinstance(value, (list, tuple)) else [value]
                data.extend((f"items['{family}'][{index}].{option}", str(v)) for v in values)
        button = self._order_button(form)
        data.append(button)
        resp = self._post(form.get("action") or "/shop", data)
        order = parse_order_number(resp.text)
        logger.info(f"CLASS {family}: ordered {len(granules)} granule(s) as order {order}")
        return order

    @staticmethod
    def _order_button(form) -> tuple:
        for el in form.xpath(".//button|.//input[@type='submit']"):
            label = f"{el.get('value') or ''} {_text(el)}".lower()
            if "order" in label and el.get("name"):
                return (el.get("name"), el.get("value") or _text(el))
        raise ClassError("the shopping cart offers no order button; is the session logged in?")

    def order_status(self, order: str) -> OrderStatus:
        """What the order details page says about ``order``."""
        self.login()
        page = self._get(
            f"/order_details?order_number={order}&display_id={order}&order_type=USER"
            "&hours=8760&page_number=1&group_size=1000"
        )
        return parse_order_status(page, order, self.base_url)

    def wait_for_order(
        self, order: str, *, timeout: float = 6 * 3600, poll: float = 300
    ) -> OrderStatus:
        """Poll until ``order`` is complete. Raises :class:`ClassError` if it fails."""
        deadline = time.monotonic() + timeout
        while True:
            status = self.order_status(order)
            if status.failed:
                raise ClassError(f"CLASS order {order} failed: {status.state}")
            if status.done:
                return status
            if time.monotonic() > deadline:
                raise TimeoutError(f"CLASS order {order} not ready after {timeout:.0f}s")
            logger.debug(f"CLASS order {order}: {status.state}")
            time.sleep(poll)

    def order_files(self, status: OrderStatus) -> List[str]:
        """URLs of the files of a completed order.

        The line items' download links, a directory link expanded to the files it lists;
        failing those, CLASS's usual location, ``<DOWNLOAD_URL>/<order>/001/``.
        """
        files: List[str] = []
        for url in status.links:
            if url.endswith("/"):
                files.extend(parse_listing(self._fetch(url), url))
            else:
                files.append(url)
        if files:
            return files
        url = f"{DOWNLOAD_URL}/{status.order}/001/"
        try:
            files = parse_listing(self._fetch(url), url)
        except requests.HTTPError:
            files = []
        if not files:
            raise ClassError(f"no files found for CLASS order {status.order} (tried {url})")
        return files

    def _fetch(self, url: str) -> str:
        resp = self.session.get(url, timeout=self.timeout)
        resp.raise_for_status()
        return resp.text


__all__ = [
    "BASE_URL",
    "ClassClient",
    "ClassError",
    "Granule",
    "OrderItem",
    "OrderLedger",
    "OrderStatus",
    "parse_csrf",
    "parse_listing",
    "parse_order_number",
    "parse_order_status",
    "parse_page_count",
    "parse_results",
]
