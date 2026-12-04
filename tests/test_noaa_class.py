"""The NOAA CLASS client and the generic provider, against pages saved from the site.

The search, results and anonymous cart pages under ``tests/data/noaa_class`` are trimmed
copies of the live site (December 2026). The logged-in pages (order button, order
confirmation, order list) are not available without an account and are written here in
the shape the client expects.
"""

from __future__ import annotations

import datetime
import json
import pathlib
import re
from urllib.parse import urljoin

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.common import noaa_class
from planetary_datasets.common.noaa_class import (
    ClassClient,
    ClassError,
    Granule,
    OrderLedger,
    parse_order_number,
    parse_order_status,
    parse_page_count,
    parse_results,
)
from planetary_datasets.config import MissingCredential
from planetary_datasets.providers.noaa_class import NoaaClassProvider

DATA = pathlib.Path(__file__).parent / "data" / "noaa_class"
RESULTS = (DATA / "results_gvar_img.html.txt").read_text()
SEARCH = (DATA / "search_gvar_img.html.txt").read_text()
CART = (DATA / "cart_logged_in.html.txt").read_text()
LOGIN = '<form name="frmLogin"><input type="hidden" name="_csrf" value="login-csrf"/></form>'
CONFIRMATION = (DATA / "order_confirmation.html.txt").read_text()
IN_PROGRESS = (DATA / "order_details_in_progress.html.txt").read_text()
# Not yet seen live: the same page once the item is ready, with a link in its Download
# cell. The link's shape is assumed.
READY = re.sub(
    r"(Available Items:</th>\s*<td[^>]*><span>)0(</span>)",
    r"\g<1>1\2",
    IN_PROGRESS.replace("<span>Order In Progress</span>", "<span>Order Complete</span>")
    .replace("<span>Retrieving</span>", "<span>Available</span>")
    .replace(
        '<td class="oq_table_line_item_row">\n\t\t\t\t\t\t\t\t\t\t\t\t\t\t\t\t\t\t\n',
        '<td class="oq_table_line_item_row"><a href="https://download.class.noaa.gov/download/'
        '8590167538/001/goes13.2010.152.024518.tar">goes13.2010.152.024518.tar</a>\n',
    ),
)
LISTING = """<html><body><a href="../">Parent</a>
<a href="goes13.2010.152.024518.BAND_01.nc">goes13.2010.152.024518.BAND_01.nc</a>
<a href="goes13.2010.152.024518.BAND_02.nc">goes13.2010.152.024518.BAND_02.nc</a>
</body></html>"""


class _Response:
    def __init__(self, text: str, url: str):
        self.text = text
        self.url = url

    def raise_for_status(self) -> None:
        pass


class FakeSite:
    """A stand-in for ``requests.Session`` that answers like CLASS."""

    def __init__(self):
        """An empty site log."""
        self.headers: dict = {}
        self.details = READY
        self.posts: list = []

    def _page(self, url: str) -> str:
        path = url.removeprefix(noaa_class.BASE_URL)
        if path == "/login":
            return LOGIN
        if path.startswith("/search/"):
            return SEARCH
        if path.startswith("/results/"):
            return RESULTS
        if path == "/shopping_cart":
            return CART
        if path.startswith("/order_details?order_number=8590167538&"):
            return self.details
        if "/download/8123456789/001/" in url:
            return LISTING
        raise AssertionError(f"unexpected GET {url}")

    def get(self, url, timeout=None):
        """The page at ``url``."""
        return _Response(self._page(url), url)

    def post(self, url, data=None, timeout=None):
        """Record a form post and answer as CLASS would."""
        self.posts.append((url, list(data.items()) if isinstance(data, dict) else list(data)))
        path = url.removeprefix(noaa_class.BASE_URL)
        if path.startswith("/search/"):
            family = path.split("/")[2]
            target = f"{noaa_class.BASE_URL}/results/{family}/1"
            return _Response(RESULTS, target)
        if path == "/login":
            return _Response("<a href='/logout'>Logout</a>", f"{noaa_class.BASE_URL}/")
        if path == "/shop":
            return _Response(CONFIRMATION, url)
        return _Response(RESULTS, url)


def test_results_page_is_read_into_granules():
    """Every row of the saved results page becomes a granule with its columns."""
    granules = parse_results(RESULTS)
    assert len(granules) == 9
    first = granules[0]
    assert first.inventory_id == "126277483"
    assert first.uuid == "cb318b64-8e0e-11e3-b6af-5cf3fce58aa8"
    assert first.start == datetime.datetime(2010, 5, 31, 23, 45, 18)
    assert first.end == datetime.datetime(2010, 6, 1, 0, 11, 25)
    assert first.attributes == {
        "Satellite": "G13",
        "Coverage": "Full Disk (FD)",
        "Satellite Schedule": "Routine (R)",
    }
    assert parse_page_count(RESULTS) == 1


def test_search_posts_the_form_with_dates_and_criteria():
    """The search keeps the form's own fields and sets dates and criteria."""
    site = FakeSite()
    client = ClassClient(session=site)
    granules = client.search(
        "GVAR_IMG",
        datetime.datetime(2010, 6, 1),
        datetime.datetime(2010, 6, 1, 23, 59, 59),
        {"Satellite": ["G13"], "Coverage": ["FD"]},
    )
    assert len(granules) == 9
    url, data = site.posts[0]
    assert url.endswith("/search/GVAR_IMG")
    fields = dict(data)
    assert fields["_csrf"] == "test-csrf-token"
    assert (fields["startDate"], fields["startTime"]) == ("2010-06-01", "00:00:00")
    assert (fields["endDate"], fields["endTime"]) == ("2010-06-01", "23:59:59")
    assert fields["betweenThrough"] == "T"
    criteria = [(k, v) for k, v in data if k.startswith("criteria[")]
    assert criteria == [("criteria[Satellite]", "G13"), ("criteria[Coverage]", "FD")]
    with pytest.raises(ValueError):
        client.search("GVAR_IMG", datetime.datetime(2010, 1, 1), datetime.datetime(2011, 6, 1))


def test_an_order_fills_the_cart_sets_the_options_and_returns_the_number(local_config):
    """Ordering empties the cart, checks the wanted rows, sets options and submits."""
    site = FakeSite()
    client = ClassClient("user", "secret", session=site)
    granules = parse_results(RESULTS)[:2]
    order = client.place_order("GVAR_IMG", granules, {"format": "NetCDF", "bits": "16", "vis": "4"})
    assert order == "8590167539"
    paths = [url.removeprefix(noaa_class.BASE_URL) for url, _ in site.posts]
    assert paths == ["/login", "/results/GVAR_IMG/1", "/results/GVAR_IMG/1", "/shop"]
    assert ("cartAction", "removeAll") in site.posts[1][1]
    checked = [k for k, v in site.posts[2][1] if k.endswith(".ordered") and v == "true"]
    assert checked == ["items[0].ordered", "items[1].ordered"]
    shop = site.posts[3][1]
    assert ("items['GVAR_IMG'][0].format", "NetCDF") in shop
    assert ("items['GVAR_IMG'][0].vis", "4") in shop
    assert ("items['GVAR_IMG'][0].format", "Area") not in shop
    assert ("action", "PlaceOrder") in shop
    # The account's own notification address is kept, not blanked.
    assert ("notificationEmail", "user@example.org") in shop


def test_ordering_needs_credentials():
    """Without an account the order fails before touching the site."""
    with pytest.raises(MissingCredential):
        ClassClient(session=FakeSite()).place_order("GVAR_IMG", [])


def test_order_status_is_read_from_the_order_details_page():
    """An order is pending while its items are retrieved, done once they are available."""
    pending = parse_order_status(IN_PROGRESS, "8590167538")
    assert not pending.done and not pending.failed
    assert pending.state == "Order In Progress: 0/1 ready, 0 failed"
    assert pending.items == [
        noaa_class.OrderItem("9816899548", "goes13.2010.152.024518.tar", "Retrieving", [])
    ]
    with pytest.raises(ClassError):
        parse_order_status(IN_PROGRESS, "8999999999")

    client = ClassClient("user", "secret", session=FakeSite())
    status = client.order_status("8590167538")
    assert status.done and not status.failed
    assert client.order_files(status) == [
        "https://download.class.noaa.gov/download/8590167538/001/goes13.2010.152.024518.tar"
    ]


def test_the_order_number_is_read_from_the_confirmation_page():
    """CLASS calls it the confirmation number."""
    assert parse_order_number(CONFIRMATION) == "8590167539"
    with pytest.raises(ClassError, match="may still have been placed"):
        parse_order_number("<p>Your session has expired.</p>")


def test_the_ledger_remembers_and_forgets_orders(tmp_path):
    """An order recorded for a tag is read back, and dropped on request."""
    ledger = OrderLedger(tmp_path / "orders.json")
    assert ledger.get("a") is None
    ledger.put("a", "8123456789", ["2", "1"])
    assert ledger.get("a")["order"] == "8123456789"
    ledger.drop("a")
    assert ledger.get("a") is None


class _Provider(NoaaClassProvider):
    name = "class-test"
    store_prefix = "test/class.icechunk"
    datatype_family = "GVAR_IMG"

    def process(self, input_files, it, temp_dir=None, **kwargs):
        times = sorted(pd.Timestamp(pathlib.Path(f).stem) for f in input_files)
        return xr.Dataset(
            {"value": ("time", np.arange(len(times), dtype="float32"))}, coords={"time": times}
        )


class _Client:
    """Answers search/order/wait/files; downloads are local files named by time."""

    def __init__(self, granules, tmp_path):
        self.granules = granules
        self.tmp_path = tmp_path
        self.orders: list = []

    def search(self, family, start, end, criteria=None):
        return self.granules

    def place_order(self, family, granules, options=None, **kwargs):
        self.orders.append([g.inventory_id for g in granules])
        self.files = []
        for g in granules:
            path = self.tmp_path / f"{g.start:%Y%m%dT%H%M%S}"
            path.write_text("x")
            self.files.append(path.as_uri())
        return str(8000 + len(self.orders))

    def wait_for_order(self, order, timeout, poll):
        return noaa_class.OrderStatus(order, "Completed", True, False)

    def order_files(self, status):
        return self.files


def _granule(i: int, start: str) -> Granule:
    t = datetime.datetime.fromisoformat(start)
    return Granule(str(i), str(i), t, t + datetime.timedelta(minutes=26), {})


def test_a_partition_orders_only_what_the_store_lacks(local_config, tmp_path):
    """Granules outside the day, or already stored, are not ordered again."""
    provider = _Provider()
    provider._client = _Client(
        [
            _granule(1, "2010-05-31T23:45:18"),  # starts the day before
            _granule(2, "2010-06-01T02:45:18"),
            _granule(3, "2010-06-01T05:45:18"),
        ],
        tmp_path,
    )
    day = pd.Timestamp("2010-06-01")
    assert provider.missing_timesteps(pd.DatetimeIndex([day])) == [day]
    assert provider.run_partition(day)
    assert provider._client.orders == [["2", "3"]]
    assert provider.missing_timesteps(pd.DatetimeIndex([day])) == []

    provider._client.granules.append(_granule(4, "2010-06-01T08:45:18"))
    assert provider.run_partition(day, check_present=False)
    assert provider._client.orders[-1] == ["4"]
    stored = provider.get_icechunk_repo()
    assert len(xr.open_zarr(stored.readonly_session("main").store).time) == 3


def test_a_retried_partition_waits_on_its_earlier_order(local_config, tmp_path):
    """The ledger stops a retry from ordering the same granules twice."""
    provider = _Provider()
    client = _Client([_granule(2, "2010-06-01T02:45:18")], tmp_path)
    provider._client = client
    day = pd.Timestamp("2010-06-01")
    provider.ledger().put(provider.order_tag(day), "7777", ["2"])
    client.files = [(tmp_path / "20100601T024518").as_uri()]
    (tmp_path / "20100601T024518").write_text("x")
    assert provider.run_partition(day)
    assert client.orders == []


def test_urljoin_of_listing_is_relative_to_the_directory():
    """File links in a listing resolve inside the order directory."""
    url = "https://download.class.noaa.gov/download/1/001"
    assert noaa_class.parse_listing(LISTING, url)[0] == urljoin(
        url + "/", "goes13.2010.152.024518.BAND_01.nc"
    )


def test_ledger_writers_do_not_lose_each_others_entries(tmp_path):
    """Concurrent puts each land; none is overwritten by a stale read."""
    from concurrent.futures import ThreadPoolExecutor

    path = tmp_path / "orders.json"
    with ThreadPoolExecutor(8) as pool:
        list(pool.map(lambda i: OrderLedger(path).put(f"t{i}", str(i), [str(i)]), range(40)))
    assert len(json.loads(path.read_text())) == 40
    assert sorted(p.name for p in tmp_path.iterdir()) == ["orders.json", "orders.lock"]
