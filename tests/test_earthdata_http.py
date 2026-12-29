"""EarthdataHttpStore against local HTTP servers: login handling, redirects, retries, errors."""

from __future__ import annotations

import http.server
import threading
from contextlib import contextmanager

import pytest

from planetary_datasets.common import earthdata


class Server:
    """A throwaway HTTP server whose answers a test scripts per path."""

    def __init__(self, routes):
        self.routes = routes
        self.requests: list[tuple[str, dict[str, str]]] = []
        outer = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                outer.requests.append((self.path, dict(self.headers)))
                status, headers, body = outer.routes(self.path, len(outer.requests))
                self.send_response(status)
                for key, value in headers.items():
                    self.send_header(key, value)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass

        self.httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self.httpd.server_address[1]
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()

    def url(self, host: str = "127.0.0.1") -> str:
        return f"http://{host}:{self.port}"

    def close(self):
        self.httpd.shutdown()


@contextmanager
def serve(routes):
    server = Server(routes)
    try:
        yield server
    finally:
        server.close()


@pytest.fixture
def login(monkeypatch):
    """A configured login and no waiting between retries."""
    monkeypatch.setattr(earthdata, "earthdata_login", lambda config=None: ("user", "secret"))
    monkeypatch.setattr(earthdata, "RETRY_BACKOFF_S", 0.0)


def store(url: str) -> earthdata.EarthdataHttpStore:
    return earthdata.EarthdataHttpStore(url, config=object(), attempts=3)


def test_missing_login_raises_before_any_request(monkeypatch):
    monkeypatch.delenv("EARTHDATA_USERNAME", raising=False)
    monkeypatch.delenv("EARTHDATA_PASSWORD", raising=False)
    monkeypatch.setattr(earthdata.netrc, "netrc", lambda: (_ for _ in ()).throw(OSError("no netrc")))

    class Credentials:
        earthdata_username = None
        earthdata_password = None

    class Config:
        credentials = Credentials()

    with pytest.raises(earthdata.MissingCredential):
        earthdata.earthdata_login(Config())


def test_range_read_returns_bytes(login):
    with serve(lambda path, n: (206, {"Content-Range": "bytes 0-3/10"}, b"abcd")) as server:
        assert store(server.url()).get_range("f.nc", start=0, end=4) == b"abcd"
        assert server.requests[0][1]["Range"] == "bytes=0-3"


def test_head_reports_last_modified_and_ignores_a_malformed_header(login):
    """A readable Last-Modified is returned (UTC); a malformed one is dropped, not a crash."""
    good = {"Content-Range": "bytes 0-0/10", "Last-Modified": "Sat, 05 Jan 2018 00:30:00 GMT"}
    with serve(lambda path, n: (206, good, b"a")) as server:
        found = store(server.url()).head("f.nc")
    assert found["size"] == 10
    assert found["last_modified"].isoformat() == "2018-01-05T00:30:00+00:00"
    bad = {"Content-Range": "bytes 0-0/10", "Last-Modified": "not a date"}
    with serve(lambda path, n: (206, bad, b"a")) as server:
        found = store(server.url()).head("f.nc")
    assert found["size"] == 10 and "last_modified" not in found


def test_401_is_final_and_names_the_path_only(login):
    with serve(lambda path, n: (401, {}, b"no")) as server:
        with pytest.raises(earthdata.EarthdataHTTPError) as error:
            store(server.url()).head("secret/file.nc")
        assert error.value.status == 401
        assert len(server.requests) == 1
        assert "?" not in str(error.value) and "X-Amz" not in str(error.value)


def test_404_is_final_but_5xx_is_retried(login):
    with serve(lambda path, n: (404, {}, b"")) as server:
        with pytest.raises(earthdata.EarthdataHTTPError) as error:
            store(server.url()).head("missing.nc")
        assert error.value.status == 404 and len(server.requests) == 1

    def flaky(path, n):
        return (503, {}, b"") if n < 3 else (206, {"Content-Range": "bytes 0-0/5"}, b"x")

    with serve(flaky) as server:
        assert store(server.url()).head("f.nc")["size"] == 5
        assert len(server.requests) == 3

    with serve(lambda path, n: (503, {}, b"")) as server:
        with pytest.raises(earthdata.EarthdataTransientError):
            store(server.url()).head("f.nc")
        assert len(server.requests) == 3


def test_login_goes_to_the_login_host_only(login, monkeypatch):
    """data host -> Earthdata Login (gets the login) -> foreign host (gets none)."""
    def foreign_routes(path, n):
        return 206, {"Content-Range": "bytes 0-0/3"}, b"z"

    with serve(foreign_routes) as foreign:

        def login_routes(path, n):
            return 302, {"Location": f"{foreign.url('localhost')}/signed?sig=1"}, b""

        with serve(login_routes) as urs:
            monkeypatch.setattr(earthdata, "URS_HOST", "127.0.0.1")
            monkeypatch.setattr(earthdata._UrsSession, "auth_scheme", "http")

            def data_routes(path, n):
                return 302, {"Location": f"{urs.url('127.0.0.1')}/oauth"}, b""

            with serve(data_routes) as data:
                monkeypatch.setattr(earthdata, "URS_HOST", "127.0.0.1")
                result = store(data.url("localhost")).head("f.nc")
        foreign_seen = [headers for _, headers in foreign.requests]
    assert result["size"] == 3
    assert any("Authorization" in headers for _, headers in urs.requests)
    assert foreign_seen and all("Authorization" not in headers for headers in foreign_seen)
    assert not any("Authorization" in headers for _, headers in data.requests)


def test_errors_never_carry_a_signed_query_string(login):
    store_ = store("http://127.0.0.1:9")
    with pytest.raises(earthdata.EarthdataTransientError) as error:
        store_.head("f.nc")
    assert "?" not in str(error.value) and "secret" not in str(error.value)


def test_download_object_writes_the_file_and_removes_short_ones(login, tmp_path):
    body = b"0123456789"

    def routes(path, n):
        return 206, {"Content-Range": f"bytes 0-{len(body) - 1}/{len(body)}"}, body

    with serve(routes) as server:
        path = earthdata.download_object(store(server.url()), "dir/f.nc", tmp_path)
        assert path.read_bytes() == body

    class Short:
        def head(self, key):
            return {"size": 10}

        def get_range(self, key, start, end):
            return b"abc"

    with pytest.raises(OSError):
        earthdata.download_object(Short(), "dir/g.nc", tmp_path)
    assert [p.name for p in tmp_path.iterdir()] == ["f.nc"]


def test_login_is_not_sent_over_plain_http_to_the_login_host(login, monkeypatch):
    """Without the test override the login host only gets the login over https."""
    monkeypatch.setattr(earthdata, "URS_HOST", "127.0.0.1")
    with serve(lambda path, n: (206, {"Content-Range": "bytes 0-0/3"}, b"z")) as target:
        with serve(
            lambda path, n: (302, {"Location": f"{target.url()}/f"}, b"")
        ) as urs:
            assert store(urs.url()).head("f.nc")["size"] == 3
        assert all("Authorization" not in h for _, h in urs.requests + target.requests)


def test_expired_signed_link_falls_back_to_the_original_url(login):
    state = {"signed_hits": 0}

    with serve(lambda path, n: (206, {"Content-Range": "bytes 0-3/10"}, b"abcd")) as final:

        def routes(path, n):
            if path.startswith("/signed"):
                state["signed_hits"] += 1
                return 401, {}, b"expired"
            return 302, {"Location": f"{final.url('localhost')}/x"}, b""

        with serve(routes) as data:
            client = store(data.url())
            client._signed["f.nc"] = (f"{data.url()}/signed?sig=old", __import__("time").time())
            assert client.get_range("f.nc", start=0, end=4) == b"abcd"
    assert state["signed_hits"] == 1
    assert client._signed["f.nc"][0].startswith(final.url("localhost"))


def test_server_ignoring_range_is_an_error(login):
    with serve(lambda path, n: (200, {}, b"0123456789")) as server:
        with pytest.raises(OSError, match="ignored the Range"):
            store(server.url()).get_range("f.nc", start=0, end=4)
        # a 200 whose body is exactly the requested length is accepted
    with serve(lambda path, n: (200, {}, b"0123")) as server:
        assert store(server.url()).get_range("f.nc", start=0, end=4) == b"0123"


def test_zero_attempts_is_rejected():
    with pytest.raises(ValueError):
        earthdata.EarthdataHttpStore("https://example.org", config=object(), attempts=0)


def test_download_goes_through_a_part_file_and_handles_a_key_without_slash(login, tmp_path):
    body = b"0123456789"
    seen = []

    class Spy:
        def head(self, key):
            return {"size": len(body)}

        def get_range(self, key, start, end):
            seen.extend(p.name for p in tmp_path.iterdir())
            return body[start:end]

    path = earthdata.download_object(Spy(), "plain.nc", tmp_path)
    assert path.name == "plain.nc" and path.read_bytes() == body
    assert seen and all(name.endswith(".part") for name in seen)
    assert [p.name for p in tmp_path.iterdir()] == ["plain.nc"]


def test_cmr_retry_sleep_is_injectable():
    calls = []

    class Flaky:
        n = 0

        def get(self, *args, **kwargs):
            Flaky.n += 1
            if Flaky.n < 3:
                raise earthdata.requests.ConnectionError("down")

            class Ok:
                status_code = 200

                def raise_for_status(self):
                    pass

            return Ok()

    earthdata._get_with_retries(Flaky(), {}, {}, sleep=calls.append)
    assert calls == [5, 10]
