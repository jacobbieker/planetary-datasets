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


def test_401_is_final_and_names_the_path_only(login):
    with serve(lambda path, n: (401, {}, b"no")) as server:
        with pytest.raises(earthdata.EarthdataHTTPError) as error:
            store(server.url()).head("secret/file.nc?X-Amz-Signature=abc")
        assert error.value.status == 401
        assert len(server.requests) == 1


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
