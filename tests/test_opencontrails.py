import base64
import hashlib

import pytest

from planetary_datasets.providers.observations import opencontrails as oc


class FakeS3:
    def __init__(self):
        self.o = {}

    def head_object(self, Bucket, Key):
        if Key not in self.o:
            e = KeyError(Key)
            e.response = {"Error": {"Code": "404"}}
            raise e
        return {"ContentLength": len(self.o[Key])}

    def upload_fileobj(self, f, Bucket, Key):
        self.o[Key] = b"".join(iter(lambda: f.read(1 << 20), b""))

    def put_object(self, Bucket, Key, Body):
        self.o[Key] = Body

    def delete_object(self, Bucket, Key):
        self.o.pop(Key, None)


def test_mirror_offline(monkeypatch, local_config):
    data = b"x" * 1000
    obj = {
        "name": "20250305/a.bin",
        "size": "1000",
        "md5Hash": base64.b64encode(hashlib.md5(data).digest()).decode(),
    }
    monkeypatch.setattr(oc, "list_source", lambda v: [obj])

    class R:
        def __init__(self):
            self.b = [data]

        def read(self, n):
            return self.b.pop() if self.b else b""

        def __enter__(self):
            return self

        def __exit__(self, *a):
            pass

    monkeypatch.setattr(oc, "_get", lambda url: R())
    fs = FakeS3()
    s = oc.mirror("20250305", s3=fs)
    assert s["copied"] == 1 and s["bytes"] == 1000
    assert oc.mirror("20250305", s3=fs)["skipped"] == 1
    assert "bkr/obs/opencontrails/README.md" in fs.o


def test_bad_md5(monkeypatch, local_config):
    obj = {"name": "20250305/a.bin", "size": "3", "md5Hash": "AAAA"}
    monkeypatch.setattr(oc, "list_source", lambda v: [obj])

    class R:
        b = [b"abc"]

        def read(self, n):
            return self.b.pop() if self.b else b""

        def __enter__(self):
            return self

        def __exit__(self, *a):
            pass

    monkeypatch.setattr(oc, "_get", lambda url: R())
    with pytest.raises(RuntimeError):
        oc.mirror("20250305", s3=FakeS3())
