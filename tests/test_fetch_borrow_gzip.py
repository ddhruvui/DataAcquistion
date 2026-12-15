"""iBorrowDesk started gzipping its JSON on 2026-12-07 without being asked (urllib sends no
Accept-Encoding), and urllib does not decode it — every free-history ticker failed with
"JSONDecodeError: Expecting value: line 1 column 1 (char 0)". These pin the decode down, no network."""
import gzip
import importlib.util
import io
import json
import urllib.error
from email.message import Message
from pathlib import Path

import pytest

SRC = Path(__file__).resolve().parent.parent / "src" / "fetch_borrow.py"
PAYLOAD = {"daily": [{"date": "2026-12-14", "fee": 0.25, "available": 6200000, "rebate": 3.1}]}


@pytest.fixture
def fb(monkeypatch):
    spec = importlib.util.spec_from_file_location("fetch_borrow_gzip_test", SRC)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    monkeypatch.setattr(mod, "log", lambda msg: None)
    return mod


class FakeResp(io.BytesIO):
    def __init__(self, body, encoding=None):
        super().__init__(body)
        self.headers = Message()
        if encoding:
            self.headers["Content-Encoding"] = encoding

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def _serve(monkeypatch, fb, body, encoding):
    monkeypatch.setattr(fb.urllib.request, "urlopen",
                        lambda req, timeout=None, context=None: FakeResp(body, encoding))


@pytest.mark.parametrize("body,encoding", [
    (gzip.compress(json.dumps(PAYLOAD).encode()), "gzip"),    # what the live site sends
    (gzip.compress(json.dumps(PAYLOAD).encode()), None),      # header stripped by a proxy
    (json.dumps(PAYLOAD).encode(), None),                     # plain, as before 2026-12-07
])
def test_free_history_parses_gzip_and_plain(fb, monkeypatch, body, encoding):
    _serve(monkeypatch, fb, body, encoding)
    rows, _ = fb.fetch_iborrowdesk("PLD")
    assert [(r["date"], r["fee_bps_yr"], r["available"]) for r in rows] == [("2026-12-14", 25.0, 6200000)]


def test_v2_parses_gzip(fb, monkeypatch):
    _serve(monkeypatch, fb, gzip.compress(b'{"data": {}}'), "gzip")
    assert fb._ibd2_request("/coverage", auth=False) == {"data": {}}


def test_v2_reads_a_gzipped_error_body(fb, monkeypatch):
    hdrs = Message()
    hdrs["Content-Encoding"] = "gzip"
    body = gzip.compress(b'{"error": "budget_exhausted", "message": "spent"}')

    def boom(req, timeout=None, context=None):
        raise urllib.error.HTTPError(req.full_url, 402, "Payment Required", hdrs, io.BytesIO(body))
    monkeypatch.setattr(fb.urllib.request, "urlopen", boom)
    with pytest.raises(fb.V2Error) as e:
        fb._ibd2_request("/daily/borrow", {"symbols": "PLD"})
    assert (e.value.status, e.value.code) == (402, "budget_exhausted")
