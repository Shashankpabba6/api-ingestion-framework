import httpx
import pytest

from ingest.http import ApiClient, TokenBucket


def client_for(handler, **kw):
    sleeps = []
    c = ApiClient("http://api", transport=httpx.MockTransport(handler), sleep=sleeps.append, rps=1000, **kw)
    return c, sleeps


def test_retries_5xx_then_succeeds():
    calls = {"n": 0}

    def h(req):
        calls["n"] += 1
        return httpx.Response(500) if calls["n"] < 3 else httpx.Response(200, json={"ok": 1})

    c, sleeps = client_for(h)
    assert c.get("/x").json() == {"ok": 1}
    assert c.stats["retries"] == 2 and len(sleeps) == 2


def test_respects_retry_after():
    calls = {"n": 0}

    def h(req):
        calls["n"] += 1
        return httpx.Response(429, headers={"Retry-After": "7"}) if calls["n"] == 1 else httpx.Response(200, json={})

    c, sleeps = client_for(h)
    c.get("/x")
    assert sleeps == [7.0] and c.stats["throttled"] == 1


def test_gives_up_after_max_retries():
    c, sleeps = client_for(lambda req: httpx.Response(503), max_retries=3)
    with pytest.raises(httpx.HTTPStatusError):
        c.get("/x")
    assert c.stats["requests"] == 4


def test_client_errors_are_not_retried():
    c, sleeps = client_for(lambda req: httpx.Response(404))
    with pytest.raises(httpx.HTTPStatusError):
        c.get("/x")
    assert c.stats["requests"] == 1 and sleeps == []


def test_transport_errors_are_retried():
    calls = {"n": 0}

    def h(req):
        calls["n"] += 1
        if calls["n"] == 1:
            raise httpx.ConnectError("boom")
        return httpx.Response(200, json={})

    c, _ = client_for(h)
    c.get("/x")
    assert c.stats["retries"] == 1


def test_token_bucket_paces_requests():
    t = {"now": 0.0}
    slept = []

    def sleep(s):
        slept.append(s)
        t["now"] += s

    b = TokenBucket(rate=2, burst=2, clock=lambda: t["now"], sleep=sleep)
    for _ in range(6):
        b.acquire()
    # 2 free (burst), then 4 more at 2/s = 2 seconds total
    assert abs(sum(slept) - 2.0) < 1e-6
