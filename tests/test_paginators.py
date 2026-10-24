import httpx

from ingest.config import Pagination
from ingest.paginators import pages


def run(handler, p, records_path="data"):
    client = httpx.Client(base_url="http://api", transport=httpx.MockTransport(handler))
    return [r["id"] for page in pages(lambda path, params: client.get(path, params=params), "/items", {}, p, records_path)
            for r in page]


ITEMS = [{"id": i} for i in range(1, 251)]


def test_page_pagination():
    def h(req):
        page, size = int(req.url.params["page"]), int(req.url.params["per_page"])
        return httpx.Response(200, json={"data": ITEMS[(page - 1) * size: page * size]})

    assert run(h, Pagination(type="page", page_size=100)) == list(range(1, 251))


def test_offset_pagination_exact_multiple():
    def h(req):
        o, n = int(req.url.params["offset"]), int(req.url.params["limit"])
        return httpx.Response(200, json={"data": ITEMS[:200][o:o + n]})

    assert len(run(h, Pagination(type="offset", page_size=100))) == 200


def test_cursor_pagination_and_loop_guard():
    def h(req):
        c = int(req.url.params.get("cursor", 0))
        nxt = c + 100 if c + 100 < 250 else 200  # buggy API keeps returning the last cursor
        return httpx.Response(200, json={"data": ITEMS[c:c + 100], "next": str(nxt)})

    ids = run(h, Pagination(type="cursor", page_size=100, next_cursor_path="next"))
    assert ids[:250] == list(range(1, 251))
    assert len(ids) <= 350  # terminated instead of looping forever


def test_link_header():
    def h(req):
        start = int(req.url.params.get("after", 0))
        headers = {"Link": f'</items?after={start + 100}>; rel="next"'} if start + 100 < 250 else {}
        return httpx.Response(200, json=ITEMS[start:start + 100], headers=headers)

    assert run(h, Pagination(type="link_header", page_size=100), records_path="") == list(range(1, 251))
