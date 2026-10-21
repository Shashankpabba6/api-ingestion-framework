"""Pagination strategies. Each yields (params_for_this_request) and learns from the response."""
from __future__ import annotations

from collections.abc import Iterator

import httpx

from .config import Pagination


def dig(obj, dotted: str):
    if not dotted:
        return obj
    for part in dotted.split("."):
        if obj is None:
            return None
        obj = obj.get(part) if isinstance(obj, dict) else None
    return obj


def pages(fetch, path: str, base_params: dict, p: Pagination, records_path: str) -> Iterator[list[dict]]:
    """Drive `fetch(path, params) -> httpx.Response` until the source runs out of pages."""
    params = dict(base_params)
    if p.type == "none":
        yield _records(fetch(path, params), records_path)
        return

    if p.type == "page":
        page = p.start_page
        while True:
            recs = _records(fetch(path, {**params, p.page_param: page, p.size_param: p.page_size}), records_path)
            if recs:
                yield recs
            if len(recs) < p.page_size:
                return
            page += 1

    elif p.type == "offset":
        offset = 0
        while True:
            recs = _records(fetch(path, {**params, p.offset_param: offset, p.limit_param: p.page_size}), records_path)
            if recs:
                yield recs
            if len(recs) < p.page_size:
                return
            offset += len(recs)

    elif p.type == "cursor":
        cursor = None
        seen = set()
        while True:
            q = {**params, p.size_param: p.page_size}
            if cursor:
                q[p.cursor_param] = cursor
            resp = fetch(path, q)
            recs = _records(resp, records_path)
            if recs:
                yield recs
            cursor = dig(resp.json(), p.next_cursor_path)
            if not cursor or cursor in seen:  # guard against APIs that loop on the last cursor
                return
            seen.add(cursor)

    elif p.type == "link_header":
        next_url: str | None = path
        q = {**params, p.size_param: p.page_size}
        while next_url:
            resp = fetch(next_url, q)
            recs = _records(resp, records_path)
            if recs:
                yield recs
            nxt = resp.links.get("next", {}).get("url")
            next_url, q = (nxt, None) if nxt else (None, None)  # next link already carries its query


def _records(resp: httpx.Response, records_path: str) -> list[dict]:
    body = resp.json()
    recs = dig(body, records_path) if records_path else body
    if recs is None:
        return []
    if not isinstance(recs, list):
        raise ValueError(f"expected a list at '{records_path}', got {type(recs).__name__}")
    return recs
