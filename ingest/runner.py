"""Runs one stream: read state -> page through the API -> write batches -> checkpoint."""
from __future__ import annotations

import logging
import os
import re
import uuid
from datetime import datetime, timedelta, timezone

from .config import PipelineConfig, Stream
from .destinations import Destination, DuckDBDestination, PostgresDestination
from .http import ApiClient
from .paginators import pages
from .schema import flatten, normalize

log = logging.getLogger(__name__)


def make_destination(cfg: PipelineConfig) -> Destination:
    d = cfg.destination
    if d.type == "duckdb":
        return DuckDBDestination(d.path, d.schema_)
    dsn = os.environ.get(d.dsn_env)
    if not dsn:
        raise RuntimeError(f"set {d.dsn_env} for the postgres destination")
    return PostgresDestination(dsn, d.schema_)


def make_client(cfg: PipelineConfig, transport=None, sleep=None) -> ApiClient:
    s = cfg.source
    headers = {"Accept": "application/json", "User-Agent": "api-ingestion-framework/1.0"}
    if s.auth.type != "none":
        token = os.environ.get(s.auth.token_env or "", "")
        if not token:
            raise RuntimeError(f"auth token env var {s.auth.token_env} is empty")
        headers.update({"Authorization": f"Bearer {token}"} if s.auth.type == "bearer" else {s.auth.header: token})
    kw = {"sleep": sleep} if sleep else {}
    return ApiClient(s.base_url, headers, s.timeout_s, s.max_retries, s.requests_per_second, transport=transport, **kw)


_DUR = re.compile(r"^(\d+)([smhd])$")


def parse_lookback(v: str | None) -> timedelta:
    if not v:
        return timedelta(0)
    m = _DUR.match(v.strip())
    if not m:
        raise ValueError(f"lookback must look like 10m / 2h / 1d, got {v!r}")
    n, unit = int(m.group(1)), m.group(2)
    return timedelta(**{{"s": "seconds", "m": "minutes", "h": "hours", "d": "days"}[unit]: n})


def apply_lookback(cursor: str, lookback: timedelta) -> str:
    if not lookback:
        return cursor
    try:
        dt = datetime.fromisoformat(cursor.replace("Z", "+00:00"))
    except ValueError:
        return cursor  # not a timestamp cursor (e.g. an id): no lookback possible
    return (dt - lookback).isoformat().replace("+00:00", "Z")


def run_stream(cfg: PipelineConfig, stream: Stream, dest: Destination, client: ApiClient,
               full_refresh: bool = False) -> dict:
    run_id = uuid.uuid4().hex[:12]
    started = datetime.now(timezone.utc).isoformat()
    table = normalize(stream.name)
    write_table = f"{table}__staging" if stream.write_mode == "replace" else table
    pk = [normalize(k) for k in stream.primary_key]
    inc = stream.incremental

    if full_refresh:
        dest.reset_state(cfg.name, stream.name)
        if stream.write_mode != "replace":
            dest.drop(table)
    if stream.write_mode == "replace":
        dest.drop(write_table)

    target_cols_before = set(dest.columns(table))
    params = dict(stream.params)
    cursor = dest.get_state(cfg.name, stream.name) if inc else None
    if inc:
        start = cursor or inc.initial_value
        if start:
            params[inc.param] = apply_lookback(start, parse_lookback(inc.lookback))
    max_cursor = cursor
    cursor_key = normalize(inc.cursor_field) if inc else None
    # Only advance the cursor per batch if the API returns records sorted by it; otherwise a
    # crash mid-stream could skip unseen older records, so we checkpoint once at the very end.
    per_batch_checkpoint = bool(inc and inc.sorted)

    stats = {"records": 0, "columns_added": []}
    buf: list[dict] = []

    def flush(final: bool):
        nonlocal buf
        checkpoint = bool(inc) and (per_batch_checkpoint or final)
        if buf:
            mode = "append" if stream.write_mode == "replace" else stream.write_mode
            added = dest.write_batch(write_table, buf, pk, mode, run_id, cfg.name, stream.name, max_cursor, checkpoint)
            stats["columns_added"] += [c for c in added
                                       if c not in stats["columns_added"] and c not in target_cols_before]
            stats["records"] += len(buf)
            buf = []
        elif checkpoint and final and max_cursor != cursor:
            # last batch was already flushed without state (unsorted stream): record the cursor now
            dest.checkpoint(cfg.name, stream.name, max_cursor)

    error, status = None, "failed"
    try:
        for recs in pages(client.get, stream.path, params, stream.pagination, stream.records_path):
            for r in recs:
                row = flatten(r)
                missing = [k for k in pk if row.get(k) is None]
                if missing:
                    raise ValueError(f"{stream.name}: record without primary key {missing}: {str(r)[:200]}")
                if cursor_key and row.get(cursor_key) is not None:
                    v = str(row[cursor_key])
                    max_cursor = v if max_cursor is None or v > max_cursor else max_cursor
                buf.append(row)
            if len(buf) >= stream.batch_size:
                flush(final=False)
        flush(final=True)
        if stream.write_mode == "replace" and dest.columns(write_table):
            dest.swap_in(write_table, table)
        status = "success"
    except BaseException as e:  # incl. KeyboardInterrupt / SystemExit: still record the failed run
        error = repr(e)[:500]
        raise
    finally:
        dest.log_run({
            "run_id": run_id, "pipeline": cfg.name, "stream": stream.name, "started_at": started,
            "finished_at": datetime.now(timezone.utc).isoformat(), "status": status,
            "records": stats["records"], "requests": client.stats["requests"], "retries": client.stats["retries"],
            "columns_added": ",".join(stats["columns_added"]), "error": error,
        })
    log.info("%s.%s: %d records (%s), cursor=%s, +cols=%s", cfg.name, stream.name, stats["records"],
             stream.write_mode, max_cursor, stats["columns_added"] or "-")
    return {"stream": stream.name, "records": stats["records"], "cursor": max_cursor,
            "columns_added": stats["columns_added"], "run_id": run_id}
