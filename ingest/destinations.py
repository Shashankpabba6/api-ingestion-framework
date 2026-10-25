"""Warehouse writers. Data and the stream's state are committed in ONE transaction, so a
crash can never leave the state cursor ahead of the data (or behind it and duplicating appends)."""
from __future__ import annotations

import json
from abc import ABC, abstractmethod
from datetime import datetime, timezone
from pathlib import Path

from .schema import coerce

META_COLS = {"_loaded_at": "VARCHAR", "_run_id": "VARCHAR"}


def q(ident: str) -> str:
    return '"' + ident.replace('"', '""') + '"'


class Destination(ABC):
    ph = "?"  # parameter placeholder

    def __init__(self, schema: str):
        self.schema = schema

    # --- driver specifics -------------------------------------------------------------------
    @abstractmethod
    def execute(self, sql: str, params=None): ...
    @abstractmethod
    def executemany(self, sql: str, rows): ...
    @abstractmethod
    def fetchall(self, sql: str, params=None) -> list[tuple]: ...
    @abstractmethod
    def begin(self): ...
    @abstractmethod
    def commit(self): ...
    @abstractmethod
    def rollback(self): ...
    @abstractmethod
    def columns(self, table: str) -> dict[str, str]: ...
    @abstractmethod
    def alter_type_sql(self, table: str, col: str, new_type: str) -> str: ...

    def sql_type(self, t: str) -> str:
        return t

    # --- shared logic ---------------------------------------------------------------------
    def fq(self, table: str) -> str:
        return f"{q(self.schema)}.{q(table)}"

    def setup(self):
        self.execute(f"CREATE SCHEMA IF NOT EXISTS {q(self.schema)}")
        self.execute(f"""CREATE TABLE IF NOT EXISTS {self.fq('_ingest_state')} (
            pipeline VARCHAR, stream VARCHAR, cursor_value VARCHAR, updated_at VARCHAR,
            PRIMARY KEY (pipeline, stream))""")
        self.execute(f"""CREATE TABLE IF NOT EXISTS {self.fq('_ingest_runs')} (
            run_id VARCHAR, pipeline VARCHAR, stream VARCHAR, started_at VARCHAR, finished_at VARCHAR,
            status VARCHAR, records BIGINT, requests BIGINT, retries BIGINT, columns_added VARCHAR, error VARCHAR)""")
        self.commit()

    def get_state(self, pipeline: str, stream: str) -> str | None:
        rows = self.fetchall(f"SELECT cursor_value FROM {self.fq('_ingest_state')} WHERE pipeline = {self.ph} AND stream = {self.ph}",
                             [pipeline, stream])
        return rows[0][0] if rows else None

    def _set_state(self, pipeline: str, stream: str, cursor: str | None):
        # upsert, not delete+insert: DuckDB 1.x rejects re-inserting a key deleted in the same transaction
        self.execute(f"""INSERT INTO {self.fq('_ingest_state')} VALUES ({self.ph}, {self.ph}, {self.ph}, {self.ph})
                         ON CONFLICT (pipeline, stream) DO UPDATE SET cursor_value = excluded.cursor_value,
                                                                       updated_at = excluded.updated_at""",
                     [pipeline, stream, cursor, datetime.now(timezone.utc).isoformat()])

    def checkpoint(self, pipeline: str, stream: str, cursor: str | None):
        self.begin()
        self._set_state(pipeline, stream, cursor)
        self.commit()

    def reset_state(self, pipeline: str, stream: str):
        self.begin()
        self.execute(f"DELETE FROM {self.fq('_ingest_state')} WHERE pipeline = {self.ph} AND stream = {self.ph}", [pipeline, stream])
        self.commit()

    def ensure_table(self, table: str, schema: dict[str, str], pk: list[str]) -> list[str]:
        """Create or evolve the table. Returns the list of columns that were added."""
        from .schema import merge_schemas

        existing = self.columns(table)
        if not existing:
            cols = {**schema, **META_COLS}
            ddl = ", ".join(f"{q(c)} {self.sql_type(t)}" for c, t in cols.items())
            self.execute(f"CREATE TABLE {self.fq(table)} ({ddl})")
            return list(cols)
        _, added, widened = merge_schemas(existing, schema)
        for c in added:
            self.execute(f"ALTER TABLE {self.fq(table)} ADD COLUMN {q(c)} {self.sql_type(schema[c])}")
        for c, t in widened.items():
            self.execute(self.alter_type_sql(table, c, t))
        return added

    def write_batch(self, table: str, rows: list[dict], pk: list[str], mode: str, run_id: str,
                    pipeline: str, stream: str, cursor: str | None, checkpoint: bool):
        """Write one batch (+ optionally the new cursor) atomically."""
        from .schema import infer

        self.begin()
        try:
            added = self.ensure_table(table, infer(rows), pk)
            cols = self.columns(table)
            now = datetime.now(timezone.utc).isoformat()
            if mode == "merge":
                # last record wins inside a batch too
                dedup = {tuple(r.get(k) for k in pk): r for r in rows}
                rows = list(dedup.values())
                keys = [tuple(k) for k in dedup]
                cond = " AND ".join(f"{q(k)} = {self.ph}" for k in pk)
                self.executemany(f"DELETE FROM {self.fq(table)} WHERE {cond}", keys)
            names = list(cols)
            sql = f"INSERT INTO {self.fq(table)} ({', '.join(q(c) for c in names)}) VALUES ({', '.join([self.ph] * len(names))})"
            payload = [
                [coerce(r.get(c), cols[c]) if c not in META_COLS else (now if c == "_loaded_at" else run_id) for c in names]
                for r in rows
            ]
            self.executemany(sql, payload)
            if checkpoint:
                self._set_state(pipeline, stream, cursor)
            self.commit()
            return added
        except Exception:
            self.rollback()
            raise

    def swap_in(self, staging: str, target: str):
        """For write_mode=replace: data was loaded into `staging`; replace `target` atomically."""
        self.begin()
        self.execute(f"DROP TABLE IF EXISTS {self.fq(target)}")
        self.execute(f"ALTER TABLE {self.fq(staging)} RENAME TO {q(target)}")
        self.commit()

    def drop(self, table: str):
        self.begin()
        self.execute(f"DROP TABLE IF EXISTS {self.fq(table)}")
        self.commit()

    def log_run(self, row: dict):
        self.begin()
        cols = list(row)
        self.execute(f"INSERT INTO {self.fq('_ingest_runs')} ({', '.join(cols)}) VALUES ({', '.join([self.ph] * len(cols))})",
                     [json.dumps(v) if isinstance(v, (list, dict)) else v for v in row.values()])
        self.commit()


class DuckDBDestination(Destination):
    def __init__(self, path: str, schema: str = "raw"):
        import duckdb

        super().__init__(schema)
        if path != ":memory:":
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.con = duckdb.connect(path)
        self._in_tx = False

    def execute(self, sql, params=None):
        self.con.execute(sql, params or [])

    def executemany(self, sql, rows):
        if rows:
            self.con.executemany(sql, rows)

    def fetchall(self, sql, params=None):
        return self.con.execute(sql, params or []).fetchall()

    def begin(self):
        if not self._in_tx:
            self.con.execute("BEGIN TRANSACTION")
            self._in_tx = True

    def commit(self):
        if self._in_tx:
            self.con.execute("COMMIT")
            self._in_tx = False

    def rollback(self):
        if self._in_tx:
            self.con.execute("ROLLBACK")
            self._in_tx = False

    def columns(self, table):
        rows = self.fetchall("SELECT column_name, data_type FROM information_schema.columns "
                             "WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position", [self.schema, table])
        return {c: t.upper() for c, t in rows}

    def alter_type_sql(self, table, col, new_type):
        return f"ALTER TABLE {self.fq(table)} ALTER COLUMN {q(col)} TYPE {new_type}"


class PostgresDestination(Destination):
    ph = "%s"
    PG_TYPES = {"BIGINT": "bigint", "DOUBLE": "double precision", "VARCHAR": "text", "BOOLEAN": "boolean"}
    FROM_PG = {"bigint": "BIGINT", "double precision": "DOUBLE", "text": "VARCHAR", "character varying": "VARCHAR",
               "boolean": "BOOLEAN"}

    def __init__(self, dsn: str, schema: str = "raw"):
        import psycopg

        super().__init__(schema)
        self.conn = psycopg.connect(dsn, autocommit=False)

    def sql_type(self, t):
        return self.PG_TYPES[t]

    def execute(self, sql, params=None):
        with self.conn.cursor() as cur:
            cur.execute(sql, params)

    def executemany(self, sql, rows):
        if rows:
            with self.conn.cursor() as cur:
                cur.executemany(sql, rows)

    def fetchall(self, sql, params=None):
        with self.conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall()

    def begin(self):
        pass  # psycopg opens a transaction implicitly

    def commit(self):
        self.conn.commit()

    def rollback(self):
        self.conn.rollback()

    def columns(self, table):
        rows = self.fetchall("SELECT column_name, data_type FROM information_schema.columns "
                             "WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position", [self.schema, table])
        return {c: self.FROM_PG.get(t, "VARCHAR") for c, t in rows}

    def alter_type_sql(self, table, col, new_type):
        t = self.PG_TYPES[new_type]
        return f'ALTER TABLE {self.fq(table)} ALTER COLUMN {q(col)} TYPE {t} USING {q(col)}::{t}'
