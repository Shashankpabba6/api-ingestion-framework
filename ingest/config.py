from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, Field, model_validator


class Pagination(BaseModel):
    type: Literal["none", "page", "offset", "cursor", "link_header"] = "none"
    page_param: str = "page"
    size_param: str = "per_page"
    page_size: int = 100
    start_page: int = 1
    offset_param: str = "offset"
    limit_param: str = "limit"
    cursor_param: str = "cursor"
    next_cursor_path: str = "next_cursor"     # dotted path in the response body


class Incremental(BaseModel):
    cursor_field: str                         # field in each record, e.g. updated_at
    param: str                                # query param the API filters on, e.g. updated_since
    initial_value: str | None = None
    lookback: str | None = None               # "10m" / "2h" / "1d": re-read a margin to catch late writes
    sorted: bool = False                      # API returns records ascending by cursor -> safe to checkpoint per batch


class Stream(BaseModel):
    name: str
    path: str
    records_path: str = "data"                # dotted path to the list of records ("" = body is the list)
    primary_key: list[str]
    params: dict[str, str | int] = Field(default_factory=dict)
    pagination: Pagination = Pagination()
    incremental: Incremental | None = None
    write_mode: Literal["merge", "append", "replace"] = "merge"
    batch_size: int = 500

    @model_validator(mode="after")
    def _check(self):
        if self.write_mode == "append" and self.incremental and self.incremental.lookback:
            raise ValueError(f"{self.name}: lookback re-reads rows, which duplicates them in append mode; use merge")
        if self.write_mode == "replace" and self.incremental:
            raise ValueError(f"{self.name}: replace mode reloads everything, incremental makes no sense")
        return self


class Auth(BaseModel):
    type: Literal["none", "bearer", "api_key"] = "none"
    token_env: str | None = None
    header: str = "X-API-Key"


class Source(BaseModel):
    base_url: str
    auth: Auth = Auth()
    timeout_s: float = 15
    max_retries: int = 5
    requests_per_second: float = 10


class Destination(BaseModel):
    type: Literal["duckdb", "postgres"] = "duckdb"
    path: str = "data/warehouse.duckdb"       # duckdb
    dsn_env: str = "WAREHOUSE_DSN"            # postgres
    schema_: str = Field("raw", alias="schema")


class PipelineConfig(BaseModel):
    name: str
    source: Source
    destination: Destination = Destination()
    streams: list[Stream]

    @model_validator(mode="after")
    def _unique_streams(self):
        names = [s.name for s in self.streams]
        if len(names) != len(set(names)):
            raise ValueError("stream names must be unique")
        return self


_ENV = re.compile(r"\$\{([A-Z0-9_]+)(?::-([^}]*))?\}")


def _expand_env(text: str) -> str:
    """${VAR} / ${VAR:-default} substitution so configs can be shared across environments."""
    return _ENV.sub(lambda m: os.environ.get(m.group(1), m.group(2) or ""), text)


def load(path: str | Path) -> PipelineConfig:
    raw = yaml.safe_load(_expand_env(Path(path).read_text()))
    return PipelineConfig.model_validate(raw)
