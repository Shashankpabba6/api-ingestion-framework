"""Full pipeline against the mock API (in-process) into DuckDB, with chaos turned on."""
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

import mock_api.app as mock
from ingest.config import PipelineConfig, load
from ingest.destinations import DuckDBDestination
from ingest.runner import make_client, run_stream

CFG = Path(__file__).resolve().parent.parent / "pipelines" / "crm.yaml"


@pytest.fixture
def env(monkeypatch, tmp_path):
    monkeypatch.setenv("CRM_TOKEN", "dev-token")
    monkeypatch.setenv("CRM_BASE_URL", "http://testserver")
    monkeypatch.setattr(mock, "store", mock.Store(seed=5))
    monkeypatch.setattr(mock, "chaos_rng", mock.random.Random(9))
    monkeypatch.setattr(mock, "ERROR_RATE", 0.08)
    monkeypatch.setattr(mock, "THROTTLE_RATE", 0.08)
    cfg = load(CFG)
    dest = DuckDBDestination(str(tmp_path / "wh.duckdb"), cfg.destination.schema_)
    dest.setup()
    transport = TestClient(mock.app)._transport
    return cfg, dest, transport


def run_all(cfg, dest, transport):
    client = make_client(cfg, transport=transport, sleep=lambda s: None)
    return {s.name: run_stream(cfg, s, dest, client) for s in cfg.streams}, client


def count(dest, table):
    return dest.fetchall(f"select count(*) from raw_crm.{table}")[0][0]


def test_initial_then_incremental(env):
    cfg, dest, transport = env
    first, client = run_all(cfg, dest, transport)
    assert client.stats["retries"] > 0          # chaos actually happened and was survived
    assert count(dest, "contacts") == 1200
    assert count(dest, "deals") == 430
    assert count(dest, "events") == 900
    cols = dest.columns("contacts")
    assert cols["address__city"] == "VARCHAR" and "lifecycle_stage" not in cols
    assert dest.columns("deals")["amount"] == "DOUBLE"     # ints and floats mixed -> widened

    mock.store.tick()
    second, _ = run_all(cfg, dest, transport)
    assert count(dest, "contacts") == 1240                  # merged, not duplicated
    assert second["contacts"]["records"] < 200              # only changed rows (+ lookback margin) re-read
    assert "lifecycle_stage" in second["contacts"]["columns_added"]
    assert count(dest, "events") == 1050                    # appended exactly the new ones
    assert dest.fetchall("select count(*) - count(distinct event_id) from raw_crm.events")[0][0] == 0
    # the warehouse matches the source for an updated contact
    changed = next(c for c in mock.store.contacts.values() if "lifecycle_stage" in c and c["id"] <= 1200)
    got = dest.fetchall("select address__city, lifecycle_stage from raw_crm.contacts where id = ?", [changed["id"]])
    assert got == [(changed["address"]["city"], changed["lifecycle_stage"])]

    # nothing new -> nothing appended
    run_all(cfg, dest, transport)
    assert count(dest, "events") == 1050


def test_crash_mid_stream_resumes_without_duplicates(env, monkeypatch):
    cfg, dest, transport = env
    events = next(s for s in cfg.streams if s.name == "events")
    events.batch_size = 250

    class Flaky:
        """Dies hard (non-retryable) on the 3rd request, like the process getting killed."""
        def __init__(self, inner):
            self.inner, self.n = inner, 0

        def handle_request(self, request):
            self.n += 1
            if self.n == 3:
                raise KeyboardInterrupt("process killed")
            return self.inner.handle_request(request)

    monkeypatch.setattr(mock, "ERROR_RATE", 0.0)
    monkeypatch.setattr(mock, "THROTTLE_RATE", 0.0)
    client = make_client(cfg, transport=Flaky(transport), sleep=lambda s: None)
    with pytest.raises(KeyboardInterrupt):
        run_stream(cfg, events, dest, client)
    loaded = count(dest, "events")
    assert loaded == 500                                     # two committed batches
    assert dest.get_state("crm", "events") == mock.store.events[499]["occurred_at"]

    run_stream(cfg, events, dest, make_client(cfg, transport=transport, sleep=lambda s: None))
    assert count(dest, "events") == 900
    assert dest.fetchall("select count(*) - count(distinct event_id) from raw_crm.events")[0][0] == 0


def test_full_refresh_rebuilds(env):
    cfg, dest, transport = env
    run_all(cfg, dest, transport)
    contacts = next(s for s in cfg.streams if s.name == "contacts")
    run_stream(cfg, contacts, dest, make_client(cfg, transport=transport, sleep=lambda s: None), full_refresh=True)
    assert count(dest, "contacts") == 1200


def test_config_validation():
    import pydantic

    with pytest.raises(pydantic.ValidationError, match="duplicates them in append mode"):
        PipelineConfig.model_validate({
            "name": "x", "source": {"base_url": "http://a"},
            "streams": [{"name": "s", "path": "/s", "primary_key": ["id"], "write_mode": "append",
                         "incremental": {"cursor_field": "t", "param": "since", "lookback": "5m"}}],
        })
