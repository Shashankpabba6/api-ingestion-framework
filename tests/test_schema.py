from ingest.schema import coerce, flatten, infer, merge_schemas, normalize, widen


def test_normalize():
    assert normalize("firstName") == "first_name"
    assert normalize("Created At") == "created_at"
    assert normalize("2fa-enabled") == "_2fa_enabled"


def test_flatten_nested_and_lists():
    row = flatten({"id": 1, "address": {"city": "Pune", "geo": {"lat": 18.5}}, "tags": ["b", "a"]})
    assert row == {"id": 1, "address__city": "Pune", "address__geo__lat": 18.5, "tags": '["b","a"]'}


def test_widening_rules():
    assert widen("BIGINT", "DOUBLE") == "DOUBLE"
    assert widen("DOUBLE", "BIGINT") == "DOUBLE"
    assert widen("BIGINT", "VARCHAR") == "VARCHAR"
    assert widen("BOOLEAN", "BIGINT") == "VARCHAR"
    assert widen(None, "BIGINT") == "BIGINT"


def test_infer_and_merge():
    s = infer([{"a": 1, "b": None}, {"a": 2.5, "c": True}])
    assert s == {"a": "DOUBLE", "b": "VARCHAR", "c": "BOOLEAN"}
    final, added, widened = merge_schemas({"a": "BIGINT", "b": "VARCHAR"}, {"a": "DOUBLE", "d": "BIGINT"})
    assert added == ["d"] and widened == {"a": "DOUBLE"} and final["a"] == "DOUBLE"
    # never narrows
    _, _, widened = merge_schemas({"a": "VARCHAR"}, {"a": "BIGINT"})
    assert widened == {}


def test_coerce():
    assert coerce(3, "DOUBLE") == 3.0 and isinstance(coerce(3, "DOUBLE"), float)
    assert coerce(True, "VARCHAR") == "true"
    assert coerce(None, "BIGINT") is None
