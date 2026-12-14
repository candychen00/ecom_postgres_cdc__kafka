"""Pure unit tests for src/kfk/helper_fn/msg_de_serialize.py (no Kafka needed)."""

import json

import pytest

from src.kfk.helper_fn.msg_de_serialize import decode_msg_to_dict, encode_msg_from_dict


# ---------- encode_msg_from_dict ----------

def test_encode_returns_bytes():
    assert isinstance(encode_msg_from_dict({"a": 1}), bytes)


def test_encode_produces_valid_json():
    msg = {"user_id": 1, "name": "alice", "active": True, "score": None}
    assert json.loads(encode_msg_from_dict(msg)) == msg


def test_encode_empty_dict():
    assert encode_msg_from_dict({}) == b"{}"


def test_encode_non_ascii_is_escaped():
    # json.dumps defaults to ensure_ascii=True, so output is pure ASCII
    out = encode_msg_from_dict({"name": "陳"})
    assert out == b'{"name": "\\u9673"}'
    out.decode("ascii")  # must not raise


def test_encode_non_serializable_raises():
    with pytest.raises(TypeError):
        encode_msg_from_dict({"s": {1, 2}})


# ---------- decode_msg_to_dict ----------

def test_decode_simple():
    assert decode_msg_to_dict(b'{"a": 1, "b": "x"}') == {"a": 1, "b": "x"}


def test_decode_nested_debezium_like_payload():
    raw = (
        b'{"before": null, "after": {"id": 7, "email": "a@b.c"},'
        b' "op": "c", "ts_ms": 1700000000000}'
    )
    assert decode_msg_to_dict(raw) == {
        "before": None,
        "after": {"id": 7, "email": "a@b.c"},
        "op": "c",
        "ts_ms": 1700000000000,
    }


def test_decode_utf8_bytes():
    assert decode_msg_to_dict('{"name": "陳"}'.encode("utf-8")) == {"name": "陳"}


def test_decode_invalid_json_raises():
    with pytest.raises(json.JSONDecodeError):
        decode_msg_to_dict(b"not json")


def test_decode_invalid_utf8_raises():
    with pytest.raises(UnicodeDecodeError):
        decode_msg_to_dict(b"\xff\xfe")


def test_decode_none_raises():
    # Kafka tombstone messages have value=None
    with pytest.raises(AttributeError):
        decode_msg_to_dict(None)


# ---------- round trip ----------

@pytest.mark.parametrize(
    "msg",
    [
        {},
        {"a": 1},
        {"nested": {"list": [1, 2, {"x": None}]}, "f": 1.5, "b": False},
        {"name": "陳", "emoji": "🚀"},
    ],
)
def test_round_trip(msg):
    assert decode_msg_to_dict(encode_msg_from_dict(msg)) == msg
