from __future__ import annotations

import json
from typing import Dict, Iterable, Iterator, List, NamedTuple, Protocol, Tuple, Union, runtime_checkable

from build_feishu_payloads import Body, Card, Header, Payload, TextElement


JsonValue = Union[str, int, float, bool, None, List["JsonValue"], Dict[str, "JsonValue"]]


class CurlReceipt(NamedTuple):
    args: List[str]
    mode: str
    config: str
    parent: str


class _JsonLoader(Protocol):
    def __call__(self, s: str) -> object:
        ...


@runtime_checkable
class _JsonArray(Protocol):
    def __iter__(self) -> Iterator[object]:
        ...


@runtime_checkable
class _JsonObject(Protocol):
    def items(self) -> Iterable[Tuple[object, object]]:
        ...


_JSON_LOADS: _JsonLoader = json.loads


def parse_feishu_payload(payload_bytes: bytes) -> Payload:
    raw_value: object = _JSON_LOADS(payload_bytes.decode("utf-8"))
    return _parse_payload(_normalize_json(raw_value))


def parse_curl_receipt(payload_bytes: bytes) -> CurlReceipt:
    raw_value: object = _JSON_LOADS(payload_bytes.decode("utf-8"))
    fields = _mapping(_normalize_json(raw_value))
    if set(fields) != {"args", "mode", "config", "parent"}:
        raise AssertionError(fields)
    return CurlReceipt(
        [_string(value) for value in _list(fields["args"])],
        _string(fields["mode"]),
        _string(fields["config"]),
        _string(fields["parent"]),
    )


def _normalize_json(value: object) -> JsonValue:
    if value is None:
        return None
    if isinstance(value, (bool, str, int, float)):
        return value
    if _is_list(value):
        if not isinstance(value, _JsonArray):
            raise AssertionError(value)
        normalized_values: List[JsonValue] = []
        for item in value:
            normalized_values.append(_normalize_json(item))
        return normalized_values
    if _is_dict(value):
        if not isinstance(value, _JsonObject):
            raise AssertionError(value)
        normalized_fields: Dict[str, JsonValue] = {}
        for key, item in value.items():
            if not isinstance(key, str):
                raise AssertionError(value)
            normalized_fields[key] = _normalize_json(item)
        return normalized_fields
    raise AssertionError(value)


def _is_list(value: object) -> bool:
    return isinstance(value, list)


def _is_dict(value: object) -> bool:
    return isinstance(value, dict)


def _parse_payload(value: JsonValue) -> Payload:
    fields = _mapping(value)
    if set(fields) != {"msg_type", "card"}:
        raise AssertionError(fields)
    msg_type = _string(fields["msg_type"])
    if msg_type != "interactive":
        raise AssertionError(fields)
    return {"msg_type": msg_type, "card": _parse_card(fields["card"])}


def _parse_card(value: JsonValue) -> Card:
    fields = _mapping(value)
    if set(fields) != {"schema", "header", "body"}:
        raise AssertionError(fields)
    schema = _string(fields["schema"])
    if schema != "2.0":
        raise AssertionError(fields)
    return {"schema": schema, "header": _parse_header(fields["header"]), "body": _parse_body(fields["body"])}


def _parse_header(value: JsonValue) -> Header:
    fields = _mapping(value)
    if set(fields) != {"title"}:
        raise AssertionError(fields)
    title = _parse_text_element(fields["title"])
    if title["tag"] != "plain_text":
        raise AssertionError(fields)
    return {"title": title}


def _parse_body(value: JsonValue) -> Body:
    fields = _mapping(value)
    if set(fields) != {"elements"}:
        raise AssertionError(fields)
    values = _list(fields["elements"])
    if len(values) != 1:
        raise AssertionError(fields)
    element = _parse_text_element(values[0])
    if element["tag"] != "markdown":
        raise AssertionError(fields)
    return {"elements": [element]}


def _parse_text_element(value: JsonValue) -> TextElement:
    fields = _mapping(value)
    if set(fields) != {"tag", "content"}:
        raise AssertionError(fields)
    return {"tag": _string(fields["tag"]), "content": _string(fields["content"])}


def _mapping(value: JsonValue) -> Dict[str, JsonValue]:
    if isinstance(value, dict):
        return value
    raise AssertionError(value)


def _list(value: JsonValue) -> List[JsonValue]:
    if isinstance(value, list):
        return value
    raise AssertionError(value)


def _string(value: JsonValue) -> str:
    if isinstance(value, str):
        return value
    raise AssertionError(value)
