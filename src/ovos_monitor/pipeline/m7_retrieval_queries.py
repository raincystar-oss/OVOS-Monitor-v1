from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable

import yaml


DEFAULT_RETRIEVAL_QUERY_CONFIG = Path("config/m7_v2_retrieval_queries.yaml")


@dataclass(frozen=True)
class RetrievalQuery:
    id: str
    text: str


@dataclass(frozen=True)
class RetrievalQuerySpec:
    name: str
    queries: tuple[RetrievalQuery, ...]
    mode: str | None = None
    target_categories: tuple[str, ...] = ()
    negative_contexts: tuple[str, ...] = ()
    enum_values: tuple[dict[str, str], ...] = ()


@dataclass(frozen=True)
class RetrievalQueryConfig:
    version: str
    card_fields: dict[str, RetrievalQuerySpec] = field(default_factory=dict)
    answer_topics: dict[str, RetrievalQuerySpec] = field(default_factory=dict)

    def iter_card_queries(self, field_name: str) -> Iterable[RetrievalQuery]:
        return self.card_fields[field_name].queries

    def iter_answer_queries(self, topic_name: str) -> Iterable[RetrievalQuery]:
        return self.answer_topics[topic_name].queries


def load_retrieval_query_config(path: str | Path | None = None) -> RetrievalQueryConfig:
    config_path = Path(path) if path is not None else DEFAULT_RETRIEVAL_QUERY_CONFIG
    with config_path.open("r", encoding="utf-8") as fh:
        payload = yaml.safe_load(fh) or {}
    if not isinstance(payload, dict):
        raise ValueError(f"M7 retrieval query config must be a map: {config_path}")

    version = _require_text(payload.get("version"), "version")
    card_fields = _parse_spec_map(payload.get("card_fields"), section_name="card_fields")
    answer_topics = _parse_spec_map(payload.get("answer_topics"), section_name="answer_topics")
    if not card_fields:
        raise ValueError("M7 retrieval query config has no card_fields")
    if not answer_topics:
        raise ValueError("M7 retrieval query config has no answer_topics")
    return RetrievalQueryConfig(version=version, card_fields=card_fields, answer_topics=answer_topics)


def _parse_spec_map(raw: Any, *, section_name: str) -> dict[str, RetrievalQuerySpec]:
    if not isinstance(raw, dict):
        raise ValueError(f"M7 retrieval query config section must be a map: {section_name}")
    result: dict[str, RetrievalQuerySpec] = {}
    for name, spec_payload in raw.items():
        if not isinstance(name, str) or not name.strip():
            raise ValueError(f"M7 retrieval query config has invalid key in {section_name}")
        if not isinstance(spec_payload, dict):
            raise ValueError(f"M7 retrieval query spec must be a map: {section_name}.{name}")
        result[name] = _parse_spec(name, spec_payload, section_name=section_name)
    return result


def _parse_spec(name: str, payload: dict[str, Any], *, section_name: str) -> RetrievalQuerySpec:
    return RetrievalQuerySpec(
        name=name,
        mode=_optional_text(payload.get("mode")),
        queries=tuple(_parse_queries(payload.get("queries"), spec_path=f"{section_name}.{name}")),
        target_categories=tuple(_parse_string_list(payload.get("target_categories"))),
        negative_contexts=tuple(_parse_string_list(payload.get("negative_contexts"))),
        enum_values=tuple(_parse_enum_values(payload.get("enum_values"), spec_path=f"{section_name}.{name}")),
    )


def _parse_queries(raw: Any, *, spec_path: str) -> list[RetrievalQuery]:
    if not isinstance(raw, list) or not raw:
        raise ValueError(f"M7 retrieval query spec must contain a non-empty queries list: {spec_path}")
    result: list[RetrievalQuery] = []
    seen_ids: set[str] = set()
    for index, item in enumerate(raw, start=1):
        if isinstance(item, str):
            query_id = f"{spec_path.replace('.', '_')}_{index}"
            text = item
        elif isinstance(item, dict):
            query_id = _optional_text(item.get("id")) or f"{spec_path.replace('.', '_')}_{index}"
            text = _require_text(item.get("text"), f"{spec_path}.queries[{index}].text")
        else:
            raise ValueError(f"M7 retrieval query must be a string or map: {spec_path}.queries[{index}]")
        query_id = query_id.strip()
        text = " ".join(text.strip().split())
        if not text:
            raise ValueError(f"M7 retrieval query text is empty: {spec_path}.queries[{index}]")
        if query_id in seen_ids:
            raise ValueError(f"M7 retrieval query id is duplicated: {spec_path}.{query_id}")
        seen_ids.add(query_id)
        result.append(RetrievalQuery(id=query_id, text=text))
    return result


def _parse_string_list(raw: Any) -> list[str]:
    if raw is None:
        return []
    if not isinstance(raw, list):
        raise ValueError("Expected a list of strings")
    result: list[str] = []
    for item in raw:
        text = _optional_text(item)
        if text:
            result.append(text)
    return result


def _parse_enum_values(raw: Any, *, spec_path: str) -> list[dict[str, str]]:
    if raw is None:
        return []
    if not isinstance(raw, list):
        raise ValueError(f"M7 retrieval enum_values must be a list: {spec_path}")
    result: list[dict[str, str]] = []
    for index, item in enumerate(raw, start=1):
        if not isinstance(item, dict):
            raise ValueError(f"M7 retrieval enum value must be a map: {spec_path}.enum_values[{index}]")
        value = _require_text(item.get("value"), f"{spec_path}.enum_values[{index}].value")
        ru = _optional_text(item.get("ru")) or ""
        result.append({"value": value, "ru": ru})
    return result


def _require_text(value: Any, field_name: str) -> str:
    text = _optional_text(value)
    if text is None:
        raise ValueError(f"M7 retrieval query config field is required: {field_name}")
    return text


def _optional_text(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    text = value.strip()
    return text or None
