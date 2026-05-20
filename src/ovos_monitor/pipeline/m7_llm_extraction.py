from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Any, Callable

import requests

from ovos_monitor.core.config import AppConfig
from ovos_monitor.pipeline.m7_retrieval import RetrievalCandidate, candidate_preview


@dataclass
class LlmExtractionResult:
    request_hash: str
    field_or_topic: str
    cache_scope: str
    response_status: str
    response_json: dict[str, Any] | None
    error_message: str | None = None
    empty_diagnostic: str | None = None
    from_cache: bool = False


ModelCaller = Callable[[AppConfig, list[dict[str, str]], int], str]


@dataclass
class LlmWarmupResult:
    ok: bool
    status: str
    error_message: str | None = None


def cfg_for_extraction_scope(cfg: AppConfig, cache_scope: str) -> AppConfig:
    output_tokens = effective_output_tokens(cfg, cache_scope)
    if output_tokens == cfg.m7_llm_extraction.max_output_tokens:
        return cfg
    return replace(
        cfg,
        m7_llm_extraction=replace(
            cfg.m7_llm_extraction,
            max_output_tokens=output_tokens,
        ),
    )


def effective_output_tokens(cfg: AppConfig, cache_scope: str) -> int:
    if cache_scope == "answer_topic":
        scoped_value = cfg.m7_llm_extraction.answer_max_output_tokens
    elif cache_scope == "card_field":
        scoped_value = cfg.m7_llm_extraction.card_max_output_tokens
    else:
        scoped_value = cfg.m7_llm_extraction.max_output_tokens
    if scoped_value and int(scoped_value) > 0:
        return int(scoped_value)
    return max(1, int(cfg.m7_llm_extraction.max_output_tokens))


def warmup_llm_extraction(cfg: AppConfig, model_caller: ModelCaller | None = None) -> LlmWarmupResult:
    if not cfg.m7_llm_extraction.enabled:
        return LlmWarmupResult(ok=True, status="disabled")
    if not cfg.m7_llm_extraction.warmup_enabled:
        return LlmWarmupResult(ok=True, status="skipped")
    if cfg.m7_llm_extraction.provider.strip().lower() != "ollama":
        return LlmWarmupResult(ok=True, status="skipped_non_ollama")
    scoped_cfg = cfg_for_extraction_scope(cfg, "card_field")
    messages = [
        {"role": "system", "content": "Return only valid JSON."},
        {"role": "user", "content": 'Return exactly this JSON object: {"ok": true}'},
    ]
    caller = model_caller or call_configured_model
    try:
        raw_response = caller(scoped_cfg, messages, max(1, int(scoped_cfg.m7_llm_extraction.warmup_timeout_sec)))
        payload = parse_json_response(raw_response)
        if payload.get("ok") is not True:
            return LlmWarmupResult(
                ok=False,
                status="invalid",
                error_message="warmup_invalid_json_payload",
            )
    except Exception as exc:
        return LlmWarmupResult(ok=False, status="error", error_message=classify_llm_exception(exc))
    return LlmWarmupResult(ok=True, status="ok")


def extract_with_llm(
    conn: sqlite3.Connection,
    cfg: AppConfig,
    *,
    announcement_id: int,
    cache_scope: str,
    field_or_topic: str,
    candidates: list[RetrievalCandidate],
    cache_only: bool = False,
    model_caller: ModelCaller | None = None,
) -> LlmExtractionResult:
    scoped_cfg = cfg_for_extraction_scope(cfg, cache_scope)
    request_json = build_extraction_request(
        announcement_id=announcement_id,
        cache_scope=cache_scope,
        field_or_topic=field_or_topic,
        candidates=candidates,
        prompt_version=scoped_cfg.m7_llm_extraction.prompt_version,
        provider=scoped_cfg.m7_llm_extraction.provider,
        model=scoped_cfg.m7_llm_extraction.model,
        max_output_tokens=scoped_cfg.m7_llm_extraction.max_output_tokens,
        context_tokens=scoped_cfg.m7_llm_extraction.context_tokens,
    )
    request_hash = hash_request(request_json)
    cached = load_cached_extraction(conn, request_hash)
    if cached is not None:
        return cached

    if cache_only:
        result = LlmExtractionResult(
            request_hash=request_hash,
            field_or_topic=field_or_topic,
            cache_scope=cache_scope,
            response_status="cache_miss",
            response_json=None,
            error_message="cache_only requested and no cached response was found",
            empty_diagnostic=classify_empty_response(candidates),
        )
        return result

    if not scoped_cfg.m7_llm_extraction.enabled:
        result = LlmExtractionResult(
            request_hash=request_hash,
            field_or_topic=field_or_topic,
            cache_scope=cache_scope,
            response_status="disabled",
            response_json=None,
            error_message="m7_llm_extraction.enabled is false",
            empty_diagnostic=classify_empty_response(candidates),
        )
        return result

    messages = build_prompt_messages(request_json)
    caller = model_caller or call_configured_model
    attempts = max(1, int(scoped_cfg.m7_llm_extraction.max_retries) + 1)
    last_error: str | None = None
    for attempt in range(attempts):
        try:
            attempt_messages = build_retry_messages(messages, last_error, field_or_topic) if attempt > 0 else messages
            raw_response = caller(scoped_cfg, attempt_messages, int(scoped_cfg.m7_llm_extraction.timeout_sec))
            parsed = parse_json_response(raw_response)
            validation_error = validate_basic_llm_response(parsed, field_or_topic, candidates, cache_scope=cache_scope)
            if validation_error:
                last_error = classify_llm_error_message(validation_error, stage="response_validation")
                if attempt + 1 < attempts:
                    continue
                result = LlmExtractionResult(
                    request_hash=request_hash,
                    field_or_topic=field_or_topic,
                    cache_scope=cache_scope,
                    response_status="invalid",
                    response_json=parsed,
                    error_message=last_error,
                    empty_diagnostic=classify_empty_response(candidates, parsed),
                )
                save_extraction_cache(conn, scoped_cfg, announcement_id, request_hash, request_json, result)
                return result
            result = LlmExtractionResult(
                request_hash=request_hash,
                field_or_topic=field_or_topic,
                cache_scope=cache_scope,
                response_status="ok",
                response_json=parsed,
                empty_diagnostic=classify_empty_response(candidates, parsed),
            )
            save_extraction_cache(conn, scoped_cfg, announcement_id, request_hash, request_json, result)
            return result
        except Exception as exc:
            last_error = classify_llm_exception(exc)
            if attempt + 1 < attempts:
                continue

    result = LlmExtractionResult(
        request_hash=request_hash,
        field_or_topic=field_or_topic,
        cache_scope=cache_scope,
        response_status="error",
        response_json=None,
        error_message=last_error or "unknown LLM extraction error",
        empty_diagnostic=classify_empty_response(candidates),
    )
    save_extraction_cache(conn, scoped_cfg, announcement_id, request_hash, request_json, result)
    return result


def build_extraction_request(
    *,
    announcement_id: int,
    cache_scope: str,
    field_or_topic: str,
    candidates: list[RetrievalCandidate],
    prompt_version: str,
    provider: str,
    model: str,
    max_output_tokens: int | None = None,
    context_tokens: int | None = None,
) -> dict[str, Any]:
    candidate_pack = build_candidate_pack(
        cache_scope=cache_scope,
        field_or_topic=field_or_topic,
        candidates=candidates,
    )
    return {
        "prompt_version": prompt_version,
        "provider": provider,
        "model": model,
        "announcement_id": int(announcement_id),
        "cache_scope": cache_scope,
        "field_or_topic": field_or_topic,
        "llm_options": {
            "max_output_tokens": max_output_tokens,
            "context_tokens": context_tokens,
        },
        "candidate_pack": candidate_pack,
        "candidate_chunks": [
            {
                "source_id": candidate.source_id,
                "context_source_ids": candidate.context_source_ids or [candidate.source_id],
                "score": candidate.score,
                "score_details": candidate.score_details,
                "document_type": candidate.document_type,
                "document_role_rank": candidate.document_role_rank,
                "section_path": candidate.section_path,
                "chunk_kind": candidate.chunk_kind,
                "extraction_source": candidate.extraction_source,
                "retrieval_scope": candidate.retrieval_scope,
                "table_role": candidate.table_role,
                "chunking_profile": candidate.chunking_profile,
                "topic_hint": candidate.topic_hint,
                "text": candidate.text,
            }
            for candidate in candidates
        ],
    }


def build_candidate_pack(
    *,
    cache_scope: str,
    field_or_topic: str,
    candidates: list[RetrievalCandidate],
) -> dict[str, Any]:
    groups: dict[str, list[dict[str, Any]]] = {
        "title_candidates": [],
        "customer_candidates": [],
        "location_candidates": [],
        "purpose_candidates": [],
        "technology_candidates": [],
        "capacity_candidates": [],
        "table_candidates": [],
        "other_candidates": [],
    }
    for rank, candidate in enumerate(candidates, start=1):
        item = candidate_pack_item(candidate, rank=rank)
        group_name = candidate_pack_group(field_or_topic, candidate)
        groups.setdefault(group_name, []).append(item)
        if candidate.chunk_kind == "table" and group_name != "table_candidates":
            groups["table_candidates"].append(item)
    return {
        "cache_scope": cache_scope,
        "field_or_topic": field_or_topic,
        "groups": {name: items for name, items in groups.items() if items},
    }


def candidate_pack_item(candidate: RetrievalCandidate, *, rank: int) -> dict[str, Any]:
    return {
        "rank": rank,
        "source_id": candidate.source_id,
        "context_source_ids": candidate.context_source_ids or [candidate.source_id],
        "query_id": candidate.score_details.get("query_id"),
        "query_text": candidate.score_details.get("query_text"),
        "source_category": source_category_for_candidate(candidate),
        "document_type": candidate.document_type,
        "document_role_rank": candidate.document_role_rank,
        "document_set_type": candidate.document_set_type,
        "section_path": candidate.section_path,
        "chunk_kind": candidate.chunk_kind,
        "extraction_source": candidate.extraction_source,
        "retrieval_scope": candidate.retrieval_scope,
        "table_role": candidate.table_role,
        "chunking_profile": candidate.chunking_profile,
        "topic_hint": candidate.topic_hint,
        "score": candidate.score,
        "vector_score": candidate.score_details.get("vector_score"),
        "rerank_score": candidate.score_details.get("rerank_score"),
        "text": candidate.text,
    }


def candidate_pack_group(field_or_topic: str, candidate: RetrievalCandidate) -> str:
    category = source_category_for_candidate(candidate)
    if category == "title_page":
        return "title_candidates"
    if category == "customer_section" or field_or_topic == "customer":
        return "customer_candidates"
    if category == "location_section" or field_or_topic in {"port", "object_location"}:
        return "location_candidates"
    if field_or_topic in {"object_type", "work_type", "project_composition"}:
        return "purpose_candidates"
    if field_or_topic in {
        "technology",
        "berths",
        "warehouses",
        "rail",
        "conveyor",
        "equipment",
        "vessels",
        "existing_infrastructure",
        "service_activity",
        "dredging",
    }:
        return "technology_candidates"
    if category == "capacity_or_cargo_section" or field_or_topic in {"cargo_type", "total_capacity", "cargo_capacities"}:
        return "capacity_candidates"
    if candidate.chunk_kind == "table":
        return "table_candidates"
    return "other_candidates"


def source_category_for_candidate(candidate: RetrievalCandidate) -> str:
    chunk_kind = (candidate.chunk_kind or "").lower()
    topic_hint = (candidate.topic_hint or "").lower()
    section_path = (candidate.section_path or "").lower().replace("ё", "е")
    text_head = (candidate.text or "")[:500].lower().replace("ё", "е")
    haystack = f"{section_path}\n{text_head}"
    if chunk_kind == "title_page":
        return "title_page"
    if chunk_kind == "toc":
        return "toc"
    if chunk_kind == "table":
        if topic_hint in {"capacity", "cargo"}:
            return "capacity_table"
        return "table"
    if topic_hint == "customer" or "сведения о заказчике" in haystack or "заказчик" in haystack[:200]:
        return "customer_section"
    if topic_hint == "object_location" or "место реализации" in haystack or "местоположение" in haystack or "расположен" in haystack:
        return "location_section"
    if topic_hint in {"capacity", "cargo"} or "проектная мощность" in haystack or "грузооборот" in haystack or "номенклатура грузов" in haystack:
        return "capacity_or_cargo_section"
    if topic_hint in {
        "project_composition",
        "technology",
        "berths",
        "warehouses",
        "rail",
        "conveyor",
        "equipment",
        "vessels",
        "dredging",
    }:
        return "technical_section"
    if topic_hint == "environmental_context":
        return "environmental_context"
    return "text_block"


def build_prompt_messages(request_json: dict[str, Any]) -> list[dict[str, str]]:
    field = request_json["field_or_topic"]
    cache_scope = request_json.get("cache_scope") or ""
    chunk_text = render_candidate_pack_for_prompt(request_json)
    system = (
        "Ты извлекаешь факты из проектной документации ОВОС. "
        "Не придумывай данные. Используй только переданные фрагменты. "
        "Ответь строго валидным JSON."
    )
    if cache_scope == "answer_topic":
        user = build_answer_topic_prompt(field, chunk_text)
    else:
        user = build_card_field_prompt(field, chunk_text)
    return [{"role": "system", "content": system}, {"role": "user", "content": user}]


def render_candidate_pack_for_prompt(request_json: dict[str, Any]) -> str:
    pack = request_json.get("candidate_pack")
    if isinstance(pack, dict) and isinstance(pack.get("groups"), dict):
        parts: list[str] = []
        for group_name, items in pack["groups"].items():
            if not isinstance(items, list) or not items:
                continue
            parts.append(f"candidate_group: {group_name}")
            for item in items:
                if not isinstance(item, dict):
                    continue
                parts.append(
                    "\n".join(
                        [
                            (
                                f"source_id: {item.get('source_id')} "
                                f"rank: {item.get('rank')} "
                                f"score: {item.get('score')} "
                                f"vector_score: {item.get('vector_score')} "
                                f"rerank_score: {item.get('rerank_score')}"
                            ),
                            f"query_id: {item.get('query_id')}",
                            f"query_text: {item.get('query_text')}",
                            f"source_category: {item.get('source_category')}",
                            f"document_type: {item.get('document_type')} document_role_rank: {item.get('document_role_rank')}",
                            f"section_path: {item.get('section_path')}",
                            f"chunk_kind: {item.get('chunk_kind')} topic_hint: {item.get('topic_hint')}",
                            f"text:\n{item.get('text') or ''}",
                        ]
                    )
                )
        return "\n\n".join(parts)

    chunks = request_json["candidate_chunks"]
    return "\n\n".join(
        f"source_id: {chunk['source_id']}\ntext:\n{chunk['text']}"
        for chunk in chunks
    )


CARD_FIELD_INSTRUCTIONS = {
    "project_name": (
        "Извлеки полное наименование проекта/объекта. Обычно оно находится на титульном листе "
        "или рядом с фразами 'наименование планируемой деятельности', 'проектная документация'."
    ),
    "customer": (
        "Извлеки только заказчика/застройщика/инициатора проекта. "
        "Не возвращай проектировщика, разработчика ОВОС, подрядчика, адреса, телефоны и ФИО руководителей. "
        "Если рядом есть 'Застройщик (технический заказчик)' и отдельная строка 'Заказчик', приоритет имеет "
        "'Застройщик (технический заказчик)', потому что это владелец/инициатор проекта. "
        "Если в одном фрагменте перечислены заказчик, проектировщик и разработчик, верни только организацию "
        "из блока заказчика/застройщика/инициатора проекта, а не проектировщика или подрядчика."
    ),
    "port": (
        "Извлеки название морского порта. Предпочитай формулировки вида 'морской порт ...', "
        "'акватория морского порта ...'. Не возвращай просто город, район или реку, если рядом нет слова 'порт'. "
        "Если деятельность явно относится к нескольким морским портам или акваториям, верни все такие порты "
        "отдельными values."
    ),
    "object_location": (
        "Извлеки фактическое местоположение объекта: адрес, участок, акватория, берег, ковш, район проектирования. "
        "Не возвращай зоны с особыми условиями использования, ООПТ, приаэродромные территории, санитарные зоны "
        "и справочные ограничения, если они не являются местом расположения объекта."
    ),
    "object_type": (
        "Выбери тип объекта только из списка: terminal_complex, berth, cargo_front, "
        "warehouse_or_storage, rail_infrastructure, conveyor_infrastructure, logistics_center, "
        "dredging_area, hydrotechnical_structure, bunkering_or_ship_supply, port_service_activity, "
        "port_wide_infrastructure, shore_protection, non_typical, unknown. "
        "Не указывай вид груза в object_type. "
        "object_type должен описывать главный объект проекта в целом, а не отдельный компонент. "
        "Если склад, железнодорожные пути, конвейеры или оборудование входят в состав причала, терминала или перегрузочного комплекса, "
        "не выбирай их как object_type; такие сведения относятся к evidence pack. "
        "Если в названии или на титульном листе указан причал или причальное сооружение, выбирай berth, даже если рядом упомянуты склады или линии отгрузки. "
        "terminal_complex используй только для терминала или перегрузочного комплекса с портовой инфраструктурой: "
        "причалами, акваторией, погрузкой/выгрузкой с судов или на суда. "
        "logistics_center используй только для полностью сухопутного логистического/распределительного объекта "
        "без судовых операций и причалов."
    ),
    "work_type": (
        "Выбери тип работ только из списка: new_construction, reconstruction, capacity_expansion, "
        "current_activity, dredging_maintenance, unknown. Для модернизации и технического перевооружения "
        "используй reconstruction."
    ),
    "cargo_type": (
        "Извлеки только номенклатуру грузов или продукции, которые принимаются, хранятся, перегружаются "
        "или отгружаются. Если во фрагменте есть список или таблица грузов, верни каждый груз отдельным value "
        "и не останавливайся на первом найденном грузе. Не возвращай операции, оборудование, строительные материалы, "
        "отходы, выбросы, реагенты и расходные материалы оборудования."
    ),
    "total_capacity": (
        "Извлеки годовую проектную мощность, грузооборот или годовой объем перевалки/отгрузки всего объекта. "
        "Это должна быть общая мощность проекта/объекта, а не мощность отдельного груза. "
        "Не суммируй строки таблицы самостоятельно. Не возвращай суточную, часовую производительность, "
        "мощность насосов, компрессоров, кранов, резервуаров, складов или общий грузооборот порта вне проекта."
    ),
    "cargo_capacities": (
        "Извлеки годовую мощность по отдельным грузам, если она явно указана: груз + число + единица измерения. "
        "Каждый груз возвращай отдельным value. Не возвращай общую мощность объекта как cargo_capacities, "
        "если рядом нет разбивки по грузам. Не возвращай суточную/часовую производительность, число судов, "
        "мощность насосов, компрессоров, кранов, складов или резервуаров."
    ),
}


ANSWER_TOPIC_INSTRUCTIONS = {
    "project_composition": "состав проекта: какие объекты, сооружения, линии, площадки или элементы предусмотрены проектом",
    "technology": "технология работы объекта: прием, хранение, транспортировка, погрузка, отгрузка, перевалка",
    "berths": "причалы и гидротехнические сооружения: назначение, длина, глубины, конструктивные характеристики, реконструкция",
    "warehouses": "склады, силосы, резервуары и хранение грузов; не брать экологические таблицы выбросов",
    "rail": "железнодорожная инфраструктура, пути, вагоны, станции, прием/подача грузов по ж/д",
    "conveyor": "конвейеры, транспортеры, галереи, линии подачи и отгрузки",
    "equipment": "основное технологическое оборудование проекта; не брать строительную технику и вспомогательные компрессоры, если они не описывают работу терминала",
    "vessels": "расчетные суда и параметры судов: тип, дедвейт, длина, ширина, осадка",
    "operational_limits": "важные эксплуатационные ограничения, режимы, навигационные или технологические ограничения",
    "existing_infrastructure": "существующая инфраструктура, к которой привязан проект",
    "service_activity": "портовые сервисные операции: бункеровка, снабжение судов, обслуживание судов, погрузочно-разгрузочные услуги",
    "dredging": "дноуглубление, выемка грунта, поддержание глубин, акватория дноуглубительных работ",
    "environmental_context": "только экологические сведения, которые помогают понять проект; не брать общие нормы законодательства",
}


def build_card_field_prompt(field: str, chunk_text: str) -> str:
    instruction = CARD_FIELD_INSTRUCTIONS.get(field, "Извлеки значение поля карточки проекта.")
    list_limit_rule = (
        "6. Для cargo_type верни все грузы или виды продукции из подходящего списка/таблицы, "
        "но не более 12 значений. Каждый груз возвращай отдельным value; не объединяй разные грузы в одну строку.\n"
        if field == "cargo_type"
        else "6. Для cargo_capacities верни все явно указанные строки мощности по грузам, но не более 12 значений. "
        "Каждый value должен содержать название груза, число и единицу измерения.\n"
        if field == "cargo_capacities"
        else "6. Для одиночных полей верни только одно лучшее значение. Для списков верни не более 3 значений.\n"
    )
    return (
        f"Поле карточки: {field}\n"
        f"Инструкция: {instruction}\n\n"
        "Правила:\n"
        "1. Не придумывай данные и не делай выводов без цитаты.\n"
        "2. Каждый value должен подтверждаться непустой дословной quote из того же source_id.\n"
        "3. quote должна содержать само значение или непосредственный контекст, где оно указано.\n"
        "4. Если точного значения нет, верни пустой массив values.\n"
        "5. Не возвращай value=null.\n"
        f"{list_limit_rule}"
        "7. quote должна быть короткой: одна строка, 1-2 предложения, без длинных таблиц и лишних перечислений.\n\n"
        "8. quote можно копировать только из блока text соответствующего source_id; "
        "нельзя использовать query_text, section_path, topic_hint или другие служебные поля как источник ответа.\n\n"
        "Верни JSON строго такого вида: "
        '{"field":"<field>","values":[{"value":"<value>","source_id":"<source_id>",'
        '"quote":"<дословная цитата>","confidence":"high|medium|low"}]}.\n\n'
        f"Фрагменты:\n{chunk_text}"
    )


def build_answer_topic_prompt(topic: str, chunk_text: str) -> str:
    instruction = ANSWER_TOPIC_INSTRUCTIONS.get(topic, "содержательный фрагмент для ответа по проекту")
    return (
        f"Тема evidence pack: {topic}\n"
        f"Нужно найти: {instruction}.\n\n"
        "Правила отбора evidence:\n"
        "1. Возвращай только фрагменты, которые реально полезны для базы знаний и ответа по проекту.\n"
        "2. Не возвращай общие нормы законодательства, служебные штампы, оглавление, подписи, адреса без проектного смысла.\n"
        "3. quote должна быть непустой дословной цитатой из source_id, обычно 1-3 предложения или компактный абзац.\n"
        "4. value должен быть коротким смысловым описанием этой quote, а не новым фактом без цитаты.\n"
        "5. Если по теме нет ценного фрагмента, верни пустой массив values.\n"
        "6. Не возвращай value=null и не возвращай пустую quote.\n"
        "7. Верни не более 2 лучших values. Не дроби параметры одного объекта на отдельные values.\n"
        "8. quote должна быть короткой: 1-3 предложения или один компактный абзац, без длинных таблиц.\n\n"
        "9. quote можно копировать только из блока text соответствующего source_id; "
        "нельзя использовать query_text, section_path, topic_hint или другие служебные поля как источник ответа.\n"
        "10. Если во фрагменте есть только ключевое слово без содержательного описания проекта, верни пустой массив values.\n\n"
        "Верни JSON строго такого вида: "
        '{"field":"<topic>","values":[{"value":"<краткое содержание quote>",'
        '"source_id":"<source_id>","quote":"<дословная цитата>","confidence":"high|medium|low"}]}.\n\n'
        f"Фрагменты:\n{chunk_text}"
    )


def build_retry_messages(
    messages: list[dict[str, str]],
    last_error: str | None,
    field_or_topic: str,
) -> list[dict[str, str]]:
    retry_instruction = (
        '\n\nRetry after LLM response error. Return only valid JSON, with no markdown, '
        'no explanation, and no text outside JSON. If there is no reliable value, '
        f'return {{"field":"{field_or_topic}","values":[]}}.'
    )
    if last_error:
        retry_instruction += f"\nPrevious error: {last_error[:400]}"
    output = [dict(message) for message in messages]
    if output:
        output[-1]["content"] = f"{output[-1].get('content', '')}{retry_instruction}"
    return output


def call_configured_model(cfg: AppConfig, messages: list[dict[str, str]], timeout: int) -> str:
    provider = cfg.m7_llm_extraction.provider.strip().lower()
    if provider == "ollama":
        return call_ollama_json(cfg, messages, timeout)
    if provider in {"openai", "deepseek", "openai_compatible"}:
        return call_openai_compatible_json(cfg, messages, timeout)
    raise ValueError(f"Unsupported m7_llm_extraction provider: {cfg.m7_llm_extraction.provider}")


def call_ollama_json(cfg: AppConfig, messages: list[dict[str, str]], timeout: int) -> str:
    url = f"{cfg.m7_llm_extraction.ollama_url.rstrip('/')}/api/chat"
    payload = {
        "model": cfg.m7_llm_extraction.model,
        "messages": messages,
        "stream": False,
        "format": "json",
        "options": {
            "temperature": 0.0,
            "num_predict": max(1, int(cfg.m7_llm_extraction.max_output_tokens)),
            "num_ctx": max(512, int(cfg.m7_llm_extraction.context_tokens)),
        },
    }
    resp = requests.post(url, json=payload, timeout=timeout)
    resp.raise_for_status()
    data = resp.json()
    message = data.get("message") if isinstance(data, dict) else None
    if isinstance(message, dict):
        content = message.get("content")
        if isinstance(content, str):
            return content
    raise ValueError("Invalid Ollama JSON response")


def call_openai_compatible_json(cfg: AppConfig, messages: list[dict[str, str]], timeout: int) -> str:
    api_key = os.getenv(cfg.m7_llm_extraction.openai_api_key_env)
    if not api_key:
        raise RuntimeError(f"Missing API key env var: {cfg.m7_llm_extraction.openai_api_key_env}")
    url = f"{cfg.m7_llm_extraction.openai_base_url.rstrip('/')}/chat/completions"
    payload = {
        "model": cfg.m7_llm_extraction.model,
        "messages": messages,
        "response_format": {"type": "json_object"},
        "temperature": 0.0,
        "max_tokens": max(1, int(cfg.m7_llm_extraction.max_output_tokens)),
    }
    resp = requests.post(
        url,
        json=payload,
        headers={"Authorization": f"Bearer {api_key}"},
        timeout=timeout,
    )
    resp.raise_for_status()
    data = resp.json()
    choices = data.get("choices") if isinstance(data, dict) else None
    if isinstance(choices, list) and choices:
        message = choices[0].get("message") if isinstance(choices[0], dict) else None
        content = message.get("content") if isinstance(message, dict) else None
        if isinstance(content, str):
            return content
    raise ValueError("Invalid OpenAI-compatible JSON response")


def classify_llm_exception(exc: Exception) -> str:
    if isinstance(exc, requests.exceptions.Timeout):
        return f"llm_timeout: {exc}"
    if isinstance(exc, requests.exceptions.ConnectionError):
        return f"llm_connection_error: {exc}"
    if isinstance(exc, requests.exceptions.HTTPError):
        response = getattr(exc, "response", None)
        status_code = getattr(response, "status_code", None)
        if status_code is not None:
            body = getattr(response, "text", "") or ""
            return f"llm_http_{status_code}: {body[:500] or exc}"
        return f"llm_http_error: {exc}"
    if isinstance(exc, json.JSONDecodeError):
        return f"llm_invalid_json: {exc}"
    message = str(exc)
    if "Expecting" in message and "delimiter" in message:
        return f"llm_invalid_json: {message}"
    if "Empty LLM response" in message:
        return f"llm_empty_response: {message}"
    return f"llm_error: {message}"


def classify_llm_error_message(message: str, *, stage: str) -> str:
    text = message or "unknown LLM extraction error"
    if "field mismatch" in text:
        return f"llm_{stage}_field_mismatch: {text}"
    if "unknown source_id" in text:
        return f"llm_{stage}_unknown_source_id: {text}"
    if "values must be" in text or "each value item" in text:
        return f"llm_{stage}_invalid_schema: {text}"
    return f"llm_{stage}: {text}"


def parse_json_response(raw_response: str) -> dict[str, Any]:
    text = (raw_response or "").strip()
    if not text:
        raise ValueError("Empty LLM response")
    try:
        payload = json.loads(text)
    except json.JSONDecodeError:
        match = re.search(r"\{.*\}", text, flags=re.DOTALL)
        if not match:
            raise
        payload = json.loads(match.group(0))
    if not isinstance(payload, dict):
        raise ValueError("LLM JSON response must be an object")
    return payload


def validate_basic_llm_response(
    payload: dict[str, Any],
    field_or_topic: str,
    candidates: list[RetrievalCandidate],
    *,
    cache_scope: str = "card_field",
) -> str | None:
    if payload.get("field") != field_or_topic:
        if cache_scope == "answer_topic":
            payload["field"] = field_or_topic
        else:
            return f"field mismatch: expected {field_or_topic}, got {payload.get('field')}"
    values = payload.get("values")
    if values is None:
        return None
    if not isinstance(values, list):
        return "values must be a list"
    source_ids: set[str] = set()
    for candidate in candidates:
        source_ids.add(candidate.source_id)
        source_ids.update(candidate.context_source_ids or [])
    for item in values:
        if not isinstance(item, dict):
            return "each value item must be an object"
        source_id = item.get("source_id")
        quote = item.get("quote")
        if source_id not in source_ids:
            resolved_source_id = resolve_returned_source_id(source_id, source_ids)
            if resolved_source_id:
                item["source_id"] = resolved_source_id
            else:
                return f"unknown source_id: {source_id}"
        if quote is not None and not isinstance(quote, str):
            return "quote must be a string or null"
    return None


def resolve_returned_source_id(source_id: Any, allowed_source_ids: set[str]) -> str | None:
    """Tolerate a local model dropping one middle source_id segment when the match is unique."""
    if not isinstance(source_id, str):
        return None
    text = source_id.strip()
    if not text:
        return None
    candidates = [allowed for allowed in allowed_source_ids if allowed.endswith(text)]
    if len(candidates) == 1:
        return candidates[0]
    tail = re.sub(r"^src_[^_]+_[^_]+_[^_]+_", "", text)
    if tail and tail != text:
        candidates = [allowed for allowed in allowed_source_ids if allowed.endswith("_" + tail)]
        if len(candidates) == 1:
            return candidates[0]
    return None


def classify_empty_response(
    candidates: list[RetrievalCandidate],
    payload: dict[str, Any] | None = None,
) -> str:
    if not candidates:
        return "retrieval_empty"
    top_score = candidates[0].score
    if payload is not None:
        values = payload.get("values")
        if isinstance(values, list) and values:
            return "has_values"
    if top_score < 0.8:
        return "candidate_pool_weak"
    if top_score >= 1.5:
        return "llm_empty_but_candidates_strong"
    return "field_absent_probable"


def hash_request(request_json: dict[str, Any]) -> str:
    payload = json.dumps(request_json, ensure_ascii=False, sort_keys=True)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def load_cached_extraction(conn: sqlite3.Connection, request_hash: str) -> LlmExtractionResult | None:
    row = conn.execute(
        """
        SELECT request_hash, cache_scope, response_json, response_status, error_message, request_json
        FROM llm_extraction_cache
        WHERE request_hash = ?
          AND response_status IN ('ok', 'invalid')
        """,
        (request_hash,),
    ).fetchone()
    if row is None:
        return None
    response_payload = None
    if row["response_json"]:
        try:
            response_payload = json.loads(row["response_json"])
        except Exception:
            response_payload = None
    request_payload = json.loads(row["request_json"])
    return LlmExtractionResult(
        request_hash=row["request_hash"],
        field_or_topic=request_payload.get("field_or_topic", ""),
        cache_scope=row["cache_scope"],
        response_status=row["response_status"],
        response_json=response_payload,
        error_message=row["error_message"],
        empty_diagnostic=None,
        from_cache=True,
    )


def save_extraction_cache(
    conn: sqlite3.Connection,
    cfg: AppConfig,
    announcement_id: int,
    request_hash: str,
    request_json: dict[str, Any],
    result: LlmExtractionResult,
) -> None:
    if not cfg.m7_llm_extraction.cache_enabled:
        return
    if result.response_status in {"disabled", "cache_miss"}:
        return
    now = datetime.now(UTC).isoformat()
    conn.execute(
        """
        INSERT INTO llm_extraction_cache (
            request_hash, announcement_id, cache_scope, provider, model_name,
            prompt_version, request_json, response_json, response_status,
            error_message, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(request_hash) DO UPDATE SET
            response_json = excluded.response_json,
            response_status = excluded.response_status,
            error_message = excluded.error_message,
            updated_at = excluded.updated_at
        """,
        (
            request_hash,
            int(announcement_id),
            result.cache_scope,
            cfg.m7_llm_extraction.provider,
            cfg.m7_llm_extraction.model,
            cfg.m7_llm_extraction.prompt_version,
            json.dumps(request_json, ensure_ascii=False, sort_keys=True),
            json.dumps(result.response_json, ensure_ascii=False) if result.response_json is not None else None,
            result.response_status,
            result.error_message,
            now,
            now,
        ),
    )
    conn.commit()


def candidate_brief_for_prompt(candidate: RetrievalCandidate) -> dict[str, Any]:
    return {
        "source_id": candidate.source_id,
        "score": candidate.score,
        "document_type": candidate.document_type,
        "document_role_rank": candidate.document_role_rank,
        "section_path": candidate.section_path,
        "chunk_kind": candidate.chunk_kind,
        "topic_hint": candidate.topic_hint,
        "preview": candidate_preview(candidate.text),
    }
