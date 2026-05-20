from __future__ import annotations

import json
import logging
import os
import re
from dataclasses import dataclass
from typing import Any

import requests

from ovos_monitor.core.config import AppConfig
from ovos_monitor.db import ProjectCardForUpsert, upsert_project_card

LOGGER = logging.getLogger(__name__)

ALLOWED_STATUS = {"confirmed", "uncertain", "conflicting", "missing"}
ALLOWED_CONFIDENCE = {"high", "medium", "low"}
PROFILE_TYPE_VALUES = {
    "terminal_project",
    "service_company",
    "port_wide_project",
    "rosmorport_project",
    "plarn_project",
    "unknown_other",
}

SINGLE_VALUE_FIELDS = {
    "customer",
    "basin",
    "port",
    "region",
    "object_location",
    "project_kind",
    "project_profile_type",
}
MULTI_VALUE_FIELDS = {
    "cargo_types",
    "special_materials_detected",
}
SUMMARY_FIELDS = {
    "timeline",
    "operating_mode",
    "staff_count",
    "berths",
    "warehouses",
    "rail",
    "vessels",
    "equipment",
    "additional_findings",
}
SPECIAL_FIELDS = {
    "project_title",
    "cargo_capacities",
    "annual_capacity_total",
    "profile_requires_custom_schema",
}
RESOLVED_FIELD_NAMES = SINGLE_VALUE_FIELDS | MULTI_VALUE_FIELDS | SUMMARY_FIELDS | SPECIAL_FIELDS

PAYLOAD_CRITICAL_SINGLE_FACTS = {
    "customer",
    "basin",
    "port",
    "region",
    "object_location",
    "project_kind",
}
PAYLOAD_CAPACITY_FACTS = {
    "cargo_type",
    "annual_capacity",
}
PAYLOAD_SUMMARY_FACTS = {
    "project_summary",
    "timeline_summary",
    "berths_summary",
    "warehouses_summary",
    "rail_summary",
    "vessels_summary",
    "equipment_summary",
}
PAYLOAD_OBJECT_FACT_PREFIXES = (
    "berth_",
    "warehouse_",
    "rail_",
    "vessel_",
    "equipment_",
)
PROFILE_FRAGMENT_SIGNALS = (
    "терминал",
    "причал",
    "перевал",
    "склад",
    "порт",
    "линии отгрузки",
    "рейд приплава",
    "росморпорт",
    "дноуглуб",
    "бункеров",
)


class M7ReconciliationUnavailable(RuntimeError):
    pass


@dataclass
class ReconciliationResult:
    applied: bool
    reason: str


def reconcile_project_card_with_llm(conn, cfg: AppConfig, announcement_id: int) -> ReconciliationResult:
    if not cfg.m7_llm_reconciliation.enabled:
        return ReconciliationResult(applied=False, reason="disabled")

    payload = build_reconciliation_payload(
        conn=conn,
        announcement_id=announcement_id,
        max_candidate_facts=cfg.m7_llm_reconciliation.max_candidate_facts,
        max_supporting_fragments=cfg.m7_llm_reconciliation.max_supporting_fragments,
    )
    raw_response = generate_reconciliation_response(cfg, payload)
    response = validate_reconciliation_response(raw_response)
    apply_reconciliation_response(conn, announcement_id, payload["candidate_project_card"], response)
    return ReconciliationResult(applied=True, reason="applied")


def build_reconciliation_payload(
    conn,
    announcement_id: int,
    max_candidate_facts: int,
    max_supporting_fragments: int,
) -> dict[str, Any]:
    project_context = conn.execute(
        """
        SELECT
            a.id AS announcement_id,
            a.title AS project_title,
            a.post_url AS ovos_notice_url,
            md.materials_url AS materials_url
        FROM announcements a
        LEFT JOIN monitoring_details md ON md.announcement_id = a.id
        WHERE a.id = ?
        """,
        (announcement_id,),
    ).fetchone()
    if project_context is None:
        raise ValueError(f"announcement_id={announcement_id} not found")

    candidate_project_card = conn.execute(
        "SELECT * FROM project_cards WHERE announcement_id = ?",
        (announcement_id,),
    ).fetchone()
    if candidate_project_card is None:
        raise ValueError(f"candidate project_card not found for announcement_id={announcement_id}")

    facts = conn.execute(
        """
        SELECT
            id,
            fact_type,
            fact_subtype,
            object_type,
            object_key,
            raw_text,
            normalized_value_json,
            display_value,
            unit,
            time_scope,
            confidence,
            is_project_total,
            fragment_id
        FROM document_facts
        WHERE announcement_id = ?
        ORDER BY id ASC
        """,
        (announcement_id,),
    ).fetchall()

    fragments = conn.execute(
        """
        SELECT
            id AS fragment_id,
            fragment_text,
            page_from,
            page_to,
            inline_blocks_json,
            parse_quality
        FROM document_fragments
        WHERE announcement_id = ?
        ORDER BY id ASC
        """,
        (announcement_id,),
    ).fetchall()

    documents = conn.execute(
        """
        SELECT
            id,
            special_materials_detected_json,
            manual_review_reason,
            manual_review_flag
        FROM document_texts
        WHERE announcement_id = ?
        ORDER BY id ASC
        """,
        (announcement_id,),
    ).fetchall()

    selected_facts = select_reconciliation_facts(facts, max_candidate_facts)
    selected_fragments = select_reconciliation_fragments(
        fragments=fragments,
        selected_facts=selected_facts,
        max_supporting_fragments=max_supporting_fragments,
    )

    return {
        "project_context": {
            "announcement_id": int(project_context["announcement_id"]),
            "project_title": project_context["project_title"],
            "ovos_notice_url": project_context["ovos_notice_url"],
            "materials_url": project_context["materials_url"],
        },
        "candidate_project_card": row_to_dict(candidate_project_card),
        "candidate_facts": [row_to_dict(row) for row in selected_facts],
        "supporting_fragments": [row_to_dict(row) for row in selected_fragments],
        "special_markers": {
            "special_materials_detected": aggregate_special_materials(documents),
            "manual_review_reasons": aggregate_manual_review_reasons(documents),
        },
    }


def generate_reconciliation_response(cfg: AppConfig, payload: dict[str, Any]) -> str:
    provider = (cfg.m7_llm_reconciliation.provider or "").strip().lower()
    handlers = {
        "ollama": _generate_ollama_response,
        "openai": _generate_openai_response,
    }
    handler = handlers.get(provider)
    if handler is None:
        raise M7ReconciliationUnavailable(f"Unsupported M7 reconciliation provider: {provider}")
    return handler(cfg, payload)


def select_reconciliation_facts(facts, max_candidate_facts: int) -> list:
    if not facts:
        return []

    deduped = deduplicate_fact_rows(facts)
    selected: list[Any] = []
    selected_ids: set[int] = set()

    quotas_by_type: dict[str, int] = {}
    for fact_type in PAYLOAD_CRITICAL_SINGLE_FACTS:
        quotas_by_type[fact_type] = 2
    for fact_type in PAYLOAD_CAPACITY_FACTS:
        quotas_by_type[fact_type] = 3
    for fact_type in PAYLOAD_SUMMARY_FACTS:
        quotas_by_type[fact_type] = 2

    grouped_by_type: dict[str, list[Any]] = {}
    for row in deduped:
        grouped_by_type.setdefault(str(row["fact_type"]), []).append(row)
    for rows in grouped_by_type.values():
        rows.sort(key=fact_sort_key)

    for fact_type, quota in quotas_by_type.items():
        for row in grouped_by_type.get(fact_type, [])[:quota]:
            add_selected_fact(selected, selected_ids, row)

    object_family_counts: dict[tuple[str, str], int] = {}
    for row in sorted(deduped, key=fact_sort_key):
        if len(selected) >= max_candidate_facts:
            break
        fact_type = str(row["fact_type"] or "")
        if not fact_type.startswith(PAYLOAD_OBJECT_FACT_PREFIXES):
            continue
        object_type = str(row["object_type"] or "")
        object_key = str(row["object_key"] or "")
        family_key = (object_type, object_key)
        if object_family_counts.get(family_key, 0) >= 3:
            continue
        if add_selected_fact(selected, selected_ids, row):
            object_family_counts[family_key] = object_family_counts.get(family_key, 0) + 1

    for row in sorted(deduped, key=fact_sort_key):
        if len(selected) >= max_candidate_facts:
            break
        add_selected_fact(selected, selected_ids, row)

    return selected[:max(1, max_candidate_facts)]


def select_reconciliation_fragments(fragments, selected_facts, max_supporting_fragments: int) -> list:
    if not fragments:
        return []

    fragments_by_id = {int(row["fragment_id"]): row for row in fragments}
    referenced_counts: dict[int, int] = {}
    for fact in selected_facts:
        fragment_id = fact["fragment_id"]
        if fragment_id is None:
            continue
        fragment_id = int(fragment_id)
        referenced_counts[fragment_id] = referenced_counts.get(fragment_id, 0) + 1

    primary_fragment_ids = sorted(
        referenced_counts,
        key=lambda fragment_id: (
            -referenced_counts[fragment_id],
            fragment_sort_key(fragments_by_id.get(fragment_id)),
        ),
    )

    selected: list[Any] = []
    selected_ids: set[int] = set()
    for fragment_id in primary_fragment_ids:
        row = fragments_by_id.get(fragment_id)
        if row is None:
            continue
        add_selected_fragment(selected, selected_ids, row)
        if len(selected) >= max_supporting_fragments:
            return selected[:max_supporting_fragments]

    profile_candidates = sorted(
        fragments,
        key=lambda row: (
            -profile_fragment_score(row),
            fragment_sort_key(row),
        ),
    )
    for row in profile_candidates:
        if len(selected) >= max_supporting_fragments:
            break
        add_selected_fragment(selected, selected_ids, row)

    return selected[:max(1, max_supporting_fragments)]


def deduplicate_fact_rows(facts) -> list:
    seen: set[tuple[Any, ...]] = set()
    result: list[Any] = []
    for row in sorted(facts, key=fact_sort_key):
        key = (
            str(row["fact_type"] or ""),
            str(row["object_type"] or ""),
            str(row["object_key"] or ""),
            str(row["display_value"] or "").strip().lower(),
            str(row["unit"] or "").strip().lower(),
            str(row["time_scope"] or ""),
            int(row["is_project_total"] or 0),
        )
        if key in seen:
            continue
        seen.add(key)
        result.append(row)
    return result


def add_selected_fact(selected: list[Any], selected_ids: set[int], row) -> bool:
    row_id = int(row["id"])
    if row_id in selected_ids:
        return False
    selected.append(row)
    selected_ids.add(row_id)
    return True


def add_selected_fragment(selected: list[Any], selected_ids: set[int], row) -> bool:
    fragment_id = int(row["fragment_id"])
    if fragment_id in selected_ids:
        return False
    selected.append(row)
    selected_ids.add(fragment_id)
    return True


def fact_sort_key(row) -> tuple[int, int, int, int, int]:
    confidence_rank = {"high": 0, "medium": 1, "low": 2}
    time_scope_rank = {"planned_state": 0, "mixed": 1, "current_state": 2, "unknown": 3}
    fact_type = str(row["fact_type"] or "")
    summary_rank = 0 if fact_type in PAYLOAD_SUMMARY_FACTS else 1
    return (
        confidence_rank.get(str(row["confidence"] or ""), 9),
        0 if int(row["is_project_total"] or 0) == 1 else 1,
        time_scope_rank.get(str(row["time_scope"] or ""), 9),
        summary_rank,
        int(row["id"]),
    )


def fragment_sort_key(row) -> tuple[int, int]:
    if row is None:
        return (9, 10**9)
    parse_quality_rank = {"high": 0, "medium": 1, "low": 2}
    return (
        parse_quality_rank.get(str(row["parse_quality"] or ""), 9),
        int(row["fragment_id"]),
    )


def profile_fragment_score(row) -> int:
    text = str(row["fragment_text"] or "").lower()
    score = 0
    for signal in PROFILE_FRAGMENT_SIGNALS:
        if signal in text:
            score += 1
    return score


def _generate_ollama_response(cfg: AppConfig, payload: dict[str, Any]) -> str:
    base_url = (cfg.m7_llm_reconciliation.ollama_url or cfg.ollama.url).rstrip("/")
    prompt = build_reconciliation_prompt_for_cfg(cfg, payload)
    chat_resp = requests.post(
        f"{base_url}/api/chat",
        json={
            "model": cfg.m7_llm_reconciliation.model,
            "messages": [
                {"role": "system", "content": reconciliation_system_prompt()},
                {"role": "user", "content": prompt},
            ],
            "stream": False,
            "format": "json",
        },
        timeout=cfg.m7_llm_reconciliation.timeout_sec,
    )
    if chat_resp.status_code < 400:
        response = chat_resp.json()
        message = response.get("message") if isinstance(response, dict) else {}
        if isinstance(message, dict):
            return str(message.get("content") or "").strip()
        return ""

    generate_resp = requests.post(
        f"{base_url}/api/generate",
        json={
            "model": cfg.m7_llm_reconciliation.model,
            "prompt": f"{reconciliation_system_prompt()}\n\n{prompt}",
            "stream": False,
            "format": "json",
        },
        timeout=cfg.m7_llm_reconciliation.timeout_sec,
    )
    if generate_resp.status_code < 400:
        response = generate_resp.json()
        return str(response.get("response") or "").strip()

    if chat_resp.status_code in (404, 405) and generate_resp.status_code in (404, 405):
        raise M7ReconciliationUnavailable(f"Ollama endpoints unavailable at {base_url}")
    chat_resp.raise_for_status()
    generate_resp.raise_for_status()
    return ""


def _generate_openai_response(cfg: AppConfig, payload: dict[str, Any]) -> str:
    api_key = ""
    if cfg.m7_llm_reconciliation.openai_api_key_env:
        api_key = os.getenv(cfg.m7_llm_reconciliation.openai_api_key_env, "").strip()
    if not api_key:
        raise M7ReconciliationUnavailable("OpenAI API key is not configured")

    response = requests.post(
        f"{cfg.m7_llm_reconciliation.openai_base_url.rstrip('/')}/chat/completions",
        headers={
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
        },
        json={
            "model": cfg.m7_llm_reconciliation.model,
            "messages": [
                {"role": "system", "content": reconciliation_system_prompt()},
                {"role": "user", "content": build_reconciliation_prompt_for_cfg(cfg, payload)},
            ],
            "temperature": 0.1,
            "response_format": {"type": "json_object"},
        },
        timeout=cfg.m7_llm_reconciliation.timeout_sec,
    )
    response.raise_for_status()
    payload_json = response.json()
    choices = payload_json.get("choices") or []
    if not choices:
        raise ValueError("OpenAI reconciliation response does not contain choices")
    message = choices[0].get("message") or {}
    content = message.get("content")
    if isinstance(content, str):
        return content.strip()
    if isinstance(content, list):
        text_parts: list[str] = []
        for item in content:
            if isinstance(item, dict) and item.get("type") == "text":
                text_parts.append(str(item.get("text") or ""))
        return "".join(text_parts).strip()
    raise ValueError("OpenAI reconciliation response content is not a string")


def reconciliation_system_prompt() -> str:
    return (
        "Ты выполняешь reconciliation project card по уже извлечённым evidence.\n"
        "Правила:\n"
        "1. Используй только candidate_project_card, candidate_facts и supporting_fragments.\n"
        "2. Не выдумывай значения, которых нет в evidence.\n"
        "3. Не смешивай current_state и planned_state без явной пометки.\n"
        "4. Не суммируй cargo capacities в annual_capacity_total без прямого подтверждения.\n"
        "5. project_profile_type и profile_requires_custom_schema описывают один и тот же классификационный вывод.\n"
        "6. terminal_project является предпочтительным профилем по умолчанию для терминальных, причальных, портовых "
        "и перегрузочных проектов, если evidence не указывает явно на другой профиль.\n"
        "7. unknown_other используй только как последний fallback, когда evidence недостаточно даже для осторожного "
        "отнесения к terminal_project, service_company, port_wide_project или rosmorport_project.\n"
        "8. Если в evidence есть признаки терминальной инфраструктуры или терминальной эксплуатации "
        "(причал, терминал, перевалка, хранение груза, рейд приплава, линии отгрузки, склад, портовая площадка), "
        "и нет явных сигналов другого профиля, предпочитай terminal_project, а не unknown_other.\n"
        "9. Если проект не укладывается в terminal schema, подтверди нетерминальный project_profile_type "
        "(service_company, port_wide_project, rosmorport_project или unknown_other) "
        "и поставь profile_requires_custom_schema=true.\n"
        "10. Если project_profile_type == terminal_project, то profile_requires_custom_schema должен быть false.\n"
        "11. terminal_project означает, что стандартная terminal card подходит и custom schema не требуется.\n"
        "12. Нельзя одновременно вернуть terminal_project и profile_requires_custom_schema=true.\n"
        "13. Возвращай только один JSON object без markdown, комментариев и пояснений вне JSON."
    )


def build_reconciliation_prompt(payload: dict[str, Any]) -> str:
    contract = {
        "resolved_fields": {
            "project_title": {"value": "string", "source": "ovos_notice"},
            "single_value_field_example": {
                "value": "string",
                "display": "string",
                "status": "confirmed|uncertain|conflicting|missing",
                "confidence": "high|medium|low",
                "source_fragment_ids": [1, 2],
            },
            "multi_value_field_example": {
                "values": ["string"],
                "display": "value1; value2",
                "status": "confirmed|uncertain|conflicting|missing",
                "confidence": "high|medium|low",
                "source_fragment_ids": [1, 2],
            },
            "summary_field_example": {
                "summary": "string",
                "values": [],
                "status": "confirmed|uncertain|conflicting|missing",
                "confidence": "high|medium|low",
                "source_fragment_ids": [1, 2],
            },
            "annual_capacity_total": {
                "value": 5000,
                "unit": "тыс. т/год",
                "raw": "5 млн т/год",
                "status": "confirmed|uncertain|conflicting|missing",
                "confidence": "high|medium|low",
                "source_fragment_ids": [1],
            },
            "cargo_capacities": {
                "values": [
                    {
                        "cargo_type": "удобрения",
                        "value": 2000,
                        "unit": "тыс. т/год",
                        "raw": "2 млн т/год",
                        "status": "confirmed|uncertain|conflicting|missing",
                        "confidence": "high|medium|low",
                        "source_fragment_ids": [1],
                    }
                ],
                "display": "удобрения: 2000 тыс. т/год",
                "status": "confirmed|uncertain|conflicting|missing",
                "confidence": "high|medium|low",
                "source_fragment_ids": [1],
            },
            "profile_requires_custom_schema": {
                "value": True,
                "status": "confirmed|uncertain|conflicting|missing",
                "confidence": "high|medium|low",
            },
        },
        "field_conflicts": [
            {
                "field": "annual_capacity_total",
                "reason": "multiple inconsistent values",
                "candidates_considered": ["5000 тыс. т/год", "4800 тыс. т/год"],
                "source_fragment_ids": [1, 2],
            }
        ],
        "unresolved_fields": ["rail"],
        "manual_review_additions": ["poor_table_parse"],
        "notes": [
            "Текущие и планируемые параметры присутствуют одновременно; в итог включены только проектные значения."
        ],
    }
    prompt = (
        "Собери итоговый JSON reconciliation response.\n"
        "Обязательные верхние ключи: resolved_fields, field_conflicts, unresolved_fields, manual_review_additions, notes.\n"
        f"Разрешённые поля resolved_fields: {', '.join(sorted(RESOLVED_FIELD_NAMES))}.\n"
        "Если поле нельзя надёжно подтвердить, не выдумывай значение: используй missing или uncertain.\n"
        "Для заполненного или конфликтного поля обязательно указывай source_fragment_ids, "
        "а для special_materials_detected допустим source_document_ids.\n"
        "Логическая консистентность обязательна:\n"
        "- project_profile_type=terminal_project => profile_requires_custom_schema=false\n"
        "- profile_requires_custom_schema=true => project_profile_type не может быть terminal_project\n"
        "- если нужен custom schema, выбери один из нетерминальных профилей или unknown_other\n"
        "- project_kind не может принимать значения terminal_project/service_company/port_wide_project/rosmorport_project/unknown_other\n"
        "- если evidence указывает на терминальную инфраструктуру и нет явных сигналов другого профиля, выбирай terminal_project, а не unknown_other\n"
        "- unknown_other используй только при реальной невозможности отнести проект к terminal_project или к известным нетерминальным профилям\n"
        "Примеры:\n"
        "Корректно: project_profile_type=terminal_project и profile_requires_custom_schema=false\n"
        "Корректно: project_profile_type=port_wide_project и profile_requires_custom_schema=true\n"
        "Корректно: причалы/терминал/перевалка/линии отгрузки/рейд приплава без явных сигналов иного профиля -> terminal_project\n"
        "Некорректно: project_profile_type=terminal_project и profile_requires_custom_schema=true\n"
        "Некорректно: терминальный проект без явных сигналов другого профиля -> unknown_other\n"
        "Некорректно: project_kind=terminal_project\n"
        "Не добавляй новые поля и не меняй названия ключей.\n"
    )
    return (
        f"{prompt}"
        "Шаблон формата ответа:\n"
        f"{json.dumps(contract, ensure_ascii=False)}\n\n"
        "Payload for reconciliation:\n"
        f"{json.dumps(payload, ensure_ascii=False)}"
    )


def build_reconciliation_prompt_for_cfg(cfg: AppConfig, payload: dict[str, Any]) -> str:
    prompt = build_reconciliation_prompt(payload)
    model_name = (cfg.m7_llm_reconciliation.model or "").strip().lower()
    if "qwen" not in model_name:
        return prompt
    return (
        "Qwen-mode instructions:\n"
        "- Avoid prose outside JSON.\n"
        "- Prefer short strings in summary/display fields.\n"
        "- Keep arrays concise and deduplicated.\n\n"
        "- project_kind and project_profile_type are different fields.\n"
        "- project_kind must be one of: new_build, reconstruction, modernization, operation, other.\n"
        "- project_profile_type must be one of: terminal_project, service_company, port_wide_project, rosmorport_project, unknown_other.\n"
        "- Never write terminal_project, service_company, port_wide_project, rosmorport_project or unknown_other into project_kind.\n"
        "- If evidence indicates terminal infrastructure and no clear other profile, prefer project_profile_type=terminal_project.\n"
        "- If project_profile_type=terminal_project, then profile_requires_custom_schema must be false.\n\n"
        "Если сомневаешься, оставь поле missing или unresolved.\n\n"
        f"{prompt}"
    )


def reconciliation_system_prompt() -> str:
    return (
        "You perform project card reconciliation using already extracted evidence.\n"
        "Rules:\n"
        "1. Use only candidate_project_card, candidate_facts and supporting_fragments.\n"
        "2. Do not invent values that are not present in evidence.\n"
        "3. Do not mix current_state and planned_state without an explicit note.\n"
        "4. Do not sum cargo capacities into annual_capacity_total unless evidence explicitly provides total capacity.\n"
        "5. project_profile_type and profile_requires_custom_schema must describe one consistent classification result.\n"
        "6. terminal_project is the preferred default profile for terminal, berth, port and cargo-handling projects unless evidence clearly indicates another profile.\n"
        "7. unknown_other is the last fallback only when evidence is insufficient even for cautious assignment to terminal_project, service_company, port_wide_project, rosmorport_project or plarn_project.\n"
        "8. If evidence indicates terminal infrastructure or terminal operations, prefer terminal_project over unknown_other unless another profile is explicit.\n"
        "9. If the project does not fit terminal schema, choose a non-terminal profile: service_company, port_wide_project, rosmorport_project, plarn_project or unknown_other, and set profile_requires_custom_schema=true.\n"
        "10. If project_profile_type == terminal_project, then profile_requires_custom_schema must be false.\n"
        "11. terminal_project means the standard terminal card is suitable and custom schema is not required.\n"
        "12. Never return terminal_project together with profile_requires_custom_schema=true.\n"
        "13. If evidence is about PLARN/LARN plans, spill response, spill scenarios, booms, skimmers, oil spill response equipment, response forces and means, prefer project_profile_type=plarn_project and profile_requires_custom_schema=true.\n"
        "14. Return exactly one JSON object without markdown or commentary outside JSON."
    )


def build_reconciliation_prompt_for_cfg(cfg: AppConfig, payload: dict[str, Any]) -> str:
    prompt = build_reconciliation_prompt(payload)
    model_name = (cfg.m7_llm_reconciliation.model or "").strip().lower()
    base_instructions = (
        "Structured-output instructions:\n"
        "- Avoid prose outside JSON.\n"
        "- Prefer short strings in summary/display fields.\n"
        "- Keep arrays concise and deduplicated.\n"
        "- project_kind and project_profile_type are different fields.\n"
        "- project_kind must be one of: new_build, reconstruction, modernization, operation, other.\n"
        "- project_profile_type must be one of: terminal_project, service_company, port_wide_project, rosmorport_project, plarn_project, unknown_other.\n"
        "- Never write terminal_project, service_company, port_wide_project, rosmorport_project, plarn_project or unknown_other into project_kind.\n"
        "- If evidence indicates terminal infrastructure and no clear other profile, prefer project_profile_type=terminal_project.\n"
        "- If evidence is about PLARN/LARN plans, spill response, booms, skimmers, spill scenarios, response forces and means, prefer project_profile_type=plarn_project and profile_requires_custom_schema=true.\n"
        "- If project_profile_type=terminal_project, then profile_requires_custom_schema must be false.\n"
        "- If unsure, leave the field missing or unresolved.\n\n"
    )
    if "qwen" not in model_name:
        return f"{base_instructions}{prompt}"
    return f"Qwen-mode instructions:\n{base_instructions}{prompt}"


def validate_reconciliation_response(raw_response: str) -> dict[str, Any]:
    payload = parse_json_object(raw_response)
    if not isinstance(payload, dict):
        raise ValueError("LLM reconciliation response must be a JSON object")
    payload = normalize_reconciliation_payload(payload)

    resolved_fields = payload.get("resolved_fields")
    if not isinstance(resolved_fields, dict):
        raise ValueError("resolved_fields must be an object")
    unknown_keys = set(resolved_fields) - RESOLVED_FIELD_NAMES
    if unknown_keys:
        raise ValueError(f"Unexpected resolved_fields keys: {sorted(unknown_keys)}")

    for field_name, field_payload in resolved_fields.items():
        if not isinstance(field_payload, dict):
            raise ValueError(f"resolved field {field_name} must be an object")
        validate_resolved_field(field_name, field_payload)

    field_conflicts = payload.get("field_conflicts", [])
    unresolved_fields = payload.get("unresolved_fields", [])
    manual_review_additions = payload.get("manual_review_additions", [])
    notes = payload.get("notes", [])

    if not isinstance(field_conflicts, list):
        raise ValueError("field_conflicts must be a list")
    for item in field_conflicts:
        validate_conflict_item(item)

    if not isinstance(unresolved_fields, list) or not all(isinstance(item, str) for item in unresolved_fields):
        raise ValueError("unresolved_fields must be a list[str]")
    if not isinstance(manual_review_additions, list) or not all(isinstance(item, str) for item in manual_review_additions):
        raise ValueError("manual_review_additions must be a list[str]")
    if not isinstance(notes, list) or not all(isinstance(item, str) for item in notes):
        raise ValueError("notes must be a list[str]")

    validate_cross_field_consistency(resolved_fields)

    return {
        "resolved_fields": resolved_fields,
        "field_conflicts": field_conflicts,
        "unresolved_fields": unresolved_fields,
        "manual_review_additions": manual_review_additions,
        "notes": notes,
    }


def normalize_reconciliation_payload(payload: dict[str, Any]) -> dict[str, Any]:
    normalized = dict(payload)
    resolved_fields = normalized.get("resolved_fields")
    if not isinstance(resolved_fields, dict):
        return normalized

    profile_confidence = resolved_fields.get("project_profile_confidence")
    normalized_fields: dict[str, Any] = {}
    for raw_key, field_payload in resolved_fields.items():
        if raw_key == "project_profile_confidence":
            continue
        key = normalize_resolved_field_name(raw_key)
        if not isinstance(field_payload, dict):
            normalized_fields[key] = field_payload
            continue
        normalized_fields[key] = normalize_resolved_field_payload(key, field_payload)

    if profile_confidence is not None:
        profile_payload = normalized_fields.get("project_profile_type")
        if isinstance(profile_payload, dict) and "confidence" not in profile_payload:
            profile_payload["confidence"] = str(profile_confidence)
    normalized["resolved_fields"] = normalized_fields
    field_conflicts = normalized.get("field_conflicts")
    if isinstance(field_conflicts, list):
        normalized["field_conflicts"] = [normalize_conflict_item(item) for item in field_conflicts]
    return normalized


def normalize_resolved_field_name(field_name: str) -> str:
    if field_name in RESOLVED_FIELD_NAMES:
        return field_name
    if field_name.endswith("_json"):
        candidate = field_name[:-5]
        if candidate in RESOLVED_FIELD_NAMES:
            return candidate
    return field_name


def normalize_resolved_field_payload(field_name: str, payload: dict[str, Any]) -> dict[str, Any]:
    normalized = dict(payload)
    if field_name == "project_title":
        normalized.setdefault("source", "ovos_notice")
        return normalized
    if field_name == "project_profile_type":
        normalized.setdefault("display", normalized.get("value"))
        normalized.setdefault("status", "confirmed" if normalized.get("value") else "missing")
        normalized.setdefault("confidence", "medium")
        normalized.setdefault("source_fragment_ids", [])
        return normalized
    if field_name == "profile_requires_custom_schema":
        normalized.setdefault("status", "confirmed")
        normalized.setdefault("confidence", "medium")
        return normalized
    if field_name in SINGLE_VALUE_FIELDS:
        normalized.setdefault("value", "")
        normalized.setdefault("display", normalized.get("value", ""))
        normalized.setdefault("status", "confirmed" if normalized.get("value") else "missing")
        normalized.setdefault("confidence", "medium")
        normalized.setdefault("source_fragment_ids", [])
        return normalized
    if field_name in MULTI_VALUE_FIELDS:
        normalized.setdefault("values", [])
        normalized.setdefault("display", "")
        normalized.setdefault("status", "confirmed" if normalized.get("values") else "missing")
        normalized.setdefault("confidence", "medium")
        if "source_document_ids" not in normalized:
            normalized.setdefault("source_fragment_ids", [])
        return normalized
    if field_name in SUMMARY_FIELDS:
        normalized.setdefault("summary", "")
        normalized.setdefault("values", [])
        normalized.setdefault("status", "confirmed" if normalized.get("summary") else "missing")
        normalized.setdefault("confidence", "medium")
        normalized.setdefault("source_fragment_ids", [])
        return normalized
    if field_name == "annual_capacity_total":
        normalized.setdefault("value", None)
        normalized.setdefault("unit", None)
        normalized.setdefault("raw", None)
        normalized.setdefault("status", "confirmed" if normalized.get("value") is not None else "missing")
        normalized.setdefault("confidence", "medium")
        normalized.setdefault("source_fragment_ids", [])
        return normalized
    if field_name == "cargo_capacities":
        normalized.setdefault("values", [])
        normalized.setdefault("display", "")
        normalized.setdefault("status", "confirmed" if normalized.get("values") else "missing")
        normalized.setdefault("confidence", "medium")
        normalized.setdefault("source_fragment_ids", [])
        return normalized
    return normalized


def normalize_conflict_item(payload: Any) -> Any:
    if not isinstance(payload, dict):
        return payload
    normalized = dict(payload)
    candidates = normalized.get("candidates_considered")
    if isinstance(candidates, list):
        normalized["candidates_considered"] = [str(item) for item in candidates]
    else:
        normalized["candidates_considered"] = []
    source_fragment_ids = normalized.get("source_fragment_ids")
    if not isinstance(source_fragment_ids, list):
        normalized["source_fragment_ids"] = []
    else:
        normalized["source_fragment_ids"] = [
            item for item in source_fragment_ids if isinstance(item, int)
        ]
    return normalized


def validate_resolved_field(field_name: str, payload: dict[str, Any]) -> None:
    if field_name == "project_title":
        require_keys(payload, field_name, {"value", "source"})
        ensure_stringish(payload.get("value"), f"{field_name}.value")
        ensure_stringish(payload.get("source"), f"{field_name}.source")
        return

    validate_status_confidence(payload, field_name)

    if field_name in SINGLE_VALUE_FIELDS:
        require_keys(payload, field_name, {"value", "display", "source_fragment_ids"})
        ensure_nullable_string(payload.get("value"), f"{field_name}.value")
        ensure_nullable_string(payload.get("display"), f"{field_name}.display")
        ensure_int_list(payload.get("source_fragment_ids"), f"{field_name}.source_fragment_ids")
        return

    if field_name in MULTI_VALUE_FIELDS:
        require_keys(payload, field_name, {"values", "display"})
        ensure_string_list(payload.get("values"), f"{field_name}.values")
        ensure_nullable_string(payload.get("display"), f"{field_name}.display")
        if "source_document_ids" in payload:
            ensure_int_list(payload.get("source_document_ids"), f"{field_name}.source_document_ids")
        elif "source_fragment_ids" in payload:
            ensure_int_list(payload.get("source_fragment_ids"), f"{field_name}.source_fragment_ids")
        else:
            raise ValueError(f"{field_name} must contain source_fragment_ids or source_document_ids")
        return

    if field_name in SUMMARY_FIELDS:
        require_keys(payload, field_name, {"summary", "values", "source_fragment_ids"})
        ensure_nullable_string(payload.get("summary"), f"{field_name}.summary")
        ensure_list(payload.get("values"), f"{field_name}.values")
        ensure_int_list(payload.get("source_fragment_ids"), f"{field_name}.source_fragment_ids")
        return

    if field_name == "annual_capacity_total":
        require_keys(payload, field_name, {"value", "unit", "raw", "source_fragment_ids"})
        ensure_nullable_number(payload.get("value"), f"{field_name}.value")
        ensure_nullable_string(payload.get("unit"), f"{field_name}.unit")
        ensure_nullable_string(payload.get("raw"), f"{field_name}.raw")
        ensure_int_list(payload.get("source_fragment_ids"), f"{field_name}.source_fragment_ids")
        return

    if field_name == "cargo_capacities":
        require_keys(payload, field_name, {"values", "display", "source_fragment_ids"})
        if not isinstance(payload.get("values"), list):
            raise ValueError("cargo_capacities.values must be a list")
        for idx, item in enumerate(payload["values"]):
            validate_cargo_capacity_item(item, f"cargo_capacities.values[{idx}]")
        ensure_stringish(payload.get("display"), f"{field_name}.display")
        ensure_int_list(payload.get("source_fragment_ids"), f"{field_name}.source_fragment_ids")
        return

    if field_name == "profile_requires_custom_schema":
        require_keys(payload, field_name, {"value"})
        if not isinstance(payload.get("value"), bool):
            raise ValueError("profile_requires_custom_schema.value must be bool")
        return

    raise ValueError(f"Unhandled resolved field: {field_name}")


def validate_cargo_capacity_item(payload: Any, path: str) -> None:
    if not isinstance(payload, dict):
        raise ValueError(f"{path} must be an object")
    require_keys(payload, path, {"cargo_type", "value", "unit", "raw", "status", "confidence", "source_fragment_ids"})
    ensure_stringish(payload.get("cargo_type"), f"{path}.cargo_type")
    ensure_nullable_number(payload.get("value"), f"{path}.value")
    ensure_nullable_string(payload.get("unit"), f"{path}.unit")
    ensure_nullable_string(payload.get("raw"), f"{path}.raw")
    status = payload.get("status")
    confidence = payload.get("confidence")
    if status not in ALLOWED_STATUS:
        raise ValueError(f"Invalid status for {path}: {status}")
    if confidence not in ALLOWED_CONFIDENCE:
        raise ValueError(f"Invalid confidence for {path}: {confidence}")
    ensure_int_list(payload.get("source_fragment_ids"), f"{path}.source_fragment_ids")


def validate_conflict_item(payload: Any) -> None:
    if not isinstance(payload, dict):
        raise ValueError("field_conflicts items must be objects")
    require_keys(payload, "field_conflict", {"field", "reason", "candidates_considered", "source_fragment_ids"})
    ensure_stringish(payload.get("field"), "field_conflict.field")
    ensure_stringish(payload.get("reason"), "field_conflict.reason")
    ensure_string_list(payload.get("candidates_considered"), "field_conflict.candidates_considered")
    ensure_int_list(payload.get("source_fragment_ids"), "field_conflict.source_fragment_ids")


def validate_cross_field_consistency(resolved_fields: dict[str, Any]) -> None:
    profile_payload = resolved_fields.get("project_profile_type")
    project_kind_payload = resolved_fields.get("project_kind")
    custom_schema_payload = resolved_fields.get("profile_requires_custom_schema")
    if isinstance(project_kind_payload, dict):
        project_kind_value = str(project_kind_payload.get("value") or "").strip()
        if project_kind_value in PROFILE_TYPE_VALUES:
            raise ValueError(
                "Inconsistent reconciliation response: project_kind contains project_profile_type-like value"
            )

    if not isinstance(custom_schema_payload, dict):
        return

    requires_custom_schema = custom_schema_payload.get("value")
    if not isinstance(requires_custom_schema, bool):
        return

    if not isinstance(profile_payload, dict):
        if requires_custom_schema:
            raise ValueError(
                "Inconsistent reconciliation response: profile_requires_custom_schema=true requires project_profile_type"
            )
        return

    profile_value = str(profile_payload.get("value") or "").strip()
    if profile_value == "terminal_project" and requires_custom_schema:
        raise ValueError(
            "Inconsistent reconciliation response: terminal_project cannot require custom schema"
        )


def validate_status_confidence(payload: dict[str, Any], field_name: str) -> None:
    require_keys(payload, field_name, {"status", "confidence"})
    status = payload.get("status")
    confidence = payload.get("confidence")
    if status not in ALLOWED_STATUS:
        raise ValueError(f"Invalid status for {field_name}: {status}")
    if confidence not in ALLOWED_CONFIDENCE:
        raise ValueError(f"Invalid confidence for {field_name}: {confidence}")


def require_keys(payload: dict[str, Any], field_name: str, keys: set[str]) -> None:
    missing = [key for key in keys if key not in payload]
    if missing:
        raise ValueError(f"{field_name} missing keys: {sorted(missing)}")


def ensure_stringish(value: Any, path: str) -> None:
    if value is None or not isinstance(value, str) or not value.strip():
        raise ValueError(f"{path} must be non-empty string")


def ensure_nullable_string(value: Any, path: str) -> None:
    if value is None:
        return
    if not isinstance(value, str):
        raise ValueError(f"{path} must be string or null")


def ensure_string_list(value: Any, path: str) -> None:
    if not isinstance(value, list) or not all(isinstance(item, str) for item in value):
        raise ValueError(f"{path} must be a list[str]")


def ensure_int_list(value: Any, path: str) -> None:
    if not isinstance(value, list) or not all(isinstance(item, int) for item in value):
        raise ValueError(f"{path} must be a list[int]")


def ensure_nullable_number(value: Any, path: str) -> None:
    if value is None:
        return
    if not isinstance(value, (int, float)):
        raise ValueError(f"{path} must be number or null")


def ensure_list(value: Any, path: str) -> None:
    if not isinstance(value, list):
        raise ValueError(f"{path} must be a list")


def apply_reconciliation_response(conn, announcement_id: int, candidate_card: dict[str, Any], response: dict[str, Any]) -> int:
    resolved = response["resolved_fields"]
    manual_review_reasons = list(candidate_card.get("manual_review_reasons_json") or [])
    for item in response.get("manual_review_additions", []):
        if item not in manual_review_reasons:
            manual_review_reasons.append(item)

    return upsert_project_card(
        conn,
        ProjectCardForUpsert(
            announcement_id=announcement_id,
            project_title=(resolved.get("project_title") or {}).get("value") or candidate_card["project_title"],
            project_title_source=(resolved.get("project_title") or {}).get("source") or candidate_card["project_title_source"],
            customer_json=resolved.get("customer", candidate_card.get("customer_json")),
            basin_json=resolved.get("basin", candidate_card.get("basin_json")),
            port_json=resolved.get("port", candidate_card.get("port_json")),
            region_json=resolved.get("region", candidate_card.get("region_json")),
            object_location_json=resolved.get("object_location", candidate_card.get("object_location_json")),
            project_kind_json=resolved.get("project_kind", candidate_card.get("project_kind_json")),
            cargo_types_json=resolved.get("cargo_types", candidate_card.get("cargo_types_json")),
            cargo_capacities_json=resolved.get("cargo_capacities", candidate_card.get("cargo_capacities_json")),
            annual_capacity_total_json=resolved.get("annual_capacity_total", candidate_card.get("annual_capacity_total_json")),
            timeline_json=resolved.get("timeline", candidate_card.get("timeline_json")),
            operating_mode_json=resolved.get("operating_mode", candidate_card.get("operating_mode_json")),
            staff_count_json=resolved.get("staff_count", candidate_card.get("staff_count_json")),
            berths_json=resolved.get("berths", candidate_card.get("berths_json")),
            warehouses_json=resolved.get("warehouses", candidate_card.get("warehouses_json")),
            rail_json=resolved.get("rail", candidate_card.get("rail_json")),
            vessels_json=resolved.get("vessels", candidate_card.get("vessels_json")),
            equipment_json=resolved.get("equipment", candidate_card.get("equipment_json")),
            special_materials_detected_json=resolved.get("special_materials_detected", candidate_card.get("special_materials_detected_json")),
            additional_findings_json=resolved.get("additional_findings", candidate_card.get("additional_findings_json")),
            project_profile_type=(resolved.get("project_profile_type") or {}).get("value") or candidate_card["project_profile_type"],
            project_profile_confidence=(resolved.get("project_profile_type") or {}).get("confidence") or candidate_card["project_profile_confidence"],
            profile_requires_custom_schema=int((resolved.get("profile_requires_custom_schema") or {}).get("value", candidate_card["profile_requires_custom_schema"])),
            profile_detection_reason=candidate_card.get("profile_detection_reason"),
            card_confidence=derive_card_confidence(response, candidate_card.get("card_confidence")),
            needs_manual_review=1 if manual_review_reasons else int(candidate_card.get("needs_manual_review") or 0),
            manual_review_reasons_json=manual_review_reasons or None,
            supporting_fragment_ids_json=candidate_card.get("supporting_fragment_ids_json"),
            source_document_ids_json=candidate_card.get("source_document_ids_json"),
            last_updated_at=candidate_card["last_updated_at"],
        ),
    )


def derive_card_confidence(response: dict[str, Any], fallback: str | None) -> str:
    conflicts = response.get("field_conflicts") or []
    unresolved = response.get("unresolved_fields") or []
    if conflicts:
        return "low"
    if unresolved:
        return "medium"
    return fallback or "medium"


def parse_json_object(raw: str) -> dict[str, Any]:
    text = (raw or "").strip()
    if not text:
        raise ValueError("Empty LLM reconciliation response")
    try:
        parsed = json.loads(text)
        if isinstance(parsed, dict):
            return parsed
    except json.JSONDecodeError:
        pass
    match = re.search(r"\{.*\}", text, flags=re.DOTALL)
    if not match:
        raise ValueError("No JSON object found in LLM reconciliation response")
    parsed = json.loads(match.group(0))
    if not isinstance(parsed, dict):
        raise ValueError("Parsed LLM reconciliation payload is not an object")
    return parsed


def row_to_dict(row) -> dict[str, Any]:
    return {key: parse_json_maybe(row[key]) for key in row.keys()}


def parse_json_maybe(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, (dict, list, int, float, bool)):
        return value
    if not isinstance(value, str):
        return value
    text = value.strip()
    if not text:
        return value
    if not ((text.startswith("{") and text.endswith("}")) or (text.startswith("[") and text.endswith("]"))):
        return value
    try:
        return json.loads(text)
    except Exception:
        return value


def aggregate_special_materials(documents) -> list[str]:
    values: list[str] = []
    seen: set[str] = set()
    for row in documents:
        payload = parse_json_maybe(row["special_materials_detected_json"])
        if not isinstance(payload, list):
            continue
        for item in payload:
            value = str(item).strip()
            if not value:
                continue
            key = value.lower()
            if key in seen:
                continue
            seen.add(key)
            values.append(value)
    return values


def aggregate_manual_review_reasons(documents) -> list[str]:
    reasons: list[str] = []
    seen: set[str] = set()
    for row in documents:
        if int(row["manual_review_flag"] or 0) != 1:
            continue
        value = str(row["manual_review_reason"] or "").strip()
        if not value:
            value = "document_manual_review"
        if value in seen:
            continue
        seen.add(value)
        reasons.append(value)
    return reasons
