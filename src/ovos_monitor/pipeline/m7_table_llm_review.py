from __future__ import annotations

import json
import re
import time
from dataclasses import dataclass
from typing import Any, Callable

import requests


TABLE_TOPICS = {
    "capacity_table",
    "cargo_table",
    "berth_characteristics_table",
    "equipment_table",
    "warehouse_table",
    "vessel_table",
    "project_composition_table",
    "environmental_table",
    "noise_table",
    "unknown_table",
}

TABLE_USE_MODES = {"table_as_evidence", "table_fact_extractable", "table_noise"}
EVIDENCE_VALUES = {"high", "medium", "low", "noise"}
ALLOWED_FACT_TYPES = {
    "annual_capacity",
    "cargo_capacity",
    "cargo_type",
    "container_capacity",
    "berth_parameter",
    "equipment_quantity",
    "warehouse_capacity",
}


@dataclass(frozen=True)
class TableLlmReviewConfig:
    base_url: str = "http://localhost:11434"
    model: str = "gemma4:latest"
    timeout_sec: int = 90
    max_calls: int = 1
    max_text_chars: int = 6000
    mode: str = "classify"


def should_send_table_to_llm(row: dict[str, Any]) -> tuple[bool, str]:
    topic = str(row.get("table_topic_rule") or "")
    mode = str(row.get("table_use_mode_rule") or "")
    confidence = str(row.get("table_topic_confidence") or "")
    current_action = str(row.get("current_evidence_action") or "")
    section = normalize(str(row.get("section_heading") or row.get("section_type") or ""))
    text = normalize(str(row.get("fragment_text_full") or row.get("fragment_text_preview") or ""))

    if current_action == "exclude" and mode != "table_fact_extractable":
        return False, "current_review_excludes_low_value_table"
    if mode == "table_noise" and not has_high_value_context(text, section):
        return False, "obvious_noise_or_low_value"
    if topic == "environmental_table":
        return False, "environmental_table_skipped"
    if is_auxiliary_consumption_table(text):
        return False, "auxiliary_consumption_table_skipped"
    if is_engineering_normative_table(text):
        return False, "engineering_normative_table_skipped"
    if is_navigation_or_utility_noise_table(text):
        return False, "navigation_or_utility_noise_table_skipped"
    if len(text) > 12000:
        return False, "too_long_for_initial_llm_review"
    if confidence == "low" or topic == "unknown_table":
        return True, "low_confidence_or_unknown_topic"
    if mode == "table_as_evidence" and has_fact_signal(text):
        return True, "as_evidence_with_fact_signal"
    if mode == "table_noise" and has_high_value_context(text, section):
        return True, "noise_rule_but_high_value_context"
    if is_high_value_section(section) and mode != "table_fact_extractable":
        return True, "high_value_section_needs_review"
    return False, "rule_confident_enough"


def build_table_llm_prompt(row: dict[str, Any], *, max_text_chars: int = 6000, mode: str = "classify") -> str:
    text = str(row.get("fragment_text_full") or row.get("fragment_text_preview") or "")
    text = text[:max_text_chars]
    fact_instruction = (
        "Return candidate_facts only if the table has explicit object + parameter + value + unit."
        if mode == "facts"
        else "For this pass, candidate_facts may be empty unless facts are completely explicit."
    )
    return (
        "You review one extracted table-like block from Russian port project documentation.\n"
        "Use only the provided text. Do not infer missing values. Return strict JSON only.\n"
        "If source_text is absent, do not return a fact. Environmental, waste, emission, discharge, "
        "monitoring and normative tables are table_noise.\n"
        f"{fact_instruction}\n\n"
        "Allowed table_topic_llm values: "
        + ", ".join(sorted(TABLE_TOPICS))
        + "\n"
        "Allowed table_use_mode_llm values: table_as_evidence, table_fact_extractable, table_noise\n"
        "Allowed evidence_value_llm values: high, medium, low, noise\n"
        "Allowed fact_type values: "
        + ", ".join(sorted(ALLOWED_FACT_TYPES))
        + "\n\n"
        "Context:\n"
        f"announcement_id: {row.get('announcement_id') or ''}\n"
        f"document_name: {row.get('document_name') or ''}\n"
        f"page_from: {row.get('page_from') or ''}\n"
        f"page_to: {row.get('page_to') or ''}\n"
        f"section_heading: {row.get('section_heading') or ''}\n"
        f"section_type: {row.get('section_type') or ''}\n"
        f"rule_table_topic: {row.get('table_topic_rule') or ''}\n"
        f"rule_table_use_mode: {row.get('table_use_mode_rule') or ''}\n"
        f"rule_confidence: {row.get('table_topic_confidence') or ''}\n"
        f"rule_reason: {row.get('table_use_reason') or ''}\n\n"
        "Raw table/block text:\n"
        f"{text}\n\n"
        "Return JSON with exactly these top-level keys:\n"
        "{\n"
        '  "table_topic_llm": "...",\n'
        '  "table_use_mode_llm": "...",\n'
        '  "evidence_value_llm": "...",\n'
        '  "brief_extractive": "...",\n'
        '  "candidate_facts": [\n'
        '    {"fact_type": "...", "object": "...", "parameter": "...", "value": "...", '
        '"unit": "...", "cargo": "...", "confidence": "high|medium|low", "source_text": "..."}\n'
        "  ],\n"
        '  "uncertainty_reason": "...",\n'
        '  "llm_disagrees_with_rules": false\n'
        "}"
    )


def review_table_rows_with_llm(
    rows: list[dict[str, Any]],
    cfg: TableLlmReviewConfig,
    *,
    generate: Callable[[TableLlmReviewConfig, str], str] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    generate = generate or generate_ollama_json
    results: list[dict[str, Any]] = []
    logs: list[dict[str, Any]] = []
    calls = 0
    for row in rows:
        if cfg.mode == "facts" and str(row.get("table_use_mode_rule") or "") != "table_fact_extractable":
            logs.append(
                {
                    "announcement_id": row.get("announcement_id") or "",
                    "fragment_id": row.get("fragment_id") or "",
                    "table_topic_rule": row.get("table_topic_rule") or "",
                    "table_use_mode_rule": row.get("table_use_mode_rule") or "",
                    "llm_selected": 0,
                    "llm_selection_reason": "facts_mode_requires_rule_fact_extractable",
                    "llm_model": cfg.model,
                    "llm_status": "skipped",
                    "duration_sec": "",
                    "error": "",
                }
            )
            continue
        if cfg.mode == "facts":
            eligible, reason = True, "facts_mode_rule_fact_extractable"
        else:
            eligible, reason = should_send_table_to_llm(row)
        base = {
            "announcement_id": row.get("announcement_id") or "",
            "fragment_id": row.get("fragment_id") or "",
            "table_topic_rule": row.get("table_topic_rule") or "",
            "table_use_mode_rule": row.get("table_use_mode_rule") or "",
            "llm_selected": int(eligible),
            "llm_selection_reason": reason,
            "llm_model": cfg.model,
        }
        if not eligible:
            logs.append({**base, "llm_status": "skipped", "duration_sec": "", "error": ""})
            continue
        if calls >= cfg.max_calls:
            logs.append({**base, "llm_status": "skipped_limit", "duration_sec": "", "error": ""})
            continue
        prompt = build_table_llm_prompt(row, max_text_chars=cfg.max_text_chars, mode=cfg.mode)
        started = time.monotonic()
        try:
            raw = generate(cfg, prompt)
            duration = round(time.monotonic() - started, 3)
            payload = parse_llm_json_object(raw)
            normalized = validate_table_llm_payload(payload, allow_facts=cfg.mode == "facts")
            results.append({**base, **normalized, "llm_status": "ok", "duration_sec": duration})
            logs.append({**base, "llm_status": "ok", "duration_sec": duration, "error": "", "raw_output": raw[:32000]})
        except Exception as exc:  # noqa: BLE001 - review mode must not break batch export
            duration = round(time.monotonic() - started, 3)
            logs.append({**base, "llm_status": "failed", "duration_sec": duration, "error": str(exc)})
        calls += 1
    return results, logs


def generate_ollama_json(cfg: TableLlmReviewConfig, prompt: str) -> str:
    base_url = cfg.base_url.rstrip("/")
    response = requests.post(
        f"{base_url}/api/generate",
        json={
            "model": cfg.model,
            "prompt": prompt,
            "stream": False,
            "format": "json",
            "options": {"temperature": 0.0, "num_predict": 1400},
        },
        timeout=cfg.timeout_sec,
    )
    response.raise_for_status()
    payload = response.json()
    return str(payload.get("response") or "").strip()


def parse_llm_json_object(raw: str) -> dict[str, Any]:
    text = strip_control_chars(raw or "").strip()
    if not text:
        raise ValueError("Empty LLM response")
    try:
        payload = json.loads(text)
    except json.JSONDecodeError:
        match = re.search(r"\{.*\}", text, flags=re.DOTALL)
        if not match:
            raise ValueError("No JSON object found in LLM response") from None
        payload = json.loads(match.group(0))
    if not isinstance(payload, dict):
        raise ValueError("LLM response JSON is not an object")
    return payload


def validate_table_llm_payload(payload: dict[str, Any], *, allow_facts: bool = True) -> dict[str, Any]:
    topic = normalized_choice(payload.get("table_topic_llm"), TABLE_TOPICS, "unknown_table")
    use_mode = normalized_choice(payload.get("table_use_mode_llm"), TABLE_USE_MODES, "table_as_evidence")
    evidence_value = normalized_choice(payload.get("evidence_value_llm"), EVIDENCE_VALUES, "low")
    facts = payload.get("candidate_facts")
    valid_facts = []
    if allow_facts and isinstance(facts, list):
        for fact in facts:
            normalized = validate_candidate_fact(fact)
            if normalized:
                valid_facts.append(normalized)
    return {
        "table_topic_llm": topic,
        "table_use_mode_llm": use_mode,
        "evidence_value_llm": evidence_value,
        "brief_extractive": str(payload.get("brief_extractive") or "")[:2000],
        "candidate_facts_json": json.dumps(valid_facts, ensure_ascii=False),
        "candidate_fact_count": len(valid_facts),
        "uncertainty_reason": str(payload.get("uncertainty_reason") or "")[:1000],
        "llm_disagrees_with_rules": int(bool(payload.get("llm_disagrees_with_rules"))),
    }


def validate_candidate_fact(fact: Any) -> dict[str, Any] | None:
    if not isinstance(fact, dict):
        return None
    fact_type = normalized_choice(fact.get("fact_type"), ALLOWED_FACT_TYPES, "")
    source_text = str(fact.get("source_text") or "").strip()
    value = str(fact.get("value") or "").strip()
    unit = str(fact.get("unit") or "").strip()
    if not fact_type or not source_text or not value or not unit:
        return None
    return {
        "fact_type": fact_type,
        "object": str(fact.get("object") or "")[:500],
        "parameter": str(fact.get("parameter") or "")[:500],
        "value": value[:200],
        "unit": unit[:100],
        "cargo": str(fact.get("cargo") or "")[:300],
        "confidence": normalized_choice(fact.get("confidence"), {"high", "medium", "low"}, "low"),
        "source_text": source_text[:1000],
    }


def normalized_choice(value: Any, allowed: set[str], default: str) -> str:
    text = str(value or "").strip()
    return text if text in allowed else default


def strip_control_chars(value: str) -> str:
    return re.sub(r"[\x00-\x08\x0B-\x0C\x0E-\x1F]", "", value)


def normalize(value: str) -> str:
    return re.sub(r"\s+", " ", (value or "").replace("ё", "е").lower()).strip()


def has_fact_signal(text: str) -> bool:
    return bool(
        re.search(r"\d[\d\s,.]*(?:млн|тыс\.?|тысяч)?\s*(?:т|тонн|teu|дфэ|м3|м2|шт\.?)", text)
        and any(marker in text for marker in ["груз", "причал", "склад", "резервуар", "кран", "конвейер", "судно"])
    )


def has_high_value_context(text: str, section: str) -> bool:
    combined = f"{section} {text}"
    return any(
        marker in combined
        for marker in [
            "грузооборот",
            "мощность",
            "перевал",
            "перегруз",
            "причал",
            "состав проект",
            "основные проектные решения",
            "технологическ",
            "склад",
            "резервуар",
            "расчетное судно",
        ]
    )


def is_engineering_normative_table(text: str) -> bool:
    return any(
        marker in text
        for marker in [
            "сейсмич",
            "ветров",
            "снегов",
            "нормативная нагруз",
            "климатическ",
            "категорируется",
            "класс опасности здания",
            "степень огнестойкости",
        ]
    ) and not any(marker in text for marker in ["грузооборот", "перевал", "перегруз", "мощност"])


def is_auxiliary_consumption_table(text: str) -> bool:
    return any(
        marker in text
        for marker in [
            "расход топлива",
            "расход электроэнерг",
            "заправка",
            "литров в сутки",
            "дизельного топлива",
            "расход воды",
            "сточных вод",
        ]
    ) and not any(marker in text for marker in ["грузооборот", "перевал", "перегруз", "мощност"])


def is_navigation_or_utility_noise_table(text: str) -> bool:
    return any(
        marker in text
        for marker in [
            "гидрографическая изученность",
            "морские навигационные карты",
            "картографическ",
            "безопасности мореплавания",
            "общие правила плавания",
            "общие правила стоянки",
            "система управления движением судов",
            "судс",
            "гмссб",
            "сточные воды",
            "водоотведение",
            "септик",
            "хозяйственно-бытов",
        ]
    ) and not any(marker in text for marker in ["грузооборот", "перевал", "перегруз", "мощност"])


def is_high_value_section(section: str) -> bool:
    return any(
        marker in section
        for marker in [
            "мощност",
            "грузооборот",
            "технолог",
            "основные проектные решения",
            "причал",
            "состав проект",
            "перевал",
        ]
    )
