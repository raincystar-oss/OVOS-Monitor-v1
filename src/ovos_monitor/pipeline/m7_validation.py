from __future__ import annotations

import json
import re
import sqlite3
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from ovos_monitor.pipeline.m7_llm_extraction import LlmExtractionResult
from ovos_monitor.pipeline.m7_retrieval import RetrievalCandidate
from ovos_monitor.pipeline.port_normalizer import (
    extract_unknown_port_phrase,
    has_port_context,
    normalize_for_match as normalize_port_match_text,
    normalize_known_port,
    quote_supports_port,
)


OBJECT_TYPE_ALLOWED = {
    "terminal_complex",
    "berth",
    "cargo_front",
    "warehouse_or_storage",
    "rail_infrastructure",
    "conveyor_infrastructure",
    "logistics_center",
    "dredging_area",
    "hydrotechnical_structure",
    "bunkering_or_ship_supply",
    "port_service_activity",
    "port_wide_infrastructure",
    "shore_protection",
    "non_typical",
    "unknown",
}

OBJECT_TYPE_COMPONENTS = {
    "cargo_front",
    "warehouse_or_storage",
    "rail_infrastructure",
    "conveyor_infrastructure",
    "hydrotechnical_structure",
}

OBJECT_TYPE_PROJECT_LEVEL_PRIORITY = {
    "bunkering_or_ship_supply": 900,
    "port_service_activity": 880,
    "terminal_complex": 820,
    "logistics_center": 760,
    "dredging_area": 720,
    "shore_protection": 700,
    "port_wide_infrastructure": 680,
    "berth": 640,
    "non_typical": 620,
    "cargo_front": 460,
    "warehouse_or_storage": 420,
    "rail_infrastructure": 400,
    "conveyor_infrastructure": 390,
    "hydrotechnical_structure": 380,
    "unknown": 0,
}

WORK_TYPE_ALLOWED = {
    "new_construction",
    "reconstruction",
    "capacity_expansion",
    "current_activity",
    "dredging_maintenance",
    "unknown",
}

CONFIDENCE_ALLOWED = {"high", "medium", "low", "missing"}
CAPACITY_FIELDS = {"total_capacity", "cargo_capacities"}
NON_FATAL_VALIDATION_ERRORS = {
    "unknown_port_name",
}
GENERIC_CARGO_VALUES = {
    "груз",
    "грузы",
    "грузооборот",
    "продукция",
    "продукция грузов",
    "сырье",
    "товар",
    "товары",
    "мусор",
    "отход",
    "отходы",
}
ANSWER_TOPIC_MARKERS = {
    "project_composition": ("состав", "предусматри", "проектируем", "объект", "сооруж", "линии отгрузки", "причал"),
    "technology": ("технолог", "прием", "хранен", "отгруз", "погруз", "перевал", "транспортир"),
    "berths": ("причал", "шварт", "длина", "осадк", "отметка дна", "глубин", "гидротехничес"),
    "warehouses": ("склад", "силос", "резервуар", "хранен", "емкост", "вместимост"),
    "rail": ("железнодорож", "ж/д", "вагон", "станци", "подъездн", "путь"),
    "conveyor": ("конвейер", "транспортер", "галере", "ленточн", "отгрузочн"),
    "equipment": ("оборудован", "кран", "судопогруз", "погрузчик", "нория", "весы", "механизм"),
    "vessels": ("судно", "суда", "дедвейт", "осадк", "длина", "ширина", "rsd"),
    "operational_limits": ("огранич", "режим", "навигац", "эксплуатац", "допускается", "не допускается"),
    "existing_infrastructure": ("существующ", "действующ", "имеющ", "ранее построенн", "подключение к существующ"),
    "service_activity": (
        "бункеров",
        "снабжение суд",
        "обслуживание суд",
        "плавсредств",
        "портов",
        "портовые услуг",
    ),
    "dredging": ("дноуглуб", "выемк", "грунт", "поддержание глубин", "черпан"),
    "environmental_context": ("воздейств", "окружающ", "овос", "эколог", "мероприят"),
}

ANSWER_TOPIC_NOISE_MARKERS = {
    "warehouses": (
        "выброс",
        "пыль зерновая",
        "иза",
        "загрязняющ",
        "мусор",
        "отход",
        "инсинератор",
        "хранения и транспортирования топлива",
        "нефтеводяной смеси",
        "сборного танка",
        "льяльн",
        "статического электричества",
        "гост 305",
    ),
    "equipment": (
        "маш.-ч",
        "строительн",
        "ведомость потребности",
        "потребность на строительство",
        "источников выбросов загрязняющих веществ",
        "неорганизованные источники выбросов",
        "мониторинг состояния",
        "отбор проб",
        "пробоотбор",
        "измерительное оборудование",
        "система оповещения",
        "громкоговорящ",
        "воздействие на окружающую среду при аварии",
        "ущерба водному объекту",
        "комплектация асф",
        "нефтесборн",
        "промывки бонов",
        "ликвидации разливов",
        "план по предупреждению и ликвидации",
        "бульдозер",
        "экскаватор",
    ),
    "environmental_context": (
        "федеральный закон",
        "постановление правительства",
        "нормативн",
        "обсуждение с общественностью",
        "вовлечение граждан",
        "неотъемлемой частью процесса овос",
    ),
    "service_activity": (
        "водоснабжение",
        "питьев",
        "санпин",
        "хозбыт",
        "электроснабж",
        "электроприем",
        "спз",
        "пожарной сигнализац",
    ),
    "existing_infrastructure": (
        "ящики для мусора",
        "мусор",
        "отход",
        "класс опасности",
        "транспортной безопасности",
        "подразделений транспортной безопасности",
    ),
    "operational_limits": (
        "сно",
        "р д 31",
        "рд 31",
        "средств навигационного оборудования",
        "электромагнитное воздействие",
        "источников эмп",
        "световое воздействие",
    ),
    "rail": (
        "альтернативные методы",
        "альтернативные варианты",
        "не рассматриваются",
        "пассажирских и товарных перевозок",
        "транспортной схемой строительства",
        "доставку конструкций и оборудования",
        "месту строительства",
    ),
    "technology": (
        "альтернативные методы",
        "альтернативные варианты",
        "не рассматриваются",
        "не входит разработка решений по технологии",
        "водоотведение",
        "сточных вод",
        "канализац",
        "нефтемусоросбор",
        "собранной нефтесодержащей смеси",
        "технологическая последовательность строительных работ",
        "применение собственных судов портового флота",
    ),
    "dredging": (
        "определение необходимости проведения дноуглуб",
        "техническая инструкция по производству дноуглуб",
        "рд 31.74",
    ),
    "project_composition": ("внтп", "сп 108", "нормы технологического проектирования", "технологического регламента"),
}


@dataclass
class ValidatedExtractionValue:
    field_or_topic: str
    source_id: str
    quote: str
    raw_value: Any
    normalized_value: Any
    confidence: str
    validation_status: str
    validation_errors: list[str]
    context_source_ids: list[str] | None = None


def validate_extraction_result(
    result: LlmExtractionResult,
    candidates: list[RetrievalCandidate],
) -> list[ValidatedExtractionValue]:
    if result.response_status != "ok" or not result.response_json:
        return []
    payload = result.response_json
    values = payload.get("values")
    if not isinstance(values, list):
        return []
    candidates_by_source: dict[str, RetrievalCandidate] = {}
    for candidate in candidates:
        candidates_by_source[candidate.source_id] = candidate
        for context_source_id in candidate.context_source_ids or []:
            candidates_by_source.setdefault(context_source_id, candidate)
    validated: list[ValidatedExtractionValue] = []
    for item in values:
        if not isinstance(item, dict):
            continue
        source_id = str(item.get("source_id") or "")
        quote = str(item.get("quote") or "")
        raw_value = item.get("value")
        if raw_value in (None, "", []):
            if result.cache_scope == "answer_topic" and quote:
                raw_value = make_answer_value_from_quote(quote)
            else:
                continue
        confidence = normalize_confidence(item.get("confidence"))
        errors: list[str] = []

        candidate = candidates_by_source.get(source_id)
        if candidate is None:
            errors.append("unknown_source_id")
            candidate_text = ""
        else:
            candidate_text = candidate_text_for_source(candidate, source_id)
            if not candidate_text:
                errors.append("context_source_block_not_found")
                candidate_text = candidate.text

        if result.cache_scope == "card_field" and result.field_or_topic == "customer" and candidate is not None:
            preferred_customer = extract_preferred_project_customer(candidate_text)
            if preferred_customer is not None:
                preferred_value, preferred_quote = preferred_customer
                if (
                    (not same_normalized_value(raw_value, preferred_value) or not quote)
                    and quote_is_contained(quote, candidate_text)
                    and can_override_customer_with_preferred(raw_value, preferred_value, preferred_quote)
                ):
                    raw_value = preferred_value
                    quote = preferred_quote
        if result.cache_scope == "card_field" and result.field_or_topic == "project_name" and candidate is not None:
            preferred_title = extract_project_title(candidate_text)
            if preferred_title is not None:
                preferred_value, preferred_quote = preferred_title
                if not is_valid_project_name(raw_value, quote, candidate_text) or not same_normalized_value(raw_value, preferred_value):
                    raw_value = preferred_value
                    quote = preferred_quote
        if result.cache_scope == "card_field" and result.field_or_topic == "port" and candidate is not None:
            if not port_quote_supports_value(raw_value, quote):
                derived_quote = find_supporting_quote_for_field(result.field_or_topic, raw_value, candidate_text)
                if derived_quote:
                    quote = derived_quote

        if not quote and candidate is not None:
            derived_quote = find_supporting_quote_for_field(result.field_or_topic, raw_value, candidate_text)
            if derived_quote:
                quote = derived_quote
        if not quote and candidate is not None and result.field_or_topic == "project_name":
            fallback_quote = normalize_text_value(raw_value)
            if fallback_quote and quote_is_contained(fallback_quote, candidate_text):
                quote = fallback_quote
        if not quote:
            errors.append("empty_quote")
        elif candidate is not None and not quote_is_contained(quote, candidate_text):
            fallback_quote = normalize_text_value(raw_value)
            if quote_looks_like_malformed_json_fragment(quote) and fallback_quote and quote_is_contained(fallback_quote, candidate_text):
                quote = fallback_quote
            else:
                derived_quote = find_supporting_quote_for_field(result.field_or_topic, raw_value, candidate_text)
                if derived_quote and quote_is_contained(derived_quote, candidate_text):
                    quote = derived_quote
                else:
                    errors.append("quote_not_found_in_source")

        normalized = normalize_extracted_value(result.field_or_topic, raw_value, quote)
        if result.field_or_topic == "object_type" and normalized not in OBJECT_TYPE_ALLOWED:
            errors.append("object_type_not_allowed")
        if result.field_or_topic == "work_type" and normalized not in WORK_TYPE_ALLOWED:
            errors.append("work_type_not_allowed")
        if result.field_or_topic in CAPACITY_FIELDS and normalized is None:
            errors.append("capacity_number_or_unit_missing")
        if result.field_or_topic == "cargo_type" and not normalized:
            errors.append("cargo_type_generic_or_empty")
        errors.extend(
            validate_domain_value(
                result.field_or_topic,
                raw_value,
                normalized,
                quote,
                candidate_text,
                cache_scope=result.cache_scope,
            )
        )
        if result.field_or_topic == "port" and normalized and not is_known_port_name(normalized) and not normalize_known_port(normalized, quote):
            errors.append("unknown_port_name")

        fatal_errors = [error for error in errors if error not in NON_FATAL_VALIDATION_ERRORS]

        validated.append(
            ValidatedExtractionValue(
                field_or_topic=result.field_or_topic,
                source_id=source_id,
                quote=quote,
                raw_value=raw_value,
                normalized_value=normalized,
                confidence=confidence,
                validation_status="valid" if not fatal_errors else "invalid",
                validation_errors=errors,
                context_source_ids=candidate.context_source_ids if candidate is not None else None,
            )
        )
    return validated


def candidate_text_for_source(candidate: RetrievalCandidate, source_id: str) -> str:
    context_ids = candidate.context_source_ids or []
    if not context_ids:
        return candidate.text
    if source_id not in context_ids and source_id != candidate.source_id:
        return ""
    block = extract_window_source_block(candidate.text, source_id)
    if block:
        return block
    if source_id == candidate.source_id:
        return candidate.text
    return ""


def extract_window_source_block(window_text: str, source_id: str) -> str | None:
    if not window_text or not source_id:
        return None
    marker = f"[{source_id}]"
    start = window_text.find(marker)
    if start < 0:
        return None
    content_start = start + len(marker)
    next_marker = re.search(r"\n\s*\[[^\]\n]+\]\s*\n", window_text[content_start:])
    content_end = content_start + next_marker.start() if next_marker else len(window_text)
    return window_text[content_start:content_end].strip()


def write_validation_errors(
    conn: sqlite3.Connection,
    *,
    announcement_id: int,
    values: list[ValidatedExtractionValue],
) -> None:
    now = datetime.now(UTC).isoformat()
    for value in values:
        for error in value.validation_errors:
            conn.execute(
                """
                INSERT INTO validation_errors (
                    announcement_id, source_id, field, error_type, error_message,
                    payload_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    int(announcement_id),
                    value.source_id or None,
                    value.field_or_topic,
                    error,
                    error,
                    json.dumps(
                        {
                            "raw_value": value.raw_value,
                            "quote": value.quote,
                            "confidence": value.confidence,
                        },
                        ensure_ascii=False,
                    ),
                    now,
                ),
            )


def normalize_confidence(value: Any) -> str:
    text = str(value or "low").strip().lower()
    if text in CONFIDENCE_ALLOWED:
        return text
    return "low"


def normalize_extracted_value(field: str, value: Any, quote: str | None = None) -> Any:
    if field == "project_name":
        return normalize_project_name_value(value)
    if field == "object_type":
        from_quote = normalize_object_type(quote)
        return from_quote if from_quote != "unknown" else normalize_object_type(value)
    if field == "work_type":
        return normalize_work_type(value, quote)
    if field == "port":
        return normalize_port_value(value, quote)
    if field == "customer":
        return normalize_customer_value(value)
    if field in CAPACITY_FIELDS:
        return normalize_capacity_value(value, quote)
    if field == "cargo_type":
        return normalize_cargo_type_value(value)
    return normalize_text_value(value)


def make_answer_value_from_quote(quote: str, max_chars: int = 180) -> str:
    text = normalize_text_value(quote) or ""
    if len(text) <= max_chars:
        return text
    return text[: max_chars - 1].rstrip() + "..."


def quote_looks_like_malformed_json_fragment(quote: str) -> bool:
    text = str(quote or "").lower()
    json_tokens = ('"confidence"', "'confidence'", '"source_id"', "'source_id'", '"value"', "'value'", '"field"', "'field'")
    return any(token in text for token in json_tokens)


def find_supporting_quote_for_field(field: str, value: Any, source_text: str) -> str | None:
    if field == "object_type":
        markers = (
            "причал",
            "линии отгрузки",
            "терминал",
            "перегрузочный комплекс",
            "портовый комплекс",
            "логистический комплекс",
            "распределительный центр",
            "склад",
            "силос",
            "резервуар",
            "железнодорож",
            "ж/д",
            "конвейер",
            "транспортер",
            "дноуглуб",
            "гидротехничес",
            "берегоукреп",
            "бункеров",
        )
        return extract_quote_around_first_marker(source_text, markers)
    if field == "work_type":
        markers = (
            "вид строительства",
            "очередь расширения",
            "расширения",
            "расширение",
            "реконструкц",
            "модернизац",
            "техническое перевооруж",
            "новое строительство",
            "строительство объекта",
            "строительство комплекса",
            "строительство логистического комплекса",
            "строительство перегрузочного комплекса",
            "строительство терминала",
            "строительство причала",
            "строительство проектируемого объекта",
            "увеличение мощности",
            "расширение мощности",
            "ремонтное дноуглуб",
            "поддержание проектных глубин",
            "поддержанию проектных глубин",
            "дноуглубительные работы",
        )
        return extract_quote_around_first_marker(source_text, markers)
    if field == "customer":
        preferred = extract_preferred_project_customer(source_text)
        if preferred is not None and can_override_customer_with_preferred(value, preferred[0], preferred[1]):
            return preferred[1]
        raw = normalize_text_value(value)
        if raw and quote_is_contained(raw, source_text):
            return extract_quote_around_first_marker(source_text, (raw,), max_chars=360) or raw
        return None
    if field == "port":
        raw = normalize_text_value(value)
        if raw:
            raw_key = normalize_match_text(raw)
            port_name = re.sub(r"^морской\s+порт\s+", "", raw_key).strip()
            if port_name:
                exact_quote = extract_quote_around_first_marker(source_text, (port_name,), max_chars=360)
                if exact_quote and any(marker in normalize_match_text(exact_quote) for marker in ("порт", "акватор")):
                    return exact_quote
        markers = ("морской порт", "акватории морского порта", "тер. морской порт", "территории порта")
        return extract_quote_around_first_marker(source_text, markers, max_chars=360)
    if field == "object_location":
        markers = ("расположен", "располагается", "по адресу", "акватории морского порта", "территории порта")
        return extract_quote_around_first_marker(source_text, markers, max_chars=420)
    if field in CAPACITY_FIELDS:
        markers = ("проектная мощность", "грузооборот", "объем перевалки", "объём перевалки", "тонн в год", "млн")
        return extract_quote_around_first_marker(source_text, markers, max_chars=420)
    return None


def extract_quote_around_first_marker(source_text: str, markers: tuple[str, ...], max_chars: int = 260) -> str | None:
    text = str(source_text or "")
    lower = text.lower().replace("ё", "е")
    for marker in markers:
        pos = lower.find(marker)
        if pos < 0:
            continue
        quoted = extract_enclosing_quote(text, pos)
        if quoted:
            return quoted
        return extract_sentence_window(text, pos, max_chars=max_chars)
    return None


def extract_enclosing_quote(text: str, pos: int, max_chars: int = 260) -> str | None:
    start = max(text.rfind("«", 0, pos), text.rfind('"', 0, pos))
    if start < 0 or pos - start > max_chars:
        return None
    end_candidates = [idx for idx in (text.find("»", pos), text.find('"', pos)) if idx >= 0]
    if not end_candidates:
        return None
    end = min(end_candidates)
    if end <= start or end - start > max_chars:
        return None
    return text[start + 1 : end].strip(" .;:-\n\t")


def extract_sentence_window(text: str, pos: int, max_chars: int = 260) -> str:
    left_boundaries = [text.rfind(mark, 0, pos) for mark in ("\n", ".", ";")]
    start = max(left_boundaries) + 1 if max(left_boundaries) >= 0 else 0
    right_boundaries = [text.find(mark, pos) for mark in ("\n", ".", ";")]
    right_boundaries = [idx for idx in right_boundaries if idx >= 0]
    end = min(right_boundaries) if right_boundaries else len(text)
    if end <= start or end - start > max_chars:
        start = max(0, pos - max_chars // 3)
        end = min(len(text), pos + max_chars * 2 // 3)
    return text[start:end].strip(" .;:-\n\t")


def validate_domain_value(
    field_or_topic: str,
    raw_value: Any,
    normalized_value: Any,
    quote: str,
    candidate_text: str,
    *,
    cache_scope: str,
) -> list[str]:
    errors: list[str] = []
    if cache_scope == "answer_topic":
        if answer_quote_is_too_short(quote):
            errors.append("answer_quote_too_short")
        if not answer_quote_is_relevant(field_or_topic, quote):
            errors.append("answer_topic_quote_not_relevant")
        if answer_quote_is_noise(field_or_topic, quote, candidate_text):
            errors.append("answer_topic_noise")
        if raw_value and not answer_value_supported_by_quote(raw_value, quote):
            errors.append("answer_value_not_supported_by_quote")
        return errors

    if field_or_topic == "customer" and not is_valid_customer(raw_value, quote, candidate_text):
        errors.append("customer_not_project_customer")
    if field_or_topic == "project_name" and not is_valid_project_name(raw_value, quote, candidate_text):
        errors.append("project_name_not_project_title")
    if field_or_topic == "port" and not is_valid_port(raw_value, quote, candidate_text):
        errors.append("port_not_supported")
    if field_or_topic == "object_location" and not is_valid_object_location(raw_value, quote, candidate_text):
        errors.append("object_location_not_project_location")
    if field_or_topic == "object_type" and not is_valid_object_type(normalized_value, quote, candidate_text):
        errors.append("object_type_not_project_level")
    if field_or_topic == "cargo_type" and not is_valid_cargo_type(raw_value, quote, candidate_text):
        errors.append("cargo_type_not_supported")
    if field_or_topic == "total_capacity" and normalized_value is not None and not is_valid_total_capacity_quote(quote):
        errors.append("total_capacity_not_project_capacity")
    if field_or_topic == "cargo_capacities" and normalized_value is not None and not is_valid_cargo_capacity_quote(quote):
        errors.append("cargo_capacity_not_separately_supported")
    if field_or_topic == "work_type" and not is_valid_work_type(raw_value, quote, candidate_text):
        errors.append("work_type_not_supported")
    return errors


def normalize_text_value(value: Any) -> str | None:
    if value is None:
        return None
    text = re.sub(r"\s+", " ", str(value)).strip(" .;:-")
    return text or None


def normalize_project_name_value(value: Any) -> str | None:
    text = normalize_text_value(value)
    if not text:
        return None
    return cleanup_project_title_candidate(text)


def normalize_cargo_label(value: str) -> str:
    key = normalize_match_text(value)
    if "стандартизированн" in key and "контейнер" in key:
        return "стандартизированные контейнеры"
    if "контейнер" in key or "teu" in key or "дфэ" in key:
        return "контейнеры"
    if "семен" in key and "масличн" in key and "культур" in key:
        return "семена масличных культур"
    if "подсолнечник" in key:
        return "подсолнечник"
    if "зернов" in key or re.fullmatch(r"зерн[ао]?|зерно", key):
        return "зерновые грузы"
    if "масличн" in key and "культур" in key:
        return "масличные культуры"
    if "минеральн" in key and "удобрен" in key:
        return "минеральные удобрения"
    if "удобрен" in key:
        return "удобрения"
    if "инертн" in key and ("материал" in key or "груз" in key):
        return "инертные грузы"
    if "генеральн" in key and "груз" in key:
        return "генеральные грузы"
    if "насыпн" in key and "груз" in key:
        return "насыпные грузы"
    if "наливн" in key and "груз" in key:
        return "наливные грузы"
    if "сух" in key and "груз" in key:
        return "сухие грузы"
    if "пиломатериал" in key:
        return "пиломатериалы"
    if "продукц" in key and "деревообработ" in key:
        return "продукция деревообработки"
    if "древесин" in key:
        return "древесина"
    if "нефтепродукт" in key:
        return "нефтепродукты"
    if "топлив" in key and "судов" in key and "маловяз" in key:
        return "топливо судовое маловязкое (MGO)"
    if re.fullmatch(r"(?:тсм|mgo)", key):
        return "топливо судовое маловязкое (MGO)"
    return value


def normalize_cargo_type_value(value: Any) -> list[str]:
    values = value if isinstance(value, list) else [value]
    output: list[str] = []
    seen: set[str] = set()
    for item in values:
        normalized = normalize_text_value(item)
        if not normalized:
            continue
        expanded = expand_compound_cargo_label(normalized) or [normalize_cargo_label(normalized)]
        for cargo in expanded:
            key = normalize_match_text(cargo)
            if key in GENERIC_CARGO_VALUES or is_generic_cargo_key(key):
                continue
            if key in seen:
                continue
            seen.add(key)
            output.append(cargo)
    return output


def expand_compound_cargo_label(value: str) -> list[str]:
    key = normalize_match_text(value)
    labels: list[str] = []
    if "нефт" in key and "нефтепродукт" in key:
        labels.extend(["нефть", "нефтепродукты"])
    if "зернов" in key and "масличн" in key:
        labels.append("зерновые грузы")
        labels.append("семена масличных культур" if "семен" in key else "масличные культуры")
    return list(dict.fromkeys(labels))


def is_generic_cargo_key(key: str) -> bool:
    return bool(
        re.fullmatch(r"(?:грузооборот|груз(?:ы|ов)?|продукци\w*(?:\s+\(?груз\w*\)?)?|сырь[её]|товар(?:ы|ов)?)", key)
    )


def extract_preferred_project_customer(source_text: str) -> tuple[str, str] | None:
    text = str(source_text or "")
    role_after_org = re.search(
        r"((?:ООО|АО|ЗАО|ПАО|ФГУП|ГБУ|ГКУ|ФГБУ|ФКУ|МУП|ИП)\s*[«\"][^»\"]+[»\"])\s*\([^)]*за\s*казчик\s+проектной\s+документации[^)]*\)",
        text,
        flags=re.IGNORECASE,
    )
    if role_after_org:
        value = extract_org_name(role_after_org.group(1))
        if value:
            quote = extract_sentence_window(text, role_after_org.start(), max_chars=360)
            return value, quote or value
    patterns = (
        r"(?:За\s*казчик\s+(?:строительства|объекта|намечаемой\s+деятельности|планируемой\s+деятельности))\s*[:\-–]\s*([^.\n;]+)",
        r"(?:Застройщик\s*\([^)]*техническ[^)]*за\s*казчик[^)]*\)|Застройщик|Технический\s+за\s*казчик|Инициатор)\s*[:\-–]\s*([^.\n;]+)",
        r"(?:За\s*казчик-застройщик|За\s*казчик\s*/\s*застройщик)\s*[:\-–]\s*([^.\n;]+)",
        r"(?:За\s*казчик\s+проектной\s+документации)\s*[:\-–]?\s*([^.\n;]+)",
    )
    for pattern in patterns:
        match = re.search(pattern, text, flags=re.IGNORECASE)
        if not match:
            continue
        value = extract_org_name(match.group(1))
        if not value:
            continue
        quote = extract_sentence_window(text, match.start(), max_chars=360)
        return value, quote or value
    customer_section = re.search(
        r"сведения\s+о\s+за\s*казчике.{0,220}?наименование\s+юридического\s+лица\s+([^.\n;]+)",
        text,
        flags=re.IGNORECASE | re.DOTALL,
    )
    if customer_section:
        value = normalize_customer_value(extract_org_name(customer_section.group(1)) or customer_section.group(1))
        if value:
            quote = extract_sentence_window(text, customer_section.start(), max_chars=420)
            return value, quote or value
    explicit_customer = re.search(
        r"за\s*казчик\s*[:\-–]\s*([^.\n;]+)",
        text,
        flags=re.IGNORECASE,
    )
    if explicit_customer:
        value = normalize_customer_value(extract_org_name(explicit_customer.group(1)) or explicit_customer.group(1))
        if value:
            quote = extract_sentence_window(text, explicit_customer.start(), max_chars=360)
            return value, quote or value
    return None


def can_override_customer_with_preferred(raw_value: Any, preferred_value: str, preferred_quote: str) -> bool:
    preferred_context = normalize_match_text(preferred_quote)
    if any(
        marker in preferred_context
        for marker in (
            "застройщик",
            "технический заказчик",
            "инициатор",
            "заказчик-застройщик",
            "заказчик проектной документации",
        )
    ):
        return True
    raw_key = customer_override_key(str(raw_value or ""))
    preferred_key = customer_override_key(preferred_value)
    if not raw_key or not preferred_key:
        return False
    return raw_key in preferred_key or preferred_key in raw_key


def customer_override_key(value: str) -> str:
    clean = normalize_match_text(value)
    clean = re.sub(r"\b(ооо|ао|зао|пао|фгуп|муп|ип)\b", " ", clean)
    return re.sub(r"\s+", " ", clean).strip()


def extract_org_name(text: str) -> str | None:
    clean = re.sub(r"\s+", " ", str(text or "")).strip(" .;:-")
    branch_match = re.search(
        r"(([А-ЯЁA-Z][А-ЯЁа-яёA-Za-z\-]+\s+){0,5}филиал\s+ФГУП\s*[«\"][^»\"]+[»\"])",
        clean,
        flags=re.IGNORECASE,
    )
    if branch_match:
        return branch_match.group(1).strip(" .;:-")
    full_public_match = re.search(
        r"((?:Государственное|Федеральное|Муниципальное)\s+[^.;\n]{0,180}?(?:учреждение|предприятие)\s*[«\"][^»\"]+[»\"](?:\s*\([^)]*\))?)",
        clean,
        flags=re.IGNORECASE,
    )
    if full_public_match:
        return full_public_match.group(1).strip(" .;:-")
    quoted_org_match = re.search(
        r"((?:ООО|АО|ЗАО|ПАО|ФГУП|ГБУ|ГКУ|ФГБУ|ФКУ|МУП|ИП)\s*«[^»]+»(?:\s*\([^)]*\))?)",
        clean,
        flags=re.IGNORECASE,
    )
    if quoted_org_match:
        return quoted_org_match.group(1).strip(" .;:-")
    org_match = re.search(
        r"((?:ООО|АО|ЗАО|ПАО|ФГУП|ГБУ|ГКУ|ФГБУ|ФКУ|МУП|ИП)\s*[«\"]?[^»\"\n.;()]+[»\"]?)",
        clean,
        flags=re.IGNORECASE,
    )
    if org_match:
        return org_match.group(1).strip(" .;:-")
    return clean or None


def normalize_customer_value(value: Any) -> str | None:
    text = normalize_text_value(value)
    if not text:
        return None
    text = re.sub(r'((?:ООО|АО|ЗАО|ПАО|ФГУП|ГБУ|ГКУ|ФГБУ|ФКУ|МУП|ИП))\s+"([^"]+)"', r"\1 «\2»", text, flags=re.IGNORECASE)
    text = text.replace("« ", "«").replace(" »", "»")
    text = re.sub(r"\s*\((?:заказчик|застройщик|инициатор)[^)]*\)\s*$", "", text, flags=re.IGNORECASE)
    text = re.sub(r"\s*\((?:ООО|АО|ЗАО|ПАО|ФГУП|ГБУ|ГКУ|ФГБУ|ФКУ|МУП|ИП)\s*«[^»]+»\)\s*$", "", text, flags=re.IGNORECASE)
    if text.count("«") > text.count("»"):
        text += "»"
    return text.strip(" .;:-") or None


def extract_project_title(source_text: str) -> tuple[str, str] | None:
    text = str(source_text or "")
    candidates: list[tuple[int, str]] = []
    for match in re.finditer(r"Проект\s+[«\"](.{20,300}?)[»\"]", text, flags=re.IGNORECASE | re.DOTALL):
        candidates.append((match.start(), match.group(1)))
    for match in re.finditer(
        r"((?:Реконструкция|Строительство|Усиление|Модернизация|Техническое перевооружение).{20,260}?)(?=Проектная документация|Раздел|Том|\n\n|$)",
        text,
        flags=re.IGNORECASE | re.DOTALL,
    ):
        candidates.append((match.start(), match.group(1)))
    for match in re.finditer(
        r"((?:Экологическое\s+обоснование|Обоснование\s+хозяйственной\s+деятельности).{20,360}?)(?=Раздел|Часть|Том|Заказчик|6-\d|\n\n|$)",
        text,
        flags=re.IGNORECASE | re.DOTALL,
    ):
        candidates.append((match.start(), match.group(1)))
    for match in re.finditer(r"[«\"]([^«»\"]{20,260}?)[»\"]", text, flags=re.DOTALL):
        candidates.append((match.start(), match.group(1)))
    for match in re.finditer(
        r"(?:^|\n|\r|\s{2,})(?:Инв\.\s*№\s*\d+\s*)?([А-ЯЁA-Z][^»\"\n]{20,260}?)(?=\s+ПРОЕКТНАЯ\s+ДОКУМЕНТАЦИЯ|\s+Проектная\s+документация)",
        text,
        flags=re.IGNORECASE | re.DOTALL,
    ):
        candidates.append((match.start(1), match.group(1)))
    for pos, candidate in candidates:
        candidate = cleanup_project_title_candidate(candidate)
        if not candidate or not is_valid_project_name(candidate, candidate, text):
            continue
        quote = extract_sentence_window(text, pos, max_chars=420)
        if len(normalize_match_text(quote)) < 60 and len(candidate) > len(quote):
            quote = candidate
        return candidate, quote or candidate
    return None


def cleanup_project_title_candidate(value: str) -> str:
    text = re.sub(r"\s+", " ", str(value or "")).strip(" .;:-")
    text = re.sub(r"^Инв\.\s*№\s*\d+\s*", "", text, flags=re.IGNORECASE).strip(" .;:-")
    text = re.sub(r"Проектная документация.*$", "", text, flags=re.IGNORECASE).strip(" .;:-")
    text = re.sub(r"Раздел\s+\d+.*$", "", text, flags=re.IGNORECASE).strip(" .;:-")
    text = re.sub(r"\s+до\s+полн", " дополн", text, flags=re.IGNORECASE)
    text = re.sub(r"\s+пр\s+ичал", " причал", text, flags=re.IGNORECASE)
    text = re.sub(r"\bзали\s*\(?va\b", "залива", text, flags=re.IGNORECASE)
    text = re.sub(r"\bШе\s+стаков", "Шестаков", text, flags=re.IGNORECASE)
    text = text.strip(" .;:-")
    if text.startswith(("«", '"')):
        text = text[1:].strip()
    if text.endswith('"'):
        text = text[:-1].strip()
    if text.endswith("»") and text.count("»") > text.count("«"):
        text = text[:-1].strip()
    if text.count("«") > text.count("»"):
        text += "»"
    return text


def same_normalized_value(left: Any, right: Any) -> bool:
    return normalize_match_text(str(left or "")) == normalize_match_text(str(right or ""))


def is_valid_customer(value: Any, quote: str, candidate_text: str) -> bool:
    text_value = normalize_text_value(value) or ""
    if not text_value:
        return False
    preferred_customer = extract_preferred_project_customer(candidate_text)
    if preferred_customer is not None:
        preferred_value, preferred_quote = preferred_customer
        if not same_normalized_value(text_value, preferred_value) and not can_override_customer_with_preferred(
            text_value, preferred_value, preferred_quote
        ):
            return False
    normalized_value = normalize_match_text(text_value)
    context = context_around_value(candidate_text, text_value, quote, radius=280)
    normalized_context = normalize_match_text(context)
    explicit_customer_match = re.search(
        r"за\s*казчик\s*[-:]\s*([^.\n;]+)",
        context,
        flags=re.IGNORECASE,
    )
    if explicit_customer_match:
        explicit_customer = extract_org_name(explicit_customer_match.group(1))
        if explicit_customer and not same_normalized_value(text_value, explicit_customer):
            if not any(marker in normalized_context for marker in ("застройщик", "технический заказчик", "инициатор")):
                return False
    if any(marker in normalized_context for marker in ("генеральной проектной организацией", "проектной организацией")) and not any(
        marker in normalized_context for marker in ("заказчик проектной документации", "застройщик", "инициатор")
    ):
        return False
    org_markers = (
        "ооо",
        "ао",
        "зао",
        "пао",
        "фгуп",
        "гбу",
        "гку",
        "фгбу",
        "фку",
        "муп",
        "ип ",
        "общество",
        "компания",
        "учреждение",
        "государственное",
        "федеральное",
        "муниципальное",
    )
    if not any(marker in normalized_value for marker in org_markers):
        return False
    if looks_like_address_or_contact(normalized_value) and not any(
        marker in normalized_value
        for marker in ("учреждение", "предприятие", "общество", "компания", "фгуп", "гбу", "гку", "фгбу", "фку")
    ):
        return False
    if looks_like_person_name(text_value):
        return False
    customer_markers = ("заказчик", "застройщик", "инициатор")
    non_customer_markers = (
        "проектировщик",
        "генеральная проектная организация",
        "генеральной проектной организацией",
        "проектной организацией",
        "генеральный проектировщик",
        "разработчик материалов",
        "разработчик овос",
        "подрядчик",
        "исполнитель работ",
    )
    nearest_role = nearest_role_before_value(candidate_text, text_value)
    if nearest_role == "non_customer":
        return False
    if nearest_role == "customer":
        return True
    has_customer_marker = any(marker in normalized_context for marker in customer_markers)
    has_non_customer_marker = any(marker in normalized_context for marker in non_customer_markers)
    if has_non_customer_marker and not has_customer_marker:
        return False
    return has_customer_marker or "заказчик" in normalize_match_text(candidate_text)


def is_valid_project_name(value: Any, quote: str, candidate_text: str) -> bool:
    text_value = normalize_text_value(value) or ""
    if not text_value:
        return False
    normalized_value = normalize_match_text(text_value)
    normalized_quote = normalize_match_text(quote)
    if any(
        marker in normalized_value
        for marker in (
            "проектно-изыскательск",
            "научно-исследовательск",
            "научно-техническ",
            "институт морского транспорта",
            "новоморниипроект",
            "генеральный проектировщик",
            "проектный институт",
            "центр технологии и безопасности",
            "разработчик",
            "проектировщик",
        )
    ):
        return False
    if normalized_value.startswith("проектная документация") and "реконструкц" not in normalized_value and "строительств" not in normalized_value:
        return False
    related_context_markers = (
        "строительства объектов по проекту",
        "объектами «",
        "увязке с существующим",
        "с учетом реализации проекта",
        "с учётом реализации проекта",
    )
    if any(marker in normalized_quote for marker in related_context_markers) and not any(
        marker in normalized_quote for marker in ("разработан", "цель данной работы", "данный проект")
    ):
        return False
    title_markers = (
        "реконструкц",
        "строительств",
        "техническое перевооружение",
        "модернизац",
        "устройство",
        "усиление",
        "линия отгрузки",
        "линий отгрузки",
        "эстакад",
        "обустройств",
        "экологическое обоснование",
        "поддержанию проектных глубин",
        "объект",
        "причал",
        "терминал",
        "комплекс",
    )
    return any(marker in normalized_value for marker in title_markers) or any(marker in normalized_quote for marker in title_markers)


def is_valid_work_type(value: Any, quote: str, candidate_text: str) -> bool:
    normalized_quote = normalize_match_text(quote)
    normalized_context = normalize_match_text(candidate_text[:1200])
    quote_key = re.sub(r"[^0-9a-zа-яё]+", " ", normalized_quote).strip()
    context_key = re.sub(r"[^0-9a-zа-яё]+", " ", normalized_context).strip()
    quote_work_type = normalize_work_type(None, quote)
    if quote_work_type == "unknown":
        return False
    generic_activity_lists = (
        "создание реконструкция и эксплуатация объектов",
        "создание реконструкция эксплуатация объектов",
        "создание реконструкц",
        "строительство реконструкция эксплуатация",
    )
    strong_markers = (
        "вид строительства",
        "настоящее строительство",
        "новое строительство",
        "строительство объекта",
        "строительство комплекса",
        "строительство логистического комплекса",
        "строительство перегрузочного комплекса",
        "строительство терминала",
        "строительство причала",
        "строительство проектируемого объекта",
        "данным проектом предусматривается",
        "проектом предусматривается",
        "наименование объекта",
        "проектная документация",
    )
    if any(marker in quote_key for marker in generic_activity_lists) and not any(
        marker in quote_key or marker in context_key for marker in strong_markers
    ):
        return False
    if normalize_work_type(value, quote) == "unknown":
        return False
    return True


def is_valid_object_type(value: Any, quote: str, candidate_text: str) -> bool:
    normalized = normalize_object_type(value)
    if normalized == "unknown":
        return False
    quote_text = normalize_match_text(quote)
    context = normalize_match_text(" ".join([quote, candidate_text[:1200]]))
    if not quote_text:
        return False
    project_level_markers = (
        "объект",
        "проект",
        "проектируем",
        "строительств",
        "реконструкц",
        "эксплуатац",
        "намечаем",
        "предусматривается",
        "в составе",
        "назначение",
    )
    local_aux_noise = (
        "компрессор",
        "насос",
        "электроснабж",
        "водоснабж",
        "канализац",
        "очистн",
        "система оповещ",
        "пожарн",
    )
    if any(marker in quote_text for marker in local_aux_noise) and not any(marker in context for marker in project_level_markers):
        return False
    if object_type_component_is_overridden_by_project_context(normalized, context):
        return False
    ship_operation_markers = (
        "причал",
        "причальн",
        "судопогруз",
        "судоразгруз",
        "отгрузк на суд",
        "погрузк на суд",
        "выгрузк с суд",
        "погрузочно разгрузочные работы на судах",
        "водный транспорт",
        "отгрузк на воду",
        "акватор",
    )
    if normalized == "terminal_complex":
        terminal_markers = (
            "терминал",
            "перегрузочный комплекс",
            "перевалочный комплекс",
            "портовый комплекс",
            "морской терминал",
            "портовый терминал",
        )
        background_listing_markers = (
            "в границах территории и акватории морского порта расположены",
            "в границах акватории морского порта расположены",
            "на территории и акватории морского порта расположены",
        )
        project_terminal_markers = (
            "объект",
            "проект",
            "деятельность",
            "перевал",
            "перегруз",
            "предназначен",
            "осуществляет",
            "хозяйственной деятельности",
            "грузовой терминал",
            "перегрузочный комплекс",
            "перевалочный комплекс",
        )
        if not any(marker in context for marker in terminal_markers):
            return False
        if any(marker in context for marker in background_listing_markers) and "расположены" in quote_text:
            return False
        if any(marker in context for marker in background_listing_markers) and not any(
            marker in quote_text for marker in project_terminal_markers
        ):
            return False
        if not any(marker in context for marker in project_terminal_markers):
            return False
        if "логистическ" in context and not any(marker in context for marker in ship_operation_markers):
            return False
        return True
    if normalized == "logistics_center":
        logistics_markers = ("логистическ", "распределительн")
        if not any(marker in context for marker in logistics_markers):
            return False
        if any(marker in context for marker in ship_operation_markers):
            return False
        return True
    markers_by_type = {
        "berth": ("причал", "причальная"),
        "cargo_front": ("грузовой фронт", "линия отгрузки", "линии отгрузки", "погрузочно-разгрузочный фронт"),
        "warehouse_or_storage": ("склад", "резервуар", "силос", "хранилищ", "элеватор"),
        "rail_infrastructure": ("железнодорож", "ж/д", "вагон", "подъездной путь"),
        "conveyor_infrastructure": ("конвейер", "транспортер", "галере", "линия отгрузки"),
        "dredging_area": ("дноуглуб", "акватор", "поддержание глубин", "выемк"),
        "hydrotechnical_structure": ("гидротехничес", "пирс", "мол", "дамба", "берегоукреп"),
        "bunkering_or_ship_supply": ("бункеров", "снабжение суд", "обслуживание суд", "портовая услуга"),
        "port_service_activity": (
            "портовая услуга",
            "обслуживание суд",
            "сервисная деятельность",
            "оказание услуг",
            "буксирное обеспечение",
            "швартов",
        ),
        "port_wide_infrastructure": ("общепорт", "портовая инфраструктура"),
        "shore_protection": ("берегоукреп", "защита берега", "берегозащит"),
        "non_typical": ("приплав", "нетипов", "полигон аквакультур", "аквакультур", "экологический мониторинг"),
    }
    markers = markers_by_type.get(normalized, ())
    if markers and not any(marker in context for marker in markers):
        return False
    return True


def object_type_component_is_overridden_by_project_context(normalized: str, context: str) -> bool:
    if normalized not in OBJECT_TYPE_COMPONENTS:
        return False
    project_level_type = normalize_object_type(context)
    if project_level_type in {"unknown", normalized}:
        return False
    if project_level_type == "terminal_complex":
        return True
    if project_level_type == "logistics_center" and normalized in {
        "cargo_front",
        "warehouse_or_storage",
        "rail_infrastructure",
        "conveyor_infrastructure",
    }:
        return True
    if project_level_type == "berth" and normalized in {
        "cargo_front",
        "warehouse_or_storage",
        "rail_infrastructure",
        "conveyor_infrastructure",
        "hydrotechnical_structure",
    }:
        return True
    if project_level_type in {"bunkering_or_ship_supply", "port_service_activity", "non_typical"}:
        return True
    return False


def is_valid_port(value: Any, quote: str, candidate_text: str) -> bool:
    text_value = normalize_text_value(value) or ""
    if not text_value:
        return False
    normalized_port = normalize_port_value(value, quote)
    if not normalized_port and is_known_port_name(value):
        normalized_port = normalize_text_value(value)
    if not normalized_port:
        return False
    if has_port_context(value, quote, candidate_text[:800]) and port_quote_supports_value(value, quote):
        return True
    return known_port_supported_by_project_context(normalized_port, quote, candidate_text)


def port_quote_supports_value(value: Any, quote: str) -> bool:
    normalized_port = normalize_port_value(value, quote)
    if not normalized_port:
        return False
    if normalize_known_port(value, quote) and quote_supports_port(normalized_port, quote):
        return True
    unknown = extract_unknown_port_phrase(value, quote)
    if unknown and normalize_match_text(unknown) == normalize_match_text(normalized_port):
        return quote_supports_port(normalized_port, quote)
    quote_key = normalize_port_match_text(quote)
    normalized_key = normalize_port_match_text(normalized_port)
    return bool(normalized_key and normalized_key in quote_key and has_port_context(quote))


def is_known_port_name(value: Any) -> bool:
    raw = normalize_text_value(value)
    if not raw:
        return False
    return normalize_known_port(raw, f"морской порт {raw}") is not None


def known_port_supported_by_project_context(port_name: str, quote: str, candidate_text: str) -> bool:
    if not is_known_port_name(port_name):
        return False
    combined = normalize_match_text(f"{quote} {candidate_text[:1200]}")
    port_key = normalize_match_text(port_name)
    if not port_key or port_key not in combined:
        return False
    return has_water_terminal_context(combined)


def has_water_terminal_context(text_key: str) -> bool:
    has_water_marker = any(
        marker in text_key
        for marker in (
            "морск",
            "акватори",
            "причал",
            "суд",
            "река",
            "водн",
            "перевалоч",
            "отгрузк",
            "погрузк",
        )
    )
    has_terminal_marker = any(marker in text_key for marker in ("терминал", "порт", "причал", "перевалоч"))
    return has_water_marker and has_terminal_marker


def normalize_port_value(value: Any, quote: str | None = None) -> str | None:
    raw = normalize_text_value(value)
    if not raw:
        return None
    canonical = normalize_known_port(raw, quote)
    if canonical:
        return canonical
    synthetic_canonical = normalize_known_port(raw, f"морской порт {raw}")
    if synthetic_canonical:
        return synthetic_canonical
    raw_key = normalize_match_text(raw)
    unknown = extract_unknown_port_phrase(None if raw_key in {"порт", "морской порт", "морского порта"} else raw, quote)
    if unknown:
        return unknown
    return None


def clean_port_name(value: str) -> str | None:
    name = re.split(r"[.;,\n]", value or "")[0]
    name = re.sub(r"\s+", " ", name).strip(" «»\"()")
    stop_words = (
        "осуществляется",
        "осуществляет",
        "расположен",
        "расположена",
        "расположено",
        "обгон",
        "установлены",
        "движение",
        "районы",
        "район",
        "судов",
        "акватории",
        "и",
        "на",
    )
    words = []
    for word in name.split():
        if word in stop_words:
            break
        words.append(word)
    return " ".join(words) if words else None


def is_valid_object_location(value: Any, quote: str, candidate_text: str) -> bool:
    text_value = normalize_text_value(value) or ""
    if not text_value:
        return False
    context = normalize_match_text(" ".join([str(value), quote, candidate_text[:1200]]))
    normalized_quote = normalize_match_text(quote)
    normalized_value = normalize_match_text(text_value)
    if any(marker in normalized_quote for marker in ("населенные пункты", "непосредственно примыкающие", "географическим объектам")):
        if "морского порта" not in normalized_quote and "акватория морского порта" not in normalized_quote:
            return False
    direct_location_markers = (
        "участок проектирования расположен",
        "участок проектирования располагается",
        "проектируемый объект расположен",
        "объект расположен",
        "рассматриваемый район проведения работ расположен",
        "район проведения работ расположен",
        "расположен в акваториях морского порта",
        "расположен в границах морского порта",
        "в границах морского порта",
        "на территории морского порта",
        "по адресу",
        "в административном отношении участок расположен",
        "территория проектирования",
    )
    broad_location_markers = ("мыс", "район", "море", "полуостров", "край")
    if any(marker in normalized_value for marker in broad_location_markers) and not any(
        marker in normalized_quote for marker in direct_location_markers
    ):
        return False
    noise = (
        "приаэродром",
        "особые условия использования",
        "оопт",
        "котр",
        "ключевой орнитолог",
        "водно-болот",
        "природный парк",
        "объекты культурного наследия",
        "кладбищ",
        "санитарно-защит",
        "зоны охраны",
        "место гнездования",
        "линьки",
        "кормеж",
        "кормёж",
        "миграции",
        "удалении",
        "населенные пункты",
        "непосредственно примыкающие",
        "контрольной точ",
        "расчетной точ",
        "расчётной точ",
        "точка мониторинга",
        "точки мониторинга",
        "место расположения контрольной",
        "место расположения расчетной",
        "место расположения расчётной",
        "место проведения исследования",
        "места отбора проб",
        "программа мониторинга",
        "аварийн",
        "чрезвычайной ситуации",
    )
    if any(marker in context for marker in noise):
        project_location_markers = (
            "участок проектирования расположен",
            "район проектирования расположен",
            "объект расположен",
            "рассматриваемый район проведения работ расположен",
            "район проведения работ расположен",
            "расположен в акваториях морского порта",
            "расположен в границах морского порта",
            "в границах морского порта",
            "на территории морского порта",
        )
        if not any(marker in context for marker in project_location_markers):
            return False
    return any(marker in context for marker in ("располож", "место", "адрес", "акватор", "участок", "участк", "земельн", "кадастров", "находится"))


def is_valid_cargo_type(value: Any, quote: str, candidate_text: str) -> bool:
    values = value if isinstance(value, list) else [value]
    normalized_values = [normalize_match_text(str(item or "")) for item in values]
    normalized_values = [item for item in normalized_values if item]
    if not normalized_values:
        return False
    if all(item in GENERIC_CARGO_VALUES for item in normalized_values):
        return False
    context = normalize_match_text(" ".join([quote, candidate_text[:1000]]))
    if any(item in {"мусор", "отход", "отходы"} for item in normalized_values):
        return False
    if "рыба" in normalized_values and any(marker in context for marker in ("аквакультур", "садк", "делев", "полигон")):
        direct_fish_cargo_markers = (
            "груз рыба",
            "грузов рыба",
            "перевалка рыбы",
            "перегрузка рыбы",
            "отгрузка рыбы",
            "грузооборот рыбы",
        )
        if not any(marker in context for marker in direct_fish_cargo_markers):
            return False
    historical_operation_markers = (
        "первый танкер",
        "для апробации технологического оборудования",
        "начата перевалка",
        "в сентябре того же года",
        "в июле 2012",
        "в 2008 году",
    )
    current_project_markers = (
        "реконструируемый терминал",
        "проектируемый объект",
        "номенклатура грузов",
        "общий годовой грузооборот",
        "предназначен для перевалки",
        "осуществляет хранение и перевалку",
    )
    if any(marker in context for marker in historical_operation_markers) and not any(
        marker in context for marker in current_project_markers
    ):
        return False
    cargo_context = any(
        marker in context
        for marker in (
            "груз",
            "зерн",
            "подсолнеч",
            "уголь",
            "контейнер",
            "нефт",
            "удобр",
            "перевал",
            "отгруз",
            "хранен",
            "насыпн",
            "наливн",
            "сух",
            "растительн",
            "масл",
            "шлак",
            "гипс",
            "песок",
            "пиломатериал",
            "деревообработ",
            "древесин",
        )
    )
    return cargo_context


def is_valid_cargo_capacity_quote(quote: str) -> bool:
    text = normalize_match_text(quote)
    if not text:
        return False
    if is_capacity_noise_quote(text):
        return False
    explicit_markers = (
        "в том числе",
        "из них",
        "из которых",
        "по грузам",
        "по видам груз",
        "номенклатура груз",
        "наименование груз",
        "грузооборот по",
        "грузооборот,",
        "грузооборот тонн",
        "грузооборот т",
        "перечень груз",
    )
    if any(marker in text for marker in explicit_markers):
        return True
    cargo_terms = (
        "зерн",
        "пшениц",
        "ячмен",
        "лен",
        "подсолнеч",
        "масличн",
        "уголь",
        "нефт",
        "мазут",
        "топливо судовое",
        "контейнер",
        "удобр",
        "металлопродукц",
        "железобетон",
        "инертн",
        "генеральн",
        "насыпн",
        "наливн",
        "сух",
        "шлак",
        "гипс",
        "щеб",
        "песок",
        "лес",
    )
    cargo_hits = sum(1 for marker in cargo_terms if marker in text)
    number_hits = len(re.findall(r"\d+(?:[\s\u00a0]\d{3})*(?:[,.]\d+)?", text))
    annual_unit = any(
        marker in text
        for marker in (
            "т/год",
            "тонн/год",
            "тонны/год",
            "тыс. тонн/год",
            "тыс тонн/год",
            "тонн в год",
            "тонны в год",
            "тонна в год",
            "teu/год",
            "дфэ/год",
            "контейнеров в год",
        )
    )
    if cargo_hits >= 1 and number_hits >= 1 and annual_unit:
        return True
    return cargo_hits >= 2 and number_hits >= 2


def is_valid_total_capacity_quote(quote: str) -> bool:
    text = normalize_match_text(quote)
    if not text:
        return False
    if is_capacity_noise_quote(text):
        return False
    if total_capacity_quote_is_local_component(text):
        return False
    if not total_capacity_quote_has_project_marker(text):
        return False
    general_port_markers = (
        "грузооборот морского порта",
        "грузооборот порта",
        "мощность морского порта",
        "мощность порта",
        "пропускная способность порта",
        "грузооборот всех терминалов",
        "у всех причалов",
    )
    local_project_markers = (
        "проектируем",
        "планируем",
        "плановый",
        "намечаем",
        "с учетом реализации проекта",
        "с учётом реализации проекта",
        "грузооборот объекта",
        "грузооборот комплекса",
        "грузооборот терминала",
        "проектная мощность",
    )
    if any(marker in text for marker in general_port_markers) and not any(
        marker in text for marker in local_project_markers
    ):
        return False
    return True


def total_capacity_quote_has_project_marker(text: str) -> bool:
    project_capacity_markers = (
        "проектная мощность",
        "мощность объекта",
        "мощность комплекса",
        "мощность предприятия",
        "фактическая мощность предприятия",
        "на существующее положение и перспективу",
        "производительность комплекса",
        "грузооборот объекта",
        "грузооборот комплекса",
        "грузооборот терминала",
        "общий годовой грузооборот",
        "общий расчетный грузооборот",
        "расчетный грузооборот",
        "проектный грузооборот",
        "планируемый грузооборот",
        "планируемый годовой грузооборот",
        "плановый грузооборот",
        "плановый годовой грузооборот",
        "годовой грузооборот",
        "планируемый годовой объем",
        "общий объем перевалки",
        "общий объём перевалки",
        "объем перевалки",
        "объём перевалки",
        "объем производимой продукции",
        "объём производимой продукции",
        "с учетом реализации проекта",
        "с учётом реализации проекта",
    )
    if any(marker in text for marker in project_capacity_markers):
        return True
    aggregate_short_markers = ("итого", "всего", "суммарн")
    capacity_words = ("грузооборот", "мощность", "перевалк", "тонн", "т/год", "teu", "дфэ")
    return any(marker in text for marker in aggregate_short_markers) and any(word in text for word in capacity_words)


def total_capacity_quote_is_local_component(text: str) -> bool:
    local_markers = (
        "на один причал",
        "на 1 причал",
        "одного причала",
        "по одному причалу",
        "для одного причала",
        "на одну линию",
        "одной линии",
        "на одну технологическую линию",
        "одной технологической линии",
        "производительность линии",
        "производительность линий",
        "производительность судопогруз",
        "производительность конвейер",
        "производительность крана",
        "пропускная способность причального фронта",
        "пропускная способность причала",
        "пропускная способность грузового фронта",
        "расчетная пропускная способность причального фронта",
        "расчётная пропускная способность причального фронта",
    )
    override_markers = (
        "общий",
        "общая",
        "всего",
        "итого",
        "суммарн",
        "объекта",
        "комплекса",
        "терминала",
        "с учетом реализации проекта",
        "с учётом реализации проекта",
    )
    return any(marker in text for marker in local_markers) and not any(marker in text for marker in override_markers)


def is_capacity_noise_quote(text: str) -> bool:
    auxiliary_markers = (
        "компрессор",
        "насос",
        "кран",
        "вибратор",
        "электродвигател",
        "трансформатор",
        "квт",
        "мпа",
        "м3/мин",
        "м3 / мин",
        "л.с.",
    )
    if any(marker in text for marker in auxiliary_markers):
        return True
    daily_or_hourly = ("суточ", "сутки", "т/сут", "тонн в сутки", "т/ч", "тонн/ч", "часовая")
    annual_markers = ("год", "годов", "т/год", "тонн в год", "teu/год", "дфэ/год")
    if any(marker in text for marker in daily_or_hourly) and not any(marker in text for marker in annual_markers):
        return True
    storage_or_dimension_markers = (
        "длина причала",
        "ширина",
        "отметка дна",
        "отметка верха",
        "глубина",
        "осадка",
        "площадь склада",
        "емкость склада",
        "объем склада",
        "вместимость склада",
        "емкость резервуар",
        "объем резервуар",
        "вместимость резервуар",
    )
    project_throughput_markers = ("грузооборот", "проектная мощность", "тонн/год", "т/год", "тонн в год", "teu", "дфэ")
    if any(marker in text for marker in storage_or_dimension_markers) and not any(
        marker in text for marker in project_throughput_markers
    ):
        return True
    environmental_markers = (
        "валовый выброс",
        "выброс (т/год)",
        "отход",
        "загрязняющ",
        "ущерб рыбным",
        "биомасса",
    )
    if any(marker in text for marker in environmental_markers) and not any(
        marker in text for marker in project_throughput_markers
    ):
        return True
    return False


def answer_quote_is_relevant(topic: str, quote: str) -> bool:
    normalized_quote = normalize_match_text(quote)
    if topic == "dredging":
        strict_markers = ("дноуглуб", "черпан", "выемк", "извлечени", "поддержание глубин", "углублени", "водных подходов")
        return bool(normalized_quote) and any(marker in normalized_quote for marker in strict_markers)
    if topic == "existing_infrastructure":
        existing_markers = (
            "существующ",
            "действующ",
            "имеющ",
            "ранее построенн",
            "подключение к существующ",
        )
        infrastructure_markers = (
            "причал",
            "терминал",
            "склад",
            "силос",
            "зернохранилищ",
            "конвейер",
            "эстакад",
            "железнодорож",
            "ж/д",
            "инженерн",
            "сеть",
            "коммуникац",
            "сооружен",
        )
        return any(marker in normalized_quote for marker in existing_markers) and any(
            marker in normalized_quote for marker in infrastructure_markers
        )
    if topic == "project_composition":
        composition_markers = (
            "проектом предусматривается",
            "предусматривается строительство",
            "предусматривается реконструкция",
            "в составе",
            "эстакада",
            "линия отгрузки",
            "блок-модуль",
            "трансформаторная подстанция",
        )
        if any(marker in normalized_quote for marker in composition_markers):
            return True
    markers = ANSWER_TOPIC_MARKERS.get(topic, ())
    return bool(normalized_quote) and any(marker in normalized_quote for marker in markers)


def answer_quote_is_too_short(quote: str) -> bool:
    normalized_quote = normalize_match_text(quote)
    tokens = re.findall(r"[a-zа-я0-9]{3,}", normalized_quote)
    return len(normalized_quote) < 28 or len(tokens) < 3


def answer_quote_is_noise(topic: str, quote: str, candidate_text: str = "") -> bool:
    normalized_quote = normalize_match_text(quote)
    markers = ANSWER_TOPIC_NOISE_MARKERS.get(topic, ())
    if any(marker in normalized_quote for marker in markers):
        return True
    if answer_quote_is_environmental_impact_noise(topic, quote, candidate_text):
        return True
    if topic == "equipment":
        normalized_context = normalize_match_text(f"{quote} {candidate_text}")
        if any(
            marker in normalized_context
            for marker in (
                "потребность на строительство",
                "источников выбросов загрязняющих веществ",
                "неорганизованные источники выбросов",
            )
        ):
            return True
    if topic == "technology" and any(marker in normalized_quote for marker in ("ндт", "эмисси", "наилучш", "предотвращение загрязн")):
        return True
    if topic == "dredging" and not answer_quote_is_relevant(topic, quote):
        return True
    if topic == "dredging" and "объекты по проекту" in normalized_quote:
        return True
    if topic == "dredging" and "проведение дноуглубительных работ акваторий причалов и водных подходов" in normalized_quote:
        project_specific_markers = (
            "не предусмотр",
            "не требуется",
            "необходимо",
            "проектируемые работы",
            "подлежащих дноуглублению",
            "производство дноуглубления",
            "поддержанию проектных глубин",
            "ремонт",
            "объем",
            "объём",
            "площадь",
            "извлекаемый грунт",
        )
        if not any(marker in normalized_quote for marker in project_specific_markers):
            return True
    if topic == "service_activity" and "услуги по перевалк" in normalized_quote and not any(
        marker in normalized_quote for marker in ("бункеров", "снабжен", "обслуживание суд", "портовыми услуг")
    ):
        return True
    if topic == "project_composition" and any(
        marker in normalized_quote
        for marker in (
            "общественных обсуждений",
            "общественные обсуждения",
            "общественностью",
            "замечания и предложения",
        )
    ):
        composition_markers = (
            "проектом предусматривается",
            "предусматривается строительство",
            "предусматривается реконструкция",
            "в составе объекта",
            "в состав объекта",
            "проектируемые сооружения",
            "перечень зданий",
            "перечень сооружений",
        )
        if not any(marker in normalized_quote for marker in composition_markers):
            return True
    if topic == "operational_limits" and "дорожный знак ограничения скорости" in normalized_quote:
        return True
    if topic == "operational_limits" and "категория негативного воздействия" in normalized_quote:
        return True
    if topic == "berths" and any(marker in normalized_quote for marker in ("якорная стоянка", "район ожидания", "правила стоянки судов")):
        return "причал" not in normalized_quote
    if topic == "berths" and any(
        marker in normalized_quote for marker in ("технические отчеты по результатам инженерных изысканий", "технические отчеты")
    ):
        berth_detail_markers = (
            "конструктивный тип",
            "длина",
            "ширина",
            "отметка дна",
            "глубина",
            "тип фундамента",
            "реконструкция причала",
            "новая лицевая стенка",
        )
        if not any(marker in normalized_quote for marker in berth_detail_markers):
            return True
    return False


def answer_quote_is_environmental_impact_noise(topic: str, quote: str, candidate_text: str = "") -> bool:
    if topic not in {"equipment", "rail", "technology"}:
        return False
    normalized_quote = normalize_match_text(quote)
    normalized_context = normalize_match_text(f"{quote} {candidate_text[:1200]}")
    environmental_impact_markers = (
        "прогнозная оценка воздейств",
        "воздействие физических факторов",
        "физических факторов",
        "вибрационное воздействие",
        "акустическое воздействие",
        "шумовое воздействие",
        "электромагнитное воздействие",
        "источниками вибрационного воздействия",
        "источником вибрационного воздействия",
        "источниками шумового воздействия",
        "источником шумового воздействия",
        "источники выбросов",
        "источников выбросов",
        "загрязняющих веществ",
        "атмосферный воздух",
        "негативного воздействия",
        "воздействия на окружающую среду",
        "воздействие на окружающую среду",
    )
    if not any(marker in normalized_context for marker in environmental_impact_markers):
        return False
    source_of_impact_markers = (
        "источниками",
        "источником",
        "является",
        "являются",
        "воздействия",
        "выбросов",
        "загрязняющих",
        "шум",
        "вибрац",
    )
    if not any(marker in normalized_quote for marker in source_of_impact_markers):
        return False
    project_design_markers_by_topic = {
        "rail": (
            "проектом предусматривается строительство",
            "предусматривается строительство подъездного",
            "подъездной железнодорожный путь",
            "железнодорожный путь необщего пользования",
            "железнодорожная инфраструктура",
            "подача вагонов",
        ),
        "equipment": (
            "проектом предусматривается",
            "проектом предусмотрено",
            "в составе комплекса",
            "основное технологическое оборудование",
            "перегрузочное оборудование",
            "судопогрузочная машина",
            "конвейер",
        ),
        "technology": (
            "технологическая схема",
            "технологический процесс",
            "перевалка",
            "перегрузка",
            "погрузка",
            "отгрузка",
            "выгрузка",
            "борт-борт",
            "борт в борт",
        ),
    }
    project_markers = project_design_markers_by_topic.get(topic, ())
    return not any(marker in normalized_quote for marker in project_markers)


def answer_value_supported_by_quote(value: Any, quote: str) -> bool:
    value_text = normalize_match_text(str(value or ""))
    quote_text = normalize_match_text(quote)
    if not value_text or not quote_text:
        return False
    if "не предусмотр" in value_text and "не предусмотр" in quote_text:
        return True
    value_tokens = [token for token in re.findall(r"[a-zа-я0-9]{4,}", value_text) if token not in {"проект", "объект", "данные"}]
    if not value_tokens:
        return True
    hits = sum(1 for token in value_tokens if token in quote_text)
    return hits >= max(1, min(2, len(value_tokens)))


def context_around_value(source_text: str, value: str, quote: str, radius: int = 240) -> str:
    source = source_text or ""
    value_norm = normalize_match_text(value)
    source_norm = normalize_match_text(source)
    value_pos = source_norm.find(value_norm)
    if value_pos >= 0:
        return source[max(0, value_pos - radius) : value_pos + len(value) + radius]
    quote_norm = normalize_match_text(quote)
    quote_pos = source_norm.find(quote_norm)
    if quote_pos >= 0:
        return source[max(0, quote_pos - radius) : quote_pos + len(quote) + radius]
    return quote or source[: radius * 2]


def nearest_role_before_value(source_text: str, value: str) -> str | None:
    source = normalize_match_text(source_text)
    value_norm = normalize_match_text(value)
    pos = source.find(value_norm)
    if pos < 0:
        return None
    before = source[max(0, pos - 500) : pos]
    roles: list[tuple[int, str]] = []
    for marker in ("заказчик", "застройщик", "инициатор"):
        marker_pos = before.rfind(marker)
        if marker_pos >= 0:
            roles.append((marker_pos, "customer"))
    for marker in (
        "генеральный проектировщик",
        "генеральная проектная организация",
        "генеральной проектной организацией",
        "проектной организацией",
        "проектировщик",
        "разработчик материалов",
        "разработчик овос",
        "подрядчик",
        "исполнитель работ",
    ):
        marker_pos = before.rfind(marker)
        if marker_pos >= 0:
            roles.append((marker_pos, "non_customer"))
    if not roles:
        return None
    roles.sort(key=lambda item: item[0], reverse=True)
    return roles[0][1]


def looks_like_address_or_contact(normalized_value: str) -> bool:
    address_markers = ("ул.", "улиц", "дом", "тел", "факс", "г.", "город", "край", "область", "пом.", "кабинет")
    if any(marker in normalized_value for marker in address_markers):
        return True
    return sum(ch.isdigit() for ch in normalized_value) >= 5


def looks_like_person_name(value: str) -> bool:
    words = [item for item in re.split(r"\s+", str(value).strip()) if item]
    if len(words) < 2 or len(words) > 4:
        return False
    if any(marker in value.lower() for marker in ("ооо", "ао", "зао", "пао", "фгуп")):
        return False
    capitalized = sum(1 for word in words if word[:1].isupper())
    return capitalized >= 2


def normalize_object_type(value: Any) -> str:
    text = normalize_match_text(str(value or ""))
    aliases = {
        "terminal_or_cargo_complex": "terminal_complex",
        "berth_or_berth_front": "berth",
        "port_common_infrastructure": "port_wide_infrastructure",
    }
    if text in aliases:
        return aliases[text]
    if text in OBJECT_TYPE_ALLOWED:
        return text
    if "искусственн" in text and "земельн" in text and "участ" in text:
        return "non_typical"
    if "приплав" in text:
        return "non_typical"
    if any(marker in text for marker in ("дноуглуб", "черпани", "поддержание глубин", "поддержание проектных глубин", "поддержанию проектных глубин")):
        return "dredging_area"
    if "эстакад" in text and ("линия отгрузки" in text or "линии отгрузки" in text):
        return "conveyor_infrastructure"
    if "складк" in text and not any(marker in text for marker in ("склад ", "склада", "склады", "складской", "хранен", "резервуар", "силос", "хранилищ")):
        return "unknown"
    if "полигон аквакультур" in text or "аквакультур" in text:
        return "non_typical"
    if "буксирное обеспечение" in text or "швартов" in text or "оказание услуг" in text:
        return "port_service_activity"
    if "топливо судовое" in text or "бункеров" in text or "рейдовая перегруз" in text or "танкер-челнок" in text:
        return "bunkering_or_ship_supply"
    if (
        "нефтепродукт" in text
        and ("внутренних морских вод" in text or "судоходн" in text or "борт-борт" in text or "борт в борт" in text)
        and "терминал" not in text
    ):
        return "bunkering_or_ship_supply"
    project_level = classify_project_level_object_type(text)
    if project_level != "unknown":
        return project_level
    mapping = [
        ("bunkering_or_ship_supply", ("бункеров", "снабжение суд")),
        (
            "port_service_activity",
            (
                "портовая услуга",
                "обслуживание судов",
                "сервисная деятельность",
                "оказание услуг",
                "буксирное обеспечение",
                "швартов",
            ),
        ),
        ("terminal_complex", ("терминал", "перегрузочный комплекс", "портовый комплекс")),
        ("logistics_center", ("логистическ", "распределительн")),
        ("dredging_area", ("дноуглуб", "черпани", "поддержание глубин")),
        ("shore_protection", ("берегоукреп", "защита берега", "берегозащит")),
        ("port_wide_infrastructure", ("общепорт", "портовая инфраструктура")),
        ("berth", ("причал", "причальная", "причальн")),
        ("non_typical", ("приплав", "нетипов", "полигон аквакультур", "аквакультур", "экологический мониторинг")),
        ("cargo_front", ("грузовой фронт", "погрузочно-разгрузочный фронт", "линия отгрузки", "линии отгрузки")),
        ("warehouse_or_storage", ("склад", "резервуар", "силос", "хранилищ")),
        ("rail_infrastructure", ("железнодорож", "ж/д", "вагон", "подъездной путь")),
        ("conveyor_infrastructure", ("конвейер", "транспортер", "галерея", "эстакад")),
        ("hydrotechnical_structure", ("пирс", "мол", "дамба", "гидротехничес")),
    ]
    for target, markers in mapping:
        if any(marker in text for marker in markers):
            return target
    return "unknown"


def object_type_has_logistics_context(text: str) -> bool:
    logistics_markers = (
        "логистическ",
        "транспортно-логистическ",
        "терминально-логистическ",
        "распределительн",
        "складской комплекс",
        "складской терминал",
        "логистический комплекс",
        "логистический терминал",
        "логистический центр",
        "распределительный центр",
        "распределительный терминал",
    )
    if any(marker in text for marker in logistics_markers):
        return True
    if "терминал" in text and any(marker in text for marker in ("складск", "сухопутн", "распределени")):
        return True
    return False


def object_type_has_ship_or_berth_context(text: str) -> bool:
    probe = text
    for negated_marker in (
        "без причалов",
        "без причала",
        "без причальных сооружений",
        "без судовых операций",
        "без судоходных операций",
        "и судовых операций",
        "судовые операции не предусмотрены",
        "причалы не предусмотрены",
        "причал не предусмотрен",
    ):
        probe = probe.replace(negated_marker, " ")
    probe = re.sub(r"без\s+[^.]{0,90}?(?:причал\w*|суд\w*|судов\w*)[^.]{0,90}?(?:операц\w*)?", " ", probe)
    strong_ship_markers = (
        "причал",
        "причальн",
        "судопогруз",
        "судоразгруз",
        "судн",
        "судов",
        "погрузк на суд",
        "отгрузк на суд",
        "отгрузк на воду",
        "выгрузк с суд",
        "на воду",
        "рейдов",
        "акватор",
        "морской терминал",
        "портовый терминал",
        "портовый комплекс",
    )
    if any(marker in probe for marker in strong_ship_markers):
        return True
    handling_markers = ("перевалк", "перегрузк")
    port_context_markers = ("морск", "порт", "причал", "суд", "акватор", "рейд", "на воду")
    return any(marker in probe for marker in handling_markers) and any(
        marker in probe for marker in port_context_markers
    )


def classify_project_level_object_type(text: str) -> str:
    if not text:
        return "unknown"
    terminal_markers = (
        "терминал",
        "перегрузочный комплекс",
        "перевалочный комплекс",
        "портовый комплекс",
        "грузовой комплекс",
        "рейдовый перегрузочный комплекс",
    )
    berth_markers = (
        "причал",
        "причальное сооружение",
        "причальный фронт",
    )
    dredging_markers = ("дноуглуб", "черпани", "поддержание глубин", "выемк")
    shore_markers = ("берегоукреп", "берегозащит", "защита берега")

    has_logistics_context = object_type_has_logistics_context(text)
    has_ship_or_berth_context = object_type_has_ship_or_berth_context(text)

    if has_logistics_context and not has_ship_or_berth_context:
        return "logistics_center"
    if any(marker in text for marker in terminal_markers):
        if has_logistics_context and not has_ship_or_berth_context:
            return "logistics_center"
        return "terminal_complex"
    if any(marker in text for marker in berth_markers):
        return "berth"
    if any(marker in text for marker in dredging_markers):
        return "dredging_area"
    if any(marker in text for marker in shore_markers):
        return "shore_protection"
    return "unknown"


def normalize_work_type(value: Any, quote: str | None = None) -> str:
    quote_text = normalize_match_text(quote or "")
    if any(
        marker in quote_text
        for marker in (
            "ремонтное дноуглуб",
            "эксплуатационное дноуглуб",
            "поддержание глубин",
            "поддержание проектных глубин",
            "поддержанию проектных глубин",
        )
    ):
        return "dredging_maintenance"
    current_activity_markers = (
        "обоснование хозяйственной деятельности",
        "хозяйственная деятельность",
        "деятельность по эксплуатации",
        "техническому обслуживанию",
        "текущий и капитальный ремонт",
        "ларн",
        "пларн",
        "млрн",
        "план ликвидации аварийных разливов",
        "план предупреждения и ликвидации разливов",
    )
    if any(marker in quote_text for marker in current_activity_markers):
        return "current_activity"
    if has_capacity_expansion_context(quote_text):
        return "capacity_expansion"
    if any(marker in quote_text for marker in ("реконструк", "модернизац", "техническое перевооруж")):
        return "reconstruction"
    if any(marker in quote_text for marker in ("увеличение мощ", "расширение мощ", "увеличение грузооборот", "повышение пропуск")):
        return "capacity_expansion"
    if any(
        marker in quote_text
        for marker in (
            "создание искусственного земельного участка",
            "формирование искусственного земельного участка",
            "для строительства объекта",
            "новое строительство",
            "предусмотрено строительство",
            "строительство нового",
            "создание нового",
            "строительство объекта",
            "строительство комплекса",
            "строительство логистического комплекса",
            "строительство перегрузочного комплекса",
            "строительство терминала",
            "строительство причала",
            "строительство проектируемого объекта",
        )
    ):
        return "new_construction"
    text = normalize_match_text(str(value or ""))
    if any(marker in text for marker in ("создание искусственного земельного участка", "формирование искусственного земельного участка", "для строительства объекта")):
        return "new_construction"
    if any(marker in text for marker in ("ремонтное дноуглуб", "эксплуатационное дноуглуб", "поддержание глубин", "поддержание проектных глубин")):
        return "dredging_maintenance"
    if any(marker in text for marker in current_activity_markers):
        return "current_activity"
    if text in WORK_TYPE_ALLOWED:
        return text
    if has_capacity_expansion_context(text):
        return "capacity_expansion"
    if any(marker in text for marker in ("увеличение мощ", "расширение мощ", "увеличение грузооборот", "повышение пропуск")):
        return "capacity_expansion"
    if any(
        marker in text
        for marker in (
            "новое строительство",
            "предусмотрено строительство",
            "строительство нового",
            "создание нового",
            "строительство объекта",
            "строительство комплекса",
            "строительство логистического комплекса",
            "строительство перегрузочного комплекса",
            "строительство терминала",
            "строительство причала",
            "строительство проектируемого объекта",
        )
    ):
        return "new_construction"
    if any(marker in text for marker in ("реконструк", "модернизац", "техническое перевооруж")):
        return "reconstruction"
    if any(marker in text for marker in ("ремонтное дноуглуб", "эксплуатационное дноуглуб", "поддержание глубин")):
        return "dredging_maintenance"
    if any(marker in text for marker in ("эксплуатац", "текущая деятельность", "действующий объект", "существующая деятельность")):
        return "current_activity"
    return "unknown"


def has_capacity_expansion_context(text: str) -> bool:
    normalized = normalize_match_text(text)
    if not normalized:
        return False
    if re.search(r"\b\d+\s*(?:я|ая|а)?\s+очередь\s+расширен", normalized):
        return True
    explicit_markers = (
        "очередь расширения",
        "этап расширения",
        "расширение терминала",
        "расширения терминала",
        "расширение перегрузочного комплекса",
        "расширения перегрузочного комплекса",
        "расширение портового комплекса",
        "расширения портового комплекса",
        "развитие мощности",
        "развитие производительности",
        "увеличение мощности",
        "расширение мощности",
        "увеличение грузооборот",
        "повышение пропуск",
    )
    if any(marker in normalized for marker in explicit_markers):
        return True
    return bool(
        re.search(r"\bрасширен\w+\s+[^.]{0,80}(?:терминал|комплекс|мощност|грузооборот|производительн)", normalized)
    )


def normalize_capacity_value(value: Any, quote: str | None = None) -> dict[str, Any] | None:
    value_text = normalize_match_text(str(value or ""))
    quote_text = normalize_match_text(quote or "")
    quote_daily_or_hourly = any(
        marker in quote_text for marker in ("суточ", "сутки", "сут.", "т/сут", "тонн в сутки", "т/ч", "тонн/ч", "часов", "часовая")
    )
    quote_annual = any(marker in quote_text for marker in ("год", "годов", "т/год", "тонн в год", "teu/год", "дфэ/год"))
    if quote_daily_or_hourly and not quote_annual:
        return None
    text = value_text if find_capacity_number_match(value_text) else quote_text
    if not re.search(r"\d", text):
        text = normalize_match_text(" ".join(part for part in (str(value or ""), quote or "") if part))
    number_match = find_capacity_number_match(text)
    if not number_match:
        return None
    daily_or_hourly = any(marker in text for marker in ("суточ", "сутки", "сут.", "т/сут", "тонн в сутки", "т/ч", "тонн/ч", "часов", "часовая"))
    annual = any(marker in text for marker in ("год", "годов", "т/год", "тонн в год", "teu/год", "дфэ/год"))
    if daily_or_hourly and not annual:
        return None
    number_text = re.sub(r"[\s\u00a0]+", "", number_match.group("number")).replace(",", ".")
    number = float(number_text)
    unit = None
    normalized_value = number
    unit_context = text[number_match.start() : min(len(text), number_match.end() + 80)]
    scale_word = number_match.groupdict().get("scale") or ""
    if re.search(r"\b(teu|дфэ)\b", unit_context):
        unit = "teu_per_year"
    elif re.search(r"\b(контейнер|штук|шт\.?)\b", unit_context):
        unit = "containers_per_year"
    elif "млн" in scale_word and re.search(r"\b(т|тонн|тонна|тонны)\b", unit_context):
        unit = "thousand_tons_per_year"
        normalized_value = number * 1000
    elif re.search(r"(тыс\.?|тысяч)", scale_word) and re.search(r"\b(т|тонн|тонна|тонны)\b", unit_context):
        unit = "thousand_tons_per_year"
    elif re.search(r"\b(т|тонн|тонна|тонны)\b", unit_context):
        unit = "thousand_tons_per_year"
        normalized_value = number / 1000
    if unit is None:
        return None
    return {
        "raw": normalize_text_value(value),
        "value": normalized_value,
        "unit": unit,
        "source_text": normalize_text_value(quote),
    }


def find_capacity_number_match(text: str) -> re.Match[str] | None:
    number = r"(?P<number>\d+(?:[\s\u00a0]\d{3})+(?:[,.]\d+)?|\d+(?:[,.]\d+)?)"
    scale = r"(?P<scale>млн\.?|тыс\.?|тысяч)?"
    unit = r"(?:teu|дфэ|контейнер(?:ов)?|шт(?:\.|ук)?|т\.?/?год|тонн(?:а|ы|н)?(?:\s+в\s+год)?|(?<![а-яa-z])т(?![а-яa-z]))"
    direct_pattern = re.compile(number + r"\s*" + scale + r"\s*" + unit, flags=re.IGNORECASE)
    direct_matches = list(direct_pattern.finditer(text))
    if direct_matches:
        return direct_matches[0]
    unit_before_pattern = re.compile(
        scale + r"\s*" + unit + r"(?:\s+в\s+год)?\)?\s*[:\-]\s*" + number,
        flags=re.IGNORECASE,
    )
    unit_before_matches = list(unit_before_pattern.finditer(text))
    if unit_before_matches:
        return unit_before_matches[0]
    return None


def quote_is_contained(quote: str, source_text: str) -> bool:
    normalized_quote = normalize_quote_text(quote)
    normalized_source = normalize_quote_text(source_text)
    if not normalized_quote:
        return False
    if normalized_quote in normalized_source:
        return True
    return quote_is_soft_contained(normalized_quote, normalized_source)


def quote_is_soft_contained(normalized_quote: str, normalized_source: str) -> bool:
    if len(normalized_quote) < 70 or len(normalized_source) < 70:
        return False
    quote_tokens = quote_match_tokens(normalized_quote)
    if len(quote_tokens) < 8:
        return False
    source_tokens = set(quote_match_tokens(normalized_source))
    if not source_tokens:
        return False
    hits = sum(1 for token in quote_tokens if token in source_tokens)
    return hits / len(quote_tokens) >= 0.74


def quote_match_tokens(text: str) -> list[str]:
    stopwords = {
        "для",
        "или",
        "при",
        "что",
        "как",
        "это",
        "его",
        "она",
        "они",
        "под",
        "над",
        "между",
        "лист",
        "дата",
        "подп",
        "изм",
        "кол",
    }
    return [token for token in re.findall(r"[a-zа-яё0-9]{3,}", text) if token not in stopwords]


def normalize_quote_text(text: str) -> str:
    clean = str(text or "").lower().replace("ё", "е")
    clean = re.sub(r"([а-яa-z])-\s+([а-яa-z])", r"\1\2", clean)
    clean = re.sub(r"\s+", " ", clean)
    clean = re.sub(r"(?<=\d)\s+(?=\d)", "", clean)
    clean = normalize_common_ocr_splits(clean)
    clean = re.sub(r"[«»\"'`]", "", clean)
    return clean.strip()


def normalize_match_text(text: str) -> str:
    clean = normalize_quote_text(text)
    clean = clean.replace("–", "-").replace("—", "-")
    return clean


def normalize_common_ocr_splits(text: str) -> str:
    clean = str(text or "")
    replacements = (
        (r"\bг\s+од\b", "год"),
        (r"\bт\s*/\s*г\s+од\b", "т/год"),
        (r"\bтонн\s*/\s*г\s+од\b", "тонн/год"),
        (r"\bмлн\s*\.\s*тонн\b", "млн тонн"),
        (r"\bрасп\s+олож", "располож"),
        (r"\bпроизводительно\s+сть", "производительност"),
        (r"\bза\s+казчик\b", "заказчик"),
        (r"\bор\s+ганизац", "организац"),
        (r"\bморск\s+ой\b", "морской"),
        (r"\bморск\s+ого\b", "морского"),
        (r"\bтаманск\s+ое\b", "таманское"),
        (r"\bше\s+стаков", "шестаков"),
    )
    for pattern, repl in replacements:
        clean = re.sub(pattern, repl, clean, flags=re.IGNORECASE)
    return clean
