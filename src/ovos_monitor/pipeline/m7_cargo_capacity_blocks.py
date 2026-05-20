# -*- coding: utf-8 -*-
from __future__ import annotations

import hashlib
import json
import re
import sqlite3
from dataclasses import asdict, dataclass
from typing import Any

from ovos_monitor.pipeline.m7_retrieval import (
    STRUCTURED_CAPACITY_MARKERS,
    STRUCTURED_CARGO_MARKERS,
    STRUCTURED_LIST_MARKERS,
    STRUCTURED_NOISE_MARKERS,
    STRUCTURED_UNIT_RE,
    filter_rows_for_retrieval,
    load_neighbor_rows,
    load_source_chunk_rows,
    normalize_for_match,
    normalize_section_path,
    parse_text_quality_flags,
    row_get,
)


BLOCK_KINDS = {
    "cargo_nomenclature",
    "total_capacity",
    "per_cargo_capacity",
    "mixed_cargo_capacity",
    "weak_candidate",
}

HEADING_MARKERS = (
    "номенклатура грузов",
    "номенклатура перегружаемых грузов",
    "производственная программа",
    "сведения о планируемой перевалке грузов",
    "грузооборот",
    "проектная мощность",
    "планируемый грузооборот",
    "основные проектные решения",
    "описание планируемой деятельности",
    "описание технических решений",
)

AGGREGATE_CAPACITY_MARKERS = (
    "общий",
    "общая",
    "всего",
    "итого",
    "проектная мощность",
    "проектный грузооборот",
    "расчетный грузооборот",
    "расчётный грузооборот",
    "планируемый грузооборот",
    "планируемый годовой грузооборот",
    "плановый грузооборот",
    "плановый годовой грузооборот",
    "общий объем перевалки",
    "общий объём перевалки",
    "суммарный грузооборот",
    "объем производимой продукции",
    "объём производимой продукции",
    "грузооборот объекта",
    "грузооборот комплекса",
    "грузооборот терминала",
)

TABLE_CONTINUATION_MARKERS = (
    "в том числе",
    "в т.ч",
    "из них",
    "из которых",
    "по видам грузов",
    "перечень",
    ";",
    " - ",
    " – ",
)

SPECIFIC_CARGO_MARKERS = (
    "зерн",
    "масличн",
    "подсолнеч",
    "нефтепродукт",
    "нефт",
    "мазут",
    "топлив",
    "удобрен",
    "контейнер",
    "teu",
    "дфэ",
    "инертн",
    "металлопродукц",
    "железобетон",
    "песок",
    "гипс",
    "шлак",
    "уголь",
    "цемент",
    "лес",
    "пиломатериал",
    "руда",
    "клинкер",
    "сера",
    "масло",
    "насыпн",
    "наливн",
    "генеральн",
    "водных биологических ресурсов",
)

PREFERRED_CONTEXT_MARKERS = (
    "section_primary:capacity",
    "section_primary:cargo",
    "section_first;section_block;capacity_markers",
    "производственная программа",
    "номенклатура продукции",
    "номенклатура грузов",
    "сведения о планируемой перевалке",
    "сведения о продукции проектируемого объекта",
    "описание планируемой деятельности",
    "описание технических решений",
    "характеристика перегружаемых грузов",
)

WEAK_CONTEXT_MARKERS = (
    "section_primary:berths",
    "section_primary:location",
    "section_primary:vessels",
    "section_primary:equipment",
    "section_secondary_evidence:vessels",
    "обоснование принимаемого класса гидротехнических сооружений",
    "характеристика гтс",
    "год постройки",
    "конструктивный тип сооружения",
    "оборудование причалов",
)

EQUIPMENT_UNIT_MARKERS = (
    "С‚/С‡",
    "Рј3/РјРёРЅ",
    "РјВі/РјРёРЅ",
    "РєРІС‚",
    "РјРїР°",
    "С‡РµР»/С‡Р°СЃ",
    "С‚/СЃСѓС‚",
    "РїСЂРѕРёР·РІРѕРґРёС‚РµР»СЊРЅРѕСЃС‚СЊ РґРѕ",
)

CAPACITY_VALUE_RE = re.compile(
    r"(?P<value>\d[\d\s\u00a0]*(?:[,.]\d+)?)\s*"
    r"(?P<unit>(?:млн\.?|тыс\.?|тысяч)?\s*(?:тонн(?:а|ы)?|т\.?|дфэ|teu|контейнер(?:ов|ы)?|шт\.?)"
    r"(?:\s*\.?\s*/?\s*(?:год|в\s+год))?)",
    flags=re.IGNORECASE,
)

PER_CARGO_ROW_RE = re.compile(
    r"(?P<cargo>[А-Яа-яЁёA-Za-z][^;\n:]{2,120}?)\s*(?:[-–—]|:)\s*"
    r"(?:до|не\s+менее|около|порядка)?\s*"
    r"(?P<value>\d[\d\s\u00a0]*(?:[,.]\d+)?)\s*"
    r"(?P<unit>(?:млн\.?|тыс\.?|тысяч)?\s*(?:тонн(?:а|ы)?|т\.?|дфэ|teu|контейнер(?:ов|ы)?|шт\.?)"
    r"(?:\s*\.?\s*/?\s*(?:год|в\s+год))?)",
    flags=re.IGNORECASE,
)

STOP_TOPIC_MARKERS = (
    "выброс",
    "сброс",
    "отход",
    "загрязняющ",
    "биоразнообраз",
    "растительный мир",
    "животный мир",
    "организация строительства",
    "нормативные ссылки",
    "перечень норматив",
    "компрессор",
    "насос",
    "производительность насоса",
    "производительность компрессор",
    "кран",
    "производительность крана",
    "конвейер",
    "производительность до",
    "т/ч",
    "чел/час",
    "оборудование причалов",
    "стропов",
    "колесоотбой",
    "скобтрап",
)


@dataclass(frozen=True)
class CargoCapacityBlock:
    announcement_id: int
    block_id: str
    source_ids: list[str]
    anchor_source_id: str
    file_id: int
    file_name: str
    document_type: str | None
    document_role_rank: str | None
    section_path: str | None
    block_kind: str
    text: str
    detection_signals: list[str]
    confidence: str
    needs_review_reason: str | None = None

    def to_row(self) -> dict[str, Any]:
        row = asdict(self)
        row["source_ids"] = "; ".join(self.source_ids)
        row["detection_signals"] = "; ".join(self.detection_signals)
        row["text_preview"] = self.text[:1200]
        return row


@dataclass(frozen=True)
class RankedCargoCapacityBlock:
    block: CargoCapacityBlock
    original_rank: int
    reranked_rank: int
    rank_score: float
    rank_reasons: list[str]
    expected_use: str

    def to_row(self) -> dict[str, Any]:
        row = self.block.to_row()
        row["original_rank"] = self.original_rank
        row["reranked_rank"] = self.reranked_rank
        row["rank_score"] = self.rank_score
        row["rank_reasons"] = "; ".join(self.rank_reasons)
        row["expected_use"] = self.expected_use
        return row


@dataclass(frozen=True)
class CargoCapacityRow:
    announcement_id: int
    block_id: str
    source_ids: list[str]
    row_kind: str
    cargo_raw: str | None
    cargo_normalized_candidate: str | None
    value_raw: str | None
    value_number: float | None
    unit_raw: str | None
    unit_normalized: str | None
    quote: str
    extraction_method: str
    confidence: str
    validation_status: str
    rejection_reason: str | None = None

    def to_row(self) -> dict[str, Any]:
        row = asdict(self)
        row["source_ids"] = "; ".join(self.source_ids)
        return row


def detect_cargo_capacity_blocks(
    conn: sqlite3.Connection,
    announcement_id: int,
    *,
    chunking_profile: str | None = None,
    max_blocks: int = 20,
) -> list[CargoCapacityBlock]:
    rows = load_source_chunk_rows(conn, announcement_id, chunking_profile=chunking_profile)
    rows = filter_rows_for_retrieval(rows, retrieval_kind="card_field", field_or_topic="cargo_capacities")
    scored: list[tuple[float, sqlite3.Row, dict[str, Any]]] = []
    for row in rows:
        score, details = score_cargo_capacity_anchor(row)
        if score <= 0:
            continue
        scored.append((score, row, details))
    scored.sort(key=lambda item: (item[0], -int(row_get(item[1], "chunk_index") or 0)), reverse=True)

    blocks: list[CargoCapacityBlock] = []
    seen_windows: set[tuple[str, ...]] = set()
    for _score, row, details in scored:
        block = build_cargo_capacity_block(conn, row, details, chunking_profile=chunking_profile)
        key = tuple(block.source_ids)
        if key in seen_windows:
            continue
        seen_windows.add(key)
        blocks.append(block)
        if len(blocks) >= max(1, int(max_blocks)):
            break
    return blocks


def rerank_cargo_capacity_blocks(blocks: list[CargoCapacityBlock]) -> list[RankedCargoCapacityBlock]:
    scored: list[tuple[float, int, CargoCapacityBlock, list[str], str]] = []
    for original_rank, block in enumerate(blocks, start=1):
        score, reasons, expected_use = score_cargo_capacity_block_for_use(block)
        scored.append((score, -original_rank, block, reasons, expected_use))
    scored.sort(key=lambda item: (item[0], item[1]), reverse=True)
    return [
        RankedCargoCapacityBlock(
            block=block,
            original_rank=-negative_original_rank,
            reranked_rank=reranked_rank,
            rank_score=round(score, 6),
            rank_reasons=reasons,
            expected_use=expected_use,
        )
        for reranked_rank, (score, negative_original_rank, block, reasons, expected_use) in enumerate(scored, start=1)
    ]


def extract_cargo_capacity_rows(ranked_blocks: list[RankedCargoCapacityBlock]) -> list[CargoCapacityRow]:
    rows: list[CargoCapacityRow] = []
    seen: set[tuple[str, str, str, str]] = set()
    for ranked in ranked_blocks:
        if ranked.expected_use != "row_extraction_candidate":
            continue
        for row in extract_rows_from_block(ranked.block):
            dedupe_key = (
                row.row_kind,
                normalize_for_match(row.cargo_normalized_candidate or row.cargo_raw or ""),
                f"{row.value_number:.6f}" if row.value_number is not None else normalize_for_match(row.value_raw or ""),
                normalize_for_match(row.unit_normalized or row.unit_raw or ""),
            )
            if dedupe_key in seen:
                continue
            seen.add(dedupe_key)
            rows.append(row)
    return rows


def extract_rows_from_block(block: CargoCapacityBlock) -> list[CargoCapacityRow]:
    text = strip_source_labels(block.text)
    candidates: list[CargoCapacityRow] = []
    for segment in split_capacity_segments(text):
        candidates.extend(extract_total_capacity_rows(block, segment))
        candidates.extend(extract_per_cargo_rows(block, segment))
    if not candidates and has_cargo_name_only_signal(text):
        candidates.extend(extract_cargo_name_only_rows(block, text))
    return candidates


def extract_total_capacity_rows(block: CargoCapacityBlock, segment: str) -> list[CargoCapacityRow]:
    clean = normalize_for_match(segment)
    if not any(marker in clean for marker in AGGREGATE_CAPACITY_MARKERS):
        return []
    if is_non_project_capacity_context(clean):
        return [
            make_capacity_row(
                block,
                row_kind="total_capacity",
                cargo_raw=None,
                value_raw=None,
                value_number=None,
                unit_raw=None,
                quote=segment,
                confidence="low",
                validation_status="invalid",
                rejection_reason="non_project_capacity_context",
            )
        ]
    match = find_capacity_value(segment)
    if not match:
        return []
    value_raw, value_number, unit_raw, unit_normalized = match
    validation_status = "valid"
    rejection_reason = None
    confidence = "high" if any(marker in clean for marker in ("общ", "всего", "итого", "проектн", "расчетн", "расчётн", "планируем")) else "medium"
    if not is_annual_capacity_context(unit_raw, segment):
        validation_status = "invalid"
        rejection_reason = "not_annual_project_capacity"
        confidence = "low"
    return [
        make_capacity_row(
            block,
            row_kind="total_capacity",
            cargo_raw=None,
            value_raw=value_raw,
            value_number=value_number,
            unit_raw=unit_raw,
            unit_normalized=unit_normalized,
            quote=segment,
            confidence=confidence,
            validation_status=validation_status,
            rejection_reason=rejection_reason,
        )
    ]


def extract_per_cargo_rows(block: CargoCapacityBlock, segment: str) -> list[CargoCapacityRow]:
    rows: list[CargoCapacityRow] = []
    for match in PER_CARGO_ROW_RE.finditer(segment):
        cargo_raw = clean_cargo_label(match.group("cargo"))
        if not cargo_raw or not has_specific_cargo_signal(cargo_raw):
            continue
        value_raw = match.group("value")
        unit_raw = match.group("unit")
        value_number = parse_capacity_number(value_raw, unit_raw)
        unit_normalized = normalize_capacity_unit(unit_raw)
        quote = trim_quote(match.group(0))
        normalized_cargo = normalize_cargo_candidate(cargo_raw)
        status = "valid"
        reason = None
        confidence = "high"
        haystack = normalize_for_match(quote)
        if is_non_project_capacity_context(haystack):
            status = "invalid"
            reason = "non_project_capacity_context"
            confidence = "low"
        elif not unit_normalized:
            status = "needs_review"
            reason = "unit_not_normalized"
            confidence = "medium"
        elif not is_annual_capacity_context(unit_raw, quote):
            status = "invalid"
            reason = "not_annual_project_capacity"
            confidence = "low"
        rows.append(
            make_capacity_row(
                block,
                row_kind="per_cargo_capacity",
                cargo_raw=cargo_raw,
                cargo_normalized_candidate=normalized_cargo,
                value_raw=value_raw,
                value_number=value_number,
                unit_raw=unit_raw,
                unit_normalized=unit_normalized,
                quote=quote,
                confidence=confidence,
                validation_status=status,
                rejection_reason=reason,
            )
        )
    rows.extend(extract_header_unit_table_rows(block, segment))
    rows.extend(extract_implicit_thousand_ton_table_rows(block, segment))
    return rows


def extract_header_unit_table_rows(block: CargoCapacityBlock, segment: str) -> list[CargoCapacityRow]:
    clean = normalize_for_match(segment)
    if "наименование груза" not in clean or "количество" not in clean:
        return []
    if not any(marker in clean for marker in ("т/год", "тонн в год", "тонны в год", "teu", "дфэ")):
        return []
    row_re = re.compile(
        r"(?:^|\s)\d{1,3}\s+"
        r"(?P<cargo>[А-Яа-яЁёA-Za-z][А-Яа-яЁёA-Za-z0-9 ,./()\"«»\-]{2,80}?)\s+"
        r"(?P<value>\d[\d\s\u00a0]*(?:[,.]\d+)?)"
        r"(?=\s+\d{1,3}\s+[А-Яа-яЁёA-Za-z]|\s*$)",
        flags=re.IGNORECASE,
    )
    source = re.sub(r"\s+", " ", segment)
    rows: list[CargoCapacityRow] = []
    for match in row_re.finditer(source):
        cargo_raw = clean_cargo_label(match.group("cargo"))
        if not cargo_raw or not is_plausible_header_table_cargo_label(cargo_raw):
            continue
        value_raw = match.group("value")
        unit_raw = infer_header_capacity_unit(segment)
        value_number = parse_capacity_number(value_raw, unit_raw)
        unit_normalized = normalize_capacity_unit(unit_raw)
        quote = trim_quote(f"Наименование груза Количество, {unit_raw}: {cargo_raw} {value_raw} {unit_raw}")
        rows.append(
            make_capacity_row(
                block,
                row_kind="per_cargo_capacity",
                cargo_raw=cargo_raw,
                cargo_normalized_candidate=normalize_cargo_candidate(cargo_raw),
                value_raw=value_raw,
                value_number=value_number,
                unit_raw=unit_raw,
                unit_normalized=unit_normalized,
                quote=quote,
                confidence="high",
                validation_status="valid" if unit_normalized else "needs_review",
                rejection_reason=None if unit_normalized else "unit_not_normalized",
            )
        )
    return rows


def extract_implicit_thousand_ton_table_rows(block: CargoCapacityBlock, segment: str) -> list[CargoCapacityRow]:
    """Read table rows where the header carries "thousand tons/year" and rows carry bare numbers."""
    clean = normalize_for_match(segment)
    if "тыс" not in clean or "т" not in clean:
        return []
    if not any(
        marker in clean
        for marker in (
            "грузооборот по варианту",
            "проектный грузооборот",
            "планируемый объем",
            "планируемый объём",
            "годовой грузооборот",
            "номенклатура груза",
        )
    ):
        return []
    if is_non_project_capacity_context(clean):
        return []
    row_re = re.compile(
        r"(?P<cargo>[А-Яа-яЁёA-Za-z][А-Яа-яЁёA-Za-z0-9 ,./()\"«»\-]{3,100}?)\s+"
        r"(?:(?:[А-ЯЁA-Z]{1,5}[-–][А-ЯЁA-Z]{1,5}[-–]?\d+|[А-ЯЁA-Z]{1,5}[-–]\d+)\s+)?"
        r"(?P<value>\d{1,4}(?:[,.]\d+)?)\s+"
        r"(?P<density>\d+[,.]\d+)",
        flags=re.IGNORECASE,
    )
    source = re.sub(r"\s+", " ", segment)
    rows: list[CargoCapacityRow] = []
    for match in row_re.finditer(source):
        cargo_raw = clean_implicit_table_cargo_label(match.group("cargo"))
        if not cargo_raw or not is_plausible_header_table_cargo_label(cargo_raw):
            continue
        value_raw = match.group("value")
        value_number = parse_capacity_number(value_raw, "тыс. т/год")
        quote = trim_quote(f"Проектный грузооборот, тыс. т/год: {cargo_raw} {value_raw} тыс. т/год")
        rows.append(
            make_capacity_row(
                block,
                row_kind="per_cargo_capacity",
                cargo_raw=cargo_raw,
                cargo_normalized_candidate=normalize_cargo_candidate(cargo_raw),
                value_raw=value_raw,
                value_number=value_number,
                unit_raw="тыс. т/год",
                unit_normalized="t/year",
                quote=quote,
                confidence="medium",
                validation_status="valid",
                rejection_reason=None,
            )
        )
    return rows


def clean_implicit_table_cargo_label(label: str | None) -> str:
    value = str(label or "")
    value = re.sub(r"^\s*[«\"]?судно\s*[-–]\s*причал[»\"]?\s+", "", value, flags=re.IGNORECASE)
    value = re.sub(r"^\s*[«\"]?причал\s*[-–]\s*судно[»\"]?\s+", "", value, flags=re.IGNORECASE)
    value = re.sub(r"^.*судно\s*[-–]\s*причал[»\"]?\s+", "", value, flags=re.IGNORECASE)
    value = re.sub(r"^.*(?:причал\s*[-–]\s*судно|судно)[»\"]?\s+", "", value, flags=re.IGNORECASE)
    value = re.sub(
        r"^.*(?:грузооборот|номенклатура\s+груза|планируемый\s+объ[её]м|проектный\s+грузооборот)\s+",
        "",
        value,
        flags=re.IGNORECASE,
    )
    value = re.sub(r"^\s*(?:вариант[ау]?|по\s+варианту)\s+", "", value, flags=re.IGNORECASE)
    value = re.sub(r"^\s*\d+[,.]\d+\s+", "", value)
    return clean_cargo_label(value)


def is_plausible_header_table_cargo_label(label: str) -> bool:
    clean = normalize_for_match(label)
    if len(clean) < 3:
        return False
    if any(marker in clean for marker in ("наименование", "количество", "грузооборот", "итого", "всего")):
        return False
    if is_non_project_capacity_context(clean):
        return False
    return True


def infer_header_capacity_unit(segment: str) -> str:
    clean = normalize_for_match(segment)
    if "teu" in clean:
        return "TEU/год"
    if "дфэ" in clean:
        return "ДФЭ/год"
    if "тыс" in clean and ("т/год" in clean or "тонн" in clean):
        return "тыс. т/год"
    return "т/год"


def extract_cargo_name_only_rows(block: CargoCapacityBlock, text: str) -> list[CargoCapacityRow]:
    rows: list[CargoCapacityRow] = []
    for marker in SPECIFIC_CARGO_MARKERS:
        if len(marker) < 4:
            continue
        match = re.search(rf"\b[А-Яа-яA-Za-zЁё0-9 ,./-]*{re.escape(marker)}[А-Яа-яA-Za-zЁё0-9 ,./-]*", text, flags=re.IGNORECASE)
        if not match:
            continue
        cargo_raw = clean_cargo_label(match.group(0))
        if not cargo_raw:
            continue
        rows.append(
            make_capacity_row(
                block,
                row_kind="cargo_name_only",
                cargo_raw=cargo_raw,
                cargo_normalized_candidate=normalize_cargo_candidate(cargo_raw),
                value_raw=None,
                value_number=None,
                unit_raw=None,
                unit_normalized=None,
                quote=trim_quote(match.group(0)),
                confidence="low",
                validation_status="needs_review",
                rejection_reason="cargo_without_capacity_value",
            )
        )
        if len(rows) >= 8:
            break
    return rows


def score_cargo_capacity_block_for_use(block: CargoCapacityBlock) -> tuple[float, list[str], str]:
    haystack = normalize_for_match(f"{block.section_path or ''}\n{block.text}")
    cargo_hits = count_markers(haystack, STRUCTURED_CARGO_MARKERS)
    specific_cargo_hits = count_markers(haystack, SPECIFIC_CARGO_MARKERS)
    capacity_hits = count_markers(haystack, STRUCTURED_CAPACITY_MARKERS)
    unit_hits = len(STRUCTURED_UNIT_RE.findall(haystack))
    list_hits = count_markers(haystack, STRUCTURED_LIST_MARKERS) + count_markers(haystack, TABLE_CONTINUATION_MARKERS)
    heading_hits = count_markers(haystack, HEADING_MARKERS)
    aggregate_hits = count_markers(haystack, AGGREGATE_CAPACITY_MARKERS)
    preferred_context_hits = count_markers(haystack, PREFERRED_CONTEXT_MARKERS)
    weak_context_hits = count_markers(haystack, WEAK_CONTEXT_MARKERS)
    noise_hits = count_markers(haystack, STRUCTURED_NOISE_MARKERS) + count_markers(haystack, STOP_TOPIC_MARKERS)
    equipment_unit_hits = count_markers(haystack, EQUIPMENT_UNIT_MARKERS)

    score = 0.0
    reasons: list[str] = []

    score += add_reason_score(reasons, "block_kind:mixed_cargo_capacity", block.block_kind == "mixed_cargo_capacity", 1.5)
    score += add_reason_score(reasons, "block_kind:total_capacity", block.block_kind == "total_capacity", 1.0)
    score += add_reason_score(reasons, "block_kind:per_cargo_capacity", block.block_kind == "per_cargo_capacity", 1.0)
    score += add_reason_score(reasons, "block_kind:cargo_nomenclature", block.block_kind == "cargo_nomenclature", 0.45)
    score += add_reason_score(reasons, "confidence:high", block.confidence == "high", 0.45)
    score += add_reason_score(reasons, "confidence:medium", block.confidence == "medium", 0.2)

    score += add_count_score(reasons, "preferred_context", preferred_context_hits, 0.7, limit=3)
    score += add_count_score(reasons, "heading", heading_hits, 0.35, limit=3)
    score += add_count_score(reasons, "specific_cargo_terms", specific_cargo_hits, 0.45, limit=5)
    score += add_count_score(reasons, "capacity_terms", capacity_hits, 0.3, limit=4)
    score += add_count_score(reasons, "capacity_units", unit_hits, 0.55, limit=4)
    score += add_count_score(reasons, "list_or_table_markers", list_hits, 0.25, limit=5)
    score += add_count_score(reasons, "aggregate_markers", aggregate_hits, 0.3, limit=3)

    if "table_role:fact_extractable" in block.detection_signals:
        score += 0.35
        reasons.append("table_fact_extractable:+0.35")
    if "chunk_kind:table" in block.detection_signals:
        score += 0.25
        reasons.append("table_chunk:+0.25")

    weak_penalty = min(weak_context_hits, 5) * 0.55
    if weak_penalty:
        score -= weak_penalty
        reasons.append(f"weak_context:-{weak_penalty:.2f}")
    noise_penalty = min(noise_hits, 6) * 0.65
    if noise_penalty:
        score -= noise_penalty
        reasons.append(f"noise:-{noise_penalty:.2f}")
    equipment_penalty = min(equipment_unit_hits, 4) * 0.85
    if equipment_penalty:
        score -= equipment_penalty
        reasons.append(f"equipment_units:-{equipment_penalty:.2f}")
    if block.needs_review_reason:
        score -= 0.35
        reasons.append(f"needs_review:{block.needs_review_reason}:-0.35")
    if cargo_hits and specific_cargo_hits <= 0 and heading_hits <= 0:
        score -= 0.8
        reasons.append("generic_cargo_without_specific_terms:-0.80")

    expected_use = classify_ranked_block_use(
        score=score,
        block_kind=block.block_kind,
        unit_hits=unit_hits,
        specific_cargo_hits=specific_cargo_hits,
        noise_hits=noise_hits,
        equipment_unit_hits=equipment_unit_hits,
    )
    return score, reasons, expected_use


def classify_ranked_block_use(
    *,
    score: float,
    block_kind: str,
    unit_hits: int,
    specific_cargo_hits: int,
    noise_hits: int,
    equipment_unit_hits: int,
) -> str:
    if score <= 0 or noise_hits >= 5 or equipment_unit_hits >= 3:
        return "reject_noise"
    if block_kind in {"mixed_cargo_capacity", "total_capacity", "per_cargo_capacity"} and unit_hits > 0 and score >= 2.6:
        return "row_extraction_candidate"
    if block_kind == "cargo_nomenclature" and specific_cargo_hits > 0 and score >= 1.6:
        return "llm_context_candidate"
    if score >= 1.0:
        return "review_only"
    return "reject_noise"


def add_reason_score(reasons: list[str], label: str, condition: bool, value: float) -> float:
    if not condition:
        return 0.0
    reasons.append(f"{label}:+{value:.2f}")
    return value


def add_count_score(reasons: list[str], label: str, count: int, weight: float, *, limit: int) -> float:
    if count <= 0:
        return 0.0
    used = min(count, limit)
    value = used * weight
    reasons.append(f"{label}:{count}:+{value:.2f}")
    return value


def score_cargo_capacity_anchor(row: sqlite3.Row) -> tuple[float, dict[str, Any]]:
    text = str(row_get(row, "text") or "")
    section_path = str(row_get(row, "section_path") or "")
    haystack = normalize_for_match(f"{section_path}\n{text}")
    if not haystack:
        return 0.0, {}
    if row_get(row, "document_role_rank") == "exclude_from_primary_profile":
        return 0.0, {}
    if row_get(row, "table_role") == "table_noise" or row_get(row, "retrieval_scope") == "noise_or_low_value":
        return 0.0, {}

    cargo_hits = count_markers(haystack, STRUCTURED_CARGO_MARKERS)
    specific_cargo_hits = count_markers(haystack, SPECIFIC_CARGO_MARKERS)
    capacity_hits = count_markers(haystack, STRUCTURED_CAPACITY_MARKERS)
    unit_hits = len(STRUCTURED_UNIT_RE.findall(haystack))
    list_hits = count_markers(haystack, STRUCTURED_LIST_MARKERS) + count_markers(haystack, TABLE_CONTINUATION_MARKERS)
    heading_hits = count_markers(haystack, HEADING_MARKERS)
    aggregate_hits = count_markers(haystack, AGGREGATE_CAPACITY_MARKERS)
    noise_hits = count_markers(haystack, STRUCTURED_NOISE_MARKERS) + count_markers(haystack, STOP_TOPIC_MARKERS)
    preferred_context_hits = count_markers(haystack, PREFERRED_CONTEXT_MARKERS)
    weak_context_hits = count_markers(haystack, WEAK_CONTEXT_MARKERS)
    number_hits = len(re.findall(r"\d+(?:[\s\u00a0]\d{3})*(?:[,.]\d+)?", haystack))
    per_cargo_row_hits = count_per_cargo_row_patterns(text)
    flags = parse_text_quality_flags(row_get(row, "text_quality_flags_json"))

    signals: list[str] = []
    append_signal(signals, "heading", heading_hits)
    append_signal(signals, "cargo_terms", cargo_hits)
    append_signal(signals, "specific_cargo_terms", specific_cargo_hits)
    append_signal(signals, "capacity_terms", capacity_hits)
    append_signal(signals, "capacity_units", unit_hits)
    append_signal(signals, "list_or_table_markers", list_hits)
    append_signal(signals, "aggregate_markers", aggregate_hits)
    append_signal(signals, "preferred_context", preferred_context_hits)
    append_signal(signals, "weak_context", weak_context_hits)
    append_signal(signals, "numbers", number_hits)
    append_signal(signals, "per_cargo_rows", per_cargo_row_hits)
    append_signal(signals, "noise_markers", noise_hits)
    if str(row_get(row, "chunk_kind") or "") == "table":
        signals.append("chunk_kind:table")
    if row_get(row, "table_role") == "table_fact_extractable":
        signals.append("table_role:fact_extractable")
    if "broken_table" in flags or "table_like" in flags:
        signals.append("text_quality:table_like")

    block_kind = classify_block_kind(
        cargo_hits=cargo_hits,
        specific_cargo_hits=specific_cargo_hits,
        capacity_hits=capacity_hits,
        unit_hits=unit_hits,
        list_hits=list_hits,
        aggregate_hits=aggregate_hits,
        heading_hits=heading_hits,
        number_hits=number_hits,
    )
    if not block_kind:
        return 0.0, {}

    score = 0.0
    score += min(heading_hits, 3) * 0.65
    score += min(cargo_hits, 5) * 0.2
    score += min(specific_cargo_hits, 5) * 0.45
    score += min(capacity_hits, 5) * 0.38
    score += min(unit_hits, 5) * 0.48
    score += min(list_hits, 5) * 0.35
    score += min(aggregate_hits, 3) * 0.28
    score += min(number_hits, 8) * 0.06
    score += min(per_cargo_row_hits, 5) * 0.42
    if str(row_get(row, "chunk_kind") or "") == "table":
        score += 0.45
    if row_get(row, "table_role") == "table_fact_extractable":
        score += 0.55
    if row_get(row, "document_role_rank") == "primary":
        score += 0.2
    if row_get(row, "document_type") in {"pz", "pzu", "tx", "ovos", "moos"}:
        score += 0.15
    score += min(preferred_context_hits, 3) * 0.45
    if preferred_context_hits <= 0:
        score -= min(weak_context_hits, 4) * 0.45
    score -= min(noise_hits, 5) * 0.55

    threshold = 1.15 if block_kind == "weak_candidate" else 1.35
    if score < threshold:
        return 0.0, {}
    return round(score, 6), {
        "block_kind": block_kind,
        "signals": signals,
        "score": round(score, 6),
        "cargo_hits": cargo_hits,
        "specific_cargo_hits": specific_cargo_hits,
        "capacity_hits": capacity_hits,
        "unit_hits": unit_hits,
        "list_hits": list_hits,
        "heading_hits": heading_hits,
        "aggregate_hits": aggregate_hits,
        "noise_hits": noise_hits,
        "preferred_context_hits": preferred_context_hits,
        "weak_context_hits": weak_context_hits,
        "number_hits": number_hits,
        "per_cargo_row_hits": per_cargo_row_hits,
    }


def classify_block_kind(
    *,
    cargo_hits: int,
    specific_cargo_hits: int,
    capacity_hits: int,
    unit_hits: int,
    list_hits: int,
    aggregate_hits: int,
    heading_hits: int,
    number_hits: int,
) -> str | None:
    if specific_cargo_hits > 0 and unit_hits > 0 and (list_hits > 0 or number_hits >= 2):
        if capacity_hits > 0 or aggregate_hits > 0:
            return "mixed_cargo_capacity"
        return "per_cargo_capacity"
    if cargo_hits > 0 and capacity_hits > 0 and unit_hits > 0:
        if specific_cargo_hits <= 0 and heading_hits <= 0:
            return "weak_candidate"
        if list_hits > 0 or number_hits >= 2:
            return "mixed_cargo_capacity"
        if aggregate_hits > 0:
            return "total_capacity"
        return "per_cargo_capacity"
    if capacity_hits > 0 and unit_hits > 0:
        return "total_capacity" if aggregate_hits > 0 else "weak_candidate"
    if cargo_hits > 0 and (heading_hits > 0 or list_hits > 0) and (specific_cargo_hits > 0 or heading_hits > 0):
        return "cargo_nomenclature"
    if heading_hits > 0 and (cargo_hits > 0 or capacity_hits > 0):
        return "weak_candidate"
    return None


def build_cargo_capacity_block(
    conn: sqlite3.Connection,
    anchor: sqlite3.Row,
    details: dict[str, Any],
    *,
    chunking_profile: str | None,
) -> CargoCapacityBlock:
    neighbor_rows = load_neighbor_rows(
        conn,
        document_text_id=int(row_get(anchor, "document_text_id") or 0),
        chunk_index=int(row_get(anchor, "chunk_index") or 0),
        chunking_profile=chunking_profile or row_get(anchor, "chunking_profile"),
        before=2,
        after=6,
    )
    selected: list[sqlite3.Row] = []
    total_chars = 0
    for row in neighbor_rows:
        if not row_allowed_in_cargo_capacity_block(row, anchor, selected):
            if selected and int(row_get(row, "chunk_index") or 0) > int(row_get(anchor, "chunk_index") or 0):
                break
            continue
        text = str(row_get(row, "text") or "")
        if selected and total_chars + len(text) > 6500:
            break
        selected.append(row)
        total_chars += len(text)
    if not selected:
        selected = [anchor]

    source_ids = [str(row_get(row, "source_id") or "") for row in selected if row_get(row, "source_id")]
    text = "\n\n".join(f"[{row_get(row, 'source_id')}]\n{row_get(row, 'text') or ''}" for row in selected)
    block_kind = refine_block_kind_from_text(text, str(details.get("block_kind") or "weak_candidate"))
    confidence, reason = confidence_from_details(details)
    block_id = build_block_id(int(row_get(anchor, "announcement_id") or 0), source_ids, text)
    return CargoCapacityBlock(
        announcement_id=int(row_get(anchor, "announcement_id") or 0),
        block_id=block_id,
        source_ids=source_ids,
        anchor_source_id=str(row_get(anchor, "source_id") or ""),
        file_id=int(row_get(anchor, "file_id") or 0),
        file_name=str(row_get(anchor, "file_name") or ""),
        document_type=row_get(anchor, "document_type"),
        document_role_rank=row_get(anchor, "document_role_rank"),
        section_path=row_get(anchor, "section_path"),
        block_kind=block_kind,
        text=text,
        detection_signals=list(details.get("signals") or []),
        confidence=confidence,
        needs_review_reason=reason,
    )


def refine_block_kind_from_text(text: str, fallback: str) -> str:
    haystack = normalize_for_match(text)
    cargo_hits = count_markers(haystack, STRUCTURED_CARGO_MARKERS)
    specific_cargo_hits = count_markers(haystack, SPECIFIC_CARGO_MARKERS)
    capacity_hits = count_markers(haystack, STRUCTURED_CAPACITY_MARKERS)
    unit_hits = len(STRUCTURED_UNIT_RE.findall(haystack))
    list_hits = count_markers(haystack, STRUCTURED_LIST_MARKERS) + count_markers(haystack, TABLE_CONTINUATION_MARKERS)
    aggregate_hits = count_markers(haystack, AGGREGATE_CAPACITY_MARKERS)
    heading_hits = count_markers(haystack, HEADING_MARKERS)
    number_hits = len(re.findall(r"\d+(?:[\s\u00a0]\d{3})*(?:[,.]\d+)?", haystack))
    refined = classify_block_kind(
        cargo_hits=cargo_hits,
        specific_cargo_hits=specific_cargo_hits,
        capacity_hits=capacity_hits,
        unit_hits=unit_hits,
        list_hits=list_hits,
        aggregate_hits=aggregate_hits,
        heading_hits=heading_hits,
        number_hits=number_hits,
    )
    return refined or fallback


def row_allowed_in_cargo_capacity_block(
    row: sqlite3.Row,
    anchor: sqlite3.Row,
    selected: list[sqlite3.Row],
) -> bool:
    if int(row_get(row, "file_id") or 0) != int(row_get(anchor, "file_id") or 0):
        return False
    if row_get(row, "table_role") == "table_noise":
        return False
    if row_get(row, "retrieval_scope") == "noise_or_low_value" or row_get(row, "indexing_tier") == "noise_or_low_value":
        return False

    row_section = normalize_section_path(row_get(row, "section_path"))
    anchor_section = normalize_section_path(row_get(anchor, "section_path"))
    row_text = normalize_for_match(str(row_get(row, "text") or ""))
    row_index = int(row_get(row, "chunk_index") or 0)
    anchor_index = int(row_get(anchor, "chunk_index") or 0)

    if row_index == anchor_index:
        return True
    if selected and row_index > anchor_index and is_stop_context(row_text) and not has_cargo_capacity_signal(row_text):
        return False
    if anchor_section and row_section == anchor_section:
        return (
            has_cargo_capacity_signal(row_text)
            or is_heading_or_caption(row_text)
            or looks_like_continuation_row(row_text)
            or (bool(selected) and looks_like_short_list_bridge(row_text))
        )
    if abs(row_index - anchor_index) <= 2 and (
        is_heading_or_caption(row_text)
        or has_cargo_capacity_signal(row_text)
        or looks_like_continuation_row(row_text)
    ):
        return True
    if selected and row_index > anchor_index and looks_like_continuation_row(row_text):
        return True
    return False


def confidence_from_details(details: dict[str, Any]) -> tuple[str, str | None]:
    score = float(details.get("score") or 0)
    noise_hits = int(details.get("noise_hits") or 0)
    block_kind = str(details.get("block_kind") or "")
    if noise_hits >= 2:
        return "low", "contains_noise_markers"
    if block_kind == "weak_candidate":
        return "low", "weak_anchor"
    if score >= 3.0:
        return "high", None
    if score >= 2.0:
        return "medium", None
    return "low", "low_score"


def has_cargo_capacity_signal(text: str) -> bool:
    return bool(
        count_markers(text, STRUCTURED_CARGO_MARKERS)
        or count_markers(text, STRUCTURED_CAPACITY_MARKERS)
        or STRUCTURED_UNIT_RE.search(text)
    )


def is_heading_or_caption(text: str) -> bool:
    if count_markers(text, HEADING_MARKERS):
        return True
    return len(text) < 220 and (text.endswith(":") or text.lower().startswith("таблица"))


def looks_like_continuation_row(text: str) -> bool:
    if count_markers(text, TABLE_CONTINUATION_MARKERS) and (STRUCTURED_UNIT_RE.search(text) or count_markers(text, STRUCTURED_CARGO_MARKERS)):
        return True
    if re.search(r"^\s*[-–—]?\s*[а-яёa-z][^.;\n]{2,120}\s*[-–—:]\s*(?:до\s+|не\s+менее\s+|около\s+)?\d", text, flags=re.IGNORECASE):
        return True
    if re.search(r"^\s*[-–—]?\s*\d[\d\s\u00a0]*(?:[,.]\d+)?\s*(?:млн\.?|тыс\.?|тысяч)?\s*(?:т|тонн|teu|дфэ|контейнер|шт)", text, flags=re.IGNORECASE):
        return True
    return False


def looks_like_short_list_bridge(text: str) -> bool:
    clean = normalize_for_match(text)
    if len(clean) > 260:
        return False
    if count_markers(clean, TABLE_CONTINUATION_MARKERS):
        return True
    return bool(re.search(r"^\s*(?:[-–—]|\d+[).])\s*$", text or ""))


def is_stop_context(text: str) -> bool:
    return bool(count_markers(text, STOP_TOPIC_MARKERS))


def count_markers(text: str, markers: tuple[str, ...]) -> int:
    return sum(1 for marker in markers if marker and marker in text)


def append_signal(signals: list[str], name: str, count: int) -> None:
    if count:
        signals.append(f"{name}:{count}")


def build_block_id(announcement_id: int, source_ids: list[str], text: str) -> str:
    digest = hashlib.sha1(("\n".join(source_ids) + "\n" + text[:1000]).encode("utf-8", errors="ignore")).hexdigest()[:12]
    return f"ccb_{announcement_id}_{digest}"


def make_capacity_row(
    block: CargoCapacityBlock,
    *,
    row_kind: str,
    cargo_raw: str | None,
    value_raw: str | None,
    value_number: float | None,
    unit_raw: str | None,
    quote: str,
    confidence: str,
    validation_status: str,
    cargo_normalized_candidate: str | None = None,
    unit_normalized: str | None = None,
    rejection_reason: str | None = None,
) -> CargoCapacityRow:
    return CargoCapacityRow(
        announcement_id=block.announcement_id,
        block_id=block.block_id,
        source_ids=block.source_ids,
        row_kind=row_kind,
        cargo_raw=cargo_raw,
        cargo_normalized_candidate=cargo_normalized_candidate,
        value_raw=value_raw,
        value_number=value_number,
        unit_raw=unit_raw,
        unit_normalized=unit_normalized,
        quote=trim_quote(quote),
        extraction_method="deterministic" if validation_status == "valid" else "deterministic_with_low_confidence",
        confidence=confidence,
        validation_status=validation_status,
        rejection_reason=rejection_reason,
    )


def strip_source_labels(text: str) -> str:
    return re.sub(r"^\[[^\]]+\]\s*", "", text or "", flags=re.MULTILINE)


def split_capacity_segments(text: str) -> list[str]:
    prepared = re.sub(r"[•●]", "\n-", text or "")
    prepared = re.sub(r"(?<=[.;])\s+(?=[А-ЯЁA-Z])", "\n", prepared)
    prepared_lines = merge_broken_capacity_lines([trim_quote(line) for line in prepared.splitlines()])
    parts: list[str] = []
    for line in prepared_lines:
        line = trim_quote(line)
        if not line:
            continue
        subparts = [part.strip() for part in re.split(r";", line) if part.strip()]
        parts.extend(subparts or [line])
    return parts


def merge_broken_capacity_lines(lines: list[str]) -> list[str]:
    merged: list[str] = []
    buffer = ""
    for raw_line in lines:
        line = trim_quote(raw_line)
        if not line:
            continue
        if buffer:
            buffer = f"{buffer} {line}"
            if not line_looks_like_open_cargo_row(buffer):
                merged.append(buffer)
                buffer = ""
            continue
        if line_looks_like_open_cargo_row(line):
            buffer = line
            continue
        merged.append(line)
    if buffer:
        merged.append(buffer)
    return merged


def line_looks_like_open_cargo_row(line: str) -> bool:
    clean = normalize_for_match(line)
    if CAPACITY_VALUE_RE.search(line):
        return False
    if not has_specific_cargo_signal(line):
        return False
    if re.search(r"[-–—:]\s*$", line):
        return True
    if len(clean) <= 90 and not re.search(r"[.;]$", line):
        return True
    return False


def find_capacity_value(text: str) -> tuple[str, float | None, str, str | None] | None:
    match = CAPACITY_VALUE_RE.search(text or "")
    if not match:
        return None
    value_raw = match.group("value")
    unit_raw = match.group("unit")
    return value_raw, parse_capacity_number(value_raw, unit_raw), unit_raw, normalize_capacity_unit(unit_raw)


def count_per_cargo_row_patterns(text: str | None) -> int:
    return len(PER_CARGO_ROW_RE.findall(str(text or "")))


def parse_capacity_number(value_raw: str | None, unit_raw: str | None) -> float | None:
    if not value_raw:
        return None
    clean = re.sub(r"[\s\u00a0]", "", value_raw).replace(",", ".")
    try:
        value = float(clean)
    except ValueError:
        return None
    unit = normalize_for_match(unit_raw or "")
    if "млн" in unit:
        value *= 1_000_000
    elif "тыс" in unit or "тысяч" in unit:
        value *= 1_000
    return value


def normalize_capacity_unit(unit_raw: str | None) -> str | None:
    unit = normalize_for_match(unit_raw or "")
    if not unit:
        return None
    if "teu" in unit:
        return "TEU/year"
    if "дфэ" in unit:
        return "ДФЭ/year"
    if "контейнер" in unit:
        return "containers/year"
    if "шт" in unit:
        return "pcs/year"
    if "т" in unit or "тонн" in unit:
        return "t/year"
    return None


def is_annual_capacity_context(unit_raw: str | None, quote: str | None) -> bool:
    unit = normalize_for_match(unit_raw or "")
    text = normalize_for_match(quote or "")
    if "т/ч" in text or "тонн/час" in text or "час" in text and "год" not in text:
        return False
    if "год" in unit or "год" in text:
        return True
    return any(marker in text for marker in ("годовой грузооборот", "планируемый грузооборот", "проектный грузооборот", "расчетный грузооборот", "расчётный грузооборот"))


def clean_cargo_label(value: str | None) -> str:
    text = trim_quote(value or "")
    split_match = re.search(r"(?:в\s+том\s+числе|в\s+т\.ч\.?|из\s+них|из\s+которых)\s+(.+)$", text, flags=re.IGNORECASE)
    if split_match:
        text = split_match.group(1)
    text = re.sub(r"^(?:из\s+них|из\s+которых|в\s+том\s+числе|в\s+т\.ч\.?|всего|итого)\s+", "", text, flags=re.IGNORECASE)
    text = re.sub(r"^(?:насыпных|наливных|генеральных)\s+грузов\s*", lambda m: m.group(0).strip(), text, flags=re.IGNORECASE)
    text = re.sub(r"^\d+\s*[).]\s*", "", text)
    text = text.strip(" -–—:,.")
    if len(text) > 120:
        return ""
    return text


def normalize_cargo_candidate(value: str | None) -> str | None:
    text = normalize_for_match(value or "")
    text = re.sub(r"\s+", " ", text).strip(" -–—:,.")
    return text or None


def has_specific_cargo_signal(text: str) -> bool:
    clean = normalize_for_match(text)
    return bool(count_markers(clean, SPECIFIC_CARGO_MARKERS))


def has_cargo_name_only_signal(text: str) -> bool:
    clean = normalize_for_match(text)
    return count_markers(clean, SPECIFIC_CARGO_MARKERS) > 0 and not CAPACITY_VALUE_RE.search(text or "")


def is_non_project_capacity_context(text: str) -> bool:
    clean = normalize_for_match(text)
    if any(marker in clean for marker in EQUIPMENT_UNIT_MARKERS):
        return True
    if any(marker in clean for marker in ("компрессор", "насос", "кран", "двигател", "квт", "мпа", "м3/мин")):
        return True
    if "т/ч" in clean and not any(marker in clean for marker in ("т/год", "тонн в год", "грузооборот")):
        return True
    if any(marker in clean for marker in ("объем склада", "объём склада", "вместимость склада")):
        return True
    return False


def trim_quote(value: str) -> str:
    text = re.sub(r"\s+", " ", value or "")
    return text.strip(" \t\r\n;")


def blocks_to_json(blocks: list[CargoCapacityBlock]) -> str:
    return json.dumps([asdict(block) for block in blocks], ensure_ascii=False)
