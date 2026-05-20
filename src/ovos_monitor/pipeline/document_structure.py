from __future__ import annotations

from dataclasses import dataclass
import re


@dataclass
class DocumentSection:
    index: int
    heading: str
    section_type: str
    text: str
    char_start: int
    char_end: int
    confidence: str
    reason: str


PRIMARY_SECTION_TYPES = {
    "project_description",
    "location",
    "capacity",
    "technology",
    "cargo",
    "vessels",
    "berths",
    "equipment",
    "operating_mode",
    "staff",
    "land",
}

SECONDARY_EVIDENCE_SECTION_TYPES = {
    "appendix_title",
    "appendix_letter",
    "environmental_constraints",
    "calculation",
}

EXCLUDED_SECTION_TYPES = {
    "title_page",
    "toc",
    "legal_references",
    "natural_conditions",
    "appendix_letter",
    "calculation_noise",
    "empty_reference",
    "public_discussion",
    "unknown_noise",
}

FACT_ALLOWED_SECTION_TYPES = PRIMARY_SECTION_TYPES


def fact_gate_for_section(
    *,
    document_role_rank: str | None,
    section_type: str | None,
) -> tuple[bool, str]:
    role = document_role_rank or ""
    section = section_type or ""
    if role != "primary":
        return False, "document_role_not_primary"
    if not section:
        return True, "legacy_fragment_without_section_type"
    if section in FACT_ALLOWED_SECTION_TYPES:
        return True, "allowed_primary_section"
    return False, f"section_type_blocked:{section}"


def evidence_use_for_section(
    *,
    document_role_rank: str | None,
    section_type: str | None,
) -> str:
    role = document_role_rank or ""
    section = section_type or ""
    fact_allowed, _ = fact_gate_for_section(document_role_rank=role, section_type=section)
    if fact_allowed:
        return "card_fact"
    if role == "primary" and section and section not in EXCLUDED_SECTION_TYPES:
        return "answer_context"
    if role == "secondary" and section and section not in EXCLUDED_SECTION_TYPES:
        return "secondary_context"
    return "excluded"


def extract_document_sections(text: str, *, max_sections: int = 250) -> list[DocumentSection]:
    clean_text = text or ""
    if not clean_text.strip():
        return []

    headings = find_heading_spans(clean_text)
    if not headings:
        section_type, confidence, reason = classify_section("", clean_text)
        return [
            DocumentSection(
                index=0,
                heading="",
                section_type=section_type,
                text=clean_text.strip(),
                char_start=0,
                char_end=len(clean_text),
                confidence=confidence,
                reason=reason,
            )
        ]

    sections: list[DocumentSection] = []
    first_start = headings[0][0]
    if first_start > 0:
        prefix = clean_text[:first_start].strip()
        if prefix:
            section_type, confidence, reason = classify_section("", prefix)
            sections.append(
                DocumentSection(
                    index=len(sections),
                    heading="",
                    section_type=section_type,
                    text=prefix,
                    char_start=0,
                    char_end=first_start,
                    confidence=confidence,
                    reason=reason,
                )
            )

    for idx, (start, _end, heading) in enumerate(headings[:max_sections]):
        next_start = headings[idx + 1][0] if idx + 1 < len(headings) else len(clean_text)
        section_text = clean_text[start:next_start].strip()
        if not section_text:
            continue
        section_type, confidence, reason = classify_section(heading, section_text)
        sections.append(
            DocumentSection(
                index=len(sections),
                heading=heading,
                section_type=section_type,
                text=section_text,
                char_start=start,
                char_end=next_start,
                confidence=confidence,
                reason=reason,
            )
        )
    return sections[:max_sections]


def find_heading_spans(text: str) -> list[tuple[int, int, str]]:
    spans: list[tuple[int, int, str]] = []
    offset = 0
    previous_blank = True
    for raw_line in text.splitlines(keepends=True):
        line = raw_line.strip()
        line_start = offset + len(raw_line) - len(raw_line.lstrip())
        line_end = line_start + len(line)
        if is_section_heading(line, previous_blank=previous_blank):
            spans.append((line_start, line_end, line))
        previous_blank = not line
        offset += len(raw_line)
    return dedupe_heading_spans(spans)


def is_section_heading(line: str, *, previous_blank: bool) -> bool:
    if not line or len(line) > 220:
        return False
    lowered = line.lower()
    if is_table_line(line):
        return False
    if lowered in {"содержание", "оглавление"}:
        return True
    if re.match(r"^\d+(\.\d+)*\.?\s+[A-ZА-ЯЁa-zа-яё].{3,}$", line):
        return True
    if re.match(r"^(раздел|подраздел|глава|том)\s+[№no\divx. -]+", lowered):
        return True
    if previous_blank and len(line.split()) <= 10 and not line.endswith((".", ";", ",")):
        return True
    return False


def is_table_line(line: str) -> bool:
    words = re.findall(r"\w+", line, flags=re.UNICODE)
    if not words:
        return False
    numeric = [word for word in words if any(ch.isdigit() for ch in word)]
    return len(words) >= 6 and len(numeric) / len(words) >= 0.45


def dedupe_heading_spans(spans: list[tuple[int, int, str]]) -> list[tuple[int, int, str]]:
    output: list[tuple[int, int, str]] = []
    previous_heading = ""
    for item in spans:
        heading = normalize_space(item[2]).lower()
        if heading == previous_heading:
            continue
        output.append(item)
        previous_heading = heading
    return output


def classify_section(heading: str, text: str) -> tuple[str, str, str]:
    heading_low = normalize_text(heading)
    text_low = normalize_text(text)
    combined = f"{heading_low}\n{text_low}".strip()

    if is_table_of_contents(combined):
        return "toc", "high", "toc_markers"
    if is_title_page_like(heading, text):
        return "title_page", "high", "title_page_markers"
    if is_empty_reference(combined):
        return "empty_reference", "high", "reference_only"
    if has_any(combined, ["общественн", "уведомлен", "протокол общественных обсуждений"]):
        return "public_discussion", "high", "public_discussion_markers"
    if has_any(combined, ["список использован", "перечень норматив", "нормативные ссылки", "используемой документац"]):
        return "legal_references", "high", "legal_reference_markers"
    if has_any(combined, ["инженерно-геолог", "климатическ", "гидрологическ", "почв", "растительн", "животн"]):
        return "natural_conditions", "medium", "natural_conditions_markers"
    if has_any(combined, ["расчёт загрязнения", "расчет загрязнения", "расчет рассеивания", "пдк", "группа суммации"]):
        return "calculation_noise", "high", "calculation_noise_markers"
    if has_any(combined, ["приложен", "письмо", "на ваше письмо", "сообщает", "согласован"]):
        if has_any(combined, ["заказчик", "оценка воздействия", "документация, обосновывающая"]):
            return "appendix_title", "medium", "appendix_title_markers"
        return "appendix_letter", "high", "appendix_letter_markers"

    if has_any(combined, ["месторасполож", "местополож", "место реализации", "расположен", "адрес", "земельный участок"]):
        return "location", "high", "location_markers"
    if has_any(combined, ["проектной мощности", "планируемой мощности", "грузооборот", "производительность", "т/год", "тонн в год", "тонн/час", "т/час"]):
        return "capacity", "high", "capacity_markers"
    if has_any(combined, ["технологическ", "описание деятельности", "описание намечаемой", "назначение объекта", "проектируемый объект", "состав объекта"]):
        return "technology", "high", "technology_markers"
    if has_any(combined, ["номенклатур", "вид груза", "зерн", "нефтепродукт", "мазут", "топливо", "уголь", "контейнер"]):
        return "cargo", "high", "cargo_markers"
    if has_any(combined, ["суд", "танкер", "баржа", "бункеровщик", "дедвейт", "валовая вместимость"]):
        return "vessels", "high", "vessel_markers"
    if has_any(combined, ["причал", "шварт", "глубин", "осадк", "акватори"]):
        return "berths", "medium", "berth_markers"
    if has_any(combined, ["оборудован", "конвейер", "судопогруз", "бункер", "насос", "емкость", "резервуар"]):
        return "equipment", "medium", "equipment_markers"
    if has_any(combined, ["режим работы", "круглосуточ", "круглогод"]):
        return "operating_mode", "high", "operating_mode_markers"
    if has_any(combined, ["численность", "сотрудник", "персонал", "итр"]):
        return "staff", "high", "staff_markers"
    if has_any(combined, ["земельных участ", "сервитут", "аренд", "кадастров"]):
        return "land", "medium", "land_markers"
    if has_any(combined, ["заказчик", "цель реализации", "планируемая хозяйственная", "намечаемая хозяйственная"]):
        return "project_description", "medium", "project_description_markers"
    if has_any(combined, ["санитарно-защит", "объект культурного наследия", "рыбохозяйствен", "водоохран"]):
        return "environmental_constraints", "medium", "environmental_constraints_markers"
    if is_noise_like(text):
        return "unknown_noise", "medium", "noise_shape"
    return "other", "low", "fallback_other"


def should_select_section(
    section: DocumentSection,
    *,
    document_type: str | None,
    document_role_rank: str | None,
) -> tuple[bool, str]:
    role = document_role_rank or ""
    doc_type = document_type or ""
    section_type = section.section_type

    if role == "exclude_from_primary_profile":
        return False, "document_role_excluded"
    if section_type in EXCLUDED_SECTION_TYPES:
        return False, f"section_excluded:{section_type}"
    if role == "secondary" and doc_type == "ovos":
        if section_type in {"appendix_title", "environmental_constraints"}:
            return True, f"section_secondary_context:{section_type}"
        return False, f"secondary_ovos_section_not_target:{section_type}"
    if role == "primary" and section_type in PRIMARY_SECTION_TYPES:
        return True, f"section_primary:{section_type}"
    if role == "secondary" and section_type in {"capacity", "technology", "cargo", "vessels", "berths", "equipment", "project_description"}:
        return True, f"section_secondary_evidence:{section_type}"
    if section_type in {"other", "environmental_constraints"}:
        return False, f"section_not_target:{section_type}"
    return False, f"section_role_mismatch:{section_type}"


def normalize_text(value: str) -> str:
    return normalize_space(value).lower().replace("ё", "е")


def normalize_space(value: str) -> str:
    return re.sub(r"\s+", " ", value or "").strip()


def has_any(text: str, patterns: list[str]) -> bool:
    return any(pattern in text for pattern in patterns)


def is_table_of_contents(text: str) -> bool:
    if "содержание" in text or "оглавление" in text:
        return True
    if len(re.findall(r"\.{4,}\s*\d+", text)) >= 1:
        return True
    return bool(re.search(r"\s\d+\s*$", text)) and len(text.split()) >= 5 and len(text) <= 220


def is_title_page_like(heading: str, text: str) -> bool:
    normalized = normalize_text(text)
    words = re.findall(r"\w+", normalized, flags=re.UNICODE)
    if len(words) > 70:
        return False
    title_markers = [
        "проектная документация",
        "экологическое обоснование",
        "оценка воздействия",
        "пояснительная записка",
        "проектно-изыскательский",
        "главный инженер проекта",
        "генеральный директор",
        "член сро",
    ]
    marker_hits = sum(1 for marker in title_markers if marker in normalized)
    substantive_markers = ["производительность", "грузооборот", "т/год", "тонн/час", "расположен", "предназначен"]
    substantive_hits = sum(1 for marker in substantive_markers if marker in normalized)
    if marker_hits >= 1 and substantive_hits == 0:
        return True
    heading_low = normalize_text(heading)
    return len(words) <= 20 and marker_hits >= 1 and heading_low == normalized


def is_empty_reference(text: str) -> bool:
    reference_markers = ["данные сведения предоставлены", "приведены в разделе", "представлены в том", "не требуется", "не предусматривается"]
    if sum(1 for marker in reference_markers if marker in text) == 0:
        return False
    substantive_markers = ["производительность", "грузооборот", "расположен", "предназначен", "составляет", "т/год", "тонн"]
    return sum(1 for marker in substantive_markers if marker in text) == 0


def is_noise_like(text: str) -> bool:
    words = re.findall(r"\w+", text, flags=re.UNICODE)
    if not words:
        return True
    numeric_words = [word for word in words if any(ch.isdigit() for ch in word)]
    return len(words) >= 20 and len(numeric_words) / len(words) >= 0.45
