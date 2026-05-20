from __future__ import annotations

from dataclasses import dataclass
import re
from typing import Any


CORE_TOPICS = {"project_identity", "location", "cargo", "capacity"}
SUPPORTING_TOPICS = {
    "technology",
    "equipment",
    "rail",
    "berths",
    "warehouses",
    "vessels",
    "dredging",
    "project_composition",
}
NOISE_TOPICS = {"environmental_noise", "auxiliary_equipment_noise", "general_port_context_noise"}

CORE_FACTS_BY_TOPIC = {
    "project_identity": ["customer", "project_kind"],
    "location": ["object_location", "port", "region", "water_area", "land_plot"],
    "cargo": ["cargo_type"],
    "capacity": ["annual_capacity", "cargo_capacity", "line_capacity"],
}


@dataclass
class FragmentAnnotation:
    fragment_kind: str
    fragment_format: str
    topic_primary: str
    topic_secondary: list[str]
    fragment_role: str
    source_scope: str
    fact_candidate_types: list[str]
    fact_extraction_mode: str
    brief_extractive: str | None
    brief_status: str
    evidence_priority: str
    evidence_reason: str
    llm_action: str
    confidence: str
    signals: dict[str, Any]


def classify_project_fragment(
    *,
    fragment_text: str,
    selection_reason: str | None,
    parse_quality: str | None,
    section_heading: str | None,
    section_type: str | None,
    document_role_rank: str | None,
) -> FragmentAnnotation:
    text = fragment_text or ""
    low = normalize(text)
    heading_low = normalize(section_heading or "")
    combined = " ".join(part for part in [heading_low, low] if part)
    fragment_format = infer_fragment_format(text, selection_reason, parse_quality)
    fragment_kind = infer_fragment_kind(selection_reason, fragment_format, section_type)

    topic_scores = score_topics(combined)
    if section_type:
        mapped = map_section_type_to_topic(section_type)
        if mapped:
            topic_scores[mapped] = topic_scores.get(mapped, 0) + 3

    apply_topic_overrides(topic_scores, combined)
    topic_primary = pick_topic(topic_scores, fragment_format)
    topic_secondary = [
        topic
        for topic, score in sorted(topic_scores.items(), key=lambda item: (-item[1], item[0]))
        if topic != topic_primary and score >= 2
    ][:5]

    fragment_role = infer_fragment_role(topic_primary, fragment_format, parse_quality, document_role_rank)
    source_scope = infer_source_scope(topic_primary, combined)
    fact_candidates = build_fact_candidates(topic_primary, topic_secondary, fragment_role)
    fact_extraction_mode = infer_fact_extraction_mode(fragment_role, topic_primary, fragment_format)
    evidence_priority, evidence_reason = infer_evidence_priority(
        topic_primary=topic_primary,
        fragment_role=fragment_role,
        fragment_format=fragment_format,
        parse_quality=parse_quality,
        document_role_rank=document_role_rank,
    )
    brief = build_extractive_brief(text, topic_primary) if fragment_role in {"core_evidence", "supporting_evidence"} else None
    brief_status = "extractive_only" if brief else "not_needed"
    llm_action = infer_llm_action(fragment_role, topic_primary, topic_scores, fragment_format)
    confidence = infer_confidence(topic_scores, topic_primary, fragment_format, parse_quality)

    return FragmentAnnotation(
        fragment_kind=fragment_kind,
        fragment_format=fragment_format,
        topic_primary=topic_primary,
        topic_secondary=topic_secondary,
        fragment_role=fragment_role,
        source_scope=source_scope,
        fact_candidate_types=fact_candidates,
        fact_extraction_mode=fact_extraction_mode,
        brief_extractive=brief,
        brief_status=brief_status,
        evidence_priority=evidence_priority,
        evidence_reason=evidence_reason,
        llm_action=llm_action,
        confidence=confidence,
        signals={
            "topic_scores": topic_scores,
            "section_type": section_type,
            "section_heading": section_heading,
            "document_role_rank": document_role_rank,
        },
    )


def normalize(value: str) -> str:
    text = (value or "").lower().replace("ё", "е")
    text = re.sub(r"[\t\r\f\v]+", " ", text)
    text = re.sub(r"[«»\"'“”„]", " ", text)
    text = re.sub(r"\s+", " ", text)
    return text.strip()


def contains_marker(text: str, marker: str) -> bool:
    if marker in text:
        return True
    try:
        repaired = marker.encode("cp1251").decode("utf-8")
    except UnicodeError:
        return False
    return repaired in text


def contains_any_marker(text: str, markers: list[str]) -> bool:
    return any(contains_marker(text, marker) for marker in markers)


def infer_fragment_format(text: str, selection_reason: str | None, parse_quality: str | None) -> str:
    low_reason = (selection_reason or "").lower()
    if "table_of_contents" in low_reason or is_toc_text(text):
        return "toc"
    if parse_quality == "layout_noise":
        return "layout_noise"
    lines = [line for line in (text or "").splitlines() if line.strip()]
    if not lines:
        return "layout_noise"
    table_like = sum(1 for line in lines if is_table_like_line(line))
    if table_like >= max(3, len(lines) // 2):
        return "table"
    if table_like >= 2:
        return "mixed_table_text"
    return "text"


def is_toc_text(text: str) -> bool:
    lines = [line.strip() for line in (text or "").splitlines() if line.strip()]
    if not lines:
        return False
    numbered = sum(1 for line in lines[:40] if re.search(r"\.{3,}\s*\d+\s*$", line) or re.match(r"^\d+(\.\d+)*\s+\S+.*\s+\d+$", line))
    return numbered >= 5 or (lines[0].lower() in {"содержание", "оглавление"} and numbered >= 2)


def is_table_like_line(line: str) -> bool:
    stripped = line.strip()
    if "|" in stripped or "\t" in stripped:
        return True
    if len(re.findall(r"\s{2,}", stripped)) >= 2 and len(stripped.split()) >= 4:
        return True
    if len(re.findall(r"\d+[,.]?\d*", stripped)) >= 4:
        return True
    return False


def infer_fragment_kind(selection_reason: str | None, fragment_format: str, section_type: str | None) -> str:
    reason = (selection_reason or "").lower()
    if fragment_format == "table":
        return "table_fragment"
    if "section_first" in reason:
        return "section_fragment"
    if section_type:
        return "topic_island"
    return "paragraph_window"


def score_topics(text: str) -> dict[str, int]:
    scores: dict[str, int] = {}

    def add(topic: str, weight: int, patterns: list[str]) -> None:
        hits = sum(1 for pattern in patterns if pattern in text)
        if hits:
            scores[topic] = scores.get(topic, 0) + hits * weight

    add("project_identity", 3, ["заказчик", "наименование объекта", "намечаемая деятельность", "обоснование деятельности", "цель реализации"])
    add("location", 3, ["объект расположен", "площадка расположена", "место реализации", "место размещения", "в границах морского порта", "в акватории морского порта", "на территории", "по адресу", "земельный участок", "кадастровый номер"])
    add("cargo", 3, ["номенклатура грузов", "номенклатура перегружаемых грузов", "перегружаемых грузов", "виды грузов", "перегрузка", "уголь", "сера", "минеральные удобрения", "зерно", "нефть", "нефтепродукт", "контейнер", "teu", "дфэ"])
    add("capacity", 3, ["мощность", "производительность", "грузооборот", "объем перевалки", "объем перегрузки", "млн т", "млн тонн", "тыс. т", "тыс. тонн", "тысяч тонн", "т/год", "teu/год", "дфэ/год"])
    add("technology", 2, ["технологический процесс", "схема перевалки", "прием груза", "разгрузка", "погрузка на судно", "транспортировка", "хранение"])
    add("equipment", 2, ["оборудование", "конвейер", "транспортер", "перегружатель", "кран", "судопогрузочная машина", "погрузчик", "насосная установка", "компрессор", "осушитель", "фильтр", "регулятор давления", "весы"])
    add("rail", 3, ["железнодорожные пути", "ж.д. пути", "подъездной путь", "вагоны", "вагонопрокидыватель", "фронт выгрузки", "станция", "стрелочный перевод"])
    add("berths", 3, ["причал", "причальная стенка", "кордон причала", "швартовка", "глубина у причала", "длина причала"])
    add("warehouses", 3, ["склад", "складская площадка", "силос", "резервуар", "емкость", "накопительная площадка", "крытый склад", "открытый склад"])
    add("vessels", 3, ["судно", "тип судна", "дедвейт", "осадка", "длина судна", "расчетное судно", "балкер", "танкер", "контейнеровоз"])
    add("dredging", 3, ["дноуглуб", "ремонтное черпание", "поддержание глубин", "проектные глубины"])
    add("project_composition", 2, ["состав объекта", "проектом предусмотрено", "предусматривается осуществлять", "предусматривается выполнить", "в следующей последовательности", "в состав входят", "основные сооружения", "инфраструктура объекта"])
    add("environmental_noise", 4, ["климат", "геология", "гидрология", "почвы", "растительный мир", "животный мир", "фоновые концентрации", "методика расчета", "список литературы", "общественные обсуждения"])
    add("environmental_noise", 5, ["нвос", "загрязняющее вещество", "загрязняющих веществ", "выброс", "валовый выброс", "атмосферный воздух", "сточные воды", "сброс сточных вод", "рыбохозяйственного значения"])
    return scores


def apply_topic_overrides(scores: dict[str, int], text: str) -> None:
    if is_contact_or_organization_address_context(text):
        for topic in ["location", "vessels", "berths", "cargo", "capacity", "technology", "equipment", "rail"]:
            scores.pop(topic, None)
        scores["general_port_context_noise"] = max(scores.get("general_port_context_noise", 0), 10)
    if is_natural_conditions_context(text):
        for topic in ["location", "vessels", "berths", "cargo", "capacity", "technology", "equipment", "rail"]:
            scores.pop(topic, None)
        scores["environmental_noise"] = max(scores.get("environmental_noise", 0), 10)
    if is_capacity_without_project_measurement_context(text):
        scores.pop("capacity", None)
        if has_terminal_process_description(text):
            scores["technology"] = max(scores.get("technology", 0), 8)
    if is_auxiliary_engineering_context(text):
        scores.pop("capacity", None)
        scores.pop("equipment", None)
        scores["auxiliary_equipment_noise"] = max(scores.get("auxiliary_equipment_noise", 0), 10)
    if is_general_port_context(text):
        scores.pop("location", None)
        scores.pop("vessels", None)
        scores.pop("berths", None)
        scores.pop("cargo", None)
        scores.pop("capacity", None)
        scores["general_port_context_noise"] = max(scores.get("general_port_context_noise", 0), 10)
    if is_labor_safety_cargo_noise(text):
        scores.pop("cargo", None)
        scores["auxiliary_equipment_noise"] = max(scores.get("auxiliary_equipment_noise", 0), 10)
    if is_generic_automation_context(text):
        scores.pop("technology", None)
        scores.pop("equipment", None)
        scores["auxiliary_equipment_noise"] = max(scores.get("auxiliary_equipment_noise", 0), 10)
    if is_low_value_operational_context(text):
        scores.pop("technology", None)
        scores.pop("equipment", None)
        scores.pop("warehouses", None)
        scores["auxiliary_equipment_noise"] = max(scores.get("auxiliary_equipment_noise", 0), 10)
    if is_regulatory_or_waste_definition_context(text):
        scores.pop("technology", None)
        scores.pop("equipment", None)
        scores.pop("warehouses", None)
        scores.pop("vessels", None)
        scores.pop("location", None)
        scores.pop("cargo", None)
        scores.pop("capacity", None)
        scores.pop("rail", None)
        scores.pop("berths", None)
        scores["environmental_noise"] = max(scores.get("environmental_noise", 0), 10)
    if is_security_or_access_control_context(text):
        scores.pop("technology", None)
        scores.pop("equipment", None)
        scores.pop("cargo", None)
        scores.pop("capacity", None)
        scores["auxiliary_equipment_noise"] = max(scores.get("auxiliary_equipment_noise", 0), 10)
    if is_construction_protection_context(text):
        scores.pop("technology", None)
        scores.pop("equipment", None)
        scores.pop("cargo", None)
        scores.pop("capacity", None)
        scores.pop("rail", None)
        scores.pop("berths", None)
        scores.pop("location", None)
        scores["auxiliary_equipment_noise"] = max(scores.get("auxiliary_equipment_noise", 0), 10)
    if is_no_production_resource_context(text):
        scores.pop("technology", None)
        scores.pop("cargo", None)
        scores["auxiliary_equipment_noise"] = max(scores.get("auxiliary_equipment_noise", 0), 10)
    if is_auxiliary_equipment_capacity_context(text) or is_non_terminal_power_context(text):
        scores.pop("capacity", None)
        scores["auxiliary_equipment_noise"] = max(scores.get("auxiliary_equipment_noise", 0), 10)
    if is_berth_characteristics_context(text):
        competing_score = max(scores.get("cargo", 0), scores.get("capacity", 0), scores.get("technology", 0))
        scores["berths"] = max(scores.get("berths", 0), competing_score + 2, 8)
    if is_project_composition_context(text):
        competing_score = max(
            scores.get("berths", 0),
            scores.get("equipment", 0),
            scores.get("technology", 0),
            scores.get("cargo", 0),
        )
        scores["project_composition"] = max(scores.get("project_composition", 0), competing_score + 2, 10)


def is_contact_or_organization_address_context(text: str) -> bool:
    if any(marker in text for marker in ["сведения о заказчике", "заказчик:", "заказчик "]):
        return False
    project_location_markers = [
        "место реализации",
        "месторасположение",
        "объект расположен",
        "площадка расположена",
        "причал",
        "в акватории морского порта",
        "в границах морского порта",
        "перевал",
        "перегруз",
    ]
    if any(marker in text for marker in ["юридический адрес", "почтовый адрес", "фактический адрес"]) and not any(
        marker in text for marker in project_location_markers
    ):
        return True
    contact_hits = sum(
        1
        for marker in [
            "полное наименование организации",
            "сокращенное наименование организации",
            "полное наименование:",
            "сокращенное наименование:",
            "юридический адрес",
            "почтовый адрес",
            "фактический адрес",
            "тел.",
            "телефон",
            "e-mail",
            "электронная почта",
            "контактное лицо",
            "разработчик документации",
            "разработчик:",
        ]
        if marker in text
    )
    if contact_hits < 2:
        return False
    return not any(marker in text for marker in project_location_markers)


def is_natural_conditions_context(text: str) -> bool:
    if any(marker in text for marker in ["место реализации", "месторасположение", "объект расположен"]):
        return False
    natural_markers = [
        "рельеф и геологическое строение",
        "геоморфологическом отношении",
        "инженерно-геолог",
        "геологическ",
        "литологическ",
        "аллювиальн",
        "суглин",
        "галечник",
        "пойме р.",
        "пойма реки",
        "поверхность участка",
        "грунтовые воды",
        "гидрогеологическ",
    ]
    return sum(1 for marker in natural_markers if marker in text) >= 2


def is_capacity_without_project_measurement_context(text: str) -> bool:
    if "грузооборот" not in text and "мощность" not in text:
        return False
    if has_terminal_capacity_context(text) and re.search(
        r"\d[\d\s,.]*(?:млн|тыс|тысяч|тонн|т/год|тонн/год|тонн в год|teu|дфэ|контейнер)",
        text,
    ):
        return False
    if re.search(r"\d[\d\s,.]*\s*(?:т/год|тонн/год|тонн в год|teu/год|дфэ/год)", text):
        return False
    return True


def is_auxiliary_equipment_capacity_context(text: str) -> bool:
    if not any(
        marker in text
        for marker in [
            "компрессор",
            "компрессорная станция",
            "сжатого воздуха",
            "рабочее давление",
            "мпа",
            "м3/мин",
            "м3 / мин",
            "осушители",
            "регуляторы давления",
        ]
    ):
        return False
    if has_terminal_capacity_context(text):
        return False
    return any(marker in text for marker in ["производительность", "q=", "м3/мин", "мпа"])


def is_auxiliary_engineering_context(text: str) -> bool:
    if has_terminal_capacity_context(text):
        return False
    auxiliary_markers = [
        "кнс",
        "канализационная насосная станция",
        "насосная станция",
        "инженерные сети",
        "сети водоснабжения",
        "сети водоотведения",
        "сети канализации",
        "ливневая канализация",
        "дренажная призма",
        "фундаментная плита",
        "сжатого воздуха",
        "компрессорная станция",
        "электроснабжение",
        "электроустановка",
        "электроустановки",
        "заземление",
        "зануление",
        "молниезащита",
        "система заземления",
        "трансформатор",
        "кабель",
    ]
    construction_markers = ["устройство", "монтаж", "прокладка", "переустройство", "подключение"]
    return any(marker in text for marker in auxiliary_markers) and any(
        marker in text for marker in construction_markers
    )


def is_general_port_context(text: str) -> bool:
    object_markers = [
        "объект расположен",
        "проектируемый объект",
        "район проектирования",
        "место реализации",
        "местоположение объекта",
        "участок расположен",
        "причал №",
        "причал n",
    ]
    if any(marker in text for marker in object_markers):
        return False
    general_markers = [
        "морской порт открыт для навигации",
        "организации плавания судов",
        "ледокольной проводки",
        "капитаном морского порта",
        "радиовахту",
        "якорных стоянках",
        "фарватер",
        "лоцманская проводка",
        "правила плавания",
    ]
    return any(marker in text for marker in general_markers)


def is_labor_safety_cargo_noise(text: str) -> bool:
    if not any(marker in text for marker in ["охране труда", "опасных и вредных факторов", "рабочей зоне"]):
        return False
    return any(marker in text for marker in ["перемещение груза вручную", "зерновая пыль", "шум и вибрация"])


def is_generic_automation_context(text: str) -> bool:
    if any(marker in text for marker in ["схема перевалки", "прием груза", "отгрузка зерна", "подача зерна"]):
        return False
    generic_markers = [
        "уровень автоматизации",
        "система автоматизированного управления",
        "средств дау",
        "производственной и аварийной сигнализации",
        "противоаварийной защиты",
        "плк",
        "дискретные входные сигналы",
        "дискретные выходные сигналы",
        "управление электроприводами",
        "дистанционный централизованный пуск",
        "местное управление для каждой единицы оборудования",
        "аварийную остановку всех электродвигателей",
        "тип комплектных датчиков",
        "тросовый выключатель аварийной остановки",
    ]
    hits = sum(1 for marker in generic_markers if marker in text)
    if hits >= 2:
        return True
    return hits >= 1 and any(marker in text for marker in ["формуле", "4-20 ма", "кнопок стоп", "взрывозащит"])


def is_low_value_operational_context(text: str) -> bool:
    if has_terminal_process_description(text):
        return False
    markers = [
        "РѕСЂРіР°РЅРёР·Р°С†РёСЏ С‚СЂСѓРґР° РЅР° СЂР°Р±РѕС‡РёС… РјРµСЃС‚Р°С…",
        "С‚РёРїРѕРІС‹Рј РїСЂРѕРµРєС‚РѕРј РѕСЂРіР°РЅРёР·Р°С†РёРё С‚СЂСѓРґР°",
        "РїР»Р°РЅРёСЂРѕРІР°РЅРёРµ Рё РѕСЂРіР°РЅРёР·Р°С†РёСЏ СЂР°Р±РѕС‡РµРіРѕ РјРµСЃС‚Р°",
        "СЃР°РЅРёС‚Р°СЂРЅРѕ -РіРёРіРёРµРЅРёС‡РµСЃРєРёС…",
        "С„РёР·РёС‡РµСЃРєРѕРјСѓ РёР·- РЅРѕСЃСѓ",
        "С„РёР·РёС‡РµСЃРєРѕРјСѓ РёР·РЅРѕСЃСѓ",
        "РїР»Р°РЅРѕРІРѕ -РїСЂРµРґСѓРїСЂРµРґРёС‚РµР»СЊРЅРѕРіРѕ СЂРµРјРѕРЅС‚Р°",
        "РїР»Р°РЅРѕРІРѕ-РїСЂРµРґСѓРїСЂРµРґРёС‚РµР»СЊРЅРѕРіРѕ СЂРµРјРѕРЅС‚Р°",
        "СЃРёСЃС‚РµРјРµ РїР»Р°РЅРѕРІРѕ",
        "РІРµСЂРѕСЏС‚РЅРѕСЃС‚СЊ РІР·СЂС‹РІРѕРІ",
    ]
    return any(marker in text for marker in markers)


def is_regulatory_or_waste_definition_context(text: str) -> bool:
    regulatory_hits = sum(
        1
        for marker in [
            "РїРѕСЃС‚Р°РЅРѕРІР»РµРЅРёРµ РїСЂР°РІРёС‚РµР»СЊСЃС‚РІР° СЂС„",
            "РїСЂРёРєР°Р· РјРёРЅРёСЃС‚РµСЂСЃС‚РІР° С‚СЂР°РЅСЃРїРѕСЂС‚Р°",
            "РѕР± СѓС‚РІРµСЂР¶РґРµРЅРёРё РѕР±СЏР·Р°С‚РµР»СЊРЅС‹С… РїРѕСЃС‚Р°РЅРѕРІР»РµРЅРёР№",
            "СЂР°СЃРїРѕСЂСЏР¶РµРЅРёРµ РєР°РїРёС‚Р°РЅР° РјРѕСЂСЃРєРѕРіРѕ РїРѕСЂС‚Р°",
            "РѕР± СѓСЃС‚Р°РЅРѕРІР»РµРЅРёРё РіСЂР°РЅРёС† РјРѕСЂСЃРєРѕРіРѕ РїРѕСЂС‚Р°",
        ]
        if marker in text
    )
    if regulatory_hits >= 2:
        return True
    waste_markers = [
        "СЃРєР»Р°РґРёСЂРѕРІР°РЅРёРµ РѕС‚С…РѕРґРѕРІ",
        "С‚СЂР°РЅСЃРїРѕСЂС‚РёСЂРѕРІР°РЅРёРµ РѕС‚С…РѕРґРѕРІ",
        "СЂР°Р·РјРµС‰РµРЅРёСЏ РѕС‚С…РѕРґРѕРІ",
        "РѕР±СЉРµРєС‚С‹ С…СЂР°РЅРµРЅРёСЏ РѕС‚С…РѕРґРѕРІ",
        "РѕР±СЉРµРєС‚С‹ Р·Р°С…РѕСЂРѕРЅРµРЅРёСЏ",
        "РїРѕР»РёРіРѕРЅ, С€Р»Р°РјРѕС…СЂР°РЅРёР»РёС‰Рµ",
        "РіСЌСЌ РіРѕСЃСѓРґР°СЂСЃС‚РІРµРЅРЅР°СЏ СЌРєРѕР»РѕРіРёС‡РµСЃРєР°СЏ СЌРєСЃРїРµСЂС‚РёР·Р°",
    ]
    return any(marker in text for marker in waste_markers)


def is_security_or_access_control_context(text: str) -> bool:
    markers = [
        "С€Р»Р°РіР±Р°СѓРј",
        "РёРЅР¶РµРЅРµСЂРЅРѕ- С‚РµС…РЅРёС‡РµСЃРєРёРјРё СЃСЂРµРґСЃС‚РІР°РјРё РѕС‚Р±",
        "РёРЅР¶РµРЅРµСЂРЅРѕ-С‚РµС…РЅРёС‡РµСЃРєРёРјРё СЃСЂРµРґСЃС‚РІР°РјРё РѕС‚Р±",
        "РґРѕ РѕРєРѕРЅС‡Р°РЅРёСЏ РїСЂРѕРІРµРґРµРЅРёСЏ РґРѕСЃРјРѕС‚СЂР°",
        "СЃСЂРµРґСЃС‚РІР° Р·Р°С‰РёС‚С‹ РјРѕР¶РµС‚ Р±С‹С‚СЊ РїСЂРё РЅРµРѕР±С…РѕРґРёРјРѕСЃС‚Рё РѕС‚РєРѕСЂСЂРµРєС‚РёСЂ",
    ]
    return any(marker in text for marker in markers)


def is_construction_protection_context(text: str) -> bool:
    if has_terminal_process_description(text):
        return False
    markers = [
        "РѕС‚РјРѕСЃС‚РєСѓ СЃРѕРіР»Р°СЃРЅРѕ СЂР°Р·РґРµР»Сѓ",
        "РѕР±РјР°Р·Р°С‚СЊ РіРѕСЂСЏС‡РёРј Р±РёС‚СѓРјРѕРј",
        "РІС‚РѕСЂРёС‡РЅРѕР№ Р·Р°С‰РёС‚С‹ РїРѕРґР·РµРјРЅРѕР№ РєРѕРЅСЃС‚СЂСѓРєС†РёРё",
        "Р·Р°С‰РёС‚РЅРѕРµ Р·Р°Р·РµРјР»РµРЅРёРµ",
        "СѓСЂР°РІРЅРёРІР°РЅРёРµ РїРѕС‚РµРЅС†РёР°Р»РѕРІ",
        "РґРІРѕР№РЅР°СЏ РёР·РѕР»СЏС†РёСЏ",
        "СЃРёСЃС‚РµРјР° Р·Р°Р·РµРјР»РµРЅРёСЏ tn",
        "РїРѕРІС‚РѕСЂРЅРѕРµ Р·Р°Р·РµРјР»РµРЅРёРµ",
        "СЂРµС€РµРЅРёСЏ РїРѕ РјРѕР»РЅРёРµР·Р°С‰РёС‚Рµ",
    ]
    return any(marker in text for marker in markers)


def is_no_production_resource_context(text: str) -> bool:
    markers = [
        "РїСЂРѕРµРєС‚РёСЂСѓРµРјС‹Р№ РѕР±СЉРµРєС‚ СЏРІР»СЏРµС‚СЃСЏ РїСЂРѕРёР·РІРѕРґСЃС‚РІРµРЅРЅС‹Рј РѕР±СЉРµРєС‚РѕРј Р±РµР· РїСЂРѕРёР·РІРѕРґСЃС‚РІР°",
        "РїРѕС‚СЂРµР±РЅРѕСЃС‚СЊ РІ СЃС‹СЂСЊРµ Рё РјР°С‚РµСЂРёР°Р»Р°С… РѕС‚СЃСѓС‚СЃС‚РІ",
        "СЃС‹СЂСЊС‘, РІС‚РѕСЂРёС‡РЅС‹Рµ СЌРЅРµСЂРіРѕСЂРµСЃСѓСЂС‹, РѕС‚С…РѕРґС‹ РїСЂРѕРёР·РІРѕРґСЃС‚РІР° РЅРµ РёСЃРїРѕР»СЊР·СѓСЋС‚СЃСЏ",
    ]
    return any(marker in text for marker in markers)


def has_terminal_process_description(text: str) -> bool:
    return any(
        marker in text
        for marker in [
            "СЃС…РµРјР° РїРµСЂРµРІР°Р»РєРё",
            "С‚РµС…РЅРѕР»РѕРіРёСЏ РїРµСЂРµРІР°Р»РєРё",
            "РїСЂРёРµРј РіСЂСѓР·Р°",
            "РїРѕРіСЂСѓР·РєР° РЅР° РјРѕСЂСЃРєРёРµ СЃСѓРґР°",
            "РїРѕРіСЂСѓР·РєР° РЅР° СЃСѓРґРЅРѕ",
            "РѕС‚РіСЂСѓР·РєР° Р·РµСЂРЅР°",
            "РїРѕРґР°С‡Р° Р·РµСЂРЅР°",
            "РїРµСЂРµРІР°Р»РєР° РіСЂСѓР·РѕРІ",
        ]
    )


def is_project_composition_context(text: str) -> bool:
    sequence_markers = [
        "предусматривается осуществлять в следующей последовательности",
        "предусматривается выполнить в следующей последовательности",
        "в следующей последовательности",
    ]
    if any(marker in text for marker in sequence_markers) and any(
        marker in text for marker in ["реконструкция", "устройство", "демонтаж", "монтаж"]
    ):
        return True
    if any(marker in text for marker in ["проектом предусмотрена реконструкция", "проектом предусмотрено"]):
        return sum(1 for marker in ["причал", "отгрузочн", "галере", "башн", "линии"] if marker in text) >= 2
    if "реконструкция причала" in text and "с устройством" in text:
        return sum(1 for marker in ["отгрузочн", "галере", "башн", "линии", "соединяющ"] if marker in text) >= 2
    return False


def is_non_terminal_power_context(text: str) -> bool:
    if has_terminal_capacity_context(text):
        return False
    if not any(marker in text for marker in ["мощность", "производительность"]):
        return False
    return any(
        marker in text
        for marker in [
            "электропитание",
            "электроснабжение",
            "ибп",
            "источник бесперебойного питания",
            "напряжение",
            "токоприемник",
            "выпрямитель",
            "потребляемая нагрузка",
            "сервер",
            "квт",
            "ква",
        ]
    )


def has_terminal_capacity_context(text: str) -> bool:
    return any(
        marker in text
        for marker in [
            "грузооборот",
            "объем перевалки",
            "объем перегрузки",
            "перевалка",
            "перегрузка",
            "отгрузка",
            "номенклатура грузов",
            "виды грузов",
            "грузов",
            "т/год",
            "тонн/год",
            "тонн в год",
            "млн т",
            "млн тонн",
            "тыс. т",
            "тыс. тонн",
            "teu/год",
            "дфэ/год",
        ]
    )


def is_berth_characteristics_context(text: str) -> bool:
    if "причал" not in text:
        return False
    structural_markers = [
        "конструктивный тип сооружения",
        "вертикальная стенка",
        "причальная стенка",
        "длина",
        "ширина",
        "отметка дна",
        "отметка верха",
        "тип фундамента",
        "глубина фундамента",
        "сваи",
        "шпунт",
        "кордон",
        "глубина у причала",
    ]
    hits = sum(1 for marker in structural_markers if marker in text)
    if hits >= 2:
        return True
    return "реконструкция причала" in text and any(marker in text for marker in ["шпунт", "сваи", "фундамент"])


def build_fact_candidates(
    topic_primary: str,
    topic_secondary: list[str],
    fragment_role: str,
) -> list[str]:
    if fragment_role != "core_evidence":
        return []
    output: list[str] = []
    for topic in [topic_primary, *topic_secondary]:
        if topic not in CORE_TOPICS:
            continue
        for fact_type in CORE_FACTS_BY_TOPIC.get(topic, []):
            if fact_type not in output:
                output.append(fact_type)
    return output


def map_section_type_to_topic(section_type: str) -> str | None:
    mapping = {
        "project_identity": "project_identity",
        "location": "location",
        "cargo": "cargo",
        "capacity": "capacity",
        "technology": "technology",
        "equipment": "equipment",
        "rail": "rail",
        "berths": "berths",
        "warehouses": "warehouses",
        "vessels": "vessels",
        "dredging": "dredging",
    }
    return mapping.get(section_type)


def pick_topic(scores: dict[str, int], fragment_format: str) -> str:
    if fragment_format in {"toc", "layout_noise"}:
        return "environmental_noise" if scores.get("environmental_noise") else "unknown"
    if not scores:
        return "unknown"
    if is_environmental_noise_dominant(scores):
        return "environmental_noise"
    priority = {
        "project_identity": 100,
        "location": 95,
        "capacity": 90,
        "cargo": 85,
        "technology": 80,
        "equipment": 75,
        "rail": 70,
        "berths": 65,
        "warehouses": 60,
        "vessels": 55,
        "dredging": 50,
        "project_composition": 82,
        "auxiliary_equipment_noise": 6,
        "general_port_context_noise": 6,
        "environmental_noise": 5,
    }
    return max(scores.items(), key=lambda item: (item[1], priority.get(item[0], 0), item[0]))[0]


def is_environmental_noise_dominant(scores: dict[str, int]) -> bool:
    environmental = scores.get("environmental_noise", 0)
    if environmental < 5:
        return False
    project_scores = [
        score
        for topic, score in scores.items()
        if topic not in {"environmental_noise", "unknown"}
    ]
    return environmental >= max(project_scores or [0])


def infer_fragment_role(topic: str, fragment_format: str, parse_quality: str | None, document_role_rank: str | None) -> str:
    if fragment_format in {"toc", "layout_noise"} or parse_quality == "layout_noise":
        return "noise"
    if topic in NOISE_TOPICS:
        return "noise"
    if document_role_rank == "exclude_from_primary_profile":
        return "noise"
    if topic in CORE_TOPICS:
        return "core_evidence"
    if topic in SUPPORTING_TOPICS:
        return "supporting_evidence"
    return "noise"


def infer_source_scope(topic: str, text: str) -> str:
    if topic in CORE_TOPICS or topic in SUPPORTING_TOPICS:
        if any(marker in text for marker in ["проектом предусмотрено", "объект расположен", "намечаемая деятельность", "заказчик"]):
            return "project_specific"
        if topic == "location":
            return "site_context"
        return "project_specific"
    if topic == "environmental_noise":
        return "environment_context"
    return "unresolved"


def infer_fact_extraction_mode(fragment_role: str, topic: str, fragment_format: str) -> str:
    if fragment_role == "noise":
        return "skip"
    if fragment_role == "core_evidence" and topic in CORE_TOPICS:
        return "rule_extract"
    if fragment_format in {"table", "mixed_table_text"} and topic in {"cargo", "capacity"}:
        return "rule_extract"
    return "keep_as_text_evidence"


def infer_evidence_priority(
    *,
    topic_primary: str,
    fragment_role: str,
    fragment_format: str,
    parse_quality: str | None,
    document_role_rank: str | None,
) -> tuple[str, str]:
    if fragment_role == "noise":
        return "exclude", f"noise:{topic_primary}"
    if document_role_rank == "primary" and topic_primary in CORE_TOPICS:
        return "must_include", f"primary_doc_{topic_primary}"
    if topic_primary in CORE_TOPICS:
        return "must_include", f"core_{topic_primary}"
    if fragment_format in {"table", "mixed_table_text"} and topic_primary in {"cargo", "capacity"}:
        return "must_include", "cargo_capacity_table"
    if parse_quality in {"layout_noise", "ocr_or_encoding_noise"}:
        return "reserve", "low_parse_quality_supporting"
    return "include_if_space", f"supporting_{topic_primary}"


def build_extractive_brief(text: str, topic: str, max_sentences: int = 3) -> str | None:
    sentences = split_sentences(text)
    if not sentences:
        return None
    markers = topic_markers(topic)
    ranked = []
    for index, sentence in enumerate(sentences):
        low = normalize(sentence)
        score = sum(1 for marker in markers if marker in low)
        if score <= 0 and topic != "unknown":
            continue
        ranked.append((score, -index, sentence.strip()))
    if not ranked:
        ranked = [(0, -index, sentence.strip()) for index, sentence in enumerate(sentences[:max_sentences])]
    selected = [item[2] for item in sorted(ranked, reverse=True)[:max_sentences]]
    selected.sort(key=lambda sentence: text.find(sentence))
    brief = " ".join(selected).strip()
    if len(brief) > 1200:
        brief = brief[:1200].rsplit(" ", 1)[0].strip()
    return brief or None


def split_sentences(text: str) -> list[str]:
    normalized = re.sub(r"\s+", " ", (text or "").strip())
    if not normalized:
        return []
    return [part.strip() for part in re.split(r"(?<=[.!?])\s+(?=[А-ЯA-Z0-9])", normalized) if len(part.strip()) >= 40]


def topic_markers(topic: str) -> list[str]:
    markers = {
        "project_identity": ["заказчик", "наименование объекта", "намечаемая деятельность", "обоснование"],
        "location": ["объект расположен", "место реализации", "акватории", "морского порта", "кадастровый"],
        "cargo": ["груз", "перегруз", "номенклатура", "уголь", "сера", "удобр", "нефть", "контейнер"],
        "capacity": ["мощность", "производительность", "грузооборот", "млн", "тыс", "т/год", "teu"],
        "technology": ["технолог", "разгруз", "погруз", "транспортиров", "хранение"],
        "equipment": ["оборуд", "конвейер", "кран", "погрузчик", "перегружатель"],
        "rail": ["железнодорож", "вагон", "станция", "путь", "фронт выгрузки"],
        "berths": ["причал", "швартов", "кордон", "глубина"],
        "warehouses": ["склад", "силос", "резервуар", "емкость"],
        "vessels": ["судно", "дедвейт", "осадка", "балкер", "танкер"],
        "dredging": ["дноуглуб", "черпание", "глубин"],
        "project_composition": ["состав объекта", "предусмотрено", "в состав входят"],
    }
    return markers.get(topic, [])


def infer_llm_action(fragment_role: str, topic: str, topic_scores: dict[str, int], fragment_format: str) -> str:
    if fragment_role == "noise":
        return "none"
    if topic == "unknown":
        return "classify"
    if fragment_format in {"table", "mixed_table_text"} and topic in {"cargo", "capacity"}:
        return "extract_facts"
    if fragment_role == "supporting_evidence":
        return "brief"
    if topic_scores.get(topic, 0) < 3:
        return "classify"
    return "none"


def infer_confidence(scores: dict[str, int], topic: str, fragment_format: str, parse_quality: str | None) -> str:
    if fragment_format in {"toc", "layout_noise"} or parse_quality == "layout_noise":
        return "high" if topic == "environmental_noise" else "low"
    score = scores.get(topic, 0)
    if score >= 6:
        return "high"
    if score >= 3:
        return "medium"
    return "low"


# These overrides intentionally duplicate the earlier helper names. They keep the
# new low-value evidence rules readable in normal UTF-8 text while the legacy
# marker lists above are still displayed as mojibake in some Windows consoles.
def is_low_value_operational_context(text: str) -> bool:
    if has_terminal_process_description(text):
        return False
    markers = [
        "организация труда на рабочих местах",
        "типовым проектом организации труда",
        "планирование и организация рабочего места",
        "санитарно-гигиенических",
        "санитарно -гигиенических",
        "физическому износу",
        "физическому из- носу",
        "планово-предупредительного ремонта",
        "планово -предупредительного ремонта",
        "системе планово",
        "вероятность взрывов",
    ]
    return any(marker in text for marker in markers)


def is_regulatory_or_waste_definition_context(text: str) -> bool:
    regulatory_hits = sum(
        1
        for marker in [
            "постановление правительства рф",
            "приказ министерства транспорта",
            "об утверждении обязательных постановлений",
            "распоряжение капитана морского порта",
            "об установлении границ морского порта",
        ]
        if marker in text
    )
    if regulatory_hits >= 2:
        return True
    waste_markers = [
        "складирование отходов",
        "транспортирование отходов",
        "размещения отходов",
        "объекты хранения отходов",
        "объекты захоронения",
        "полигон, шламохранилище",
        "гээ государственная экологическая экспертиза",
    ]
    return any(marker in text for marker in waste_markers)


def is_security_or_access_control_context(text: str) -> bool:
    markers = [
        "шлагбаум",
        "инженерно- техническими средствами отб",
        "инженерно-техническими средствами отб",
        "до окончания проведения досмотра",
        "средства защиты может быть при необходимости откорректир",
    ]
    return any(marker in text for marker in markers)


def is_construction_protection_context(text: str) -> bool:
    if has_terminal_process_description(text):
        return False
    markers = [
        "отмостку согласно разделу",
        "обмазать горячим битумом",
        "вторичной защиты подземной конструкции",
        "защитное заземление",
        "уравнивание потенциалов",
        "двойная изоляция",
        "система заземления tn",
        "повторное заземление",
        "решения по молниезащите",
    ]
    return any(marker in text for marker in markers)


def is_no_production_resource_context(text: str) -> bool:
    markers = [
        "проектируемый объект является производственным объектом без производства",
        "потребность в сырье и материалах отсутств",
        "сырьё, вторичные энергоресурсы, отходы производства не используются",
    ]
    return any(marker in text for marker in markers)


def has_terminal_process_description(text: str) -> bool:
    return any(
        marker in text
        for marker in [
            "схема перевалки",
            "технология перевалки",
            "прием груза",
            "погрузка на морские суда",
            "погрузка на судно",
            "отгрузка зерна",
            "подача зерна",
            "перевалка грузов",
        ]
    )


def is_generic_automation_context(text: str) -> bool:
    if any(marker in text for marker in ["схема перевалки", "прием груза", "отгрузка зерна", "подача зерна"]):
        return False
    generic_markers = [
        "уровень автоматизации",
        "система автоматизированного управления",
        "автоматизация технологических процессов",
        "программируемый промышленный контроллер",
        "по заданному алгоритму",
        "цифровые технологии получения, обработки, передачи информации",
        "диагностике текущего состояния технологического оборудования",
        "средств дау",
        "производственной и аварийной сигнализации",
        "противоаварийной защиты",
        "плк",
        "дискретные входные сигналы",
        "дискретные выходные сигналы",
        "управление электроприводами",
        "дистанционный централизованный пуск",
        "местное управление для каждой единицы оборудования",
        "аварийную остановку всех электродвигателей",
        "тип комплектных датчиков",
        "тросовый выключатель аварийной остановки",
    ]
    hits = sum(1 for marker in generic_markers if marker in text)
    if hits >= 1 and any(marker in text for marker in ["контроллер", "автоматизац", "алгоритм", "сигнализац"]):
        return True
    return hits >= 2


def is_low_value_operational_context(text: str) -> bool:
    if has_terminal_process_description(text):
        return False
    markers = [
        "организация труда на рабочих местах",
        "типовым проектом организации труда",
        "планирование и организация рабочего места",
        "санитарно-гигиенических",
        "санитарно -гигиенических",
        "физическому износу",
        "физическому из- носу",
        "планово-предупредительного ремонта",
        "планово -предупредительного ремонта",
        "системе планово",
        "вероятность взрывов",
        "технического паспорта взрывобезопасности",
        "главный инженер предприятия",
        "лица, ответственные за взрывобезопасность",
        "кнопка стоп",
        "кнопка «стоп»",
        "по радиосвязи сообщить в штаб го",
        "сообщить в штаб го",
        "выставить оцепление",
    ]
    return any(marker in text for marker in markers)


def is_regulatory_or_waste_definition_context(text: str) -> bool:
    regulatory_hits = sum(
        1
        for marker in [
            "постановление правительства рф",
            "приказ министерства транспорта",
            "об утверждении обязательных постановлений",
            "распоряжение капитана морского порта",
            "об установлении границ морского порта",
        ]
        if marker in text
    )
    if regulatory_hits >= 2:
        return True
    waste_markers = [
        "складирование отходов",
        "транспортирование отходов",
        "перевозка отходов",
        "размещения отходов",
        "объекты хранения отходов",
        "объекты захоронения",
        "полигон, шламохранилище",
        "гээ государственная экологическая экспертиза",
        "штормовые и дождевые воды",
        "условно - чистыми и сбрасываются в море",
        "хозяйственно-бытовые сточные воды",
        "хозяйственно- бытовые сточные воды",
        "септик",
        "воздействие на атмосферу",
        "источники загрязнения атмосферы",
        "двигателей внутреннего сгорания",
        "уровни звукового давления",
        "источники шума",
        "зоны с особыми условиями использования территории",
        "объекта культурного наследия",
        "публичного сервитута",
    ]
    return any(marker in text for marker in waste_markers)


def is_construction_protection_context(text: str) -> bool:
    if has_terminal_process_description(text):
        return False
    markers = [
        "отмостку согласно разделу",
        "обмазать горячим битумом",
        "вторичной защиты подземной конструкции",
        "защитное заземление",
        "уравнивание потенциалов",
        "двойная изоляция",
        "система заземления tn",
        "повторное заземление",
        "решения по молниезащите",
        "техническому учету электроэнергии",
        "исключить нерациональный расход электроэнергии",
        "основными потребителями электрической энергии",
        "асинхронные двигатели переменного тока",
        "проверить легкость вращения вала двигателя",
        "при заклинивании",
        "поменять любые две фазы местами",
        "спустить воздух из насоса",
        "обеспечения транспортной безопасности",
        "линии связи",
        "устойчивое и безопасное функционирование",
        "сведения о разделах и пунктах проектной документации",
        "технический регламент о безопасности зданий",
        "суточный максимум осадков",
        "снежный покров",
        "климат",
    ]
    return any(marker in text for marker in markers)


def is_general_port_context(text: str) -> bool:
    object_markers = [
        "объект расположен",
        "проектируемый объект",
        "район проектирования",
        "место реализации",
        "местоположение объекта",
        "участок расположен",
        "причал №",
        "причал n",
    ]
    if any(marker in text for marker in object_markers):
        return False
    general_markers = [
        "морской порт открыт для навигации",
        "организации плавания судов",
        "ледокольной проводки",
        "капитаном морского порта",
        "радиовахту",
        "якорных стоянках",
        "фарватер",
        "лоцманская проводка",
        "правила плавания",
        "скорость, угол подхода судов к причалам",
        "число и мощность буксиров",
        "сложности ледовой обстановки",
        "регламентируются обязательными постановлениями",
    ]
    return any(marker in text for marker in general_markers)
