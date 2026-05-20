from __future__ import annotations

from dataclasses import dataclass
from typing import Any
import re

from ovos_monitor.pipeline.ocr_normalization import normalize_domain_ocr_splits


PRIMARY_DOCUMENT_TYPES = {
    "pz",
    "tx",
    "ovos",
    "business_justification",
    "generic_project_doc",
}

SECONDARY_DOCUMENT_TYPES = {
    "appendix",
    "oos",
    "pzu2",
    "other_material",
}

EXCLUDED_DOCUMENT_TYPES = {
    "notice",
    "plrn",
    "vbr",
    "ovvbr",
    "ohd",
    "eohd",
    "pos",
    "gchs",
    "pb",
    "tbe",
    "navigation_safety",
    "graphics",
    "calculations",
}

LEGACY_DOCUMENT_SET_TYPE_MAP = {
    "project_docs_full": "project_documentation",
    "project_docs_plus_ovos": "project_documentation",
    "business_justification_plus_ovos": "business_justification",
    "business_justification": "business_justification",
    "ovos_only": "environmental_justification",
    "larn_plan": "plarn_larn",
    "mixed": "mixed",
    "unknown": "unknown",
}

TARGET_DOCUMENT_SET_TYPES = {
    "project_documentation",
    "business_justification",
    "environmental_justification",
    "plarn_larn",
    "mixed",
    "unknown",
}


@dataclass
class DocumentClassificationInput:
    file_name: str
    announcement_title: str | None
    metadata_text: str | None
    preview_text: str | None
    clean_text: str | None


@dataclass
class DocumentClassificationResult:
    document_type: str
    document_role_rank: str
    project_scope_hint: str | None
    profile_hint: str | None
    classification_confidence: str
    classification_reason: str
    signals: dict[str, Any]


@dataclass
class AnnouncementClassificationSummary:
    document_set_type: str
    project_scope_type: str
    profile_type: str
    signals: dict[str, Any]


def normalize_document_set_type(value: str | None) -> str:
    if not value:
        return "unknown"
    normalized = LEGACY_DOCUMENT_SET_TYPE_MAP.get(value, value)
    if normalized in TARGET_DOCUMENT_SET_TYPES:
        return normalized
    return "unknown"


def classify_document(payload: DocumentClassificationInput) -> DocumentClassificationResult:
    file_name = payload.file_name or ""
    metadata_text = payload.metadata_text or ""
    preview_text = payload.preview_text or ""
    clean_text = payload.clean_text or ""

    source_texts = {
        "filename": normalize_text(file_name),
        "title": normalize_text(payload.announcement_title or ""),
        "metadata": normalize_text(metadata_text),
        "preview": normalize_text(preview_text),
        "content": normalize_text(clean_text),
        "headings": normalize_text(extract_heading_candidates(clean_text)),
    }
    combined = "\n".join(part for part in source_texts.values() if part)
    core_project_document_signal = count_hits(
        combined,
        [
            "оценка воздействия",
            "овос",
            "пояснительная записка",
            "сведения о заказчике",
            "место размещения объекта",
            "основные проектные решения",
            "грузооборот",
            "проектная документация",
        ],
    ) >= 2

    document_type_scores: dict[str, int] = {}
    type_reasons: dict[str, list[str]] = {}

    def boost(doc_type: str, weight: int, reason: str) -> None:
        document_type_scores[doc_type] = document_type_scores.get(doc_type, 0) + weight
        type_reasons.setdefault(doc_type, []).append(reason)

    plrn_strong_markers = ["plrn", "плрн", "larn", "ларн", "mlrn", "млрн"]
    plrn_phrase_markers = [
        "ликвидац",
        "разлив",
        "боновые заграждения",
        "нефтесбор",
        "аварийн",
        "нефти",
        "нефтепродукт",
    ]
    if has_any(combined, plrn_strong_markers) or (
        not core_project_document_signal
        and count_hits(combined, plrn_phrase_markers) >= 3
        and has_any(combined, ["ликвидац", "разлив"])
        and has_any(combined, ["нефти", "нефтепродукт"])
    ):
        boost("plrn", 8, "spill_response_markers")
    if has_any(source_texts["filename"], plrn_strong_markers):
        boost("plrn", 20, "spill_response_filename_marker")
    vbr_filename_markers = ["вбр", "оввбр", "vbr"]
    if has_any(source_texts["filename"], vbr_filename_markers):
        boost("vbr", 20, "vbr_filename_marker")
    elif has_any(combined, ["водные биоресурс", "вбр", "оввбр", "водные биологическ"]) and not core_project_document_signal:
        boost("vbr", 7, "vbr_markers")
    if has_any(combined, ["охрана окружающей среды"]) or has_token(combined, "оос") or has_token(source_texts["filename"], "oos"):
        boost("oos", 6, "oos_markers")
    if has_any(source_texts["filename"], ["моос", "оос", "oos"]):
        boost("oos", 20, "oos_filename_marker")
    if has_any(combined, ["отход", "охд"]):
        boost("ohd", 5, "ohd_markers")
    if has_any(combined, ["эохд", "экологическ"]):
        boost("eohd", 5, "eohd_markers")
    if is_pos_document(source_texts["filename"], combined):
        boost("pos", 8, "pos_markers")
    if has_any(combined, ["гочс", "гражданской обороны", "чрезвычайных ситуац"]):
        boost("gchs", 8, "gchs_markers")
    if has_any(source_texts["filename"], ["гочс", "gochs"]):
        boost("gchs", 20, "gchs_filename_marker")
    if has_any(combined, ["пожарной безопас", "пб"]):
        boost("pb", 7, "pb_markers")
    if has_any(source_texts["filename"], ["пб", "pb"]):
        boost("pb", 20, "pb_filename_marker")
    if has_any(combined, ["требован", "безопасной эксплуатации", "тбе"]):
        boost("tbe", 6, "tbe_markers")
    if has_any(source_texts["filename"], ["тбэ", "tbe"]):
        boost("tbe", 20, "tbe_filename_marker")
    if has_any(combined, ["безопасность мореплавания", "безопасность судоходства", "навигацион"]):
        boost("navigation_safety", 7, "navigation_markers")
    if is_notice_document(source_texts["filename"], combined):
        boost("notice", 10, "notice_markers")
    if has_any(combined, ["приложен", "appendix"]) and not has_any(combined, ["пояснительная записка", "технологическ", "овос"]):
        boost("appendix", 5, "appendix_markers")
    if has_any(combined, ["графическ", "чертеж", "схема планировочн", "план размещения", "генплан"]):
        boost("graphics", 4, "graphics_markers")
    if has_any(combined, ["расчет", "вычислен", "нагруз", "вариант", "ведомость объемов"]):
        boost("calculations", 4, "calculation_markers")

    if has_any(combined, ["пояснительная записка", "пз", "том 1"]) and not has_any(combined, ["пзу 2", "схема планировочной организации"]):
        boost("pz", 7, "pz_markers")
    if has_any(source_texts["filename"], ["pz", "пз", "tom 1", "том 1"]):
        boost("pz", 2, "pz_filename_marker")
    if has_any(combined, ["технологическ", "техническ решения", "тх", "tx", "тр"]) or has_any(source_texts["headings"], ["описание технологического процесса", "описание технических решений"]):
        boost("tx", 7, "tx_markers")
    if has_any(source_texts["filename"], ["tkr", "tx", "ткр", "тх"]):
        boost("tx", 4, "tx_filename_marker")
    engineering_survey_markers = [
        "инженерно-геолог",
        "инженерно-геодез",
        "инженерно-гидрометеоролог",
        "игэ",
        "скважин",
        "геологическ",
    ]
    explicit_business_markers = [
        "обоснование хозяйственной деятельности",
        "обоснование намечаемой деятельности",
        "обоснование инвестиц",
        "обоснование проекта",
    ]
    if (
        (
            has_any(combined, explicit_business_markers)
            or (
                has_any(combined, ["том 1"])
                and has_any(combined, ["пояснительная записка", "общие сведения", "описание деятельности"])
            )
        )
        and not has_any(combined, engineering_survey_markers)
        and has_any(
        combined,
        ["цель", "описание деятельности", "мощност", "грузооборот", "терминал", "порт"],
        )
    ):
        boost("business_justification", 8, "business_markers")
    if (has_any(combined, ["овос", "оценка воздействия"]) or has_any(source_texts["filename"], ["ovos", "овос"])) and not has_any(combined, ["вбр", "оввбр"]):
        boost("ovos", 7, "ovos_markers")
    if has_any(source_texts["filename"], ["ovos", "овос"]):
        boost("ovos", 3, "ovos_filename_marker")
    if has_any(combined, ["пзу 2", "схема планировочной организации", "схема земельного участка"]):
        boost("pzu2", 5, "pzu2_markers")

    core_signal_hits = count_hits(
        combined,
        [
            "заказчик",
            "место расположения",
            "место реализации",
            "назначение",
            "терминал",
            "порт",
            "причал",
            "грузооборот",
            "мощност",
            "состав объекта",
            "технологическ",
        ],
    )
    if core_signal_hits >= 4 and not intersects(document_type_scores, EXCLUDED_DOCUMENT_TYPES):
        boost("generic_project_doc", 5, "generic_project_content")

    if not document_type_scores:
        boost("unknown", 1, "fallback_unknown")

    document_type, document_score = max(document_type_scores.items(), key=lambda item: (item[1], item[0]))

    project_scope_scores = score_project_scope(combined)
    project_scope_hint = pick_scope(project_scope_scores)
    profile_hint = infer_profile_type(project_scope_hint, document_type)
    document_role_rank = infer_document_role_rank(document_type, core_signal_hits)
    if document_type == "ovos" and is_appendix_document(source_texts["filename"], combined):
        document_role_rank = "secondary"
        type_reasons.setdefault(document_type, []).append("appendix_role_downgrade")
    if document_type == "tx" and is_narrow_tkr_subvolume(source_texts["filename"]):
        document_role_rank = "secondary"
        type_reasons.setdefault(document_type, []).append("tkr_subvolume_role_downgrade")
    classification_confidence = infer_confidence(document_score)

    return DocumentClassificationResult(
        document_type=document_type,
        document_role_rank=document_role_rank,
        project_scope_hint=project_scope_hint,
        profile_hint=profile_hint,
        classification_confidence=classification_confidence,
        classification_reason=";".join(type_reasons.get(document_type) or ["fallback_unknown"]),
        signals={
            "document_type_scores": document_type_scores,
            "document_type_reasons": type_reasons,
            "project_scope_scores": project_scope_scores,
            "core_signal_hits": core_signal_hits,
            "sources_present": [name for name, value in source_texts.items() if value],
        },
    )


def summarize_announcement_classification(
    document_rows: list[dict[str, Any]] | list[Any],
    announcement_title: str = "",
) -> AnnouncementClassificationSummary:
    document_types: list[str] = []
    role_ranks: list[str] = []
    scope_scores: dict[str, int] = {}
    profile_scores: dict[str, int] = {}

    for row in document_rows:
        relevance_value = string_value(row, "is_relevant")
        if relevance_value is not None and relevance_value.lower() in {"0", "false", "no"}:
            continue
        document_type = string_value(row, "document_type")
        role_rank = string_value(row, "document_role_rank")
        project_scope_hint = string_value(row, "project_scope_hint")
        profile_hint = string_value(row, "profile_hint")

        if document_type:
            document_types.append(document_type)
        if role_rank:
            role_ranks.append(role_rank)
        if project_scope_hint:
            weight = 3 if role_rank == "primary" else 1
            scope_scores[project_scope_hint] = scope_scores.get(project_scope_hint, 0) + weight
        if profile_hint:
            profile_scores[profile_hint] = profile_scores.get(profile_hint, 0) + 1

    distinct_core_types = {
        doc_type
        for doc_type in document_types
        if doc_type in {"pz", "tx", "generic_project_doc", "pzu2"}
    }
    has_environmental_source = bool({"ovos", "oos"} & set(document_types))
    has_business = "business_justification" in document_types
    all_low_priority = bool(document_types) and all(
        doc_type in EXCLUDED_DOCUMENT_TYPES for doc_type in document_types
    )

    if not document_types:
        document_set_type = "unknown"
    elif all_low_priority and "plrn" in document_types:
        document_set_type = "plarn_larn"
    elif has_business:
        document_set_type = "business_justification"
    elif distinct_core_types:
        document_set_type = "project_documentation"
    elif has_environmental_source:
        document_set_type = "environmental_justification"
    else:
        document_set_type = "mixed"

    title_scope_scores = score_project_scope(normalize_text(announcement_title))
    for key, value in title_scope_scores.items():
        scope_scores[key] = scope_scores.get(key, 0) + value
    if title_scope_scores.get("dredging") and scope_scores.get("dredging", 0) >= 3:
        scope_scores["dredging"] = scope_scores.get("dredging", 0) + 12
    project_scope_type = pick_scope(scope_scores) or "terminal_core"

    scope_profile = infer_profile_type(project_scope_type, "unknown")
    if scope_profile in {"infra_support", "mixed"}:
        profile_type = scope_profile
    elif profile_scores:
        profile_type = max(profile_scores.items(), key=lambda item: (item[1], item[0]))[0]
    else:
        profile_type = scope_profile or "mixed"

    return AnnouncementClassificationSummary(
        document_set_type=normalize_document_set_type(document_set_type),
        project_scope_type=project_scope_type,
        profile_type=profile_type,
        signals={
            "document_types": document_types,
            "role_ranks": role_ranks,
            "scope_scores": scope_scores,
            "profile_scores": profile_scores,
        },
    )


def score_project_scope(text: str) -> dict[str, int]:
    scores: dict[str, int] = {}

    def add(scope: str, weight: int) -> None:
        scores[scope] = scores.get(scope, 0) + weight

    if has_any(text, ["бункеров", "бункеровоч", "снабжение судов топливом", "прием нефтесодержащих", "перевалка нефтепродуктов"]):
        add("service_project", 6)
    if has_any(text, ["дноуглуб", "ремонтное черпание", "поддержание глубин", "поддержанию проектных глубин", "проектных глубин", "эксплуатационное дноуглубление"]):
        add("dredging", 9)
    if has_any(text, ["рейдов", "рейдовый", "якорн", "перевалка на рейде"]):
        add("raid_complex", 6)
    if has_any(text, ["гидротехническ", "причальн", "причал", "дамб", "пирс", "мол", "берегоукреп"]):
        add("berth_or_hydrotechnical", 5)
    if has_any(text, ["терминал", "грузооборот", "перевалк", "элеватор", "силос", "склад", "судопогруз", "вагонопрокид"]):
        add("terminal_core", 5)
    if has_any(text, ["железнодорожн", "подъездн", "инженерные сети", "вспомогательн инфраструктур"]):
        add("terminal_support_infra", 4)
    if has_any(text, ["морской порт", "портовой инфраструктур", "акватори", "росморпорт"]):
        add("port_common_infra", 4)
    if has_any(text, ["пларн", "лрн", "разлив нефти", "охрана окружающей среды", "водные биоресурсы"]):
        add("environmental_safety", 5)
    return scores


def pick_scope(scores: dict[str, int]) -> str | None:
    if not scores:
        return None
    priority = {
        "dredging": 70,
        "service_project": 65,
        "raid_complex": 60,
        "berth_or_hydrotechnical": 55,
        "terminal_core": 50,
        "terminal_support_infra": 45,
        "port_common_infra": 40,
        "environmental_safety": 30,
    }
    return max(scores.items(), key=lambda item: (item[1], priority.get(item[0], 0), item[0]))[0]


def infer_profile_type(project_scope_hint: str | None, document_type: str) -> str | None:
    if document_type in {"plrn", "vbr", "ovvbr", "ohd", "eohd"}:
        return "infra_support"
    if project_scope_hint in {"dredging", "port_common_infra", "environmental_safety"}:
        return "infra_support"
    if project_scope_hint in {"terminal_core", "service_project", "berth_or_hydrotechnical", "raid_complex"}:
        return "terminal"
    if project_scope_hint == "terminal_support_infra":
        return "mixed"
    return None


def infer_document_role_rank(document_type: str, core_signal_hits: int) -> str:
    if document_type in PRIMARY_DOCUMENT_TYPES:
        return "primary"
    if document_type in SECONDARY_DOCUMENT_TYPES:
        return "secondary"
    if document_type in EXCLUDED_DOCUMENT_TYPES:
        return "exclude_from_primary_profile"
    if core_signal_hits >= 4:
        return "primary"
    if core_signal_hits >= 2:
        return "secondary"
    return "exclude_from_primary_profile"


def infer_confidence(score: int) -> str:
    if score >= 8:
        return "high"
    if score >= 5:
        return "medium"
    return "low"


def extract_heading_candidates(text: str) -> str:
    if not text:
        return ""
    headings: list[str] = []
    for line in text.splitlines():
        clean = line.strip()
        if not clean or len(clean) > 180:
            continue
        if re.match(r"^\d+(\.\d+)*\s+\S+", clean) or len(clean.split()) <= 10:
            headings.append(clean)
        if len(headings) >= 40:
            break
    return "\n".join(headings)


def normalize_text(value: str) -> str:
    text = normalize_domain_ocr_splits(value or "").lower().replace("ё", "е")
    text = re.sub(r"[\t\r\f\v]+", " ", text)
    text = re.sub(r"[_/\\|]+", " ", text)
    text = re.sub(r"\s+", " ", text)
    return text.strip()


def has_any(text: str, patterns: list[str]) -> bool:
    return any(pattern in text for pattern in patterns)


def has_token(text: str, token: str) -> bool:
    if not text or not token:
        return False
    return bool(re.search(rf"(?<![0-9a-zа-яё]){re.escape(token)}(?![0-9a-zа-яё])", text, flags=re.IGNORECASE))


def is_pos_document(filename: str, combined_text: str) -> bool:
    if "проект организации строительства" in combined_text:
        return True
    if re.search(r"(^|[^0-9a-zа-яё])раздел\s+(?:no\s*)?пос([^0-9a-zа-яё]|$)", combined_text, flags=re.IGNORECASE):
        return True
    return bool(
        re.search(
            r"(^|[^0-9a-zа-яё])(?:pos|пос)(?:\d+)?([^0-9a-zа-яё]|$)",
            filename,
            flags=re.IGNORECASE,
        )
    )


def is_notice_document(filename: str, combined_text: str) -> bool:
    project_document_markers = [
        "оценка воздействия",
        "овос",
        "пояснительная записка",
        "сведения о заказчике",
        "место размещения объекта",
        "основные проектные решения",
        "грузооборот",
        "проектная документация",
    ]
    notice_markers = [
        "уведомлен",
        "общественные обсуждения",
        "проведении общественных обсуждений",
        "notice",
        "РЈРІРµРґРѕРјР»РµРЅ",
        "РѕР±С‰РµСЃС‚РІРµРЅРЅС‹Рµ РѕР±СЃСѓР¶РґРµРЅРёСЏ",
    ]
    filename_markers = ["уведомлен", "uvedomlen", "notice", "РЈРІРµРґРѕРјР»РµРЅ"]
    if has_any(filename, filename_markers):
        return True
    if count_hits(combined_text, project_document_markers) >= 2:
        return False
    return count_hits(combined_text, notice_markers) >= 2


def is_appendix_document(filename: str, combined_text: str) -> bool:
    appendix_markers = ["приложен", "appendix", "РїСЂРёР»РѕР¶РµРЅ"]
    title_part = (filename or "").lower()
    if has_any(title_part, appendix_markers):
        return True
    return count_hits(combined_text, appendix_markers) >= 2


def is_narrow_tkr_subvolume(filename: str) -> bool:
    text = normalize_text(filename)
    if not has_any(text, ["tkr", "ткр"]):
        return False
    if re.search(r"(?:^|[^0-9a-zа-яё])(?:tkr|ткр)\s*1[.\-]?1(?:[^0-9]|$)", text, flags=re.IGNORECASE):
        return False
    return bool(re.search(r"(?:^|[^0-9a-zа-яё])(?:tkr|ткр)\s*\d", text, flags=re.IGNORECASE))


def count_hits(text: str, patterns: list[str]) -> int:
    return sum(1 for pattern in patterns if pattern in text)


def intersects(payload: dict[str, int], keys: set[str]) -> bool:
    return any(key in payload for key in keys)


def string_value(row: Any, key: str) -> str | None:
    if isinstance(row, dict):
        value = row.get(key)
    else:
        try:
            value = row[key]
        except Exception:
            value = getattr(row, key, None)
    if value is None:
        return None
    text = str(value).strip()
    return text or None
