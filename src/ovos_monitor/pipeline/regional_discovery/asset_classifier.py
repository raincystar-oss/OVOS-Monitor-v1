from __future__ import annotations

from dataclasses import dataclass
import re
from urllib.parse import urlparse

from ovos_monitor.pipeline.regional_discovery.material_policy import (
    DEFAULT_MATERIALS_POLICY,
    MaterialsSelectionPolicy,
    is_allowed_material_asset as policy_allows_material_asset,
    is_target_material_type,
)


@dataclass
class RawAssetCandidate:
    url: str
    title: str | None
    context: str | None
    source_page_url: str
    source_type: str
    score: float


@dataclass
class ClassifiedAsset:
    url: str
    title: str | None
    context: str | None
    source_page_url: str
    source_type: str
    document_role: str
    material_type: str | None
    priority: float

    def as_dict(self) -> dict[str, object]:
        kind = ""
        path = (urlparse(self.url).path or "").lower()
        if "." in path.rsplit("/", 1)[-1]:
            kind = path.rsplit(".", 1)[-1]
        return {
            "url": self.url,
            "title": self.title,
            "kind": kind,
            "role": self.document_role,
            "material_type": self.material_type,
            "source": self.source_type,
            "source_page_url": self.source_page_url,
            "score": round(self.priority, 3),
            "is_goal": is_target_material_type(self.material_type, DEFAULT_MATERIALS_POLICY),
        }


def classify_asset(candidate: RawAssetCandidate) -> ClassifiedAsset:
    title = (candidate.title or "").strip()
    context = (candidate.context or "").strip()
    url = candidate.url
    low = " ".join(part for part in (title, context, url) if part).lower()
    core_text = normalize_material_text(" ".join(part for part in (title, url) if part).lower())
    context_text = normalize_material_text(context.lower())
    normalized = normalize_material_text(low)

    notice_score = 0.0
    protocol_score = 0.0
    questionnaire_score = 0.0
    feedback_score = 0.0
    materials_score = max(0.0, candidate.score)

    if any(token in low for token in ("уведомлен", "uvedomlen", "notice")):
        notice_score += 1.0
    if any(token in low for token in ("протокол", "protocol", "итоги общественных обсуждений", "сводка замечаний")):
        protocol_score += 1.0
    if any(token in low for token in ("опросный лист", "анкета", "anketa", "questionnaire", "опрос")):
        questionnaire_score += 1.0
    if any(token in low for token in ("замечани", "предложени", "обратной связи", "feedback")):
        feedback_score += 1.0

    if any(token in low for token in ("материал", "проектн", "документац", "раздел", "том", "овос", "плрн", "вбр")):
        materials_score += 0.45
    if any(token in low for token in (".pdf", ".doc", ".docx", ".zip", ".rar", ".7z")):
        materials_score += 0.2

    material_type = detect_material_type(core_text, context_text)
    if material_type:
        materials_score += 0.6

    role = "other"
    top_non_material = max(notice_score, protocol_score, questionnaire_score, feedback_score)
    if materials_score >= 0.5 and materials_score >= top_non_material:
        role = "materials"
    elif notice_score >= 0.8:
        role = "notice"
    elif protocol_score >= 0.8:
        role = "protocol"
    elif questionnaire_score >= 0.8:
        role = "questionnaire"
    elif feedback_score >= 0.8:
        role = "feedback"

    priority = materials_score
    if role == "materials":
        priority += material_priority_boost(material_type)

    return ClassifiedAsset(
        url=url,
        title=title or None,
        context=context or None,
        source_page_url=candidate.source_page_url,
        source_type=candidate.source_type,
        document_role=role,
        material_type=material_type,
        priority=round(priority, 3),
    )


def classify_assets(candidates: list[RawAssetCandidate]) -> list[ClassifiedAsset]:
    return [classify_asset(candidate) for candidate in candidates]


def select_material_assets(
    assets: list[ClassifiedAsset],
    policy: MaterialsSelectionPolicy = DEFAULT_MATERIALS_POLICY,
) -> list[ClassifiedAsset]:
    selected = [
        asset
        for asset in assets
        if asset.document_role == "materials"
        and asset.priority >= policy.min_material_priority
        and looks_like_material_delivery_url(asset.url)
        and is_allowed_material_asset(asset, policy)
    ]
    selected.sort(key=lambda item: item.priority, reverse=True)
    return dedupe_classified_assets(selected)


def select_primary_asset(assets: list[ClassifiedAsset]) -> ClassifiedAsset | None:
    if not assets:
        return None
    ranked = sorted(assets, key=lambda item: item.priority, reverse=True)
    return ranked[0]


def normalize_material_text(value: str) -> str:
    text = (value or "").lower()
    text = text.replace("ё", "е")
    text = re.sub(r"[\s_\-./]+", " ", text)
    return text


def detect_material_type(core_text: str, context_text: str) -> str | None:
    text = core_text or ""
    fallback = context_text or ""
    combined = " ".join(part for part in (text, fallback) if part)

    if re.search(r"(?:\b\u044d\u043e\u0445\u0434\b|\beohd\b)", text):
        return "eohd"
    if re.search(r"(?:\b\u043e\u0445\u0434\b|\bohd\b)", text):
        return "ohd"
    if re.search(r"(?:\b\u043e\u043e\u0441\b|\boos\b)", text):
        return "oos"
    if re.search(r"(?:\b\u043f?[\-_ ]?\u043c?\u043e\u043e\u0441\b|\bpmoos\b|\bmoos\b)", text):
        return "other_material"
    if re.search(r"(?:\b\u043a\u0440\d*\b|\bkr\d*\b)", text):
        return "kr"
    if re.search(r"(?:\b\u0438\u043e\u0441[\d.]*\b|\bios[\d.]*\b)", text):
        return "ios"
    if re.search(r"(?:\b\u043f\u043e\u0441\d*\b|\bpos\d*\b)", text):
        return "pos"
    if re.search(r"(?:\b\u0438\u0433\u0438\b)", text):
        return "igi"
    if re.search(r"(?:\b\u0438\u0433\u0434\u0438\b)", text):
        return "igdi"
    if re.search(r"(?:\b\u0438\u0433\u043c\u0438\b)", text):
        return "igmi"
    if re.search(r"(?:\b\u043f\u0437\u04431\b|\bpzu1\b)", text):
        return "pzu1"

    if re.search(r"(?:\bvbr\b|\u0432\u0431\u0440)", combined):
        return "vbr"
    if re.search(r"(?:\bovos\b|\u043e\u0432\u043e\u0441)", combined):
        return "ovos"
    if re.search(r"\u044d\u043a\u043e\u043b\u043e\u0433\u0438\u0447\u0435\u0441\u043a\w* \u043e\u0442\u0445\u043e\u0434\w* \u0434\u0435\u044f\u0442\u0435\u043b\u044c\u043d\u043e\u0441\u0442", combined):
        return "eohd"
    if re.search(r"\u043e\u0442\u0445\u043e\u0434\w* \u0434\u0435\u044f\u0442\u0435\u043b\u044c\u043d\u043e\u0441\u0442", combined):
        return "ohd"
    if re.search(r"\u043e\u0445\u0440\u0430\u043d\w* \u043e\u043a\u0440\u0443\u0436\u0430\u044e\u0449\w* \u0441\u0440\u0435\u0434", combined):
        return "oos"
    if re.search(r"(?:\b\u044d\u043e\u0445\u0434\b|\beohd\b)", combined):
        return "eohd"
    if re.search(r"(?:\b\u043e\u0445\u0434\b|\bohd\b)", combined):
        return "ohd"
    if re.search(r"(?:\b\u043e\u043e\u0441\b|\boos\b)", combined):
        return "oos"
    if re.search(r"(?:\bplrn\b|\u043f\u043b\u0440\u043d)", combined):
        return "plrn"
    if re.search(r"(?:\b\u043b\u0440\u043d\b)", combined):
        return "plrn"
    if re.search(r"\u043f\u043b\u0430\u043d .* \u043b\u0440\u043d", combined):
        return "plrn"
    if re.search(r"(?:\b\u0442\u0445\d*\b|\btx\d*\b)", combined):
        return "tx"
    if re.search(r"(?:\b\u043f\u0437\u0443\s*2\b|\bpzu\s*2\b)", combined):
        return "pzu2"
    if re.search(r"(?:\bpz\b|(?<!\u043f\u0437\u0443 )\b\u043f\u0437\b)", combined):
        return "pz"
    if re.search(
        r"(?:\b\u043f?[\-_ ]?\u043c?\u043e\u043e\u0441\b|\bpmoos\b|\bmoos\b|\b\u043c\u0435\u0440\u043e\u043f\u0440\u0438\u044f\u0442\w* \u043f\u043e \u043e\u0445\u0440\u0430\u043d\u0435 \u043e\u043a\u0440\u0443\u0436\u0430\u044e\u0449)",
        combined,
    ):
        return "other_material"

    if re.search(r"\u043c\u0430\u0442\u0435\u0440\u0438\u0430\u043b\w* \u043e\u0432\u043e\u0441", combined):
        return "ovos"
    if re.search(r"\u043e\u0446\u0435\u043d\u043a[\u0430\u0438]? \u0432\u043e\u0437\u0434\u0435\u0439\u0441\u0442\u0432\u0438\u044f", combined):
        return "ovos"
    if re.search(r"\u043e\u0446\u0435\u043d\u043a[\u0430\u0438]? \u0432\u043e\u0437\u0434\u0435\u0439\u0441\u0442\u0432\u0438\u044f .* \u043e\u043a\u0440\u0443\u0436\u0430\u044e\u0449", combined):
        return "ovos"
    if re.search(r"\u0432\u043e\u0434\u043d\w* \u0431\u0438\u043e\u043b\u043e\u0433\u0438\u0447\u0435\u0441\u043a", combined):
        return "vbr"
    if re.search(r"\u0432\u043e\u0434\u043d\w* \u0431\u0438\u043e\u0440\u0435\u0441\u0443\u0440\u0441", combined):
        return "vbr"
    if re.search(r"\u0440\u0430\u0441\u0447\u0435\u0442\w* .* \u0432\u0431\u0440", combined):
        return "vbr"
    if re.search(r"\u0442\u0435\u0445\u043d\u0438\u0447\u0435\u0441\u043a\w* \u0440\u0435\u0448\u0435\u043d", combined):
        return "tx"
    if re.search(r"\u0442\u0435\u0445\u043d\u043e\u043b\u043e\u0433\u0438\u0447\u0435\u0441\u043a\w* \u0440\u0435\u0448\u0435\u043d", combined):
        return "tx"
    if re.search(r"\u043f\u043e\u044f\u0441\u043d\u0438\u0442\u0435\u043b\u044c\u043d", combined):
        return "pz"
    if re.search(r"\u043f\u043e\u044f\u0441\u043d\u0438\u0442\u0435\u043b\u044c\u043d\w* \u0437\u0430\u043f\u0438\u0441", combined):
        return "pz"
    if re.search(r"\u0441\u0445\u0435\u043c\w* \u043f\u043b\u0430\u043d\u0438\u0440\u043e\u0432\u043e\u0447\w* \u043e\u0440\u0433\u0430\u043d\u0438\u0437\u0430\u0446", combined):
        return "pzu2"
    if re.search(r"\u043f\u0437\u0443[\s\-_/]*2", combined):
        return "pzu2"
    if re.search(r"\u0441\u0445\u0435\u043c\w* \u0437\u0435\u043c\u0435\u043b\u044c\u043d\w* \u0443\u0447\u0430\u0441\u0442", combined):
        return "pzu2"
    if re.search(r"\u043f\u043b\u0430\u043d \u043f\u0440\u0435\u0434\u0443\u043f\u0440\u0435\u0436\u0434\u0435\u043d\w* \u0438 \u043b\u0438\u043a\u0432\u0438\u0434\u0430\u0446", combined):
        return "plrn"
    if re.search(r"\u043b\u0438\u043a\u0432\u0438\u0434\u0430\u0446\w* \u0440\u0430\u0437\u043b\u0438\u0432\w* \u043d\u0435\u0444\u0442", combined):
        return "plrn"
    if re.search(r"\u043f\u0440\u0435\u0434\u0443\u043f\u0440\u0435\u0436\u0434\u0435\u043d\w* \u0440\u0430\u0437\u043b\u0438\u0432\w* \u043d\u0435\u0444\u0442", combined):
        return "plrn"
    if re.search(r"\u043f\u043b\u0440\u043d .* \u043f\u0440\u0438\u043b\u043e\u0436\u0435\u043d", combined):
        return "plrn"
    return None


def material_priority_boost(material_type: str | None) -> float:
    if material_type == "ovos":
        return 0.35
    if material_type in {"plrn", "vbr"}:
        return 0.3
    if material_type in {"tx", "pzu2", "pz", "oos", "ohd", "eohd"}:
        return 0.25
    if material_type == "other_material":
        return 0.15
    if material_type in {"kr", "ios", "pos", "igi", "igdi", "igmi", "pzu1"}:
        return 0.05
    return 0.0


def dedupe_classified_assets(assets: list[ClassifiedAsset]) -> list[ClassifiedAsset]:
    output: dict[str, ClassifiedAsset] = {}
    for asset in assets:
        key = asset.url.rstrip("/").lower()
        prev = output.get(key)
        if prev is None or asset.priority > prev.priority:
            output[key] = asset
    return sorted(output.values(), key=lambda item: item.priority, reverse=True)


def looks_like_material_delivery_url(url: str) -> bool:
    low = (url or "").lower()
    if any(low.endswith(ext) for ext in (".pdf", ".doc", ".docx", ".zip", ".rar", ".7z", ".xlsx", ".xls")):
        return True
    if any(token in low for token in ("disk.yandex", "disk.360.yandex", "cloud.mail", "docs.yandex", "bitrix24", "sharing", "/download")):
        return True
    return False


def is_allowed_material_asset(
    asset: ClassifiedAsset,
    policy: MaterialsSelectionPolicy = DEFAULT_MATERIALS_POLICY,
) -> bool:
    return policy_allows_material_asset(asset.material_type, policy)
