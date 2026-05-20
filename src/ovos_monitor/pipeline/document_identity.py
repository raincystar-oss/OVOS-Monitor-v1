from __future__ import annotations

from dataclasses import dataclass
import re
from typing import Any


@dataclass
class DocumentIdentityCheck:
    is_mismatch: bool
    reason: str | None
    signals: dict[str, Any]


LEGAL_FORMS_RE = r"(?:ООО|АО|ПАО|ЗАО|ОАО|ФГУП|ФКУ|ФГБУ|ИП)"


def detect_document_identity_mismatch(
    *,
    announcement_title: str | None,
    announcement_customer: str | None,
    document_name: str | None,
    document_text: str | None,
) -> DocumentIdentityCheck:
    """Flag a downloaded bundle that clearly belongs to another announcement.

    The check is intentionally conservative: it requires strong positive evidence
    for a different organization, or a combined port+cargo mismatch. Missing
    evidence does not trigger exclusion.
    """

    expected_text = normalize_identity_text(" ".join([announcement_title or "", announcement_customer or ""]))
    observed_text = normalize_identity_text(" ".join([document_name or "", (document_text or "")[:160_000]]))

    expected_orgs = unique_preserve_order(
        extract_organizations(announcement_title or "") + extract_organizations(announcement_customer or "")
    )
    observed_orgs = unique_preserve_order(extract_organizations((document_text or "")[:160_000]))

    expected_org_hit = any(identity_phrase_present(expected_text, observed_text, org) for org in expected_orgs)
    different_orgs = [
        org
        for org in observed_orgs
        if org and not any(identity_phrase_overlap(org, expected) for expected in expected_orgs)
    ]
    strong_different_orgs = [
        org
        for org in different_orgs
        if identity_phrase_count(observed_text, org) >= 2 or len(observed_orgs) == 1
    ]

    expected_ports = extract_ports(expected_text)
    observed_ports = extract_ports(observed_text)
    expected_port_hit = any(identity_phrase_present(expected_text, observed_text, port) for port in expected_ports)
    different_ports = [
        port
        for port in observed_ports
        if port and not any(identity_phrase_overlap(port, expected) for expected in expected_ports)
    ]

    expected_cargo = detect_cargo_markers(expected_text)
    observed_cargo = detect_cargo_markers(observed_text)
    cargo_mismatch = bool(expected_cargo and observed_cargo and expected_cargo.isdisjoint(observed_cargo))

    org_mismatch = bool(expected_orgs and strong_different_orgs and not expected_org_hit)
    port_mismatch = bool(expected_ports and different_ports and not expected_port_hit)

    is_mismatch = org_mismatch or (port_mismatch and cargo_mismatch)
    reason = None
    if org_mismatch:
        reason = "organization_mismatch"
    elif port_mismatch and cargo_mismatch:
        reason = "port_and_cargo_mismatch"

    return DocumentIdentityCheck(
        is_mismatch=is_mismatch,
        reason=reason,
        signals={
            "expected_orgs": expected_orgs,
            "observed_orgs": observed_orgs[:8],
            "expected_org_hit": expected_org_hit,
            "strong_different_orgs": strong_different_orgs[:8],
            "expected_ports": expected_ports,
            "observed_ports": observed_ports[:8],
            "expected_port_hit": expected_port_hit,
            "different_ports": different_ports[:8],
            "expected_cargo": sorted(expected_cargo),
            "observed_cargo": sorted(observed_cargo),
            "cargo_mismatch": cargo_mismatch,
            "reason": reason,
        },
    )


def normalize_identity_text(value: str) -> str:
    text = (value or "").lower().replace("ё", "е")
    text = re.sub(r"[\t\r\f\v]+", " ", text)
    text = re.sub(r"[«»\"'“”„]", " ", text)
    text = re.sub(r"[_/\\|]+", " ", text)
    text = re.sub(r"\s+", " ", text)
    return text.strip()


def extract_organizations(text: str) -> list[str]:
    if not text:
        return []
    values: list[str] = []
    quoted_pattern = re.compile(
        rf"\b{LEGAL_FORMS_RE}\s*[«\"]\s*([^»\"]{{2,90}}?)\s*[»\"]",
        flags=re.IGNORECASE,
    )
    for match in quoted_pattern.finditer(text):
        value = normalize_org_name(match.group(1))
        if value:
            values.append(value)

    plain_pattern = re.compile(
        rf"\b{LEGAL_FORMS_RE}\s+([А-ЯЁA-Z][А-ЯЁA-Zа-яёa-z0-9\- ]{{2,90}})",
        flags=re.IGNORECASE,
    )
    for match in plain_pattern.finditer(text):
        value = normalize_org_name(trim_at_stopword(match.group(1)))
        if value:
            values.append(value)
    return unique_preserve_order(values)


def normalize_org_name(value: str) -> str:
    text = normalize_identity_text(value)
    text = re.sub(rf"^(?:{LEGAL_FORMS_RE.lower()})\s+", "", text, flags=re.IGNORECASE)
    text = re.sub(r"\b(общество|с|ограниченной|ответственностью|акционерное)\b", " ", text)
    text = re.sub(r"\s+", " ", text)
    return text.strip(" -.,;:")


def trim_at_stopword(value: str) -> str:
    parts = re.split(
        r"\b(?:по|для|в|на|об|о|при|проект|материалы|заказчик|исполнитель|место|адрес)\b",
        value,
        maxsplit=1,
        flags=re.IGNORECASE,
    )
    return parts[0]


def extract_ports(text: str) -> list[str]:
    values: list[str] = []
    for match in re.finditer(
        r"\bпорт[ауе]?\s+([а-яёa-z][а-яёa-z\- ]{2,50})",
        text,
        flags=re.IGNORECASE,
    ):
        raw = re.split(r"[,.;:()\n]|\b(?:и|по|для|на|в|с|котор|явля|располож|ленинградской|области)\b", match.group(1), maxsplit=1)[0]
        value = normalize_identity_text(raw).strip(" -.,;:")
        if 2 <= len(value) <= 50 and value not in {"морской", "морского", "россии"}:
            values.append(value)
    return unique_preserve_order(values)


def detect_cargo_markers(text: str) -> set[str]:
    markers: set[str] = set()
    cargo_patterns = {
        "coal": [r"\bуг(о|о?л|оль|ля|лем|ольн)"],
        "sulfur": [r"\bсер[ауы]", r"\bсеры\b", r"\bсерн"],
        "fertilizer": [r"\bудобрен", r"\bминеральн[а-я ]+удобрен"],
        "grain": [r"\bзерн", r"\bпшениц"],
        "oil": [r"\bнефт", r"\bнефтепродукт"],
        "container": [r"\bконтейнер", r"\bteu\b", r"\bдфэ\b"],
        "fish": [r"\bрыб", r"\bкраб"],
    }
    for name, patterns in cargo_patterns.items():
        if any(re.search(pattern, text, flags=re.IGNORECASE) for pattern in patterns):
            markers.add(name)
    return markers


def identity_phrase_present(expected_text: str, observed_text: str, phrase: str) -> bool:
    del expected_text
    return identity_phrase_count(observed_text, phrase) > 0


def identity_phrase_count(text: str, phrase: str) -> int:
    normalized = normalize_identity_text(phrase)
    if not normalized:
        return 0
    tokens = [token for token in re.split(r"\W+", normalized) if len(token) >= 3]
    if not tokens:
        return 0
    if len(tokens) == 1:
        return len(re.findall(rf"\b{re.escape(tokens[0])}\b", text, flags=re.IGNORECASE))
    pattern = r"\b" + r"\W+".join(re.escape(token) for token in tokens) + r"\b"
    return len(re.findall(pattern, text, flags=re.IGNORECASE))


def identity_phrase_overlap(left: str, right: str) -> bool:
    left_tokens = {token for token in re.split(r"\W+", normalize_identity_text(left)) if len(token) >= 4}
    right_tokens = {token for token in re.split(r"\W+", normalize_identity_text(right)) if len(token) >= 4}
    if not left_tokens or not right_tokens:
        return False
    return bool(left_tokens & right_tokens)


def unique_preserve_order(values: list[str]) -> list[str]:
    seen: set[str] = set()
    output: list[str] = []
    for value in values:
        normalized = normalize_identity_text(value)
        if not normalized or normalized in seen:
            continue
        seen.add(normalized)
        output.append(normalized)
    return output
