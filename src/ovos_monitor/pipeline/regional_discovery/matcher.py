from __future__ import annotations

import re
from dataclasses import dataclass


MARITIME_TOKENS = (
    "порт",
    "морск",
    "терминал",
    "причал",
    "пирс",
    "перевалк",
    "нефт",
    "залив",
    "акватор",
    "глубин",
)

GENERIC_TOKENS = {
    "уведомление",
    "проведении",
    "общественных",
    "обсуждений",
    "объект",
    "государственной",
    "экологической",
    "экспертизы",
    "проектной",
    "документации",
    "материалы",
    "оценки",
    "воздействия",
    "окружающую",
    "среду",
    "включая",
    "предварительные",
    "намечаемой",
    "деятельности",
    "строительство",
    "корректировка",
    "морской",
    "область",
    "район",
}

LEGAL_FORM_PATTERN = re.compile(r"\b(ооо|ао|пао|зао|оао|ип|фгбу|фгуп|гуп|муп)\b", flags=re.IGNORECASE)
LEGAL_FORM_ENTITY_PATTERN = re.compile(
    r"\b(ООО|АО|ПАО|ЗАО|ОАО|ИП|ФГБУ|ФГУП|ГУП|МУП)\b[^.,;\n\r]{0,160}",
    flags=re.IGNORECASE,
)


@dataclass
class MatchCandidate:
    title: str
    url: str
    snippet: str | None = None


def normalize_text(value: str | None) -> str:
    text = (value or "").lower().strip()
    text = text.replace("ё", "е")
    text = re.sub(r"\s+", " ", text)
    return text


def tokenize(value: str | None) -> list[str]:
    return re.findall(r"[а-яa-z0-9]{4,}", normalize_text(value))


def score_candidate(project_title: str, customer: str | None, candidate: MatchCandidate) -> float:
    project_tokens = set(filter_project_tokens(tokenize(project_title)))
    candidate_tokens = set(filter_project_tokens(tokenize(candidate.title)))
    if not project_tokens or not candidate_tokens:
        return 0.0

    overlap = count_token_overlap(project_tokens, candidate_tokens)
    if overlap == 0:
        return 0.0
    score = overlap / max(1, min(len(project_tokens), 10))

    if customer:
        customer_tokens = set(filter_project_tokens(tokenize(customer)))
        customer_overlap = count_token_overlap(customer_tokens, candidate_tokens)
        if customer_tokens:
            score += 0.8 * min(1.0, customer_overlap / max(1, len(customer_tokens)))
            if customer_overlap == 0:
                score -= 0.35
        candidate_text_full = " ".join(part for part in (candidate.title, candidate.snippet) if part)
        customer_alias_overlap = count_customer_alias_overlap(customer, candidate_text_full)
        if customer_alias_overlap > 0:
            score += min(0.8, 0.25 * customer_alias_overlap)

    candidate_text = normalize_text(candidate.title)
    maritime_hits = sum(1 for token in MARITIME_TOKENS if token in candidate_text)
    score += min(0.4, 0.08 * maritime_hits)

    if "уведомлен" in candidate_text:
        score += 0.1
    if "обществен" in candidate_text:
        score += 0.1
    if candidate.snippet:
        snippet_text = normalize_text(candidate.snippet)
        if "материал" in snippet_text:
            score += 0.15
        if "объект общественного обсуждения" in snippet_text:
            score += 0.2

    return round(max(0.0, score), 3)


def filter_project_tokens(tokens: list[str]) -> list[str]:
    return [token for token in tokens if token not in GENERIC_TOKENS and len(token) >= 5]


def count_token_overlap(left: set[str], right: set[str]) -> int:
    matched = 0
    remaining = set(right)
    for left_token in left:
        direct = next((token for token in remaining if token == left_token), None)
        if direct is not None:
            remaining.remove(direct)
            matched += 1
            continue

        fuzzy = next(
            (
                token
                for token in remaining
                if left_token.startswith(token[:5])
                or token.startswith(left_token[:5])
                or left_token in token
                or token in left_token
            ),
            None,
        )
        if fuzzy is not None:
            remaining.remove(fuzzy)
            matched += 1
    return matched


def build_customer_aliases(customer: str | None) -> set[str]:
    raw_text = (customer or "").strip()
    if not raw_text:
        return set()

    original_text = LEGAL_FORM_PATTERN.sub(" ", raw_text)
    original_text = re.sub(r"[\"«»()]", " ", original_text)
    original_text = re.sub(r"\s+", " ", original_text).strip()
    if not original_text:
        return set()

    text = normalize_text(original_text)
    aliases = {text}

    compact = re.sub(r"[\s\-]+", "", text)
    if compact:
        aliases.add(compact)

    parts = [part for part in re.split(r"[\s\-]+", text) if len(part) >= 2]
    if len(parts) >= 2:
        simple_acronym = "".join(part[0] for part in parts if part)
        if len(simple_acronym) >= 2:
            aliases.add(simple_acronym)
            aliases.add(f"{simple_acronym} {parts[-1]}")
            aliases.add(f"{simple_acronym}-{parts[-1]}")

    original_parts = [part for part in re.split(r"[\s\-]+", original_text) if part]
    acronym_parts: list[str] = []
    for part in original_parts:
        split_part = re.sub(r"([a-zа-яё])([A-ZА-ЯЁ])", r"\1 \2", part)
        split_tokens = [token for token in re.split(r"\s+", split_part) if token]
        if len(split_tokens) >= 2:
            acronym_parts.extend(split_tokens)
        else:
            acronym_parts.append(part)

        if len(acronym_parts) >= 2:
            acronym = "".join(token[0].lower() for token in acronym_parts if token)
            if len(acronym) >= 2:
                aliases.add(acronym)
                suffix = normalize_text(original_parts[-1])
                if suffix:
                    aliases.add(f"{acronym} {suffix}")
                    aliases.add(f"{acronym}-{suffix}")

    core_name = original_parts[0] if original_parts else ""
    if core_name:
        core_split = re.sub(r"([a-zа-яё])([A-ZА-ЯЁ])", r"\1 \2", core_name)
        core_tokens = [token for token in re.split(r"\s+", core_split) if token]
        if len(core_tokens) >= 2:
            core_acronym = "".join(token[0].lower() for token in core_tokens if token)
            if len(core_acronym) >= 2:
                aliases.add(core_acronym)
                if len(original_parts) >= 2:
                    suffix = normalize_text(original_parts[-1])
                    aliases.add(f"{core_acronym} {suffix}")
                    aliases.add(f"{core_acronym}-{suffix}")

    return {alias for alias in aliases if len(alias) >= 2}


def count_customer_alias_overlap(customer: str | None, candidate_text: str | None) -> int:
    aliases = build_customer_aliases(customer)
    haystack = normalize_text(candidate_text)
    if not aliases or not haystack:
        return 0
    compact_haystack = re.sub(r"[\s\-]+", "", haystack)
    matched = 0
    for alias in aliases:
        if alias in haystack or alias.replace("-", " ") in haystack or alias.replace(" ", "") in compact_haystack:
            matched += 1

    candidate_alias_source = extract_candidate_customer_fragment(candidate_text)
    candidate_aliases = build_customer_aliases(candidate_alias_source)
    if candidate_aliases:
        compact_candidate_aliases = {re.sub(r"[\s\-]+", "", alias) for alias in candidate_aliases}
        for alias in aliases:
            compact_alias = re.sub(r"[\s\-]+", "", alias)
            if compact_alias and compact_alias in compact_candidate_aliases:
                matched += 1
    return matched


def extract_candidate_customer_fragment(candidate_text: str | None) -> str:
    raw = candidate_text or ""
    match = LEGAL_FORM_ENTITY_PATTERN.search(raw)
    if match:
        return match.group(0)
    return re.split(r"[\n\r.!?]", raw, maxsplit=1)[0]
