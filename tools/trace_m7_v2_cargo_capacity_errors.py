from __future__ import annotations

import re
from dataclasses import dataclass


STOPWORDS = {
    "груз",
    "грузы",
    "грузов",
    "груза",
    "год",
    "году",
    "тыс",
    "млн",
    "тонн",
    "тонны",
    "тонна",
    "итого",
    "всего",
    "указано",
    "для",
    "при",
    "том",
    "числе",
    "погрузка",
    "выгрузка",
}


@dataclass
class GoldItem:
    announcement_id: int
    field: str
    expected_index: int
    expected_value: str
    gold_value_full: str = ""
    gold_source_file: str = ""
    gold_notes: str = ""


def normalize_text(value: str | None) -> str:
    text = str(value or "").lower().replace("ё", "е")
    text = re.sub(r"[\u00a0\s]+", " ", text)
    text = text.replace("—", "-").replace("–", "-")
    text = re.sub(r"[^a-zа-я0-9,./%+\\ \-]+", " ", text)
    text = re.sub(r"\s+", " ", text)
    return text.strip()


def significant_terms(text: str) -> list[str]:
    terms: list[str] = []
    for token in re.findall(r"[a-zа-я0-9]{3,}", text):
        if token in STOPWORDS:
            continue
        if token.isdigit():
            continue
        terms.append(token)
    return list(dict.fromkeys(terms))


def source_match_score(item: GoldItem, text: str) -> float:
    if not text:
        return 0.0
    expected = item.expected_value
    expected_key = normalize_text(expected)
    text_key = normalize_text(text)
    if not expected_key or not text_key:
        return 0.0
    if expected_key in text_key:
        return 100.0

    expected_numbers = extract_numbers(expected_key)
    text_numbers = set(extract_numbers(text_key))
    if item.field in {"total_capacity", "cargo_capacities"} and expected_numbers and has_capacity_unit(expected_key):
        if not has_capacity_unit(text_key):
            return 0.0
        if not any(number in text_numbers for number in expected_numbers):
            return 0.0

    number_hits = sum(1 for number in expected_numbers if number in text_numbers)
    expected_terms = significant_terms(expected_key)
    text_terms = set(significant_terms(text_key))
    term_hits = sum(1 for term in expected_terms if any(terms_match(term, other) for other in text_terms))
    term_ratio = term_hits / max(1, len(expected_terms))
    number_ratio = number_hits / max(1, len(expected_numbers)) if expected_numbers else 0.0

    score = term_ratio * 45
    if expected_numbers:
        score += number_ratio * 45
    if item.field in {"total_capacity", "cargo_capacities"} and has_capacity_unit(text_key):
        score += 8
    if item.field == "cargo_type" and term_ratio >= 0.5:
        score += 10
    if expected_numbers and number_hits == 0:
        score *= 0.35
    if score < 28:
        return 0.0
    return score


def extract_numbers(text: str) -> list[str]:
    numbers: list[str] = []
    for match in re.finditer(r"\d+(?:[\s ]\d{3})*(?:[,.]\d+)?", text):
        raw = match.group(0)
        numbers.append(raw.replace(" ", "").replace(",", "."))
    return numbers


def terms_match(expected: str, actual: str) -> bool:
    if expected == actual:
        return True
    if len(expected) < 5 or len(actual) < 5:
        return False
    return expected in actual or actual in expected


def has_capacity_unit(text: str) -> bool:
    return bool(
        re.search(
            r"т\s*/?\s*год|тонн\w*\s+в\s+год|teu|дфэ|контейнер\w*\s+в\s+год|шт\s*/?\s*год",
            text,
        )
    )
