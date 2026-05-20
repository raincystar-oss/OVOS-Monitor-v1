from __future__ import annotations

import re


DOMAIN_OCR_TERMS = [
    "акватория",
    "акватории",
    "архангельск",
    "генеральные",
    "гидротехнический",
    "гидротехническое",
    "гидротехнического",
    "гидротехнические",
    "гидротехнических",
    "груз",
    "груза",
    "грузов",
    "грузооборот",
    "грузооборота",
    "грузоподъемность",
    "дедвейт",
    "дноуглубление",
    "дноуглубления",
    "документации",
    "документация",
    "железобетон",
    "железобетонные",
    "земельного",
    "земельный",
    "зерновые",
    "изделия",
    "инертные",
    "кадастровый",
    "контейнер",
    "контейнеров",
    "контейнерооборот",
    "контейнеры",
    "круглогодичный",
    "круглосуточный",
    "материалы",
    "месторасположение",
    "металлопродукции",
    "металлопродукцию",
    "металлопродукция",
    "морского",
    "морской",
    "морском",
    "мощности",
    "мощность",
    "навалочные",
    "наливные",
    "насыпные",
    "нефтепродуктов",
    "нефтепродукты",
    "организации",
    "перевалка",
    "перевалки",
    "перегрузка",
    "перегрузки",
    "пояснительная",
    "пояснительной",
    "причал",
    "причала",
    "причальная",
    "причального",
    "причальные",
    "причальный",
    "причальных",
    "производительности",
    "производительность",
    "проектируемая",
    "проектируемого",
    "проектируемый",
    "проектная",
    "проектной",
    "проектные",
    "проектных",
    "проектный",
    "пульпа",
    "пульпе",
    "расположение",
    "реконструкции",
    "реконструкция",
    "реконструируемого",
    "реконструируемый",
    "служба",
    "службы",
    "сооружение",
    "сооружения",
    "строительства",
    "технические",
    "технологические",
    "терминал",
    "терминала",
    "территориального",
    "территориальный",
    "транспортной",
    "транспортные",
    "транспортный",
    "участка",
    "участок",
    "швартовного",
    "швартовный",
]

DOMAIN_OCR_TERM_MAP = {term.replace("ё", "е"): term for term in DOMAIN_OCR_TERMS}
DOMAIN_OCR_WORD_RE = re.compile(r"[А-Яа-яЁё]+")


def normalize_domain_ocr_splits(value: str) -> str:
    text = (value or "").replace("\u00a0", " ")
    for _ in range(2):
        updated = _join_domain_token_windows(text)
        if updated == text:
            break
        text = updated
    text = re.sub(r"[ \t]{2,}", " ", text)
    return text


def _join_domain_token_windows(text: str) -> str:
    words = list(DOMAIN_OCR_WORD_RE.finditer(text))
    if len(words) < 2:
        return text

    replacements: list[tuple[int, int, str]] = []
    index = 0
    while index < len(words):
        replacement = _domain_replacement_at(text, words, index)
        if replacement is None:
            index += 1
            continue

        start, end, normalized, size = replacement
        replacements.append((start, end, normalized))
        index += size

    if not replacements:
        return text

    chunks: list[str] = []
    cursor = 0
    for start, end, normalized in replacements:
        chunks.append(text[cursor:start])
        chunks.append(normalized)
        cursor = end
    chunks.append(text[cursor:])
    return "".join(chunks)


def _domain_replacement_at(
    text: str, words: list[re.Match[str]], index: int
) -> tuple[int, int, str, int] | None:
    for size in (3, 2):
        if index + size > len(words):
            continue

        group = words[index : index + size]
        if not _is_whitespace_split(text, group):
            continue

        compact = "".join(word.group(0) for word in group).lower().replace("ё", "е")
        normalized = DOMAIN_OCR_TERM_MAP.get(compact)
        if normalized:
            return group[0].start(), group[-1].end(), normalized, size

    return None


def _is_whitespace_split(text: str, words: list[re.Match[str]]) -> bool:
    return all(
        text[words[offset].end() : words[offset + 1].start()].strip() == ""
        for offset in range(len(words) - 1)
    )
