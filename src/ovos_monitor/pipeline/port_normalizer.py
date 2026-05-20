from __future__ import annotations

import re
from dataclasses import dataclass
from difflib import SequenceMatcher
from functools import lru_cache
from pathlib import Path


@dataclass(frozen=True)
class PortMatch:
    canonical: str
    confidence: str
    method: str


PROJECT_ROOT = Path(__file__).resolve().parents[3]
DEFAULT_PORT_LIST_PATH = PROJECT_ROOT / "data" / "Port_List.txt"

AMBIGUOUS_SHORT_PORTS = {
    "Санкт-Петербург",
}

PORT_ALIASES = {
    "морской порт санкт-петербург": "Большой порт Санкт-Петербург",
    "морской порт санкт петербург": "Большой порт Санкт-Петербург",
    "порт санкт-петербург": "Большой порт Санкт-Петербург",
    "порт санкт петербург": "Большой порт Санкт-Петербург",
    "морпорт санкт-петербург": "Большой порт Санкт-Петербург",
    "морпорт санкт петербург": "Большой порт Санкт-Петербург",
    "бп санкт-петербург": "Большой порт Санкт-Петербург",
    "бп санкт петербург": "Большой порт Санкт-Петербург",
}

STOP_WORDS_AFTER_PORT = {
    "в",
    "во",
    "на",
    "и",
    "или",
    "с",
    "со",
    "по",
    "для",
    "при",
    "из",
    "у",
    "к",
    "от",
    "до",
    "территории",
    "акватории",
    "районе",
    "границах",
    "части",
    "морского",
    "морской",
    "порта",
    "порт",
}


@lru_cache(maxsize=8)
def load_port_list(path: str | None = None) -> tuple[str, ...]:
    source = Path(path) if path else DEFAULT_PORT_LIST_PATH
    if not source.exists():
        return ()
    ports: list[str] = []
    for line in source.read_text(encoding="utf-8-sig").splitlines():
        value = " ".join(line.split()).strip()
        if value:
            ports.append(value)
    return tuple(dict.fromkeys(ports))


def normalize_for_match(value: str | None) -> str:
    text = str(value or "").lower().replace("ё", "е")
    text = text.replace("\u00a0", " ")
    text = re.sub(r"[\u2010-\u2015\u2212]", "-", text)
    text = re.sub(r"\s*-\s*", "-", text)
    text = re.sub(r"[^0-9a-zа-я-]+", " ", text)
    return re.sub(r"\s+", " ", text).strip()


def canonical_key(value: str) -> str:
    return normalize_for_match(value)


def extract_canonical_ports(*texts: str | None, port_list_path: str | None = None) -> list[PortMatch]:
    source_texts = [str(text or "") for text in texts if str(text or "").strip()]
    combined = " ".join(source_texts)
    if not combined.strip():
        return []
    ports = load_port_list(port_list_path)
    matches: list[PortMatch] = []
    seen: set[str] = set()

    exact_hits: list[tuple[int, int, str, str]] = []
    for text_index, source_text in enumerate(source_texts):
        text_key = normalize_for_match(source_text)
        if not text_key:
            continue
        text_has_multi_port_context = "морских портов" in text_key or "акватории морских портов" in text_key
        for canonical in ports:
            key = canonical_key(canonical)
            if not key:
                continue
            for pos in find_key_positions(text_key, key):
                window = text_key[max(0, pos - 90) : pos + len(key) + 90]
                if not has_port_context(window) and not text_has_multi_port_context:
                    continue
                exact_hits.append((text_index, pos, -len(key), canonical, key))
    for _text_index, _pos, _length, canonical, key in sorted(exact_hits):
        if key not in seen:
            matches.append(PortMatch(canonical=canonical, confidence="high", method="exact"))
            seen.add(key)

    for phrase in extract_port_name_phrases(combined):
        phrase_key = normalize_for_match(phrase)
        if not phrase_key or phrase_key in STOP_WORDS_AFTER_PORT:
            continue
        direct = match_phrase_to_canonical_port(phrase_key, ports)
        if direct and canonical_key(direct.canonical) not in seen:
            matches.append(direct)
            seen.add(canonical_key(direct.canonical))

    return matches


def find_key_positions(text_key: str, key: str) -> list[int]:
    pattern = re.compile(rf"(?<![0-9a-zа-я]){re.escape(key)}(?![0-9a-zа-я])")
    return [match.start() for match in pattern.finditer(text_key)]


def normalize_known_port(value: str | None, quote: str | None = None, port_list_path: str | None = None) -> str | None:
    alias = normalize_port_alias(value, quote)
    if alias:
        return alias
    matches = extract_canonical_ports(value, quote, port_list_path=port_list_path)
    if matches:
        return matches[0].canonical
    return None


def normalize_port_alias(value: str | None, quote: str | None = None) -> str | None:
    combined = normalize_for_match(" ".join(str(item or "") for item in (value, quote)))
    if "пассажирский порт санкт-петербург" in combined or "пассажирский порт санкт петербург" in combined:
        return "Пассажирский порт Санкт-Петербург"
    for alias_key, canonical in PORT_ALIASES.items():
        if normalize_for_match(alias_key) in combined:
            return canonical
    return None


def extract_unknown_port_phrase(value: str | None, quote: str | None = None) -> str | None:
    for source in (value, quote):
        for phrase in extract_port_name_phrases(str(source or "")):
            clean = clean_extracted_port_phrase(phrase)
            if clean:
                return clean
    return None


def has_port_context(*texts: str | None) -> bool:
    key = normalize_for_match(" ".join(str(text or "") for text in texts if text))
    if not key:
        return False
    return (
        ("морск" in key and "порт" in key)
        or "большой порт" in key
        or "пассажирский порт" in key
        or "акватори" in key and "порт" in key
        or "границах" in key and "порт" in key
    )


def quote_supports_port(canonical_port: str, quote: str | None) -> bool:
    quote_key = normalize_for_match(quote)
    if not quote_key or not has_port_context(quote):
        return False
    port_key = canonical_key(canonical_port)
    if port_key in quote_key:
        return True
    stripped = strip_port_prefixes(port_key)
    if stripped and stripped in quote_key:
        return True
    tokens = [
        token
        for token in re.findall(r"[a-zа-я0-9]{3,}", stripped or port_key)
        if token not in STOP_WORDS_AFTER_PORT
    ]
    return bool(tokens) and all(token in quote_key for token in tokens[:2])


def extract_port_name_phrases(text: str) -> list[str]:
    source = str(text or "")
    patterns = (
        r"(?:акватори[яиюе][а-я]*\s+)?морск[а-я]*\s+порт[а-я]*\s+([А-Яа-яA-Za-z0-9ёЁ \-\u2010-\u2015]+)",
        r"(?:в\s+)?границах\s+морск[а-я]*\s+порт[а-я]*\s+([А-Яа-яA-Za-z0-9ёЁ \-\u2010-\u2015]+)",
        r"морских\s+портов\s*[:\-]\s*([А-Яа-яA-Za-z0-9ёЁ ,;\-\u2010-\u2015]+)",
        r"портов\s*[:\-]\s*([А-Яа-яA-Za-z0-9ёЁ ,;\-\u2010-\u2015]+)",
    )
    phrases: list[str] = []
    for pattern in patterns:
        for match in re.finditer(pattern, source, flags=re.IGNORECASE):
            raw = match.group(1)
            raw_key = normalize_for_match(raw)
            if raw_key.split()[:1] in (
                ["расположен"],
                ["расположена"],
                ["расположено"],
                ["расположены"],
                ["находится"],
                ["осуществляется"],
                ["имеет"],
                ["имеют"],
                ["открыт"],
                ["открыта"],
                ["открыто"],
                ["работает"],
            ):
                continue
            for item in re.split(r"[,;]|\s+и\s+", raw):
                clean = clean_extracted_port_phrase(item)
                if clean:
                    phrases.append(clean)
    return phrases


def clean_extracted_port_phrase(value: str) -> str | None:
    text = str(value or "")
    text = re.split(
        r"\b(?:расположен|расположена|расположено|расположены|осуществляется|предусматривается|выполняется|является|находится|имеет|имеют|открыт|открыта|открыто|работает|район|акватори[яиюе][а-я]*|территори[яиюе][а-я]*|границы|в\s+20\d{2})\b",
        text,
        maxsplit=1,
        flags=re.IGNORECASE,
    )[0]
    text = re.split(r"[.\n\r:]", text, maxsplit=1)[0]
    text = " ".join(text.split()).strip(" ,;:-()[]«»\"'")
    text = re.sub(r"^(порт|порта)\s+", "", text, flags=re.IGNORECASE)
    tokens = []
    for token in text.split():
        key = normalize_for_match(token)
        if key in STOP_WORDS_AFTER_PORT:
            break
        tokens.append(token)
        if len(tokens) >= 5:
            break
    clean = " ".join(tokens).strip(" ,;:-()[]«»\"'")
    if not clean:
        return None
    if normalize_for_match(clean) in STOP_WORDS_AFTER_PORT:
        return None
    if len(normalize_for_match(clean)) < 3:
        return None
    return clean


def match_phrase_to_canonical_port(phrase_key: str, ports: tuple[str, ...]) -> PortMatch | None:
    exact_hits = [
        canonical
        for canonical in ports
        if phrase_key == canonical_key(canonical) or phrase_key == strip_port_prefixes(canonical_key(canonical))
    ]
    if len(exact_hits) == 1:
        return PortMatch(canonical=exact_hits[0], confidence="high", method="phrase_exact")
    if len(exact_hits) > 1:
        return None

    best: tuple[float, str] | None = None
    second_score = 0.0
    for canonical in ports:
        if canonical in AMBIGUOUS_SHORT_PORTS:
            continue
        candidates = {canonical_key(canonical), strip_port_prefixes(canonical_key(canonical))}
        score = max(SequenceMatcher(None, phrase_key, candidate).ratio() for candidate in candidates if candidate)
        if best is None or score > best[0]:
            second_score = best[0] if best is not None else 0.0
            best = (score, canonical)
        elif score > second_score:
            second_score = score
    if best is None:
        return None
    score, canonical = best
    if score >= 0.92 and score - second_score >= 0.04:
        return PortMatch(canonical=canonical, confidence="medium", method="phrase_fuzzy")
    return None


def strip_port_prefixes(value: str) -> str:
    text = re.sub(r"^(большой|пассажирский)\s+порт\s+", "", value)
    text = re.sub(r"^морск[а-я]*\s+порт[а-я]*\s+", "", text)
    text = re.sub(r"^порт\s+", "", text)
    return text.strip()
