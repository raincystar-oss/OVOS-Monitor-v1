from __future__ import annotations

import re
from dataclasses import dataclass
from functools import lru_cache

try:
    import pymorphy3  # type: ignore
except Exception:  # pragma: no cover
    pymorphy3 = None


LEMMATIZATION_AVAILABLE = pymorphy3 is not None
TOKEN_PATTERN = re.compile(r"[a-zA-Zа-яА-Я0-9]+")


@lru_cache(maxsize=1)
def _get_morph():
    if pymorphy3 is None:
        return None
    return pymorphy3.MorphAnalyzer()


def tokenize(text: str) -> list[str]:
    return [t.lower() for t in TOKEN_PATTERN.findall(text)]


@lru_cache(maxsize=50000)
def _lemma_token(token: str) -> str:
    morph = _get_morph()
    if morph is None:
        return token
    try:
        return morph.parse(token)[0].normal_form
    except Exception:
        return token


def lemmatize_tokens(tokens: list[str]) -> list[str]:
    if not LEMMATIZATION_AVAILABLE:
        return tokens
    return [_lemma_token(t) for t in tokens]


def lemmatize_text(text: str) -> str:
    tokens = tokenize(text)
    lemmas = lemmatize_tokens(tokens)
    return " ".join(lemmas)


@dataclass
class KeywordMatcher:
    keywords: list[str]
    use_lemmas: bool = True
    strict_single_word: bool = False

    def __post_init__(self) -> None:
        cleaned = []
        for kw in self.keywords:
            k = (kw or "").strip()
            if k:
                cleaned.append(k)
        self.keywords = cleaned
        self.lower_keywords = [k.lower() for k in self.keywords]
        self.lemma_keywords = [lemmatize_text(k) for k in self.keywords] if self.use_lemmas else []

    def match(self, text: str) -> list[str]:
        if not text or not self.keywords:
            return []
        text_lower = text.lower()
        text_tokens = set(tokenize(text_lower))
        matched: list[str] = []

        lemma_text = ""
        padded_lemma_text = ""
        lemma_tokens: set[str] = set()
        if self.use_lemmas and LEMMATIZATION_AVAILABLE:
            lemma_text = lemmatize_text(text_lower)
            padded_lemma_text = f" {lemma_text} "
            lemma_tokens = set(lemma_text.split())

        for idx, original in enumerate(self.keywords):
            kw_lower = self.lower_keywords[idx]
            kw_tokens = tokenize(kw_lower)

            # Guard against false positives for short one-word keys like "мол",
            # and for strict_single_word mode (used for customer field matching):
            # one-word keys must match full token/lemma token, not a substring.
            if len(kw_tokens) == 1 and (self.strict_single_word or len(kw_tokens[0]) <= 3):
                token = kw_tokens[0]
                if token in text_tokens:
                    matched.append(original)
                    continue
                if lemma_tokens:
                    token_lemma = _lemma_token(token)
                    if token_lemma in lemma_tokens:
                        matched.append(original)
                continue

            if kw_lower in text_lower:
                matched.append(original)
                continue
            if padded_lemma_text:
                kw_lemma = self.lemma_keywords[idx]
                if kw_lemma and f" {kw_lemma} " in padded_lemma_text:
                    matched.append(original)
        return matched
