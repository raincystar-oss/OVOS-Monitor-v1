from __future__ import annotations

import json
import logging
import os
import re
from dataclasses import dataclass
from typing import Any
from urllib.parse import urljoin

import requests
from bs4 import BeautifulSoup

from ovos_monitor.core.config import AppConfig

LOGGER = logging.getLogger(__name__)


class LlmAssistUnavailable(RuntimeError):
    pass


@dataclass
class LlmMaterialsSuggestion:
    best_materials_url: str | None
    confidence: float
    reason: str | None
    material_type_guess: str | None


@dataclass
class LlmCandidate:
    url: str
    title: str | None
    context: str | None
    source: str
    confidence: float | None = None


def resolve_materials_with_llm(
    *,
    cfg: AppConfig,
    announcement_id: int,
    page_url: str,
    title: str,
    region: str,
    customer: str,
    html: str,
    existing_candidates: list[LlmCandidate],
) -> LlmMaterialsSuggestion | None:
    if not cfg.m4_llm_fallback.enabled:
        return None

    merged_candidates = _merge_candidates(
        existing_candidates,
        _extract_page_link_candidates(
            html=html,
            page_url=page_url,
            max_links=cfg.m4_llm_fallback.max_page_links,
        ),
        max_candidates=cfg.m4_llm_fallback.max_candidates,
    )
    page_excerpt = _extract_page_excerpt(
        html=html,
        max_chars=cfg.m4_llm_fallback.max_page_text_chars,
    )
    prompt = _build_prompt(
        page_url=page_url,
        title=title,
        region=region,
        customer=customer,
        page_excerpt=page_excerpt,
        candidates=merged_candidates,
    )
    raw_response = _generate_llm_response(cfg, prompt)
    payload = _parse_json_object(raw_response)
    suggestion = _coerce_suggestion(payload)
    if not suggestion:
        LOGGER.warning(
            "M4 LLM fallback returned unusable payload announcement_id=%s provider=%s model=%s",
            announcement_id,
            cfg.m4_llm_fallback.provider,
            cfg.m4_llm_fallback.model,
        )
        return None
    if not suggestion.best_materials_url:
        return None
    if suggestion.confidence < cfg.m4_llm_fallback.min_confidence:
        LOGGER.info(
            "M4 LLM fallback confidence below threshold announcement_id=%s confidence=%.3f threshold=%.3f",
            announcement_id,
            suggestion.confidence,
            cfg.m4_llm_fallback.min_confidence,
        )
        return None
    return suggestion


def _generate_llm_response(cfg: AppConfig, prompt: str) -> str:
    provider = (cfg.m4_llm_fallback.provider or "").strip().lower()
    providers: dict[str, Any] = {
        "openai": _generate_openai,
        "ollama": _generate_ollama,
    }
    handler = providers.get(provider)
    if handler is None:
        raise LlmAssistUnavailable(f"Unsupported M4 LLM provider: {provider}")
    return handler(cfg, prompt)


def _generate_openai(cfg: AppConfig, prompt: str) -> str:
    api_key = ""
    if cfg.m4_llm_fallback.openai_api_key_env:
        api_key = os.getenv(cfg.m4_llm_fallback.openai_api_key_env, "").strip()
    if not api_key:
        raise LlmAssistUnavailable("OpenAI API key is not configured")

    response = requests.post(
        f"{cfg.m4_llm_fallback.openai_base_url.rstrip('/')}/chat/completions",
        headers={
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
        },
        json={
            "model": cfg.m4_llm_fallback.model,
            "messages": [
                {"role": "system", "content": _system_prompt()},
                {"role": "user", "content": prompt},
            ],
            "temperature": 0.1,
            "response_format": {"type": "json_object"},
        },
        timeout=cfg.m4_llm_fallback.timeout_sec,
    )
    if response.status_code in (401, 403, 404, 429, 500, 502, 503, 504):
        response.raise_for_status()
    response.raise_for_status()
    payload = response.json()
    choices = payload.get("choices") or []
    if not choices:
        raise ValueError("OpenAI response does not contain choices")
    message = choices[0].get("message") or {}
    content = message.get("content")
    if isinstance(content, str):
        return content.strip()
    if isinstance(content, list):
        text_parts: list[str] = []
        for item in content:
            if isinstance(item, dict) and item.get("type") == "text":
                text_parts.append(str(item.get("text") or ""))
        return "".join(text_parts).strip()
    raise ValueError("OpenAI response content is not a string")


def _generate_ollama(cfg: AppConfig, prompt: str) -> str:
    base_url = (cfg.m4_llm_fallback.ollama_url or cfg.ollama.url).rstrip("/")
    chat_resp = requests.post(
        f"{base_url}/api/chat",
        json={
            "model": cfg.m4_llm_fallback.model,
            "messages": [
                {"role": "system", "content": _system_prompt()},
                {"role": "user", "content": prompt},
            ],
            "stream": False,
            "format": "json",
        },
        timeout=cfg.m4_llm_fallback.timeout_sec,
    )
    if chat_resp.status_code < 400:
        payload = chat_resp.json()
        message = payload.get("message") if isinstance(payload, dict) else {}
        if isinstance(message, dict):
            return (message.get("content") or "").strip()
        return ""

    generate_resp = requests.post(
        f"{base_url}/api/generate",
        json={
            "model": cfg.m4_llm_fallback.model,
            "prompt": f"{_system_prompt()}\n\n{prompt}",
            "stream": False,
            "format": "json",
        },
        timeout=cfg.m4_llm_fallback.timeout_sec,
    )
    if generate_resp.status_code < 400:
        payload = generate_resp.json()
        return (payload.get("response") or "").strip()
    if chat_resp.status_code in (404, 405) and generate_resp.status_code in (404, 405):
        raise LlmAssistUnavailable(f"Ollama endpoints unavailable at {base_url}")
    chat_resp.raise_for_status()
    generate_resp.raise_for_status()
    return ""


def _system_prompt() -> str:
    return (
        "Ты помогаешь найти лучшую ссылку на материалы общественных обсуждений/ОВОС. "
        "Нельзя придумывать URL. Нужно вернуть только JSON-объект без markdown. "
        "Предпочитай прямую ссылку на материалы, папку материалов, архив или файловый share. "
        "Если надёжной ссылки нет, верни best_materials_url=null и низкую confidence."
    )


def _build_prompt(
    *,
    page_url: str,
    title: str,
    region: str,
    customer: str,
    page_excerpt: str,
    candidates: list[LlmCandidate],
) -> str:
    candidates_payload = [
        {
            "url": cand.url,
            "title": cand.title,
            "context": cand.context,
            "source": cand.source,
            "confidence": cand.confidence,
        }
        for cand in candidates
    ]
    return (
        "Верни только JSON вида "
        '{"best_materials_url": string|null, "confidence": number, "reason": string, "material_type_guess": string|null}.'
        "\n\n"
        f"page_url: {page_url}\n"
        f"title: {title}\n"
        f"region: {region}\n"
        f"customer: {customer}\n"
        f"page_excerpt:\n{page_excerpt}\n\n"
        f"candidate_links_json:\n{json.dumps(candidates_payload, ensure_ascii=False)}\n\n"
        "material_type_guess допускается из множества: ovos, vbr, plrn, tx, pz, pzu2, other_material, null.\n"
        "confidence дай числом от 0 до 1."
    )


def _extract_page_excerpt(*, html: str, max_chars: int) -> str:
    soup = BeautifulSoup(html, "html.parser")
    text = soup.get_text("\n", strip=True)
    compact = re.sub(r"\n{2,}", "\n", text)
    return compact[:max_chars]


def _extract_page_link_candidates(*, html: str, page_url: str, max_links: int) -> list[LlmCandidate]:
    soup = BeautifulSoup(html, "html.parser")
    candidates: list[LlmCandidate] = []
    seen: set[str] = set()
    for link in soup.find_all("a", href=True):
        href = str(link.get("href") or "").strip()
        if not href or href.startswith("#"):
            continue
        absolute = urljoin(page_url, href)
        if absolute.lower() in seen:
            continue
        seen.add(absolute.lower())
        title = link.get_text(" ", strip=True) or None
        parent_text = link.parent.get_text(" ", strip=True) if link.parent else ""
        context = parent_text[:300] if parent_text else None
        candidates.append(
            LlmCandidate(
                url=absolute,
                title=title,
                context=context,
                source="page_link",
            )
        )
        if len(candidates) >= max_links:
            break
    return candidates


def _merge_candidates(*groups: list[LlmCandidate], max_candidates: int) -> list[LlmCandidate]:
    unique: dict[str, LlmCandidate] = {}
    for group in groups:
        for candidate in group:
            key = candidate.url.rstrip("/").lower()
            previous = unique.get(key)
            if previous is None or (candidate.confidence or 0.0) > (previous.confidence or 0.0):
                unique[key] = candidate
    ordered = sorted(
        unique.values(),
        key=lambda item: ((item.confidence or 0.0), item.source != "page_link"),
        reverse=True,
    )
    return ordered[: max(1, max_candidates)]


def _parse_json_object(raw: str) -> dict[str, Any]:
    text = (raw or "").strip()
    if not text:
        raise ValueError("Empty LLM response")
    try:
        parsed = json.loads(text)
        if isinstance(parsed, dict):
            return parsed
    except json.JSONDecodeError:
        pass

    match = re.search(r"\{.*\}", text, flags=re.DOTALL)
    if not match:
        raise ValueError("LLM response does not contain JSON object")
    parsed = json.loads(match.group(0))
    if not isinstance(parsed, dict):
        raise ValueError("LLM JSON payload is not an object")
    return parsed


def _coerce_suggestion(payload: dict[str, Any]) -> LlmMaterialsSuggestion | None:
    best_materials_url = _coerce_optional_string(payload.get("best_materials_url"))
    reason = _coerce_optional_string(payload.get("reason"))
    material_type_guess = _coerce_optional_string(payload.get("material_type_guess"))
    try:
        confidence = float(payload.get("confidence", 0.0) or 0.0)
    except (TypeError, ValueError):
        confidence = 0.0
    confidence = max(0.0, min(confidence, 1.0))
    return LlmMaterialsSuggestion(
        best_materials_url=best_materials_url,
        confidence=confidence,
        reason=reason,
        material_type_guess=material_type_guess,
    )


def _coerce_optional_string(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    if text.lower() in {"null", "none", "n/a"}:
        return None
    return text
