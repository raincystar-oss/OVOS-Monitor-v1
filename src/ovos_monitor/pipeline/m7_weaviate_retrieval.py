from __future__ import annotations

import json
import logging
import sqlite3
from typing import Any

import requests

from ovos_monitor.core.config import AppConfig, effective_source_chunk_collection
from ovos_monitor.pipeline.indexer import embed_text
from ovos_monitor.pipeline.m7_retrieval import (
    ANSWER_TOPICS,
    ANSWER_TOPIC_SPECS,
    CARD_FIELDS,
    CARD_FIELD_SPECS,
    RetrievalCandidate,
    candidate_from_row,
    get_retrieval_profile,
    load_source_chunk_rows,
    rank_candidates,
    retrieval_allowed_scopes,
    retrieval_candidate_allowed,
    score_source_chunk,
)
from ovos_monitor.pipeline.m7_retrieval_queries import (
    RetrievalQueryConfig,
    load_retrieval_query_config,
)
from ovos_monitor.pipeline.source_chunk_indexer import configure_weaviate_session, raise_weaviate_error

LOGGER = logging.getLogger(__name__)


class WeaviateRetrievalError(RuntimeError):
    pass


def retrieve_card_candidates_from_weaviate(
    conn: sqlite3.Connection,
    cfg: AppConfig,
    announcement_id: int,
    *,
    profile_name: str = "local_extended",
    query_config: RetrievalQueryConfig | None = None,
) -> dict[str, list[RetrievalCandidate]]:
    query_config = query_config or load_retrieval_query_config(cfg.m7_retrieval.query_config_path)
    profile = get_retrieval_profile(profile_name)
    result: dict[str, list[RetrievalCandidate]] = {}
    for field_name in CARD_FIELDS:
        spec = query_config.card_fields[field_name]
        result[field_name] = retrieve_weaviate_candidates_for_queries(
            conn,
            cfg,
            announcement_id,
            field_or_topic=field_name,
            retrieval_kind="card_field",
            query_items=spec.queries,
            top_k=profile.card_top_k,
        )
    return result


def retrieve_answer_candidates_from_weaviate(
    conn: sqlite3.Connection,
    cfg: AppConfig,
    announcement_id: int,
    *,
    profile_name: str = "local_extended",
    query_config: RetrievalQueryConfig | None = None,
) -> dict[str, list[RetrievalCandidate]]:
    query_config = query_config or load_retrieval_query_config(cfg.m7_retrieval.query_config_path)
    profile = get_retrieval_profile(profile_name)
    result: dict[str, list[RetrievalCandidate]] = {}
    for topic_name in ANSWER_TOPICS:
        spec = query_config.answer_topics[topic_name]
        result[topic_name] = retrieve_weaviate_candidates_for_queries(
            conn,
            cfg,
            announcement_id,
            field_or_topic=topic_name,
            retrieval_kind="answer_topic",
            query_items=spec.queries,
            top_k=profile.answer_top_k,
        )
    return result


def retrieve_weaviate_candidates_for_queries(
    conn: sqlite3.Connection,
    cfg: AppConfig,
    announcement_id: int,
    *,
    field_or_topic: str,
    retrieval_kind: str,
    query_items: tuple[Any, ...],
    top_k: int,
) -> list[RetrievalCandidate]:
    session = requests.Session()
    configure_weaviate_session(session, cfg)
    timeout = max(15, cfg.document_rules.llm_timeout_sec)
    per_query_limit = max(top_k, top_k * max(1, int(cfg.m7_retrieval.weaviate_query_limit_multiplier)))
    best_by_source_id: dict[str, RetrievalCandidate] = {}
    strict_scope_filter = weaviate_scope_filter_enabled(cfg)

    for query in query_items:
        try:
            vector = embed_text(session, cfg, query.text, timeout=timeout)
            rows = query_source_chunks_near_vector(
                session,
                cfg,
                announcement_id=announcement_id,
                vector=vector,
                limit=per_query_limit,
                timeout=timeout,
                retrieval_kind=retrieval_kind,
                strict_scope_filter=strict_scope_filter,
            )
        except Exception as exc:
            raise WeaviateRetrievalError(
                f"Weaviate retrieval failed for announcement_id={announcement_id} "
                f"{retrieval_kind}={field_or_topic} query_id={query.id}: {exc}"
            ) from exc

        for row in rows:
            if str(row.get("document_role_rank") or "") == "exclude_from_primary_profile":
                continue
            if not str(row.get("text") or "").strip():
                continue
            candidate = candidate_from_weaviate_row(
                row,
                announcement_id=announcement_id,
                field_or_topic=field_or_topic,
                retrieval_kind=retrieval_kind,
                query_id=query.id,
                query_text=query.text,
            )
            if strict_scope_filter and not retrieval_candidate_allowed(
                candidate,
                retrieval_kind=retrieval_kind,
                field_or_topic=field_or_topic,
                require_scope=True,
            ):
                continue
            existing = best_by_source_id.get(candidate.source_id)
            if existing is None or candidate.score > existing.score:
                best_by_source_id[candidate.source_id] = candidate

    for candidate in retrieve_exact_supplement_candidates(
        conn,
        announcement_id,
        field_or_topic=field_or_topic,
        retrieval_kind=retrieval_kind,
        top_k=top_k,
        chunking_profile=cfg.m7_source_chunks.chunking_profile,
    ):
        existing = best_by_source_id.get(candidate.source_id)
        if existing is None or candidate.score > existing.score:
            best_by_source_id[candidate.source_id] = candidate

    candidates = list(best_by_source_id.values())
    candidates.sort(key=lambda item: (item.score, -item.chunk_index), reverse=True)
    return candidates[: max(0, int(top_k))]


def retrieve_exact_supplement_candidates(
    conn: sqlite3.Connection,
    announcement_id: int,
    *,
    field_or_topic: str,
    retrieval_kind: str,
    top_k: int,
    chunking_profile: str | None = None,
) -> list[RetrievalCandidate]:
    """Add high-signal lexical candidates when vector search misses obvious chunks.

    This is not a card-value fallback: candidates still go through the same LLM
    extraction and validation path. It only protects retrieval from weak local
    embeddings and OCR/query wording mismatch.
    """

    rows = load_source_chunk_rows(conn, announcement_id, chunking_profile=chunking_profile)
    spec = retrieval_spec_for(field_or_topic)
    ranked = rank_candidates(
        rows,
        spec,
        field_or_topic=field_or_topic,
        retrieval_kind=retrieval_kind,
        top_k=max(top_k * 2, top_k),
    )
    result: list[RetrievalCandidate] = []
    for candidate in ranked:
        if not is_exact_supplement_candidate(candidate):
            continue
        rerank_score = candidate.score
        candidate.score = round(rerank_score, 6)
        candidate.score_details = dict(candidate.score_details)
        candidate.score_details["query_id"] = "exact_supplement"
        candidate.score_details["query_text"] = "local high-signal SourceChunk supplement"
        candidate.score_details["vector_score"] = 0.0
        candidate.score_details["vector_distance"] = 0.0
        candidate.score_details["vector_certainty"] = 0.0
        candidate.score_details["rerank_score"] = round(rerank_score, 6)
        candidate.score_details["final_score"] = candidate.score
        candidate.score_details["exact_supplement_bonus"] = 0.0
        for key, value in list(candidate.score_details.items()):
            if key.startswith("rerank_") or key in {
                "query_id",
                "query_text",
                "vector_score",
                "vector_distance",
                "vector_certainty",
                "rerank_score",
                "final_score",
                "exact_supplement_bonus",
            }:
                continue
            if isinstance(value, (int, float)):
                candidate.score_details[f"rerank_{key}"] = value
        result.append(candidate)
        if len(result) >= max(1, int(top_k)):
            break
    return result


def is_exact_supplement_candidate(candidate: RetrievalCandidate) -> bool:
    details = candidate.score_details
    if candidate.chunk_kind == "toc" and candidate.field_or_topic != "project_name":
        return False
    if candidate.chunk_kind == "toc" and candidate.field_or_topic == "project_name":
        title_like = any(
            marker in str(candidate.text or "").lower()
            for marker in (
                "наименование планируемой",
                "наименование намечаемой",
                "экологическое обоснование хозяйственной деятельности",
                "проектная документация",
            )
        )
        if not title_like:
            return False
    if candidate.document_role_rank == "exclude_from_primary_profile":
        return False
    if candidate.score < 1.2:
        return False
    target_boost = float(details.get("target_boost") or 0.0)
    topic_boost = float(details.get("topic_hint_boost") or 0.0)
    lexical_score = float(details.get("lexical_score") or 0.0)
    section_boost = float(details.get("section_path_boost") or 0.0)
    target_penalty = float(details.get("target_penalty") or 0.0)
    if target_penalty >= 1.3 and target_boost <= 0.0:
        return False
    return target_boost > 0 or topic_boost > 0 or lexical_score >= 0.8 or section_boost >= 0.18


def query_source_chunks_near_vector(
    session: requests.Session,
    cfg: AppConfig,
    *,
    announcement_id: int,
    vector: list[float],
    limit: int,
    timeout: int,
    retrieval_kind: str | None = None,
    strict_scope_filter: bool | None = None,
) -> list[dict[str, Any]]:
    query = build_source_chunk_graphql_query(
        effective_source_chunk_collection(cfg),
        vector=vector,
        announcement_id=announcement_id,
        limit=limit,
        retrieval_kind=retrieval_kind,
        strict_scope_filter=weaviate_scope_filter_enabled(cfg) if strict_scope_filter is None else strict_scope_filter,
    )
    payload = {"query": query}
    url = f"{cfg.weaviate.url.rstrip('/')}/v1/graphql"
    resp = session.post(url, json=payload, timeout=timeout)
    if resp.status_code >= 400:
        raise_weaviate_error(resp)
    data = resp.json()
    if data.get("errors"):
        raise WeaviateRetrievalError(json.dumps(data["errors"], ensure_ascii=False))
    get_payload = data.get("data", {}).get("Get", {})
    rows = get_payload.get(effective_source_chunk_collection(cfg), [])
    if not isinstance(rows, list):
        raise WeaviateRetrievalError("Invalid Weaviate GraphQL response shape")
    return [row for row in rows if isinstance(row, dict)]


def format_graphql_float_list(vector: list[float]) -> str:
    return "[" + ", ".join(format(float(value), ".8g") for value in vector) + "]"


def build_source_chunk_graphql_query(
    class_name: str,
    *,
    vector: list[float],
    announcement_id: int,
    limit: int,
    retrieval_kind: str | None = None,
    strict_scope_filter: bool = False,
) -> str:
    if not class_name.replace("_", "").isalnum():
        raise ValueError(f"Invalid Weaviate class name: {class_name}")
    vector_literal = format_graphql_float_list(vector)
    announcement_id_literal = int(announcement_id)
    limit_literal = max(1, int(limit))
    where_clause = build_source_chunk_where_clause(
        announcement_id_literal,
        retrieval_kind=retrieval_kind,
        strict_scope_filter=strict_scope_filter,
    )
    return f"""
    query SourceChunkVectorSearch {{
      Get {{
        {class_name}(
          nearVector: {{ vector: {vector_literal} }}
          where: {where_clause}
          limit: {limit_literal}
        ) {{
          text
          source_id
          announcement_id
          document_text_id
          file_id
          file_name
          document_type
          document_role_rank
          document_set_type
          section_path
          page_start
          page_end
          chunk_index
          chunk_hash
          chunk_kind
          extraction_source
          retrieval_scope
          indexing_tier
          table_role
          chunking_profile
          embedding_version
          topic_hint
          text_quality_flags_json
          _additional {{
            id
            distance
            certainty
          }}
        }}
      }}
    }}
    """


def weaviate_scope_filter_enabled(cfg: AppConfig) -> bool:
    profile = str(cfg.m7_source_chunks.chunking_profile or "").strip().lower()
    return bool(cfg.m7_source_chunks.controlled_mode or profile.startswith("local_v3"))


def build_source_chunk_where_clause(
    announcement_id: int,
    *,
    retrieval_kind: str | None,
    strict_scope_filter: bool,
) -> str:
    announcement_filter = f"""{{
            path: ["announcement_id"]
            operator: Equal
            valueInt: {int(announcement_id)}
          }}"""
    if not strict_scope_filter or not retrieval_kind:
        return announcement_filter
    operands = [
        announcement_filter,
        build_retrieval_scope_operand(retrieval_kind),
        """{
            path: ["indexing_tier"]
            operator: NotEqual
            valueText: "noise_or_low_value"
          }""",
        """{
            path: ["table_role"]
            operator: NotEqual
            valueText: "table_noise"
          }""",
    ]
    rendered = "\n            ".join(operands)
    return f"""{{
            operator: And
            operands: [
            {rendered}
            ]
          }}"""


def build_retrieval_scope_operand(retrieval_kind: str) -> str:
    scopes = retrieval_allowed_scopes(retrieval_kind)
    if len(scopes) == 1:
        return f"""{{
            path: ["retrieval_scope"]
            operator: Equal
            valueText: "{scopes[0]}"
          }}"""
    rendered = "\n              ".join(
        f"""{{
                path: ["retrieval_scope"]
                operator: Equal
                valueText: "{scope}"
              }}"""
        for scope in scopes
    )
    return f"""{{
              operator: Or
              operands: [
              {rendered}
              ]
            }}"""


def candidate_from_weaviate_row(
    row: dict[str, Any],
    *,
    announcement_id: int,
    field_or_topic: str,
    retrieval_kind: str,
    query_id: str,
    query_text: str,
) -> RetrievalCandidate:
    normalized = normalize_weaviate_row(row, announcement_id=announcement_id)
    vector_score, distance, certainty = vector_score_from_additional(row.get("_additional"))
    rerank_score, rerank_details = score_source_chunk(
        normalized,
        retrieval_spec_for(field_or_topic),
        field_or_topic=field_or_topic,
    )
    final_score = vector_score + rerank_score
    details = {
        "vector_score": round(vector_score, 6),
        "vector_distance": round(distance, 6) if distance is not None else 0.0,
        "vector_certainty": round(certainty, 6) if certainty is not None else 0.0,
        "rerank_score": round(rerank_score, 6),
        "final_score": round(final_score, 6),
        "query_id": query_id,
        "query_text": query_text,
    }
    details.update({f"rerank_{key}": value for key, value in rerank_details.items()})
    return candidate_from_row(
        normalized,
        field_or_topic=field_or_topic,
        retrieval_kind=retrieval_kind,
        score=final_score,
        details=details,
    )


def retrieval_spec_for(field_or_topic: str) -> dict[str, Any]:
    if field_or_topic in CARD_FIELD_SPECS:
        return CARD_FIELD_SPECS[field_or_topic]
    if field_or_topic in ANSWER_TOPIC_SPECS:
        return ANSWER_TOPIC_SPECS[field_or_topic]
    return {"terms": [], "topic_hints": set(), "preferred_doc_types": set()}


def normalize_weaviate_row(row: dict[str, Any], *, announcement_id: int) -> dict[str, Any]:
    return {
        "source_id": row.get("source_id") or "",
        "announcement_id": int(row.get("announcement_id") or announcement_id),
        "document_text_id": int(row.get("document_text_id") or 0),
        "file_id": int(row.get("file_id") or 0),
        "file_name": row.get("file_name") or "",
        "document_type": row.get("document_type") or "",
        "document_role_rank": row.get("document_role_rank") or "",
        "document_set_type": row.get("document_set_type") or "",
        "section_path": row.get("section_path") or "",
        "chunk_index": int(row.get("chunk_index") or 0),
        "chunk_hash": row.get("chunk_hash") or "",
        "chunk_kind": row.get("chunk_kind") or "",
        "extraction_source": row.get("extraction_source") or "",
        "retrieval_scope": row.get("retrieval_scope") or "",
        "indexing_tier": row.get("indexing_tier") or "",
        "table_role": row.get("table_role") or "",
        "chunking_profile": row.get("chunking_profile") or "",
        "embedding_version": row.get("embedding_version") or "",
        "topic_hint": row.get("topic_hint") or "",
        "text_quality_flags_json": row.get("text_quality_flags_json") or "",
        "text": row.get("text") or "",
    }


def vector_score_from_additional(raw: Any) -> tuple[float, float | None, float | None]:
    additional = raw if isinstance(raw, dict) else {}
    distance = _optional_float(additional.get("distance"))
    certainty = _optional_float(additional.get("certainty"))
    if certainty is not None:
        return max(0.0, min(1.0, certainty)), distance, certainty
    if distance is not None:
        return 1.0 / (1.0 + max(0.0, distance)), distance, certainty
    return 0.0, distance, certainty


def _optional_float(value: Any) -> float | None:
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None
