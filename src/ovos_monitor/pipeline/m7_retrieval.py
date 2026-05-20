from __future__ import annotations

import json
import re
import sqlite3
from dataclasses import dataclass, field
from typing import Any


CARD_FIELDS = [
    "project_name",
    "customer",
    "port",
    "object_location",
    "object_type",
    "work_type",
    "cargo_type",
    "total_capacity",
    "cargo_capacities",
]

# Structured cargo/capacity contour: augments normal card retrieval before LLM.
# It is kept as a separate source so diagnostics can distinguish normal vector
# retrieval from table/list supplements.
CARGO_CAPACITY_STRUCTURED_FIELDS = {"cargo_type", "total_capacity", "cargo_capacities"}
CARD_WINDOW_FIELDS = {"cargo_type", "total_capacity", "cargo_capacities"}

ANSWER_TOPICS = [
    "project_composition",
    "technology",
    "berths",
    "warehouses",
    "rail",
    "conveyor",
    "equipment",
    "vessels",
    "operational_limits",
    "existing_infrastructure",
    "service_activity",
    "dredging",
    "environmental_context",
]


@dataclass(frozen=True)
class RetrievalProfile:
    name: str
    card_top_k: int
    answer_top_k: int
    max_card_chunks_to_llm: int
    max_answer_windows_to_llm: int
    max_window_chars: int
    neighbor_chunks_before: int
    neighbor_chunks_after: int


@dataclass
class RetrievalCandidate:
    announcement_id: int
    source_id: str
    field_or_topic: str
    retrieval_kind: str
    score: float
    score_details: dict[str, float]
    document_text_id: int
    file_id: int
    file_name: str
    document_type: str | None
    document_role_rank: str | None
    document_set_type: str | None
    section_path: str | None
    chunk_index: int
    chunk_kind: str
    extraction_source: str | None = None
    retrieval_scope: str | None = None
    indexing_tier: str | None = None
    table_role: str | None = None
    chunking_profile: str | None = None
    embedding_version: str | None = None
    topic_hint: str | None = None
    text_quality_flags: list[str] = field(default_factory=list)
    text: str = ""
    context_source_ids: list[str] | None = None


@dataclass
class RetrievalWindow:
    announcement_id: int
    field_or_topic: str
    retrieval_kind: str
    anchor_source_id: str
    context_source_ids: list[str]
    score: float
    window_text: str


RETRIEVAL_PROFILES = {
    "local_economy": RetrievalProfile(
        name="local_economy",
        card_top_k=3,
        answer_top_k=4,
        max_card_chunks_to_llm=3,
        max_answer_windows_to_llm=3,
        max_window_chars=3000,
        neighbor_chunks_before=1,
        neighbor_chunks_after=1,
    ),
    "local_extended": RetrievalProfile(
        name="local_extended",
        card_top_k=5,
        answer_top_k=6,
        max_card_chunks_to_llm=5,
        max_answer_windows_to_llm=4,
        max_window_chars=4000,
        neighbor_chunks_before=1,
        neighbor_chunks_after=1,
    ),
    "cloud": RetrievalProfile(
        name="cloud",
        card_top_k=8,
        answer_top_k=12,
        max_card_chunks_to_llm=8,
        max_answer_windows_to_llm=8,
        max_window_chars=8000,
        neighbor_chunks_before=1,
        neighbor_chunks_after=1,
    ),
    "manual": RetrievalProfile(
        name="manual",
        card_top_k=30,
        answer_top_k=30,
        max_card_chunks_to_llm=30,
        max_answer_windows_to_llm=12,
        max_window_chars=7000,
        neighbor_chunks_before=2,
        neighbor_chunks_after=2,
    ),
}


CARD_FIELD_SPECS: dict[str, dict[str, Any]] = {
    "project_name": {
        "topic_hints": {"project_composition", "customer", "cargo"},
        "terms": [
            "наименование объекта",
            "наименование планируемой",
            "намечаемой деятельности",
            "название проекта",
            "проектная документация",
            "реконструкция",
            "строительство",
        ],
        "preferred_doc_types": {"pz", "pzu", "tx", "ovos"},
    },
    "customer": {
        "topic_hints": {"customer"},
        "terms": ["заказчик", "инициатор", "застройщик", "сведения о заказчике"],
        "preferred_doc_types": {"pz", "pzu", "tx", "ovos", "moos"},
    },
    "port": {
        "topic_hints": {"object_location"},
        "terms": ["морской порт", "порт ", "акватория порта", "акватории морского порта"],
        "preferred_doc_types": {"pz", "pzu", "tx", "ovos", "moos"},
    },
    "object_location": {
        "topic_hints": {"object_location"},
        "terms": ["место расположения", "место размещения", "расположен", "акватори", "земельный участок"],
        "preferred_doc_types": {"pz", "pzu", "tx", "ovos", "moos"},
    },
    "object_type": {
        "topic_hints": {"project_composition", "technology", "berths", "warehouses", "conveyor", "dredging"},
        "terms": [
            "терминал", "причал", "склад", "комплекс", "гидротехническое сооружение", "акватория", "дноуглуб",
            "эстакада", "линия отгрузки", "линии отгрузки", "конвейер", "транспортер", "грузовой фронт",
        ],
        "preferred_doc_types": {"pz", "pzu", "tx", "ovos"},
    },
    "work_type": {
        "topic_hints": {"project_composition"},
        "terms": ["вид строительства", "новое строительство", "реконструкция", "модернизация", "техническое перевооружение", "увеличение мощности"],
        "preferred_doc_types": {"pz", "pzu", "tx", "ovos"},
    },
    "cargo_type": {
        "topic_hints": {"cargo", "capacity", "technology"},
        "terms": [
            "номенклатура грузов",
            "номенклатура перегружаемых грузов",
            "виды грузов",
            "производственная программа",
            "технология перегрузки",
            "описание планируемой хозяйственной деятельности",
            "основные проектные решения",
            "груз",
            "грузы",
            "перевалка",
            "перегрузка",
            "отгрузка",
            "прием",
            "хранение",
        ],
        "preferred_doc_types": {"pz", "pzu", "tx", "ovos"},
    },
    "total_capacity": {
        "topic_hints": {"capacity"},
        "terms": [
            "проектная мощность",
            "проектный грузооборот",
            "расчетный грузооборот",
            "планируемый грузооборот",
            "производительность комплекса",
            "производственная программа",
            "основные проектные решения",
            "мощность",
            "производительность",
            "грузооборот",
            "тыс. тонн",
            "млн тонн",
            "teu",
            "дфэ",
            "контейнеров в год",
        ],
        "preferred_doc_types": {"pz", "pzu", "tx", "ovos"},
    },
    "cargo_capacities": {
        "topic_hints": {"capacity", "cargo"},
        "terms": [
            "грузооборот",
            "номенклатура грузов",
            "номенклатура перегружаемых грузов",
            "производственная программа",
            "по видам грузов",
            "в том числе",
            "в т.ч.",
            "мощность",
            "тыс. тонн",
            "млн тонн",
            "teu",
            "дфэ",
            "контейнеров в год",
        ],
        "preferred_doc_types": {"pz", "pzu", "tx", "ovos"},
    },
}


ANSWER_TOPIC_SPECS: dict[str, dict[str, Any]] = {
    "project_composition": {
        "topic_hints": {"project_composition"},
        "terms": [
            "состав проекта", "проектируемые сооружения", "проектные решения", "вид строительства",
            "предусматривается", "проектом предусматривается", "предусматривает устройство",
            "в состав объекта", "основные проектные решения", "назначение и основные показатели объекта",
        ],
    },
    "technology": {
        "topic_hints": {"technology", "cargo"},
        "terms": [
            "технологическая схема",
            "технологические решения",
            "технологический процесс",
            "технологическая последовательность",
            "назначение объекта",
            "обеспечение перевалки",
            "перегрузка нефти",
            "перегрузка нефтепродуктов",
            "прием",
            "хранение",
            "отгрузка",
            "перевалка",
            "перегрузка",
            "погрузка",
            "перевалка нефти",
            "нефтепродуктов",
            "борт-борт",
            "борт в борт",
            "танкер-челнок",
            "танкеров-челноков",
            "наливные шланги",
            "эксплуатация рпк заключается",
            "схеме борт в борт",
        ],
    },
    "berths": {
        "topic_hints": {"berths"},
        "terms": [
            "причал", "причальная стенка", "длина причала", "глубина", "отметка дна", "швартов",
            "конструктивный тип", "отметка верха", "тип фундамента", "деревянные сваи",
            "стальной шпунт", "реконструкция причала", "расчетное судно",
        ],
    },
    "warehouses": {
        "topic_hints": {"warehouses"},
        "terms": [
            "склад",
            "резервуар",
            "силос",
            "зернохранилище",
            "элеватор",
            "емкость",
        ],
    },
    "rail": {
        "topic_hints": {"rail"},
        "terms": ["железнодорож", "ж.д.", "ж/д", "вагон", "подъездной путь", "путь необщего пользования", "жд инфраструктура"],
    },
    "conveyor": {
        "topic_hints": {"conveyor"},
        "terms": [
            "конвейер", "транспортер", "галерея", "ленточный", "перегружатель",
            "линия отгрузки", "линии отгрузки", "отгрузочная линия", "подача на водный транспорт",
        ],
    },
    "equipment": {
        "topic_hints": {"equipment"},
        "terms": [
            "оборудование", "кран", "насос", "погрузчик", "судопогруз", "компрессор", "механизм",
            "основное оборудование", "технологическое оборудование", "приемное устройство",
            "отгрузочное устройство", "нория", "норийная башня", "весы", "бункер", "элеватор",
        ],
    },
    "vessels": {
        "topic_hints": {"vessels", "berths"},
        "terms": ["судно", "суда", "танкер", "балкер", "дедвейт", "осадка", "расчетное судно"],
    },
    "operational_limits": {
        "topic_hints": {"technology", "environmental_context"},
        "terms": [
            "ограничения",
            "режим работы",
            "условия эксплуатации",
            "навигация",
            "скорость ветра",
            "волнение",
            "гидрометеоусловия",
            "портовые операции",
            "круглосуточно",
        ],
    },
    "existing_infrastructure": {
        "topic_hints": {"project_composition", "technology", "berths", "warehouses", "rail", "conveyor"},
        "terms": ["существующий", "существующая", "действующий", "имеющийся", "на территории"],
    },
    "service_activity": {
        "topic_hints": {"service_activity", "technology", "cargo"},
        "terms": ["бункеровка", "снабжение", "услуги", "обслуживание судов", "погрузочно-разгрузочные работы"],
    },
    "dredging": {
        "topic_hints": {"dredging"},
        "terms": [
            "дноуглуб",
            "дноуглубительные работы",
            "проведение дноуглубительных работ не требуется",
            "дноуглубительных работ не требуется",
            "черпание",
            "выемка грунта",
            "поддержание глубин",
            "поддержанию проектных глубин",
            "общая площадь акваторий",
            "подлежащих дноуглублению",
            "производство дноуглубления",
            "водные подходы",
        ],
    },
    "environmental_context": {
        "topic_hints": {"environmental_context"},
        "terms": ["окружающая среда", "воздействие", "овос", "экологическ", "мероприятия"],
    },
}


TOKEN_RE = re.compile(r"[a-zа-яё0-9]{3,}", re.IGNORECASE)
STOPWORDS = {
    "для",
    "или",
    "при",
    "что",
    "как",
    "это",
    "его",
    "она",
    "они",
    "под",
    "над",
    "между",
    "период",
    "раздел",
    "таблица",
}


def get_retrieval_profile(name: str | None = None) -> RetrievalProfile:
    key = (name or "local_extended").strip().lower()
    if key not in RETRIEVAL_PROFILES:
        raise ValueError(f"Unknown M7 retrieval profile: {name}")
    return RETRIEVAL_PROFILES[key]


def retrieve_card_candidates(
    conn: sqlite3.Connection,
    announcement_id: int,
    *,
    profile_name: str = "local_extended",
    chunking_profile: str | None = None,
) -> dict[str, list[RetrievalCandidate]]:
    profile = get_retrieval_profile(profile_name)
    rows = load_source_chunk_rows(conn, announcement_id, chunking_profile=chunking_profile)
    result: dict[str, list[RetrievalCandidate]] = {}
    for field in CARD_FIELDS:
        result[field] = rank_candidates(
            rows,
            CARD_FIELD_SPECS[field],
            field_or_topic=field,
            retrieval_kind="card_field",
            top_k=profile.card_top_k,
        )
    return result


def retrieve_answer_candidates(
    conn: sqlite3.Connection,
    announcement_id: int,
    *,
    profile_name: str = "local_extended",
    chunking_profile: str | None = None,
) -> dict[str, list[RetrievalCandidate]]:
    profile = get_retrieval_profile(profile_name)
    rows = load_source_chunk_rows(conn, announcement_id, chunking_profile=chunking_profile)
    result: dict[str, list[RetrievalCandidate]] = {}
    for topic in ANSWER_TOPICS:
        result[topic] = rank_candidates(
            rows,
            ANSWER_TOPIC_SPECS[topic],
            field_or_topic=topic,
            retrieval_kind="answer_topic",
            top_k=profile.answer_top_k,
        )
    return result


def retrieve_all_candidates(
    conn: sqlite3.Connection,
    announcement_id: int,
    *,
    profile_name: str = "local_extended",
    chunking_profile: str | None = None,
) -> tuple[dict[str, list[RetrievalCandidate]], dict[str, list[RetrievalCandidate]]]:
    return (
        retrieve_card_candidates(conn, announcement_id, profile_name=profile_name, chunking_profile=chunking_profile),
        retrieve_answer_candidates(conn, announcement_id, profile_name=profile_name, chunking_profile=chunking_profile),
    )


def build_answer_windows(
    conn: sqlite3.Connection,
    candidates_by_topic: dict[str, list[RetrievalCandidate]],
    *,
    profile_name: str = "local_extended",
) -> dict[str, list[RetrievalWindow]]:
    profile = get_retrieval_profile(profile_name)
    windows: dict[str, list[RetrievalWindow]] = {}
    for topic, candidates in candidates_by_topic.items():
        topic_windows: list[RetrievalWindow] = []
        for candidate in candidates[: profile.max_answer_windows_to_llm]:
            rows = load_neighbor_rows(
                conn,
                document_text_id=candidate.document_text_id,
                chunk_index=candidate.chunk_index,
                chunking_profile=candidate.chunking_profile,
                before=profile.neighbor_chunks_before,
                after=profile.neighbor_chunks_after,
            )
            selected_rows: list[sqlite3.Row] = []
            total_chars = 0
            for row in rows:
                if not row_allowed_in_window(row, candidate):
                    continue
                text = row["text"] or ""
                if selected_rows and total_chars + len(text) > profile.max_window_chars:
                    break
                selected_rows.append(row)
                total_chars += len(text)
            context_ids = [row["source_id"] for row in selected_rows]
            window_text = "\n\n".join(f"[{row['source_id']}]\n{row['text']}" for row in selected_rows)
            topic_windows.append(
                RetrievalWindow(
                    announcement_id=candidate.announcement_id,
                    field_or_topic=topic,
                    retrieval_kind="answer_topic",
                    anchor_source_id=candidate.source_id,
                    context_source_ids=context_ids,
                    score=candidate.score,
                    window_text=window_text,
                )
            )
        windows[topic] = topic_windows
    return windows


def build_card_windows(
    conn: sqlite3.Connection,
    candidates_by_field: dict[str, list[RetrievalCandidate]],
    *,
    profile_name: str = "local_extended",
) -> dict[str, list[RetrievalWindow]]:
    profile = get_retrieval_profile(profile_name)
    windows: dict[str, list[RetrievalWindow]] = {}
    for field, candidates in candidates_by_field.items():
        if field not in CARD_WINDOW_FIELDS:
            continue
        field_windows: list[RetrievalWindow] = []
        for candidate in candidates[: profile.max_card_chunks_to_llm]:
            rows = load_neighbor_rows(
                conn,
                document_text_id=candidate.document_text_id,
                chunk_index=candidate.chunk_index,
                chunking_profile=candidate.chunking_profile,
                before=profile.neighbor_chunks_before,
                after=max(profile.neighbor_chunks_after, 2),
            )
            selected_rows: list[sqlite3.Row] = []
            total_chars = 0
            for row in rows:
                if not row_allowed_in_card_window(row, candidate):
                    continue
                text = row["text"] or ""
                if selected_rows and total_chars + len(text) > profile.max_window_chars:
                    break
                selected_rows.append(row)
                total_chars += len(text)
            if not selected_rows:
                continue
            context_ids = [row["source_id"] for row in selected_rows]
            window_text = "\n\n".join(f"[{row['source_id']}]\n{row['text']}" for row in selected_rows)
            field_windows.append(
                RetrievalWindow(
                    announcement_id=candidate.announcement_id,
                    field_or_topic=field,
                    retrieval_kind="card_field",
                    anchor_source_id=candidate.source_id,
                    context_source_ids=context_ids,
                    score=candidate.score,
                    window_text=window_text,
                )
            )
        windows[field] = field_windows
    return windows


def load_source_chunk_rows(
    conn: sqlite3.Connection,
    announcement_id: int,
    *,
    chunking_profile: str | None = None,
) -> list[sqlite3.Row]:
    profile_clause = ""
    params: list[object] = [int(announcement_id)]
    if chunking_profile:
        profile_clause = " AND IFNULL(chunking_profile, 'legacy_v1') = ?"
        params.append(chunking_profile)
    return conn.execute(
        """
        SELECT
            source_id, announcement_id, document_text_id, file_id, file_name,
            document_type, document_role_rank, document_set_type, section_path,
            chunk_index, chunk_hash, chunk_kind, extraction_source, topic_hint,
            retrieval_scope, indexing_tier, table_role, chunking_profile, embedding_version,
            text_quality_flags_json, text
        FROM source_chunks
        WHERE announcement_id = ?
          AND IFNULL(document_role_rank, '') <> 'exclude_from_primary_profile'
          AND TRIM(IFNULL(text, '')) <> ''
          {profile_clause}
        ORDER BY file_id, chunk_index
        """.format(profile_clause=profile_clause),
        params,
    ).fetchall()


def load_neighbor_rows(
    conn: sqlite3.Connection,
    *,
    document_text_id: int,
    chunk_index: int,
    chunking_profile: str | None,
    before: int,
    after: int,
) -> list[sqlite3.Row]:
    profile_clause = ""
    params: list[object] = [
        int(document_text_id),
        int(chunk_index) - max(0, int(before)),
        int(chunk_index) + max(0, int(after)),
    ]
    if chunking_profile:
        profile_clause = " AND IFNULL(chunking_profile, 'legacy_v1') = ?"
        params.append(chunking_profile)
    return conn.execute(
        f"""
        SELECT
            source_id, chunk_index, file_id, section_path,
            retrieval_scope, indexing_tier, table_role, text
        FROM source_chunks
        WHERE document_text_id = ?
          AND chunk_index BETWEEN ? AND ?
          {profile_clause}
        ORDER BY chunk_index
        """,
        params,
    ).fetchall()


def row_allowed_in_window(row: sqlite3.Row, anchor: RetrievalCandidate) -> bool:
    if int(row["file_id"]) != int(anchor.file_id):
        return False
    row_section = normalize_section_path(row["section_path"])
    anchor_section = normalize_section_path(anchor.section_path)
    if anchor_section and row_section != anchor_section:
        return False
    require_scope = bool(anchor.retrieval_scope or anchor.indexing_tier or anchor.table_role)
    return retrieval_metadata_allowed(
        row["retrieval_scope"] if "retrieval_scope" in row.keys() else None,
        row["indexing_tier"] if "indexing_tier" in row.keys() else None,
        row["table_role"] if "table_role" in row.keys() else None,
        retrieval_kind="answer_topic",
        field_or_topic=anchor.field_or_topic,
        require_scope=require_scope,
    )


def row_allowed_in_card_window(row: sqlite3.Row, anchor: RetrievalCandidate) -> bool:
    if int(row["file_id"]) != int(anchor.file_id):
        return False
    row_section = normalize_section_path(row["section_path"])
    anchor_section = normalize_section_path(anchor.section_path)
    if anchor_section and row_section and row_section != anchor_section:
        return False
    scope = str(row_get(row, "retrieval_scope") or "").strip()
    tier = str(row_get(row, "indexing_tier") or "").strip()
    table_role = str(row_get(row, "table_role") or "").strip()
    if table_role == "table_noise" or scope == "noise_or_low_value" or tier == "noise_or_low_value":
        return False
    if scope == "deep_fallback":
        return False
    if scope and scope not in {"card_core", "answer_core"}:
        return False
    return True


def normalize_section_path(value: str | None) -> str:
    return re.sub(r"\s+", " ", str(value or "").strip().lower().replace("ё", "е"))


def rank_candidates(
    rows: list[sqlite3.Row],
    spec: dict[str, Any],
    *,
    field_or_topic: str,
    retrieval_kind: str,
    top_k: int,
) -> list[RetrievalCandidate]:
    candidates: list[RetrievalCandidate] = []
    for row in filter_rows_for_retrieval(rows, retrieval_kind=retrieval_kind, field_or_topic=field_or_topic):
        score, details = score_source_chunk(row, spec, field_or_topic=field_or_topic)
        if score <= 0:
            continue
        candidates.append(candidate_from_row(row, field_or_topic, retrieval_kind, score, details))
    candidates.sort(key=lambda item: (item.score, -item.chunk_index), reverse=True)
    return candidates[: max(0, int(top_k))]


def retrieve_structured_cargo_capacity_candidates(
    conn: sqlite3.Connection,
    announcement_id: int,
    *,
    field_or_topic: str,
    top_k: int,
    chunking_profile: str | None = None,
) -> list[RetrievalCandidate]:
    if field_or_topic not in CARGO_CAPACITY_STRUCTURED_FIELDS:
        return []
    rows = load_source_chunk_rows(conn, announcement_id, chunking_profile=chunking_profile)
    filtered_rows = filter_rows_for_retrieval(rows, retrieval_kind="card_field", field_or_topic=field_or_topic)
    scored: list[tuple[float, sqlite3.Row, dict[str, float]]] = []
    for row in filtered_rows:
        score, details = score_structured_cargo_capacity_row(row, field_or_topic)
        if score <= 0:
            continue
        scored.append((score, row, details))
    scored.sort(key=lambda item: (item[0], -int(row_get(item[1], "chunk_index") or 0)), reverse=True)

    result: list[RetrievalCandidate] = []
    seen_windows: set[str] = set()
    for score, row, details in scored:
        candidate = build_structured_cargo_capacity_candidate(
            conn,
            row,
            field_or_topic=field_or_topic,
            score=score,
            details=details,
            chunking_profile=chunking_profile,
        )
        window_key = "\n".join(candidate.context_source_ids or [candidate.source_id])
        if window_key in seen_windows:
            continue
        seen_windows.add(window_key)
        result.append(candidate)
        if len(result) >= max(1, int(top_k)):
            break
    return result


def retrieve_table_list_cargo_capacity_supplement_candidates(
    conn: sqlite3.Connection,
    announcement_id: int,
    *,
    field_or_topic: str,
    top_k: int,
    chunking_profile: str | None = None,
) -> list[RetrievalCandidate]:
    """Directly scan SourceChunks for cargo/capacity table/list evidence.

    This is a pre-LLM supplement, not a final extractor. It is deliberately
    narrower than full regex extraction: it only promotes high-signal chunks so
    the LLM can see complete table/list rows that vector retrieval often misses.
    """
    if field_or_topic not in CARGO_CAPACITY_STRUCTURED_FIELDS:
        return []
    rows = load_source_chunk_rows(conn, announcement_id, chunking_profile=chunking_profile)
    scored: list[tuple[float, sqlite3.Row, dict[str, float]]] = []
    for row in rows:
        if not row_allowed_in_direct_cargo_capacity_scan(row):
            continue
        score, details = score_table_list_cargo_capacity_candidate(row, field_or_topic)
        if score <= 0:
            continue
        scored.append((score, row, details))
    scored.sort(key=lambda item: (item[0], -int(row_get(item[1], "chunk_index") or 0)), reverse=True)

    result: list[RetrievalCandidate] = []
    seen_windows: set[str] = set()
    for score, row, details in scored:
        candidate = build_structured_cargo_capacity_candidate(
            conn,
            row,
            field_or_topic=field_or_topic,
            score=score,
            details=details,
            chunking_profile=chunking_profile,
        )
        window_key = "\n".join(candidate.context_source_ids or [candidate.source_id])
        if window_key in seen_windows:
            continue
        seen_windows.add(window_key)
        result.append(candidate)
        if len(result) >= max(1, int(top_k)):
            break
    return result


def merge_structured_candidates(
    base: list[RetrievalCandidate],
    structured: list[RetrievalCandidate],
    *,
    top_k: int,
) -> list[RetrievalCandidate]:
    by_source: dict[str, RetrievalCandidate] = {candidate.source_id: candidate for candidate in base}
    for candidate in structured:
        existing = by_source.get(candidate.source_id)
        if existing is None or candidate.score > existing.score:
            by_source[candidate.source_id] = candidate
    merged = list(by_source.values())
    merged.sort(key=lambda item: (item.score, -item.chunk_index), reverse=True)
    return merged[: max(0, int(top_k))]


def augment_card_candidates_with_cargo_capacity_supplements(
    conn: sqlite3.Connection,
    announcement_id: int,
    candidates_by_field: dict[str, list[RetrievalCandidate]],
    *,
    profile_name: str = "local_extended",
    chunking_profile: str | None = None,
) -> dict[str, list[RetrievalCandidate]]:
    """Merge high-signal cargo/capacity table/list candidates before LLM.

    Normal retrieval remains the primary channel. This supplement guarantees
    that reliable CargoCapacityBlock/table/list anchors can reach the LLM when
    vector retrieval misses them.
    """
    profile = get_retrieval_profile(profile_name)
    output = {field: list(candidates) for field, candidates in candidates_by_field.items()}
    for field in CARGO_CAPACITY_STRUCTURED_FIELDS:
        base = [mark_candidate_source(candidate, "primary_retrieval") for candidate in output.get(field, [])]
        structured = retrieve_structured_cargo_capacity_candidates(
            conn,
            announcement_id,
            field_or_topic=field,
            top_k=max(profile.max_card_chunks_to_llm, profile.card_top_k, 3),
            chunking_profile=chunking_profile,
        )
        structured = [mark_candidate_source(candidate, structured_candidate_source(candidate)) for candidate in structured]
        direct_scan = retrieve_table_list_cargo_capacity_supplement_candidates(
            conn,
            announcement_id,
            field_or_topic=field,
            top_k=max(profile.max_card_chunks_to_llm, profile.card_top_k, 3),
            chunking_profile=chunking_profile,
        )
        direct_scan = [mark_candidate_source(candidate, "table_list_direct_scan") for candidate in direct_scan]
        output[field] = merge_card_supplement_candidates(
            base,
            [*structured, *direct_scan],
            max_candidates=max(profile.max_card_chunks_to_llm, profile.card_top_k),
        )
    return output


def merge_card_supplement_candidates(
    base: list[RetrievalCandidate],
    supplements: list[RetrievalCandidate],
    *,
    max_candidates: int,
) -> list[RetrievalCandidate]:
    limit = max(1, int(max_candidates))
    by_source: dict[str, RetrievalCandidate] = {}
    for rank, candidate in enumerate(base, start=1):
        candidate.score_details = dict(candidate.score_details)
        candidate.score_details.setdefault("pre_merge_rank", float(rank))
        by_source[candidate.source_id] = candidate
    for rank, candidate in enumerate(supplements, start=1):
        candidate.score_details = dict(candidate.score_details)
        candidate.score_details.setdefault("supplement_rank", float(rank))
        existing = by_source.get(candidate.source_id)
        if existing is None:
            by_source[candidate.source_id] = candidate
            continue
        by_source[candidate.source_id] = merge_same_source_candidate(existing, candidate)

    base_ids = [candidate.source_id for candidate in base]
    supplement_ids = [candidate.source_id for candidate in supplements if candidate.source_id not in set(base_ids)]
    ordered_ids: list[str] = []
    ordered_ids.extend(base_ids[:limit])
    if supplements:
        # Reserve at least one LLM slot for a structured supplement when normal
        # retrieval did not already include it.
        reserve = min(2 if limit >= 4 else 1, limit)
        for source_id in supplement_ids[:reserve]:
            if source_id not in ordered_ids:
                if len(ordered_ids) >= limit:
                    ordered_ids.pop()
                ordered_ids.append(source_id)
    for source_id in sorted(
        by_source,
        key=lambda sid: (by_source[sid].score, -by_source[sid].chunk_index),
        reverse=True,
    ):
        if source_id not in ordered_ids and len(ordered_ids) < limit:
            ordered_ids.append(source_id)
    return [by_source[source_id] for source_id in ordered_ids if source_id in by_source]


def merge_same_source_candidate(base: RetrievalCandidate, supplement: RetrievalCandidate) -> RetrievalCandidate:
    details = dict(base.score_details)
    details["candidate_source"] = merge_candidate_source_labels(
        str(details.get("candidate_source") or "primary_retrieval"),
        str(supplement.score_details.get("candidate_source") or structured_candidate_source(supplement)),
    )
    for key, value in supplement.score_details.items():
        details.setdefault(f"supplement_{key}", value)
    context_ids = dedupe_preserve_order([*(base.context_source_ids or [base.source_id]), *(supplement.context_source_ids or [supplement.source_id])])
    if supplement.score > base.score or len(supplement.text or "") > len(base.text or ""):
        base.text = supplement.text
    base.score = max(base.score, supplement.score)
    base.context_source_ids = context_ids
    base.score_details = details
    return base


def mark_candidate_source(candidate: RetrievalCandidate, source: str) -> RetrievalCandidate:
    candidate.score_details = dict(candidate.score_details)
    candidate.score_details.setdefault("candidate_source", source)
    return candidate


def structured_candidate_source(candidate: RetrievalCandidate) -> str:
    if candidate.table_role in {"table_fact_extractable", "table_as_evidence"} or candidate.chunk_kind == "table":
        return "table_list_supplement"
    return "cargo_capacity_block"


def merge_candidate_source_labels(*labels: str) -> str:
    return "+".join(dedupe_preserve_order(label for label in labels if label))


def dedupe_preserve_order(values) -> list[Any]:
    output: list[Any] = []
    seen: set[str] = set()
    for value in values:
        key = str(value)
        if key in seen:
            continue
        seen.add(key)
        output.append(value)
    return output


def score_structured_cargo_capacity_row(row: sqlite3.Row, field_or_topic: str) -> tuple[float, dict[str, float]]:
    text = str(row_get(row, "text") or "")
    section_path = str(row_get(row, "section_path") or "")
    chunk_kind = str(row_get(row, "chunk_kind") or "")
    table_role = str(row_get(row, "table_role") or "")
    flags = parse_text_quality_flags(row_get(row, "text_quality_flags_json"))
    combined = normalize_for_match(f"{section_path}\n{text}")
    if not combined:
        return 0.0, {}
    if row_get(row, "document_role_rank") == "exclude_from_primary_profile":
        return 0.0, {}
    if table_role == "table_noise" or row_get(row, "retrieval_scope") == "noise_or_low_value":
        return 0.0, {}

    cargo_hits = count_markers(combined, STRUCTURED_CARGO_MARKERS)
    capacity_hits = count_markers(combined, STRUCTURED_CAPACITY_MARKERS)
    unit_hits = len(STRUCTURED_UNIT_RE.findall(combined))
    list_hits = count_markers(combined, STRUCTURED_LIST_MARKERS)
    number_hits = len(re.findall(r"\d+(?:[\s\u00a0]\d{3})*(?:[,.]\d+)?", combined))

    if field_or_topic == "cargo_type":
        if cargo_hits <= 0 and not any(marker in combined for marker in ("номенклатура груз", "перечень груз")):
            return 0.0, {}
    elif field_or_topic == "total_capacity":
        if capacity_hits <= 0 or unit_hits <= 0:
            return 0.0, {}
        if structured_total_capacity_is_local_component(combined):
            return 0.0, {}
    elif field_or_topic == "cargo_capacities":
        if cargo_hits <= 0 or unit_hits <= 0:
            return 0.0, {}
        if list_hits <= 0 and not (number_hits >= 2 and cargo_hits >= 2):
            return 0.0, {}

    noise_hits = count_markers(combined, STRUCTURED_NOISE_MARKERS)
    score = 0.0
    score += min(cargo_hits, 5) * 0.35
    score += min(capacity_hits, 5) * 0.35
    score += min(unit_hits, 5) * 0.45
    score += min(list_hits, 5) * 0.35
    score += min(number_hits, 8) * 0.08
    if chunk_kind == "table":
        score += 0.7
    if "broken_table" in flags or "table_like" in flags:
        score += 0.35
    if table_role == "table_fact_extractable":
        score += 0.75
    if row_get(row, "document_role_rank") == "primary":
        score += 0.25
    if row_get(row, "document_type") in {"pz", "pzu", "tx", "ovos"}:
        score += 0.2
    if any(marker in combined for marker in ("основные проектные решения", "описание планируемой", "производственная программа")):
        score += 0.45
    if field_or_topic == "total_capacity" and structured_total_capacity_has_project_total_marker(combined):
        score += 0.65
    score -= min(noise_hits, 6) * 0.45
    if field_or_topic == "total_capacity" and any(marker in combined for marker in ("в том числе", "из них", "по видам груз")):
        score -= 0.25
    if score < 1.2:
        return 0.0, {}
    return round(score, 6), {
        "query_id": "structured_cargo_capacity",
        "query_text": "structured cargo/capacity table/list supplement",
        "vector_score": 0.0,
        "vector_distance": 0.0,
        "vector_certainty": 0.0,
        "rerank_score": round(score, 6),
        "final_score": round(score, 6),
        "structured_cargo_hits": float(cargo_hits),
        "structured_capacity_hits": float(capacity_hits),
        "structured_unit_hits": float(unit_hits),
        "structured_list_hits": float(list_hits),
        "structured_number_hits": float(number_hits),
        "structured_noise_hits": float(noise_hits),
    }


def row_allowed_in_direct_cargo_capacity_scan(row: sqlite3.Row) -> bool:
    table_role = str(row_get(row, "table_role") or "").strip()
    scope = str(row_get(row, "retrieval_scope") or "").strip()
    tier = str(row_get(row, "indexing_tier") or "").strip()
    if table_role == "table_noise" or scope == "noise_or_low_value" or tier == "noise_or_low_value":
        return False
    if scope == "deep_fallback" or tier == "deep_fallback":
        return False
    return True


def score_table_list_cargo_capacity_candidate(row: sqlite3.Row, field_or_topic: str) -> tuple[float, dict[str, float]]:
    text = str(row_get(row, "text") or "")
    section_path = str(row_get(row, "section_path") or "")
    chunk_kind = str(row_get(row, "chunk_kind") or "")
    table_role = str(row_get(row, "table_role") or "")
    flags = parse_text_quality_flags(row_get(row, "text_quality_flags_json"))
    combined = normalize_for_match(f"{section_path}\n{text}")
    if not combined:
        return 0.0, {}

    cargo_hits = count_markers(combined, STRUCTURED_CARGO_MARKERS)
    capacity_hits = count_markers(combined, STRUCTURED_CAPACITY_MARKERS)
    unit_hits = len(STRUCTURED_UNIT_RE.findall(combined))
    list_hits = count_markers(combined, STRUCTURED_LIST_MARKERS)
    noise_hits = count_markers(combined, STRUCTURED_NOISE_MARKERS)
    number_hits = len(re.findall(r"\d+(?:[\s\u00a0]\d{3})*(?:[,.]\d+)?", combined))
    row_pattern_hits = count_cargo_capacity_row_patterns(combined)
    operation_hits = count_markers(combined, CARGO_OPERATION_MARKERS)
    has_table_signal = (
        chunk_kind == "table"
        or table_role in {"table_fact_extractable", "table_as_evidence"}
        or "broken_table" in flags
        or "table_like" in flags
        or list_hits >= 2
        or row_pattern_hits >= 2
        or operation_hits >= 2
    )

    if field_or_topic == "cargo_type":
        if cargo_hits <= 0:
            return 0.0, {}
        if not has_table_signal and not any(marker in combined for marker in ("номенклатура груз", "перечень груз", "виды груз")):
            return 0.0, {}
    elif field_or_topic == "total_capacity":
        if capacity_hits <= 0 or unit_hits <= 0 or number_hits <= 0:
            return 0.0, {}
        if structured_total_capacity_is_local_component(combined):
            return 0.0, {}
    elif field_or_topic == "cargo_capacities":
        if cargo_hits <= 0 or unit_hits <= 0 or number_hits <= 0:
            return 0.0, {}
        if not has_table_signal and row_pattern_hits <= 0:
            return 0.0, {}
    else:
        return 0.0, {}

    score = 1.0
    score += min(cargo_hits, 6) * 0.28
    score += min(capacity_hits, 5) * 0.25
    score += min(unit_hits, 6) * 0.45
    score += min(list_hits, 6) * 0.25
    score += min(number_hits, 10) * 0.06
    score += min(row_pattern_hits, 5) * 0.55
    score += min(operation_hits, 5) * 0.45
    if chunk_kind == "table":
        score += 0.8
    if table_role == "table_fact_extractable":
        score += 0.9
    elif table_role == "table_as_evidence":
        score += 0.35
    if "broken_table" in flags or "table_like" in flags:
        score += 0.4
    if row_get(row, "document_role_rank") == "primary":
        score += 0.25
    if row_get(row, "document_type") in {"pz", "pzu", "tx", "ovos"}:
        score += 0.2
    if field_or_topic == "total_capacity" and structured_total_capacity_has_project_total_marker(combined):
        score += 0.75
    if noise_hits:
        score -= min(noise_hits, 6) * 0.5
    if score < 1.5:
        return 0.0, {}
    return round(score, 6), {
        "query_id": "table_list_direct_scan",
        "query_text": "direct SourceChunk table/list cargo/capacity supplement",
        "vector_score": 0.0,
        "vector_distance": 0.0,
        "vector_certainty": 0.0,
        "rerank_score": round(score, 6),
        "final_score": round(score, 6),
        "direct_cargo_hits": float(cargo_hits),
        "direct_capacity_hits": float(capacity_hits),
        "direct_unit_hits": float(unit_hits),
        "direct_list_hits": float(list_hits),
        "direct_number_hits": float(number_hits),
        "direct_row_pattern_hits": float(row_pattern_hits),
        "direct_operation_hits": float(operation_hits),
        "direct_noise_hits": float(noise_hits),
    }


CARGO_OPERATION_MARKERS = (
    "основным видом деятельности",
    "видом деятельности",
    "прием",
    "приём",
    "подработка",
    "хранение",
    "отгрузка",
    "перевалка",
    "разгрузка",
    "погрузка",
    "доставляется",
    "подача на водный транспорт",
    "подача на морской транспорт",
    "номенклатуру грузов",
    "характеристика перегружаемых грузов",
)


def count_cargo_capacity_row_patterns(text: str) -> int:
    row_re = re.compile(
        r"(?:груз|зерн\w*|масличн\w*|подсолнеч\w*|нефтепродукт\w*|удобрен\w*|контейнер\w*|teu|дфэ|угол\w*|цемент\w*|лес\w*|руда|клинкер|сера)"
        r"[^.;:\n]{0,80}?"
        r"\d+(?:[\s\u00a0]\d{3})*(?:[,.]\d+)?"
        r"[^.;:\n]{0,40}?"
        r"(?:т\.?/?год|тонн(?:а|ы|н)?\s+в\s+год|тыс\.?\s*(?:т|тонн(?:а|ы|н)?)|тысяч\s+тонн|млн\.?\s*(?:т|тонн(?:а|ы|н)?)|teu|дфэ|контейнер(?:ов)?)",
        flags=re.IGNORECASE,
    )
    return len(row_re.findall(text or ""))


def structured_total_capacity_has_project_total_marker(text: str) -> bool:
    markers = (
        "общий годовой грузооборот",
        "общий расчетный грузооборот",
        "общий грузооборот",
        "общая проектная мощность",
        "суммарный грузооборот",
        "проектная мощность объекта",
        "проектная мощность комплекса",
        "грузооборот объекта",
        "грузооборот комплекса",
        "грузооборот терминала",
        "плановый годовой грузооборот",
        "планируемый годовой грузооборот",
        "планируемый годовой объем",
        "объем производимой продукции",
        "объём производимой продукции",
        "с учетом реализации проекта",
        "с учётом реализации проекта",
    )
    return any(marker in text for marker in markers)


def structured_total_capacity_is_local_component(text: str) -> bool:
    local_markers = (
        "на один причал",
        "на 1 причал",
        "одного причала",
        "по одному причалу",
        "для одного причала",
        "на одну линию",
        "одной линии",
        "производительность линии",
        "производительность линий",
        "производительность судопогруз",
        "пропускная способность причального фронта",
        "пропускная способность причала",
        "пропускная способность грузового фронта",
    )
    overrides = (
        "общий",
        "общая",
        "всего",
        "итого",
        "суммарн",
        "объекта",
        "комплекса",
        "терминала",
        "с учетом реализации проекта",
        "с учётом реализации проекта",
    )
    return any(marker in text for marker in local_markers) and not any(marker in text for marker in overrides)


def build_structured_cargo_capacity_candidate(
    conn: sqlite3.Connection,
    row: sqlite3.Row,
    *,
    field_or_topic: str,
    score: float,
    details: dict[str, float],
    chunking_profile: str | None,
) -> RetrievalCandidate:
    neighbor_rows = load_neighbor_rows(
        conn,
        document_text_id=int(row_get(row, "document_text_id") or 0),
        chunk_index=int(row_get(row, "chunk_index") or 0),
        chunking_profile=chunking_profile or row_get(row, "chunking_profile"),
        before=1,
        after=2,
    )
    selected_rows: list[sqlite3.Row] = []
    total_chars = 0
    for neighbor in neighbor_rows:
        if not row_allowed_in_structured_window(neighbor, row):
            continue
        text = str(row_get(neighbor, "text") or "")
        if selected_rows and total_chars + len(text) > 4500:
            break
        selected_rows.append(neighbor)
        total_chars += len(text)
    if not selected_rows:
        selected_rows = [row]
    context_ids = [str(row_get(item, "source_id") or "") for item in selected_rows if row_get(item, "source_id")]
    window_text = "\n\n".join(
        f"[{row_get(item, 'source_id')}]\n{row_get(item, 'text') or ''}"
        for item in selected_rows
    )
    candidate = candidate_from_row(row, field_or_topic, "card_field", score, details)
    candidate.text = window_text or candidate.text
    candidate.context_source_ids = context_ids or [candidate.source_id]
    candidate.score_details = dict(candidate.score_details)
    candidate.score_details["structured_window_size"] = float(len(candidate.context_source_ids or []))
    return candidate


def row_allowed_in_structured_window(row: sqlite3.Row, anchor: sqlite3.Row) -> bool:
    if int(row_get(row, "file_id") or 0) != int(row_get(anchor, "file_id") or 0):
        return False
    row_section = normalize_section_path(row_get(row, "section_path"))
    anchor_section = normalize_section_path(row_get(anchor, "section_path"))
    if anchor_section and row_section != anchor_section:
        return False
    if row_get(row, "table_role") == "table_noise":
        return False
    if row_get(row, "retrieval_scope") == "noise_or_low_value" or row_get(row, "indexing_tier") == "noise_or_low_value":
        return False
    return True


def parse_text_quality_flags(raw: Any) -> set[str]:
    if not raw:
        return set()
    try:
        parsed = json.loads(str(raw))
    except Exception:
        return set()
    if not isinstance(parsed, list):
        return set()
    return {str(item) for item in parsed}


def count_markers(text: str, markers: tuple[str, ...]) -> int:
    return sum(1 for marker in markers if marker in text)


STRUCTURED_CARGO_MARKERS = (
    "груз",
    "номенклатура",
    "зерн",
    "масличн",
    "подсолнеч",
    "нефтепродукт",
    "мазут",
    "топлив",
    "удобрен",
    "контейнер",
    "teu",
    "дфэ",
    "инертн",
    "металлопродукц",
    "железобетон",
    "песок",
    "гипс",
    "шлак",
    "уголь",
    "цемент",
    "лес",
    "пиломатериал",
    "вбр",
    "краб",
    "руда",
    "клинкер",
    "сера",
)

STRUCTURED_CAPACITY_MARKERS = (
    "мощност",
    "грузооборот",
    "производительност",
    "объем перевал",
    "объём перевал",
    "расчетный грузооборот",
    "планируемый грузооборот",
    "проектный грузооборот",
    "производственная программа",
)

STRUCTURED_LIST_MARKERS = (
    "в том числе",
    "в т.ч",
    "из них",
    "по видам груз",
    "перечень",
    "номенклатура",
    "производственная программа",
    "таблица",
    " - ",
    " – ",
    ";",
)

STRUCTURED_NOISE_MARKERS = (
    "выброс",
    "сброс",
    "отход",
    "загрязняющ",
    "источник воздействия",
    "компрессор",
    "насос",
    "кран",
    "квт",
    "мпа",
    "м3/мин",
    "строительные материалы",
)

STRUCTURED_UNIT_RE = re.compile(
    r"(?:т\.?/?год|тонн(?:а|ы|н)?\s+в\s+год|тыс\.?\s*(?:т|тонн(?:а|ы|н)?)|тысяч\s+тонн|млн\.?\s*(?:т|тонн(?:а|ы|н)?)|teu\s*/?\s*год|дфэ\s*/?\s*год|контейнер(?:ов)?\s+в\s+год)",
    flags=re.IGNORECASE,
)


def filter_rows_for_retrieval(
    rows: list[sqlite3.Row],
    *,
    retrieval_kind: str,
    field_or_topic: str,
    allow_deep_fallback: bool = False,
) -> list[sqlite3.Row]:
    """Apply strict scope filtering only when the chunk layer has scope metadata.

    Legacy local_v2 rows can have empty retrieval_scope/indexing_tier/table_role.
    Those rows keep the old behavior when they are the only available layer. Once
    a scoped controlled layer is present, unscoped rows are not mixed into the
    controlled candidate pool.
    """

    require_scope = any(row_has_retrieval_metadata(row) for row in rows)
    if not require_scope:
        return rows
    return [
        row
        for row in rows
        if retrieval_metadata_allowed(
            row_get(row, "retrieval_scope"),
            row_get(row, "indexing_tier"),
            row_get(row, "table_role"),
            retrieval_kind=retrieval_kind,
            field_or_topic=field_or_topic,
            require_scope=True,
            allow_deep_fallback=allow_deep_fallback,
        )
    ]


def row_has_retrieval_metadata(row: sqlite3.Row | dict[str, Any]) -> bool:
    return bool(
        str(row_get(row, "retrieval_scope") or "").strip()
        or str(row_get(row, "indexing_tier") or "").strip()
        or str(row_get(row, "table_role") or "").strip()
    )


def retrieval_candidate_allowed(
    candidate: RetrievalCandidate,
    *,
    retrieval_kind: str | None = None,
    field_or_topic: str | None = None,
    require_scope: bool = False,
    allow_deep_fallback: bool = False,
) -> bool:
    return retrieval_metadata_allowed(
        candidate.retrieval_scope,
        candidate.indexing_tier,
        candidate.table_role,
        retrieval_kind=retrieval_kind or candidate.retrieval_kind,
        field_or_topic=field_or_topic or candidate.field_or_topic,
        require_scope=require_scope,
        allow_deep_fallback=allow_deep_fallback,
    )


def retrieval_metadata_allowed(
    retrieval_scope: str | None,
    indexing_tier: str | None,
    table_role: str | None,
    *,
    retrieval_kind: str,
    field_or_topic: str,
    require_scope: bool = False,
    allow_deep_fallback: bool = False,
) -> bool:
    scope = str(retrieval_scope or indexing_tier or "").strip()
    tier = str(indexing_tier or "").strip()
    table = str(table_role or "").strip()
    if table == "table_noise" or scope == "noise_or_low_value" or tier == "noise_or_low_value":
        return False
    if not scope:
        if table in {"table_fact_extractable", "table_as_evidence"}:
            return True
        return not require_scope
    if scope == "deep_fallback":
        return bool(allow_deep_fallback)
    allowed_scopes = retrieval_allowed_scopes(retrieval_kind)
    if allowed_scopes:
        return scope in allowed_scopes
    return True


def retrieval_allowed_scopes(retrieval_kind: str) -> tuple[str, ...]:
    if retrieval_kind == "card_field":
        return ("card_core",)
    if retrieval_kind == "answer_topic":
        return ("answer_core", "card_core")
    return ()


def row_get(row: sqlite3.Row | dict[str, Any], key: str, default: Any = None) -> Any:
    if isinstance(row, dict):
        return row.get(key, default)
    try:
        if key in row.keys():
            return row[key]
    except Exception:
        return default
    return default


def score_source_chunk(
    row: sqlite3.Row,
    spec: dict[str, Any],
    *,
    field_or_topic: str,
) -> tuple[float, dict[str, float]]:
    text = row["text"] or ""
    section_path = row["section_path"] or ""
    lower_text = normalize_for_match(text)
    lower_section = normalize_for_match(section_path)
    combined = f"{lower_section}\n{lower_text}"

    lexical_score = score_lexical(combined, spec.get("terms", []))
    topic_boost = 0.0
    if row["topic_hint"] and row["topic_hint"] in set(spec.get("topic_hints", set())):
        topic_boost = 0.55

    section_boost = score_section_boost(lower_section, spec.get("terms", []))
    role_boost = score_role(row["document_role_rank"])
    document_type_boost = score_document_type(row["document_type"], spec.get("preferred_doc_types", set()))
    document_set_boost = score_document_set(row["document_set_type"])
    chunk_kind_boost = score_chunk_kind(row["chunk_kind"], field_or_topic)
    retrieval_scope_boost, retrieval_scope_penalty = score_retrieval_scope(
        row["retrieval_scope"] if "retrieval_scope" in row.keys() else None,
        row["indexing_tier"] if "indexing_tier" in row.keys() else None,
        row["table_role"] if "table_role" in row.keys() else None,
        field_or_topic=field_or_topic,
        retrieval_kind="card_field" if field_or_topic in CARD_FIELDS else "answer_topic",
    )
    file_name_penalty = score_file_name_penalty(row["file_name"], field_or_topic)
    quality_penalty = score_quality_penalty(row["text_quality_flags_json"], row["chunk_kind"], text)
    target_boost = score_target_boost(field_or_topic, combined)
    target_penalty = score_target_penalty(field_or_topic, combined)
    if field_or_topic in ANSWER_TOPICS and lexical_score <= 0 and topic_boost <= 0 and section_boost <= 0:
        target_penalty += 0.75

    score = (
        lexical_score
        + topic_boost
        + section_boost
        + role_boost
        + document_type_boost
        + document_set_boost
        + chunk_kind_boost
        + retrieval_scope_boost
        + target_boost
        - file_name_penalty
        - quality_penalty
        - retrieval_scope_penalty
        - target_penalty
    )
    details = {
        "lexical_score": round(lexical_score, 4),
        "topic_hint_boost": round(topic_boost, 4),
        "section_path_boost": round(section_boost, 4),
        "document_role_boost": round(role_boost, 4),
        "document_type_boost": round(document_type_boost, 4),
        "document_set_boost": round(document_set_boost, 4),
        "chunk_kind_boost": round(chunk_kind_boost, 4),
        "retrieval_scope_boost": round(retrieval_scope_boost, 4),
        "target_boost": round(target_boost, 4),
        "file_name_penalty": round(file_name_penalty, 4),
        "quality_penalty": round(quality_penalty, 4),
        "retrieval_scope_penalty": round(retrieval_scope_penalty, 4),
        "target_penalty": round(target_penalty, 4),
    }
    return round(score, 4), details


def score_target_boost(field_or_topic: str, normalized_text: str) -> float:
    if field_or_topic == "project_name":
        project_title_markers = (
            "наименование планируемой",
            "наименование намечаемой",
            "наименование объекта",
            "экологическое обоснование хозяйственной деятельности",
            "проектная документация",
            "том 1",
            "состав документации",
        )
        if any(marker in normalized_text for marker in project_title_markers):
            return 1.35
    if field_or_topic == "customer":
        strong_customer_markers = (
            "заказчик:",
            "заказчик –",
            "заказчик -",
            "сведения о заказчике",
            "технический заказчик",
            "застройщик:",
            "инициатор деятельности",
        )
        if any(marker in normalized_text for marker in strong_customer_markers):
            return 0.9
        if "заказчик" in normalized_text and any(marker in normalized_text for marker in ("ооо", "ао ", "пао", "фгуп", "общество")):
            return 0.45
    if field_or_topic == "port":
        project_port_markers = (
            "район проектирования расположен в акватории морского порта",
            "расположен в акватории морского порта",
            "в границах морского порта",
            "акватории морских портов",
            "акватория морского порта",
        )
        if any(marker in normalized_text for marker in project_port_markers):
            return 0.95
    if field_or_topic == "object_location":
        strong_location_markers = (
            "район проектирования расположен",
            "участок проектирования расположен",
            "площадка строительства расположена",
            "проектируемый объект расположен",
            "объект расположен",
            "расположен в акватории морского порта",
            "акватория объекта",
            "место реализации планируемой",
            "место размещения объекта",
        )
        if any(marker in normalized_text for marker in strong_location_markers):
            return 1.0
    if field_or_topic == "object_type":
        service_markers = (
            "бункеровк",
            "снабжение судов",
            "судовое топливо",
            "судовых отходов",
            "перегрузке нефтепродуктов",
            "борт-борт",
            "борт в борт",
            "танкер-челнок",
        )
        if any(marker in normalized_text for marker in service_markers):
            return 0.95
        object_section_markers = (
            "описание объекта",
            "характеристика объекта",
            "характеристика проектируемого объекта",
            "краткие сведения об объекте",
            "сведения об объекте",
            "состав объекта",
            "состав проекта",
            "проектируемые сооружения",
            "проектируемые объекты",
            "назначение объекта",
            "причальное сооружение",
            "перегрузочный комплекс",
            "логистический комплекс",
            "терминал предназначен",
            "перегрузочный комплекс предназначен",
            "логистический комплекс предназначен",
        )
        if any(marker in normalized_text for marker in object_section_markers):
            return 1.0
    if field_or_topic == "work_type":
        if any(marker in normalized_text for marker in ("обоснование хозяйственной деятельности", "текущая хозяйственная деятельность", "ларн", "пларн", "млрн")):
            return 0.8
        strong_work_type_markers = (
            "вид строительства",
            "наименование объекта: реконструкция",
            "намечаемая деятельность – это строительство",
            "намечаемая деятельность - это строительство",
            "намечаемая деятельность это строительство",
            "проектом предусмотрена реконструкция",
            "проектом предусматривается реконструкция",
            "проектом предусмотрено строительство",
            "проектом предусматривается строительство",
            "техническое перевооружение",
            "увеличение мощности",
            "расширение мощности",
            "реконструкция причала",
            "реконструкция терминала",
            "строительство объекта",
            "строительство комплекса",
            "строительство логистического комплекса",
            "строительство перегрузочного комплекса",
            "строительство терминала",
            "строительство причала",
            "строительство проектируемого объекта",
            "строительство логистического комплекса",
            "строительство терминала",
            "строительство причала",
        )
        if any(marker in normalized_text for marker in strong_work_type_markers):
            return 0.8
        generic_work_context = (
            "при строительстве и эксплуатации",
            "стадии строительства",
            "на стадии строительства",
            "период строительства",
            "строительных работ",
            "требуемым при строительстве",
            "материалов на стадии строительства",
        )
        if any(marker in normalized_text for marker in ("реконструкция", "строительство", "техническое перевооружение", "увеличение мощности", "расширение мощности")) and not any(
            marker in normalized_text for marker in generic_work_context
        ):
            return 0.45
    if field_or_topic == "cargo_type":
        explicit_cargo_list_markers = (
            "принимаемые грузы",
            "хранимые грузы",
            "отгружаемые грузы",
            "перегружаемые грузы",
            "переваливаемые грузы",
            "виды перерабатываемых грузов",
            "виды перегружаемых грузов",
        )
        if any(marker in normalized_text for marker in explicit_cargo_list_markers):
            return 1.75
        priority_cargo_section_markers = (
            "основные проектные решения",
            "описание планируемой хозяйственной деятельности",
            "описание технических решений",
            "производственная программа",
            "технология перегрузки",
            "номенклатура перегружаемых грузов",
            "номенклатура грузов",
            "виды грузов",
            "перечень грузов",
            "принимаемые грузы",
            "хранимые грузы",
            "отгружаемые грузы",
            "перегружаемые грузы",
            "переваливаемые грузы",
        )
        if any(marker in normalized_text for marker in priority_cargo_section_markers):
            return 1.15
        strong_cargo_markers = (
            "номенклатуру грузов",
            "номенклатура грузов",
            "основным видом транспорта",
            "грузы доставляются",
            "виды перерабатываемых грузов",
            "виды перегружаемых грузов",
            "прием хранение",
            "прием, хранение",
            "перегрузка",
            "перевалка",
            "отгрузка",
        )
        if any(marker in normalized_text for marker in strong_cargo_markers):
            return 0.8
    if field_or_topic == "cargo_capacities":
        cargo_capacity_markers = (
            "в том числе",
            "из них",
            "по видам грузов",
            "по видам груза",
            "грузооборот по",
            "номенклатура грузов",
            "номенклатура перегружаемых грузов",
            "грузооборот, тонн/год",
            "грузооборот тонн/год",
            "производственная программа",
        )
        if any(marker in normalized_text for marker in cargo_capacity_markers):
            return 1.55
    if field_or_topic in {"total_capacity", "cargo_capacities"}:
        if field_or_topic == "total_capacity":
            project_total_markers = (
                "общая проектная мощность",
                "общая мощность объекта",
                "общая мощность комплекса",
                "суммарная мощность",
                "суммарный грузооборот",
                "общий грузооборот",
                "общий годовой грузооборот",
                "общий расчетный грузооборот",
                "общий объём перевалки",
                "общий объем перевалки",
                "итого грузооборот",
                "всего грузооборот",
                "проектная мощность объекта",
                "проектная мощность комплекса",
                "производительность комплекса",
                "грузооборот объекта",
                "грузооборот комплекса",
                "грузооборот терминала",
                "плановый годовой грузооборот",
                "плановый грузооборот",
                "планируемый годовой объем",
                "объем производимой продукции",
                "объём производимой продукции",
            )
            local_component_markers = (
                "на один причал",
                "на 1 причал",
                "одного причала",
                "по одному причалу",
                "для одного причала",
                "на одну линию",
                "одной линии",
                "производительность линии",
                "производительность линий",
                "производительность судопогруз",
                "пропускная способность причального фронта",
                "пропускная способность причала",
                "пропускная способность грузового фронта",
            )
            if any(marker in normalized_text for marker in project_total_markers) and not any(
                marker in normalized_text for marker in local_component_markers
            ):
                return 1.75
        strongest_capacity_markers = (
            "общий годовой грузооборот",
            "общий расчетный грузооборот",
            "расчетный грузооборот",
            "проектный грузооборот",
            "планируемый грузооборот",
            "плановый грузооборот",
            "плановый годовой грузооборот",
            "годовой грузооборот",
            "планируемый годовой грузооборот",
            "грузооборот, тонн/год",
            "грузооборот тонн/год",
            "данные о проектной мощности",
            "проектная мощность комплекса",
            "производительность комплекса",
            "производственная программа",
            "основные проектные решения",
            "с учетом реализации проекта",
        )
        if any(marker in normalized_text for marker in strongest_capacity_markers):
            return 1.45
        annual_capacity_markers = (
            "проектная мощность",
            "грузооборот",
            "данные о проектной мощности",
            "мощность объекта",
            "планируемый годовой объем",
            "годовой объем отгружаемого",
            "годовом объеме",
            "годовой объем",
            "teu/год",
            "teu в год",
            "дфэ/год",
            "дфэ в год",
            "контейнеров в год",
            "млн тонн в год",
            "млн т/год",
            "млн. тонн в год",
            "млн. т/год",
            "тыс. тонн в год",
            "тыс. т/год",
            "тонн в год",
            "тонн/год",
            "тыс. тонн/год",
            "тыс. т./год",
            "т/год",
            "teu",
            "дфэ",
        )
        if any(marker in normalized_text for marker in annual_capacity_markers):
            return 1.0
    return 0.0


def score_lexical(text: str, terms: list[str]) -> float:
    if not text:
        return 0.0
    score = 0.0
    text_tokens = set(tokenize(text))
    for term in terms:
        term_low = normalize_for_match(term)
        if not term_low:
            continue
        if term_low in text:
            score += 0.35 + min(0.25, len(term_low) / 80)
            continue
        term_tokens = set(tokenize(term_low))
        if not term_tokens:
            continue
        overlap = len(term_tokens & text_tokens)
        if overlap:
            score += min(0.25, overlap / max(2, len(term_tokens)) * 0.25)
    return min(2.2, score)


def score_section_boost(section_path: str, terms: list[str]) -> float:
    if not section_path:
        return 0.0
    hits = 0
    for term in terms:
        if normalize_for_match(term) in section_path:
            hits += 1
    return min(0.45, hits * 0.18)


def score_role(value: str | None) -> float:
    if value == "primary":
        return 0.35
    if value == "secondary":
        return 0.12
    if value == "exclude_from_primary_profile":
        return -2.0
    return 0.0


def score_document_type(value: str | None, preferred: set[str]) -> float:
    if not value:
        return 0.0
    if value in preferred:
        return 0.22
    if value in {"plrn", "larn", "mlrn"}:
        return -0.25
    if value in {"appendix", "notice"}:
        return -0.12
    return 0.0


def score_document_set(value: str | None) -> float:
    if value == "project_documentation":
        return 0.15
    if value == "business_justification":
        return 0.1
    if value == "environmental_justification":
        return 0.03
    if value == "plarn_larn":
        return -0.2
    return 0.0


def score_retrieval_scope(
    retrieval_scope: str | None,
    indexing_tier: str | None,
    table_role: str | None,
    *,
    field_or_topic: str,
    retrieval_kind: str,
) -> tuple[float, float]:
    scope = (retrieval_scope or indexing_tier or "").strip()
    boost = 0.0
    penalty = 0.0
    if not scope:
        return boost, penalty
    if scope == "noise_or_low_value":
        return boost, 2.4
    if scope == "deep_fallback":
        penalty += 0.45
    if retrieval_kind == "card_field":
        if scope == "card_core":
            boost += 0.9
        elif scope == "answer_core":
            penalty += 0.25
    elif retrieval_kind == "answer_topic":
        if scope == "answer_core":
            boost += 0.75
        elif scope == "card_core":
            boost += 0.15
    if table_role == "table_fact_extractable" and field_or_topic in {"total_capacity", "cargo_capacities", "cargo_type"}:
        boost += 0.45
    if table_role == "table_as_evidence" and field_or_topic in {
        "berths",
        "warehouses",
        "rail",
        "conveyor",
        "equipment",
        "vessels",
        "technology",
        "project_composition",
    }:
        boost += 0.3
    if table_role == "table_noise":
        penalty += 1.5
    return boost, penalty


def score_file_name_penalty(value: str | None, field_or_topic: str) -> float:
    file_name = normalize_for_match(value or "")
    emergency_doc_markers = (
        "пларн",
        "ларн",
        "млрн",
        "млнр",
        "ликвидац",
        "разливов нефти",
    )
    if not any(marker in file_name for marker in emergency_doc_markers):
        return 0.0
    if field_or_topic in {"service_activity", "environmental_context"}:
        return 0.35
    return 1.2


def score_chunk_kind(value: str | None, field_or_topic: str) -> float:
    if value == "toc" and field_or_topic == "project_name":
        return -0.1
    if value == "toc":
        return -0.8
    if value == "title_page" and field_or_topic in {"project_name", "customer"}:
        return 0.25
    if value == "title_page" and field_or_topic == "object_type":
        return -0.85
    if value == "title_page" and field_or_topic == "work_type":
        return -0.65
    if value == "title_page" and field_or_topic in {"cargo_type", "total_capacity", "cargo_capacities"}:
        return -0.45
    if value == "table" and field_or_topic in {"total_capacity", "cargo_capacities", "cargo_type"}:
        return 0.18
    if value == "table" and field_or_topic in {"berths", "warehouses", "rail", "conveyor", "equipment", "vessels"}:
        return 0.1
    return 0.0


def score_quality_penalty(flags_json: str | None, chunk_kind: str | None, text: str) -> float:
    flags = parse_flags(flags_json)
    penalty = 0.0
    if "toc_like" in flags or chunk_kind == "toc":
        penalty += 0.65
    if "possible_mojibake" in flags:
        penalty += 0.08
    if "short_chunk" in flags and len(text) < 140:
        penalty += 0.08
    if looks_like_numeric_drawing_noise(text):
        penalty += 1.25
    if looks_like_plan_label_noise(text):
        penalty += 1.1
    if looks_like_stamp_residue(text):
        penalty += 0.35
    return penalty


def score_target_penalty(field_or_topic: str, normalized_text: str) -> float:
    if field_or_topic == "project_name":
        if normalized_text.startswith(("сведения о заказчике", "сведения об исполнителе")):
            return 1.35
        project_name_noise = (
            "сведения о заказчике",
            "сведения об исполнителе",
            "должность и фио руководителя",
            "юридический адрес",
            "почтовый адрес",
            "инн",
            "огрн",
        )
        title_markers = (
            "экологическое обоснование хозяйственной деятельности",
            "проектная документация",
            "наименование планируемой",
            "наименование намечаемой",
        )
        if any(marker in normalized_text for marker in project_name_noise) and not any(
            marker in normalized_text for marker in title_markers
        ):
            return 1.25
    if field_or_topic == "customer":
        designer_markers = (
            "проектно-изыскательск",
            "научно-исследовательск",
            "генеральный проектировщик",
            "проектировщик",
            "разработчик материалов овос",
        )
        strong_customer_markers = (
            "заказчик –",
            "заказчик:",
            "заказчик наименование предприятия",
            "заказчик заказчик",
        )
        legal_requirement_markers = (
            "сведения о заказчике с указанием",
            "должны содержать сведения о заказчике",
            "с указанием наименования юридического лица",
            "адреса в пределах места нахождения юридического лица",
            "фамилии, имени, отчества",
            "при наличии), факса",
        )
        if any(marker in normalized_text for marker in legal_requirement_markers):
            return 1.45
        if any(marker in normalized_text for marker in designer_markers) and not any(
            marker in normalized_text for marker in strong_customer_markers
        ):
            return 0.75
    if field_or_topic in {"object_type", "work_type"}:
        title_or_designer_markers = (
            "титульный лист",
            "проектно-изыскательск",
            "научно-исследовательск",
            "член сро",
            "главный инженер проекта",
            "утверждаю",
            "исполнитель проекта",
            "состав проекта № тома",
            "состав проекта no тома",
            "состав проекта n тома",
            "обозначение наименование шифр",
        )
        strong_object_or_work_markers = (
            "описание объекта",
            "характеристика объекта",
            "характеристика проектируемого объекта",
            "краткие сведения об объекте",
            "сведения об объекте",
            "состав объекта",
            "проектируемые сооружения",
            "проектируемые объекты",
            "основные проектные решения",
            "технологические решения",
            "причальное сооружение",
            "перегрузочный комплекс",
            "логистический комплекс",
            "терминал предназначен",
            "перегрузочный комплекс предназначен",
            "логистический комплекс предназначен",
            "вид строительства",
            "новое строительство",
            "строительство объекта",
            "строительство комплекса",
            "строительство логистического комплекса",
            "строительство перегрузочного комплекса",
            "строительство терминала",
            "строительство причала",
            "строительство проектируемого объекта",
            "реконструкция предусматривает",
            "проектом предусматривается реконструкция",
            "строительство предусматривает",
            "проектом предусматривается строительство",
        )
        if any(marker in normalized_text for marker in title_or_designer_markers) and not any(
            marker in normalized_text for marker in strong_object_or_work_markers
        ):
            return 1.35
        if field_or_topic == "object_type":
            navigation_object_noise = (
                "система управления движением судов",
                "скорость, угол подхода судов",
                "число и мощность буксиров",
                "судов к причалам",
                "правила плавания",
                "движение судов",
                "ледовый период",
                "судс",
            )
            strong_object_markers = (
                "описание объекта",
                "характеристика объекта",
                "краткие сведения об объекте",
                "сведения об объекте",
                "проектируемые сооружения",
                "проектируемые объекты",
                "причальное сооружение",
            "перегрузочный комплекс",
            "логистический комплекс",
            "назначение – перевалка",
            "назначение - перевалка",
            "терминал предназначен",
            "перегрузочный комплекс предназначен",
            "логистический комплекс предназначен",
            )
            if any(marker in normalized_text for marker in navigation_object_noise) and not any(
                marker in normalized_text for marker in strong_object_markers
            ):
                return 1.1
        if field_or_topic == "work_type":
            generic_construction_context = (
                "при строительстве и эксплуатации",
                "стадии строительства",
                "на стадии строительства",
                "период строительства",
                "строительных работ",
                "требуемым при строительстве",
                "материалов на стадии строительства",
                "строительной техники",
                "строительных материалов",
            )
            strong_work_markers = (
                "вид строительства",
                "наименование объекта: реконструкция",
                "намечаемая деятельность – это строительство",
                "намечаемая деятельность - это строительство",
                "проектом предусмотрена реконструкция",
                "проектом предусматривается реконструкция",
                "проектом предусмотрено строительство",
                "проектом предусматривается строительство",
                "строительство объекта",
                "строительство комплекса",
                "строительство логистического комплекса",
                "строительство перегрузочного комплекса",
                "строительство терминала",
                "строительство причала",
                "строительство проектируемого объекта",
                "техническое перевооружение",
                "увеличение мощности",
                "расширение мощности",
            )
            if any(marker in normalized_text for marker in generic_construction_context) and not any(
                marker in normalized_text for marker in strong_work_markers
            ):
                return 0.95
    if field_or_topic in {"total_capacity", "cargo_capacities"}:
        penalty = 0.0
        if field_or_topic == "total_capacity":
            local_component_capacity_markers = (
                "на один причал",
                "на 1 причал",
                "одного причала",
                "по одному причалу",
                "для одного причала",
                "на одну линию",
                "одной линии",
                "на одну технологическую линию",
                "одной технологической линии",
                "производительность линии",
                "производительность линий",
                "производительность судопогруз",
                "производительность конвейер",
                "производительность крана",
                "пропускная способность причального фронта",
                "пропускная способность причала",
                "пропускная способность грузового фронта",
                "расчетная пропускная способность причального фронта",
                "расчётная пропускная способность причального фронта",
            )
            project_total_override_markers = (
                "общий",
                "общая",
                "всего",
                "итого",
                "суммарн",
                "объекта",
                "комплекса",
                "терминала",
                "с учетом реализации проекта",
                "с учётом реализации проекта",
            )
            if any(marker in normalized_text for marker in local_component_capacity_markers) and not any(
                marker in normalized_text for marker in project_total_override_markers
            ):
                penalty += 1.45
        auxiliary_markers = (
            "компрессор",
            "насос",
            "вибратор",
            "электродвигател",
            "трансформатор",
            "ква",
            "квт",
            "производительность насос",
            "производительность компрессор",
            "м3/мин",
            "м3 / мин",
            "мпа",
            "реактивной мощности",
            "трансформаторных объектов",
        )
        project_markers = ("проектная мощность", "грузооборот", "перевалк", "номенклатура грузов")
        if any(marker in normalized_text for marker in auxiliary_markers) and not any(
            marker in normalized_text for marker in project_markers
        ):
            penalty += 1.35
        if any(marker in normalized_text for marker in ("суточ", "т/ч", "тонн/ч", "мощность буксир", "квт", "л.с.")) and not any(
            marker in normalized_text for marker in ("годовой", "т/год", "тонн в год", "млн. тонн в год", "млн тонн в год")
        ):
            penalty += 1.05
        operational_capacity_noise = (
            "машин/год",
            "машин / год",
            "машин/месяц",
            "машин / месяц",
            "машин/сут",
            "машин /сут",
            "машин / сут",
            "машин в сутки",
            "рейсов/год",
            "рейсов / год",
            "рейсов в год",
            "автоцистерн",
            "оборот автоцистерн",
            "количество рейсов",
            "количество отработанного времени",
            "чел/час",
            "чел / час",
            "грузоподъемностью",
        )
        clean_capacity_markers = (
            "годовой грузооборот",
            "общий годовой грузооборот",
            "общий расчетный грузооборот",
            "проектная мощность",
            "грузооборот нефтепродуктов",
            "номенклатура грузов",
            "тонн/год",
            "т/год",
            "млн тонн в год",
            "тыс. тонн в год",
        )
        if any(marker in normalized_text for marker in operational_capacity_noise) and not any(
            marker in normalized_text for marker in clean_capacity_markers
        ):
            penalty += 1.65
        elif any(marker in normalized_text for marker in operational_capacity_noise):
            penalty += 0.75
        environmental_capacity_noise = (
            "оценка воздействия",
            "атмосферный воздух",
            "акустическое воздействие",
            "шумовое воздействие",
            "описание окружающей среды",
            "водоносного горизонта",
            "гидрогеологические условия",
            "валовый выброс",
            "выброс (т/год)",
            "отход",
            "загрязняющ",
            "водных биологических ресурсов",
            "ущерб рыбным",
            "биомасса",
        )
        strong_annual_markers = (
            "проектная мощность",
            "грузооборот",
            "сведения о продукции проектируемого объекта",
            "описание планируемой",
            "краткие сведения об объекте",
            "технологическая схема",
            "планируемый годовой объем",
            "годовой объем отгружаемого",
            "номенклатура грузов",
            "т/год",
            "тонн в год",
            "млн. тонн в год",
            "млн тонн в год",
        )
        if any(marker in normalized_text for marker in environmental_capacity_noise) and not any(
            marker in normalized_text for marker in strong_annual_markers
        ):
            penalty += 1.25
        elif any(marker in normalized_text for marker in environmental_capacity_noise):
            penalty += 0.55
        local_structure_capacity_noise = (
            "длина причала",
            "ширина",
            "отметка дна",
            "отметка верха",
            "глубина",
            "осадка",
            "площадь склада",
            "емкость склада",
            "объем склада",
            "вместимость склада",
            "емкость резервуар",
            "объем резервуар",
            "вместимость резервуар",
            "м3",
            "куб. м",
        )
        structure_value_markers = (
            "грузооборот",
            "проектная мощность",
            "производственная программа",
            "тонн/год",
            "т/год",
            "тонн в год",
            "teu",
            "дфэ",
        )
        if any(marker in normalized_text for marker in local_structure_capacity_noise) and not any(
            marker in normalized_text for marker in structure_value_markers
        ):
            penalty += 1.25
        general_port_capacity_noise = (
            "грузооборот морского порта",
            "грузооборот порта",
            "мощность морского порта",
            "мощность порта",
            "пропускная способность порта",
            "грузооборот всех терминалов",
            "у всех причалов",
        )
        local_project_capacity_markers = (
            "проектируем",
            "планируем",
            "намечаем",
            "с учетом реализации проекта",
            "проектная мощность",
            "производительность комплекса",
            "грузооборот объекта",
            "грузооборот комплекса",
            "грузооборот терминала",
        )
        if any(marker in normalized_text for marker in general_port_capacity_noise) and not any(
            marker in normalized_text for marker in local_project_capacity_markers
        ):
            penalty += 1.35
        legal_capacity_boilerplate = (
            "анализ требований российского законодательства",
            "требования российского законодательства",
            "должны содержать сведения",
            "материалы оценки воздействия должны содержать",
            "протяженность, проектная мощность, пропускная способность",
            "грузонапряженность, интенсивность движения",
            "сведения об основных технологических операц",
        )
        capacity_value_context = (
            "составляет",
            "составит",
            "принятый в проекте",
            "планируемый",
            "общий годовой",
            "годовой грузооборот",
            "тонн/год",
            "т/год",
            "млн",
            "тыс.",
            "teu",
            "дфэ",
        )
        if any(marker in normalized_text for marker in legal_capacity_boilerplate) and not any(
            marker in normalized_text for marker in capacity_value_context
        ):
            penalty += 1.25
        if penalty:
            return penalty
    if field_or_topic == "port":
        port_rule_markers = (
            "правила плавания",
            "движение судов",
            "капитаном морского порта",
            "заходе судна",
            "выходе судна",
            "ледовый период",
            "ледовой обстановки",
            "предельная скорость",
            "средств навигационного оборудования",
        )
        project_port_markers = (
            "район проектирования расположен",
            "проектируемый объект расположен",
            "место реализации",
            "в границах морского порта",
            "акватории морских портов",
        )
        if any(marker in normalized_text for marker in port_rule_markers) and not any(
            marker in normalized_text for marker in project_port_markers
        ):
            return 1.1
    if field_or_topic == "object_location":
        zone_noise = (
            "приаэродром",
            "особые условия использования",
            "оопт",
            "объекты культурного наследия",
            "кладбищ",
            "санитарно-защит",
            "зоны охраны",
            "правила плавания",
            "движение судов",
            "ледовой обстановки",
            "экологического мониторинга",
            "рациональное использование и охрану водных объектов",
            "сохранение водных биологических ресурсов",
            "попадания рыб",
            "мероприятия, технические решения и сооружения, обеспечивающие",
            "контрольной точ",
            "расчетной точ",
            "расчётной точ",
            "точка мониторинга",
            "точки мониторинга",
            "место расположения контрольной",
            "место расположения расчетной",
            "место расположения расчётной",
            "место проведения исследования",
            "места отбора проб",
            "пункты наблюдения",
            "пункт наблюдения",
            "программа мониторинга",
            "аварийн",
            "чрезвычайной ситуации",
            "нвос",
        )
        project_location_markers = (
            "район проектирования расположен",
            "участок проектирования расположен",
            "объект расположен",
            "проектируемый объект расположен",
            "площадка строительства расположена",
            "адрес объекта",
            "место реализации",
            "место размещения",
        )
        if any(marker in normalized_text for marker in zone_noise) and not any(
            marker in normalized_text for marker in project_location_markers
        ):
            return 1.65
    if field_or_topic == "cargo_type":
        cargo_noise = (
            "отход",
            "загрязняющ",
            "выброс",
            "сброс",
            "строительные материалы",
            "грунт",
            "оборудование",
            "компрессор",
            "насос",
            "машин/год",
            "машин / год",
            "машин/месяц",
            "машин/сут",
            "оборот автоцистерн",
            "количество рейсов",
            "грузоподъемностью",
        )
        cargo_project_markers = ("номенклатура грузов", "перевалк", "перегрузк", "отгрузк", "прием", "хранение")
        if any(marker in normalized_text for marker in cargo_noise) and not any(
            marker in normalized_text for marker in cargo_project_markers
        ):
            return 1.0
        vehicle_turnover_noise = (
            "машин/год",
            "машин / год",
            "машин/месяц",
            "машин/сут",
            "оборот автоцистерн",
            "количество рейсов",
            "грузоподъемностью",
        )
        if any(marker in normalized_text for marker in vehicle_turnover_noise):
            return 0.75
    if field_or_topic == "project_composition":
        generic_norm_markers = (
            "внтп",
            "сп 108",
            "нормы технологического проектирования",
            "требования технологических регламентов",
            "в соответствии с требованиями",
            "федеральных норм",
        )
        strong_composition_markers = (
            "проектом предусматривается",
            "предусматривает устройство",
            "в состав проекта",
            "в состав объекта",
            "проектируемые объекты",
            "перечень зданий",
            "перечень сооружений",
            "основные проектные решения",
        )
        if any(marker in normalized_text for marker in generic_norm_markers) and not any(
            marker in normalized_text for marker in strong_composition_markers
        ):
            return 0.75
        generic_section_markers = (
            "данным разделом не предусматривается",
            "компенсации реактивной мощности",
            "релейной защите",
            "обеспечению электроэнергией электроприемников",
            "система оповещения",
            "звуковых сигналов",
        )
        if any(marker in normalized_text for marker in generic_section_markers) and not any(
            marker in normalized_text for marker in strong_composition_markers
        ):
            return 0.85
    if field_or_topic == "technology":
        title_or_reference_markers = (
            "проектная документация",
            "по шифру",
            "обозначение наименование лист содержание",
            "настоящий раздел разработан",
        )
        strong_technology_markers = (
            "технологическая схема",
            "технологический процесс",
            "технологическая последовательность",
            "процессы обработки",
            "перевалка нефти",
            "перегрузка",
            "отгрузка",
            "погрузка",
            "борт-борт",
            "танкер-челнок",
            "наливные шланги",
        )
        if any(marker in normalized_text for marker in title_or_reference_markers) and not any(
            marker in normalized_text for marker in strong_technology_markers
        ):
            return 0.95
        negative_or_auxiliary_markers = (
            "альтернативные методы",
            "альтернативные варианты",
            "не рассматриваются",
            "не входит разработка решений по технологии",
            "водоотведение",
            "сточные воды",
            "канализация",
            "обращение с отходами",
            "ликвидации чрезвычайных ситуаций",
            "нефтемусоросбор",
            "собранной нефтесодержащей смеси",
            "собранных нефтепродуктов",
            "технологическая последовательность строительных работ",
            "строительных работ",
            "применение собственных судов портового флота",
        )
        if any(marker in normalized_text for marker in negative_or_auxiliary_markers) and not any(
            marker in normalized_text
            for marker in (
                "эксплуатация рпк заключается",
                "перевалке нефти",
                "схеме борт",
                "борт в борт",
            )
        ):
            return 1.55
        if "технологическая последовательность строительных работ" in normalized_text:
            return 1.45
        if looks_like_environmental_impact_source_context(normalized_text) and not any(
            marker in normalized_text
            for marker in (
                "технологическая схема",
                "технологический процесс",
                "перевалка",
                "перегрузка",
                "погрузка",
                "отгрузка",
                "выгрузка",
                "борт-борт",
                "борт в борт",
            )
        ):
            return 1.25
    if field_or_topic == "dredging":
        dredging_navigation_noise = (
            "правила прохождения судов",
            "дноуглубительного каравана",
            "белые огни",
            "красные флаги",
            "поднято по одному белому огню",
        )
        dredging_reference_noise = (
            "техническая инструкция по производству дноуглубительных работ",
            "нормы на морские дноуглубительные работы",
            "нормативно-технической документацией",
            "документы регламентирующие обращение с грунтами дноуглубления",
        )
        dredging_project_markers = (
            "производство дноуглубления",
            "ремонтные дноуглубительные работы",
            "поддержанию проектных глубин",
            "поддержание проектных глубин",
            "объем извлекаемого грунта",
            "общая площадь акваторий",
            "подлежащих дноуглублению",
        )
        if any(marker in normalized_text for marker in dredging_navigation_noise) and not any(
            marker in normalized_text for marker in dredging_project_markers
        ):
            return 1.25
        if any(marker in normalized_text for marker in dredging_reference_noise) and not any(
            marker in normalized_text for marker in dredging_project_markers
        ):
            return 1.05
        if "определение необходимости проведения дноуглуб" in normalized_text:
            return 0.9
        if "дноуглубительных работ не требуется" in normalized_text:
            return 0.0
    if field_or_topic == "berths":
        berth_noise = (
            "зимний период",
            "освобождение прикордонной линии",
            "посыпку причала песком",
            "швартовщик",
            "правила стоянки судов",
            "правила плавания судов",
            "навигационные знаки",
            "транспортной безопасности",
            "громкоговорител",
            "модуль оповещения",
            "укб",
            "шкаф",
        )
        berth_strong = (
            "конструктивный тип",
            "длина",
            "ширина",
            "отметка дна",
            "отметка верха",
            "глубина",
            "тип фундамента",
            "сваи",
            "шпунт",
            "реконструкция причала",
        )
        if any(marker in normalized_text for marker in berth_noise) and not any(
            marker in normalized_text for marker in berth_strong
        ):
            return 0.85
        berth_table_or_fact = (
            "наименование причала",
            "ведомость существующего причального фронта",
            "причал №",
            "длина, м",
            "глубина, м",
            "пропускная способность",
        )
        if "конвейерн" in normalized_text and "свай" in normalized_text and not any(
            marker in normalized_text for marker in berth_table_or_fact
        ):
            return 1.55
        berth_context = ("причал", "причальн", "шварт", "грузовой фронт", "судопогруз", "пирс", "отбойный пал", "головной пал")
        if not any(marker in normalized_text for marker in berth_context) and any(
            marker in normalized_text for marker in ("конвейерн", "эстакад")
        ):
            return 1.6
        if any(marker in normalized_text for marker in ("сваи", "свая", "свай", "фундамент", "ригель")) and not any(
            marker in normalized_text for marker in berth_context
        ):
            return 1.4
    if field_or_topic == "warehouses":
        strong_warehouse_markers = (
            "склад хранения",
            "складского хранения",
            "складские помещения",
            "складской комплекс",
            "площадка хранения",
            "резервуарный парк",
            "резервуар для хранения",
            "емкость хранения",
            "силос",
            "зернохранилище",
            "элеватор",
            "хранилище груза",
        )
        warehouse_noise_markers = (
            "описание ближайших оопт",
            "охраняемые природные территории",
            "охраняемых природных территорий",
            "коррозионная активность",
            "меры предосторожности",
            "средства защиты",
            "противогаз",
            "емкость для сбора",
            "очищаемом участке среды",
            "микроорганизм",
            "средства навигационного оборудования",
            "навигационное оборудование",
            "светящие буи",
            "ограждения опасных глубин",
            "характеристика социально",
            "здравоохранение",
            "общественный транспорт",
            "рекультивац",
            "загрязнен",
            "строительств",
            "складирования материалов",
            "складирования ма",
            "доставку конструкций",
            "выброс",
            "методика определения ущерба",
            "резервуаров и емкостей транспортирования",
        )
        if any(marker in normalized_text for marker in warehouse_noise_markers) and not any(
            marker in normalized_text for marker in strong_warehouse_markers
        ):
            return 1.25
    if field_or_topic == "warehouses" and any(
        marker in normalized_text
        for marker in (
            "выброс",
            "пыль зерновая",
            "иза",
            "загрязняющ",
            "мусор",
            "отход",
            "инсинератор",
            "хранения и транспортирования топлива",
            "нефтеводяной смеси",
            "сборного танка",
            "льяльн",
            "статического электричества",
            "гост 305",
        )
    ):
        return 0.85
    if field_or_topic == "warehouses" and any(
        marker in normalized_text
        for marker in ("дождев", "поверхностн", "аккумулирующий резервуар", "ливнев", "сточные воды", "водосбор")
    ):
        return 0.85
    if field_or_topic == "service_activity" and any(marker in normalized_text for marker in ("водоснабжение", "питьев", "санпин", "хозбыт")):
        return 0.9
    if field_or_topic == "service_activity" and any(
        marker in normalized_text for marker in ("период строительства", "подрядчиком", "тендера", "строительного")
    ) and not any(marker in normalized_text for marker in ("период эксплуатации", "эксплуатации", "портовыми услугами")):
        return 0.85
    if field_or_topic == "equipment" and any(
        marker in normalized_text
        for marker in (
            "маш.-ч",
            "ведомость потребности",
            "потребность на строительство",
            "строительн",
            "строительств",
            "источников выбросов загрязняющих веществ",
            "неорганизованные источники выбросов",
            "мониторинг состояния",
            "отбор проб",
            "пробоотбор",
            "измерительное оборудование",
            "система оповещения",
            "громкоговорящ",
            "воздействие на окружающую среду при аварии",
            "ущерба водному объекту",
            "бульдозер",
            "экскаватор",
        )
    ):
        return 0.75
    if field_or_topic == "equipment" and looks_like_environmental_impact_source_context(normalized_text) and not any(
        marker in normalized_text
        for marker in (
            "проектом предусмотрено",
            "проектом предусматривается",
            "в составе комплекса",
            "основное технологическое оборудование",
            "перегрузочное оборудование",
            "судопогрузочная машина",
            "конвейер",
        )
    ):
        return 1.15
    if field_or_topic == "equipment" and any(
        marker in normalized_text
        for marker in (
            "комплектация асф",
            "нефтесборн",
            "промывки бонов",
            "ликвидации разливов",
            "план по предупреждению и ликвидации",
        )
    ):
        return 1.15
    if field_or_topic == "equipment" and any(
        marker in normalized_text
        for marker in (
            "среднегеометрическая частота",
            "октановых полос",
            "уровень звуковой мощности",
            "сварочный аппарат",
            "автобетоносмеситель",
            "автобетононасос",
            "станок для резки арматуры",
            "станок для гибки арматуры",
            "строительная техника",
        )
    ):
        return 0.95
    if field_or_topic == "rail":
        strong_rail_markers = (
            "подъездной путь",
            "железнодорожный путь",
            "ж/д путь",
            "железнодорожная эстакада",
            "железнодорожный фронт",
            "железнодорожная инфраструктура",
            "пути необщего пользования",
            "вагонопогруз",
            "вагоноопрокид",
            "подача вагонов",
        )
        rail_background_markers = (
            "характеристика социально",
            "пассажирских",
            "общественный транспорт",
            "городской общественный транспорт",
            "гмссб",
            "плавания судов",
            "пути движения судов",
            "правила плавания",
            "морские районы",
            "связь с судами",
            "отходообразующий",
            "водных объектов",
            "водолазное обследование",
            "отход",
            "загрязнен",
            "рекультивац",
        )
        if any(marker in normalized_text for marker in rail_background_markers) and not any(
            marker in normalized_text for marker in strong_rail_markers
        ):
            return 1.25
        if looks_like_environmental_impact_source_context(normalized_text) and not any(
            marker in normalized_text for marker in strong_rail_markers
        ):
            return 1.15
    if field_or_topic == "rail" and any(
        marker in normalized_text
        for marker in (
            "альтернативные методы",
            "альтернативные варианты",
            "не рассматриваются",
            "гост 33325",
            "методы расчета уровней внешнего шума",
            "пассажирских и товарных перевозок",
            "транспортной схемой строительства",
            "доставку конструкций и оборудования",
            "месту строительства",
        )
    ):
        return 0.95
    if field_or_topic == "operational_limits":
        strong_operational_markers = (
            "режим работы",
            "портовые операции",
            "скорость ветра",
            "скорости ветра",
            "волнение",
            "балл",
            "гидрометеоусловиях",
            "круглосуточно",
            "ограничени",
            "запрещается осуществлять",
        )
        operational_noise_markers = (
            "водоснабжения",
            "водоотведения",
            "сточные воды",
            "обращении с отходами",
            "расчет количества образования отходов",
            "шумовое воздействие",
            "акустического воздействия",
            "источник загрязнения",
            "загрязнения атмосферы",
            "производственного экологического контроля",
            "воздействия на земельные ресурсы",
            "касф",
            "система управления движения судов",
            "экологической безопасности",
            "загрязнение акватории",
            "разлива нефти",
            "ликвидации разлива",
            "источника загрязнения",
            "характеристика объекта как источника загрязнения",
        )
        if any(marker in normalized_text for marker in operational_noise_markers) and not any(
            marker in normalized_text for marker in strong_operational_markers
        ):
            return 1.15
    if field_or_topic == "operational_limits" and any(
        marker in normalized_text
        for marker in (
            "программа производственного экологического контроля",
            "мониторинг",
            "федерального законодательства",
            "электромагнитное воздействие",
            "источников эмп",
            "световое воздействие",
        )
    ):
        return 0.8
    if field_or_topic == "operational_limits" and "категория негативного воздействия" in normalized_text:
        return 0.95
    if field_or_topic == "environmental_context" and any(marker in normalized_text for marker in ("федеральный закон", "постановление правительства", "нормативн")):
        return 0.65
    return 0.0


def looks_like_environmental_impact_source_context(normalized_text: str) -> bool:
    environmental_markers = (
        "прогнозная оценка воздейств",
        "воздействие физических факторов",
        "физических факторов",
        "вибрационное воздействие",
        "акустическое воздействие",
        "шумовое воздействие",
        "электромагнитное воздействие",
        "источниками вибрационного воздействия",
        "источником вибрационного воздействия",
        "источники выбросов",
        "источников выбросов",
        "загрязняющих веществ",
        "атмосферный воздух",
        "негативного воздействия",
        "воздействия на окружающую среду",
    )
    source_markers = ("источниками", "источником", "является", "являются", "выброс", "воздейств", "шум", "вибрац")
    return any(marker in normalized_text for marker in environmental_markers) and any(
        marker in normalized_text for marker in source_markers
    )


def candidate_from_row(
    row: sqlite3.Row,
    field_or_topic: str,
    retrieval_kind: str,
    score: float,
    details: dict[str, float],
) -> RetrievalCandidate:
    return RetrievalCandidate(
        announcement_id=int(row["announcement_id"]),
        source_id=row["source_id"],
        field_or_topic=field_or_topic,
        retrieval_kind=retrieval_kind,
        score=score,
        score_details=details,
        document_text_id=int(row["document_text_id"]),
        file_id=int(row["file_id"]),
        file_name=row["file_name"] or "",
        document_type=row["document_type"],
        document_role_rank=row["document_role_rank"],
        document_set_type=row["document_set_type"],
        section_path=row["section_path"],
        chunk_index=int(row["chunk_index"]),
        chunk_kind=row["chunk_kind"] or "",
        extraction_source=row["extraction_source"],
        retrieval_scope=row["retrieval_scope"] if "retrieval_scope" in row.keys() else None,
        indexing_tier=row["indexing_tier"] if "indexing_tier" in row.keys() else None,
        table_role=row["table_role"] if "table_role" in row.keys() else None,
        chunking_profile=row["chunking_profile"] if "chunking_profile" in row.keys() else None,
        embedding_version=row["embedding_version"] if "embedding_version" in row.keys() else None,
        topic_hint=row["topic_hint"],
        text_quality_flags=parse_flags(row["text_quality_flags_json"]),
        text=row["text"] or "",
        context_source_ids=None,
    )


def normalize_for_match(text: str) -> str:
    clean = (text or "").lower().replace("ё", "е")
    clean = re.sub(r"\s+", " ", clean)
    return clean.strip()


def tokenize(text: str) -> list[str]:
    return [token for token in TOKEN_RE.findall(normalize_for_match(text)) if token not in STOPWORDS]


def parse_flags(value: str | None) -> list[str]:
    if not value:
        return []
    try:
        payload = json.loads(value)
    except Exception:
        return []
    if isinstance(payload, list):
        return [str(item) for item in payload]
    return []


def looks_like_stamp_residue(text: str) -> bool:
    lower = normalize_for_match(text)
    markers = ("подп.", "подп", "взам", "инв.", "№док", "кол.уч", "лист")
    hits = sum(1 for marker in markers if marker in lower)
    return hits >= 4 and len(text) < 500


def looks_like_numeric_drawing_noise(text: str) -> bool:
    clean = normalize_for_match(text)
    if len(clean) < 180:
        return False
    word_count = len(re.findall(r"[a-zа-яё]{3,}", clean, flags=re.IGNORECASE))
    digit_groups = len(re.findall(r"\d+(?:[.,]\d+)?", clean))
    compact = re.sub(r"\s+", "", clean)
    long_numeric_run = re.search(r"(?:\d+[.,]?)+", compact)
    if digit_groups >= 30 and word_count < 35:
        return True
    if digit_groups >= 45 and word_count < 100:
        return True
    if long_numeric_run and len(long_numeric_run.group(0)) >= 80 and word_count < 60:
        return True
    return False


def looks_like_plan_label_noise(text: str) -> bool:
    clean = normalize_for_match(text)
    compact = re.sub(r"\s+", "", clean)
    repeated_labels = (
        "силосноезернохранилище",
        "конвейерленточный",
        "балкапродольная",
        "кабкороб",
        "каблот",
    )
    if any(compact.count(label) >= 2 for label in repeated_labels):
        digit_groups = len(re.findall(r"\d+(?:[.,]\d+)?", clean))
        word_count = len(re.findall(r"[a-zа-яё]{3,}", clean, flags=re.IGNORECASE))
        return digit_groups >= 12 or word_count < 45
    return False


def confidence_from_score(score: float) -> str:
    if score >= 2.0:
        return "high"
    if score >= 1.2:
        return "medium"
    if score > 0:
        return "low"
    return "missing"


def candidate_preview(text: str, max_chars: int = 600) -> str:
    clean = re.sub(r"\s+", " ", text or "").strip()
    if len(clean) <= max_chars:
        return clean
    return clean[: max_chars - 1].rstrip() + "…"


def candidate_rows_for_export(candidates: list[RetrievalCandidate]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for rank, candidate in enumerate(candidates, start=1):
        row: dict[str, Any] = {
            "announcement_id": candidate.announcement_id,
            "retrieval_kind": candidate.retrieval_kind,
            "field_or_topic": candidate.field_or_topic,
            "rank": rank,
            "score": candidate.score,
            "confidence_hint": confidence_from_score(candidate.score),
            "source_id": candidate.source_id,
            "file_id": candidate.file_id,
            "file_name": candidate.file_name,
            "document_type": candidate.document_type,
            "document_role_rank": candidate.document_role_rank,
            "document_set_type": candidate.document_set_type,
            "section_path": candidate.section_path,
            "chunk_index": candidate.chunk_index,
            "chunk_kind": candidate.chunk_kind,
            "extraction_source": candidate.extraction_source,
            "retrieval_scope": candidate.retrieval_scope,
            "indexing_tier": candidate.indexing_tier,
            "table_role": candidate.table_role,
            "chunking_profile": candidate.chunking_profile,
            "embedding_version": candidate.embedding_version,
            "topic_hint": candidate.topic_hint,
            "text_quality_flags": ", ".join(candidate.text_quality_flags),
            "text_preview": candidate_preview(candidate.text),
        }
        row.update(candidate.score_details)
        rows.append(row)
    return rows


def window_rows_for_export(windows: list[RetrievalWindow]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for rank, window in enumerate(windows, start=1):
        rows.append(
            {
                "announcement_id": window.announcement_id,
                "retrieval_kind": window.retrieval_kind,
                "field_or_topic": window.field_or_topic,
                "rank": rank,
                "score": window.score,
                "anchor_source_id": window.anchor_source_id,
                "context_source_ids": ", ".join(window.context_source_ids),
                "window_chars": len(window.window_text),
                "window_preview": candidate_preview(window.window_text, max_chars=900),
            }
        )
    return rows


def score_distribution(candidates_by_key: dict[str, list[RetrievalCandidate]]) -> dict[str, float]:
    scores = [items[0].score for items in candidates_by_key.values() if items]
    if not scores:
        return {"fields_with_candidates": 0, "avg_top_score": 0.0, "min_top_score": 0.0, "max_top_score": 0.0}
    return {
        "fields_with_candidates": float(len(scores)),
        "avg_top_score": round(sum(scores) / len(scores), 4),
        "min_top_score": round(min(scores), 4),
        "max_top_score": round(max(scores), 4),
    }
