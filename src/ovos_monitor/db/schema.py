from __future__ import annotations

import sqlite3


DDL = """
CREATE TABLE IF NOT EXISTS announcements (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source_name TEXT NOT NULL,
    post_url TEXT NOT NULL UNIQUE,
    title TEXT NOT NULL,
    published_at TEXT,
    region TEXT,
    customer TEXT,
    logical_key TEXT,
    include_flag INTEGER DEFAULT 0,
    include_reason TEXT,
    needs_refresh INTEGER DEFAULT 0,
    refresh_reason TEXT,
    first_seen_at TEXT NOT NULL,
    last_changed_at TEXT,
    last_seen_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS monitoring_details (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    announcement_id INTEGER NOT NULL UNIQUE,
    source_url TEXT,
    customer_details TEXT,
    customer_details_candidate TEXT,
    customer_email TEXT,
    customer_domain TEXT,
    executor_name TEXT,
    executor_email TEXT,
    executor_domain TEXT,
    activity_name TEXT,
    activity_name_candidate TEXT,
    activity_goal TEXT,
    activity_goal_candidate TEXT,
    access_open_date TEXT,
    access_deadline TEXT,
    materials_url TEXT,
    materials_url_candidate_1 TEXT,
    materials_url_candidate_2 TEXT,
    materials_url_candidate_3 TEXT,
    materials_candidate_confidence_1 REAL,
    materials_candidate_confidence_2 REAL,
    materials_candidate_confidence_3 REAL,
    materials_candidate_source_1 TEXT,
    materials_candidate_source_2 TEXT,
    materials_candidate_source_3 TEXT,
    materials_candidate_reason_1 TEXT,
    materials_candidate_reason_2 TEXT,
    materials_candidate_reason_3 TEXT,
    materials_discovery_status TEXT,
    materials_discovery_type TEXT,
    materials_discovery_source_url TEXT,
    materials_notice_file_url TEXT,
    materials_project_page_url TEXT,
    materials_handoff_url TEXT,
    materials_assets_json TEXT,
    materials_match_title TEXT,
    materials_match_score REAL,
    materials_discovery_domains_scanned INTEGER,
    materials_discovery_links_found INTEGER,
    materials_discovery_candidates_kept INTEGER,
    materials_published_at TEXT,
    materials_deadline TEXT,
    material_identity_status TEXT,
    material_identity_score REAL,
    material_identity_expected_title TEXT,
    material_identity_detected_title TEXT,
    material_identity_reason TEXT,
    material_identity_checked_at TEXT,
    manual_review_status TEXT,
    manual_reviewed_at TEXT,
    manual_review_comment TEXT,
    parsed_at TEXT NOT NULL,
    FOREIGN KEY (announcement_id) REFERENCES announcements(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS downloads (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    announcement_id INTEGER NOT NULL,
    materials_url TEXT NOT NULL,
    attempt_at TEXT NOT NULL,
    status TEXT NOT NULL,
    http_status INTEGER,
    error_message TEXT,
    saved_path TEXT,
    retry_count INTEGER DEFAULT 0,
    next_retry_at TEXT,
    bytes_downloaded INTEGER DEFAULT 0,
    duration_ms INTEGER DEFAULT 0,
    FOREIGN KEY (announcement_id) REFERENCES announcements(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS files (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    announcement_id INTEGER NOT NULL,
    download_id INTEGER,
    file_name TEXT NOT NULL,
    file_path TEXT NOT NULL,
    file_ext TEXT,
    pages INTEGER,
    file_hash TEXT,
    score REAL,
    exclude_flag INTEGER DEFAULT 0,
    exclude_reason TEXT,
    extracted_path TEXT,
    indexed_flag INTEGER DEFAULT 0,
    created_at TEXT NOT NULL,
    FOREIGN KEY (announcement_id) REFERENCES announcements(id) ON DELETE CASCADE,
    FOREIGN KEY (download_id) REFERENCES downloads(id) ON DELETE SET NULL
);

CREATE TABLE IF NOT EXISTS pipeline_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL UNIQUE,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    status TEXT NOT NULL,
    metrics_json TEXT
);

CREATE TABLE IF NOT EXISTS document_texts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    announcement_id INTEGER NOT NULL,
    file_id INTEGER NOT NULL UNIQUE,
    document_name TEXT NOT NULL,
    document_path TEXT NOT NULL,
    source_archive_path TEXT,
    path_inside_archive TEXT,
    ovos_notice_url TEXT,
    materials_url TEXT,
    ovos_notice_published_at TEXT,
    materials_downloaded_at TEXT,
    raw_text_path TEXT,
    clean_text_path TEXT,
    page_count INTEGER,
    parse_status TEXT NOT NULL,
    parse_error TEXT,
    has_text INTEGER NOT NULL DEFAULT 0,
    is_scanned INTEGER NOT NULL DEFAULT 0,
    ocr_status TEXT,
    is_relevant INTEGER NOT NULL DEFAULT 0,
    relevance_score REAL,
    document_type TEXT,
    document_role_rank TEXT,
    project_scope_hint TEXT,
    profile_hint TEXT,
    classification_confidence TEXT,
    classification_reason TEXT,
    classification_signals_json TEXT,
    special_materials_detected_json TEXT,
    manual_review_flag INTEGER NOT NULL DEFAULT 0,
    manual_review_reason TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (announcement_id) REFERENCES announcements(id) ON DELETE CASCADE,
    FOREIGN KEY (file_id) REFERENCES files(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS document_fragments (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    document_text_id INTEGER NOT NULL,
    announcement_id INTEGER NOT NULL,
    file_id INTEGER NOT NULL,
    fragment_index INTEGER NOT NULL,
    fragment_text TEXT NOT NULL,
    page_from INTEGER,
    page_to INTEGER,
    char_start INTEGER,
    char_end INTEGER,
    selection_reason TEXT,
    parse_quality TEXT,
    fragment_kind TEXT,
    fragment_format TEXT,
    topic_primary TEXT,
    topic_secondary_json TEXT,
    fragment_role TEXT,
    source_scope TEXT,
    fact_candidate_types_json TEXT,
    fact_extraction_mode TEXT,
    brief_extractive TEXT,
    brief_status TEXT,
    evidence_priority TEXT,
    evidence_reason TEXT,
    llm_action TEXT,
    fragment_confidence TEXT,
    inline_blocks_json TEXT,
    is_duplicate INTEGER NOT NULL DEFAULT 0,
    duplicate_of_fragment_id INTEGER,
    created_at TEXT NOT NULL,
    FOREIGN KEY (document_text_id) REFERENCES document_texts(id) ON DELETE CASCADE,
    FOREIGN KEY (announcement_id) REFERENCES announcements(id) ON DELETE CASCADE,
    FOREIGN KEY (file_id) REFERENCES files(id) ON DELETE CASCADE,
    FOREIGN KEY (duplicate_of_fragment_id) REFERENCES document_fragments(id) ON DELETE SET NULL,
    UNIQUE (document_text_id, fragment_index)
);

CREATE TABLE IF NOT EXISTS document_facts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    document_text_id INTEGER NOT NULL,
    fragment_id INTEGER NOT NULL,
    announcement_id INTEGER NOT NULL,
    fact_type TEXT NOT NULL,
    fact_subtype TEXT,
    object_type TEXT,
    object_key TEXT,
    raw_text TEXT NOT NULL,
    normalized_value_json TEXT,
    display_value TEXT,
    unit TEXT,
    time_scope TEXT NOT NULL,
    confidence TEXT NOT NULL,
    is_project_total INTEGER NOT NULL DEFAULT 0,
    page_from INTEGER,
    page_to INTEGER,
    created_at TEXT NOT NULL,
    FOREIGN KEY (document_text_id) REFERENCES document_texts(id) ON DELETE CASCADE,
    FOREIGN KEY (fragment_id) REFERENCES document_fragments(id) ON DELETE CASCADE,
    FOREIGN KEY (announcement_id) REFERENCES announcements(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS project_cards (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    announcement_id INTEGER NOT NULL UNIQUE,
    project_title TEXT NOT NULL,
    project_title_source TEXT NOT NULL,
    customer_json TEXT,
    basin_json TEXT,
    port_json TEXT,
    region_json TEXT,
    object_location_json TEXT,
    project_kind_json TEXT,
    cargo_types_json TEXT,
    cargo_capacities_json TEXT,
    annual_capacity_total_json TEXT,
    timeline_json TEXT,
    operating_mode_json TEXT,
    staff_count_json TEXT,
    berths_json TEXT,
    warehouses_json TEXT,
    rail_json TEXT,
    vessels_json TEXT,
    equipment_json TEXT,
    special_materials_detected_json TEXT,
    additional_findings_json TEXT,
    document_set_type TEXT,
    project_scope_type TEXT,
    profile_type TEXT,
    project_profile_type TEXT NOT NULL,
    project_profile_confidence TEXT NOT NULL,
    profile_requires_custom_schema INTEGER NOT NULL DEFAULT 0,
    profile_detection_reason TEXT,
    card_confidence TEXT NOT NULL,
    needs_manual_review INTEGER NOT NULL DEFAULT 0,
    manual_review_reasons_json TEXT,
    supporting_fragment_ids_json TEXT,
    source_document_ids_json TEXT,
    last_updated_at TEXT NOT NULL,
    FOREIGN KEY (announcement_id) REFERENCES announcements(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS source_chunks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source_id TEXT NOT NULL UNIQUE,
    announcement_id INTEGER NOT NULL,
    document_text_id INTEGER NOT NULL,
    file_id INTEGER NOT NULL,
    file_name TEXT NOT NULL,
    document_type TEXT,
    document_role_rank TEXT,
    document_set_type TEXT,
    section_path TEXT,
    page_start INTEGER,
    page_end INTEGER,
    chunk_index INTEGER NOT NULL,
    chunk_hash TEXT NOT NULL,
    chunk_kind TEXT NOT NULL,
    extraction_source TEXT NOT NULL,
    retrieval_scope TEXT,
    indexing_tier TEXT,
    table_role TEXT,
    chunking_profile TEXT,
    embedding_version TEXT,
    topic_hint TEXT,
    text_quality_flags_json TEXT,
    text TEXT NOT NULL,
    weaviate_collection TEXT,
    weaviate_object_id TEXT,
    weaviate_indexed_at TEXT,
    weaviate_index_error TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (announcement_id) REFERENCES announcements(id) ON DELETE CASCADE,
    FOREIGN KEY (document_text_id) REFERENCES document_texts(id) ON DELETE CASCADE,
    FOREIGN KEY (file_id) REFERENCES files(id) ON DELETE CASCADE,
    UNIQUE (document_text_id, chunk_index)
);

CREATE TABLE IF NOT EXISTS evidence_items (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    evidence_id TEXT NOT NULL UNIQUE,
    announcement_id INTEGER NOT NULL,
    source_id TEXT NOT NULL,
    context_source_ids_json TEXT,
    file_id INTEGER,
    document_type TEXT,
    document_role_rank TEXT,
    document_set_type TEXT,
    section_path TEXT,
    page_start INTEGER,
    page_end INTEGER,
    chunk_kind TEXT,
    evidence_type TEXT NOT NULL,
    field TEXT,
    topic TEXT,
    quote TEXT NOT NULL,
    brief TEXT,
    extracted_value_json TEXT,
    normalized_value_json TEXT,
    confidence TEXT NOT NULL,
    importance TEXT,
    extraction_method TEXT NOT NULL,
    model_name TEXT,
    validation_status TEXT NOT NULL,
    validation_errors_json TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (announcement_id) REFERENCES announcements(id) ON DELETE CASCADE,
    FOREIGN KEY (source_id) REFERENCES source_chunks(source_id) ON DELETE CASCADE,
    FOREIGN KEY (file_id) REFERENCES files(id) ON DELETE SET NULL
);

CREATE TABLE IF NOT EXISTS project_cards_v2 (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    announcement_id INTEGER NOT NULL UNIQUE,
    project_name_json TEXT,
    customer_json TEXT,
    port_json TEXT,
    object_location_json TEXT,
    object_type_json TEXT,
    work_type_json TEXT,
    cargo_type_json TEXT,
    total_capacity_json TEXT,
    cargo_capacities_json TEXT,
    document_set_type TEXT,
    status TEXT NOT NULL,
    review_reasons_json TEXT,
    evidence_refs_json TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (announcement_id) REFERENCES announcements(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS m7_v2_card_field_trace (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    announcement_id INTEGER NOT NULL,
    field TEXT NOT NULL,
    candidate_source_ids_json TEXT,
    candidate_scores_json TEXT,
    grouped_window_used INTEGER NOT NULL DEFAULT 0,
    grouped_window_source_ids_json TEXT,
    llm_status TEXT,
    llm_request_hash TEXT,
    llm_from_cache INTEGER,
    llm_value_count INTEGER,
    validated_value_count INTEGER,
    invalid_value_count INTEGER,
    validation_errors_json TEXT,
    value_sources_json TEXT,
    fallback_sources_json TEXT,
    final_value_json TEXT,
    final_status TEXT,
    final_confidence TEXT,
    evidence_refs_json TEXT,
    decision_note TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (announcement_id) REFERENCES announcements(id) ON DELETE CASCADE,
    UNIQUE (announcement_id, field)
);

CREATE TABLE IF NOT EXISTS answer_evidence_packs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    announcement_id INTEGER NOT NULL UNIQUE,
    status TEXT NOT NULL,
    global_notes_json TEXT,
    evidence_refs_json TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (announcement_id) REFERENCES announcements(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS answer_evidence_pack_topics (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    pack_id INTEGER NOT NULL,
    announcement_id INTEGER NOT NULL,
    topic TEXT NOT NULL,
    coverage_status TEXT NOT NULL,
    summary TEXT,
    evidence_refs_json TEXT,
    notes_json TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (pack_id) REFERENCES answer_evidence_packs(id) ON DELETE CASCADE,
    FOREIGN KEY (announcement_id) REFERENCES announcements(id) ON DELETE CASCADE,
    UNIQUE (announcement_id, topic)
);

CREATE TABLE IF NOT EXISTS llm_extraction_cache (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    request_hash TEXT NOT NULL UNIQUE,
    announcement_id INTEGER,
    cache_scope TEXT NOT NULL,
    provider TEXT,
    model_name TEXT,
    prompt_version TEXT,
    request_json TEXT NOT NULL,
    response_json TEXT,
    response_status TEXT NOT NULL,
    error_message TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    expires_at TEXT,
    FOREIGN KEY (announcement_id) REFERENCES announcements(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS validation_errors (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    announcement_id INTEGER NOT NULL,
    evidence_id TEXT,
    source_id TEXT,
    field TEXT,
    topic TEXT,
    error_type TEXT NOT NULL,
    error_message TEXT NOT NULL,
    payload_json TEXT,
    created_at TEXT NOT NULL,
    FOREIGN KEY (announcement_id) REFERENCES announcements(id) ON DELETE CASCADE,
    FOREIGN KEY (evidence_id) REFERENCES evidence_items(evidence_id) ON DELETE SET NULL,
    FOREIGN KEY (source_id) REFERENCES source_chunks(source_id) ON DELETE SET NULL
);

CREATE TABLE IF NOT EXISTS review_issues (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    announcement_id INTEGER NOT NULL,
    issue_type TEXT NOT NULL,
    severity TEXT NOT NULL,
    field TEXT,
    topic TEXT,
    evidence_id TEXT,
    source_id TEXT,
    message TEXT NOT NULL,
    details_json TEXT,
    status TEXT NOT NULL DEFAULT 'open',
    created_at TEXT NOT NULL,
    resolved_at TEXT,
    FOREIGN KEY (announcement_id) REFERENCES announcements(id) ON DELETE CASCADE,
    FOREIGN KEY (evidence_id) REFERENCES evidence_items(evidence_id) ON DELETE SET NULL,
    FOREIGN KEY (source_id) REFERENCES source_chunks(source_id) ON DELETE SET NULL
);
"""


def initialize_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(DDL)
    ensure_column(conn, "announcements", "logical_key", "TEXT")
    ensure_column(conn, "announcements", "needs_refresh", "INTEGER DEFAULT 0")
    ensure_column(conn, "announcements", "refresh_reason", "TEXT")
    ensure_column(conn, "announcements", "last_changed_at", "TEXT")
    ensure_column(conn, "monitoring_details", "customer_details_candidate", "TEXT")
    ensure_column(conn, "monitoring_details", "customer_email", "TEXT")
    ensure_column(conn, "monitoring_details", "customer_domain", "TEXT")
    ensure_column(conn, "monitoring_details", "executor_name", "TEXT")
    ensure_column(conn, "monitoring_details", "executor_email", "TEXT")
    ensure_column(conn, "monitoring_details", "executor_domain", "TEXT")
    ensure_column(conn, "monitoring_details", "activity_name_candidate", "TEXT")
    ensure_column(conn, "monitoring_details", "activity_goal_candidate", "TEXT")
    ensure_column(conn, "monitoring_details", "materials_url_candidate_1", "TEXT")
    ensure_column(conn, "monitoring_details", "materials_url_candidate_2", "TEXT")
    ensure_column(conn, "monitoring_details", "materials_url_candidate_3", "TEXT")
    ensure_column(conn, "monitoring_details", "materials_candidate_confidence_1", "REAL")
    ensure_column(conn, "monitoring_details", "materials_candidate_confidence_2", "REAL")
    ensure_column(conn, "monitoring_details", "materials_candidate_confidence_3", "REAL")
    ensure_column(conn, "monitoring_details", "materials_candidate_source_1", "TEXT")
    ensure_column(conn, "monitoring_details", "materials_candidate_source_2", "TEXT")
    ensure_column(conn, "monitoring_details", "materials_candidate_source_3", "TEXT")
    ensure_column(conn, "monitoring_details", "materials_candidate_reason_1", "TEXT")
    ensure_column(conn, "monitoring_details", "materials_candidate_reason_2", "TEXT")
    ensure_column(conn, "monitoring_details", "materials_candidate_reason_3", "TEXT")
    ensure_column(conn, "monitoring_details", "materials_discovery_status", "TEXT")
    ensure_column(conn, "monitoring_details", "materials_discovery_type", "TEXT")
    ensure_column(conn, "monitoring_details", "materials_discovery_source_url", "TEXT")
    ensure_column(conn, "monitoring_details", "materials_notice_file_url", "TEXT")
    ensure_column(conn, "monitoring_details", "materials_project_page_url", "TEXT")
    ensure_column(conn, "monitoring_details", "materials_handoff_url", "TEXT")
    ensure_column(conn, "monitoring_details", "materials_assets_json", "TEXT")
    ensure_column(conn, "monitoring_details", "materials_match_title", "TEXT")
    ensure_column(conn, "monitoring_details", "materials_match_score", "REAL")
    ensure_column(conn, "monitoring_details", "materials_discovery_domains_scanned", "INTEGER")
    ensure_column(conn, "monitoring_details", "materials_discovery_links_found", "INTEGER")
    ensure_column(conn, "monitoring_details", "materials_discovery_candidates_kept", "INTEGER")
    ensure_column(conn, "monitoring_details", "material_identity_status", "TEXT")
    ensure_column(conn, "monitoring_details", "material_identity_score", "REAL")
    ensure_column(conn, "monitoring_details", "material_identity_expected_title", "TEXT")
    ensure_column(conn, "monitoring_details", "material_identity_detected_title", "TEXT")
    ensure_column(conn, "monitoring_details", "material_identity_reason", "TEXT")
    ensure_column(conn, "monitoring_details", "material_identity_checked_at", "TEXT")
    ensure_column(conn, "monitoring_details", "manual_review_status", "TEXT")
    ensure_column(conn, "monitoring_details", "manual_reviewed_at", "TEXT")
    ensure_column(conn, "monitoring_details", "manual_review_comment", "TEXT")
    ensure_column(conn, "files", "file_hash", "TEXT")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_announcements_logical_key ON announcements(logical_key)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_files_announcement_file_hash ON files(announcement_id, file_hash)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_document_texts_announcement_id ON document_texts(announcement_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_document_texts_file_id ON document_texts(file_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_document_texts_is_relevant ON document_texts(is_relevant)")
    ensure_column(conn, "document_texts", "document_type", "TEXT")
    ensure_column(conn, "document_texts", "document_role_rank", "TEXT")
    ensure_column(conn, "document_texts", "project_scope_hint", "TEXT")
    ensure_column(conn, "document_texts", "profile_hint", "TEXT")
    ensure_column(conn, "document_texts", "classification_confidence", "TEXT")
    ensure_column(conn, "document_texts", "classification_reason", "TEXT")
    ensure_column(conn, "document_texts", "classification_signals_json", "TEXT")
    ensure_column(conn, "project_cards", "document_set_type", "TEXT")
    normalize_legacy_document_set_types(conn)
    ensure_column(conn, "project_cards", "project_scope_type", "TEXT")
    ensure_column(conn, "project_cards", "profile_type", "TEXT")
    ensure_column(conn, "document_fragments", "fragment_kind", "TEXT")
    ensure_column(conn, "document_fragments", "fragment_format", "TEXT")
    ensure_column(conn, "document_fragments", "topic_primary", "TEXT")
    ensure_column(conn, "document_fragments", "topic_secondary_json", "TEXT")
    ensure_column(conn, "document_fragments", "fragment_role", "TEXT")
    ensure_column(conn, "document_fragments", "source_scope", "TEXT")
    ensure_column(conn, "document_fragments", "fact_candidate_types_json", "TEXT")
    ensure_column(conn, "document_fragments", "fact_extraction_mode", "TEXT")
    ensure_column(conn, "document_fragments", "brief_extractive", "TEXT")
    ensure_column(conn, "document_fragments", "brief_status", "TEXT")
    ensure_column(conn, "document_fragments", "evidence_priority", "TEXT")
    ensure_column(conn, "document_fragments", "evidence_reason", "TEXT")
    ensure_column(conn, "document_fragments", "llm_action", "TEXT")
    ensure_column(conn, "document_fragments", "fragment_confidence", "TEXT")
    ensure_column(conn, "source_chunks", "weaviate_collection", "TEXT")
    ensure_column(conn, "source_chunks", "weaviate_object_id", "TEXT")
    ensure_column(conn, "source_chunks", "weaviate_indexed_at", "TEXT")
    ensure_column(conn, "source_chunks", "weaviate_index_error", "TEXT")
    ensure_column(conn, "source_chunks", "chunking_profile", "TEXT")
    ensure_column(conn, "source_chunks", "embedding_version", "TEXT")
    ensure_column(conn, "source_chunks", "retrieval_scope", "TEXT")
    ensure_column(conn, "source_chunks", "indexing_tier", "TEXT")
    ensure_column(conn, "source_chunks", "table_role", "TEXT")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_document_fragments_document_text_id ON document_fragments(document_text_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_document_fragments_announcement_id ON document_fragments(announcement_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_document_fragments_file_id ON document_fragments(file_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_document_fragments_topic_primary ON document_fragments(topic_primary)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_document_fragments_fragment_role ON document_fragments(fragment_role)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_document_fragments_evidence_priority ON document_fragments(evidence_priority)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_document_fragments_duplicate_of ON document_fragments(duplicate_of_fragment_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_document_facts_document_text_id ON document_facts(document_text_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_document_facts_fragment_id ON document_facts(fragment_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_document_facts_announcement_id ON document_facts(announcement_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_document_facts_fact_type ON document_facts(fact_type)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_document_facts_object_ref ON document_facts(object_type, object_key)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_document_facts_time_scope ON document_facts(time_scope)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_project_cards_announcement_id ON project_cards(announcement_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_project_cards_profile_type ON project_cards(project_profile_type)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_project_cards_manual_review ON project_cards(needs_manual_review)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_source_chunks_announcement_id ON source_chunks(announcement_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_source_chunks_document_text_id ON source_chunks(document_text_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_source_chunks_file_id ON source_chunks(file_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_source_chunks_role ON source_chunks(document_role_rank)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_source_chunks_document_set ON source_chunks(document_set_type)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_source_chunks_kind ON source_chunks(chunk_kind)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_source_chunks_topic_hint ON source_chunks(topic_hint)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_source_chunks_hash ON source_chunks(chunk_hash)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_source_chunks_chunking_profile ON source_chunks(chunking_profile)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_source_chunks_embedding_version ON source_chunks(embedding_version)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_source_chunks_retrieval_scope ON source_chunks(retrieval_scope)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_source_chunks_indexing_tier ON source_chunks(indexing_tier)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_source_chunks_table_role ON source_chunks(table_role)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_source_chunks_weaviate_collection ON source_chunks(weaviate_collection)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_source_chunks_weaviate_indexed_at ON source_chunks(weaviate_indexed_at)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_evidence_items_announcement_id ON evidence_items(announcement_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_evidence_items_source_id ON evidence_items(source_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_evidence_items_type ON evidence_items(evidence_type)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_evidence_items_field ON evidence_items(field)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_evidence_items_topic ON evidence_items(topic)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_evidence_items_validation_status ON evidence_items(validation_status)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_project_cards_v2_announcement_id ON project_cards_v2(announcement_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_project_cards_v2_status ON project_cards_v2(status)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_m7_v2_card_field_trace_announcement_id ON m7_v2_card_field_trace(announcement_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_m7_v2_card_field_trace_field ON m7_v2_card_field_trace(field)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_answer_evidence_packs_announcement_id ON answer_evidence_packs(announcement_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_answer_evidence_pack_topics_pack_id ON answer_evidence_pack_topics(pack_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_answer_evidence_pack_topics_announcement_id ON answer_evidence_pack_topics(announcement_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_answer_evidence_pack_topics_topic ON answer_evidence_pack_topics(topic)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_llm_extraction_cache_announcement_id ON llm_extraction_cache(announcement_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_llm_extraction_cache_scope ON llm_extraction_cache(cache_scope)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_validation_errors_announcement_id ON validation_errors(announcement_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_validation_errors_evidence_id ON validation_errors(evidence_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_validation_errors_source_id ON validation_errors(source_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_review_issues_announcement_id ON review_issues(announcement_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_review_issues_status ON review_issues(status)")
    conn.commit()


def ensure_column(conn: sqlite3.Connection, table: str, column: str, column_ddl: str) -> None:
    rows = conn.execute(f"PRAGMA table_info({table})").fetchall()
    existing = {row[1] for row in rows}
    if column in existing:
        return
    conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {column_ddl}")


def normalize_legacy_document_set_types(conn: sqlite3.Connection) -> None:
    mapping = {
        "project_docs_full": "project_documentation",
        "project_docs_plus_ovos": "project_documentation",
        "business_justification_plus_ovos": "business_justification",
        "ovos_only": "environmental_justification",
        "larn_plan": "plarn_larn",
    }
    for legacy_value, target_value in mapping.items():
        conn.execute(
            """
            UPDATE project_cards
            SET document_set_type = ?
            WHERE document_set_type = ?
            """,
            (target_value, legacy_value),
        )
