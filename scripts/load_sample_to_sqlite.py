from __future__ import annotations

import argparse
import hashlib
import json
import sqlite3
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from ovos_monitor.db.connection import connect_sqlite
from ovos_monitor.db.schema import initialize_schema


DEFAULT_DB_PATH = ROOT / "data" / "state" / "ovos_monitor.db"
SAMPLE_DIR = ROOT / "data" / "sample"


def main() -> int:
    parser = argparse.ArgumentParser(description="Load small M7 v2 sample data into SQLite.")
    parser.add_argument(
        "--db-path",
        default=str(DEFAULT_DB_PATH),
        help="Target SQLite path. Default: data/state/ovos_monitor.db",
    )
    parser.add_argument(
        "--reset",
        action="store_true",
        help="Delete the target SQLite database before loading the sample.",
    )
    parser.add_argument(
        "--include-expected-output",
        action="store_true",
        help="Also load expected ProjectCard/EvidencePack output from data/sample.",
    )
    args = parser.parse_args()

    db_path = Path(args.db_path)
    if args.reset:
        remove_sqlite_files(db_path)

    conn = connect_sqlite(str(db_path))
    try:
        initialize_schema(conn)
        load_sample(conn, include_expected_output=args.include_expected_output)
    finally:
        conn.close()

    print(f"Sample database ready: {db_path}")
    print("Loaded announcement ids: 900001, 900002")
    if args.include_expected_output:
        print("Expected ProjectCard/EvidencePack output was loaded.")
    else:
        print("Only source data was loaded; M7 v2 can build outputs in debug mode.")
    return 0


def remove_sqlite_files(db_path: Path) -> None:
    for suffix in ("", "-wal", "-shm"):
        path = Path(str(db_path) + suffix)
        if path.exists():
            path.unlink()


def load_sample(conn: sqlite3.Connection, *, include_expected_output: bool) -> None:
    now = datetime.now(UTC).isoformat()
    chunks = load_jsonl(SAMPLE_DIR / "source_chunks_sample.jsonl")
    cards = load_json(SAMPLE_DIR / "expected_project_cards.json")
    evidence = load_json(SAMPLE_DIR / "expected_evidence_pack.json")

    case_titles = {
        int(card["announcement_id"]): card["project_name"]["value"]
        for card in cards
    }
    case_customers = {
        int(card["announcement_id"]): (card.get("customer") or {}).get("value")
        for card in cards
    }

    for announcement_id, title in case_titles.items():
        conn.execute(
            """
            INSERT OR REPLACE INTO announcements (
                id, source_name, post_url, title, published_at, region, customer,
                logical_key, include_flag, include_reason, needs_refresh,
                refresh_reason, first_seen_at, last_changed_at, last_seen_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                announcement_id,
                "sample",
                f"https://example.test/ovos/sample/{announcement_id}",
                title,
                "2026-05-20",
                "sample",
                case_customers.get(announcement_id),
                f"sample:{announcement_id}",
                1,
                "sample fixture",
                0,
                None,
                now,
                now,
                now,
            ),
        )
        conn.execute(
            """
            INSERT OR REPLACE INTO monitoring_details (
                announcement_id, source_url, customer_details, activity_name,
                materials_url, material_identity_status, material_identity_score,
                material_identity_expected_title, material_identity_detected_title,
                material_identity_reason, material_identity_checked_at, parsed_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                announcement_id,
                f"https://example.test/ovos/sample/{announcement_id}",
                case_customers.get(announcement_id),
                title,
                f"https://example.test/ovos/sample/{announcement_id}/materials",
                "match",
                1.0,
                title,
                title,
                "sample fixture",
                now,
                now,
            ),
        )

    grouped: dict[int, list[dict[str, Any]]] = {}
    for row in chunks:
        grouped.setdefault(int(row["announcement_id"]), []).append(row)

    for announcement_id, rows in grouped.items():
        file_id = announcement_id * 10 + 1
        document_text_id = announcement_id * 10 + 2
        first = rows[0]
        file_name = first["file_name"]
        text_path = f"data/sample/{file_name}"
        full_text = "\n\n".join(str(row["text"]) for row in rows)
        conn.execute(
            """
            INSERT OR REPLACE INTO files (
                id, announcement_id, download_id, file_name, file_path, file_ext,
                pages, file_hash, score, exclude_flag, exclude_reason,
                extracted_path, indexed_flag, created_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                file_id,
                announcement_id,
                None,
                file_name,
                text_path,
                ".txt",
                max(int(row.get("page_end") or 1) for row in rows),
                sha1_text(full_text),
                1.0,
                0,
                None,
                text_path,
                0,
                now,
            ),
        )
        conn.execute(
            """
            INSERT OR REPLACE INTO document_texts (
                id, announcement_id, file_id, document_name, document_path,
                raw_text_path, clean_text_path, page_count, parse_status,
                has_text, is_scanned, is_relevant, relevance_score,
                document_type, document_role_rank, project_scope_hint,
                profile_hint, classification_confidence, classification_reason,
                created_at, updated_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                document_text_id,
                announcement_id,
                file_id,
                file_name,
                text_path,
                text_path,
                text_path,
                max(int(row.get("page_end") or 1) for row in rows),
                "parsed",
                1,
                0,
                1,
                1.0,
                "pz",
                "primary",
                None,
                None,
                "high",
                "sample fixture",
                now,
                now,
            ),
        )

        conn.execute(
            "DELETE FROM source_chunks WHERE announcement_id = ?",
            (announcement_id,),
        )
        for row in rows:
            chunk_index = int(row["chunk_index"])
            text = str(row["text"])
            conn.execute(
                """
                INSERT INTO source_chunks (
                    source_id, announcement_id, document_text_id, file_id,
                    file_name, document_type, document_role_rank, document_set_type,
                    section_path, page_start, page_end, chunk_index, chunk_hash,
                    chunk_kind, extraction_source, retrieval_scope, indexing_tier,
                    table_role, chunking_profile, embedding_version, topic_hint,
                    text_quality_flags_json, text, weaviate_collection,
                    weaviate_object_id, weaviate_indexed_at, weaviate_index_error,
                    created_at, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    row["source_id"],
                    announcement_id,
                    document_text_id,
                    file_id,
                    file_name,
                    "pz",
                    "primary",
                    "project_documentation",
                    row.get("section_path"),
                    row.get("page_start"),
                    row.get("page_end"),
                    chunk_index,
                    sha1_text(text),
                    "text",
                    "sample",
                    "card_core",
                    "active",
                    None,
                    "local_v3_controlled",
                    "local_v3_controlled_bge_m3",
                    None,
                    "[]",
                    text,
                    "OvosSourceChunkLocalV3Controlled",
                    f"sample-object-{row['source_id']}",
                    now,
                    None,
                    now,
                    now,
                ),
            )

    conn.execute("DELETE FROM evidence_items WHERE announcement_id IN (900001, 900002)")
    conn.execute("DELETE FROM project_cards_v2 WHERE announcement_id IN (900001, 900002)")
    conn.execute("DELETE FROM answer_evidence_packs WHERE announcement_id IN (900001, 900002)")
    if include_expected_output:
        insert_expected_output(conn, cards, evidence, now)
    conn.commit()


def insert_expected_output(
    conn: sqlite3.Connection,
    cards: list[dict[str, Any]],
    evidence: list[dict[str, Any]],
    now: str,
) -> None:
    evidence_refs_by_case: dict[int, list[str]] = {}
    for item in evidence:
        announcement_id = project_to_announcement_id(str(item["project_id"]))
        evidence_refs_by_case.setdefault(announcement_id, []).append(str(item["evidence_id"]))
        source_row = conn.execute(
            "SELECT file_id, document_type, document_role_rank, document_set_type, section_path, page_start, page_end, chunk_kind FROM source_chunks WHERE source_id = ?",
            (item["source_id"],),
        ).fetchone()
        if source_row is None:
            raise ValueError(f"Unknown source_id in expected evidence: {item['source_id']}")
        conn.execute(
            """
            INSERT OR REPLACE INTO evidence_items (
                evidence_id, announcement_id, source_id, context_source_ids_json,
                file_id, document_type, document_role_rank, document_set_type,
                section_path, page_start, page_end, chunk_kind, evidence_type,
                field, topic, quote, brief, extracted_value_json,
                normalized_value_json, confidence, importance, extraction_method,
                model_name, validation_status, validation_errors_json,
                created_at, updated_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                item["evidence_id"],
                announcement_id,
                item["source_id"],
                json.dumps([item["source_id"]], ensure_ascii=False),
                source_row["file_id"],
                source_row["document_type"],
                source_row["document_role_rank"],
                source_row["document_set_type"],
                source_row["section_path"],
                source_row["page_start"],
                source_row["page_end"],
                source_row["chunk_kind"],
                "card_field",
                item.get("field"),
                None,
                item["quote"],
                item["quote"],
                json.dumps(item.get("extracted_value"), ensure_ascii=False),
                json.dumps(item.get("extracted_value"), ensure_ascii=False),
                item.get("confidence", "high"),
                "high",
                "sample_expected",
                "sample",
                item.get("validation_status", "valid"),
                "[]",
                now,
                now,
            ),
        )

    for card in cards:
        announcement_id = int(card["announcement_id"])
        evidence_refs = evidence_refs_by_case.get(announcement_id, [])
        conn.execute(
            """
            INSERT OR REPLACE INTO project_cards_v2 (
                announcement_id, project_name_json, customer_json, port_json,
                object_location_json, object_type_json, work_type_json,
                cargo_type_json, total_capacity_json, cargo_capacities_json,
                document_set_type, status, review_reasons_json,
                evidence_refs_json, created_at, updated_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                announcement_id,
                json.dumps(card.get("project_name"), ensure_ascii=False),
                json.dumps(card.get("customer"), ensure_ascii=False),
                json.dumps(card.get("port_or_location"), ensure_ascii=False),
                json.dumps(None, ensure_ascii=False),
                json.dumps(card.get("object_type"), ensure_ascii=False),
                json.dumps(card.get("work_type"), ensure_ascii=False),
                json.dumps(card.get("cargo_type"), ensure_ascii=False),
                json.dumps(card.get("total_capacity"), ensure_ascii=False),
                json.dumps(card.get("cargo_capacities"), ensure_ascii=False),
                "project_documentation",
                card.get("status", "verified"),
                "[]",
                json.dumps(evidence_refs, ensure_ascii=False),
                now,
                now,
            ),
        )
        conn.execute(
            """
            INSERT OR REPLACE INTO answer_evidence_packs (
                announcement_id, status, global_notes_json, evidence_refs_json,
                created_at, updated_at
            )
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                announcement_id,
                "verified",
                json.dumps(["sample expected output"], ensure_ascii=False),
                json.dumps(evidence_refs, ensure_ascii=False),
                now,
                now,
            ),
        )


def project_to_announcement_id(project_id: str) -> int:
    if project_id == "sample_terminal_001":
        return 900001
    if project_id == "sample_dredging_001":
        return 900002
    raise ValueError(f"Unknown sample project_id: {project_id}")


def load_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def load_jsonl(path: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    with path.open(encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if line:
                rows.append(json.loads(line))
    return rows


def sha1_text(text: str) -> str:
    return hashlib.sha1(text.encode("utf-8")).hexdigest()


if __name__ == "__main__":
    raise SystemExit(main())
