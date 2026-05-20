from __future__ import annotations

import re
import sqlite3
from dataclasses import dataclass
from datetime import UTC, datetime


MISMATCH_STATUS = "mismatch"
WEAK_MATCH_STATUS = "weak_match"
MATCHED_STATUS = "matched"
UNKNOWN_STATUS = "unknown"

GENERIC_TITLE_TOKENS = {
    "материал",
    "материалы",
    "оценка",
    "воздействия",
    "окружающую",
    "среду",
    "овос",
    "проектная",
    "документация",
    "раздел",
    "том",
    "строительство",
    "реконструкция",
    "объект",
    "объекта",
    "деятельность",
    "намечаемой",
    "хозяйственной",
    "иная",
    "иной",
    "морской",
    "порт",
}


@dataclass(frozen=True)
class MaterialIdentityResult:
    announcement_id: int
    status: str
    score: float | None
    expected_title: str | None
    detected_title: str | None
    reason: str


def evaluate_and_store_material_identity(conn: sqlite3.Connection, announcement_id: int) -> MaterialIdentityResult:
    result = evaluate_material_identity(conn, announcement_id)
    store_material_identity(conn, result)
    return result


def evaluate_material_identity(conn: sqlite3.Connection, announcement_id: int) -> MaterialIdentityResult:
    expected_candidates = load_expected_title_candidates(conn, announcement_id)
    expected_title = expected_candidates[0] if expected_candidates else None
    detected_title = load_detected_title(conn, announcement_id)
    expected_customer = load_expected_customer(conn, announcement_id)

    if not expected_candidates:
        return MaterialIdentityResult(
            announcement_id=announcement_id,
            status=UNKNOWN_STATUS,
            score=None,
            expected_title=None,
            detected_title=detected_title,
            reason="expected_project_title_missing",
        )
    if not detected_title:
        return MaterialIdentityResult(
            announcement_id=announcement_id,
            status=UNKNOWN_STATUS,
            score=None,
            expected_title=expected_title,
            detected_title=None,
            reason="detected_project_title_missing",
        )

    scored_titles = [(title_similarity(candidate, detected_title), candidate) for candidate in expected_candidates]
    score, matched_expected_title = max(scored_titles, key=lambda item: item[0])
    expected_title = matched_expected_title or expected_title
    customer_hit = bool(expected_customer and normalize_text(expected_customer) in normalize_text(detected_title))
    if score >= 0.35 or customer_hit:
        status = MATCHED_STATUS
        reason = "title_tokens_matched" if score >= 0.35 else "customer_matched"
    elif score >= 0.18:
        status = WEAK_MATCH_STATUS
        reason = "weak_title_token_overlap"
    else:
        status = MISMATCH_STATUS
        reason = "expected_title_not_found_in_downloaded_materials"
    return MaterialIdentityResult(
        announcement_id=announcement_id,
        status=status,
        score=round(score, 4),
        expected_title=expected_title,
        detected_title=detected_title,
        reason=reason,
    )


def store_material_identity(conn: sqlite3.Connection, result: MaterialIdentityResult) -> None:
    now = datetime.now(UTC).isoformat()
    conn.execute(
        """
        UPDATE monitoring_details
        SET material_identity_status = ?,
            material_identity_score = ?,
            material_identity_expected_title = ?,
            material_identity_detected_title = ?,
            material_identity_reason = ?,
            material_identity_checked_at = ?,
            manual_review_status = CASE
                WHEN ? = 'mismatch' THEN 'material_mismatch'
                ELSE manual_review_status
            END,
            manual_review_comment = CASE
                WHEN ? = 'mismatch' THEN ?
                ELSE manual_review_comment
            END
        WHERE announcement_id = ?
        """,
        (
            result.status,
            result.score,
            result.expected_title,
            result.detected_title,
            result.reason,
            now,
            result.status,
            result.status,
            build_manual_review_comment(result),
            int(result.announcement_id),
        ),
    )


def build_manual_review_comment(result: MaterialIdentityResult) -> str:
    return (
        "Downloaded materials may belong to another project. "
        f"Expected: {result.expected_title or ''}. "
        f"Detected: {result.detected_title or ''}. "
        f"Score: {result.score}."
    )


def load_expected_title(conn: sqlite3.Connection, announcement_id: int) -> str | None:
    candidates = load_expected_title_candidates(conn, announcement_id)
    return candidates[0] if candidates else None


def load_expected_title_candidates(conn: sqlite3.Connection, announcement_id: int) -> list[str]:
    row = conn.execute(
        """
        SELECT
            a.title AS announcement_title,
            md.activity_name,
            md.activity_name_candidate,
            md.materials_match_title
        FROM announcements a
        LEFT JOIN monitoring_details md ON md.announcement_id = a.id
        WHERE a.id = ?
        """,
        (int(announcement_id),),
    ).fetchone()
    if row is None:
        return []
    values_by_key: dict[str, str] = {}
    for key in ("announcement_title", "materials_match_title", "activity_name", "activity_name_candidate"):
        value = clean_title(row[key])
        if value and len(title_tokens(value)) >= 3:
            values_by_key[key] = value

    prioritized: list[str] = []
    for key in ("announcement_title", "materials_match_title"):
        value = values_by_key.get(key)
        if value:
            prioritized.append(value)
    for key in ("activity_name", "activity_name_candidate"):
        value = values_by_key.get(key)
        if value and not is_low_specificity_expected_title(value):
            prioritized.append(value)
    for key in ("activity_name", "activity_name_candidate"):
        value = values_by_key.get(key)
        if value and is_low_specificity_expected_title(value):
            prioritized.append(value)

    seen: set[str] = set()
    output: list[str] = []
    for value in prioritized:
        normalized = normalize_text(value)
        if normalized in seen:
            continue
        seen.add(normalized)
        output.append(value)
    if output:
        return output
    fallback = clean_title(row["announcement_title"])
    return [fallback] if fallback else []


def is_low_specificity_expected_title(value: str | None) -> bool:
    tokens = title_tokens(value or "")
    if len(tokens) <= 3:
        return True
    normalized = normalize_text(value)
    specific_markers = (
        "строительств",
        "реконструкц",
        "модернизац",
        "техническое перевооруж",
        "расширен",
        "терминал",
        "комплекс",
        "причал",
        "акватор",
        "берегоукреп",
        "логист",
    )
    generic_activity_markers = ("перевалк", "перегрузк", "хранени", "отгрузк", "погрузк")
    return any(marker in normalized for marker in generic_activity_markers) and not any(
        marker in normalized for marker in specific_markers
    )


def load_expected_customer(conn: sqlite3.Connection, announcement_id: int) -> str | None:
    row = conn.execute(
        """
        SELECT COALESCE(md.customer_details, md.customer_details_candidate, a.customer) AS customer
        FROM announcements a
        LEFT JOIN monitoring_details md ON md.announcement_id = a.id
        WHERE a.id = ?
        """,
        (int(announcement_id),),
    ).fetchone()
    if row is None:
        return None
    return clean_title(row["customer"])


def load_detected_title(conn: sqlite3.Connection, announcement_id: int) -> str | None:
    rows = conn.execute(
        """
        SELECT text
        FROM source_chunks
        WHERE announcement_id = ?
        ORDER BY
            CASE WHEN chunk_kind = 'title_page' THEN 0 ELSE 1 END,
            CASE WHEN document_role_rank = 'primary' THEN 0 ELSE 1 END,
            file_id,
            chunk_index
        LIMIT 8
        """,
        (int(announcement_id),),
    ).fetchall()
    text = "\n".join(str(row["text"] or "") for row in rows)
    return extract_detected_project_title(text) or clean_title(text[:800])


def extract_detected_project_title(text: str) -> str | None:
    compact = clean_spaces(text)
    quote_patterns = [
        r"(?:Наименование объекта|Объектом.*?является проект|по объекту|объекта:)\s*[«\"]([^»\"]{20,260})[»\"]",
        r"[«\"]([^»\"]{20,260}(?:реконструкц|строительств|эксплуатац|терминал|комплекс|причал|\bпорт\b|берегоукреп|акватор|логист)[^»\"]{0,160})[»\"]",
    ]
    for pattern in quote_patterns:
        match = re.search(pattern, compact, flags=re.IGNORECASE)
        if match and is_project_title_candidate(match.group(1)):
            return clean_title(match.group(1))
    lines = [clean_title(line) for line in text.splitlines()]
    candidates = [
        line
        for line in lines
        if line
        and 20 <= len(line) <= 260
        and is_project_title_candidate(line)
    ]
    return candidates[0] if candidates else None


def is_project_title_candidate(text: str | None) -> bool:
    value = normalize_text(text)
    if not value:
        return False
    if re.search(r"\b(?:сро|родос|институт|нии|проектировщик|разработчик)\b", value) and not re.search(
        r"\b(?:реконструкц|строительств|эксплуатац|объект|терминал|комплекс|причал|порт|акватор|берегоукреп)\b",
        value,
    ):
        return False
    return bool(
        re.search(
            r"\b(?:реконструкц|строительств|эксплуатац|терминал|комплекс|причал|порт|акватор|берегоукреп|логист)\b",
            value,
        )
    )


def title_similarity(expected: str, detected: str) -> float:
    expected_tokens = set(title_tokens(expected))
    detected_tokens = set(title_tokens(detected))
    if not expected_tokens or not detected_tokens:
        return 0.0
    return len(expected_tokens & detected_tokens) / len(expected_tokens)


def title_tokens(text: str) -> list[str]:
    tokens = re.findall(r"[a-zа-яё0-9]{4,}", normalize_text(text), flags=re.IGNORECASE)
    return [token for token in tokens if token not in GENERIC_TITLE_TOKENS]


def normalize_text(text: str | None) -> str:
    text = str(text or "").lower().replace("ё", "е")
    return clean_spaces(text)


def clean_title(text: str | None) -> str | None:
    value = clean_spaces(str(text or ""))
    return value or None


def clean_spaces(text: str) -> str:
    return re.sub(r"\s+", " ", text).strip(" \t\r\n\"'«»")
