from __future__ import annotations

import hashlib
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

from ovos_monitor.db import SourceChunkRecord

DEFAULT_TARGET_CHARS = 950
DEFAULT_MAX_CHARS = 1600
DEFAULT_MIN_MERGE_CHARS = 280
DEFAULT_TABLE_MAX_CHARS = 4000
DEFAULT_TABLE_ROW_GROUP_CHARS = 3200
DEFAULT_TITLE_PAGE_MAX_CHARS = 2200
DEFAULT_TOC_MAX_CHARS = 4000


@dataclass
class TextBlock:
    kind: str
    text: str


@dataclass
class ChunkCandidate:
    text: str
    section_path: str | None
    chunk_kind: str
    extraction_source: str = "parsed_text"
    retrieval_scope: str | None = None
    indexing_tier: str | None = None
    table_role: str | None = None


def build_source_chunk_records(
    *,
    announcement_id: int,
    document_text_id: int,
    file_id: int,
    file_name: str,
    text: str,
    document_type: str | None,
    document_role_rank: str | None,
    document_set_type: str | None = None,
    target_chars: int = DEFAULT_TARGET_CHARS,
    max_chars: int = DEFAULT_MAX_CHARS,
    min_merge_chars: int = DEFAULT_MIN_MERGE_CHARS,
    long_paragraph_split_chars: int = DEFAULT_MAX_CHARS,
    table_max_chars: int = DEFAULT_TABLE_MAX_CHARS,
    table_row_group_chars: int = DEFAULT_TABLE_ROW_GROUP_CHARS,
    title_page_max_chars: int = DEFAULT_TITLE_PAGE_MAX_CHARS,
    toc_max_chars: int = DEFAULT_TOC_MAX_CHARS,
    include_section_path_in_text: bool = False,
    chunking_profile: str = "legacy_v1",
    embedding_version: str | None = None,
    created_at: str | None = None,
) -> list[SourceChunkRecord]:
    clean_text = normalize_source_text(text)
    if not clean_text:
        return []

    created = created_at or datetime.now(UTC).isoformat()
    chunks: list[ChunkCandidate] = []
    current_parts: list[str] = []
    current_section: str | None = None
    active_section: str | None = None
    pending_heading: str | None = None
    section_stack: list[tuple[int, str]] = []

    def flush() -> None:
        nonlocal current_parts, current_section
        chunk_text = "\n\n".join(part for part in current_parts if part).strip()
        if chunk_text:
            chunks.append(
                ChunkCandidate(
                    text=with_section_prefix(chunk_text, current_section, include_section_path_in_text),
                    section_path=current_section,
                    chunk_kind="text_block",
                )
            )
        current_parts = []
        current_section = None

    title_text, body_text = split_title_page(clean_text, max_chars=title_page_max_chars)
    if title_text:
        chunks.append(
            ChunkCandidate(
                text=title_text,
                section_path="Титульный лист",
                chunk_kind="title_page",
            )
        )

    for block in split_text_blocks(body_text):
        if block.kind == "heading":
            flush()
            active_section = update_section_stack(section_stack, block.text)
            pending_heading = active_section
            continue
        if block.kind == "toc":
            flush()
            for toc_text in split_by_size(block.text, max_chars=toc_max_chars):
                chunks.append(
                    ChunkCandidate(
                        text=with_section_prefix(toc_text, "Содержание", include_section_path_in_text),
                        section_path="Содержание",
                        chunk_kind="toc",
                    )
                )
            continue
        if block.kind == "table":
            flush()
            for table_text in build_table_chunk_texts(
                block.text,
                section_path=active_section,
                max_chars=table_max_chars,
                row_group_chars=table_row_group_chars,
                include_section_path_in_text=include_section_path_in_text,
            ):
                chunks.append(
                    ChunkCandidate(
                        text=table_text,
                        section_path=active_section,
                        chunk_kind="table",
                    )
                )
            continue

        body_parts = split_long_block(block.text, max_chars=min(max_chars, long_paragraph_split_chars))
        for body_part in body_parts:
            part = f"{pending_heading}\n{body_part}" if pending_heading else body_part
            pending_heading = None
            part_section = active_section
            if current_parts and current_section != part_section:
                flush()
            if current_parts and current_text_len(current_parts) < min_merge_chars and part_section == current_section:
                current_parts.append(part)
                continue
            if current_parts and current_text_len(current_parts) + len(part) + 2 > max_chars:
                flush()
            if not current_parts:
                current_section = part_section
            current_parts.append(part)
            if current_text_len(current_parts) >= target_chars and ends_with_sentence_boundary(part):
                flush()

    flush()
    if not chunks:
        chunks = [
            ChunkCandidate(
                text=clean_text[:max_chars].strip(),
                section_path=None,
                chunk_kind=infer_chunk_kind(clean_text[:max_chars].strip(), index=0, section_path=None),
            )
        ]
    chunks = dedupe_chunk_candidates(
        [chunk for chunk in chunks if not is_noise_chunk(chunk.text, chunk.section_path)]
    )

    return records_from_chunk_candidates(
        chunks,
        announcement_id=announcement_id,
        document_text_id=document_text_id,
        file_id=file_id,
        file_name=file_name,
        document_type=document_type,
        document_role_rank=document_role_rank,
        document_set_type=document_set_type,
        chunking_profile=chunking_profile,
        embedding_version=embedding_version,
        created=created,
    )


def records_from_chunk_candidates(
    chunks: list[ChunkCandidate],
    *,
    announcement_id: int,
    document_text_id: int,
    file_id: int,
    file_name: str,
    document_type: str | None,
    document_role_rank: str | None,
    document_set_type: str | None,
    chunking_profile: str,
    embedding_version: str | None,
    created: str,
) -> list[SourceChunkRecord]:
    records: list[SourceChunkRecord] = []
    for index, chunk in enumerate(chunks):
        chunk_index_value = profile_chunk_index(index, chunking_profile)
        chunk_text = chunk.text
        section_path = chunk.section_path
        table_role = chunk.table_role or infer_table_role(chunk_text, section_path, chunk.chunk_kind)
        retrieval_scope = chunk.retrieval_scope or infer_retrieval_scope(
            chunk_text,
            section_path=section_path,
            chunk_kind=chunk.chunk_kind,
            extraction_source=chunk.extraction_source,
            table_role=table_role,
        )
        if table_role == "table_noise":
            retrieval_scope = "noise_or_low_value"
        indexing_tier = chunk.indexing_tier or retrieval_scope
        if retrieval_scope == "noise_or_low_value":
            indexing_tier = "noise_or_low_value"
        chunk_hash = hashlib.sha1(
            f"{chunking_profile}\0{chunk_text}".encode("utf-8", errors="ignore")
        ).hexdigest()
        short_hash = chunk_hash[:12]
        id_prefix = f"src_{int(announcement_id)}_{int(file_id)}"
        if chunking_profile and chunking_profile != "legacy_v1":
            safe_profile = re.sub(r"[^A-Za-z0-9_]+", "_", chunking_profile).strip("_") or "profile"
            id_prefix = f"src_{safe_profile}_{int(announcement_id)}_{int(file_id)}"
        records.append(
            SourceChunkRecord(
                source_id=f"{id_prefix}_{chunk_index_value}_{short_hash}",
                announcement_id=int(announcement_id),
                document_text_id=int(document_text_id),
                file_id=int(file_id),
                file_name=file_name or "",
                document_type=document_type,
                document_role_rank=document_role_rank,
                document_set_type=document_set_type,
                section_path=section_path,
                page_start=None,
                page_end=None,
                chunk_index=chunk_index_value,
                chunk_hash=chunk_hash,
                chunk_kind=chunk.chunk_kind or infer_chunk_kind(chunk_text, index=index, section_path=section_path),
                extraction_source=chunk.extraction_source,
                retrieval_scope=retrieval_scope,
                indexing_tier=indexing_tier,
                table_role=table_role,
                chunking_profile=chunking_profile,
                embedding_version=embedding_version,
                topic_hint=infer_topic_hint(chunk_text, section_path),
                text_quality_flags_json=infer_text_quality_flags(chunk_text),
                text=chunk_text,
                created_at=created,
                updated_at=created,
            )
        )
    return records


def profile_chunk_index(index: int, chunking_profile: str | None) -> int:
    if chunking_profile == "local_v3_controlled":
        return 3_000_000 + int(index)
    return int(index)


def build_controlled_source_chunk_records(
    *,
    announcement_id: int,
    document_text_id: int,
    file_id: int,
    file_name: str,
    text: str,
    fragments: Sequence[Mapping[str, object]] = (),
    document_type: str | None,
    document_role_rank: str | None,
    document_set_type: str | None = None,
    target_chars: int = DEFAULT_TARGET_CHARS,
    max_chars: int = DEFAULT_MAX_CHARS,
    min_merge_chars: int = DEFAULT_MIN_MERGE_CHARS,
    long_paragraph_split_chars: int = DEFAULT_MAX_CHARS,
    table_max_chars: int = DEFAULT_TABLE_MAX_CHARS,
    table_row_group_chars: int = DEFAULT_TABLE_ROW_GROUP_CHARS,
    title_page_max_chars: int = DEFAULT_TITLE_PAGE_MAX_CHARS,
    toc_max_chars: int = DEFAULT_TOC_MAX_CHARS,
    include_section_path_in_text: bool = False,
    chunking_profile: str = "local_v3_controlled",
    embedding_version: str | None = None,
    created_at: str | None = None,
) -> list[SourceChunkRecord]:
    clean_text = normalize_source_text(text)
    if not clean_text and not fragments:
        return []
    created = created_at or datetime.now(UTC).isoformat()
    chunks: list[ChunkCandidate] = []

    title_text, body_text = split_title_page(clean_text, max_chars=title_page_max_chars)
    if title_text:
        chunks.append(
            ChunkCandidate(
                text=title_text,
                section_path="Титульный лист",
                chunk_kind="title_page",
                extraction_source="title_page",
                retrieval_scope="card_core",
                indexing_tier="card_core",
            )
        )

    chunks.extend(
        chunk_candidates_from_fragments(
            fragments,
            max_chars=max_chars,
            table_max_chars=table_max_chars,
            table_row_group_chars=table_row_group_chars,
            include_section_path_in_text=include_section_path_in_text,
        )
    )
    chunks.extend(
        selected_section_chunk_candidates(
            body_text or clean_text,
            max_chars=max_chars,
            table_max_chars=table_max_chars,
            table_row_group_chars=table_row_group_chars,
            toc_max_chars=toc_max_chars,
            include_section_path_in_text=include_section_path_in_text,
        )
    )

    chunks = dedupe_chunk_candidates(
        [chunk for chunk in chunks if not is_noise_chunk(chunk.text, chunk.section_path)]
    )
    return records_from_chunk_candidates(
        chunks,
        announcement_id=announcement_id,
        document_text_id=document_text_id,
        file_id=file_id,
        file_name=file_name,
        document_type=document_type,
        document_role_rank=document_role_rank,
        document_set_type=document_set_type,
        chunking_profile=chunking_profile,
        embedding_version=embedding_version,
        created=created,
    )


def chunk_candidates_from_fragments(
    fragments: Sequence[Mapping[str, object]],
    *,
    max_chars: int,
    table_max_chars: int,
    table_row_group_chars: int,
    include_section_path_in_text: bool,
) -> list[ChunkCandidate]:
    output: list[ChunkCandidate] = []
    for fragment in sorted(fragments, key=lambda item: int(fragment_value(item, "fragment_index") or 0)):
        if int(fragment_value(fragment, "is_duplicate") or 0):
            continue
        fragment_role = str(fragment_value(fragment, "fragment_role") or "").strip().lower()
        evidence_priority = str(fragment_value(fragment, "evidence_priority") or "").strip().lower()
        if fragment_role in {"noise", "background"} or evidence_priority in {"exclude", "noise"}:
            continue
        text = normalize_source_text(str(fragment_value(fragment, "fragment_text") or ""))
        if not text:
            continue
        section_path = controlled_fragment_section_path(fragment)
        topic = str(fragment_value(fragment, "topic_primary") or "")
        fragment_kind = str(fragment_value(fragment, "fragment_kind") or "")
        fragment_format = str(fragment_value(fragment, "fragment_format") or "")
        chunk_kind = "table" if fragment_format == "table" or is_table_like(text) else "text_block"
        extraction_source = "table" if chunk_kind == "table" else "legacy_fragment"
        if chunk_kind == "table":
            parts = build_table_chunk_texts(
                text,
                section_path=section_path,
                max_chars=table_max_chars,
                row_group_chars=table_row_group_chars,
                include_section_path_in_text=include_section_path_in_text,
            )
        else:
            parts = split_long_block(text, max_chars=max_chars)
        for part in parts:
            part_text = with_section_prefix(part, section_path, include_section_path_in_text)
            table_role = infer_table_role(part_text, section_path, chunk_kind)
            retrieval_scope = fragment_retrieval_scope(
                part_text,
                topic=topic,
                fragment_kind=fragment_kind,
                chunk_kind=chunk_kind,
                table_role=table_role,
            )
            output.append(
                ChunkCandidate(
                    text=part_text,
                    section_path=section_path,
                    chunk_kind=chunk_kind,
                    extraction_source=extraction_source,
                    retrieval_scope=retrieval_scope,
                    indexing_tier=retrieval_scope,
                    table_role=table_role,
                )
            )
    return output


def controlled_fragment_section_path(fragment: Mapping[str, object]) -> str | None:
    topic = str(fragment_value(fragment, "topic_primary") or "").strip()
    reason = str(fragment_value(fragment, "selection_reason") or "").strip()
    kind = str(fragment_value(fragment, "fragment_kind") or "").strip()
    parts = [part for part in (topic, reason, kind) if part]
    return " / ".join(parts[:3]) or None


def fragment_value(fragment: Mapping[str, object], key: str) -> object | None:
    if hasattr(fragment, "keys") and key in fragment.keys():
        return fragment[key]  # type: ignore[index]
    return fragment.get(key)


def fragment_retrieval_scope(
    text: str,
    *,
    topic: str,
    fragment_kind: str,
    chunk_kind: str,
    table_role: str | None,
) -> str:
    normalized_topic = (topic or "").strip()
    if table_role == "table_noise":
        return "noise_or_low_value"
    if normalized_topic in {"project_identity", "customer", "object_location", "cargo", "capacity"}:
        return "card_core"
    if normalized_topic in {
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
    }:
        return "answer_core"
    if fragment_kind in {"title_page", "first_page"}:
        return "card_core"
    return infer_retrieval_scope(
        text,
        section_path=normalized_topic or None,
        chunk_kind=chunk_kind,
        extraction_source="legacy_fragment",
        table_role=table_role,
    )


def selected_section_chunk_candidates(
    text: str,
    *,
    max_chars: int,
    table_max_chars: int,
    table_row_group_chars: int,
    toc_max_chars: int,
    include_section_path_in_text: bool,
) -> list[ChunkCandidate]:
    output: list[ChunkCandidate] = []
    active_section: str | None = None
    section_stack: list[tuple[int, str]] = []
    pending_heading: str | None = None
    for block in split_text_blocks(text):
        if block.kind == "heading":
            active_section = update_section_stack(section_stack, block.text)
            pending_heading = active_section
            continue
        if block.kind == "toc":
            if is_selected_section(block.text, "Содержание"):
                for toc_text in split_by_size(block.text, max_chars=toc_max_chars):
                    output.append(
                        ChunkCandidate(
                            text=with_section_prefix(toc_text, "Содержание", include_section_path_in_text),
                            section_path="Содержание",
                            chunk_kind="toc",
                            extraction_source="toc",
                            retrieval_scope="noise_or_low_value",
                            indexing_tier="noise_or_low_value",
                        )
                    )
            continue
        if not is_selected_section(block.text, active_section):
            continue
        if block.kind == "table":
            for table_text in build_table_chunk_texts(
                block.text,
                section_path=active_section,
                max_chars=table_max_chars,
                row_group_chars=table_row_group_chars,
                include_section_path_in_text=include_section_path_in_text,
            ):
                table_role = infer_table_role(table_text, active_section, "table")
                retrieval_scope = infer_retrieval_scope(
                    table_text,
                    section_path=active_section,
                    chunk_kind="table",
                    extraction_source="parsed_section",
                    table_role=table_role,
                )
                output.append(
                    ChunkCandidate(
                        text=table_text,
                        section_path=active_section,
                        chunk_kind="table",
                        extraction_source="table",
                        retrieval_scope=retrieval_scope,
                        indexing_tier=retrieval_scope,
                        table_role=table_role,
                    )
                )
            pending_heading = None
            continue
        for part in split_long_block(block.text, max_chars=max_chars):
            part_text = f"{pending_heading}\n{part}" if pending_heading else part
            pending_heading = None
            sectioned = with_section_prefix(part_text, active_section, include_section_path_in_text)
            retrieval_scope = infer_retrieval_scope(
                sectioned,
                section_path=active_section,
                chunk_kind="text_block",
                extraction_source="parsed_section",
                table_role=None,
            )
            output.append(
                ChunkCandidate(
                    text=sectioned,
                    section_path=active_section,
                    chunk_kind="text_block",
                    extraction_source="parsed_section",
                    retrieval_scope=retrieval_scope,
                    indexing_tier=retrieval_scope,
                )
            )
    return output


def is_selected_section(text: str, section_path: str | None) -> bool:
    lower = f"{section_path or ''}\n{text}".lower()
    include_markers = (
        "сведения о заказчике",
        "место расположения",
        "место размещения",
        "акватория",
        "морской порт",
        "описание планируемой",
        "описание намечаемой",
        "основные проектные решения",
        "технологические решения",
        "состав проекта",
        "состав объекта",
        "проектируемые сооружения",
        "номенклатура грузов",
        "грузооборот",
        "проектная мощность",
        "производительность",
        "характеристика причал",
        "характеристика склад",
        "железнодорож",
        "конвейер",
        "оборудование",
        "дноуглуб",
    )
    exclude_markers = (
        "общественные обсуждения",
        "компенсационные",
        "загрязняющ",
        "отход",
        "выброс",
        "сброс",
        "норматив",
    )
    return any(marker in lower for marker in include_markers) and not (
        sum(1 for marker in exclude_markers if marker in lower) >= 2
    )


def normalize_source_text(text: str) -> str:
    lines = [normalize_source_line(line) for line in (text or "").replace("\r", "\n").splitlines()]
    clean_lines: list[str] = []
    previous_blank = False
    for line in lines:
        if not line:
            if not previous_blank:
                clean_lines.append("")
            previous_blank = True
            continue
        clean_lines.append(line)
        previous_blank = False
    return "\n".join(clean_lines).strip()


def normalize_source_line(line: str) -> str:
    clean = (line or "").replace("\t", " | ").strip()
    if not clean:
        return ""
    if looks_like_spaced_table_line(clean):
        clean = re.sub(r"\s{2,}", " | ", clean)
    else:
        clean = re.sub(r"\s+", " ", clean)
    return clean.strip()


def looks_like_spaced_table_line(line: str) -> bool:
    if "|" in line or "\t" in line:
        return True
    if not re.search(r"\S\s{2,}\S", line):
        return False
    digit_count = len(re.findall(r"\d", line))
    unit_or_header = bool(
        re.search(
            r"\b(?:тыс\.?|млн|тонн|т/год|teu|дфэ|шт|ед\.?|м2|м3|наименование|единиц|значение|показатель)\b",
            line.lower(),
        )
    )
    return digit_count >= 2 or unit_or_header


def split_title_page(text: str, *, max_chars: int) -> tuple[str | None, str]:
    lines = text.splitlines()
    first_heading_index: int | None = None
    for index, line in enumerate(lines[:80]):
        if is_section_heading(line):
            first_heading_index = index
            break
    if first_heading_index is None or first_heading_index == 0:
        candidate = "\n".join(lines[: min(len(lines), 35)]).strip()
        if not is_title_page_candidate(candidate):
            return None, text
        return candidate[:max_chars].strip(), "\n".join(lines[len(candidate.splitlines()) :]).strip() or text

    prefix = "\n".join(lines[:first_heading_index]).strip()
    if not prefix or not is_title_page_candidate(prefix):
        return None, text
    title_text = prefix[:max_chars].strip()
    body = "\n".join(lines[first_heading_index:]).strip()
    return title_text, body


def is_title_page_candidate(text: str) -> bool:
    clean = re.sub(r"\s+", " ", text).strip()
    if len(clean) < 80:
        return False
    lower = clean.lower()
    markers = (
        "заказчик",
        "наименование объекта",
        "проектная документация",
        "оценка воздействия",
        "объект общественных обсуждений",
        "пояснительная записка",
        "техническое задание",
    )
    return sum(1 for marker in markers if marker in lower) >= 1


def split_text_blocks(text: str) -> list[TextBlock]:
    blocks: list[TextBlock] = []
    buffer: list[str] = []
    table_buffer: list[str] = []
    toc_buffer: list[str] = []

    def flush_buffer() -> None:
        nonlocal buffer
        if buffer:
            blocks.append(TextBlock(kind="body", text="\n".join(buffer).strip()))
            buffer = []

    def flush_table() -> None:
        nonlocal table_buffer
        if table_buffer:
            if len(table_buffer) >= 3:
                blocks.append(TextBlock(kind="table", text="\n".join(table_buffer).strip()))
            else:
                buffer.extend(table_buffer)
            table_buffer = []

    def flush_toc() -> None:
        nonlocal toc_buffer
        if toc_buffer:
            blocks.append(TextBlock(kind="toc", text="\n".join(toc_buffer).strip()))
            toc_buffer = []

    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line:
            flush_table()
            flush_toc()
            flush_buffer()
            continue
        if is_toc_line(line) or (toc_buffer and is_toc_continuation_line(line)):
            flush_table()
            flush_buffer()
            toc_buffer.append(line)
            continue
        if is_table_cluster_line(line) or (table_buffer and is_probable_table_continuation(line)):
            flush_toc()
            flush_buffer()
            table_buffer.append(line)
            continue
        if is_section_heading(line):
            flush_table()
            flush_toc()
            flush_buffer()
            blocks.append(TextBlock(kind="heading", text=line))
            continue
        flush_table()
        flush_toc()
        buffer.append(line)
    flush_table()
    flush_toc()
    flush_buffer()
    return blocks


def is_section_heading(line: str) -> bool:
    clean = line.strip()
    if len(clean) < 4 or len(clean) > 180:
        return False
    lower = clean.lower()
    if is_toc_line(clean):
        return False
    if clean.startswith(("-", "–", "—", "•")):
        return False
    if clean.endswith((",", ";", "-", "–")):
        return False
    if re.match(r"^(?:19|20)\d{2}\s+", clean):
        return False
    if re.search(r"\b\d+\s*(?:pcs|шт|ед\.?)\b", lower):
        return False
    if is_table_row_heading_candidate(clean):
        return False
    if is_stamp_or_code_line(clean):
        return False
    if looks_like_numbered_work_list_item(clean):
        return False
    numeric_heading_match = re.match(r"^(\d+(?:\.\d+){0,5})\.?\s+[A-ZА-ЯЁ]", clean)
    if numeric_heading_match:
        number_token = numeric_heading_match.group(1)
        first_number = int(number_token.split(".", 1)[0])
        tail = re.sub(r"^\d+(?:\.\d+){0,5}\.?\s+", "", clean)
        alpha_count = len(re.findall(r"[A-Za-zА-Яа-яЁё]", tail))
        if "." not in number_token and not has_heading_marker(lower):
            return False
        if number_token.startswith("0") and not has_heading_marker(lower):
            return False
        if first_number > 20 and not has_heading_marker(lower):
            return False
        return len(tail.split()) >= 2 and alpha_count >= 12
    heading_markers = (
        "сведения о заказчике",
        "место расположения",
        "место размещения",
        "основные проектные решения",
        "описание планируемой",
        "технологические решения",
        "проектная мощность",
        "номенклатура грузов",
        "характеристика причала",
    )
    if any(marker in lower for marker in heading_markers) and len(clean.split()) <= 12:
        return True
    return False


def has_heading_marker(lower: str) -> bool:
    markers = (
        "общие сведения",
        "основные проектные решения",
        "описание",
        "сведения",
        "характеристика",
        "технологические",
        "место",
        "мощность",
        "номенклатура",
        "грузооборот",
        "прогнозная оценка",
        "проектные решения",
        "состав проекта",
    )
    return any(marker in lower for marker in markers)


def looks_like_numbered_work_list_item(line: str) -> bool:
    clean = line.strip()
    lower = clean.lower()
    if not re.match(r"^\d+(?:\.\d+)?\.?\s+", clean):
        return False
    if re.search(r"\b(?:м2|м3|мм|см|кг|т|шт|ед\.?|квт|мпа|%)\b", lower):
        return True
    work_markers = (
        "устройство",
        "погружение",
        "установка",
        "монтаж",
        "демонтаж",
        "засыпка",
        "гидроизоляция",
        "сдача",
        "сварка",
        "подача",
        "разработка грунта",
        "планировка",
        "перевозка",
        "автомобиль",
        "кран",
        "экскаватор",
        "бульдозер",
        "вибратор",
        "домкрат",
    )
    if any(marker in lower for marker in work_markers):
        return True
    numeric_tokens = re.findall(r"(?<![A-Za-zА-Яа-яЁё])[-+]?\d+(?:[,.]\d+)?(?![A-Za-zА-Яа-яЁё])", clean)
    return len(numeric_tokens) >= 2 and len(clean.split()) <= 18


def parse_heading_level(line: str) -> int:
    clean = line.strip()
    match = re.match(r"^(\d+(?:\.\d+){0,5})\.?\s+", clean)
    if not match:
        return 1
    return match.group(1).count(".") + 1


def update_section_stack(stack: list[tuple[int, str]], line: str) -> str:
    heading = normalize_section_heading(line)
    level = parse_heading_level(line)
    while stack and stack[-1][0] >= level:
        stack.pop()
    stack.append((level, heading))
    return " / ".join(value for _, value in stack)


def with_section_prefix(text: str, section_path: str | None, include_section_path: bool) -> str:
    clean = text.strip()
    if not include_section_path or not section_path:
        return clean
    prefix = f"Раздел: {section_path}"
    if clean.lower().startswith(prefix.lower()):
        return clean
    return f"{prefix}\n{clean}".strip()


def is_toc_line(line: str) -> bool:
    clean = line.strip()
    if "." * 4 in clean:
        return True
    if re.match(r"^\d+(?:\.\d+)*\.?\s+.+?\s[-–—]\s*\d{1,4}$", clean):
        return True
    return bool(re.match(r"^\d+(?:\.\d+)*\.?\s+.+\s{2,}(?<![-A-Za-zА-Яа-яЁё])\d{1,4}$", clean))


def is_toc_continuation_line(line: str) -> bool:
    clean = line.strip()
    if len(clean) > 220:
        return False
    lower = clean.lower()
    if lower in {"содержание", "оглавление", "состав тома"}:
        return True
    return is_toc_line(clean)


def is_table_cluster_line(line: str) -> bool:
    clean = re.sub(r"\s+", " ", line).strip()
    lower = clean.lower()
    if not clean or len(clean) > 500:
        return False
    if "|" in clean and clean.count("|") >= 1:
        return True
    if re.match(r"^таблица\s+\d+", lower):
        return True
    if re.search(r"\b(?:наименование|показатель|единиц[аы]?|значение|количество|мощность|грузооборот)\b", lower):
        if re.search(r"\b(?:тыс\.?|млн|тонн|т/год|teu|дфэ|шт|ед\.?|м2|м3|%)\b", lower) or len(clean.split()) <= 10:
            return True
    numeric_tokens = re.findall(r"(?<![A-Za-zА-Яа-яЁё])[-+]?\d+(?:[,.]\d+)?(?![A-Za-zА-Яа-яЁё])", clean)
    unit_hit = bool(re.search(r"\b(?:тыс\.?|млн|тонн|т/год|teu|дфэ|шт|ед\.?|м2|м3|га|%)\b", lower))
    cargo_hit = bool(re.search(r"\b(?:груз|зерн|уголь|контейнер|нефтепродукт|удобрени|щебень|песок)\b", lower))
    return len(numeric_tokens) >= 2 and (unit_hit or cargo_hit or len(clean.split()) <= 16)


def is_probable_table_continuation(line: str) -> bool:
    if is_section_heading(line) or is_toc_line(line):
        return False
    return is_table_cluster_line(line)


def is_table_row_heading_candidate(line: str) -> bool:
    clean = re.sub(r"\s+", " ", line).strip()
    lower = clean.lower()
    if not re.match(r"^\d+(?:\.\d+){0,2}\s+\S+", clean):
        return False
    if re.search(r"\b(раздел|глава|подраздел|таблица|рисунок|схема)\b", lower):
        return False
    numeric_tokens = re.findall(r"(?<![A-Za-zА-Яа-яЁё])[-+]?\d+(?:[,.]\d+)?(?![A-Za-zА-Яа-яЁё])", clean)
    if len(numeric_tokens) >= 2 and len(clean.split()) <= 14:
        return True
    return bool(
        numeric_tokens
        and re.search(r"\b(?:pcs|шт|ед\.?|м2|м3|т/год|тыс\.?|млн|кг|га|%)\b", lower)
        and len(clean.split()) <= 12
    )


def is_stamp_or_code_line(line: str) -> bool:
    lower = line.lower()
    stamp_markers = ("изм", "кол", "лист", "№док", "подп", "дата", "инв", "взам")
    if sum(1 for marker in stamp_markers if marker in lower) >= 3:
        return True
    if "пд-" in lower and "лист" in lower:
        return True
    return False


def is_noise_chunk(text: str, section_path: str | None) -> bool:
    lines = [line for line in text.splitlines() if line.strip()]
    if lines and lines[0].lower().startswith("раздел:"):
        lines = lines[1:]
    clean = re.sub(r"\s+", " ", "\n".join(lines) if lines else text).strip()
    if not clean:
        return True
    if is_stamp_chunk(clean):
        return True
    if is_isolated_table_row_chunk(clean) and not infer_topic_hint(clean, None):
        return True
    if len(clean) >= 120:
        return False
    if infer_topic_hint(clean, None):
        return False
    if len(clean) < 60:
        return True
    lower = clean.lower()
    noise_markers = ("лист", "подп", "дата", "инв", "взам", "№док", "кол.уч", "пд-")
    if sum(1 for marker in noise_markers if marker in lower) >= 2:
        return True
    alpha_count = len(re.findall(r"[A-Za-zА-Яа-яЁё]", clean))
    digit_count = len(re.findall(r"\d", clean))
    return alpha_count < 12 and digit_count > 0


def dedupe_chunk_candidates(chunks: list[ChunkCandidate]) -> list[ChunkCandidate]:
    output: list[ChunkCandidate] = []
    seen: set[str] = set()
    for chunk in chunks:
        key = normalize_duplicate_chunk_key(chunk.text, chunk.section_path, chunk.chunk_kind)
        if key in seen:
            continue
        seen.add(key)
        output.append(chunk)
    return output


def normalize_duplicate_chunk_key(text: str, section_path: str | None, chunk_kind: str) -> str:
    clean = re.sub(r"\s+", " ", text or "").strip().lower()
    return f"{chunk_kind}|{section_path or ''}|{clean}"


def is_stamp_chunk(text: str) -> bool:
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    if not lines:
        return True
    lower = text.lower()
    stamp_markers = ("лист", "подп", "дата", "инв", "взам", "№док", "кол.уч", "изм.")
    marker_hits = sum(1 for marker in stamp_markers if marker in lower)
    if marker_hits >= 4 and len(text) < 180:
        return True
    if re.search(r"\b\w{2,8}-[А-ЯA-Z0-9-]{4,}\b", text) and "лист" in lower and len(text) < 120:
        return True
    stamp_like_lines = 0
    for line in lines:
        line_lower = line.lower()
        if line_lower in {"лист", "подп.", "подп", "дата", "инв. № подл.", "взам. инв. №", "№док.", "изм.", "кол.уч"}:
            stamp_like_lines += 1
        elif re.fullmatch(r"\d{1,4}", line_lower):
            stamp_like_lines += 1
    return len(lines) >= 4 and stamp_like_lines >= max(3, len(lines) - 1)


def is_isolated_table_row_chunk(text: str) -> bool:
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    if not lines or len(text) > 140:
        return False
    tableish = 0
    for line in lines:
        if is_table_row_heading_candidate(line):
            tableish += 1
        elif re.match(r"^\d+\s+\S+", line) and len(re.findall(r"\d", line)) >= 3:
            tableish += 1
    return tableish == len(lines)


def normalize_section_heading(line: str) -> str:
    return re.sub(r"\s+", " ", line).strip(" .")


def split_long_block(text: str, *, max_chars: int) -> list[str]:
    if len(text) <= max_chars:
        return [text]
    sentences = re.split(r"(?<=[.!?])\s+", text)
    parts: list[str] = []
    current: list[str] = []
    for sentence in sentences:
        if current and current_text_len(current) + len(sentence) + 1 > max_chars:
            parts.append(" ".join(current).strip())
            current = []
        if len(sentence) > max_chars:
            if current:
                parts.append(" ".join(current).strip())
                current = []
            parts.extend(split_by_size(sentence, max_chars=max_chars))
            continue
        current.append(sentence)
    if current:
        parts.append(" ".join(current).strip())
    return [part for part in parts if part]


def build_table_chunk_texts(
    text: str,
    *,
    section_path: str | None,
    max_chars: int,
    row_group_chars: int,
    include_section_path_in_text: bool,
) -> list[str]:
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    if not lines:
        return []

    caption: list[str] = []
    header: list[str] = []
    rows: list[str] = []
    for line in lines:
        lower = line.lower()
        if not header and (lower.startswith("таблица") or lower in {"наименование", "показатель"}):
            caption.append(line)
            continue
        if len(header) < 2 and (not rows) and is_table_header_line(line):
            header.append(line)
            continue
        rows.append(line)

    if not header and rows:
        header = [rows.pop(0)]
    prefix_lines = []
    if section_path:
        prefix_lines.append(f"Раздел: {section_path}")
    prefix_lines.extend(caption)
    prefix_lines.extend(header)
    prefix = "\n".join(dedupe_preserve_order(prefix_lines)).strip()
    full_text = "\n".join(part for part in (prefix, "\n".join(rows).strip()) if part).strip()
    if len(full_text) <= max_chars:
        return [full_text if include_section_path_in_text or not section_path else "\n".join(caption + header + rows).strip()]

    chunks: list[str] = []
    current_rows: list[str] = []
    for row in rows:
        probe = "\n".join(part for part in (prefix, "\n".join(current_rows + [row]).strip()) if part)
        if current_rows and len(probe) > row_group_chars:
            chunks.append("\n".join(part for part in (prefix, "\n".join(current_rows).strip()) if part).strip())
            current_rows = []
        current_rows.append(row)
    if current_rows:
        chunks.append("\n".join(part for part in (prefix, "\n".join(current_rows).strip()) if part).strip())
    if not include_section_path_in_text and section_path:
        chunks = [remove_section_prefix(chunk, section_path) for chunk in chunks]
    return [chunk for chunk in chunks if chunk]


def is_table_header_line(line: str) -> bool:
    lower = line.lower()
    if "|" in line:
        return True
    return bool(
        re.search(
            r"\b(?:наименование|показатель|единиц[аы]?|значение|мощность|грузооборот|количество|продукция|груз)\b",
            lower,
        )
    )


def dedupe_preserve_order(lines: list[str]) -> list[str]:
    output: list[str] = []
    seen: set[str] = set()
    for line in lines:
        key = re.sub(r"\s+", " ", line).strip().lower()
        if not key or key in seen:
            continue
        seen.add(key)
        output.append(line)
    return output


def remove_section_prefix(text: str, section_path: str) -> str:
    prefix = f"Раздел: {section_path}"
    clean = text.strip()
    if clean.startswith(prefix):
        return clean[len(prefix) :].strip()
    return clean


def split_by_size(text: str, *, max_chars: int) -> list[str]:
    output: list[str] = []
    cursor = 0
    while cursor < len(text):
        output.append(text[cursor : cursor + max_chars].strip())
        cursor += max_chars
    return [part for part in output if part]


def current_text_len(parts: list[str]) -> int:
    return sum(len(part) for part in parts) + max(0, len(parts) - 1) * 2


def ends_with_sentence_boundary(text: str) -> bool:
    return text.rstrip().endswith((".", "!", "?", ";", ":"))


def infer_chunk_kind(text: str, *, index: int, section_path: str | None) -> str:
    if is_toc_like(text, section_path):
        return "toc"
    if is_table_like(text):
        return "table"
    lower = text.lower()
    if index == 0 and any(marker in lower for marker in ("заказчик", "наименование объекта", "проектная документация")):
        return "title_page"
    return "text_block"


def is_table_like(text: str) -> bool:
    lines = [line for line in text.splitlines() if line.strip()]
    if len(lines) < 3:
        return False
    table_lines = 0
    for line in lines:
        digits = sum(ch.isdigit() for ch in line)
        separators = line.count("|") + line.count(";") + line.count("\t")
        if separators >= 2 or (digits >= 2 and len(line.split()) >= 4):
            table_lines += 1
    return table_lines >= max(3, len(lines) // 2)


def is_toc_like(text: str, section_path: str | None) -> bool:
    lower = f"{section_path or ''}\n{text}".lower()
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    toc_lines = sum(1 for line in lines if is_toc_line(line))
    if toc_lines >= 2:
        return True
    has_toc_marker = any(marker in lower for marker in ("содержание", "оглавление", "состав тома"))
    if has_toc_marker and toc_lines >= 1:
        return True
    numbered = len(re.findall(r"(?m)^\s*\d+(?:\.\d+)*\.?\s+\S+.*\s+\d+\s*$", text))
    return has_toc_marker and numbered >= 2


def infer_topic_hint(text: str, section_path: str | None) -> str | None:
    lower = f"{section_path or ''}\n{text}".lower()
    topic_markers = [
        ("customer", ("заказчик", "инициатор", "застройщик")),
        ("object_location", ("место расположения", "место размещения", "акватори", "морской порт")),
        ("capacity", ("мощность", "производительность", "тыс. т", "млн т", "teu", "дфэ")),
        ("cargo", ("груз", "номенклатура", "перевалк", "грузооборот")),
        ("project_composition", ("состав проекта", "проектируемые сооружения", "проектные решения", "вид строительства", "реконструкция")),
        ("technology", ("технологическ", "погруз", "отгруз", "прием", "хранение")),
        ("berths", ("причал", "причальная", "длина причала", "глубина")),
        ("warehouses", ("склад", "резервуар", "силос", "хранения")),
        ("rail", ("железнодорож", "вагон", "подъездной путь")),
        ("conveyor", ("конвейер", "транспортер", "галерея")),
        ("equipment", ("оборудование", "кран", "насос", "судопогруз")),
        ("dredging", ("дноуглуб", "поддержание глубин", "ремонтное черпание")),
        ("environmental_context", ("окружающей среды", "экологическ", "воздейств")),
    ]
    for topic, markers in topic_markers:
        if any(marker in lower for marker in markers):
            return topic
    return None


def infer_table_role(text: str, section_path: str | None, chunk_kind: str | None) -> str | None:
    if chunk_kind != "table" and not is_table_like(text):
        return None
    lower = f"{section_path or ''}\n{text}".lower()
    if any(marker in lower for marker in ("выброс", "сброс", "отход", "загрязняющ", "нмцу", "пдв", "ндв")):
        return "table_noise"
    if any(marker in lower for marker in ("грузооборот", "проектная мощность", "мощность", "номенклатура грузов", "тыс. т", "млн т", "teu", "дфэ")):
        return "table_fact_extractable"
    if any(marker in lower for marker in ("причал", "склад", "резервуар", "силос", "железнодорож", "конвейер", "оборудование")):
        return "table_as_evidence"
    return "table_as_evidence"


def infer_retrieval_scope(
    text: str,
    *,
    section_path: str | None,
    chunk_kind: str | None,
    extraction_source: str | None,
    table_role: str | None,
) -> str:
    lower = f"{section_path or ''}\n{text}".lower()
    if table_role == "table_noise" or chunk_kind == "toc":
        return "noise_or_low_value"
    if extraction_source in {"title_page"} or chunk_kind == "title_page":
        return "card_core"
    if any(
        marker in lower
        for marker in (
            "сведения о заказчике",
            "заказчик",
            "наименование объекта",
            "наименование планируемой",
            "наименование намечаемой",
            "место расположения",
            "место размещения",
            "акватория морского порта",
            "морской порт",
            "проектная мощность",
            "грузооборот",
            "номенклатура грузов",
        )
    ):
        return "card_core"
    if table_role == "table_fact_extractable":
        return "card_core"
    if any(
        marker in lower
        for marker in (
            "основные проектные решения",
            "технологические решения",
            "описание планируемой",
            "состав проекта",
            "проектируемые сооружения",
            "характеристик",
            "причал",
            "склад",
            "резервуар",
            "железнодорож",
            "конвейер",
            "оборудование",
            "судно",
            "эксплуатационн",
            "дноуглуб",
        )
    ):
        return "answer_core"
    if table_role == "table_as_evidence":
        return "answer_core"
    if any(
        marker in lower
        for marker in (
            "компенсацион",
            "загрязняющ",
            "выброс",
            "сброс",
            "отход",
            "общественные обсуждения",
            "норматив",
        )
    ):
        return "noise_or_low_value"
    return "deep_fallback"


def infer_text_quality_flags(text: str) -> list[str]:
    flags: list[str] = []
    if "Р" in text and "С" in text:
        flags.append("possible_mojibake")
    if len(text) < 250:
        flags.append("short_chunk")
    if is_table_like(text):
        flags.append("table_like")
    if is_toc_like(text, None):
        flags.append("toc_like")
    if any(len(line) > 240 for line in text.splitlines()):
        flags.append("long_line")
    return flags
