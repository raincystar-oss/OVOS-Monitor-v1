from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class RegionProfile:
    region_name: str
    resolver: str
    start_urls: list[str]
    raw: dict


@dataclass
class ProjectContext:
    announcement_id: int
    title: str
    region: str
    customer: str | None
    post_url: str
    published_at: str | None = None
    parsed_customer: str | None = None
    parsed_activity_name: str | None = None


@dataclass
class DiscoveryResult:
    status: str
    confidence: float = 0.0
    source_type: str | None = None
    source_url: str | None = None
    direct_materials_url: str | None = None
    notice_file_url: str | None = None
    project_page_url: str | None = None
    handoff_url: str | None = None
    section_type: str | None = None
    section_hint: str | None = None
    asset_urls: list[dict[str, object]] = field(default_factory=list)
    matched_title: str | None = None
    matched_snippet: str | None = None
    reason: str | None = None
