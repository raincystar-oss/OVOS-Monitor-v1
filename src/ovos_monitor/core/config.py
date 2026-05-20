from __future__ import annotations

from dataclasses import dataclass, field
import os
from pathlib import Path
from typing import Any

import yaml


@dataclass
class FiltersConfig:
    date_from: str | None = None
    date_to: str | None = None
    regions_include: list[str] = field(default_factory=list)
    regions_exclude: list[str] = field(default_factory=list)
    customers_whitelist: list[str] = field(default_factory=list)
    customers_blacklist: list[str] = field(default_factory=list)
    keywords_include: list[str] = field(default_factory=list)
    keywords_exclude: list[str] = field(default_factory=list)
    keywords_file: str | None = None
    title_keywords_include: list[str] = field(default_factory=list)
    customer_keywords_include: list[str] = field(default_factory=list)
    title_keywords_exclude: list[str] = field(default_factory=list)
    customer_keywords_exclude: list[str] = field(default_factory=list)
    region_limited_title_keywords: list[str] = field(default_factory=list)
    region_limited_allowed_regions: list[str] = field(default_factory=list)
    title_exclude_combinations: list[list[str]] = field(default_factory=list)


@dataclass
class PathsConfig:
    root_download_dir: str = "data/downloads"
    archive_log_dir: str = "data/archive_logs"
    extracted_dir: str = "data/extracted"
    sqlite_path: str = "data/state/ovos_monitor.db"
    logs_dir: str = "data/logs"
    export_dir: str = "data/exports"


@dataclass
class DocumentRulesConfig:
    min_pages_pdf: int = 3
    exclude_keywords: list[str] = field(default_factory=list)
    include_keywords: list[str] = field(default_factory=list)
    keyword_weights: dict[str, float] = field(default_factory=dict)
    test_mode_exclude_rename: bool = True
    chunk_size: int = 800
    chunk_overlap: int = 150
    relevance_threshold: float = 1.0
    cheap_first_pages: int = 2
    cheap_scan_toc_pages: int = 10
    max_relevant_pages: int = 12
    llm_scoring_enabled: bool = True
    llm_score_weight: float = 1.0
    llm_timeout_sec: int = 30
    enable_lemmatization: bool = True


@dataclass
class WeaviateConfig:
    url: str = "http://localhost:8080"
    collection: str = "OvosDocuments"
    source_chunk_collection: str = "OvosSourceChunk"
    schema: str = "default"


@dataclass
class OllamaConfig:
    url: str = "http://localhost:11434"
    embedding_model: str = "bge-m3"
    chat_model: str = "qwen2.5:7b"


@dataclass
class M4LlmFallbackConfig:
    enabled: bool = False
    provider: str = "ollama"
    model: str = "llama3.1:8b"
    timeout_sec: int = 30
    min_confidence: float = 0.6
    max_candidates: int = 12
    max_page_links: int = 12
    max_page_text_chars: int = 6000
    openai_base_url: str = "https://api.openai.com/v1"
    openai_api_key_env: str = "OPENAI_API_KEY"
    ollama_url: str = "http://localhost:11434"


@dataclass
class M7LlmReconciliationConfig:
    enabled: bool = False
    provider: str = "ollama"
    model: str = "qwen2.5:7b"
    timeout_sec: int = 180
    max_candidate_facts: int = 300
    max_supporting_fragments: int = 40
    openai_base_url: str = "https://api.openai.com/v1"
    openai_api_key_env: str = "OPENAI_API_KEY"
    ollama_url: str = "http://localhost:11434"


@dataclass
class M7LlmExtractionConfig:
    enabled: bool = False
    provider: str = "ollama"
    model: str = "qwen2.5:7b"
    timeout_sec: int = 180
    max_output_tokens: int = 512
    card_max_output_tokens: int = 512
    answer_max_output_tokens: int = 768
    context_tokens: int = 4096
    max_retries: int = 1
    warmup_enabled: bool = True
    warmup_timeout_sec: int = 60
    prompt_version: str = "m7_v2_extract_v6"
    cache_enabled: bool = True
    ollama_url: str = "http://localhost:11434"
    openai_base_url: str = "https://api.openai.com/v1"
    openai_api_key_env: str = "OPENAI_API_KEY"


@dataclass
class M7RetrievalConfig:
    backend: str = "sqlite"
    query_config_path: str = "config/m7_v2_retrieval_queries.yaml"
    allow_sqlite_fallback: bool = False
    weaviate_query_limit_multiplier: int = 4


@dataclass
class M7SourceChunksConfig:
    chunking_profile: str = "legacy_v1"
    embedding_version: str | None = None
    source_chunk_collection: str | None = None
    controlled_mode: bool = False
    target_chars: int = 950
    max_chars: int = 1600
    min_merge_chars: int = 280
    long_paragraph_split_chars: int = 2200
    table_max_chars: int = 4000
    table_row_group_chars: int = 3200
    title_page_max_chars: int = 2200
    toc_max_chars: int = 4000
    include_section_path_in_text: bool = False


@dataclass
class SchedulerConfig:
    crawl_cron: str = "0 6 * * *"
    detail_cron: str = "30 6 * * *"
    download_cron: str = "0 7 * * *"
    sweep_cron: str = "0 8 * * 1"
    detail_batch_size: int = 50
    detail_fixed_batch_file: str | None = None
    crawl_mode: str = "incremental"
    crawl_always_scan_pages: int = 3
    crawl_stop_after_known_pages: int = 2
    detail_recheck_interval_hours: int = 72
    detail_recheck_recent_days: int = 45


@dataclass
class HttpConfig:
    timeout_sec: int = 8
    max_retries: int = 1
    backoff_sec: float = 0.5
    user_agent: str = "OVOSMonitorBot/0.1 (+local)"
    page_sleep_sec: float = 0.3
    stop_after_empty_pages: int = 2
    verify_ssl: bool = True
    insecure_domains: list[str] = field(default_factory=list)


@dataclass
class DownloadConfig:
    strategy: str = "hybrid"  # periodic | event | hybrid
    event_delay_days: int = 0
    periodic_days: int = 7
    batch_size: int = 10
    retry_base_hours: int = 24
    max_retries: int = 5
    integrity_retry_attempts: int = 2
    max_links_per_page: int = 5
    max_file_mb: int = 50
    max_goal_file_mb: int = 120
    yandex_browser_enabled: bool = False
    yandex_browser_use_as_primary: bool = False
    yandex_parallel_enabled: bool = False
    yandex_browser_family: str = "chrome"
    yandex_browser_headed: bool = True
    yandex_browser_timeout_sec: int = 45
    yandex_browser_profile_dir: str = "data/browser/yandex_profile"
    yandex_browser_cdp_url: str | None = None
    yandex_browser_auto_launch: bool = True
    yandex_browser_debug_port: int = 9333
    yandex_browser_binary_path: str | None = None
    yandex_browser_autolaunch_profile_dir: str = "data/browser/autostart_profile"
    yandex_chromedriver_path: str | None = None
    yandex_pause_sec: float = 5.0
    yandex_captcha_stop_after: int = 2
    yandex_max_candidates_per_run: int = 5
    yandex_retry_base_hours: int = 24
    yandex_ui_retry_attempts: int = 2
    yandex_worker_fail_on_error: bool = True


@dataclass
class UiConfig:
    host: str = "127.0.0.1"
    port: int = 8090


@dataclass
class FallbackConfig:
    discovery_enabled: bool = True
    generic_discovery_enabled: bool = True
    enable_admin_search: bool = True
    enable_executor_search: bool = True
    enable_customer_search: bool = True
    enable_web_search: bool = False
    disable_retries_for_discovery: bool = False
    verify_ssl_for_discovery: bool = True
    score_threshold: float = 0.2
    force_discovery_even_if_materials_url_present: bool = False
    discovery_recent_days: int | None = None
    max_candidates: int = 3
    timeout_sec: int = 8
    max_pages_per_domain: int = 3
    region_admin_sites_file: str | None = "region_admin_sites.yaml"
    region_profiles_file: str | None = "region_profiles.yaml"
    snapshots_enabled: bool = False
    snapshots_file: str | None = "data/snapshots/snapshots.yaml"
    snapshots_prefer_local: bool = False
    region_aliases: dict[str, str] = field(default_factory=dict)
    admin_sites_by_region: dict[str, list[str]] = field(default_factory=dict)


@dataclass
class SourceConfig:
    name: str
    base_url: str
    list_path: str = "/"
    pagination_path: str = "/page/{page}/"
    max_pages: int = 500


@dataclass
class AppConfig:
    config_path: str | None = None
    sources: list[SourceConfig] = field(default_factory=list)
    schedule: SchedulerConfig = field(default_factory=SchedulerConfig)
    http: HttpConfig = field(default_factory=HttpConfig)
    download: DownloadConfig = field(default_factory=DownloadConfig)
    ui: UiConfig = field(default_factory=UiConfig)
    filters: FiltersConfig = field(default_factory=FiltersConfig)
    fallback: FallbackConfig = field(default_factory=FallbackConfig)
    paths: PathsConfig = field(default_factory=PathsConfig)
    document_rules: DocumentRulesConfig = field(default_factory=DocumentRulesConfig)
    weaviate: WeaviateConfig = field(default_factory=WeaviateConfig)
    ollama: OllamaConfig = field(default_factory=OllamaConfig)
    m4_llm_fallback: M4LlmFallbackConfig = field(default_factory=M4LlmFallbackConfig)
    m7_llm_reconciliation: M7LlmReconciliationConfig = field(default_factory=M7LlmReconciliationConfig)
    m7_llm_extraction: M7LlmExtractionConfig = field(default_factory=M7LlmExtractionConfig)
    m7_retrieval: M7RetrievalConfig = field(default_factory=M7RetrievalConfig)
    m7_source_chunks: M7SourceChunksConfig = field(default_factory=M7SourceChunksConfig)

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> "AppConfig":
        sources = [SourceConfig(**item) for item in payload.get("sources", [])]
        schedule = SchedulerConfig(**payload.get("schedule", {}))
        http = HttpConfig(**payload.get("http", {}))
        download = DownloadConfig(**payload.get("download", {}))
        ui = UiConfig(**payload.get("ui", {}))
        filters = FiltersConfig(**payload.get("filters", {}))
        fallback = FallbackConfig(**payload.get("fallback", {}))
        paths = PathsConfig(**payload.get("paths", {}))
        document_rules = DocumentRulesConfig(**payload.get("document_rules", {}))
        weaviate = WeaviateConfig(**payload.get("weaviate", {}))
        ollama = OllamaConfig(**payload.get("ollama", {}))
        m4_llm_fallback = M4LlmFallbackConfig(**payload.get("m4_llm_fallback", {}))
        m7_llm_reconciliation = M7LlmReconciliationConfig(**payload.get("m7_llm_reconciliation", {}))
        m7_llm_extraction = M7LlmExtractionConfig(**payload.get("m7_llm_extraction", {}))
        m7_retrieval = M7RetrievalConfig(**payload.get("m7_retrieval", {}))
        m7_source_chunks = M7SourceChunksConfig(**payload.get("m7_source_chunks", {}))
        return cls(
            sources=sources,
            schedule=schedule,
            http=http,
            download=download,
            ui=ui,
            filters=filters,
            fallback=fallback,
            paths=paths,
            document_rules=document_rules,
            weaviate=weaviate,
            ollama=ollama,
            m4_llm_fallback=m4_llm_fallback,
            m7_llm_reconciliation=m7_llm_reconciliation,
            m7_llm_extraction=m7_llm_extraction,
            m7_retrieval=m7_retrieval,
            m7_source_chunks=m7_source_chunks,
        )


def load_yaml(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as file:
        payload = yaml.safe_load(file) or {}
    if not isinstance(payload, dict):
        raise ValueError(f"Config file must contain a map at top level: {path}")
    return payload


def load_app_config(config_path: str | Path) -> AppConfig:
    path = Path(config_path)
    load_dotenv_candidates(path)
    payload = load_yaml(path)
    cfg = AppConfig.from_dict(payload)
    apply_env_overrides(cfg)
    cfg.config_path = str(path)
    apply_filters_keywords_file(cfg, base_dir=path.parent)
    apply_region_admin_sites_file(cfg, base_dir=path.parent)
    return cfg


def apply_env_overrides(cfg: AppConfig) -> None:
    text_overrides = {
        "OVOS_WEAVIATE_URL": (cfg.weaviate, "url"),
        "OVOS_OLLAMA_URL": (cfg.ollama, "url"),
        "OVOS_OLLAMA_EMBEDDING_MODEL": (cfg.ollama, "embedding_model"),
        "OVOS_OLLAMA_CHAT_MODEL": (cfg.ollama, "chat_model"),
        "OVOS_M7_LLM_PROVIDER": (cfg.m7_llm_extraction, "provider"),
        "OVOS_M7_LLM_MODEL": (cfg.m7_llm_extraction, "model"),
        "OVOS_M7_LLM_OLLAMA_URL": (cfg.m7_llm_extraction, "ollama_url"),
        "OVOS_M7_LLM_OPENAI_BASE_URL": (cfg.m7_llm_extraction, "openai_base_url"),
        "OVOS_M7_LLM_OPENAI_API_KEY_ENV": (cfg.m7_llm_extraction, "openai_api_key_env"),
        "OVOS_M7_RETRIEVAL_BACKEND": (cfg.m7_retrieval, "backend"),
        "OVOS_M7_RETRIEVAL_QUERY_CONFIG": (cfg.m7_retrieval, "query_config_path"),
        "OVOS_M7_CHUNKING_PROFILE": (cfg.m7_source_chunks, "chunking_profile"),
        "OVOS_M7_EMBEDDING_VERSION": (cfg.m7_source_chunks, "embedding_version"),
        "OVOS_M7_SOURCE_CHUNK_COLLECTION": (cfg.m7_source_chunks, "source_chunk_collection"),
    }
    for env_name, (target, attr_name) in text_overrides.items():
        value = get_env_text(env_name)
        if value is not None:
            setattr(target, attr_name, value)

    enabled = get_env_bool("OVOS_M7_LLM_ENABLED")
    if enabled is not None:
        cfg.m7_llm_extraction.enabled = enabled

    cache_enabled = get_env_bool("OVOS_M7_LLM_CACHE_ENABLED")
    if cache_enabled is not None:
        cfg.m7_llm_extraction.cache_enabled = cache_enabled

    timeout_sec = get_env_int("OVOS_M7_LLM_TIMEOUT_SEC")
    if timeout_sec is not None:
        cfg.m7_llm_extraction.timeout_sec = timeout_sec

    max_output_tokens = get_env_int("OVOS_M7_LLM_MAX_OUTPUT_TOKENS")
    if max_output_tokens is not None:
        cfg.m7_llm_extraction.max_output_tokens = max_output_tokens
        cfg.m7_llm_extraction.card_max_output_tokens = max_output_tokens
        cfg.m7_llm_extraction.answer_max_output_tokens = max_output_tokens

    card_max_output_tokens = get_env_int("OVOS_M7_LLM_CARD_MAX_OUTPUT_TOKENS")
    if card_max_output_tokens is not None:
        cfg.m7_llm_extraction.card_max_output_tokens = card_max_output_tokens

    answer_max_output_tokens = get_env_int("OVOS_M7_LLM_ANSWER_MAX_OUTPUT_TOKENS")
    if answer_max_output_tokens is not None:
        cfg.m7_llm_extraction.answer_max_output_tokens = answer_max_output_tokens

    context_tokens = get_env_int("OVOS_M7_LLM_CONTEXT_TOKENS")
    if context_tokens is not None:
        cfg.m7_llm_extraction.context_tokens = context_tokens

    warmup_enabled = get_env_bool("OVOS_M7_LLM_WARMUP_ENABLED")
    if warmup_enabled is not None:
        cfg.m7_llm_extraction.warmup_enabled = warmup_enabled

    warmup_timeout_sec = get_env_int("OVOS_M7_LLM_WARMUP_TIMEOUT_SEC")
    if warmup_timeout_sec is not None:
        cfg.m7_llm_extraction.warmup_timeout_sec = warmup_timeout_sec

    source_chunk_int_overrides = {
        "OVOS_M7_SOURCE_CHUNK_TARGET_CHARS": "target_chars",
        "OVOS_M7_SOURCE_CHUNK_MAX_CHARS": "max_chars",
        "OVOS_M7_SOURCE_CHUNK_MIN_MERGE_CHARS": "min_merge_chars",
        "OVOS_M7_SOURCE_CHUNK_TABLE_MAX_CHARS": "table_max_chars",
        "OVOS_M7_SOURCE_CHUNK_TABLE_ROW_GROUP_CHARS": "table_row_group_chars",
    }
    for env_name, attr_name in source_chunk_int_overrides.items():
        value = get_env_int(env_name)
        if value is not None:
            setattr(cfg.m7_source_chunks, attr_name, value)

    include_section = get_env_bool("OVOS_M7_SOURCE_CHUNK_INCLUDE_SECTION_PATH")
    if include_section is not None:
        cfg.m7_source_chunks.include_section_path_in_text = include_section

    controlled_mode = get_env_bool("OVOS_M7_SOURCE_CHUNK_CONTROLLED_MODE")
    if controlled_mode is not None:
        cfg.m7_source_chunks.controlled_mode = controlled_mode


def effective_source_chunk_collection(cfg: AppConfig) -> str:
    return cfg.m7_source_chunks.source_chunk_collection or cfg.weaviate.source_chunk_collection


def get_env_text(name: str) -> str | None:
    value = os.getenv(name)
    if value is None:
        return None
    value = value.strip()
    return value or None


def get_env_bool(name: str) -> bool | None:
    value = get_env_text(name)
    if value is None:
        return None
    normalized = value.lower()
    if normalized in {"1", "true", "yes", "y", "on"}:
        return True
    if normalized in {"0", "false", "no", "n", "off"}:
        return False
    raise ValueError(f"Invalid boolean env value for {name}: {value}")


def get_env_int(name: str) -> int | None:
    value = get_env_text(name)
    if value is None:
        return None
    return int(value)


def load_dotenv_candidates(config_path: Path) -> None:
    candidates: list[Path] = []
    cwd_env = (Path.cwd() / ".env").resolve()
    config_env = (config_path.parent / ".env").resolve()
    for candidate in (cwd_env, config_env):
        if candidate not in candidates and candidate.exists():
            candidates.append(candidate)
    for candidate in candidates:
        load_dotenv_file(candidate)


def load_dotenv_file(path: Path) -> None:
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[7:].strip()
        if "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        if not key:
            continue
        value = value.strip()
        if value and value[0] == value[-1] and value[0] in {"'", '"'}:
            value = value[1:-1]
        os.environ.setdefault(key, value)


def apply_filters_keywords_file(cfg: AppConfig, base_dir: Path) -> None:
    if not cfg.filters.keywords_file:
        return
    file_path = Path(cfg.filters.keywords_file)
    if not file_path.is_absolute():
        file_path = (base_dir / file_path).resolve()
    if not file_path.exists():
        return

    payload = load_yaml(file_path)
    include_payload = payload.get("include_keywords") or payload.get("keywords_include") or []
    exclude_payload = payload.get("exclude_keywords") or payload.get("keywords_exclude") or []

    include_title, include_customer = split_filter_keywords_by_field(include_payload)
    exclude_title, exclude_customer = split_filter_keywords_by_field(exclude_payload)

    cfg.filters.title_keywords_include = merge_unique(cfg.filters.title_keywords_include, include_title)
    cfg.filters.customer_keywords_include = merge_unique(cfg.filters.customer_keywords_include, include_customer)
    cfg.filters.title_keywords_exclude = merge_unique(cfg.filters.title_keywords_exclude, exclude_title)
    cfg.filters.customer_keywords_exclude = merge_unique(cfg.filters.customer_keywords_exclude, exclude_customer)

    # Backward-compatible flattened fields.
    cfg.filters.keywords_include = merge_unique(
        cfg.filters.keywords_include,
        [*include_title, *include_customer],
    )
    cfg.filters.keywords_exclude = merge_unique(cfg.filters.keywords_exclude, exclude_title)

    region_limited = payload.get("region_limited") or {}
    if isinstance(region_limited, dict):
        cfg.filters.region_limited_title_keywords = merge_unique(
            cfg.filters.region_limited_title_keywords,
            flatten_keywords(region_limited.get("title_keywords") or []),
        )
        cfg.filters.region_limited_allowed_regions = merge_unique(
            cfg.filters.region_limited_allowed_regions,
            flatten_keywords(region_limited.get("allowed_regions") or []),
        )

    exclude_combinations = payload.get("exclude_combinations") or {}
    if isinstance(exclude_combinations, dict):
        cfg.filters.title_exclude_combinations.extend(
            parse_keyword_combinations(exclude_combinations.get("title_all_of") or [])
        )


def flatten_keywords(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, str):
        return [value.strip()] if value.strip() else []
    if isinstance(value, list):
        out: list[str] = []
        for item in value:
            out.extend(flatten_keywords(item))
        return out
    if isinstance(value, dict):
        out: list[str] = []
        for item in value.values():
            out.extend(flatten_keywords(item))
        return out
    return []


def flatten_filter_keywords_section(value: Any) -> list[str]:
    if isinstance(value, dict):
        out: list[str] = []
        out.extend(flatten_keywords(value.get("title")))
        out.extend(flatten_keywords(value.get("customer")))
        return out
    return flatten_keywords(value)


def split_filter_keywords_by_field(value: Any) -> tuple[list[str], list[str]]:
    if isinstance(value, dict):
        title = flatten_keywords(value.get("title") or [])
        customer = flatten_keywords(value.get("customer") or [])
        return title, customer
    return flatten_keywords(value), []


def parse_keyword_combinations(value: Any) -> list[list[str]]:
    if not isinstance(value, list):
        return []
    out: list[list[str]] = []
    for item in value:
        if isinstance(item, list):
            terms = [x.strip() for x in flatten_keywords(item) if x.strip()]
            if len(terms) >= 2:
                out.append(terms)
    return out


def merge_unique(current: list[str], extra: list[str]) -> list[str]:
    seen: set[str] = set()
    merged: list[str] = []
    for item in [*current, *extra]:
        norm = item.strip()
        if not norm:
            continue
        key = norm.lower()
        if key in seen:
            continue
        seen.add(key)
        merged.append(norm)
    return merged


def apply_region_admin_sites_file(cfg: AppConfig, base_dir: Path) -> None:
    file_name = cfg.fallback.region_admin_sites_file
    if not file_name:
        return

    file_path = Path(file_name)
    if not file_path.is_absolute():
        file_path = (base_dir / file_path).resolve()
    if not file_path.exists():
        return

    payload = load_yaml(file_path)
    alias_payload = payload.get("region_aliases") or {}
    sites_payload = payload.get("admin_sites_by_region") or {}

    if isinstance(alias_payload, dict):
        aliases: dict[str, str] = {}
        for alias, canonical in alias_payload.items():
            if not isinstance(alias, str) or not isinstance(canonical, str):
                continue
            norm_alias = normalize_region_name(alias)
            norm_canonical = normalize_region_name(canonical)
            if norm_alias and norm_canonical:
                aliases[norm_alias] = norm_canonical
        cfg.fallback.region_aliases = aliases

    if isinstance(sites_payload, dict):
        sites: dict[str, list[str]] = {}
        for region_name, values in sites_payload.items():
            if not isinstance(region_name, str):
                continue
            norm_region = normalize_region_name(region_name)
            if not norm_region:
                continue
            domains = flatten_keywords(values)
            cleaned_domains: list[str] = []
            for domain in domains:
                norm_domain = domain.strip().lower()
                if not norm_domain:
                    continue
                cleaned_domains.append(norm_domain)
            if cleaned_domains:
                sites[norm_region] = merge_unique([], cleaned_domains)
        cfg.fallback.admin_sites_by_region = sites


def normalize_region_name(value: str) -> str:
    raw = " ".join(value.strip().lower().split())
    return raw
