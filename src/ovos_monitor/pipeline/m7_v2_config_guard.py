from __future__ import annotations

from ovos_monitor.core.config import AppConfig, effective_source_chunk_collection


M7_V2_ARCHITECTURE_STAGES = {
    "m7-v2-chunks",
    "m7-index",
    "m7-v2-build",
    "m7-v2-queue",
    "m7-v2-quality",
    "m7-v2-retrieval-review",
}

ARCHITECTURE_CHUNKING_PROFILE = "local_v3_controlled"
ARCHITECTURE_SOURCE_CHUNK_COLLECTION = "OvosSourceChunkLocalV3Controlled"
ARCHITECTURE_RETRIEVAL_BACKEND = "weaviate"


class M7V2ArchitectureConfigError(ValueError):
    pass


def validate_m7_v2_architecture_config(cfg: AppConfig, stage: str) -> list[str]:
    if stage not in M7_V2_ARCHITECTURE_STAGES:
        return []

    issues: list[str] = []
    _expect_equal(
        issues,
        "m7_source_chunks.chunking_profile",
        cfg.m7_source_chunks.chunking_profile,
        ARCHITECTURE_CHUNKING_PROFILE,
    )
    _expect_equal(
        issues,
        "m7_source_chunks.controlled_mode",
        cfg.m7_source_chunks.controlled_mode,
        True,
    )
    _expect_equal(
        issues,
        "effective_source_chunk_collection",
        effective_source_chunk_collection(cfg),
        ARCHITECTURE_SOURCE_CHUNK_COLLECTION,
    )
    _expect_equal(
        issues,
        "m7_retrieval.backend",
        cfg.m7_retrieval.backend,
        ARCHITECTURE_RETRIEVAL_BACKEND,
    )
    _expect_equal(
        issues,
        "m7_retrieval.allow_sqlite_fallback",
        cfg.m7_retrieval.allow_sqlite_fallback,
        False,
    )
    return issues


def assert_m7_v2_architecture_config(
    cfg: AppConfig,
    stage: str,
    *,
    allow_non_architecture_config: bool = False,
) -> None:
    issues = validate_m7_v2_architecture_config(cfg, stage)
    if not issues or allow_non_architecture_config:
        return

    details = "\n".join(f"- {issue}" for issue in issues)
    raise M7V2ArchitectureConfigError(
        "M7 v2 architecture stages must run with the architecture config.\n"
        f"Stage: {stage}\n"
        f"{details}\n"
        "Use --config config/config.m7_v2_llm.yaml, or add "
        "--m7-v2-allow-non-architecture-config for an explicit debug run."
    )


def _expect_equal(issues: list[str], name: str, actual: object, expected: object) -> None:
    if actual != expected:
        issues.append(f"{name}: expected {expected!r}, actual {actual!r}")
