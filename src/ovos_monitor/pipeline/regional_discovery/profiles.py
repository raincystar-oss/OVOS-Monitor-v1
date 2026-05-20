from __future__ import annotations

from functools import lru_cache
from pathlib import Path

import yaml

from ovos_monitor.pipeline.regional_discovery.models import RegionProfile


@lru_cache(maxsize=8)
def load_region_profiles(path: str) -> dict[str, RegionProfile]:
    with Path(path).open("r", encoding="utf-8") as file:
        payload = yaml.safe_load(file) or {}

    raw_regions = payload.get("regions") or {}
    profiles: dict[str, RegionProfile] = {}
    for region_name, raw in raw_regions.items():
        norm_name = region_name.strip().lower()
        profiles[norm_name] = RegionProfile(
            region_name=norm_name,
            resolver=(raw.get("resolver") or "").strip(),
            start_urls=list(raw.get("start_urls") or []),
            raw=raw,
        )
    return profiles
