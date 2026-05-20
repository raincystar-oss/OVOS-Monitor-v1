from __future__ import annotations

from abc import ABC, abstractmethod

from ovos_monitor.core.config import AppConfig
from ovos_monitor.pipeline.regional_discovery.models import DiscoveryResult, ProjectContext, RegionProfile


class BaseRegionResolver(ABC):
    name: str = "base"

    @abstractmethod
    def resolve(
        self,
        session,
        cfg: AppConfig,
        profile: RegionProfile,
        project: ProjectContext,
    ) -> DiscoveryResult:
        raise NotImplementedError
