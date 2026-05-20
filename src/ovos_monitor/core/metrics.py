from __future__ import annotations

import time
from collections import defaultdict
from contextlib import contextmanager
from dataclasses import dataclass, field
from statistics import mean


@dataclass
class RunMetrics:
    counters: dict[str, int] = field(default_factory=lambda: defaultdict(int))
    durations_ms: dict[str, list[float]] = field(default_factory=lambda: defaultdict(list))

    def inc(self, name: str, value: int = 1) -> None:
        self.counters[name] += value

    @contextmanager
    def timed(self, name: str):
        start = time.perf_counter()
        try:
            yield
        finally:
            elapsed_ms = (time.perf_counter() - start) * 1000
            self.durations_ms[name].append(elapsed_ms)

    def snapshot(self) -> dict[str, float | int]:
        output: dict[str, float | int] = dict(self.counters)
        for key, values in self.durations_ms.items():
            if values:
                output[f"{key}_count"] = len(values)
                output[f"{key}_avg_ms"] = round(mean(values), 2)
                output[f"{key}_max_ms"] = round(max(values), 2)
        return output

