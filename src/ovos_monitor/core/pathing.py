from __future__ import annotations

from pathlib import Path
import sys


def resolve_config_path(config_arg: str) -> str:
    candidate = Path(config_arg)
    if candidate.is_absolute() and candidate.exists():
        return str(candidate)

    checks: list[Path] = []
    cwd = Path.cwd()
    checks.append((cwd / candidate).resolve())

    exe_dir = Path(sys.executable).resolve().parent
    checks.append((exe_dir / candidate).resolve())
    checks.append((exe_dir.parent / candidate).resolve())

    module_dir = Path(__file__).resolve().parent
    checks.append((module_dir.parent.parent.parent / candidate).resolve())

    for path in checks:
        if path.exists():
            return str(path)
    return str((cwd / candidate).resolve())

