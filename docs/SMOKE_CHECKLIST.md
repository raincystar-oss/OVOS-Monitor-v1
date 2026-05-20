# Smoke Checklist

Use before packaging/release.

## Local prerequisites
- Python dependencies installed: `py -m pip install -r requirements.txt`
- Config exists: `config/config.yaml`
- SQLite state exists or can be initialized at `paths.sqlite_path`

## Core checks
1. Compile and imports:
   - `py -m compileall src`
2. Export snapshot:
   - `py main.py --config config/config.yaml --stage export`
   - verify `data/exports/ovos_snapshot.xlsx`
3. UI API smoke:
   - `status` endpoint returns 200
   - `ask` endpoint returns 200
   - `project-summary` endpoint returns 200
4. Optional services (if enabled):
   - Weaviate reachable: `http://localhost:8080`
   - Ollama reachable: `http://localhost:11434`

## One-command smoke
- `powershell -ExecutionPolicy Bypass -File .\scripts\smoke_check.ps1`

## Packaging checks
1. Build executables:
   - `powershell -ExecutionPolicy Bypass -File .\scripts\build_exe.ps1`
2. Verify artifacts in `dist/`:
   - `ovos_monitor_cli.exe`
   - `ovos_monitor_ui.exe`
3. Run quick launch test:
   - `.\dist\ovos_monitor_cli.exe --config config/config.yaml --stage export`
   - `.\dist\ovos_monitor_ui.exe --config config/config.yaml`

