# OVOS Monitor v1

MVP scaffold for OVOS public discussion monitoring agent.

## Run

```powershell
py -m pip install -r requirements.txt
py main.py --config config/config.yaml --stage all
```

## Export Excel

```powershell
py main.py --config config/config.yaml --stage export
```

Export file: `data/exports/ovos_snapshot.xlsx` with sheets:
- `announcements`
- `monitoring_details`
- `downloads`
- `files`

## Filter Keywords (separate file)

For long M3 filter keyword lists use:
- `config/config.yaml` -> `filters.keywords_file: "filters_keywords.yaml"`
- actual lists in `config/filters_keywords.yaml`

Supported syntax in `filters_keywords.yaml`:
- simple lists:
  - `include_keywords: [ ... ]`
  - `exclude_keywords: [ ... ]`
- grouped by fields (title/customer/content):
  - `include_keywords: { title: [...], customer: [...], content: [...] }`
  - `exclude_keywords: { title: [...], customer: [...], content: [...] }`

For company names with quotes use single quotes around the whole string, example:
- `'ООО "Причал"'`

## Run UI

```powershell
py main_ui.py --config config/config.yaml
```

Open `http://127.0.0.1:8090` by default.

## Build EXE (Windows)

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\build_exe.ps1
```

Artifacts are generated in `dist/`:
- `ovos_monitor_cli.exe`
- `ovos_monitor_ui.exe`

## Smoke Check

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\smoke_check.ps1
```

Detailed checklist: `docs/SMOKE_CHECKLIST.md`.

## Current status

- B0 (project skeleton): done
- B1 (M1+M2): done for `o-v-o-s.ru`
- B2 (M3 rule filter): done
- B3 (M4 detail parser): done
- B4 (M5+M6 scheduler + downloader): done
- B5 (M7 document pipeline): done
- B6 (M8 indexing to Weaviate): done
- B7 (M9 UI API + frontend): done
- B8 (Excel export + EXE packaging prep): done
- M1 crawls paginated list pages and stores announcements without duplicates
- M2 keeps state in SQLite (`first_seen_at`, `last_seen_at`, include fields)
- M3 updates `include_flag` and `include_reason` based on config filters
- M4 parses detail pages in batches and upserts `monitoring_details`
- M5/M6 schedules and downloads materials, logs attempts, registers files, extracts zip
- M7 filters documents (`min_pages`, scoring, test exclude rename) and saves relevant text
- M8 chunks extracted text, gets embeddings from Ollama, indexes chunks in Weaviate
- M9 provides status dashboard, Q&A endpoint, and project summary endpoint with UI
- Excel snapshot export is available as a separate stage (`--stage export`)
- PyInstaller build script for CLI/UI executables is included

## Regional Discovery Notes

- `bitrix24` public folder cases are supported in both M4 and downloader:
  - discovery can persist `direct_multi` with real `materials_assets_json`
  - downloader can refresh ephemeral Bitrix file tokens from the share page before download
- known bad source host typo normalization is intentionally narrow:
  - `server.ecoskv.org` -> `server.ecosky.org`
- exact-host relaxed SSL is enabled only for confirmed external edge cases from the source data
- expired external source links such as stale `cloud.mail.ru` URLs are treated as source degradation, not as parser defects
