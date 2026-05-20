# Sample data

This directory contains a tiny reproducible M7 v2 sample that does not require the
full PDF archive or the production database.

The files are intended for understanding and testing the data contracts:

```text
source_chunks_sample.jsonl       input-like source chunks
expected_project_cards.json      expected compact ProjectCard output
expected_evidence_pack.json      expected EvidencePack output
```

The sample uses two simplified projects:

1. a terminal reconstruction project with cargo and capacity;
2. a dredging project where cargo and capacity are not applicable.

These files are not a replacement for the production SQLite database. They are a
small reference fixture for checking how source chunks, evidence and project
cards are connected.

To load the sample into the standard local SQLite path used by the config:

```powershell
python scripts/load_sample_to_sqlite.py --reset
```

This creates:

```text
data/state/ovos_monitor.db
```

Then run M7 v2 on the sample without Weaviate and without LLM calls:

```powershell
$env:OVOS_M7_RETRIEVAL_BACKEND='sqlite'
$env:OVOS_M7_LLM_ENABLED='false'
$env:OVOS_M7_LLM_WARMUP_ENABLED='false'
python main.py --config config/config.m7_v2_llm.yaml --stage m7-v2-build --announcement-ids 900001,900002 --m7-v2-force-rebuild --m7-v2-allow-non-architecture-config
```

Check queue and quality reports:

```powershell
$env:OVOS_M7_RETRIEVAL_BACKEND='sqlite'
python main.py --config config/config.m7_v2_llm.yaml --stage m7-v2-queue --announcement-ids 900001,900002 --m7-v2-allow-non-architecture-config --m7-review-output data/analysis/sample_m7_v2_queue.xlsx
python main.py --config config/config.m7_v2_llm.yaml --stage m7-v2-quality --announcement-ids 900001,900002 --m7-v2-allow-non-architecture-config --m7-review-output data/analysis/sample_m7_v2_quality.json
```

Alternative: load expected outputs directly instead of building them:

```powershell
python scripts/load_sample_to_sqlite.py --reset --include-expected-output
```

Useful checks:

```powershell
python -m unittest tests.test_m7_v2_pipeline tests.test_m7_retrieval tests.test_m7_v2_config_guard -v
python main.py --help
```

For a real M7 v2 production run, the project also needs:

```text
data/state/ovos_monitor.db
data/extracted/
Weaviate
Ollama or another LLM backend
```
