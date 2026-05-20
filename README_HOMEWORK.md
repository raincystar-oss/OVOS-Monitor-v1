# OVOS Monitoring / M7 v2

Учебный пакет проекта для мониторинга материалов общественных обсуждений ОВОС и подготовки данных для LLM/RAG.

Проект показывает, как можно построить пайплайн от карточек общественных обсуждений и проектной документации до структурированной карточки проекта и набора подтверждающих фрагментов.

## Назначение

Система предназначена для автоматизированной обработки материалов общественных обсуждений:

1. поиск и регистрация карточек общественных обсуждений;
2. разбор страниц проектов;
3. поиск ссылок на материалы;
4. скачивание и распаковка документов;
5. извлечение текста из PDF/DOCX/архивов;
6. классификация документов и фрагментов;
7. формирование `ProjectCard` и `EvidencePack`;
8. подготовка данных для последующего RAG-поиска и ответов LLM.

В этой версии основной акцент сделан на модуле **M7 v2**.

## Общая логика пайплайна

Упрощенная схема:

```text
M1/M2 -> M3 -> M4 -> M5/M6 -> M7 v2
```

Где:

```text
M1/M2   сбор карточек общественных обсуждений и ведение состояния
M3      первичная фильтрация записей
M4      разбор страницы проекта и ссылок на материалы
M5/M6   скачивание, распаковка и регистрация файлов
M7 v2   подготовка source chunks, поиск кандидатов, LLM extraction,
        validation, ProjectCard, EvidencePack
```

M7 v2 не заменяет исходные документы и тексты. Он создает поверх них слой структурированных данных и ссылок на доказательные фрагменты.

## Архитектура M7 v2

Основной поток M7 v2:

```text
extracted text
  -> source chunks
  -> Weaviate retrieval
  -> rule reranking
  -> LLM extraction
  -> validation
  -> ProjectCard + EvidencePack
```

Ключевые сущности:

```text
SourceChunk
  исходный смысловой фрагмент текста с метаданными источника

CandidateChunk
  фрагмент, выбранный retrieval-логикой как кандидат для конкретного поля

EvidenceItem
  валидированная цитата или фрагмент, подтверждающий значение поля

ProjectCard
  компактная карточка проекта с ключевыми полями и ссылками на evidence

EvidencePack
  набор фрагментов, который можно использовать как материал для ответа LLM
```

Подробное описание архитектуры:

```text
data/analysis/m7_llm_rag_card_evidence_architecture_20260511.txt
```

Практические команды и режимы запуска:

```text
data/analysis/m7_v2_working_runbook_20260519.txt
```

## Карточка проекта

Минимальный набор полей `ProjectCard`:

```text
project_name
customer
port_or_location
object_type
work_type
cargo_type
total_capacity
cargo_capacities
```

Особенности:

- `project_name` выбирается в первую очередь из карточки проекта на сайте ОВОС;
- порт нормализуется с использованием `data/Port_List.txt`;
- `cargo_type`, `total_capacity`, `cargo_capacities` обязательны не для всех типов объектов;
- каждое извлеченное значение должно быть связано с evidence;
- если данные не найдены или противоречивы, поле должно получать статус `missing`, `optional`, `not_applicable` или `needs_review`.

## EvidencePack

`EvidencePack` нужен не только для проверки карточки. Он также служит материалом для дальнейших ответов LLM.

Принцип:

```text
карточка проекта = компактный каркас;
evidence pack = подтверждающие и поясняющие фрагменты;
source chunks = полный слой исходных данных для RAG.
```

Карточка не должна пересказывать все содержание документов. Более длинная техническая информация, например сведения о причалах, складах, железнодорожной инфраструктуре или оборудовании, должна сохраняться как evidence, а не как короткое поле карточки.

## Роль Weaviate и LLM

Weaviate используется для поиска релевантных source chunks по проекту и полю карточки.

LLM используется для извлечения значения из уже отобранных кандидатов. Модель не должна придумывать данные: значение принимается только при наличии цитаты из переданного source chunk.

Валидация после LLM проверяет:

- корректность JSON;
- соответствие запрошенному полю;
- существование `source_id`;
- наличие цитаты в исходном тексте;
- наличие числа и единицы измерения для полей мощности;
- конфликты между несколькими кандидатами.

## Состав учебного пакета

```text
src/        основной код проекта
tests/      unit-тесты
config/     конфигурации и retrieval-запросы
data/       небольшие справочники и архитектурные документы
docs/       базовая документация по пайплайну
main.py     CLI-точка входа
main_ui.py  UI-точка входа
```

В `data/sample/` добавлен небольшой воспроизводимый пример без полного архива PDF:

```text
data/sample/source_chunks_sample.jsonl
data/sample/expected_project_cards.json
data/sample/expected_evidence_pack.json
data/sample/README_SAMPLE.md
```

Этот пример показывает связь между исходными чанками, карточкой проекта и evidence pack.
Его можно загрузить в локальную SQLite-базу командой:

```powershell
python scripts/load_sample_to_sqlite.py --reset
```

После этого sample-проекты доступны под `announcement_id`:

```text
900001
900002
```

В пакет не включены рабочие данные:

```text
data/downloads/
data/extracted/
data/state/
data/logs/
data/exports/
data/browser/
build/
dist/
.env
```

Эти папки могут быть очень большими и зависят от конкретной машины, локальной базы, скачанных документов и настроек окружения.

## Установка

Рекомендуется использовать виртуальное окружение.

```powershell
py -m venv .venv
.\.venv\Scripts\activate
py -m pip install -r requirements.txt
```

Настройки окружения задаются через `.env`. В пакете оставлен только пример:

```text
.env.example
```

Реальный `.env` не включается в пакет, потому что может содержать локальные URL и ключи.

## Проверка тестами

Базовая проверка M7 v2:

```powershell
python -m unittest tests.test_m7_v2_pipeline tests.test_m7_retrieval tests.test_m7_v2_config_guard -v
```

Полный набор тестов:

```powershell
python -m unittest discover tests -v
```

## Просмотр доступных команд

```powershell
python main.py --help
```

Основные stage:

```text
all
weekly
m1
m3
m4
m5m6
m7
m7-v2-chunks
m7-index
m7-v2-build
m7-v2-queue
m7-v2-quality
m7-v2-retrieval-review
export
```

## Типовые команды M7 v2

### Sample без полного архива

Загрузить маленький sample в локальную SQLite-базу:

```powershell
python scripts/load_sample_to_sqlite.py --reset
```

Запустить M7 v2 build на sample без Weaviate и без LLM-вызовов:

```powershell
$env:OVOS_M7_RETRIEVAL_BACKEND='sqlite'
$env:OVOS_M7_LLM_ENABLED='false'
$env:OVOS_M7_LLM_WARMUP_ENABLED='false'
python main.py --config config/config.m7_v2_llm.yaml --stage m7-v2-build --announcement-ids 900001,900002 --m7-v2-force-rebuild --m7-v2-allow-non-architecture-config
```

Проверить очередь и качество по sample:

```powershell
$env:OVOS_M7_RETRIEVAL_BACKEND='sqlite'
python main.py --config config/config.m7_v2_llm.yaml --stage m7-v2-queue --announcement-ids 900001,900002 --m7-v2-allow-non-architecture-config --m7-review-output data/analysis/sample_m7_v2_queue.xlsx
python main.py --config config/config.m7_v2_llm.yaml --stage m7-v2-quality --announcement-ids 900001,900002 --m7-v2-allow-non-architecture-config --m7-review-output data/analysis/sample_m7_v2_quality.json
```

Это отладочный режим. Production-архитектура M7 v2 использует Weaviate, но sample позволяет проверить связку таблиц, source chunks, карточек и evidence без полного корпуса документов.

### Production/architecture mode

Проверить очередь M7 v2 без запуска LLM:

```powershell
python main.py --config config/config.m7_v2_llm.yaml --stage m7-v2-queue --m7-review-output data/analysis/m7_v2_queue_report.xlsx
```

Сформировать чанки:

```powershell
python main.py --config config/config.m7_v2_llm.yaml --stage m7-v2-chunks --announcement-ids 16
```

Проиндексировать чанки:

```powershell
python main.py --config config/config.m7_v2_llm.yaml --stage m7-index --announcement-ids 16
```

Собрать карточки и evidence pack небольшим батчем:

```powershell
python main.py --config config/config.m7_v2_llm.yaml --stage m7-v2-build --m7-v2-batch-size 5
```

Принудительно пересобрать выбранные проекты:

```powershell
python main.py --config config/config.m7_v2_llm.yaml --stage m7-v2-build --announcement-ids 16,47 --m7-v2-force-rebuild
```

По умолчанию `m7-v2-build` работает в pending-only режиме: уже готовые карточки и evidence pack не пересобираются.

## Production-особенности M7 v2

В M7 v2 добавлены защитные механизмы:

- обработка только pending-проектов по умолчанию;
- отдельные флаги для принудительной пересборки;
- отчет очереди `m7-v2-queue`;
- защита от случайного большого LLM-прогона;
- terminal status для случаев `material_mismatch`;
- проверка достаточности индексированных source chunks.

Полная пересборка должна запускаться только явно, отдельной командой.

## Внешние зависимости

Для полного production-прогона нужны:

```text
Weaviate
Ollama или другой LLM backend
скачанные материалы
извлеченные тексты
локальная SQLite-база состояния
```

Учебный пакет не содержит полный корпус PDF/архивов и локальную базу состояния.

## Ограничения пакета

Этот пакет предназначен для изучения архитектуры, кода, retrieval-логики, prompt/LLM extraction и тестов.

Без полного набора данных и внешних сервисов не все stage смогут выполнить production-прогон от начала до конца.

Для автономного знакомства с проектом рекомендуется начинать с:

```powershell
python -m unittest tests.test_m7_v2_pipeline tests.test_m7_retrieval tests.test_m7_v2_config_guard -v
python main.py --help
```
