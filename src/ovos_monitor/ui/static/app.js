const COUNT_LABELS = [
  ["announcements_total", "Всего уведомлений", "Все записи, которые сейчас есть в базе после обходов OVOS."],
  ["announcements_included", "Релевантные уведомления", "Уведомления, прошедшие фильтр M3 и оставшиеся в рабочей выборке."],
  ["details_total", "Разобраны детали", "Уведомления, по которым уже создана строка в monitoring_details."],
  ["downloads_success", "Успешно скачано", "Количество успешных попыток скачивания материалов."],
  ["files_kept", "Релевантные документы", "Файлы, которые не были исключены как нерелевантные."],
  ["material_identity_mismatch", "Материалы не совпали", "Скачанные файлы похожи на материалы другого проекта и требуют ручной ссылки."],
  ["manual_url_needed", "Свежие без ссылки", "Свежие кейсы из последнего обхода, где materials_url не найдена автоматически."],
  ["manual_url_recent", "Недавний хвост", "Недавние кейсы без ссылки, которые еще имеет смысл проверить вручную."],
];

async function fetchJson(url, options = {}) {
  const res = await fetch(url, {
    headers: { "Content-Type": "application/json" },
    ...options,
  });
  if (!res.ok) {
    const text = await res.text();
    throw new Error(`HTTP ${res.status}: ${text || "Internal Server Error"}`);
  }
  return res.json();
}

function escapeHtml(value) {
  return String(value ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#39;");
}

function formatValue(value) {
  if (value === null || value === undefined || value === "") {
    return "—";
  }
  return String(value);
}

function setText(id, value) {
  document.getElementById(id).textContent = value;
}

function setHtml(id, value) {
  document.getElementById(id).innerHTML = value;
}

function showError(message) {
  const box = document.getElementById("statusError");
  box.hidden = false;
  box.textContent = message;
}

function hideError() {
  const box = document.getElementById("statusError");
  box.hidden = true;
  box.textContent = "";
}

function renderCounts(counts = {}) {
  const html = COUNT_LABELS.map(([key, label, note]) => `
    <article class="count-card">
      <div class="count-label">${escapeHtml(label)}</div>
      <div class="count-value">${escapeHtml(formatValue(counts[key]))}</div>
      <div class="count-note">${escapeHtml(note)}</div>
    </article>
  `).join("");
  setHtml("countsGrid", html);
}

function renderCrawlSummary(summary) {
  if (!summary) {
    return "<div class=\"summary-empty\">Данных по последнему обходу пока нет.</div>";
  }
  const modeMap = {
    incremental: "Инкрементальный",
    full: "Полный",
    unknown: "Не определен",
  };
  return `
    <dl class="kv-list">
      <div><dt>Режим</dt><dd>${escapeHtml(modeMap[summary.crawl_mode] || summary.crawl_mode)}</dd></div>
      <div><dt>Новых</dt><dd>${escapeHtml(summary.new)}</dd></div>
      <div><dt>Обновленных</dt><dd>${escapeHtml(summary.updated)}</dd></div>
      <div><dt>Без изменений</dt><dd>${escapeHtml(summary.unchanged)}</dd></div>
      <div><dt>Страниц просмотрено</dt><dd>${escapeHtml(summary.pages_scanned)}</dd></div>
      <div><dt>Ранняя остановка</dt><dd>${summary.early_stop_triggered ? "Да" : "Нет"}</dd></div>
    </dl>
    <p class="summary-comment">${escapeHtml(summary.comment || "")}</p>
  `;
}

function renderDownloadSummary(summary) {
  if (!summary) {
    return "<div class=\"summary-empty\">Данных по загрузке материалов пока нет.</div>";
  }
  return `
    <dl class="kv-list">
      <div><dt>Кандидатов</dt><dd>${escapeHtml(summary.candidates)}</dd></div>
      <div><dt>Попыток</dt><dd>${escapeHtml(summary.attempts)}</dd></div>
      <div><dt>Успешно</dt><dd>${escapeHtml(summary.success)}</dd></div>
      <div><dt>Отложено</dt><dd>${escapeHtml(summary.pending)}</dd></div>
      <div><dt>Недоступны</dt><dd>${escapeHtml(summary.source_unavailable)}</dd></div>
      <div><dt>Ошибки</dt><dd>${escapeHtml(summary.failed)}</dd></div>
      <div><dt>Файлов сохранено</dt><dd>${escapeHtml(summary.files_saved)}</dd></div>
      <div><dt>Дубликатов закрыто</dt><dd>${escapeHtml(summary.duplicates_closed)}</dd></div>
    </dl>
    <p class="summary-comment">${escapeHtml(summary.comment || "")}</p>
  `;
}

function formatDateCell(value) {
  if (!value) {
    return "—";
  }
  return escapeHtml(String(value).replace("T", " ").replace("+00:00", " UTC"));
}

function renderProjects(projects = []) {
  if (!projects.length) {
    return "<div class=\"summary-empty\">Под обзор пока не попали проекты.</div>";
  }
  const rows = projects.map((item) => `
    <tr>
      <td>${escapeHtml(item.announcement_id)}</td>
      <td>${escapeHtml(item.title || "")}</td>
      <td>${escapeHtml(item.region || "—")}</td>
      <td>${escapeHtml(item.customer || "—")}</td>
      <td>${escapeHtml(formatValue(item.relevant_files))}</td>
      <td>${escapeHtml(formatValue(item.indexed_files))}</td>
    </tr>
  `).join("");
  return `
    <table class="data-table">
      <thead>
        <tr>
          <th>ID</th>
          <th>Проект</th>
          <th>Регион</th>
          <th>Заказчик</th>
          <th>Релевантных файлов</th>
          <th>Индексировано</th>
        </tr>
      </thead>
      <tbody>${rows}</tbody>
    </table>
  `;
}

function candidateLines(item) {
  const candidates = [
    item.materials_url_candidate_1,
    item.materials_url_candidate_2,
    item.materials_url_candidate_3,
  ].filter(Boolean);
  return candidates.length ? candidates.join("\n") : "—";
}

function sourceLines(item) {
  const sources = [
    item.materials_candidate_source_1,
    item.materials_candidate_source_2,
    item.materials_candidate_source_3,
  ].filter(Boolean);
  return sources.length ? sources.join(", ") : "—";
}

function renderNoticeLink(url) {
  if (!url) {
    return "—";
  }
  const safeUrl = escapeHtml(url);
  return `<a href="${safeUrl}" target="_blank" rel="noopener noreferrer">Открыть уведомление</a>`;
}

function formatAvailabilityWindow(item) {
  const openDate = item.materials_published_at || item.access_open_date;
  const deadline = item.materials_deadline || item.access_deadline;
  if (openDate && deadline) {
    return `${escapeHtml(openDate)} - ${escapeHtml(deadline)}`;
  }
  if (openDate) {
    return `с ${escapeHtml(openDate)}`;
  }
  if (deadline) {
    return `до ${escapeHtml(deadline)}`;
  }
  return "—";
}

function renderQueueTable(rows = [], emptyText) {
  if (!rows.length) {
    return `<div class="summary-empty">${escapeHtml(emptyText)}</div>`;
  }
  const tableRows = rows.map((item) => `
    <tr>
      <td>${escapeHtml(item.announcement_id)}</td>
      <td>${renderNoticeLink(item.post_url)}</td>
      <td>${escapeHtml(item.title || "")}</td>
      <td>${escapeHtml(item.region || "—")}</td>
      <td>${escapeHtml(item.customer || "—")}</td>
      <td>${formatAvailabilityWindow(item)}</td>
      <td>${formatDateCell(item.last_changed_at)}</td>
      <td>${formatDateCell(item.effective_deadline_with_grace)}</td>
      <td>${escapeHtml(candidateLines(item))}</td>
      <td>${escapeHtml(sourceLines(item))}</td>
      <td>${escapeHtml(formatManualAction(item.action_required))}</td>
    </tr>
  `).join("");
  return `
    <table class="data-table">
      <thead>
        <tr>
          <th>ID</th>
          <th>Уведомление OVOS</th>
          <th>Проект</th>
          <th>Регион</th>
          <th>Заказчик</th>
          <th>Окно доступности</th>
          <th>Когда изменилось уведомление</th>
          <th>Срок с резервом</th>
          <th>Кандидаты ссылок</th>
          <th>Откуда кандидаты</th>
          <th>Требуется действие</th>
        </tr>
      </thead>
      <tbody>${tableRows}</tbody>
    </table>
  `;
}

function formatManualAction(action) {
  if (action === "manual_url_needed") {
    return "Нужна ручная ссылка";
  }
  if (action === "material_mismatch") {
    return "Материалы не совпали с проектом";
  }
  return "—";
}

async function loadStatus() {
  setText("statusInfo", "Загрузка статуса...");
  setHtml("countsGrid", "");
  setHtml("crawlSummaryBox", "");
  setHtml("downloadSummaryBox", "");
  hideError();
  try {
    const data = await fetchJson("/api/status");
    renderCounts(data.counts || {});
    setText("statusInfo", "Статус базы и последних прогонов обновлен.");
    setHtml("crawlSummaryBox", renderCrawlSummary(data.latest_crawl_summary));
    setHtml("downloadSummaryBox", renderDownloadSummary(data.latest_download_summary));
  } catch (err) {
    setText("statusInfo", "Статус не удалось загрузить.");
    showError(`Ошибка получения статуса: ${err.message}`);
  }
}

async function askQuestion() {
  const question = document.getElementById("questionInput").value.trim();
  const answerBox = document.getElementById("answerBox");
  const sourcesBox = document.getElementById("sourcesBox");
  sourcesBox.innerHTML = "";
  if (!question) {
    answerBox.textContent = "Введите вопрос.";
    return;
  }
  answerBox.textContent = "Обработка запроса...";
  try {
    const data = await fetchJson("/api/ask", {
      method: "POST",
      body: JSON.stringify({ question, top_k: 5 }),
    });
    answerBox.textContent = data.answer || "Пустой ответ.";
    const sources = data.sources || [];
    if (!sources.length) {
      sourcesBox.innerHTML = "<div class=\"summary-empty\">Источники не найдены.</div>";
      return;
    }
    sourcesBox.innerHTML = sources.map((src) => `
      <article class="source-item">
        <div class="source-title">ID ${escapeHtml(src.announcement_id)} | ${escapeHtml(src.file_name || "")}</div>
        <div class="source-meta">score=${escapeHtml(src.score)} | materials_url=${escapeHtml(src.materials_url || "—")}</div>
        <div class="source-excerpt">${escapeHtml(src.excerpt || "")}</div>
      </article>
    `).join("");
  } catch (err) {
    answerBox.textContent = `Ошибка: ${err.message}`;
  }
}

async function buildSummary() {
  const limit = Number(document.getElementById("summaryLimit").value) || 20;
  const summaryBox = document.getElementById("summaryBox");
  summaryBox.textContent = "Формирование обзора...";
  setHtml("projectsBox", "");
  try {
    const data = await fetchJson("/api/project-summary", {
      method: "POST",
      body: JSON.stringify({ limit }),
    });
    summaryBox.textContent = data.summary || "Сводка не сформирована.";
    setHtml("projectsBox", renderProjects(data.projects || []));
  } catch (err) {
    summaryBox.textContent = `Ошибка: ${err.message}`;
  }
}

async function loadManualQueue() {
  const limit = Number(document.getElementById("manualQueueLimit").value) || 50;
  setText("manualQueueMeta", "Загрузка очередей...");
  setHtml("mismatchQueueBox", "");
  setHtml("freshQueueBox", "");
  setHtml("recentQueueBox", "");
  try {
    const data = await fetchJson(`/api/manual-url-needed?limit=${encodeURIComponent(limit)}`);
    setText(
      "manualQueueMeta",
      `Свежих кейсов: ${data.fresh_count}. Недавнего хвоста: ${data.recent_count}. Последний crawl: ${formatValue(data.latest_crawl_started_at)}.`
    );
    const mismatchRows = data.material_mismatch_rows || [];
    setText("mismatchQueueMeta", `Показано ${mismatchRows.length} строк.`);
    setText("freshQueueMeta", `Показано ${data.fresh_rows.length} строк.`);
    setText("recentQueueMeta", `Показано ${data.recent_rows.length} строк.`);
    setHtml("mismatchQueueBox", renderQueueTable(mismatchRows, "Кейсов с несовпадением материалов сейчас нет."));
    setHtml("freshQueueBox", renderQueueTable(data.fresh_rows || [], "Свежих кейсов без найденной ссылки сейчас нет."));
    setHtml("recentQueueBox", renderQueueTable(data.recent_rows || [], "Недавних unresolved-кейсов без ссылки сейчас нет."));
  } catch (err) {
    setText("manualQueueMeta", `Ошибка загрузки очередей: ${err.message}`);
    setText("mismatchQueueMeta", "");
    setText("freshQueueMeta", "");
    setText("recentQueueMeta", "");
  }
}

async function saveManualMaterialsUrl() {
  const announcementId = Number(document.getElementById("manualAnnouncementId").value);
  const materialsUrl = document.getElementById("manualMaterialsUrl").value.trim();
  const box = document.getElementById("manualSaveBox");
  if (!announcementId || !materialsUrl) {
    box.textContent = "Нужно заполнить и ID уведомления, и ссылку на материалы.";
    return;
  }
  box.textContent = "Сохраняю ссылку и ставлю кейс в очередь...";
  try {
    const data = await fetchJson("/api/manual-materials-url", {
      method: "POST",
      body: JSON.stringify({ announcement_id: announcementId, materials_url: materialsUrl }),
    });
    box.textContent = `Ссылка сохранена. announcement_id=${data.announcement_id}, status=${data.status}.`;
    document.getElementById("manualMaterialsUrl").value = "";
    document.getElementById("manualReviewComment").value = "";
    await loadStatus();
    await loadManualQueue();
  } catch (err) {
    box.textContent = `Ошибка: ${err.message}`;
  }
}

async function markManualMaterialsNotFound() {
  const announcementId = Number(document.getElementById("manualAnnouncementId").value);
  const comment = document.getElementById("manualReviewComment").value.trim();
  const box = document.getElementById("manualSaveBox");
  if (!announcementId) {
    box.textContent = "Нужно указать ID уведомления.";
    return;
  }
  box.textContent = "Сохраняю результат ручной проверки...";
  try {
    const data = await fetchJson("/api/manual-materials-not-found", {
      method: "POST",
      body: JSON.stringify({ announcement_id: announcementId, comment }),
    });
    box.textContent = `Результат сохранен. announcement_id=${data.announcement_id}, status=${data.status}.`;
    document.getElementById("manualMaterialsUrl").value = "";
    document.getElementById("manualReviewComment").value = "";
    await loadManualQueue();
  } catch (err) {
    box.textContent = `Ошибка: ${err.message}`;
  }
}

document.getElementById("refreshStatus").addEventListener("click", loadStatus);
document.getElementById("askBtn").addEventListener("click", askQuestion);
document.getElementById("summaryBtn").addEventListener("click", buildSummary);
document.getElementById("manualQueueBtn").addEventListener("click", loadManualQueue);
document.getElementById("manualSaveBtn").addEventListener("click", saveManualMaterialsUrl);
document.getElementById("manualNotFoundBtn").addEventListener("click", markManualMaterialsNotFound);

loadStatus();
loadManualQueue();
