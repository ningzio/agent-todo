"use strict";

// The shell and all task views consume the same overview snapshot. Task actions,
// Markdown, attachment handling and event pagination live in dashboard.js.
Object.assign(state, { view: "list", executors: [], group: "attention", collapsed: new Set(),
  navOpen: false, upgradeOnly: false, selectedWorker: null });
const TASK_STATES = ["draft", "queued", "running", "blocked", "in_review", "done", "failed", "cancelled"];
const STATUS_ICON = { draft: "pending", queued: "clock", running: "dot", blocked: "alert",
  in_review: "review", done: "check", failed: "close", cancelled: "minus" };
Object.assign(ICONS, {
  logo: '<circle cx="6" cy="5" r="2.5"/><circle cx="18" cy="5" r="2.5"/><circle cx="12" cy="19" r="2.5"/><path d="M8.5 5h7M7 7.3l4 9.3M17 7.3l-4 9.3"/>',
  sun: '<circle cx="12" cy="12" r="4"/><path d="M12 2v2m0 16v2M2 12h2m16 0h2M5 5l1.5 1.5m11 11L19 19M5 19l1.5-1.5m11-11L19 5"/>',
  moon: '<path d="M21 13a9 9 0 0 1-10-10 9 9 0 1 0 10 10Z"/>',
  filter: '<path d="M4 6h16M7 12h10m-7 6h4"/>',
});

function applyTheme(theme, persist = false) {
  document.documentElement.dataset.theme = theme;
  if (persist) { try { localStorage.setItem("agenthub-theme", theme); } catch { /* Private storage may be unavailable. */ } }
  const button = $("#theme-toggle");
  if (button) {
    button.innerHTML = icon(theme === "dark" ? "sun" : "moon") + `<span>${theme === "dark" ? "浅色主题" : "深色主题"}</span>`;
    button.setAttribute("aria-label", theme === "dark" ? "切换到浅色主题" : "切换到深色主题");
  }
}
let savedTheme;
try { savedTheme = localStorage.getItem("agenthub-theme"); } catch { /* Use system preference. */ }
applyTheme(["light", "dark"].includes(savedTheme) ? savedTheme : matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light");

function setView(view) {
  if (!["list", "board", "workers"].includes(view)) return;
  state.view = view; state.navOpen = false; state.workerPanel = null;
  history.replaceState(null, "", `#${view}`);
  renderBoard();
}
const taskExecutor = task => task.executor || task.stage_executor || "unassigned";
const rawTaskWorker = task => task.worker_id || task.locked_by_worker_id || task.session_refs?.[task.current_stage || task.stage]?.worker_id;
const compactVersion = version => version?.sha && version.sha.toLowerCase() !== "unknown"
  ? version.sha.slice(0, 7) : version?.package_version && version.package_version.toLowerCase() !== "unknown" ? `v${version.package_version}` : "未知";
const priorityLabel = task => `<span class="priority ${task.priority === "P0" ? "urgent" : ""}" title="${esc(PRIORITY[task.priority] || task.priority)}">${icon("queue")}${esc(task.priority || "—")}</span>`;
const statusCode = task => `<span class="state-code tone-${STATUS[task.status] ? task.status : "queued"}" title="${esc(taskStatusLabel(task))}">${icon(STATUS_ICON[task.status])}${esc(task.status)}</span>`;
const executorCell = task => `<span class="executor-cell"><span class="executor-mark" aria-hidden="true">${esc(taskExecutor(task).slice(0, 1).toUpperCase())}</span>${esc(taskExecutor(task) === "unassigned" ? "未分配" : taskExecutor(task))}</span>`;

function filteredTasks() {
  const query = state.search.trim().toLocaleLowerCase();
  return state.tasks.filter(task => (state.status === "all" || task.status === state.status ||
    (state.status === "attention" && ["blocked", "in_review"].includes(task.status))) &&
    (!state.executors.length || state.executors.includes(taskExecutor(task))) &&
    (!query || [task.id, task.title, taskExecutor(task), task.repo, task.priority, rawTaskWorker(task),
      taskStatusLabel(task), task.status, task.workflow_type, WORKFLOW[task.workflow_type],
      STAGE[task.stage], task.stage, task.last_progress_message, task.result_summary].join(" ").toLocaleLowerCase().includes(query)));
}
function resetFilters() {
  state.status = "all"; state.search = ""; state.executors = [];
  renderBoard(); $("#board-search")?.focus();
}
function selectTaskStatus(status) {
  state.status = status;
  if (TASK_STATES.includes(status)) state.column = status;
  if (state.view === "workers") state.view = "list";
  state.navOpen = false; renderBoard();
}
function taskGroups(tasks) {
  if (state.group === "none") return [{ id: "all", name: "全部任务", items: tasks }];
  if (state.group === "status") return TASK_STATES.map(id => ({ id, name: `${STATUS[id]} · ${id}`, items: tasks.filter(t => t.status === id) }));
  return [
    { id: "attention", name: "需要处理", note: "待设计审批、验收与答复", statuses: ["in_review", "blocked"] },
    { id: "active", name: "进行中", note: "执行、排队与提案", statuses: ["running", "queued", "draft"] },
    { id: "ended", name: "已结束", note: "完成、失败与取消", statuses: ["done", "failed", "cancelled"] },
  ].map(g => ({ ...g, items: tasks.filter(t => g.statuses.includes(t.status)) }));
}
function listView(tasks) {
  return `<table class="task-table"><colgroup>${["id", "title", "state", "workflow", "executor", "worker", "priority", "progress", "updated"].map(c => `<col class="col-${c}">`).join("")}</colgroup>
    <thead><tr>${["任务号", "标题", "状态", "工作流", "执行者", "所在 Worker", "优先级", "最近进度", "更新时间"].map(c => `<th scope="col">${c}</th>`).join("")}</tr></thead>
    ${taskGroups(tasks).filter(g => g.items.length).map(group => `<tbody>
      ${state.group !== "none" ? `<tr class="task-group"><th colspan="9"><button data-group="${group.id}" aria-expanded="${!state.collapsed.has(group.id)}">${icon("chevron")}<strong>${esc(group.name)}</strong><span>${group.items.length}</span><span class="group-note">${esc(group.note || "")}</span></button></th></tr>` : ""}
      ${state.collapsed.has(group.id) && state.group !== "none" ? "" : group.items.map(task => `<tr class="task-row" data-id="${esc(task.id)}" data-status="${esc(task.status)}">
        <td class="task-id">${esc(task.id)}</td><td><button class="task-open" data-task="${esc(task.id)}" title="${esc(task.title)}">${esc(task.title)}</button></td>
        <td>${statusCode(task)}</td><td class="workflow-code" title="${esc(WORKFLOW[task.workflow_type])}">${esc(task.workflow_type)}</td>
        <td>${executorCell(task)}</td><td class="task-worker" title="${esc(taskWorker(task))}">${rawTaskWorker(task) ? workerDot(state.workers.find(w => w.id === rawTaskWorker(task)) || {}) : ""}${esc(taskWorker(task))}</td>
        <td>${priorityLabel(task)}</td><td class="task-progress" title="${esc(progressSentence(task))}">${task.needs_human ? icon("alert") : ""}${esc(progressSentence(task))}</td>
        <td><time datetime="${esc(task.updated_at || "")}" title="${esc(formatTime(task.updated_at))}">${esc(relativeTime(task.updated_at))}</time></td></tr>`).join("")}</tbody>`).join("")}</table>`;
}
function boardView(tasks) {
  return `<nav class="mobile-columns" aria-label="切换状态列">${TASK_STATES.map(id => `<button data-column="${id}" aria-pressed="${state.column === id}">${STATUS[id]}<span>${tasks.filter(t => t.status === id).length}</span></button>`).join("")}</nav>
    <div class="board-grid">${TASK_STATES.map(id => `<section class="column ${state.column === id ? "mobile-active" : ""}" data-column-section="${id}" aria-label="${STATUS[id]}">
      <div class="column-heading"><h2>${icon(STATUS_ICON[id])}${STATUS[id]}<span class="column-count">${tasks.filter(t => t.status === id).length}</span></h2><code>${id}</code></div>
      <div class="column-list">${tasks.filter(t => t.status === id).map(card).join("") || '<p class="column-empty">暂无任务</p>'}</div></section>`).join("")}</div>`;
}
function renderBoardTasks() {
  if (state.view === "workers") return;
  const host = $("#board-content"), focusedTask = document.activeElement?.closest("[data-id]")?.dataset.id;
  const scroll = { left: host.scrollLeft, top: host.scrollTop };
  const tasks = filteredTasks().sort((a, b) => (Date.parse(b.updated_at) || 0) - (Date.parse(a.updated_at) || 0));
  if (state.view === "board" && tasks.length && !tasks.some(t => t.status === state.column)) state.column = tasks[0].status;
  host.innerHTML = tasks.length ? state.view === "list" ? listView(tasks) : boardView(tasks) : `<div class="empty-state">${icon("inbox")}<p>${state.tasks.length ? "没有匹配的任务" : "暂无任务"}</p><p class="muted">${state.tasks.length ? "试试其他关键词或筛选条件。" : "点击新建任务，开始安排工作。"}</p><button class="btn" id="clear-filters">清除筛选</button></div>`;
  $("#board-count").textContent = `${tasks.length} / ${state.tasks.length} 个已载入任务${state.tasks.length >= 300 ? " · 最近 300 项" : ""}`;
  $("#clear-filters")?.addEventListener("click", resetFilters);
  const clear = $("#toolbar-clear"); if (clear) clear.hidden = !(state.search || state.status !== "all" || state.executors.length);
  host.querySelectorAll(".task-open, .card").forEach(el => {
    el.onclick = guard(() => { el.focus({ preventScroll: true }); return showDetail(el.dataset.task || el.dataset.id); });
    if (el.classList.contains("card")) el.onkeydown = guard(async event => { if (event.target === el && ["Enter", " "].includes(event.key)) { event.preventDefault(); await showDetail(el.dataset.id); } });
  });
  host.querySelectorAll("[data-group]").forEach(el => el.onclick = () => {
    state.collapsed.has(el.dataset.group) ? state.collapsed.delete(el.dataset.group) : state.collapsed.add(el.dataset.group);
    renderBoardTasks(); host.querySelector(`[data-group="${el.dataset.group}"]`)?.focus({ preventScroll: true });
  });
  host.querySelectorAll("[data-column]").forEach(el => el.onclick = () => { state.column = el.dataset.column; renderBoardTasks(); host.querySelector(`[data-column="${state.column}"]`)?.focus({ preventScroll: true }); });
  host.scrollLeft = scroll.left; host.scrollTop = scroll.top;
  if (focusedTask) taskTrigger(focusedTask)?.focus({ preventScroll: true });
}
function taskTrigger(id) { return [...root.querySelectorAll(".task-open, .card")].find(el => (el.dataset.task || el.dataset.id) === id); }
function focusTask(id) {
  const task = state.tasks.find(t => t.id === id);
  if (task) state.column = task.status;
  renderBoardTasks(); taskTrigger(id)?.focus({ preventScroll: true });
}
function sidebar() {
  const executors = [...new Set(["codex", "antigravity", "cue", ...state.tasks.map(taskExecutor)])].filter(id => id !== "unassigned" || state.tasks.some(t => taskExecutor(t) === id));
  const count = id => state.tasks.filter(t => t.status === id).length;
  return `<aside class="board-rail ${state.navOpen ? "nav-open" : ""}" aria-label="任务空间" data-background>${brand(false)}
    <div class="workspace-label">${icon("folder")}<span>个人工作空间<small>任务总控</small></span></div>
    <nav class="rail-navigation" aria-label="视图">${[["list", "全部任务", "queue", state.tasks.length], ["attention", "需要处理", "alert", count("blocked") + count("in_review")], ["board", "看板", "board", ""], ["workers", "Workers", "worker", state.workers.length]].map(([id, label, glyph, n]) => `<button ${id === "attention" ? 'data-filter="attention"' : `data-view="${id}"`} class="rail-item ${id === state.view && state.status !== "attention" || id === "attention" && state.status === "attention" && state.view !== "workers" ? "active" : ""}"${id === state.view ? ' aria-current="page"' : ""}>${icon(glyph)}<span>${label}</span><span class="nav-count">${n}</span></button>`).join("")}</nav>
    <section class="rail-module"><h2>状态</h2>${TASK_STATES.map(id => `<button class="rail-item ${state.status === id ? "active" : ""}" data-status="${id}" aria-pressed="${state.status === id}">${icon(STATUS_ICON[id])}<span>${STATUS[id]}</span><span class="nav-count">${count(id)}</span></button>`).join("")}</section>
    <section class="rail-module"><h2>执行者</h2>${executors.map(id => `<label class="executor-filter"><input type="checkbox" data-executor="${esc(id)}" ${state.executors.includes(id) ? "checked" : ""}><span>${esc(id === "unassigned" ? "未分配" : id)}</span><span class="nav-count">${state.tasks.filter(t => taskExecutor(t) === id).length}</span></label>`).join("")}</section>
    <div class="rail-bottom"><button id="theme-toggle" class="rail-item"></button><button id="rail-ob" class="rail-item">${icon("inbox")}通知发件箱</button><button id="out" class="rail-item">${icon("logout")}退出</button><div class="rail-hub"><span class="dot online"></span>Hub <code title="${esc(versionText(state.hubVersion))}">${esc(compactVersion(state.hubVersion))}</code></div></div></aside>`;
}
function workerView() {
  const visible = state.workers.filter(w => !state.upgradeOnly || w.version_mismatch === true).sort((a, b) => a.id.localeCompare(b.id));
  let selected = state.workers.find(w => w.id === state.selectedWorker && visible.includes(w)) || visible[0];
  state.selectedWorker = selected?.id || null;
  const count = state.workers.filter(workerOnline).length;
  const running = state.workers.reduce((n, w) => n + (Number(w.running_count) || 0), 0), capacity = state.workers.reduce((n, w) => n + (Number(w.max_concurrency) || 0), 0);
  return `<section class="workers-view"><div class="worker-summary"><span><span class="dot online"></span> ${count} 在线</span><span><strong>${running} / ${capacity}</strong> 并发已占用</span><span class="upgrade-summary">${state.workers.filter(w => w.version_mismatch === true).length} 个节点待升级</span><span class="hub-version">Hub ${esc(versionText(state.hubVersion))}</span></div>
    <div class="worker-toolbar"><span>节点按名称排列</span><label><input id="upgrade-only" type="checkbox" ${state.upgradeOnly ? "checked" : ""}>只看待升级</label></div>
    <div class="workers-table-wrap"><table class="workers-table"><thead><tr>${["Worker", "状态 / 心跳", "运行版本", "并发占用", "能力标签"].map(x => `<th scope="col">${x}</th>`).join("")}</tr></thead><tbody>${visible.map(w => `<tr class="worker-row ${w === selected ? "selected" : ""}" data-worker-select="${esc(w.id)}"><td><button class="worker-select" data-select-worker="${esc(w.id)}" aria-pressed="${w === selected}">${icon("worker")}<span>${esc(w.id)}</span>${icon("chevron")}</button></td>
      <td><span class="worker-detail-status">${workerDot(w)}${workerOnline(w) ? "在线" : "离线"}</span><time datetime="${esc(w.last_heartbeat_at)}" title="${esc(formatTime(w.last_heartbeat_at))}">${esc(relativeTime(w.last_heartbeat_at))}</time></td>
      <td><code title="${esc(versionText(w.version, true))}">${esc(compactVersion(w.version))}</code> ${upgradeBadge(w)}${w.version_mismatch === false ? '<span class="version-matched">与 Hub 一致</span>' : w.version_mismatch === null || w.version_mismatch === undefined ? '<span class="muted">无法比较</span>' : ""}<small>${esc(w.version?.package_version ? `v${w.version.package_version}` : "未知（旧版本）")}</small></td>
      <td><span>${esc(w.running_count)} / ${esc(w.max_concurrency)}</span><small>${workerOnline(w) ? Number(w.running_count) >= Number(w.max_concurrency) ? "已满载" : `${Math.max(0, w.max_concurrency - w.running_count)} 个空闲槽位` : "离线"}</small></td>
      <td><div class="capability-tags">${(w.capabilities || []).map(c => `<span>${esc(c)}</span>`).join("") || '<span>未上报能力</span>'}</div></td></tr>`).join("")}</tbody></table></div>
    ${!visible.length ? '<p class="workers-empty">当前没有符合条件的 Worker。</p>' : ""}
    <div class="worker-secondary"><section class="worker-active-tasks"><h2>${selected ? esc(selected.id) : "Worker"} <span class="muted">当前执行</span></h2>${selected ? state.tasks.filter(t => rawTaskWorker(t) === selected.id && t.status === "running").map(t => `<button class="worker-task" data-task="${esc(t.id)}"><span class="task-id">${esc(t.id)}</span><span><strong>${esc(t.title)}</strong><small>${esc(t.workflow_type)} · ${esc(taskExecutor(t))} · ${esc(progressSentence(t))}</small></span>${statusCode(t)}${icon("chevron")}</button>`).join("") || '<p class="muted">当前没有执行中的任务。</p>' : '<p class="muted">选择一个节点查看执行情况。</p>'}<p class="worker-note">任务执行者与所需能力均匹配时，节点才可领取。</p></section>
    <section class="version-alignment"><h2>版本对齐</h2><p class="muted">按 Hub 返回的版本对比结果显示；未知版本不推断升级状态。</p><dl><div><dt>Hub</dt><dd><code>${esc(compactVersion(state.hubVersion))}</code><span>基准版本</span></dd></div>${state.workers.map(w => `<div><dt>${esc(w.id)}</dt><dd><code>${esc(compactVersion(w.version))}</code><span>${w.version_mismatch === true ? upgradeBadge(w) : w.version_mismatch === false ? "一致" : "未知"}</span></dd></div>`).join("")}</dl></section></div></section>`;
}
function renderBoard() {
  const focused = document.activeElement, focusedId = focused?.id;
  const selectedTask = focused?.closest("[data-id]")?.dataset.id;
  const selection = focusedId === "board-search" ? [focused.selectionStart, focused.selectionEnd] : null;
  const scrollHost = $("#board-content"), scroll = { top: scrollHost?.scrollTop || 0, left: scrollHost?.scrollLeft || 0 };
  const railTop = $(".board-rail")?.scrollTop || 0;
  const heading = state.view === "workers" ? "Workers" : state.view === "board" ? "任务看板" : state.status === "attention" ? "需要处理" : "全部任务";
  root.innerHTML = `${sidebar()}<header class="topbar" data-background><button id="menu" class="btn icon-btn" aria-label="打开导航菜单" aria-expanded="${state.navOpen}">${icon("menu")}</button><div class="breadcrumb"><span>工作空间</span>${icon("chevron")}<strong>${state.view === "workers" ? "Workers" : "任务"}</strong></div><label class="search-field">${icon("search")}<input type="search" id="board-search" aria-label="搜索任务" placeholder="搜索任务号、标题、Worker…" value="${esc(state.search)}"><kbd>/</kbd></label>${workerBar()}<button id="new" class="btn btn-primary">${icon("plus")}<span>新建任务</span></button><nav class="actions" aria-label="空间操作"><button id="refresh" class="btn btn-quiet icon-btn" aria-label="刷新">${icon("refresh")}</button></nav></header>
    <main class="workspace ${state.view === "workers" ? "workers-workspace" : ""}" data-background><div class="board-intro"><h1 id="board-title">${heading}<span class="heading-count">${state.view === "workers" ? state.workers.length : filteredTasks().length}</span></h1><span class="scope-label">${state.view === "workers" ? "执行节点" : "所有仓库"}</span>${state.view === "workers" ? '<button class="btn" id="workers-refresh">刷新状态</button>' : `<div class="view-switch" aria-label="任务视图"><button data-view="list" aria-pressed="${state.view === "list"}">${icon("queue")}列表</button><button data-view="board" aria-pressed="${state.view === "board"}">${icon("board")}看板</button></div>`}</div>
    ${state.view === "workers" ? "" : `<section class="board-toolbar" aria-label="任务筛选"><label>${icon("filter")}<select id="status-filter" aria-label="筛选任务状态">${[["all", "全部状态"], ["attention", "需要处理"], ...Object.entries(STATUS)].map(([id, label]) => `<option value="${id}" ${state.status === id ? "selected" : ""}>${label}</option>`).join("")}</select></label>${state.view === "list" ? `<label class="group-control">${icon("board")}<select id="group-by" aria-label="任务分组">${[["attention", "关注优先"], ["status", "按状态分组"], ["none", "不分组"]].map(([id, label]) => `<option value="${id}" ${state.group === id ? "selected" : ""}>${label}</option>`).join("")}</select></label>` : '<span class="muted">8 个状态列</span>'}<button id="toolbar-clear" class="btn btn-quiet" ${state.search || state.status !== "all" || state.executors.length ? "" : "hidden"}>清除筛选</button><span class="sort-note">最近更新优先</span></section>`}
    <div id="board-content" class="${state.view === "board" ? "board-content" : ""}">${state.view === "workers" ? workerView() : ""}</div><footer class="board-footer"><span id="board-count" role="status">${state.workers.length} 个 Worker</span><span class="sync-note"><span class="dot online"></span>已同步 ${esc(formatTime(state.loadedAt))}</span></footer></main><div id="modal"></div>`;
  applyTheme(document.documentElement.dataset.theme);
  bindWorkerBar(); renderBoardTasks();
  root.querySelectorAll("[data-view]").forEach(el => el.onclick = () => setView(el.dataset.view));
  root.querySelectorAll(".board-rail [data-status]").forEach(el => el.onclick = () => selectTaskStatus(el.dataset.status));
  root.querySelectorAll("[data-filter]").forEach(el => el.onclick = () => selectTaskStatus(el.dataset.filter));
  root.querySelectorAll("[data-executor]").forEach(el => el.onchange = () => { state.executors = [...root.querySelectorAll("[data-executor]:checked")].map(c => c.dataset.executor); if (state.view === "workers") state.view = "list"; renderBoard(); });
  $("#status-filter")?.addEventListener("change", e => selectTaskStatus(e.target.value));
  $("#group-by")?.addEventListener("change", e => { state.group = e.target.value; state.collapsed.clear(); renderBoardTasks(); });
  $("#toolbar-clear")?.addEventListener("click", resetFilters);
  $("#theme-toggle").onclick = () => applyTheme(document.documentElement.dataset.theme === "dark" ? "light" : "dark", true);
  $("#new").onclick = showCreate; $("#rail-ob").onclick = guard(showOutbox);
  $("#menu").onclick = () => { state.navOpen = !state.navOpen; $(".board-rail").classList.toggle("nav-open", state.navOpen); $("#menu").setAttribute("aria-expanded", String(state.navOpen)); };
  $("#refresh").onclick = guard(async () => { $("#refresh").disabled = true; try { await load(); } finally { if ($("#refresh")) $("#refresh").disabled = false; } });
  $("#workers-refresh")?.addEventListener("click", guard(load));
  $("#out").onclick = guard(async () => { await api("/api/auth/logout", { method: "POST" }); renderLogin(); });
  $("#board-search").oninput = event => { state.search = event.target.value; if (state.view === "workers") { state.view = "list"; renderBoard(); } else renderBoardTasks(); };
  $("#upgrade-only")?.addEventListener("change", e => { state.upgradeOnly = e.target.checked; renderBoard(); });
  root.querySelectorAll("[data-select-worker]").forEach(el => el.onclick = () => { state.selectedWorker = el.dataset.selectWorker; renderBoard(); root.querySelector(`[data-select-worker="${CSS.escape(state.selectedWorker)}"]`)?.focus({ preventScroll: true }); });
  root.querySelectorAll(".worker-task").forEach(el => el.onclick = guard(() => { el.focus({ preventScroll: true }); return showDetail(el.dataset.task); }));
  if (focusedId && document.getElementById(focusedId)) { const target = document.getElementById(focusedId); target.focus({ preventScroll: true }); if (selection) target.setSelectionRange(...selection); }
  else if (selectedTask) taskTrigger(selectedTask)?.focus({ preventScroll: true });
  $("#board-content").scrollTop = scroll.top; $("#board-content").scrollLeft = scroll.left;
  $(".board-rail").scrollTop = railTop;
}
document.addEventListener("keydown", event => {
  if (event.key === "/" && state.authenticated && !state.dialogOpen && !["INPUT", "TEXTAREA", "SELECT"].includes(document.activeElement.tagName)) { event.preventDefault(); $("#board-search")?.focus(); }
  if (event.key === "Escape" && state.navOpen) { state.navOpen = false; $(".board-rail")?.classList.remove("nav-open"); $("#menu")?.setAttribute("aria-expanded", "false"); $("#menu")?.focus(); }
});
if (["list", "board", "workers"].includes(location.hash.slice(1))) state.view = location.hash.slice(1);
guard(load)();
setInterval(() => { if (state.authenticated && !state.dialogOpen && !document.hidden) guard(load)(); }, 15000);
