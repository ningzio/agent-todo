"use strict";

const $ = (selector, scope = document) => scope.querySelector(selector);
const esc = value => String(value ?? "").replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const root = $("#app");
const SPACE_DEFAULTS = [
  { id: "agenthub", name: "AgentHub", mark: "A", source: "agent-todo" },
  { id: "mandou", name: "漫读", mark: "漫", source: "rss-pipeline" },
  { id: "testbox", name: "测试", mark: "测", source: "testbox" },
  { id: "inbox", name: "未归类", mark: "未", source: "其他 repo" },
];
const TASK_PAGE_SIZE = 12;
function readStoredSpace() {
  try {
    const stored = localStorage.getItem("agenthub-space");
    return SPACE_DEFAULTS.some(space => space.id === stored) ? stored : "agenthub";
  } catch { return "agenthub"; }
}
function readStoredSidebarWidth() {
  try {
    const stored = localStorage.getItem("agenthub-sidebar-width");
    if (stored === null) return 236;
    const width = Number(stored);
    return Number.isFinite(width) ? Math.min(360, Math.max(72, width)) : 236;
  } catch { return 236; }
}
const state = { workers: [], tasks: [], total: 0, byStatus: {}, loadedAt: null, authenticated: false, dialogOpen: false,
  statuses: [], terminalHours: "48", visibleTaskCount: TASK_PAGE_SIZE, search: "", column: "in_review", menuOpen: false,
  spaceMenuOpen: false, spaceMenuFocus: null, mobileNavOpen: false,
  hubVersion: null, spaces: SPACE_DEFAULTS, selectedSpace: readStoredSpace(), view: "overview", taskView: "list", sidebarWidth: readStoredSidebarWidth(), sidebarCollapsed: false,
  theme: "light", boardDragging: null, selectedWorker: null, upgradesOnly: false,
  analytics: null, analyticsRange: "7d", analyticsLoading: false };try { if (localStorage.getItem("agenthub-theme") === "dark") state.theme = "dark"; } catch {}
try { if (localStorage.getItem("agenthub-task-view") === "board") state.taskView = "board"; } catch {}
try { state.sidebarCollapsed = localStorage.getItem("agenthub-sidebar-collapsed") === "true" || state.sidebarWidth < 176; } catch {}
document.documentElement.dataset.theme = state.theme;
let noticeTimer, detailTimer, returnFocus, detailRequest = 0;
let previewReturnId, previewCleanup, currentDetailView, sidebarResizeCleanup;
let overviewRequest = 0;
const live = { source: null, cursor: null, connected: false, retryTimer: null, refreshTimer: null,
  retryDelay: 1000, generation: 0, authGeneration: 0, refreshing: false, pendingSnapshot: false, pendingDetail: null,
  repaintPending: false, composing: false, reconnecting: false };

function liveRefreshBlocked() {
  return !state.authenticated || document.hidden || state.boardDragging || live.composing ||
    Boolean($("#lightbox")) || $(".drawer")?.getAttribute("aria-modal") === "true";
}
function scheduleLiveRefresh() {
  if (live.refreshTimer || live.refreshing || liveRefreshBlocked()) return;
  live.refreshTimer = setTimeout(() => { live.refreshTimer = null; void flushLiveRefresh(); }, 150);
}
async function flushLiveRefresh() {
  if (live.refreshing || liveRefreshBlocked()) return;
  live.refreshing = true;
  let succeeded = false, detailId = null;
  try {
    if (live.pendingSnapshot) {
      live.pendingSnapshot = false;
      await load({ background: true });
    } else if (live.repaintPending && !state.dialogOpen) {
      live.repaintPending = false;
      renderBoard();
    }
    if (!liveRefreshBlocked() && live.pendingDetail) {
      const id = live.pendingDetail;
      detailId = id;
      live.pendingDetail = null;
      if ($(".drawer")?.dataset.taskId === id) await showDetail(id, { background: true });
    }
    succeeded = true;
  } catch {
    live.pendingSnapshot = true;
    if ($(".drawer")?.dataset.taskId === detailId) live.pendingDetail = detailId;
  } // Retry on reconnect or the next reconciliation tick.
  finally {
    live.refreshing = false;
    if (succeeded && (live.pendingSnapshot || live.pendingDetail)) scheduleLiveRefresh();
  }
}
function receiveLiveEvent(event) {
  if (!Number.isSafeInteger(event.id) || event.id <= (live.cursor ?? -1) || typeof event.task_id !== "string") return;
  live.cursor = event.id;
  if (event.type === "worker.drain.timeout" && typeof event.payload?.worker_id === "string") {
    notify(`Worker ${event.payload.worker_id} 排空超时，仍有任务运行；排空状态已保留。`);
  }
  live.pendingSnapshot = true;
  if ($(".drawer")?.dataset.taskId === event.task_id) live.pendingDetail = event.task_id;
  scheduleLiveRefresh();
}
function stopLive({ reset = false } = {}) {
  live.generation++;
  live.source?.close(); live.source = null; live.connected = false;
  live.reconnecting = false;
  clearTimeout(live.retryTimer); live.retryTimer = null;
  clearTimeout(live.refreshTimer); live.refreshTimer = null;
  if (reset) {
    live.authGeneration++;
    live.cursor = null; live.retryDelay = 1000;
    live.pendingSnapshot = live.repaintPending = false; live.pendingDetail = null;
    live.composing = false;
  }
}
function resumeDetailPolling() {
  clearDetailTimer();
  const id = $(".drawer")?.dataset.taskId;
  if (!live.connected && id && !liveRefreshBlocked() && state.tasks.some(task => task.id === id && task.status === "running")) {
    detailTimer = setTimeout(() => { if (!live.connected && !liveRefreshBlocked() && $(".drawer")?.dataset.taskId === id) guard(showDetail)(id, { background: true }); }, 5000);
  }
}
function queueLiveReconnect() {
  if (!state.authenticated || document.hidden || live.retryTimer || live.reconnecting || live.cursor === null) return;
  const generation = live.generation;
  const delay = Math.min(30000, live.retryDelay * (.8 + Math.random() * .4));
  live.retryDelay = Math.min(30000, live.retryDelay * 2);
  live.retryTimer = setTimeout(async () => {
    live.retryTimer = null;
    live.reconnecting = true;
    let succeeded = false;
    try {
      await api("/api/auth/me");
      if (generation !== live.generation || document.hidden) return;
      let page;
      do {
        page = await api(withSpace(`/api/ui/events?after_id=${live.cursor}&limit=100`));
        if (generation !== live.generation || document.hidden) return;
        page.events.forEach(receiveLiveEvent);
        // Advance over internal/system IDs and gaps even when there are no public events.
        live.cursor = Math.max(live.cursor, page.next_after_id);
      } while (page.has_more);
      live.pendingSnapshot = true;
      scheduleLiveRefresh();
      succeeded = true;
    } catch { /* Authentication errors already render the login form. */ }
    finally {
      if (generation === live.generation) {
        live.reconnecting = false;
        if (succeeded) startLive(); else queueLiveReconnect();
      }
    }
  }, delay);
}
function startLive() {
  if (!window.EventSource || !state.authenticated || document.hidden || live.source || live.retryTimer || live.reconnecting || live.cursor === null) return;
  const source = new EventSource(withSpace(`/api/ui/events/stream?after_id=${live.cursor}`));
  live.source = source;
  source.onopen = () => {
    if (live.source !== source) return;
    live.connected = true; live.retryDelay = 1000;
    clearDetailTimer();
  };
  source.onmessage = message => {
    if (live.source !== source) return;
    try { receiveLiveEvent(JSON.parse(message.data)); }
    catch { source.onerror(); }
  };
  source.onerror = () => {
    if (live.source !== source) return;
    source.close(); live.source = null; live.connected = false;
    resumeDetailPolling();
    queueLiveReconnect();
  };
}
document.addEventListener("visibilitychange", () => {
  if (document.hidden) { stopLive(); clearDetailTimer(); return; }
  if (!state.authenticated) return;
  live.pendingSnapshot = true; live.pendingDetail = $(".drawer")?.dataset.taskId || null;
  scheduleLiveRefresh(); queueLiveReconnect(); resumeDetailPolling();
});
document.addEventListener("compositionstart", () => { live.composing = true; });
document.addEventListener("compositionend", () => { live.composing = false; scheduleLiveRefresh(); });
document.addEventListener("pointerdown", event => {
  if (state.menuOpen && !event.target.closest(".app-topbar .actions, #menu")) closeActionsMenu();
  if (!state.spaceMenuOpen || event.target.closest(".space-switch-wrap, .space-menu")) return;
  closeSpaceMenu();
});
// The menu lives beside the sidebar, outside its scrolling/clipping ancestors.
function closeSpaceMenu(restoreFocus = false) {
  state.spaceMenuOpen = false;
  $("#space-menu")?.remove();
  $("#space-switcher")?.setAttribute("aria-expanded", "false");
  if (restoreFocus) focusSpaceTrigger();
}
function focusSpaceTrigger() {
  $(matchMedia("(max-width: 700px)").matches && !state.mobileNavOpen ? "#nav-toggle" : "#space-switcher")?.focus({ preventScroll: true });
}
function positionSpaceMenu() {
  const menu = $("#space-menu"), trigger = $("#space-switcher"), sidebar = $(".app-sidebar");
  if (!menu || !trigger || !sidebar) return;
  const anchor = trigger.getBoundingClientRect(), bounds = sidebar.getBoundingClientRect();
  const mobile = matchMedia("(max-width: 700px)").matches;
  if ((mobile && !state.mobileNavOpen) || anchor.bottom <= Math.max(0, bounds.top) || anchor.top >= Math.min(innerHeight, bounds.bottom)) {
    closeSpaceMenu();
    return;
  }
  const edge = 8, collapsed = !mobile && state.sidebarCollapsed;
  menu.style.width = `${Math.min(244, innerWidth - edge * 2)}px`;
  menu.style.maxHeight = `${innerHeight - edge * 2}px`;
  const box = menu.getBoundingClientRect();
  menu.style.left = `${Math.max(edge, Math.min(collapsed ? anchor.right + 8 : anchor.left, innerWidth - box.width - edge))}px`;
  const below = collapsed ? anchor.top : anchor.bottom + 7;
  const top = below + box.height <= innerHeight - edge ? below : anchor.top - box.height - 7;
  menu.style.top = `${Math.max(edge, Math.min(top, innerHeight - box.height - edge))}px`;
}
function openSpaceMenu() {
  if (state.spaceMenuOpen) return;
  state.spaceMenuOpen = true;
  state.spaceMenuFocus = state.selectedSpace;
  $(".app-sidebar").insertAdjacentHTML("afterend", renderSpaceMenu());
  $("#space-switcher").setAttribute("aria-expanded", "true");
  bindSpaceMenu();
  positionSpaceMenu();
  $("#space-menu [tabindex='0']")?.focus({ preventScroll: true });
}
function renderSpaceMenu() {
  if (!state.spaceMenuOpen) return "";
  const active = state.spaces.some(space => space.id === state.spaceMenuFocus) ? state.spaceMenuFocus : state.selectedSpace;
  return `<div id="space-menu" class="space-menu" role="listbox" aria-label="选择空间">${state.spaces.map(space => `<button id="space-option-${esc(space.id)}" type="button" role="option" tabindex="${space.id === active ? 0 : -1}" data-space="${esc(space.id)}" aria-selected="${space.id === state.selectedSpace}"><span class="workspace-avatar" aria-hidden="true">${esc(space.mark)}</span><span><strong>${esc(space.name)}</strong><small>${esc(space.source)}</small></span>${space.id === state.selectedSpace ? icon("check") : ""}</button>`).join("")}</div>`;
}
function bindSpaceMenu() {
  const menu = $("#space-menu");
  if (!menu) return;
  const options = [...menu.querySelectorAll("[role='option']")];
  options.forEach(option => {
    option.onfocus = () => {
      state.spaceMenuFocus = option.dataset.space;
      options.forEach(item => { item.tabIndex = item === option ? 0 : -1; });
    };
    option.onclick = guard(() => selectSpace(option.dataset.space));
  });
  menu.onkeydown = event => {
    if (event.ctrlKey || event.metaKey || event.altKey) return;
    const index = options.indexOf(document.activeElement), count = options.length;
    const next = event.key === "Home" ? 0 : event.key === "End" ? count - 1 : event.key === "ArrowDown" ? (index + 1) % count : event.key === "ArrowUp" ? (index - 1 + count) % count : null;
    if (next === null) return;
    event.preventDefault();
    options[next]?.focus();
  };
  menu.addEventListener("focusout", event => {
    // Replacing the shell during a live snapshot emits focusout with no next
    // target. Let renderBoard restore the same option in the replacement menu.
    if (state.spaceMenuOpen && event.relatedTarget && !menu.contains(event.relatedTarget) && event.relatedTarget !== $("#space-switcher")) closeSpaceMenu();
  });
}
async function selectSpace(spaceId) {
  if (spaceId === state.selectedSpace) { closeSpaceMenu(true); return; }
  state.selectedSpace = spaceId;
  closeSpaceMenu();
  state.view = "overview";
  state.mobileNavOpen = false;
  state.search = ""; state.statuses = []; state.visibleTaskCount = TASK_PAGE_SIZE;
  state.selectedWorker = null; state.tasks = []; state.workers = []; state.total = 0; state.byStatus = {};
  closeModal(false);
  currentDetailView = null;
  stopLive({ reset: true });
  try { localStorage.setItem("agenthub-space", state.selectedSpace); } catch {}
  renderBoard();
  focusSpaceTrigger();
  await load();
}
window.addEventListener("resize", () => {
  positionSpaceMenu();
  if (!$("#menu")?.getClientRects().length) closeActionsMenu();
});
document.addEventListener("scroll", event => {
  if (event.target === document || event.target === $(".app-sidebar")) positionSpaceMenu();
}, true);
document.addEventListener("transitionend", event => {
  if (event.target.matches(".app-sidebar")) positionSpaceMenu();
});

const ICONS = {
  home: '<path d="m3 10 9-7 9 7v10a1 1 0 0 1-1 1h-5v-7H9v7H4a1 1 0 0 1-1-1Z"/>',
  logo: '<rect x="3" y="3" width="5" height="5" rx="1"/><rect x="16" y="3" width="5" height="5" rx="1"/><rect x="9.5" y="16" width="5" height="5" rx="1"/><path d="M8 6h8M6 8l6 8 6-8"/>',
  plus: '<path d="M12 5v14M5 12h14"/>',
  minus: '<path d="M5 12h14"/>',
  inbox: '<path d="m4 4-2 10v6h20v-6L20 4Z"/><path d="M2 14h6l2 3h4l2-3h6"/>',
  refresh: '<path d="M20 7v5h-5M4 17v-5h5"/><path d="M6 6a8 8 0 0 1 13 2M18 18A8 8 0 0 1 5 16"/>',
  logout: '<path d="M9 4H4v16h5M14 8l4 4-4 4M8 12h13"/>',
  close: '<path d="m6 6 12 12M6 18 18 6"/>',
  maximize: '<path d="M8 3H3v5m13-5h5v5M3 16v5h5m13-5v5h-5"/>',
  minimize: '<path d="M3 8h5V3m8 0v5h5M8 21v-5H3m18 0h-5v5"/>',
  check: '<path d="m5 12 4 4L19 6"/>',
  alert: '<path d="m12 3 10 18H2Z"/><path d="M12 9v4m0 3v1"/>',
  review: '<circle cx="12" cy="12" r="9"/><path d="m8 12 3 3 5-6"/>',
  clock: '<circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 2"/>',
  folder: '<path d="M3 7V4h6l2 3h10v13H3Z"/>',
  chevron: '<path d="m9 5 7 7-7 7"/>',
  worker: '<rect x="3" y="4" width="18" height="13" rx="2"/><path d="M8 21h8m-4-4v4"/>',
  chart: '<path d="M4 19V5m0 14h17"/><path d="m7 15 3-4 3 2 5-7"/>',
  file: '<path d="M14 2H6a2 2 0 0 0-2 2v16a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V8Z"/><path d="M14 2v6h6M8 13h8m-8 4h5"/>',
  download: '<path d="M12 3v12m-4-4 4 4 4-4M4 16v5h16v-5"/>',
  board: '<rect x="3" y="3" width="18" height="18" rx="3"/><path d="M9 3v18M15 3v18M3 9h6m0 6h6m0-8h6"/>',
  queue: '<path d="M8 6h12M8 12h12M8 18h8M3 6h.01M3 12h.01M3 18h.01"/>',
  search: '<circle cx="10.5" cy="10.5" r="6.5"/><path d="m16 16 5 5"/>',
  menu: '<path d="M4 6h16M4 12h16M4 18h16"/>',
  sun: '<circle cx="12" cy="12" r="4"/><path d="M12 2v2m0 16v2M2 12h2m16 0h2M5 5l1.5 1.5m11 11L19 19M5 19l1.5-1.5m11-11L19 5"/>',
  moon: '<path d="M21 13A9 9 0 0 1 11 3a9 9 0 1 0 10 10Z"/>',
  arrow: '<path d="M5 12h14m-5-5 5 5-5 5"/>',
  dot: '<circle cx="12" cy="12" r="4" fill="currentColor" stroke="none"/>',
  pending: '<circle cx="12" cy="12" r="3"/>',
  lock: '<rect x="5" y="10" width="14" height="11" rx="2"/><path d="M8 10V7a4 4 0 0 1 8 0v3"/>',
  more: '<circle cx="5" cy="12" r="1"/><circle cx="12" cy="12" r="1"/><circle cx="19" cy="12" r="1"/>',
};
const icon = name => `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${ICONS[name] || ICONS.clock}</svg>`;
const STATUS = { draft: "草稿", blocked: "阻塞", in_review: "待验收", queued: "排队中", running: "运行中", done: "已完成", failed: "失败", cancelled: "已取消" };
const WORKFLOW = { simple: "直接执行", research: "调研", adviser: "只读咨询", dev_review: "开发与审查", design_first: "设计先行", bug_ui: "界面修复" };
const STAGE = { execute: "执行", research: "调研", advice: "只读咨询", dev: "开发", review: "审查", design: "UI 设计", design_review: "待设计审批", develop: "开发", qc_repro: "前置确认", qc_verify: "验收" };
const pendingHumanGate = t => t.status === "in_review" && (t.human_gate ?? (t.stage_executor === "human"))
  && !t.session_refs?.[t.current_stage || t.stage]?.approved_at;
const isDesignGate = t => t.workflow_type === "design_first" && (t.current_stage || t.stage) === "design_review" && t.status === "in_review";
const taskStatusLabel = t => isDesignGate(t) ? "待设计审批" : pendingHumanGate(t) ? "待人工验收" : STATUS[t.status];
const CLAIM_REASON_LABELS = {
  missing_permissions: "缺权限", missing_capabilities: "缺能力", offline: "节点离线",
  no_capacity: "并发已满", executor_capacity: "执行端并发已满", draining: "节点排空中",
  preferred_worker_online: "等待首选节点", agent_paused: "执行 Agent 已暂停",
  agent_unregistered: "节点未注册", pinned_agent_unavailable: "指定 Agent 不可用",
  registry_candidate_unavailable: "没有可用 Agent",
};
function taskClaimReason(task) {
  return task.claim_reason || task.eligibility?.claim_reason || null;
}
function claimReasonText(task) {
  const reason = taskClaimReason(task);
  if (!reason || !CLAIM_REASON_LABELS[reason.code]) return "";
  const detail = [...(reason.missing_permissions || []), ...(reason.missing_capabilities || [])];
  return `${CLAIM_REASON_LABELS[reason.code]}${detail.length ? ` · ${detail.join("、")}` : ""}`;
}
function claimReasonDetail(eligibility) {
  const reason = eligibility?.claim_reason;
  if (!reason || !CLAIM_REASON_LABELS[reason.code]) return "";
  const detail = [...(reason.missing_permissions || []), ...(reason.missing_capabilities || [])];
  const workers = reason.worker_ids?.length ? `（${reason.worker_ids.join("、")}）` : "";
  return `${CLAIM_REASON_LABELS[reason.code]}${detail.length ? ` · ${detail.join("、")}` : ""}${workers}`;
}
const PRIORITY = { P0: "紧急", P1: "常规", P2: "低优先级" };
const PR_STATE = { none: "未创建", pending: "等待创建", open: "待合并", merged: "已合并", closed: "已关闭", not_required: "无需 PR（无代码差异）" };
const MERGE_STATE = { pending: "等待预检", prechecking: "预检中", queued: "排队中", running: "合并中", succeeded: "合并成功", conflict: "合并冲突", failed: "合并失败", superseded: "PR 已在队列外合并" };
const EVENT = {
  created: "创建任务", proposed: "提出建议", approved: "批准执行", claimed: "领取任务", progress: "进度更新",
  clarification_requested: "请求澄清", clarification_answered: "已答复", stage_completed: "阶段完成",
  stage_submitted: "已提交阶段结果", stage_advanced: "进入下一阶段", stage_retried: "单独重试阶段",
  rework_requested: "打回重做", gate_approved: "人工验收通过", gate_rejected: "人工验收退回",
  design_approved: "设计审批通过", design_rework_requested: "设计退回修改", lease_expired: "执行租约到期",
  retry: "重新执行", finalized: "执行结束", finalize_push_failed: "分支发布失败", completed: "确认完成",
  failed: "执行失败", cancelled: "取消任务", notified: "已发送通知", notification_failed: "通知发送失败",
  notification_retry: "通知等待重试", notification_suppressed: "通知已抑制",
  notification_superseded: "待办通知已作废",
  pr_pending: "等待创建 PR", pr_not_required: "无需 PR", pr_diff_check_failed: "PR 差异检查失败",
  pr_created: "已创建 PR", pr_updated: "PR 已更新", pr_merged: "PR 已合并", pr_closed: "PR 已关闭", pr_sync_failed: "PR 同步失败",
  merge_pending: "等待合并", merge_prechecking: "合并预检", merge_queued: "合并已排队", merge_running: "正在合并",
  merge_succeeded: "合并成功", merge_conflict: "合并冲突", merge_failed: "合并失败", merge_superseded: "队列已由外部合并结束",
  dot_assigned: "已派发给 Dot", dot_delivery_accepted: "Dot 已接收事件", dot_delivery_retry: "Dot 事件等待重试",
  dot_delivery_failed: "Dot 事件投递失败", dot_delivery_ack_lost: "Dot 已消费但回执丢失", dot_delivery_skipped: "Dot 事件已跳过",
  attachment_added: "已添加附件", artifact_cleanup: "已清理产物",
};
Object.assign(EVENT, { status_changed: "状态已变更", stage_submitted: "阶段结果已提交", gate_approved: "人工验收通过", gate_rejected: "人工验收退回", design_approved: "设计已批准", design_rework_requested: "设计需修改", pr_pending: "等待创建 PR", pr_not_required: "无需 PR", pr_diff_check_failed: "PR 差异校验失败", pr_created: "PR 已创建", pr_updated: "PR 已更新", pr_merged: "PR 已合并", pr_closed: "PR 已关闭", pr_sync_failed: "PR 同步失败", merge_pending: "合并等待预检", merge_prechecking: "合并预检中", merge_queued: "合并排队中", merge_running: "合并中", merge_succeeded: "合并成功", merge_conflict: "合并冲突", merge_failed: "合并失败", merge_superseded: "队列已由外部合并结束", finalize_push_failed: "分支发布失败" });
const BUCKETS = [
  { id: "draft", name: "草稿", statuses: ["draft"] },
  { id: "queued", name: "排队中", statuses: ["queued"] },
  { id: "running", name: "运行中", statuses: ["running"] },
  { id: "blocked", name: "阻塞", statuses: ["blocked"] },
  { id: "in_review", name: "待验收", statuses: ["in_review"] },
  { id: "done", name: "已完成", statuses: ["done"] },
  { id: "failed", name: "失败", statuses: ["failed"] },
  { id: "cancelled", name: "已取消", statuses: ["cancelled"] },
];
Object.assign(EVENT, { attachment_added: "添加附件", artifact_cleanup: "产物清理" });
Object.assign(EVENT, { design_approved: "设计已批准", design_rework_requested: "设计打回重做" });

// Marked's HTML passthrough is disabled. URL parsing also rejects encoded unsafe schemes.
function safeUrl(raw) {
  if (!raw) return null;
  const decoder = document.createElement("textarea");
  decoder.innerHTML = String(raw);
  try {
    const url = new URL(decoder.value.trim(), location.href);
    return ["http:", "https:", "mailto:"].includes(url.protocol) ? url.href : null;
  } catch { return null; }
}
const markdown = new marked.Marked({ gfm: true, breaks: true, renderer: {
  html({ text }) { return esc(text); },
  link({ href, title, tokens }) {
    const text = this.parser.parseInline(tokens);
    const url = safeUrl(href);
    return url ? `<a href="${esc(url)}" target="_blank" rel="noopener noreferrer"${title ? ` title="${esc(title)}"` : ""}>${text}</a>` : text;
  },
  image({ text }) { return esc(text); },
} });
const md = text => text ? markdown.parse(String(text)) : '<p class="muted">暂无内容</p>';
const statusBadge = (status, label = STATUS[status]) => `<span class="status tone-${STATUS[status] ? status : "queued"}"><span class="dot"></span>${esc(label || "未知状态")}</span>`;
const formatTime = value => {
  if (!value) return "时间未知";
  const d = new Date(value);
  return Number.isNaN(d.getTime()) ? "时间未知" : d.toLocaleString("zh-CN", { month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit", hour12: false });
};
function ageSeconds(value) {
  if (!value) return null;
  const ms = new Date(value).getTime();
  return Number.isNaN(ms) ? null : Math.max(0, Math.floor((Date.now() - ms) / 1000));
}
function relativeTime(value) {
  if (!value) return "时间未知";
  const seconds = Math.max(0, Math.floor((Date.now() - new Date(value).getTime()) / 1000));
  if (!Number.isFinite(seconds)) return "时间未知";
  if (seconds < 10) return "刚刚";
  if (seconds < 60) return `${seconds} 秒前`;
  if (seconds < 3600) return `${Math.floor(seconds / 60)} 分钟前`;
  if (seconds < 86400) return `${Math.floor(seconds / 3600)} 小时前`;
  return `${Math.floor(seconds / 86400)} 天前`;
}
function notify(message) {
  const el = $("#notice");
  el.textContent = message;
  el.hidden = false;
  clearTimeout(noticeTimer);
  noticeTimer = setTimeout(() => { el.hidden = true; }, 6000);
}
const guard = fn => async (...args) => {
  try { await fn(...args); } catch (error) { if (error.message !== "登录已过期") notify(error.message || "操作未完成，请重试。"); }
};
async function api(path, options = {}) {
  let response;
  try {
    response = await fetch(path, { method: options.method || "GET", headers: { "Content-Type": "application/json" },
      body: options.body ? JSON.stringify(options.body) : undefined, credentials: "same-origin" });
  } catch { throw new Error("网络连接失败，请检查连接后重试。"); }
  if (response.status === 401) { renderLogin(state.authenticated ? "登录已过期，请重新输入管理令牌。" : ""); throw new Error("登录已过期"); }
  if (!response.ok && options.errorMessages?.[response.status]) throw new Error(options.errorMessages[response.status]);
  if (!response.ok) {
    if (response.status === 400 || response.status === 422) {
      const failure = await response.json().catch(() => null), error = failure?.error;
      if (error?.code === "pr_not_merged") {
        throw new Error(error.pr_state === "closed"
          ? "PR 已关闭，任务仍待验收。请重新打开并合并 PR，或打回重做。"
          : "PR 尚未合并，任务仍待验收。请先合并 PR，再确认完成。");
      }
      if (error?.code === "state_conflict" && STATUS[error.current_status]) {
        const allowed = Array.isArray(error.allowed_statuses) ? error.allowed_statuses.map(status => STATUS[status]).filter(Boolean) : [];
        throw new Error(`任务当前为「${STATUS[error.current_status]}」${allowed.length ? `，此操作需要「${allowed.join(" / ")}」状态` : ""}。请刷新任务后重试。`);
      }
      throw new Error("操作未完成。请检查填写内容；若任务状态已更新，请返回任务后重试。");
    }
    throw new Error("服务暂时不可用，请稍后刷新重试。");
  }
  return response.json();
}
function withSpace(path) {
  return `${path}${path.includes("?") ? "&" : "?"}space_id=${encodeURIComponent(state.selectedSpace)}`;
}
const brand = context => `<div class="brand"><span class="brand-mark">${icon("logo")}</span><span class="brand-name">AgentHub</span>${context ? '<span class="brand-context">任务空间</span>' : ""}</div>`;

function closeActionsMenu(restoreFocus = false) {
  state.menuOpen = false;
  $(".app-topbar .actions")?.classList.remove("menu-open");
  $("#menu")?.setAttribute("aria-expanded", "false");
  if (restoreFocus) $("#menu")?.focus({ preventScroll: true });
}
const mobileNavigation = matchMedia("(max-width: 700px)");
function syncNavigation() {
  const open = mobileNavigation.matches && state.mobileNavOpen;
  const region = $(".navigation-region");
  if (!region) return;
  $(".agent-shell").classList.toggle("mobile-nav-open", open);
  $("#nav-toggle").setAttribute("aria-expanded", String(open));
  $("#nav-scrim").hidden = !open;
  if (open) {
    region.setAttribute("role", "dialog");
    region.setAttribute("aria-modal", "true");
    region.setAttribute("aria-label", "全局导航");
  } else {
    region.removeAttribute("role");
    region.removeAttribute("aria-modal");
    region.removeAttribute("aria-label");
  }
  syncDialogInert();
}
function setMobileNavigation(open, restoreFocus = true) {
  state.mobileNavOpen = Boolean(open && mobileNavigation.matches);
  if (!state.mobileNavOpen) closeSpaceMenu();
  closeActionsMenu();
  syncNavigation();
  if (state.mobileNavOpen) $("#nav-close")?.focus({ preventScroll: true });
  else if (restoreFocus) $("#nav-toggle")?.focus({ preventScroll: true });
}
mobileNavigation.addEventListener("change", () => {
  const wasInNavigation = $(".navigation-region")?.contains(document.activeElement);
  setMobileNavigation(false, false);
  if (wasInNavigation) $(mobileNavigation.matches ? "#nav-toggle" : "#space-switcher")?.focus({ preventScroll: true });
});
function trapFocus(event, scope) {
  const elements = [...scope.querySelectorAll('button:not(:disabled), summary, a[href], input, textarea, select, [tabindex="0"]')]
    .filter(el => el.tabIndex >= 0 && el.getClientRects().length && getComputedStyle(el).visibility !== "hidden" && !el.closest("[inert]"));
  const first = elements[0], last = elements[elements.length - 1];
  if (event.shiftKey && (document.activeElement === first || !elements.includes(document.activeElement))) { event.preventDefault(); last?.focus(); }
  else if (!event.shiftKey && (document.activeElement === last || !elements.includes(document.activeElement))) { event.preventDefault(); first?.focus(); }
}
function renderLogin(message = "") {
  stopLive({ reset: true });
  state.authenticated = false;
  sidebarResizeCleanup?.();
  sidebarResizeCleanup = null;
  closeModal(false);
  root.innerHTML = `<main class="login-page">${brand(false)}<section class="login-panel" aria-labelledby="login-title">
    <h1 id="login-title">登录任务空间</h1><p>查看任务进度，处理需要你决策的事项。</p>
    <form id="login-form"><label class="field" for="tok">管理令牌<input id="tok" type="password" placeholder="输入管理令牌" autocomplete="current-password" required aria-describedby="login-error"></label>
      <p id="login-error" class="form-error" role="alert" ${message ? "" : "hidden"}>${esc(message)}</p>
      <button id="go" type="submit" class="btn btn-primary">登录${icon("chevron")}</button></form>
    </section><p class="login-note">AgentHub · 异步任务管理</p></main>`;
  const token = $("#tok"), error = $("#login-error");
  token.oninput = () => { token.removeAttribute("aria-invalid"); error.hidden = true; error.textContent = ""; };
  $("#login-form").onsubmit = guard(async event => {
    event.preventDefault();
    const button = $("#go"), submittedToken = token.value;
    button.disabled = true;
    token.removeAttribute("aria-invalid"); error.hidden = true;
    try {
      const response = await fetch("/api/auth/login", { method: "POST", headers: { "Content-Type": "application/json" },
        credentials: "same-origin", body: JSON.stringify({ token: submittedToken }) });
      if (response.ok) { await load(); }
      else if (token.value === submittedToken) {
        if (response.status === 401) token.setAttribute("aria-invalid", "true");
        $("#login-error").hidden = false;
        $("#login-error").textContent = response.status === 401 ? "管理令牌无效，请重新输入。" : "登录服务暂时不可用，请稍后重试。";
        $("#tok").focus();
      }
    } catch {
      if (token.value === submittedToken) { error.hidden = false; error.textContent = "网络连接失败，请检查连接后重试。"; }
    }
    finally { button.disabled = false; }
  });
}
function renderLoadError(message) {
  closeModal(false);
  root.innerHTML = `<main class="login-page">${brand(false)}<section class="login-panel" aria-labelledby="load-error-title">
    <h1 id="load-error-title">任务空间加载失败</h1><p class="form-error" role="alert">${esc(message)}</p>
    <button id="startup-retry" class="btn btn-primary">重新加载</button></section></main>`;
  $("#startup-retry").onclick = guard(async () => {
    const button = $("#startup-retry"); button.disabled = true;
    try { await load(); } finally { if (button.isConnected) button.disabled = false; }
  });
  $("#startup-retry").focus();
}
const isMcpNode = worker => worker?.node_kind === "push_mcp";
const workerOnline = worker => !isMcpNode(worker) && Boolean(worker?.online);
const workerActivityText = worker => isMcpNode(worker) ? (worker.last_seen_at ? relativeTime(worker.last_seen_at) : "未连接") : relativeTime(worker?.last_heartbeat_at);
const workerStatusText = worker => isMcpNode(worker) ? (worker.last_seen_at ? `最近活跃 ${workerActivityText(worker)}` : "未连接") : !workerOnline(worker) ? "离线" : worker?.draining ? (worker.drain_timed_out ? "排空超时" : "排空中") : "在线";
const workerVersionText = worker => isMcpNode(worker) ? worker.connection_method || "MCP（按需接入）" : versionText(worker.version, true);
const workerDot = w => `<span class="dot ${isMcpNode(w) && w.last_seen_at ? "mcp" : !workerOnline(w) ? "offline" : w?.draining ? "draining" : "online"}" aria-hidden="true"></span>`;
function workerExecutorOccupancy(worker) {
  const limits = worker?.executor_concurrency || {};
  const running = worker?.running_by_executor || {};
  return Object.keys(limits).sort()
    .map(name => `${name} ${Number(running[name] || 0)}/${Number(limits[name])}`)
    .join(" · ");
}
function versionText(version, legacy = false) {
  if (!version) return legacy ? "未知（旧版本）" : "未知";
  const known = value => value && value.toLowerCase() !== "unknown";
  const parts = [known(version.sha) ? version.sha : null, known(version.package_version) ? `v${version.package_version}` : null];
  return parts.filter(Boolean).join(" · ") || "未知";
}
const upgradeBadge = worker => !isMcpNode(worker) && worker.version_mismatch === true ? '<span class="version-upgrade">待升级</span>' : "";
function spaceForRepo(repo) {
  const known = { "agent-todo": "agenthub", "rss-pipeline": "mandou", testbox: "testbox" };
  const id = known[repo] || "inbox";
  return state.spaces.find(space => space.id === id) || SPACE_DEFAULTS.find(space => space.id === id);
}
function selectedSpace() {
  return state.spaces.find(space => space.id === state.selectedSpace) || SPACE_DEFAULTS[0];
}
function workerSidebar() {
  const pullWorkers = state.workers.filter(worker => !isMcpNode(worker));
  const online = state.workers.filter(workerOnline).length;
  const running = state.workers.reduce((sum, worker) => sum + Number(worker.running_count || 0), 0);
  const capacity = state.workers.reduce((sum, worker) => sum + Number(worker.max_concurrency || 0), 0);
  return `<section class="sidebar-workers" aria-labelledby="sidebar-workers-title">
    <header><h2 id="sidebar-workers-title">Workers</h2><button type="button" id="workers-open" aria-label="查看全部 Worker 状态" title="查看全部 Worker 状态">${icon("arrow")}</button></header>
    <p class="sidebar-worker-summary"><span>${online} / ${pullWorkers.length} 在线</span><span>${running} / ${capacity} 并发</span></p>
    <div class="sidebar-worker-list" role="list" aria-label="Worker 在线状态与负载">${state.workers.length ? state.workers.map(worker => {
      const activity = isMcpNode(worker) ? workerStatusText(worker) : worker.last_heartbeat_at ? relativeTime(worker.last_heartbeat_at) : "心跳未知";
      const load = `${Number(worker.running_count || 0)} / ${Number(worker.max_concurrency || 0)}`;
      const label = `${worker.id}，${workerStatusText(worker)}，运行中 ${load}，${isMcpNode(worker) ? workerVersionText(worker) : `心跳 ${activity}`}`;
      return `<button type="button" class="sidebar-worker" role="listitem" data-worker-open="${esc(worker.id)}" aria-label="${esc(label)}" title="${esc(label)}">${workerDot(worker)}<span class="sidebar-worker-name">${esc(worker.id)}</span><span class="sidebar-worker-load">${load}</span><small>${esc(activity)}</small></button>`;
    }).join("") : '<p class="sidebar-worker-empty">等待 Worker 连接</p>'}</div>
  </section>`;
}
function bindSidebarResizer() {
  const shell = $(".agent-shell"), handle = $("#sidebar-resizer");
  if (!shell || !handle) return;
  const persist = width => {
    state.sidebarWidth = Math.round(Math.min(360, Math.max(72, width)));
    state.sidebarCollapsed = state.sidebarWidth < 176;
    shell.style.setProperty("--sidebar-width", `${state.sidebarCollapsed ? 72 : state.sidebarWidth}px`);
    shell.dataset.collapsed = String(state.sidebarCollapsed);
    positionSpaceMenu();
    handle.setAttribute("aria-valuenow", String(state.sidebarCollapsed ? 72 : state.sidebarWidth));
    try {
      localStorage.setItem("agenthub-sidebar-width", String(state.sidebarWidth));
      localStorage.setItem("agenthub-sidebar-collapsed", String(state.sidebarCollapsed));
    } catch {}
  };
  const onMove = event => { persist(event.clientX); };
  const stop = () => {
    handle.removeEventListener("pointermove", onMove);
    handle.removeEventListener("pointerup", stop);
    handle.removeEventListener("pointercancel", stop);
    handle.classList.remove("is-dragging");
  };
  handle.onpointerdown = event => {
    if (event.button !== 0) return;
    event.preventDefault();
    handle.setPointerCapture?.(event.pointerId);
    handle.classList.add("is-dragging");
    handle.addEventListener("pointermove", onMove);
    handle.addEventListener("pointerup", stop);
    handle.addEventListener("pointercancel", stop);
  };
  handle.onkeydown = event => {
    if (!["ArrowLeft", "ArrowRight", "Home", "End"].includes(event.key)) return;
    event.preventDefault();
    persist(event.key === "Home" ? 72 : event.key === "End" ? 360 : state.sidebarWidth + (event.key === "ArrowRight" ? 16 : -16));
  };
  sidebarResizeCleanup = () => {
    stop();
    handle.onpointerdown = handle.onkeydown = null;
  };
}
function taskWorker(t) {
  if (isDesignGate(t)) return "等待设计决策";
  if (pendingHumanGate(t)) return "等待人工验收";
  return t.worker_id || t.locked_by_worker_id || t.session_refs?.[t.current_stage || t.stage]?.worker_id || "待分配";
}
function taskWorkerState(t) {
  const worker = taskWorker(t);
  if (!t.locked_by_worker_id && !isDesignGate(t) && !pendingHumanGate(t) && worker !== "待分配") {
    return `${worker} · 已释放`;
  }
  return worker === "待分配" ? worker : `${worker}${t.locked_by_worker_id ? " · 持锁" : ""}`;
}
function executorLabel(t) {
  if (isDesignGate(t) || pendingHumanGate(t)) return '<span class="engine">人工审批</span>';
  const executor = t.executor || t.stage_executor;
  if (!executor) return '<span class="engine">待分配执行端</span>';
  return `<span class="engine">${esc(executor)}</span>`;
}
function progressSentence(t) {
  const fallback = { draft: "等待批准后进入队列", queued: "等待可用执行节点", running: "等待进度更新…",
    blocked: "等待答复后继续工作", in_review: "结果已就绪，等待验收", done: "验收完成", failed: "执行失败，可查看详情重试", cancelled: "任务已取消" };
  if (t.status === "queued" && claimReasonText(t)) return `接单原因：${claimReasonText(t)}`;
  const text = t.last_progress_message || t.result_summary;
  if (!text) return fallback[t.status] || "查看任务详情";
  // Use the existing safe Markdown renderer, then reduce the preview to one line of text.
  const host = document.createElement("div");
  host.innerHTML = md(text);
  return (host.textContent || "").replace(/\s+/g, " ").trim() || fallback[t.status];
}
function card(t) {
  const movable = BUCKETS.some(bucket => boardAction(t, bucket.id));
  return `<article data-id="${esc(t.id)}" data-status="${esc(t.status)}" class="card ${t.status === "in_review" ? "review-card" : ""}" tabindex="0" role="group" draggable="${movable}" aria-label="任务 ${esc(t.id)} ${esc(t.title)}" title="${esc(progressSentence(t))}">
    <div class="card-top"><span class="task-id">${esc(t.id)}</span><span class="priority ${t.priority === "P0" ? "urgent" : ""}">${esc(t.priority)}</span>${movable ? `<button type="button" class="card-move" aria-label="移动 ${esc(t.id)}" title="移动任务">${icon("more")}</button>` : ""}</div>
    <h3><button type="button" class="card-open" title="${esc(t.title)}"><span class="card-title">${esc(t.title)}</span></button></h3><code class="card-flow" title="工作流：${esc(t.workflow_type)}">${esc(WORKFLOW[t.workflow_type] || t.workflow_type)}</code>
    ${t.status === "queued" && claimReasonText(t) ? `<p class="card-claim-reason" role="status">接单：${esc(claimReasonText(t))}</p>` : ""}
    ${["failed", "conflict"].includes(t.merge_status) ? `<p class="card-merge-error">${esc(MERGE_STATE[t.merge_status])} · 查看详情</p>` : ""}
    <div class="card-bottom">${executorLabel(t)}<span class="card-worker" title="执行节点：${esc(taskWorkerState(t))}">${esc(taskWorker(t))}</span></div></article>`;
}
// A column move expresses an existing workflow action. The Hub remains the only
// authority for transitions; there is no arbitrary status setter or optimistic move.
function boardAction(task, target) {
  if (target === task.status) return null;
  if (target === "cancelled" && !["done", "failed", "cancelled"].includes(task.status)) return { key: "cancel", label: "取消任务" };
  if (target === "done" && task.status === "in_review" && !isDesignGate(task) && !pendingHumanGate(task)) return { key: "done", label: "确认完成" };
  if (target !== "queued") return null;
  if (task.status === "draft") return { key: "approve", label: "批准执行" };
  if (isDesignGate(task)) return { key: "approve-design", label: "批准设计并开发" };
  // The rejection target is plan-dependent (queued or blocked). Decide in the
  // detail gate instead of promising a status based on the compact overview.
  if (pendingHumanGate(task)) return null;
  if (["failed", "in_review"].includes(task.status)) return { key: "rework", label: "打回重做" };
  if (task.status === "blocked") return { key: "clarify", label: "答复问题" };
  return null;
}
function showBoardMove(task, target) {
  if (target && !boardAction(task, target)) { notify("该状态需要由任务工作流推进。请选择可用操作。"); return; }
  const destinations = BUCKETS.filter(bucket => boardAction(task, bucket.id));
  if (!destinations.length) return;
  modal("移动任务", `<form id="board-move-form" class="form-stack"><p><strong>${esc(task.id)}</strong> ${esc(task.title)}</p>
    <label class="field" for="board-move-target">目标状态<select id="board-move-target">${destinations.map(bucket => `<option value="${bucket.id}"${bucket.id === target ? " selected" : ""}>${esc(bucket.name)} · ${esc(boardAction(task, bucket.id).label)}</option>`).join("")}</select></label>
    <p class="muted">确认后进入对应任务操作，填写答复或反馈。任务更新后会移至相应列。</p>
    <div class="form-footer"><button type="button" id="board-move-back" class="btn">返回看板</button><button type="submit" class="btn btn-primary">继续</button></div></form>`, task.id);
  $("#board-move-back").onclick = () => closeModal();
  $("#board-move-form").onsubmit = guard(async event => {
    event.preventDefault();
    const destination = $("#board-move-target").value;
    await showDetail(task.id);
    const current = $(".detail-status .status");
    if (!current) return;
    // Resolve from the fresh detail rather than executing an action based on a
    // stale overview. The normal detail handler supplies validation and feedback.
    const action = boardAction(task, destination), button = action && $(`#a-${action.key}`);
    if (!button) { notify("任务状态已更新，请查看当前可用操作。"); return; }
    button.focus({ preventScroll: true });
    if (["rework", "cancel", "clarify"].includes(action.key)) button.click();
  });
  $("#board-move-target").focus();
}
function bindBoardMoves(host) {
  let suppressClick = false;
  const clear = () => {
    state.boardDragging = null;
    host.querySelectorAll(".drop-allowed, .drop-over, .is-dragging").forEach(el => el.classList.remove("drop-allowed", "drop-over", "is-dragging"));
    scheduleLiveRefresh();
  };
  host.querySelectorAll(".card").forEach(el => {
    const task = state.tasks.find(item => item.id === el.dataset.id);
    $(".card-move", el)?.addEventListener("click", event => { event.stopPropagation(); el.focus({ preventScroll: true }); showBoardMove(task); });
    el.addEventListener("click", event => { if (suppressClick) { event.preventDefault(); event.stopImmediatePropagation(); } }, true);
    el.ondragstart = event => {
      if (!task || el.draggable === false) { event.preventDefault(); return; }
      state.boardDragging = task.id; suppressClick = true;
      event.dataTransfer.effectAllowed = "move"; event.dataTransfer.setData("text/plain", task.id);
      el.classList.add("is-dragging");
      host.querySelectorAll("[data-column-section]").forEach(column => column.classList.toggle("drop-allowed", Boolean(boardAction(task, column.dataset.columnSection))));
    };
    el.ondragend = () => { clear(); setTimeout(() => { suppressClick = false; }, 0); };
  });
  host.querySelectorAll("[data-column-section]").forEach(column => {
    column.ondragover = event => {
      const task = state.tasks.find(item => item.id === state.boardDragging);
      if (!task || !boardAction(task, column.dataset.columnSection)) return;
      event.preventDefault(); event.dataTransfer.dropEffect = "move"; column.classList.add("drop-over");
    };
    column.ondragleave = event => { if (!column.contains(event.relatedTarget)) column.classList.remove("drop-over"); };
    column.ondrop = event => {
      const task = state.tasks.find(item => item.id === state.boardDragging);
      const target = column.dataset.columnSection;
      event.preventDefault(); clear();
      if (task && boardAction(task, target)) { returnFocus = host.querySelector(`.card[data-id="${CSS.escape(task.id)}"]`); returnFocus?.focus({ preventScroll: true }); showBoardMove(task, target); }
    };
  });
}
const TERMINAL_STATUSES = new Set(["done", "failed", "cancelled"]);
const taskCount = status => status === "all" ? state.total : state.byStatus[status] || 0;
function resetTaskFilters() {
  state.statuses = []; state.terminalHours = "48"; state.search = ""; state.visibleTaskCount = TASK_PAGE_SIZE;
  renderBoard({ revealMatches: true });
}
function renderTaskFilters() {
  const searching = Boolean(state.search.trim());
  return `<section class="task-filters" aria-label="任务筛选">
    <div class="status-chips" role="group" aria-label="任务状态，可多选">${[["all", "全部状态"], ...BUCKETS.map(bucket => [bucket.id, STATUS[bucket.id]])].map(([id, label]) => `<button id="status-chip-${id}" type="button" data-status-chip="${id}" aria-pressed="${id === "all" ? !state.statuses.length : state.statuses.includes(id)}" title="${label} · 全部历史 ${taskCount(id)} 项">${id === "all" ? "" : `<span class="state-mark state-${id}" aria-hidden="true"></span>`}${label}<span class="filter-count">${taskCount(id)}</span></button>`).join("")}</div>
    <div class="terminal-controls"><label for="terminal-range">已结束<select id="terminal-range" aria-label="终态任务时间范围" aria-describedby="task-filter-hint"${searching ? " disabled" : ""}>${[["48", "近 48 小时（默认）"], ["24", "近 24 小时"], ["168", "近 7 天"], ["720", "近 30 天"], ["all", "全部时间"]].map(([value, label]) => `<option value="${value}"${state.terminalHours === value ? " selected" : ""}>${label}</option>`).join("")}</select></label><button id="reset-task-filters" type="button" class="btn btn-quiet">恢复默认</button></div>
    <p id="task-filter-hint" class="filter-hint">${searching ? "搜索全部历史，已忽略结束时间范围；其余筛选仍生效。" : "时间范围只限制已结束任务；状态可多选，徽标统计全部历史。"}</p>
  </section>`;
}
function filteredTasks() {
  const query = state.search.trim().toLocaleLowerCase();
  const cutoff = Date.now() - Number(state.terminalHours) * 3600000;
  return state.tasks.filter(t => (!state.statuses.length || state.statuses.includes(t.status))
    // Search always reaches history. Metadata/progress updates must never renew
    // a terminal task's window: only its actual finished_at qualifies it.
    && (query || !TERMINAL_STATUSES.has(t.status) || state.terminalHours === "all" || Date.parse(t.finished_at) >= cutoff)
    && (!query || [t.id, t.title].some(value => String(value || "").toLocaleLowerCase().includes(query))))
    .sort((a, b) => (Date.parse(b.updated_at) || 0) - (Date.parse(a.updated_at) || 0));
}
function renderBoardTasks() {
  const focusedTask = document.activeElement?.closest(".card")?.dataset.id;
  const tasks = filteredTasks();
  const groups = BUCKETS.map(bucket => ({ ...bucket, items: tasks.filter(t => bucket.statuses.includes(t.status)) }));
  const columns = groups.map(group => `<section class="column ${state.column === group.id ? "mobile-active" : ""}" data-column-section="${group.id}" aria-label="${group.name}">
      <div class="column-heading" title="${esc(group.name)} · ${group.id}"><h2><span class="column-dot" aria-hidden="true"></span>${group.name}</h2><span class="column-count">${group.items.length}</span></div>
      <div class="column-list">${group.items.map(card).join("") || '<p class="column-empty">暂无任务</p>'}</div>
      ${group.id === "queued" ? `<button class="add-card" id="add-task">${icon("plus")}添加任务</button>` : ""}
      </section>`).join("");
  $("#board-content").innerHTML = `${!tasks.length ? `<div class="empty-state">${icon("inbox")}<p class="empty-title">${state.total ? "没有匹配的任务" : "暂无任务"}</p><p>${state.total ? "试试其他关键词或筛选条件。" : "点击「新建任务」，开始安排工作。"}</p>${state.total ? '<button id="clear-filters" class="btn">清除筛选</button>' : ""}</div>` : ""}
    <nav class="mobile-columns" aria-label="切换状态列">${groups.map(group => `<button id="mobile-column-${group.id}" data-column="${group.id}" aria-pressed="${state.column === group.id}">${group.name}<span>${group.items.length}</span></button>`).join("")}</nav>
    <div class="kanban-scroll"><div class="board-grid">${columns}</div></div>`;
  $("#board-count").textContent = `显示 ${tasks.length} / 共 ${state.total} 个任务`;
  $("#board-content").querySelectorAll(".card").forEach(el => {
    el.onclick = guard(() => showDetail(el.dataset.id));
    el.onkeydown = guard(async event => { if (event.target === el && ["Enter", " "].includes(event.key)) { event.preventDefault(); await showDetail(el.dataset.id); } });
  });
  bindBoardMoves($("#board-content"));
  $("#add-task")?.addEventListener("click", showCreate);
  $("#board-content").querySelectorAll("[data-column]").forEach(el => el.onclick = () => {
    state.column = el.dataset.column;
    $("#board-content").querySelectorAll("[data-column]").forEach(tab => tab.setAttribute("aria-pressed", String(tab.dataset.column === state.column)));
    $("#board-content").querySelectorAll("[data-column-section]").forEach(column => column.classList.toggle("mobile-active", column.dataset.columnSection === state.column));
  });
  if (focusedTask) [...$("#board-content").querySelectorAll(".card")].find(el => el.dataset.id === focusedTask)?.focus({ preventScroll: true });
}
function listRow(t) {
  const updated = t.updated_at || t.last_progress_at;
  return `<tr class="task-row" data-id="${esc(t.id)}" data-status="${esc(t.status)}" tabindex="0" role="button" aria-label="打开 ${esc(t.id)} ${esc(t.title)}">
    <td class="task-id-cell"><span class="task-id">${esc(t.id)}</span></td>
    <td class="task-title-cell"><strong title="${esc(t.title)}">${esc(t.title)}</strong></td>
    <td><span class="status-cell" title="${esc(taskStatusLabel(t))}">${statusBadge(t.status, taskStatusLabel(t))}</span></td>
    <td><code class="enum">${esc(t.workflow_type || "simple")}</code></td>
    <td class="task-node-cell"><span class="worker-cell" title="执行节点：${esc(taskWorkerState(t))}">${workerOnline(state.workers.find(w => w.id === taskWorker(t))) ? '<i class="online-dot"></i>' : ""}${esc(taskWorker(t))}</span><span class="executor-cell" title="执行端：${esc(t.executor || t.stage_executor || "待分配")}">${esc(t.executor || t.stage_executor || "待分配")}</span></td>
    <td><span class="priority ${t.priority === "P0" ? "urgent" : ""}">${esc(t.priority || "P2")}</span></td>
    <td class="task-progress-cell"><span class="progress-cell" title="${esc(progressSentence(t))}">${t.status === "running" ? '<i class="running-dot"></i>' : ""}${esc(progressSentence(t))}</span><time class="updated-cell" datetime="${esc(updated)}" title="更新时间：${esc(formatTime(updated))}">更新 ${esc(relativeTime(updated))}</time></td>
  </tr>`;
}
function renderWorkersPage() {
  const pullWorkers = state.workers.filter(worker => !isMcpNode(worker));
  if (!state.selectedWorker || !state.workers.some(w => w.id === state.selectedWorker)) state.selectedWorker = state.workers[0]?.id || null;
  const online = state.workers.filter(workerOnline).length;
  const running = state.workers.reduce((sum, worker) => sum + Number(worker.running_count || 0), 0);
  const capacity = state.workers.reduce((sum, worker) => sum + Number(worker.max_concurrency || 0), 0);
  const upgrades = state.workers.filter(worker => worker.version_mismatch === true).length;
  const visibleWorkers = state.workers.filter(worker => !state.upgradesOnly || worker.version_mismatch === true);
  if (!visibleWorkers.some(worker => worker.id === state.selectedWorker)) state.selectedWorker = visibleWorkers[0]?.id || null;
  const selected = visibleWorkers.find(worker => worker.id === state.selectedWorker);
  const currentTasks = selected ? state.tasks.filter(task => taskWorker(task) === selected.id && task.status === "running") : [];
  const unknown = pullWorkers.filter(worker => worker.version_mismatch == null).length;
  const rows = [...state.workers].sort((a, b) => a.id.localeCompare(b.id)).filter(worker => !state.upgradesOnly || worker.version_mismatch === true).map(worker => `<tr class="worker-row" data-worker-id="${esc(worker.id)}" tabindex="0" role="button" aria-label="查看 ${esc(worker.id)}" aria-pressed="${worker.id === state.selectedWorker}">
    <td class="worker-identity"><strong>${esc(worker.id)}</strong>${worker.name ? `<small>${esc(worker.name)}</small>` : ""}</td>
    <td><span class="worker-state">${workerDot(worker)}${workerStatusText(worker)}</span>${isMcpNode(worker) ? "" : `<small>${esc(workerActivityText(worker))}</small>`}</td>
    <td><code>${esc(workerVersionText(worker))}</code>${upgradeBadge(worker)}${!isMcpNode(worker) && !worker.version && worker.version_mismatch == null ? '<small>未上报版本</small>' : ""}</td>
    <td><span class="concurrency-value">${esc(worker.running_count || 0)} / ${esc(worker.max_concurrency || 0)}</span><small>${isMcpNode(worker) ? "按需领取" : workerOnline(worker) ? Number(worker.running_count) >= Number(worker.max_concurrency) ? "已满载" : `${Math.max(0, worker.max_concurrency - worker.running_count)} 个空闲槽位` : "离线"}</small>${workerExecutorOccupancy(worker) ? `<small class="executor-occupancy">${esc(workerExecutorOccupancy(worker))}</small>` : ""}<span class="capacity-bars" aria-hidden="true">${Array.from({ length: Math.min(Number(worker.max_concurrency) || 0, 12) }, (_, i) => `<i class="${i < worker.running_count ? "occupied" : ""}"></i>`).join("")}</span></td>
    <td><span class="capability-list">${(worker.capabilities || []).map(capability => `<span class="capability">${esc(capability)}</span>`).join("") || '<span class="muted">暂无能力</span>'}</span></td>
    <td class="worker-row-arrow">${icon("chevron")}</td>
  </tr>`).join("");
  const alignment = `<section class="version-alignment" aria-labelledby="alignment-title"><header><div><h2 id="alignment-title">版本对齐</h2><p class="muted">Hub 与 Worker 的运行版本</p></div><span class="alignment-count">${pullWorkers.filter(w => w.version_mismatch === false).length + 1} / ${pullWorkers.length + 1}</span></header>
    <div class="alignment-row hub-row"><span>Hub</span><code>${esc(versionText(state.hubVersion))}</code><small>基准版本</small></div>
    ${pullWorkers.map(worker => `<div class="alignment-row" data-mismatch="${worker.version_mismatch === true}"><span>${esc(worker.id)}</span><code>${esc(versionText(worker.version, true))}</code>${worker.version_mismatch === true ? upgradeBadge(worker) : `<small>${worker.version_mismatch === false ? "一致" : "未知"}</small>`}</div>`).join("")}
    <p class="alignment-note">版本未上报时显示未知，不推断升级状态。</p></section>`;
  return `<section class="workers-page" aria-labelledby="board-title"><header class="page-heading"><div><p class="eyebrow">执行环境</p><h1 id="board-title" tabindex="-1">Workers <span class="total-count">${state.workers.length}</span></h1></div><button id="worker-refresh" class="btn">${icon("refresh")}刷新状态</button></header>
    <div class="worker-summary"><span>${workerDot({ online: online > 0, last_heartbeat_at: new Date().toISOString() })}${online} / ${pullWorkers.length} 在线${state.workers.some(isMcpNode) ? " · MCP 按需接入" : ""}</span><span><strong>${running} / ${capacity}</strong> 并发已占用</span><span class="summary-warning">${upgrades ? `${icon("alert")}${upgrades} 个节点待升级` : `${icon("check")}${unknown ? `${unknown} 个节点版本未知` : "已上报版本一致"}`}</span><span class="summary-spacer"></span><span>Hub <code>${esc(versionText(state.hubVersion))}</code></span></div>
    <div class="worker-table-toolbar"><label><input id="upgrade-filter" type="checkbox"${state.upgradesOnly ? " checked" : ""}>只看待升级</label></div><div class="worker-table-wrap"><table class="worker-table"><colgroup><col class="worker-identity-col"><col style="width:12%"><col style="width:21%"><col style="width:13%"><col><col style="width:3%"></colgroup><thead><tr><th scope="col">Worker</th><th scope="col">状态 / 活动</th><th scope="col">版本 / 接入方式</th><th scope="col">并发占用</th><th scope="col">能力标签</th><th></th></tr></thead><tbody>${rows || `<tr><td colspan="6" class="empty-inline">${state.upgradesOnly && state.workers.length ? "没有待升级的节点" : "暂无执行节点"}</td></tr>`}</tbody></table></div>
    <div class="worker-lower"><section class="worker-current"><header><div><p class="eyebrow">当前执行节点</p><h2>${selected ? esc(selected.name || selected.id) : "执行节点详情"}</h2></div><span class="worker-state">${selected ? `${workerDot(selected)}${workerStatusText(selected)}` : "等待节点连接"}</span></header>
      ${selected ? `<div class="worker-detail-grid"><div><span>${isMcpNode(selected) ? "最近活跃" : "最近心跳"}</span><strong title="${esc(formatTime(isMcpNode(selected) ? selected.last_seen_at : selected.last_heartbeat_at))}">${esc(workerActivityText(selected))}</strong></div><div><span>并发</span><strong>${esc(selected.running_count || 0)} 个任务执行中，${Math.max(0, Number(selected.max_concurrency || 0) - Number(selected.running_count || 0))} 个槽位空闲</strong></div>${workerExecutorOccupancy(selected) ? `<div><span>Agent 占用</span><strong>${esc(workerExecutorOccupancy(selected))}</strong></div>` : ""}</div>
      <section class="worker-task-list"><h3>当前执行 · ${currentTasks.length}</h3>${currentTasks.length ? currentTasks.map(task => `<button class="worker-task-link" data-open="${esc(task.id)}"><span class="task-id">${esc(task.id)}</span><strong>${esc(task.title)}</strong>${statusBadge(task.status, taskStatusLabel(task))}</button>`).join("") : '<p class="muted">当前没有运行中的任务。</p>'}</section>
      <div class="worker-management">${isMcpNode(selected) ? '<p class="muted">Dot 是按需 MCP 顾问。</p>' : '<p class="muted">注销仅用于已下线的 worker。</p><button id="worker-deregister" class="btn btn-danger" data-worker-id="${esc(selected.id)}">注销</button>'}</div>` : '<p class="muted">暂无执行节点，等待节点连接。</p>'}</section>${alignment}</div>
    <footer class="page-footer"><span>最近同步 ${esc(formatTime(state.loadedAt))}</span></footer></section>`;
}
function renderListPage() {
  const tasks = filteredTasks();
  const visibleTasks = tasks.slice(0, state.visibleTaskCount);
  const rows = visibleTasks.map(listRow).join("");
  const remaining = Math.max(0, tasks.length - visibleTasks.length);
  return `<section class="tasks-page" aria-labelledby="board-title"><header class="page-heading"><div><h1 id="board-title" tabindex="-1">需求</h1></div><div class="page-heading-actions"><button id="list-view" class="view-toggle selected" aria-pressed="true">${icon("queue")}列表</button><button id="board-view" class="view-toggle" aria-pressed="false">${icon("board")}看板</button></div></header>
    ${renderTaskFilters()}
    <div class="task-table-wrap"><table class="task-table"><colgroup><col class="col-id"><col class="col-title"><col class="col-status"><col class="col-workflow"><col class="col-node"><col class="col-priority"><col class="col-progress"></colgroup><thead><tr><th scope="col">任务号</th><th scope="col">标题</th><th scope="col">状态</th><th scope="col">工作流</th><th scope="col">Worker / 执行端</th><th scope="col">优先级</th><th scope="col">最近进度 / 更新</th></tr></thead><tbody>${rows}</tbody></table>
      ${!tasks.length ? `<div class="empty-state">${icon("inbox")}<p class="empty-title">${state.total ? "没有匹配的任务" : "暂无任务"}</p><p>${state.total ? "试试其他关键词或筛选条件。" : "新建任务后会显示在这里。"}</p>${state.total ? '<button id="clear-filters" class="btn">清除筛选</button>' : ""}</div>` : ""}</div>
    ${remaining ? `<div class="task-load-more"><button id="load-more-tasks" type="button" class="btn">加载更多 <span>剩余 ${remaining} 条</span></button></div>` : ""}
    <footer class="page-footer"><span id="board-count" role="status">显示 ${visibleTasks.length} / ${tasks.length} 条匹配 · 共 ${state.total} 条需求</span><span>${state.workers.filter(workerOnline).length} 个执行节点在线</span><span class="hub-version">Hub ${esc(versionText(state.hubVersion))}</span><span>最近同步 ${esc(formatTime(state.loadedAt))}</span></footer></section>`;
}
function renderKanbanPage() {
  return `<section class="kanban-page" aria-labelledby="board-title"><header class="page-heading"><div><h1 id="board-title" tabindex="-1">需求看板</h1></div><div class="page-heading-actions"><button id="list-view" class="view-toggle">${icon("queue")}列表</button><button id="board-view" class="view-toggle selected" aria-pressed="true">${icon("board")}看板</button></div></header>${renderTaskFilters()}
    <div id="board-content"></div><footer class="page-footer"><span id="board-count" role="status"></span><span>${state.workers.filter(workerOnline).length} 个执行节点在线</span><span class="hub-version">Hub ${esc(versionText(state.hubVersion))}</span><span>最近同步 ${esc(formatTime(state.loadedAt))}</span></footer></section>`;
}
function formatMetricDuration(seconds) {
  const value = Number(seconds || 0);
  if (!value) return "0 秒";
  if (value < 60) return `${Math.round(value)} 秒`;
  if (value < 3600) return `${Math.round(value / 60)} 分钟`;
  if (value < 86400) return `${(value / 3600).toFixed(value >= 36000 ? 0 : 1)} 小时`;
  return `${(value / 86400).toFixed(value >= 864000 ? 0 : 1)} 天`;
}
function analyticsBars(days) {
  const width = 720, height = 220, pad = { top: 12, right: 16, bottom: 30, left: 30 };
  const innerW = width - pad.left - pad.right, innerH = height - pad.top - pad.bottom;
  const max = Math.max(1, ...days.map(item => Math.max(item.created, item.completed, item.failed + item.cancelled)));
  const step = days.length ? innerW / days.length : innerW;
  const bars = days.map((item, index) => {
    const x = pad.left + index * step + Math.max(1, step * .16);
    const bw = Math.max(2, step * .28);
    const createdH = item.created / max * innerH;
    const completedH = item.completed / max * innerH;
    const label = item.date.slice(5);
    return `<g class="analytics-bar"><rect x="${x.toFixed(1)}" y="${(pad.top + innerH - createdH).toFixed(1)}" width="${bw.toFixed(1)}" height="${createdH.toFixed(1)}" rx="2"/><rect class="is-complete" x="${(x + bw + 2).toFixed(1)}" y="${(pad.top + innerH - completedH).toFixed(1)}" width="${bw.toFixed(1)}" height="${completedH.toFixed(1)}" rx="2"/><text x="${(x + bw).toFixed(1)}" y="${height - 8}" text-anchor="middle">${esc(label)}</text></g>`;
  }).join("");
  return `<svg class="analytics-svg analytics-throughput" viewBox="0 0 ${width} ${height}" role="img" aria-label="按天创建与完成任务数"><line class="analytics-axis" x1="${pad.left}" y1="${pad.top + innerH}" x2="${width - pad.right}" y2="${pad.top + innerH}"/><text class="analytics-y-label" x="8" y="${pad.top + 4}">${max}</text>${bars || `<text class="analytics-empty-svg" x="50%" y="50%" text-anchor="middle">暂无任务数据</text>`}</svg>`;
}
function analyticsDistribution(items, title) {
  const max = Math.max(1, ...items.map(item => Number(item.count || 0)));
  return `<section class="analytics-distribution"><h3>${esc(title)}</h3>${items.length ? items.map(item => `<div class="analytics-distribution-row"><span title="${esc(item.label)}">${esc(item.label)}</span><div class="analytics-track"><i style="width:${(Number(item.count || 0) / max * 100).toFixed(1)}%"></i></div><strong>${item.count}</strong></div>`).join("") : `<p class="analytics-empty">暂无数据</p>`}</section>`;
}
function renderAnalyticsPage() {
  const data = state.analytics;
  if (!data) return `<section class="analytics-page" aria-labelledby="analytics-title"><header class="page-heading"><div><p class="eyebrow">任务数据 · 服务端聚合</p><h1 id="analytics-title" tabindex="-1">分析</h1></div><div class="analytics-range-tabs" role="group" aria-label="分析时间范围">${[["7d", "近 7 天"], ["30d", "近 30 天"], ["all", "全部"]].map(([value, label]) => `<button data-analytics-range="${value}" aria-pressed="${state.analyticsRange === value}">${label}</button>`).join("")}</div></header><div class="analytics-loading" role="status">${state.analyticsLoading ? "正在汇总任务数据…" : "暂无分析数据"}</div></section>`;
  const totals = data.throughput.totals;
  const timing = data.timing || [];
  return `<section class="analytics-page" aria-labelledby="analytics-title"><header class="page-heading"><div><p class="eyebrow">任务数据 · ${data.range === "all" ? "全部时间" : data.range === "30d" ? "近 30 天" : "近 7 天"}</p><h1 id="analytics-title" tabindex="-1">分析</h1></div><div class="analytics-range-tabs" role="group" aria-label="分析时间范围">${[["7d", "近 7 天"], ["30d", "近 30 天"], ["all", "全部"]].map(([value, label]) => `<button data-analytics-range="${value}" aria-pressed="${data.range === value}">${label}</button>`).join("")}</div></header>
    <div class="analytics-grid"><section class="analytics-card analytics-card-wide"><header><div><p class="eyebrow">吞吐</p><h2>创建与完成</h2></div><div class="analytics-legend"><span><i></i>创建</span><span><i class="complete"></i>完成</span></div></header>${analyticsBars(data.throughput.days)}<div class="analytics-kpis"><div><strong>${totals.created}</strong><span>创建</span></div><div><strong>${totals.completed}</strong><span>完成</span></div><div><strong>${(data.throughput.completion_rate * 100).toFixed(1)}%</strong><span>完成率</span></div><div><strong>${(data.throughput.failure_cancel_rate * 100).toFixed(1)}%</strong><span>失败 / 取消</span></div></div></section>
      <section class="analytics-card"><header><div><p class="eyebrow">时效</p><h2>按工作流</h2></div></header><div class="analytics-timing-table"><div class="analytics-timing-head"><span>工作流</span><span>平均完成</span><span>中位完成</span><span>平均排队</span></div>${timing.length ? timing.map(row => `<div class="analytics-timing-row"><code>${esc(row.workflow_type)}</code><span>${formatMetricDuration(row.average_completion_seconds)}</span><span>${formatMetricDuration(row.median_completion_seconds)}</span><span>${formatMetricDuration(row.average_queue_seconds)}</span></div>`).join("") : `<p class="analytics-empty">暂无完成任务</p>`}</div></section>
      <section class="analytics-card"><header><div><p class="eyebrow">积压快照</p><h2>需要关注的队列</h2></div></header><div class="analytics-backlog">${data.backlog.map(row => `<button class="analytics-backlog-row" data-open="${esc(row.oldest_task_id || "")}"${row.oldest_task_id ? "" : " disabled"}><span class="status-cell"><i class="state-mark state-${esc(row.status)}"></i>${esc(STATUS[row.status] || row.status)}</span><strong>${row.count}</strong><small>${row.oldest_created_at ? `最老 ${formatMetricDuration(row.oldest_age_seconds)}` : "暂无任务"}</small></button>`).join("")}</div></section>
      <section class="analytics-card analytics-card-wide"><header><div><p class="eyebrow">结构分布</p><h2>任务从哪里来</h2></div></header><div class="analytics-distributions">${analyticsDistribution(data.distribution.repo, "Repo")}${analyticsDistribution(data.distribution.executor, "Executor")}${analyticsDistribution(data.distribution.status, "Status")}</div></section>
      <section class="analytics-card analytics-card-wide"><header><div><p class="eyebrow">负载</p><h2>Worker 当前负载</h2></div></header><div class="analytics-worker-grid">${data.workers.length ? data.workers.map(worker => `<article class="analytics-worker"><header><strong>${esc(worker.name || worker.id)}</strong><span class="worker-state">${workerDot(worker)}${workerStatusText(worker)}</span></header><div class="analytics-worker-capacity"><span>${worker.running} / ${worker.max_concurrency}</span><div class="analytics-track"><i style="width:${Math.min(100, worker.max_concurrency ? worker.running / worker.max_concurrency * 100 : 0).toFixed(1)}%"></i></div></div><small>${isMcpNode(worker) ? esc(workerVersionText(worker)) : `最近心跳 ${esc(workerActivityText(worker))}`}</small></article>`).join("") : `<p class="analytics-empty">暂无 Worker 心跳</p>`}</div></section>
    </div><footer class="page-footer"><span>数据由 Hub SQLite 服务端聚合</span><span>生成于 ${esc(formatTime(data.generated_at))}</span></footer></section>`;
}
function renderOverviewPage() {
  const ordered = [...state.tasks].sort((a, b) => (Date.parse(b.updated_at) || 0) - (Date.parse(a.updated_at) || 0));
  const recent = ordered.slice(0, 5);
  const attention = ordered.filter(task => ["blocked", "in_review"].includes(task.status)).slice(0, 5);
  const completedThisWeek = state.tasks.filter(task => task.status === "done" && Date.parse(task.finished_at) >= Date.now() - 7 * 86400000).length;
  const stats = [
    ["运行中", state.byStatus.running || 0, "running"],
    ["待答复", state.byStatus.blocked || 0, "blocked"],
    ["待验收", state.byStatus.in_review || 0, "in_review"],
    ["本周完成", completedThisWeek, "done"],
  ];
  const rows = recent.map(task => `<tr class="overview-task-row task-row" data-id="${esc(task.id)}" tabindex="0" role="button" aria-label="打开 ${esc(task.id)} ${esc(task.title)}">
    <td><span class="task-id">${esc(task.id)}</span><strong title="${esc(task.title)}">${esc(task.title)}</strong>${task.priority === "P0" ? '<span class="overview-urgent" aria-label="P0 紧急">P0</span>' : ""}</td>
    <td>${statusBadge(task.status, taskStatusLabel(task))}</td><td>${esc(PRIORITY[task.priority] || task.priority || "低优先级")}</td>
    <td>${esc(STAGE[task.current_stage || task.stage] || task.current_stage || task.stage || "—")}</td>
        <td><span class="overview-worker" title="执行节点：${esc(taskWorkerState(task))}">${workerDot(state.workers.find(worker => worker.id === taskWorker(task)))}${esc(taskWorker(task))}</span></td>
    <td><time datetime="${esc(task.updated_at)}" title="${esc(formatTime(task.updated_at))}">${esc(relativeTime(task.updated_at))}</time></td></tr>`).join("");
  const distribution = BUCKETS.map(bucket => {
    const count = state.byStatus[bucket.id] || 0;
    const share = state.total ? count / state.total * 100 : 0;
    return `<div class="overview-status-row"><span class="state-mark state-${bucket.id}" aria-hidden="true"></span><span>${esc(STATUS[bucket.id])}</span><strong>${count}</strong><i><b style="width:${share.toFixed(1)}%"></b></i></div>`;
  }).join("");
  return `<section class="overview-page" aria-labelledby="overview-title">
    <header class="page-heading"><div><h1 id="overview-title" tabindex="-1">总览</h1><p class="muted">任务与执行进展</p></div><span class="overview-updated">最近同步 ${esc(formatTime(state.loadedAt))}</span></header>
    <div class="overview-stats">${stats.map(([label, value, status]) => `<article class="overview-stat"><span class="state-mark state-${status}" aria-hidden="true"></span><span>${label}</span><strong>${value}</strong></article>`).join("")}</div>
    <div class="overview-grid"><section class="overview-panel overview-recent"><header><div><h2>最近任务</h2><p>仅显示当前空间内容</p></div><button class="btn btn-quiet" data-view="tasks">查看任务列表 ${icon("chevron")}</button></header>
      ${recent.length ? `<div class="overview-table-wrap"><table class="overview-table"><thead><tr><th>任务</th><th>状态</th><th>优先级</th><th>阶段</th><th>执行节点</th><th>更新</th></tr></thead><tbody>${rows}</tbody></table></div>` : `<div class="overview-empty"><p>这个空间还没有任务</p><button type="button" class="btn btn-primary" data-create-task>新建任务</button></div>`}</section>
      <section class="overview-panel overview-attention"><header><div><h2>待处理</h2><p>需要人工介入的任务</p></div><span class="overview-count">${attention.length ? state.tasks.filter(task => ["blocked", "in_review"].includes(task.status)).length : 0}</span></header>
        ${attention.length ? `<ul>${attention.map(task => `<li><button class="overview-attention-task" data-open="${esc(task.id)}"><span class="state-mark state-${task.status}" aria-hidden="true"></span><span><strong>${esc(task.id)} · ${esc(task.title)}</strong><small>${esc(taskStatusLabel(task))} · ${esc(STAGE[task.current_stage || task.stage] || task.current_stage || task.stage || "—")}</small></span><time>${esc(relativeTime(task.updated_at))}</time></button></li>`).join("")}</ul>` : `<p class="overview-clear">当前没有待处理任务</p>`}</section>
      <section class="overview-panel overview-distribution"><header><div><h2>任务状态</h2><p>${state.total} 个任务</p></div></header><div class="overview-status-list">${distribution}</div></section>
    </div>
    <footer class="page-footer"><span>${state.workers.filter(workerOnline).length} 个执行节点在线</span><span>Hub ${esc(versionText(state.hubVersion))}</span></footer>
  </section>`;
}
function renderAnalysisPlaceholder() {
  return `<section class="analysis-placeholder-page" aria-labelledby="analysis-title"><header class="page-heading"><h1 id="analysis-title" tabindex="-1">分析</h1></header><div class="analysis-placeholder"><span aria-hidden="true">${icon("chart")}</span><h2>分析暂不可用</h2><p>当前工作台尚未提供分析视图。可返回总览查看任务状态，或前往需求列表查看任务进度。</p><div class="analysis-actions"><button type="button" class="btn" data-view="overview">返回总览</button><button type="button" class="btn btn-quiet" data-view="tasks">查看需求</button></div></div></section>`;
}
function renderReviewInbox() {
  const rows = state.tasks.filter(task => task.status === "in_review")
    .sort((a, b) => (Date.parse(a.updated_at) || 0) - (Date.parse(b.updated_at) || 0));
  const humanOnly = task => Boolean(task.human_gate || task.stage_executor === "human" ||
    ["design_review", "human_gate"].includes(task.current_stage || task.stage));
  const waitingReason = task => {
    if (humanOnly(task)) return "等待已验证的 human principal 明确决定";
    if (task.stage_executor && task.stage_executor !== "auto") return `等待 ${task.stage_executor} 提交独立审核结论`;
    return "等待符合权限与能力要求的审核者";
  };
  return `<section class="overview-page" aria-labelledby="review-inbox-title">
    <header class="page-heading"><div><h1 id="review-inbox-title" tabindex="-1">待审核</h1><p class="muted">人类决策与独立 Agent 审查集中在此处</p></div><span class="overview-updated">${rows.length} 项待处理</span></header>
    <div class="overview-stats"><article class="overview-stat"><span>全部待处理</span><strong>${rows.length}</strong></article><article class="overview-stat"><span>Human 决策</span><strong>${rows.filter(humanOnly).length}</strong></article><article class="overview-stat"><span>Agent 审查</span><strong>${rows.filter(task => !humanOnly(task)).length}</strong></article></div>
    <section class="overview-panel overview-recent"><header><div><h2>待处理队列</h2><p>按等待时间排列，打开事项查看结论和产物版本</p></div></header>
    ${rows.length ? `<div class="overview-table-wrap"><table class="overview-table"><thead><tr><th>事项</th><th>类别</th><th>阶段</th><th>等待原因</th><th>更新</th></tr></thead><tbody>${rows.map(task => `<tr class="overview-task-row task-row" data-id="${esc(task.id)}" tabindex="0" role="button" aria-label="打开 ${esc(task.id)} ${esc(task.title)}"><td><span class="task-id">${esc(task.id)}</span><strong>${esc(task.title)}</strong></td><td>${humanOnly(task) ? "H2 · human-only" : "H0 · Agent 审查"}</td><td>${esc(STAGE[task.current_stage || task.stage] || task.current_stage || task.stage || "—")}</td><td>${esc(waitingReason(task))}</td><td>${esc(relativeTime(task.updated_at))}</td></tr>`).join("")}</tbody></table></div>` : `<div class="overview-empty"><p>当前没有待审核事项</p></div>`}</section>
    <footer class="page-footer"><span>审批结论需绑定对应产物版本</span><span>敏感执行凭据代理属于后续单元 3</span></footer>
  </section>`;
}
function revealMatchingColumn() {
  const tasks = filteredTasks();
  const selected = BUCKETS.find(group => group.id === state.column);
  if (selected && tasks.some(task => selected.statuses.includes(task.status))) return;
  const firstMatch = BUCKETS.find(group => tasks.some(task => group.statuses.includes(task.status)));
  if (firstMatch) state.column = firstMatch.id;
}
function renderBoard({ revealMatches = false } = {}) {
  // Shell navigation also retires the detail timer and any in-flight response.
  if (state.dialogOpen) closeModal(false);
  sidebarResizeCleanup?.();
  sidebarResizeCleanup = null;
  // Explicit filter/view changes select a matching mobile column. Background
  // snapshots use the default path and retain the user's manually selected column.
  if (revealMatches && state.view === "tasks" && state.taskView === "board") revealMatchingColumn();
  const savedScroll = [".task-table-wrap", ".worker-table-wrap", ".kanban-scroll", ".mobile-columns", ".app-sidebar"].map(selector => ({ selector, top: $(selector)?.scrollTop || 0, left: $(selector)?.scrollLeft || 0 }));
  const focused = document.activeElement;
  const focusedId = focused?.id;
  const focusedTask = focused?.closest(".card, .task-row, .worker-row")?.dataset.id || focused?.closest(".worker-row")?.dataset.workerId;
  const selection = focusedId === "board-search" ? [focused.selectionStart, focused.selectionEnd] : null;
  const navItems = [["overview", "总览", "home"], ["tasks", "需求", "queue"], ["reviews", "待审核", "inbox"], ["analytics", "分析", "chart"]];
  const page = state.view === "workers" ? renderWorkersPage() : state.view === "analytics" ? renderAnalysisPlaceholder() : state.view === "reviews" ? renderReviewInbox() : state.view === "tasks" ? state.taskView === "board" ? renderKanbanPage() : renderListPage() : renderOverviewPage();
  const activeSpace = selectedSpace();
  document.documentElement.dataset.theme = state.theme;
  root.innerHTML = `<div class="agent-shell${state.mobileNavOpen ? " mobile-nav-open" : ""}" data-theme="${state.theme}" data-view="${state.view}" data-collapsed="${state.sidebarCollapsed}" style="--sidebar-width:${state.sidebarCollapsed ? 72 : state.sidebarWidth}px">
    <div id="global-navigation" class="navigation-region"><aside class="app-sidebar" data-background aria-label="全局导航"><div class="sidebar-top"><button id="nav-close" class="btn icon-btn" type="button" aria-label="关闭导航">${icon("close")}</button><div class="sidebar-brand">${brand(false)}</div><div class="space-switch-wrap"><button type="button" id="space-switcher" class="workspace-switch" aria-haspopup="listbox" aria-controls="space-menu" aria-expanded="${state.spaceMenuOpen}" title="切换空间，当前空间：${esc(activeSpace.name)}" aria-label="切换空间，当前空间：${esc(activeSpace.name)}"><span class="workspace-avatar" aria-hidden="true">${esc(activeSpace.mark)}</span><span class="workspace-name"><strong>${esc(activeSpace.name)}</strong><small>空间</small></span>${icon("chevron")}</button></div></div>
      <nav class="primary-nav" aria-label="主导航">${navItems.map(([id, label, glyph]) => `<button class="nav-item ${state.view === id || (id === "tasks" && state.view === "workers") ? "active" : ""}" data-view="${id}"${state.view === id || (id === "tasks" && state.view === "workers") ? ' aria-current="page"' : ""} title="${label}">${icon(glyph)}<span>${label}</span>${id === "tasks" ? `<small>${state.total}</small>` : ""}</button>`).join("")}</nav>
      ${workerSidebar()}<div class="sidebar-bottom"><button id="rail-ob" class="nav-item" title="通知发件箱">${icon("inbox")}<span>通知发件箱</span></button><div class="sidebar-version"><i></i><span>Hub <code>${esc(state.hubVersion?.sha || "未知")}</code></span><small>v${esc(state.hubVersion?.package_version || "—")}</small></div></div><button id="sidebar-resizer" class="sidebar-resizer" type="button" role="separator" aria-label="调整侧边栏宽度" aria-orientation="vertical" aria-valuemin="72" aria-valuemax="360" aria-valuenow="${state.sidebarCollapsed ? 72 : state.sidebarWidth}" title="拖动调整宽度，或用方向键调整"></button></aside>
    ${renderSpaceMenu()}</div><button id="nav-scrim" class="nav-scrim" aria-label="关闭导航" tabindex="-1"${state.mobileNavOpen ? "" : " hidden"}></button><div class="app-main"><header class="app-topbar" data-background><button type="button" id="nav-toggle" class="btn icon-btn nav-toggle" aria-label="打开导航" aria-controls="global-navigation" aria-expanded="${Boolean(state.mobileNavOpen)}">${icon("menu")}</button><label class="global-search">${icon("search")}<input type="search" id="board-search" value="${esc(state.search)}" placeholder="搜索全部历史任务号或标题" aria-label="全站搜索任务号或标题"><kbd>/</kbd></label><button id="new" class="btn btn-primary" aria-label="新建任务">${icon("plus")}<span>新建任务</span></button><button id="menu" class="btn icon-btn" aria-label="更多操作" aria-expanded="${state.menuOpen}">${icon("more")}</button><nav class="actions ${state.menuOpen ? "menu-open" : ""}" aria-label="工作台操作"><button id="theme-toggle" class="btn btn-quiet" aria-label="${state.theme === "dark" ? "切换到浅色主题" : "切换到深色主题"}" title="切换明暗主题">${icon(state.theme === "dark" ? "sun" : "moon")}<span class="theme-label">${state.theme === "dark" ? "切换浅色主题" : "切换深色主题"}</span></button><button id="ob" class="btn btn-quiet">${icon("inbox")}发件箱</button><button id="refresh" class="btn btn-quiet">${icon("refresh")}刷新</button><button id="out" class="btn btn-quiet">${icon("logout")}退出</button></nav></header><main class="workspace" data-background>${page}</main></div><div id="modal"></div></div>`;
  if (state.view === "tasks" && state.taskView === "board") renderBoardTasks();
  root.querySelectorAll("button[data-view]").forEach(el => el.onclick = () => {
    state.view = el.dataset.view;
    state.menuOpen = false;
    state.mobileNavOpen = false;
    renderBoard({ revealMatches: true });
  });
  root.querySelectorAll("[data-worker-open]").forEach(el => el.onclick = () => { state.selectedWorker = el.dataset.workerOpen; state.view = "workers"; state.mobileNavOpen = false; renderBoard(); });
  $("#workers-open").onclick = () => { state.view = "workers"; state.mobileNavOpen = false; renderBoard(); };
  $("#space-switcher").onclick = () => { if (state.spaceMenuOpen) closeSpaceMenu(true); else openSpaceMenu(); };
  $("#space-switcher").onkeydown = event => {
    if (!event.ctrlKey && !event.metaKey && !event.altKey && ["ArrowDown", "ArrowUp"].includes(event.key)) { event.preventDefault(); openSpaceMenu(); }
  };
  bindSpaceMenu();
  root.querySelectorAll("[data-open]").forEach(el => { if (el.dataset.open) el.onclick = guard(() => showDetail(el.dataset.open)); });
  root.querySelectorAll("[data-create-task]").forEach(el => el.onclick = showCreate);
  root.querySelectorAll(".task-row").forEach(el => {
    el.onclick = guard(() => showDetail(el.dataset.id));
    el.onkeydown = guard(async event => { if (event.target === el && ["Enter", " "].includes(event.key)) { event.preventDefault(); await showDetail(el.dataset.id); } });
  });
  root.querySelectorAll(".worker-row").forEach(el => {
    const select = () => { state.selectedWorker = el.dataset.workerId; renderBoard(); };
    el.onclick = select;
    el.onkeydown = event => { if (["Enter", " "].includes(event.key)) { event.preventDefault(); select(); } };
  });
  $("#new").onclick = showCreate;
  $("#ob").onclick = $("#rail-ob").onclick = guard(() => showOutbox());
  $("#menu").onclick = () => { state.menuOpen = !state.menuOpen; $("#menu").setAttribute("aria-expanded", String(state.menuOpen)); $(".actions").classList.toggle("menu-open", state.menuOpen); };
  $("#nav-toggle").onclick = () => setMobileNavigation(!state.mobileNavOpen);
  $("#nav-close").onclick = $("#nav-scrim").onclick = () => setMobileNavigation(false);
  const refresh = guard(async () => { state.menuOpen = false; const buttons = [$("#refresh"), $("#worker-refresh")].filter(Boolean); buttons.forEach(button => { button.disabled = true; }); try { await load(); } finally { buttons.forEach(button => { if (button.isConnected) button.disabled = false; }); } });
  $("#refresh").onclick = refresh;
  if ($("#worker-refresh")) $("#worker-refresh").onclick = refresh;
  $("#worker-deregister")?.addEventListener("click", event => showWorkerDeregister(event.currentTarget.dataset.workerId));
  $("#upgrade-filter")?.addEventListener("change", event => { state.upgradesOnly = event.target.checked; renderBoard(); });
  $("#out").onclick = guard(async () => { await api("/api/auth/logout", { method: "POST" }); renderLogin(); });
  $("#theme-toggle").onclick = () => { state.theme = state.theme === "dark" ? "light" : "dark"; state.menuOpen = false; try { localStorage.setItem("agenthub-theme", state.theme); } catch {} renderBoard(); $(getComputedStyle($("#menu")).display === "none" ? "#theme-toggle" : "#menu")?.focus({ preventScroll: true }); };
  $("#board-search").oninput = event => {
    state.search = event.target.value;
    state.visibleTaskCount = TASK_PAGE_SIZE;
    if (state.view !== "tasks" && state.search.trim()) state.view = "tasks";
    renderBoard({ revealMatches: true });
  };
  root.querySelectorAll("[data-status-chip]").forEach(button => button.onclick = () => {
    const status = button.dataset.statusChip;
    if (status === "all") state.statuses = [];
    else state.statuses = state.statuses.includes(status) ? state.statuses.filter(value => value !== status) : [...state.statuses, status];
    state.visibleTaskCount = TASK_PAGE_SIZE;
    renderBoard({ revealMatches: true });
  });
  $("#terminal-range")?.addEventListener("change", event => { state.terminalHours = event.target.value; state.visibleTaskCount = TASK_PAGE_SIZE; renderBoard({ revealMatches: true }); });
  $("#reset-task-filters")?.addEventListener("click", resetTaskFilters);
  $("#load-more-tasks")?.addEventListener("click", () => { state.visibleTaskCount += TASK_PAGE_SIZE; renderBoard(); });
  if ($("#list-view")) $("#list-view").onclick = () => { state.view = "tasks"; state.taskView = "list"; try { localStorage.setItem("agenthub-task-view", "list"); } catch {} renderBoard(); };
  if ($("#board-view")) $("#board-view").onclick = () => { state.view = "tasks"; state.taskView = "board"; try { localStorage.setItem("agenthub-task-view", "board"); } catch {} renderBoard({ revealMatches: true }); };
  bindSidebarResizer();
  $("#clear-filters")?.addEventListener("click", () => { resetTaskFilters(); $("#board-search")?.focus(); });
  syncNavigation();
  if (focused?.closest(".navigation-region") && !state.mobileNavOpen && mobileNavigation.matches) $("#nav-toggle")?.focus({ preventScroll: true });
  else if (focusedId && document.getElementById(focusedId)) {
    const target = document.getElementById(focusedId);
    target.focus({ preventScroll: true });
    if (selection && target.setSelectionRange) target.setSelectionRange(...selection);
  } else if (focusedTask) [...root.querySelectorAll(".card, .task-row, .worker-row")].find(el => (el.dataset.id || el.dataset.workerId) === focusedTask)?.focus({ preventScroll: true });
  savedScroll.forEach(({ selector, top, left }) => { const host = $(selector); if (host) { host.scrollTop = top; host.scrollLeft = left; } });
  const tableScroll = $(".task-table-wrap");
  if (tableScroll) {
    const updateSeam = () => tableScroll.classList.toggle("is-scrolled", tableScroll.scrollLeft > 2);
    tableScroll.addEventListener("scroll", updateSeam, { passive: true });
    updateSeam();
  }
  if (state.mobileNavOpen && !$(".navigation-region").contains(document.activeElement)) $("#nav-close")?.focus({ preventScroll: true });
  positionSpaceMenu();
  // Reveal results after an explicit filter/view change. Background snapshots
  // preserve the user's horizontal reading position, including empty columns.
  if (revealMatches && state.view === "tasks" && state.taskView === "board") {
    const tabs = $(".mobile-columns"), selected = $(`[data-column="${state.column}"]`, tabs);
    if (tabs.clientWidth && selected) {
      const bounds = tabs.getBoundingClientRect(), box = selected.getBoundingClientRect();
      if (box.left < bounds.left) tabs.scrollLeft += box.left - bounds.left;
      else if (box.right > bounds.right) tabs.scrollLeft += box.right - bounds.right;
    }
    const host = $(".kanban-scroll"), bounds = host.getBoundingClientRect();
    const cards = [...host.querySelectorAll(".card")];
    const visible = cards.some(card => { const box = card.getBoundingClientRect(); return box.right > bounds.left + 16 && box.left < bounds.right - 16; });
    if (!visible && cards.length) host.scrollLeft += cards[0].closest(".column").getBoundingClientRect().left - bounds.left;
  }
}
function focusTask(id) {
  const task = state.tasks.find(t => t.id === id);
  const bucket = BUCKETS.find(g => g.statuses.includes(task?.status));
  if (bucket) state.column = bucket.id;
  if (state.view !== "tasks") state.view = "tasks";
  renderBoard();
  [...root.querySelectorAll(".card, .task-row")].find(el => el.dataset.id === id)?.focus({ preventScroll: true });
}
function syncDialogInert() {
  const drawer = $(".drawer");
  const blocking = Boolean($("#lightbox")) || drawer?.getAttribute("aria-modal") === "true";
  // Detail replaces the workspace; only true modals disable shell navigation.
  root.querySelectorAll("[data-background]").forEach(el => {
    el.inert = blocking || Boolean(drawer && el.matches(".workspace")) || Boolean(state.mobileNavOpen && !el.matches(".app-sidebar"));
  });
  const main = $(".app-main");
  if (main) main.inert = state.mobileNavOpen;
  const region = $(".navigation-region");
  if (region) region.inert = blocking || (mobileNavigation.matches && !state.mobileNavOpen);
  document.body.style.overflow = drawer || state.mobileNavOpen || $("#lightbox") ? "hidden" : "";
}
function clearDetailTimer() {
  if (detailTimer) clearTimeout(detailTimer);
  detailTimer = null;
}
function closeModal(restoreFocus = true) {
  clearDetailTimer();
  $(".drawer")?.titleObserver?.disconnect();
  closeImagePreview(false);
  detailRequest++;
  state.dialogOpen = false;
  const host = $("#modal"); if (host) host.innerHTML = "";
  document.body.style.overflow = "";
  syncDialogInert();
  if (restoreFocus) {
    if (returnFocus?.isConnected) returnFocus.focus(); else $("#new")?.focus();
  }
  scheduleLiveRefresh();
}
function modal(title, content, kicker = "", { blocking = true } = {}) {
  state.menuOpen = false;
  $("#menu")?.setAttribute("aria-expanded", "false");
  $(".actions")?.classList.remove("menu-open");
  clearDetailTimer();
  closeImagePreview(false);
  detailRequest++;
  if (!$("#ov")) returnFocus = document.activeElement;
  state.dialogOpen = true;
  $(".drawer")?.titleObserver?.disconnect();
  $("#modal").innerHTML = `<div class="overlay${blocking ? "" : " detail-route"}" id="ov"><section class="drawer" role="dialog" aria-modal="${blocking}" aria-labelledby="dialog-title" tabindex="-1">
    <header class="drawer-header"><div>${kicker ? `<p class="drawer-kicker">${esc(kicker)}</p>` : ""}<h2 id="dialog-title">${esc(title)}</h2></div>
    <button class="btn icon-btn" id="dialog-close" aria-label="关闭面板" title="关闭面板">${icon("close")}</button></header><div class="drawer-body">${content}</div></section></div>`;
  document.body.style.overflow = "hidden";
  syncDialogInert();
  $("#dialog-close").onclick = () => closeModal();
  $("#ov").onclick = e => { if (e.target.id === "ov") closeModal(); };
  $("#dialog-close").focus();
}
function renderTaskDetail(title, content, taskId, hydrate, footer, header, more) {
  let drawer = $(".drawer");
  if (drawer?.dataset.taskId !== taskId) {
    modal(title, "", taskId, { blocking: false });
    drawer = $(".drawer");
    drawer.dataset.taskId = taskId;
  }
  clearDetailTimer();
  const body = $(".drawer-body", drawer);
  // Capture at render time: the user may have scrolled or moved focus during fetch.
  const { scrollTop, scrollLeft } = body;
  const focused = document.activeElement;
  const restoreFocus = drawer.contains(focused);
  const selection = focused instanceof HTMLTextAreaElement ? [focused.selectionStart, focused.selectionEnd, focused.selectionDirection] : null;
  const focusKey = el => el.id ? `id:${el.id}` : JSON.stringify([el.getAttribute("href"), el.dataset.open]);
  const matchingTargets = () => [...drawer.querySelectorAll('button[id], summary[id], a[href], textarea[id], input[id], #detail-title-text, [role="tabpanel"]')].filter(el => focusKey(el) === focusKey(focused));
  const focusIndex = restoreFocus ? matchingTargets().indexOf(focused) : -1;
  const eventPanel = $("#detail-event-list", body);
  const eventAnchor = eventPanel && [...eventPanel.querySelectorAll("li[data-event-key]")].find(el => el.getBoundingClientRect().bottom > eventPanel.getBoundingClientRect().top);
  const anchorKey = eventAnchor?.dataset.eventKey, anchorTop = eventAnchor?.getBoundingClientRect().top;
  if (currentDetailView && eventPanel) currentDetailView.eventScroll = eventPanel.scrollTop;
  const heading = $("#dialog-title", drawer);
  const titleScroll = $("#detail-title-text", heading)?.scrollTop || 0;
  const expanded = Boolean(currentDetailView?.titleExpanded);
  $("#detail-title-toggle", drawer)?.remove();
  heading.innerHTML = `<span id="detail-title-text" tabindex="${expanded ? 0 : -1}">${esc(title)}</span>`;
  heading.insertAdjacentHTML("afterend", `<button id="detail-title-toggle" class="detail-title-toggle" type="button" aria-controls="detail-title-text" aria-expanded="${expanded}">${expanded ? "收起标题" : "展开标题"}</button>`);
  heading.classList.toggle("title-expanded", expanded);
  const titleText = $("#detail-title-text", heading), titleToggle = $("#detail-title-toggle", drawer);
  const updateTitle = () => {
    const open = heading.classList.contains("title-expanded");
    titleToggle.hidden = !open && titleText.scrollHeight <= titleText.clientHeight + 1;
  };
  titleToggle.onclick = () => {
    const open = heading.classList.toggle("title-expanded");
    if (currentDetailView) currentDetailView.titleExpanded = open;
    titleToggle.setAttribute("aria-expanded", String(open));
    titleText.tabIndex = open ? 0 : -1;
    titleToggle.textContent = open ? "收起标题" : "展开标题";
    if (!open) titleText.scrollTop = 0;
    updateTitle();
  };
  drawer.titleObserver?.disconnect();
  drawer.titleObserver = new ResizeObserver(updateTitle);
  drawer.titleObserver.observe(titleText);
  drawer.classList.add("task-detail");
  drawer.setAttribute("aria-labelledby", "detail-title-text");
  $(".drawer-kicker", drawer)?.remove();
  $(".detail-status", drawer)?.remove();
  titleToggle.insertAdjacentHTML("afterend", header);
  $(".detail-more", drawer)?.remove();
  $("#dialog-close", drawer).insertAdjacentHTML("beforebegin", more);
  $(".detail-footer", drawer)?.remove();
  drawer.insertAdjacentHTML("beforeend", footer);
  body.innerHTML = content;
  updateTitle();
  titleText.scrollTop = expanded ? titleScroll : 0;
  body.removeAttribute("aria-busy");
  // Rehydrate expanded sections before restoring position or a link within them.
  hydrate?.();
  if (restoreFocus) {
    const target = matchingTargets()[focusIndex];
    const next = target && !target.disabled && target.getClientRects().length ? target : $("#dialog-close", drawer);
    next.focus({ preventScroll: true });
    if (selection && next instanceof HTMLTextAreaElement) next.setSelectionRange(...selection);
  }
  body.scrollTop = scrollTop;
  body.scrollLeft = scrollLeft;
  // A new-event notice must not move the event the user is currently reading.
  if (eventAnchor) {
    const anchor = [...body.querySelectorAll("li[data-event-key]")].find(el => el.dataset.eventKey === anchorKey);
    const panel = $("#detail-event-list", body);
    if (anchor && panel) panel.scrollTop += anchor.getBoundingClientRect().top - anchorTop;
  }
}
document.addEventListener("keydown", event => {
  if (!$("#ov")) {
    if (event.key === "Escape" && state.spaceMenuOpen) {
      event.preventDefault();
      closeSpaceMenu(true);
      return;
    }
    if (event.key === "Escape" && state.mobileNavOpen) {
      event.preventDefault();
      setMobileNavigation(false);
      return;
    }
    if (event.key === "Escape" && state.menuOpen) {
      event.preventDefault();
      closeActionsMenu(true);
      return;
    }
    if (state.mobileNavOpen) {
      if (event.key === "Tab") trapFocus(event, $(".navigation-region"));
      return;
    }
    if (event.key === "/" && !event.ctrlKey && !event.metaKey && !event.altKey &&
        !event.target.closest("input, textarea, select, [contenteditable]")) {
      event.preventDefault(); $("#board-search")?.focus();
    }
    return;
  }
  const lightbox = $("#lightbox");
  if (lightbox?.dataset.previewType === "image" && !event.altKey && !event.ctrlKey && !event.metaKey && ["ArrowLeft", "ArrowRight"].includes(event.key)) {
    event.preventDefault();
    $(event.key === "ArrowLeft" ? "#preview-prev" : "#preview-next", lightbox).click();
    return;
  }
  if (event.key === "Escape") {
    event.preventDefault();
    if ($("#lightbox")) closeImagePreview();
    else closeModal();
    return;
  }
  if (event.key === "Tab") {
    const scope = $("#lightbox") || $('.drawer[aria-modal="true"]');
    if (!scope) return;
    trapFocus(event, scope);
  }
});

function closeImagePreview(restoreFocus = true) {
  const lightbox = $("#lightbox");
  if (!lightbox) return;
  previewCleanup?.();
  previewCleanup = null;
  if (lightbox.open && typeof lightbox.close === "function") lightbox.close();
  lightbox.remove();
  const drawer = $(".drawer");
  if (drawer) { drawer.inert = false; drawer.setAttribute("aria-modal", String(!$("#ov").classList.contains("detail-route"))); }
  syncDialogInert();
  if (restoreFocus) (document.getElementById(previewReturnId) || $("#dialog-close"))?.focus({ preventScroll: true });
  previewReturnId = null;
  scheduleLiveRefresh();
}
function attachmentFilename(name) {
  // Split on Unicode code points so emoji and CJK tails stay intact. Keep the
  // original text in adjacent spans for copying and the full accessible name.
  const chars = Array.from(name), split = chars.length > 20 ? chars.length - 12 : 0;
  return `<span class="attachment-name" title="${esc(name)}">${split ? `<span class="filename-head">${esc(chars.slice(0, split).join(""))}</span><span class="filename-tail">${esc(chars.slice(split).join(""))}</span>` : esc(name)}</span>`;
}
// Extension-first, like server.attachments.preview_media_type; never promote
// an unsupported extension based on uploader-controlled MIME metadata.
function attachmentPreviewType(attachment) {
  const extension = /\.[^.]+$/.exec(attachment.name)?.[0].toLowerCase();
  if (!extension) return /^(image\/(png|jpeg|gif|webp|avif|bmp|x-icon|svg\+xml))$/i.test(attachment.media_type) ? "image" : null;
  if ([".png", ".jpg", ".jpeg", ".gif", ".webp", ".avif", ".bmp", ".ico", ".svg"].includes(extension)) return "image";
  if (extension === ".pdf") return "pdf";
  if ([".html", ".htm"].includes(extension)) return "html";
  if ([".mp3", ".wav", ".ogg", ".oga", ".m4a", ".aac", ".flac", ".opus"].includes(extension)) return "audio";
  if ([".mp4", ".webm", ".ogv", ".mov", ".m4v"].includes(extension)) return "video";
  return [".md", ".markdown", ".json", ".txt", ".log", ".csv", ".tsv", ".xml", ".yaml", ".yml", ".toml", ".ini", ".cfg", ".conf", ".py", ".js", ".mjs", ".cjs", ".ts", ".tsx", ".jsx", ".css", ".scss", ".sh", ".bash", ".zsh", ".sql", ".c", ".h", ".cpp", ".hpp", ".cc", ".cs", ".java", ".go", ".rs", ".rb", ".php", ".swift", ".kt", ".diff", ".patch", ".rst"].includes(extension) ? "text" : null;
}
function attachmentPreviewUrl(url) {
  return `${url}${url.includes("?") ? "&" : "?"}preview=1`;
}
function showAttachmentPreview(attachments, index, attachmentUrl, trigger) {
  closeImagePreview(false);
  previewReturnId = trigger.id;
  const drawer = $(".drawer");
  const host = document.createElement("dialog");
  host.id = "lightbox";
  host.className = "lightbox";
  host.setAttribute("role", "dialog");
  host.setAttribute("aria-modal", "true");
  host.setAttribute("aria-labelledby", "lightbox-title");
  host.innerHTML = `<header class="lightbox-header"><div class="lightbox-heading"><h2 id="lightbox-title"></h2><p id="preview-counter" class="muted" aria-live="polite"></p></div><a id="preview-download" class="btn" download>${icon("download")}下载</a><button id="preview-close" class="btn icon-btn" aria-label="关闭附件预览" title="关闭附件预览（Esc）">${icon("close")}</button></header>
    <div class="lightbox-stage"><div class="lightbox-viewport"><p id="preview-status" role="status">正在加载图片…</p><img id="preview-image" alt="" role="button" tabindex="0" draggable="false" hidden></div>
      <div id="preview-content" class="preview-content" hidden></div>
      <button id="preview-prev" class="btn icon-btn lightbox-nav" aria-label="上一个附件" title="上一个附件"${attachments.length < 2 ? " hidden disabled" : ""}>${icon("chevron")}</button>
      <button id="preview-next" class="btn icon-btn lightbox-nav" aria-label="下一个附件" title="下一个附件"${attachments.length < 2 ? " hidden disabled" : ""}>${icon("chevron")}</button></div>
    <footer class="lightbox-footer"><div id="preview-file-nav" class="preview-file-nav" hidden></div><div class="lightbox-tools" role="group" aria-label="图片缩放"><button id="preview-zoom-out" class="btn icon-btn" aria-label="缩小图片" title="缩小图片">${icon("minus")}</button><button id="preview-reset" class="btn" title="还原缩放与位置">适应窗口</button><button id="preview-zoom-in" class="btn icon-btn" aria-label="放大图片" title="放大图片">${icon("plus")}</button><span id="preview-scale" class="muted" aria-label="缩放比例"></span></div>
      <p class="lightbox-hint muted"><span class="lightbox-mouse-hint">点击图片放大 / 还原 · 滚轮缩放 · 放大后拖动</span><span class="lightbox-touch-hint">点击图片放大 / 还原 · 双指缩放 · 放大后拖动</span></p></footer>`;
  $("#modal").append(host);
  // Native cancellation also reaches the parent when an opaque-origin iframe
  // owns focus; keyboard events inside that frame cannot bubble to this page.
  host.oncancel = event => { event.preventDefault(); closeImagePreview(); };
  host.showModal();
  drawer.inert = true;
  drawer.setAttribute("aria-modal", "false");
  syncDialogInert();
  $("#preview-close").onclick = () => closeImagePreview();
  const viewport = $(".lightbox-viewport", host), image = $("#preview-image", host), status = $("#preview-status", host);
  const stage = $(".lightbox-stage", host), content = $("#preview-content", host), fileNav = $("#preview-file-nav", host);
  const previous = $("#preview-prev", host), nextButton = $("#preview-next", host);
  const previewMessageHandler = event => {
    const frame = $("#preview-frame", content);
    if (host.dataset.previewType === "html" && frame && event.source === frame.contentWindow &&
        event.origin === "null" && event.data?.type === "agenthub:preview-escape") closeImagePreview();
  };
  window.addEventListener("message", previewMessageHandler);
  const zoomIn = $("#preview-zoom-in", host), zoomOut = $("#preview-zoom-out", host), reset = $("#preview-reset", host);
  const pointers = new Map();
  let previewObjectUrl, previewRequest, loadVersion = 0;
  let zoom = 1, fit = 1, x = 0, y = 0, ready = false, suppressClick = false;
  const maxZoom = () => Math.max(8, 1 / fit);
  const clamp = (value, limit) => Math.max(-limit, Math.min(limit, value));
  function draw() {
    x = clamp(x, Math.max(0, (image.naturalWidth * fit * zoom - viewport.clientWidth) / 2));
    y = clamp(y, Math.max(0, (image.naturalHeight * fit * zoom - viewport.clientHeight) / 2));
    image.style.transform = `translate(${x}px, ${y}px) scale(${zoom})`;
    image.setAttribute("aria-label", `${zoom > 1 ? "还原" : "放大"} ${image.alt}`);
    viewport.classList.toggle("is-zoomed", zoom > 1);
    viewport.classList.toggle("is-dragging", zoom > 1 && pointers.size > 0);
    zoomOut.disabled = !ready || zoom <= 1;
    zoomIn.disabled = !ready || zoom >= maxZoom();
    reset.disabled = !ready || zoom === 1;
    $("#preview-scale", host).textContent = ready ? `${Math.round(fit * zoom * 100)}%` : "";
  }
  function fitImage() {
    if (!ready || viewport.clientWidth <= 0 || viewport.clientHeight <= 0 || !image.naturalWidth || !image.naturalHeight) return;
    fit = Math.min(1, viewport.clientWidth / image.naturalWidth, viewport.clientHeight / image.naturalHeight);
    image.style.width = `${image.naturalWidth * fit}px`;
    image.style.height = `${image.naturalHeight * fit}px`;
    zoom = 1; x = y = 0;
    draw();
  }
  // Keep the point beneath the cursor (or pinch midpoint) fixed as scale changes.
  function scaleAt(value, from, to = from) {
    if (!ready) return;
    const bounds = viewport.getBoundingClientRect();
    const center = { x: bounds.left + bounds.width / 2, y: bounds.top + bounds.height / 2 };
    from ||= center; to ||= from;
    const next = Math.max(1, Math.min(maxZoom(), value)), ratio = next / zoom;
    x = to.x - center.x - (from.x - center.x - x) * ratio;
    y = to.y - center.y - (from.y - center.y - y) * ratio;
    zoom = next;
    draw();
  }
  const toggleZoom = () => zoom > 1 ? fitImage() : scaleAt(Math.max(2, 1 / fit));
  zoomIn.onclick = () => scaleAt(zoom * 1.5);
  zoomOut.onclick = () => scaleAt(zoom / 1.5);
  reset.onclick = fitImage;
  image.onkeydown = event => {
    if (["Enter", " "].includes(event.key)) { event.preventDefault(); toggleZoom(); }
  };
  host.onclick = event => {
    if (viewport.contains(event.target) && suppressClick) { suppressClick = false; return; }
    if (event.target === image) toggleZoom();
    else if (event.target === host || event.target === viewport || event.target.classList.contains("lightbox-stage")) closeImagePreview();
  };
  viewport.addEventListener("wheel", event => {
    event.preventDefault();
    const delta = event.deltaY * (event.deltaMode === 1 ? 16 : event.deltaMode === 2 ? viewport.clientHeight : 1);
    scaleAt(zoom * Math.exp(-clamp(delta, 100) * .01), { x: event.clientX, y: event.clientY });
  }, { passive: false });
  // Two captured pointers are enough for pinch + pan; no gesture library needed.
  viewport.onpointerdown = event => {
    if (!ready || event.button !== 0) return;
    if (!pointers.size) suppressClick = false;
    pointers.set(event.pointerId, { x: event.clientX, y: event.clientY, startX: event.clientX, startY: event.clientY });
    event.target.setPointerCapture(event.pointerId);
    if (pointers.size > 1) suppressClick = true;
    draw();
  };
  viewport.onpointermove = event => {
    const previous = pointers.get(event.pointerId);
    if (!previous) return;
    const before = [...pointers.values()].slice(0, 2);
    pointers.set(event.pointerId, { ...previous, x: event.clientX, y: event.clientY });
    if (Math.hypot(event.clientX - previous.startX, event.clientY - previous.startY) > 4) suppressClick = true;
    const after = [...pointers.values()].slice(0, 2);
    if (after.length === 2) {
      const midpoint = points => ({ x: (points[0].x + points[1].x) / 2, y: (points[0].y + points[1].y) / 2 });
      const distance = points => Math.hypot(points[0].x - points[1].x, points[0].y - points[1].y);
      scaleAt(zoom * distance(after) / Math.max(1, distance(before)), midpoint(before), midpoint(after));
    } else if (zoom > 1) {
      x += event.clientX - previous.x; y += event.clientY - previous.y;
      draw();
    }
  };
  const endPointer = event => {
    if (event.type === "pointercancel") suppressClick = true;
    pointers.delete(event.pointerId);
    draw();
  };
  viewport.onpointerup = viewport.onpointercancel = viewport.onlostpointercapture = endPointer;
  function clearContent() {
    loadVersion++;
    previewRequest?.abort();
    content.querySelectorAll("video, audio").forEach(media => { media.pause(); media.removeAttribute("src"); media.load(); });
    content.replaceChildren();
    if (previewObjectUrl) { URL.revokeObjectURL(previewObjectUrl); previewObjectUrl = null; }
  }
  function loadAttachment(next) {
    index = (next + attachments.length) % attachments.length;
    const attachment = attachments[index], url = attachmentUrl(attachment);
    const type = attachmentPreviewType(attachment), isImage = type === "image";
    clearContent();
    const version = loadVersion;
    host.dataset.previewType = type;
    viewport.hidden = !isImage;
    content.hidden = isImage;
    $(".lightbox-tools", host).hidden = !isImage;
    $(".lightbox-hint", host).hidden = !isImage;
    fileNav.hidden = isImage || attachments.length < 2;
    (isImage ? stage : fileNav).append(previous, nextButton);
    // Keep the loading/error announcement visible for every content type.
    (isImage ? viewport : content).prepend(status);
    pointers.clear();
    suppressClick = false;
    ready = false; zoom = 1; x = y = 0;
    image.hidden = true;
    image.alt = attachment.name;
    $("#lightbox-title", host).textContent = attachment.name;
    $("#preview-counter", host).textContent = `${index + 1} / ${attachments.length}`;
    $("#preview-download", host).href = url;
    status.hidden = false;
    status.textContent = isImage ? "正在加载图片…" : "正在加载附件…";
    stage.setAttribute("aria-busy", "true");
    draw();
    if (isImage) { image.src = attachmentPreviewUrl(url); return; }
    image.removeAttribute("src");
    const current = () => host.isConnected && version === loadVersion;
    const loaded = () => { if (!current()) return; status.hidden = true; stage.removeAttribute("aria-busy"); };
    const failed = () => { if (!current()) return; status.hidden = false; status.textContent = "附件暂时无法预览，请下载查看。"; stage.removeAttribute("aria-busy"); };
    if (type === "text") {
      const block = document.createElement("pre");
      block.id = "preview-text";
      block.tabIndex = 0;
      block.setAttribute("aria-label", attachment.name);
      content.append(block);
      previewRequest = new AbortController();
      fetch(attachmentPreviewUrl(url), { signal: previewRequest.signal, credentials: "same-origin" }).then(response => {
        if (!response.ok) throw new Error("preview failed");
        return response.text();
      }).then(text => { if (block.isConnected) { block.textContent = text; loaded(); } }).catch(error => { if (error.name !== "AbortError" && block.isConnected) failed(); });
    } else if (type === "html" || type === "pdf") {
      const frame = document.createElement("iframe");
      frame.id = "preview-frame";
      frame.title = attachment.name;
      frame.tabIndex = 0;
      frame.referrerPolicy = "no-referrer";
      if (type === "html") frame.setAttribute("sandbox", "allow-scripts");
      frame.onload = loaded;
      frame.onerror = failed;
      // CSP sandbox cannot be enforced by a meta element. Navigate HTML to the
      // protected response so both the iframe and header keep an opaque origin.
      if (type === "html") frame.src = attachmentPreviewUrl(url);
      content.append(frame);
      if (type === "html") return;
      // Chromium's PDF plugin can omit session cookies. Fetch with dashboard
      // credentials before opening the built-in reader, then revoke on cleanup.
      previewRequest = new AbortController();
      fetch(attachmentPreviewUrl(url), { credentials: "same-origin", signal: previewRequest.signal }).then(response => {
        if (!response.ok) throw new Error("preview failed");
        return response.arrayBuffer();
      }).then(bytes => {
        if (!current()) return;
        previewObjectUrl = URL.createObjectURL(new Blob([bytes], { type: "application/pdf" }));
        frame.src = previewObjectUrl;
      }).catch(error => { if (error.name !== "AbortError") failed(); });
    } else if (type === "audio" || type === "video") {
      const media = document.createElement(type);
      media.id = "preview-media";
      media.controls = true;
      media.preload = "metadata";
      media.tabIndex = 0;
      media.onloadedmetadata = loaded;
      media.onerror = failed;
      media.src = attachmentPreviewUrl(url);
      content.append(media);
    }
  }
  image.onload = () => {
    if (host.dataset.previewType !== "image") return;
    ready = true;
    image.hidden = false;
    status.hidden = true;
    stage.removeAttribute("aria-busy");
    fitImage();
  };
  image.onerror = () => {
    if (host.dataset.previewType !== "image") return;
    ready = false;
    image.hidden = true;
    stage.removeAttribute("aria-busy");
    status.textContent = "图片暂时无法预览，请下载查看。";
    draw();
  };
  previous.onclick = () => loadAttachment(index - 1);
  nextButton.onclick = () => loadAttachment(index + 1);
  const resizeObserver = new ResizeObserver(fitImage);
  resizeObserver.observe(viewport);
  previewCleanup = () => { clearContent(); resizeObserver.disconnect(); image.onload = image.onerror = null; pointers.clear(); window.removeEventListener("message", previewMessageHandler); };
  loadAttachment(index);
  $("#preview-close").focus({ preventScroll: true });
}

const WORKFLOW_STAGES = { simple: ["execute"], research: ["research"], adviser: ["advice"], dev_review: ["dev", "review"],
  design_first: ["design", "design_review", "develop", "review"] };

function stageChain(task) {
  const stage = task.current_stage || task.stage;
  const planned = task.plan?.stages;
  const stages = planned?.length ? planned.map(s => s.name)
    : WORKFLOW_STAGES[task.workflow_type]?.filter(s => !(task.workflow_type === "design_first" && !task.include_review && s === "review"));
  const current = stages?.indexOf(stage) ?? -1;
  if (current < 0) return `<p class="muted">${esc(task.workflow_type)} / ${esc(stage)} · 阶段信息暂不可用</p>`;
  const path = [...stages, "end"], finalWaiting = task.status === "in_review" && !isDesignGate(task) && !pendingHumanGate(task);
  return `<ol class="stage-chain" style="--nodes:${path.length}" aria-label="工作流阶段">${path.map((name, index) => {
    let tone = "", glyph = "pending", label = name === "end" ? "未结束" : "未开始";
    if (index < current || task.status === "done" || (finalWaiting && index <= current)) {
      tone = "complete"; glyph = "check"; label = "已完成";
    }
    if (index === current && task.status !== "done" && !finalWaiting) {
      tone = "current"; glyph = "dot"; label = "进行中";
      if (task.status === "queued") { glyph = "clock"; label = "排队中"; }
      if (task.status === "draft") { tone = ""; glyph = "pending"; label = "待批准"; }
      if (isDesignGate(task) || pendingHumanGate(task)) { tone += " gate"; glyph = "lock"; label = isDesignGate(task) ? "待批准" : "待验收"; }
      if (task.status === "blocked") { tone += " blocked"; glyph = "alert"; label = "待答复"; }
      if (task.status === "failed") { tone += " failed"; glyph = "close"; label = "失败"; }
      if (task.status === "cancelled") { tone = "cancelled"; glyph = "close"; label = "已取消"; }
    }
    if (name === "end" && finalWaiting) { tone = "current gate"; glyph = "clock"; label = "待验收"; }
    if (name === "end" && task.status === "cancelled") { tone = "cancelled"; glyph = "close"; label = "已取消"; }
    if (task.status === "cancelled" && index > current && name !== "end") label = "未执行";
    const isCurrent = tone.includes("current") || (index === current && task.status === "cancelled") || (name === "end" && task.status === "done");
    const title = planned?.find(s => s.name === name)?.label || { design: "设计", design_review: "评审", end: "结束" }[name] || STAGE[name] || name;
    return `<li class="stage-node ${tone}" data-stage="${esc(name)}"${isCurrent ? ' aria-current="step"' : ""}><span class="stage-symbol">${icon(glyph)}</span><span class="stage-name">${esc(title)}</span><span class="stage-state">${label}</span></li>`;
  }).join("")}</ol>`;
}
const orderedEvents = events => [...events].sort((a, b) =>
  Number(b.id || 0) - Number(a.id || 0) ||
  (Date.parse(b.created_at) || 0) - (Date.parse(a.created_at) || 0));
const eventKey = e => String(e.id ?? JSON.stringify([e.created_at, e.actor, e.event_type, e.content]));
const mergeEvents = (...pages) => {
  const byKey = new Map();
  pages.flat().forEach(event => byKey.set(eventKey(event), event));
  return orderedEvents([...byKey.values()]);
};
function detailView(taskId) {
  if (currentDetailView?.taskId !== taskId) {
    currentDetailView = {
      taskId, positions: {}, attachments: 6, draft: "", eventScroll: 0,
      activeTab: "overview", eventSnapshot: null, eventsTotal: 0, eventsHasMore: false, eventsNextCursor: null,
      eventsLoading: false, eventsError: "", eventsRetryAt: 0, latestEvents: [],
    };
  }
  const view = currentDetailView;
  if ($("#clarification-answer")) view.draft = $("#clarification-answer").value;
  return view;
}
function eventRows(events, latest = true) {
  return events.map((e, index) => `<li data-event-key="${esc(eventKey(e))}" class="${e.event_type === "progress" ? "is-progress" : ""}"><time datetime="${esc(e.created_at)}">${esc(formatTime(e.created_at))}</time><div class="event-label"><strong>${esc(EVENT[e.event_type] || "任务更新")}</strong>${latest && index === 0 ? '<span class="event-latest">最新</span>' : ""}<span class="muted"> ${esc(e.actor === "admin" ? "管理员" : e.actor === "system" ? "系统" : e.actor)}</span></div><div class="markdown">${md(e.content)}</div></li>`).join("");
}
async function showDetail(id, { background = false } = {}) {
  // A user initiated detail navigation supersedes a queued live refresh. This
  // keeps an older event response from replacing a newly selected panel.
  if (!background) live.pendingDetail = null;
  if ($(".drawer")?.dataset.taskId !== id) {
    currentDetailView = null;
    const task = state.tasks.find(t => t.id === id);
    modal(task?.title || "任务详情", '<div class="detail-loading" role="status"><p>正在加载任务详情…</p><div class="skeleton-line"></div><div class="skeleton-line"></div><div class="skeleton-block"></div></div>', id, { blocking: false });
    $(".drawer").dataset.taskId = id;
    $(".drawer-body").setAttribute("aria-busy", "true");
  }
  const request = ++detailRequest;
  let d;
  try { d = await api(withSpace(`/api/ui/tasks/${encodeURIComponent(id)}`)); }
  catch (error) {
    if (request === detailRequest && $(".detail-loading")) {
      $(".drawer-body").removeAttribute("aria-busy");
      $(".detail-loading").innerHTML = `<p role="alert">${esc(error.message)}</p><button id="detail-retry" class="btn">重试加载</button>`;
      $("#detail-retry").onclick = guard(() => showDetail(id));
    }
    throw error;
  }
  if (request !== detailRequest || !state.authenticated) return;
  if (background && liveRefreshBlocked()) { live.pendingDetail = id; return; }
  const t = d.task, artifacts = t.artifacts || {}, view = detailView(id);
  t.eligibility = d.eligibility || t.eligibility || null;
  const attachments = d.attachments || [];
  let events = orderedEvents(d.events || []);
  const eventsTotal = Number(d.events_total ?? d.events_window?.total ?? events.length);
  const eventsHasMore = Boolean(d.has_more ?? d.events_window?.has_more ?? d.events_window?.has_older);
  const eventsNextCursor = d.next_cursor ?? d.events_window?.next_cursor ??
    (eventsHasMore && events.length ? events[events.length - 1].id : null);
  // A busy task can add more than a page between polls. Catch up to the known
  // head before merging, while leaving the independent older-page cursor alone.
  const knownHead = view.latestEvents[0]?.id;
  let headCursor = eventsNextCursor;
  while (knownHead && headCursor != null && events[events.length - 1]?.id > knownHead) {
    const page = await api(withSpace(`/api/ui/tasks/${encodeURIComponent(id)}?events_limit=100&events_before_id=${encodeURIComponent(headCursor)}`));
    if (request !== detailRequest || !state.authenticated || currentDetailView !== view) return;
    events = mergeEvents(events, page.events || []);
    const next = page.next_cursor;
    if (!page.has_more || next == null || next >= headCursor) break;
    headCursor = next;
  }
  const body = $(".drawer-body");
  if (background && liveRefreshBlocked()) { live.pendingDetail = id; return; }
  const readingEvents = Number(view.eventScroll || 0) > 0;
  if (view.eventSnapshot === null) {
    view.eventSnapshot = events;
    view.eventsHasMore = eventsHasMore;
    view.eventsNextCursor = eventsNextCursor;
  }
  view.latestEvents = mergeEvents(view.latestEvents, events);
  if (!readingEvents) view.eventSnapshot = mergeEvents(view.eventSnapshot, view.latestEvents);
  view.eventsTotal = Math.max(view.eventsTotal, eventsTotal);
  const prUrl = t.pr_state === "not_required" ? null : safeUrl(t.pr_url || artifacts.pr_url), designGate = isDesignGate(t), humanGate = pendingHumanGate(t);
  const mergeJob = (d.merge_jobs || []).find(job => job.id === t.merge_job_id);
  const canRetryMerge = t.status === "in_review" && !humanGate && mergeJob && ["failed", "conflict"].includes(mergeJob.status);
  const action = (key, label, symbol, style = "") => `<button id="a-${key}" class="btn ${style}"${key === "cancel" ? ' title="取消当前任务" aria-description="进入取消任务确认表单"' : ""}>${icon(symbol)}${label}</button>`;
  const actions = [];
  const devRef = (t.session_refs || {})[t.workflow_type === "design_first" ? "develop" : "dev"] || {};
  const canRetryReview = ["dev_review", "design_first"].includes(t.workflow_type) && t.current_stage === "review"
    && ["failed", "blocked"].includes(t.status)
    && (devRef.branch_name || devRef.commit_sha || artifacts.branch_name || artifacts.commit_sha);
  if (t.status === "draft") actions.push(action("approve", "批准执行", "check", "btn-primary"));
  if (t.status === "blocked") actions.push(action("clarify", "答复问题", "plus", canRetryReview ? "" : "btn-primary"));
  if (!designGate && humanGate) actions.push(action("reject-gate", "退回修改", "refresh"), action("approve-gate", "通过验收", "check", "btn-primary"));
  if (!designGate && !humanGate && t.status === "in_review") actions.push(action("rework", "打回重做", "refresh"), action("done", "确认完成", "check", "btn-primary"));
  if (t.status === "failed") actions.push(action("rework", "重新执行", "refresh", canRetryReview ? "" : "btn-primary"));
  if (canRetryReview) actions.push(action("retry-review", "仅重试审查", "refresh", "btn-primary"));
  const menuCancel = designGate || t.status === "in_review";
  if (!menuCancel && !["done", "failed", "cancelled"].includes(t.status)) actions.unshift(action("cancel", "取消任务", "close"));
  if (t.status === "running") actions.push(action("refresh", "刷新进度", "refresh"));
  const pAge = ageSeconds(t.last_progress_at), sAge = ageSeconds(t.started_at);
  const isStale = t.status === "running" && ((pAge !== null && pAge > 180) || (pAge === null && sAge !== null && sAge > 120));
  const progressText = t.last_progress_at
    ? `${formatTime(t.last_progress_at)}（${relativeTime(t.last_progress_at)}）${t.last_progress_message ? " · " + t.last_progress_message : ""}` : "暂无进度记录";
  const related = (title, tasks = []) => `<section class="detail-section"><h3>${title} · ${tasks.length}</h3>${tasks.length ? tasks.map(p => `<div class="related"><a href="#" data-open="${esc(p.id)}">${esc(p.id)} ${esc(p.title)}</a>${p.status ? ` ${statusBadge(p.status)}` : ""}</div>`).join("") : `<p class="muted">暂无${title}</p>`}</section>`;
  const refs = `<div class="artifacts">${t.repo ? `<div class="artifact"><span>仓库</span><code>${esc(t.repo)}</code></div>` : ""}${artifacts.branch_name ? `<div class="artifact"><span>分支</span><code>${esc(artifacts.branch_name)}</code></div>` : ""}${prUrl ? `<div class="artifact"><span>交付</span><a href="${esc(prUrl)}" target="_blank" rel="noopener noreferrer">查看合并请求</a></div>` : ""}</div>`;
  const meta = `<dl class="detail-meta"><div><dt>所属空间</dt><dd><span class="detail-space-owned"><span class="workspace-avatar">${esc(spaceForRepo(t.repo).mark)}</span>${esc(spaceForRepo(t.repo).name)}</span></dd></div>
    ${t.created_by ? `<div><dt>创建来源</dt><dd>${esc(({ dot: "Dot", muse: "Muse", admin: "管理员" })[t.created_by] || t.created_by)}</dd></div>` : ""}
    <div><dt>工作流 / 当前阶段</dt><dd>${esc(WORKFLOW[t.workflow_type] || t.workflow_type)} / ${esc(STAGE[t.current_stage || t.stage] || t.current_stage || t.stage)}</dd></div>
    ${t.workflow_type === "design_first" ? `<div><dt>开发后独立审查</dt><dd>${t.include_review ? "已开启" : "未开启"}</dd></div>` : ""}
    <div><dt>执行端 / 当前或上次 worker</dt><dd>${esc(designGate || humanGate ? "人工审批" : t.stage_executor || "尚未分配")} / ${esc(taskWorkerState(t))}</dd></div><div><dt>优先级 / 审查轮次</dt><dd>${esc(PRIORITY[t.priority] || t.priority)} · 审查 ${esc(t.review_round ?? 0)}/${esc(t.max_review_rounds ?? 0)} 轮</dd></div>
    ${t.pr_state && t.pr_state !== "none" ? `<div><dt>合并请求</dt><dd>${prUrl ? `<a href="${esc(prUrl)}" target="_blank" rel="noopener noreferrer">PR #${esc(t.pr_number || "")} · ${esc(PR_STATE[t.pr_state] || t.pr_state)}</a>` : esc(PR_STATE[t.pr_state] || t.pr_state)}</dd></div>` : ""}
    ${t.merge_status && t.merge_status !== "none" ? `<div class="detail-merge"><dt>合并状态</dt><dd>${esc(MERGE_STATE[t.merge_status] || t.merge_status)}${mergeJob?.error ? `<p class="form-error">${esc(mergeJob.error)}</p>` : ""}${mergeJob?.precheck?.conflict_files?.length ? `<p>${mergeJob.precheck.conflict_files.map(esc).join("<br>")}</p>` : ""}${canRetryMerge ? '<button id="a-retry-merge" class="btn" type="button">重试合并</button>' : ""}</dd></div>` : ""}
    <div><dt>创建时间</dt><dd><time datetime="${esc(t.created_at)}">${esc(formatTime(t.created_at))}</time></dd></div>
    <div><dt>更新时间</dt><dd><time datetime="${esc(t.updated_at)}">${esc(formatTime(t.updated_at))}</time></dd></div>
    <div class="detail-progress"><dt>最后进展</dt><dd class="${isStale ? "stale-progress" : ""}">${esc(progressText)}</dd></div></dl>`;
  const question = t.status === "blocked" && t.blocking_question;
  const clarifications = mergeEvents(view.eventSnapshot, view.latestEvents).filter(e => ["clarification_requested", "clarification_answered"].includes(e.event_type));
  const previewable = attachments.filter(a => attachmentPreviewType(a));
  const attachmentUrl = attachment => withSpace(`/api/ui/tasks/${encodeURIComponent(id)}/attachments/${encodeURIComponent(attachment.id)}`);
  const eventHost = () => $("#detail-event-list");
  const renderTimeline = () => {
    const host = eventHost();
    if (!host) return;
    const top = Number(view.eventScroll || 0);
    const anchor = [...host.querySelectorAll(".timeline > li")].find(row => row.getBoundingClientRect().bottom > host.getBoundingClientRect().top);
    const anchorKey = anchor?.dataset.eventKey, anchorTop = anchor?.getBoundingClientRect().top;
    const snapshot = view.eventSnapshot || [], known = new Set(snapshot.map(eventKey));
    const pending = (view.latestEvents || []).filter(event => !known.has(eventKey(event))).length;
    if (!$(".timeline", host)) host.innerHTML = '<div class="events-updates"></div><ol class="timeline"></ol><p class="events-empty muted">暂无事件记录。</p><p id="events-status" class="events-status muted" role="status"></p><button type="button" id="events-retry" class="btn" hidden>重试加载</button>';
    const list = $(".timeline", host), rows = [...list.children];
    if (rows.length <= snapshot.length && rows.every((row, index) => row.dataset.eventKey === eventKey(snapshot[index]))) {
      list.insertAdjacentHTML("beforeend", eventRows(snapshot.slice(rows.length), rows.length === 0));
    } else list.innerHTML = eventRows(snapshot);
    $(".events-updates", host).innerHTML = pending ? `<button type="button" id="events-new" class="btn events-new">有 ${pending} 条新事件 · 查看最新</button>` : "";
    $(".events-empty", host).hidden = snapshot.length > 0;
    $("#events-status", host).textContent = view.eventsLoading ? "正在加载更早事件…" : view.eventsError || `已加载 ${snapshot.length} / ${view.eventsTotal} 条事件${view.eventsHasMore ? " · 向下滚动加载更早事件" : " · 已到最早记录"}`;
    host.setAttribute("aria-busy", String(view.eventsLoading));
    $("#events-retry", host).hidden = !view.eventsError;
    $("#events-retry", host).onclick = () => void loadOlderEvents(true);
    $("#events-new", host)?.addEventListener("click", () => { view.eventSnapshot = mergeEvents(view.eventSnapshot, view.latestEvents); view.eventScroll = 0; renderTimeline(); host.scrollTop = 0; view.eventScroll = 0; host.focus({ preventScroll: true }); });
    host.scrollTop = top;
    if (anchorKey) {
      const next = [...list.children].find(row => row.dataset.eventKey === anchorKey);
      if (next) host.scrollTop += next.getBoundingClientRect().top - anchorTop;
    }
    view.eventScroll = host.scrollTop;
    host.onscroll = () => { view.eventScroll = host.scrollTop; if (host.scrollTop + host.clientHeight >= host.scrollHeight - 120) void loadOlderEvents(); };
  };
  const loadOlderEvents = async (retry = false) => {
    if ((view.eventsError && !retry) || view.eventsLoading || !view.eventsHasMore || view.eventsNextCursor == null) return;
    view.eventsLoading = true; view.eventsError = ""; renderTimeline();
    const cursor = view.eventsNextCursor;
    const isCurrent = () => state.authenticated && currentDetailView === view && $(".drawer")?.dataset.taskId === id;
    try {
      const page = await api(withSpace(`/api/ui/tasks/${encodeURIComponent(id)}?events_limit=100&events_before_id=${encodeURIComponent(cursor)}`));
      if (!isCurrent()) return;
      view.eventSnapshot = mergeEvents(view.eventSnapshot, page.events || []);
      view.latestEvents = mergeEvents(view.latestEvents, page.events || []);
      view.eventsTotal = Math.max(view.eventsTotal, Number(page.events_total ?? view.eventsTotal));
      view.eventsNextCursor = page.next_cursor ?? null;
      view.eventsHasMore = Boolean(page.has_more) && view.eventsNextCursor != null && view.eventsNextCursor < cursor;
    } catch {
      if (isCurrent()) view.eventsError = "加载更早事件失败，请稍后重试。";
    } finally {
      view.eventsLoading = false;
      if (isCurrent()) view.renderTimeline?.();
    }
  };
  view.renderTimeline = renderTimeline;
  const tab = (id, label, count = null) => `<button class="detail-tab" id="detail-tab-${id}" type="button" role="tab" data-detail-tab="${id}" aria-selected="${view.activeTab === id}" aria-controls="detail-panel-${id}" tabindex="${view.activeTab === id ? 0 : -1}">${label}${count === null ? "" : `<span>${count}</span>`}</button>`;
  const detailTabs = `<nav class="detail-tabs" role="tablist" aria-label="任务详情内容">${tab("overview", "概览")}${tab("stages", "阶段与结果")}${tab("attachments", "附件", attachments.length)}${tab("related", "关联与子任务", (d.children || []).length + (d.proposals || []).length)}${tab("activity", "活动记录", view.eventsTotal)}</nav>`;
  const claimReason = t.status === "queued" ? claimReasonDetail(t.eligibility) : "";
  const claimReasonPanel = claimReason ? `<aside class="detail-claim-reason" aria-label="接单原因"><strong>接单原因</strong><span>${esc(claimReason)}</span><small>原因来自当前执行节点、权限和并发快照。</small></aside>` : "";
  const workflow = `<section class="detail-workflow"><div class="detail-workflow-heading"><h3>阶段进度</h3><span class="muted">${esc(WORKFLOW[t.workflow_type] || t.workflow_type)}</span></div>${stageChain(t)}${claimReasonPanel}<p class="workflow-note">${designGate ? "请先查看设计结果与附件；批准后才会进入开发。" : humanGate ? "当前阶段等待人工验收，请查看阶段结果与附件后作出决定。" : question ? "当前阶段等待答复，请在澄清区补充说明。" : t.status === "failed" ? "当前阶段执行失败，可查看结果与事件了解详情。" : ""}${t.workflow_type === "design_first" ? (t.include_review ? "已开启开发后独立审查。" : "未开启开发后独立审查。") : ""}</p></section>`;
  const content = `<div class="detail-page-grid"><div class="detail-primary">${detailTabs}
      <section id="detail-panel-overview" class="detail-tab-panel" role="tabpanel" aria-labelledby="detail-tab-overview" tabindex="0"${view.activeTab === "overview" ? "" : " hidden"}><section id="detail-description" class="detail-description"><h3>任务说明</h3><div class="markdown">${md(t.description)}</div><div id="detail-criteria"><h4>验收标准</h4><div class="markdown">${md(t.acceptance_criteria)}</div></div></section></section>
      <section id="detail-panel-stages" class="detail-tab-panel" role="tabpanel" aria-labelledby="detail-tab-stages" tabindex="0"${view.activeTab === "stages" ? "" : " hidden"}>${workflow}<section id="detail-result" class="detail-section"><header class="detail-section-heading"><div><h3>阶段结果</h3><p class="muted">完整报告与交付引用</p></div><span class="tab-count">${t.result_summary ? "已提交" : "等待提交"}</span></header><div class="markdown detail-result">${t.result_summary ? md(t.result_summary) : '<p class="muted">执行器提交结果后会显示在这里。</p>'}</div>${refs}</section></section>
      <section id="detail-panel-attachments" class="detail-tab-panel" role="tabpanel" aria-labelledby="detail-tab-attachments" tabindex="0"${view.activeTab === "attachments" ? "" : " hidden"}><section id="detail-attachments" class="detail-section"><header class="detail-section-heading"><div><h3>附件</h3><p class="muted">支持的类型可在线预览；每个附件都可以单独下载。</p></div><span class="tab-count">${attachments.length}</span></header>${attachments.length ? '<ul class="attachment-list"></ul><button id="attachments-more" class="btn" type="button"></button>' : '<p class="muted">暂无附件。</p>'}</section></section>
      <section id="detail-panel-related" class="detail-tab-panel" role="tabpanel" aria-labelledby="detail-tab-related" tabindex="0"${view.activeTab === "related" ? "" : " hidden"}><section id="detail-clarifications" class="detail-section"><header class="detail-section-heading"><div><h3>澄清问答</h3><p class="muted">${question ? "等待你的答复" : "问题与答复记录"}</p></div><span class="tab-count">${clarifications.length}</span></header>${question ? `<aside class="question"><h4>待答复的问题</h4><div class="markdown">${md(question)}</div><form id="clarification-form" class="form-stack"><label class="field" for="clarification-answer">你的答复<textarea id="clarification-answer" rows="4" required placeholder="填写决定或补充说明…"></textarea></label><div><button class="btn btn-primary" id="clarification-submit" type="submit">提交答复</button></div></form></aside>` : ""}${clarifications.length ? `<ol class="timeline clarification-history">${eventRows(clarifications)}</ol>` : !question ? '<p class="muted">暂无澄清记录。</p>' : ""}</section><section id="detail-related" class="detail-section">${related("子任务", d.children)}${related("后续提议", d.proposals)}</section></section>
      <section id="detail-panel-activity" class="detail-tab-panel" role="tabpanel" aria-labelledby="detail-tab-activity" tabindex="0"${view.activeTab === "activity" ? "" : " hidden"}><section id="detail-events" class="detail-event-panel"><header class="detail-section-heading"><div><h3>事件时间线</h3><p class="muted">最新在上 · 共 ${view.eventsTotal} 条</p></div><button id="events-refresh" class="btn icon-btn" aria-label="刷新事件">${icon("refresh")}</button></header><div id="detail-event-list" class="detail-event-list" tabindex="0" role="region" aria-label="事件时间线，可滚动加载更早事件"></div></section></section>
    </div><aside class="detail-sidebar"><section class="detail-properties"><h3>任务属性</h3>${meta}</section></aside></div>`;
  const act = async (path, body) => {
    const actionRequest = detailRequest;
    $(".drawer")?.querySelectorAll(".detail-actions button, #a-retry-merge").forEach(el => { el.disabled = true; });
    try {
      await api(withSpace(`/api/ui/tasks/${encodeURIComponent(id)}/${path}`), { method: "POST", body });
      if (actionRequest !== detailRequest || !state.authenticated) { if (state.authenticated) await load(); return; }
      closeModal(false); await load(); focusTask(id); await showDetail(id); notify("任务已更新。");
    } finally { $(".drawer")?.querySelectorAll(".detail-actions button, #a-retry-merge").forEach(el => { el.disabled = false; }); }
  };
  const footer = `<footer class="detail-footer"${designGate ? ' id="detail-design"' : ""}><p class="detail-footer-context${isStale ? " stale-progress" : ""}">${esc(designGate ? "用户批准后才会进入开发" : question ? "当前阶段等待你的答复" : t.last_progress_message || "最近进展 · " + (t.last_progress_at ? formatTime(t.last_progress_at) : "暂无记录"))}</p><div class="detail-actions" aria-label="任务操作">${designGate ? `<span class="design-approval-label">设计审批</span>${action("design-rework", "打回设计", "refresh")}${action("approve-design", "批准设计并开发", "check", "btn-primary")}` : actions.join("")}</div></footer>`;
  const header = `<div class="detail-status" aria-label="当前任务状态"><span class="drawer-kicker">${esc(t.id)}</span>${statusBadge(t.status, taskStatusLabel(t))}<span>${esc(WORKFLOW[t.workflow_type] || t.workflow_type)}</span><span class="detail-priority">${esc(t.priority)} ${esc(PRIORITY[t.priority] || "")}</span></div>`;
  const more = menuCancel ? `<details class="detail-more"><summary id="detail-more-toggle" class="btn icon-btn" aria-label="更多任务操作">${icon("more")}</summary><div class="detail-more-menu">${action("cancel", "取消任务", "close", "btn-danger")}</div></details>` : "";
  const hydrate = () => {
    const tabs = [...body.querySelectorAll("[data-detail-tab]")];
    const selectDetailTab = (name, moveFocus = false) => {
      view.activeTab = name;
      tabs.forEach(button => {
        const selected = button.dataset.detailTab === name;
        button.setAttribute("aria-selected", String(selected));
        button.tabIndex = selected ? 0 : -1;
        $(`#detail-panel-${button.dataset.detailTab}`, body).hidden = !selected;
      });
      if (moveFocus) {
        const selected = $(`[data-detail-tab="${name}"]`, body);
        selected?.focus({ preventScroll: true });
        selected?.scrollIntoView({ block: "nearest", inline: "nearest" });
      }
    };
    tabs.forEach((button, index) => {
      button.onclick = () => selectDetailTab(button.dataset.detailTab);
      button.onkeydown = event => {
        if (event.ctrlKey || event.metaKey || event.altKey) return;
        if (!["ArrowLeft", "ArrowRight", "Home", "End"].includes(event.key)) return;
        event.preventDefault();
        const nextIndex = event.key === "Home" ? 0 : event.key === "End" ? tabs.length - 1 : (index + (event.key === "ArrowRight" ? 1 : tabs.length - 1)) % tabs.length;
        selectDetailTab(tabs[nextIndex].dataset.detailTab, true);
      };
    });
    selectDetailTab(view.activeTab);
    const list = $(".attachment-list");
    if (list) {
      view.expandedFilenames ||= new Set();
      const shown = attachments.slice(0, view.attachments);
      list.innerHTML = shown.map(attachment => {
        const nodeEvidence = attachment.node_key
          ? ` · 节点证据 · ${esc(attachment.node_key)} · ${esc((attachment.attempt_id || "").slice(0, 8))}`
          : "";
        const metadata = `${esc(attachment.size_bytes)} 字节 · ${esc(attachment.media_type)}${nodeEvidence}`;
        const url = attachmentUrl(attachment), info = `<span class="attachment-info">${attachmentFilename(attachment.name)}<span class="muted attachment-meta" title="${metadata}">${metadata}</span></span>`;
        const filename = `<details class="attachment-filename" data-attachment-id="${esc(attachment.id)}"${view.expandedFilenames.has(attachment.id) ? " open" : ""}><summary id="filename-${esc(attachment.id)}">完整名称</summary><div class="attachment-filename-content"><span class="attachment-full-name">${esc(attachment.name)}</span><button id="copy-filename-${esc(attachment.id)}" type="button" class="btn copy-filename" data-attachment-id="${esc(attachment.id)}" aria-label="复制名称 ${esc(attachment.name)}">复制名称</button><span class="filename-copy-status" role="status"></span></div></details>`;
        const type = attachmentPreviewType(attachment);
        if (!type) return `<li><div class="attachment-main"><a class="attachment-link" download href="${esc(url)}"><span class="attachment-type-icon" aria-hidden="true">${icon("file")}</span>${info}<span class="attachment-download">${icon("download")}下载</span></a></div>${filename}</li>`;
        const thumbnailUrl = attachmentPreviewUrl(url);
        const thumbnail = type === "image" ? `<img src="${esc(thumbnailUrl)}" loading="lazy" decoding="async" width="110" height="75" alt="">` : `<span class="attachment-type-icon" aria-hidden="true">${icon(type === "pdf" ? "file" : type === "audio" || type === "video" ? "review" : "file")}</span>`;
        return `<li class="${type === "image" ? "attachment-image" : "attachment-previewable"}"><div class="attachment-main"><button type="button" id="preview-${esc(attachment.id)}" class="attachment-preview" aria-label="预览 ${esc(attachment.name)}">${thumbnail}${info}<span class="attachment-download">预览</span></button><a class="attachment-save" download href="${esc(url)}" aria-label="下载 ${esc(attachment.name)}">${icon("download")}</a></div>${filename}</li>`;
      }).join("");
      shown.forEach(attachment => {
        const button = document.getElementById(`preview-${attachment.id}`);
        if (button) {
          button.onclick = () => showAttachmentPreview(previewable, previewable.findIndex(item => item.id === attachment.id), attachmentUrl, button);
          $("img", button)?.addEventListener("error", event => { const fallback = document.createElement("span"); fallback.className = "thumbnail-error"; fallback.textContent = "无法加载"; event.target.replaceWith(fallback); });
        }
      });
      list.querySelectorAll(".attachment-filename").forEach(details => {
        details.ontoggle = () => {
          if (details.open) view.expandedFilenames.add(details.dataset.attachmentId);
          else view.expandedFilenames.delete(details.dataset.attachmentId);
        };
      });
      list.querySelectorAll(".copy-filename").forEach(button => {
        button.onclick = async () => {
          const name = shown.find(attachment => attachment.id === button.dataset.attachmentId)?.name;
          const status = $(".filename-copy-status", button.parentElement);
          try {
            await navigator.clipboard.writeText(name);
            status.textContent = "已复制";
          } catch { status.textContent = "未能复制，请选中上方完整名称复制。"; }
        };
      });
      const moreButton = $("#attachments-more");
      if (moreButton) {
        moreButton.hidden = view.attachments >= attachments.length;
        moreButton.textContent = `显示更多附件（剩余 ${Math.max(0, attachments.length - view.attachments)}）`;
        moreButton.onclick = () => { const top = body.scrollTop; view.attachments += 6; hydrate(); body.scrollTop = top; };
      }
    }
    renderTimeline();
    if ($("#events-refresh")) $("#events-refresh").onclick = guard(() => showDetail(id));
    const input = $("#clarification-answer");
    if (input) { input.value = view.draft; input.oninput = () => { view.draft = input.value; input.setCustomValidity(""); }; }
    if ($("#clarification-form")) $("#clarification-form").onsubmit = guard(async event => {
      event.preventDefault(); const input = $("#clarification-answer"), answer = input.value.trim();
      if (!answer) { input.setCustomValidity("请填写答复。"); input.reportValidity(); return; }
      $("#clarification-submit").disabled = true;
      try { await act("clarify", { answer }); } finally { if ($("#clarification-submit")) $("#clarification-submit").disabled = false; }
    });
    body.querySelectorAll("[data-open]").forEach(el => el.onclick = guard(event => { event.preventDefault(); return showDetail(el.dataset.open); }));
  };
  renderTaskDetail(t.title, content, t.id, hydrate, footer, header, more);
  const on = (key, fn) => { const el = $(`#a-${key}`); if (el) el.onclick = guard(fn); };
  on("clarify", () => {
    view.activeTab = "related";
    hydrate();
    $("#clarification-answer")?.focus();
  });
  on("approve", () => act("approve", {}));
  on("approve-design", () => act("approve-design", {}));
  on("approve-gate", () => act("approve-gate", {}));
  on("reject-gate", () => showFeedback("退回修改", "写明当前阶段需要修改的内容。", "提交反馈", "feedback", act, "reject-gate", id, t.title));
  on("retry-merge", () => act("retry-merge", { job_id: mergeJob.id }));
  on("design-rework", () => showFeedback("打回设计", "写明设计稿需要修改的内容。修改后将再次等待设计审批。", "提交设计反馈", "feedback", act, "design-rework", id, t.title));
  on("done", () => act("complete", { note: "" }));
  on("rework", () => showFeedback("打回重做", "写明需要修改的内容与预期结果。", "提交反馈", "feedback", act, "rework", id, t.title));
  on("retry-review", () => act("retry-review", {}));
  on("cancel", () => showFeedback("取消任务", "确认取消此任务？可填写原因，便于后续追溯。", "确认取消", "reason", act, "cancel", id, t.title));
  on("refresh", () => showDetail(id));
  if (t.status === "running" && !live.connected && !document.hidden) {
    const activeReq = detailRequest;
    detailTimer = setTimeout(() => {
      if (state.dialogOpen && detailRequest === activeReq && !liveRefreshBlocked()) guard(showDetail)(id, { background: true });
    }, 5000);
  }
}
function showWorkerDeregister(workerId) {
  modal("注销 Worker", `<form id="worker-deregister-form" class="form-stack">
    <p>确认注销 <strong>${esc(workerId)}</strong>？</p>
    <p class="muted">注销仅用于已下线的 worker。注销会删除注册记录并保留任务历史；仍在线的 worker 会在下一次心跳时重新出现。</p>
    <p class="muted">若仍有运行中的任务，系统会拒绝注销。请先停止该 worker 并等待任务结束。</p>
    <p id="worker-deregister-error" class="form-error" role="alert" hidden></p>
    <div class="form-footer"><button type="button" class="btn" id="worker-deregister-cancel">取消</button><button type="submit" class="btn btn-danger" id="worker-deregister-go">确认注销</button></div>
    </form>`, workerId);
  $("#worker-deregister-cancel").onclick = () => closeModal();
  $("#worker-deregister-form").onsubmit = guard(async event => {
    event.preventDefault();
    const button = $("#worker-deregister-go"), error = $("#worker-deregister-error");
    if (button.disabled) return;
    button.disabled = true; button.textContent = "正在注销…"; error.hidden = true;
    try {
      await api(withSpace(`/api/ui/workers/${encodeURIComponent(workerId)}`), { method: "DELETE", errorMessages: {
        409: "该 Worker 仍有运行中的任务，无法注销。请等待任务结束后重试。",
        404: "该 Worker 已不存在，请取消并刷新列表。",
      } });
      state.workers = state.workers.filter(worker => worker.id !== workerId);
      closeModal(false);
      renderBoard();
      $("#board-title")?.focus({ preventScroll: true });
      notify("Worker 已注销。");
      live.pendingSnapshot = true;
      scheduleLiveRefresh();
    } catch (failure) {
      error.textContent = failure.message; error.hidden = false;
    } finally {
      button.disabled = false; button.textContent = "确认注销";
    }
  });
  $("#worker-deregister-cancel").focus();
}
function showFeedback(title, hint, label, key, act, path, taskId, taskTitle, question) {
  modal(title, `<form id="feedback-form" class="form-stack"><div><p>${esc(taskTitle)}</p><p class="muted">${hint}</p></div>${question ? `<aside class="question"><h3>待答复的问题</h3><div class="markdown">${md(question)}</div></aside>` : ""}<label class="field" for="feedback-text">${key === "reason" ? "取消原因（选填）" : "补充说明"}<textarea id="feedback-text" rows="6" ${key !== "reason" ? "required" : ""}></textarea></label>
    <div class="form-footer"><button type="button" class="btn" id="feedback-back">返回任务</button><button type="submit" class="btn ${key === "reason" ? "btn-danger" : "btn-primary"}" id="feedback-go">${label}</button></div></form>`, taskId);
  $("#feedback-back").onclick = guard(() => showDetail(taskId));
  $("#feedback-form").onsubmit = guard(async event => {
    event.preventDefault();
    const text = $("#feedback-text").value.trim();
    if (!text && key !== "reason") { $("#feedback-text").setCustomValidity("请填写补充说明。"); $("#feedback-text").reportValidity(); return; }
    $("#feedback-go").disabled = true;
    try { await act(path, { [key]: text }); } finally { if ($("#feedback-go")) $("#feedback-go").disabled = false; }
  });
  $("#feedback-text").oninput = () => $("#feedback-text").setCustomValidity("");
  $("#feedback-text").focus();
}
function showCreate() {
  const space = selectedSpace();
  const repoValue = space.id === "inbox" ? "" : space.source;
  modal("新建任务", `<form id="create-form" class="form-stack">
    <label class="field" for="c-title">任务标题<input id="c-title" placeholder="这项任务需要完成什么？" required maxlength="500"></label>
    <label class="field" for="c-desc">描述<textarea id="c-desc" rows="5" placeholder="补充背景、范围与实现要求"></textarea><span class="field-hint">支持标题、列表、链接与代码等 Markdown 格式。</span></label>
    <label class="field" for="c-ac">验收标准<textarea id="c-ac" rows="3" placeholder="列出可验证的完成条件"></textarea></label>
    <div class="form-grid"><label class="field" for="c-wf">工作流<select id="c-wf" aria-describedby="workflow-hint"><option value="simple">直接执行</option><option value="research">调研</option><option value="adviser">只读咨询（Dot）</option><option value="dev_review">开发与审查</option><option value="design_first">设计先行</option></select><span id="workflow-hint" class="field-hint">直接执行适合明确任务；调研用于收集信息；开发与审查包含独立审查阶段；只读咨询交给 Dot 并要求裁决。</span></label>
    <label class="field" for="c-pr">优先级<select id="c-pr"><option value="P1">常规</option><option value="P0">紧急</option><option value="P2">低优先级</option></select></label>
    ${space.id === "inbox" ? '<label class="field" for="c-repo">仓库<input id="c-repo" placeholder="填写未归类仓库名"><span class="field-hint">留空时创建在未归类空间。</span></label>' : `<div class="field fixed-repo"><span>仓库</span><p id="c-repo">${esc(repoValue)}</p><span class="field-hint">仓库由当前空间确定。</span></div>`}
    <label class="field" for="c-caps">所需能力<input id="c-caps" placeholder="例如 codex, local-dev"><span class="field-hint">多项能力用英文逗号分隔，留空使用默认值。</span></label></div>
    <label class="field" for="c-review" id="design-review-option" hidden>开发后独立审查<select id="c-review"><option value="false">不附加审查，开发后交人工验收</option><option value="true">附加 Antigravity 审查，适合复杂需求</option></select><span class="field-hint">审查通过后仍需人工验收，上线由负责人执行。</span></label>
    <div class="form-footer"><button type="button" id="c-cancel" class="btn">取消</button><button id="c-go" class="btn btn-primary" type="submit">${icon("plus")}创建任务</button></div></form>`);
  $("#c-cancel").onclick = () => closeModal();
  const defaultWorkflowHint = $("#workflow-hint").textContent;
  $("#c-wf").onchange = () => {
    const designFirst = $("#c-wf").value === "design_first";
    $("#design-review-option").hidden = !designFirst;
    $("#workflow-hint").textContent = designFirst ? "设计先行需先审批 UI 设计，再开始开发。" : defaultWorkflowHint;
  };
  $("#create-form").onsubmit = guard(async event => {
    event.preventDefault();
    const title = $("#c-title").value.trim();
    if (!title) { $("#c-title").setCustomValidity("请填写任务标题。"); $("#c-title").reportValidity(); return; }
    const body = { title, description: $("#c-desc").value, acceptance_criteria: $("#c-ac").value,
      workflow_type: $("#c-wf").value, priority: $("#c-pr").value,
      repo: state.selectedSpace === "inbox" ? $("#c-repo").value.trim() || null : selectedSpace().source,
      required_capabilities: $("#c-caps").value.split(",").map(s => s.trim()).filter(Boolean) };
    if (body.workflow_type === "design_first") body.include_review = $("#c-review").value === "true";
    $("#c-go").disabled = true;
    try { await api(withSpace("/api/ui/tasks"), { method: "POST", body }); closeModal(); await load(); notify("任务已创建。"); }
    finally { if ($("#c-go")) $("#c-go").disabled = false; }
  });
  $("#c-title").oninput = () => $("#c-title").setCustomValidity("");
  $("#c-title").focus();
}
async function showOutbox(page = 1, status = "") {
  if (state.mobileNavOpen) {
    $("#nav-scrim")?.click();
    $("#nav-toggle")?.focus();
  }
  modal("发件箱", '<div id="outbox-loading" class="detail-loading" role="status">正在加载通知…</div>');
  $(".drawer-body").setAttribute("aria-busy", "true");
  const request = detailRequest;
  let data;
  const params = new URLSearchParams({ page: String(page), page_size: "25" });
  if (status) params.set("status", status);
  try { data = await api(withSpace(`/api/ui/outbox?${params}`)); }
  catch (error) {
    if (request !== detailRequest || !state.authenticated) return;
    $(".drawer-body").removeAttribute("aria-busy");
    $(".drawer-body").innerHTML = `<p class="form-error" role="alert">${esc(error.message)}</p><button id="outbox-retry" class="btn">重试加载</button>`;
    $("#outbox-retry").onclick = guard(() => showOutbox(page, status));
    throw error;
  }
  if (request !== detailRequest || !state.authenticated) return;
  const label = { pending: "待发送", sending: "发送中", sent: "已发送", accepted: "Dot 已接收", consumed: "Dot 已领取", failed: "发送失败", superseded: "已作废", skipped: "已跳过", suppressed: "已抑制" };
  $(".drawer-body").removeAttribute("aria-busy");
  const items = data.outbox || [];
  const counts = data.status_counts || {};
  const pageCount = Math.max(1, Math.ceil(data.total / 25));
  $(".drawer-body").innerHTML = `<div class="outbox-toolbar">
    <p class="muted">当前空间 · 共 ${data.total} 条 · 失败 ${counts.failed || 0} 条</p>
    <label class="outbox-filter">状态<select id="outbox-status" aria-label="按状态筛选通知">
      <option value="" ${status === "" ? "selected" : ""}>全部</option>
      <option value="failed" ${status === "failed" ? "selected" : ""}>失败</option>
      <option value="pending" ${status === "pending" ? "selected" : ""}>待处理</option>
      <option value="sending" ${status === "sending" ? "selected" : ""}>发送中</option>
      <option value="consumed" ${status === "consumed" ? "selected" : ""}>Dot 已领取</option>
      <option value="superseded" ${status === "superseded" ? "selected" : ""}>已作废</option>
      <option value="sent" ${status === "sent" ? "selected" : ""}>邮件已发送</option>
      <option value="accepted" ${status === "accepted" ? "selected" : ""}>Dot 已接收</option>
      <option value="skipped" ${status === "skipped" ? "selected" : ""}>已跳过</option>
      <option value="suppressed" ${status === "suppressed" ? "selected" : ""}>已抑制</option>
    </select></label>
    <button type="button" id="outbox-refresh" class="btn">刷新</button>
  </div>` + (items.length ? items.map(o => `<article class="outbox-item"><header><h3><button type="button" class="outbox-task-link" data-open="${esc(o.task_id)}" aria-label="查看任务 ${esc(o.task_id)}：${esc(o.subject)}">${esc(o.subject)}</button></h3><span class="status ${o.status === "failed" ? "tone-failed" : "tone-queued"}">${esc(label[o.status] || "等待处理")}</span></header>
    <time datetime="${esc(o.created_at)}">${esc(formatTime(o.created_at))}</time>${o.channel === "dot" ? "" : `<p>邮件收件人 ${esc(o.recipient)}</p>`}${o.attempt_count != null ? `<p>已尝试 ${o.attempt_count} 次</p>` : ""}${o.superseded_reason ? `<p>作废原因 ${esc(o.superseded_reason)}</p>` : ""}${o.error ? `<p class="form-error">${esc(o.error)}</p>` : ""}</article>`).join("") : `<div class="empty-state">${icon("inbox")}暂无符合条件的通知</div>`)
    + `<nav class="outbox-pagination" aria-label="通知分页"><button type="button" id="outbox-previous" class="btn" ${page <= 1 ? "disabled" : ""}>上一页</button><span aria-live="polite">第 ${page} / ${pageCount} 页</span><button type="button" id="outbox-next" class="btn" ${page >= pageCount ? "disabled" : ""}>下一页</button></nav>`;
  $(".drawer-body").querySelectorAll("[data-open]").forEach(el => el.onclick = guard(() => showDetail(el.dataset.open)));
  $("#outbox-status").onchange = guard(event => showOutbox(1, event.target.value));
  $("#outbox-previous").onclick = guard(() => showOutbox(page - 1, status));
  $("#outbox-next").onclick = guard(() => showOutbox(page + 1, status));
  $("#outbox-refresh").onclick = guard(async () => { await showOutbox(page, status); $("#outbox-refresh")?.focus(); });
}
async function loadAnalytics() {
  if (state.analyticsLoading || !state.authenticated) return;
  state.analyticsLoading = true;
  if (state.view === "analytics") renderBoard();
  try {
    state.analytics = await api(withSpace(`/api/ui/stats?range=${encodeURIComponent(state.analyticsRange)}`));
  } catch (error) {
    state.analytics = null;
    if (state.view === "analytics") notify(error.message || "分析数据加载失败，请稍后重试。");
  } finally {
    state.analyticsLoading = false;
    if (state.view === "analytics") renderBoard();
  }
}
async function load({ background = false } = {}) {
  const generation = live.authGeneration;
  const request = ++overviewRequest;
  const requestedSpace = state.selectedSpace;
  let data;
  try { data = await api(`/api/ui/overview?space_id=${encodeURIComponent(requestedSpace)}`); }
  catch (error) {
    if (!state.authenticated && error.message !== "登录已过期") renderLoadError(error.message);
    throw error;
  }
  if (generation !== live.authGeneration || request !== overviewRequest || requestedSpace !== state.selectedSpace) return;
  state.spaces = Array.isArray(data.spaces) && data.spaces.length ? data.spaces : SPACE_DEFAULTS;
  if (!state.spaces.some(space => space.id === state.selectedSpace)) {
    state.selectedSpace = data.space_id || state.spaces[0].id;
    try { localStorage.setItem("agenthub-space", state.selectedSpace); } catch {}
  }
  state.workers = data.workers || []; state.tasks = data.tasks || [];
  // Legacy overview compatibility; current servers provide authoritative totals.
  state.total = data.total ?? state.tasks.length;
  state.byStatus = data.by_status ?? Object.fromEntries(Object.keys(STATUS).map(status => [status, state.tasks.filter(task => task.status === status).length]));
  state.hubVersion = data.hub_version ?? null; state.loadedAt = new Date(); state.authenticated = true;
  if (!state.dialogOpen && (!background || !liveRefreshBlocked())) {
    live.repaintPending = false;
    renderBoard();
  } else live.repaintPending = true;
  if (live.cursor === null && Number.isSafeInteger(data.event_cursor)) live.cursor = data.event_cursor;
  startLive();
}
guard(load)();
function reconcileLive() {
  if (liveRefreshBlocked()) return;
  live.pendingSnapshot = true;
  if (!live.connected) live.pendingDetail = $(".drawer")?.dataset.taskId || null;
  scheduleLiveRefresh();
}
setInterval(() => { if (!live.connected) reconcileLive(); }, 15000);
setInterval(() => { if (live.connected) reconcileLive(); }, 30000);
