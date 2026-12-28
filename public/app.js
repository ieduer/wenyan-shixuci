const THEME_KEY = "wy-theme";
const AUDIT_DEVICE_KEY = "wy-audit-device-id-v1";
const THEMES = ["parchment", "forest", "ink"];
const ROUND_SIZE = 10;
const MIXED_KIND = "textbook_word";
const GAOKAO_KIND = "gaokao_mix";

const state = {
  bootstrap: null,
  theme: loadTheme(),
  kind: MIXED_KIND,
  articleId: "",
  activeArticle: null,
  mode: "ladder",
  sourceRunId: "",
  run: null,
  currentItem: null,
  answered: false,
  submitting: false,
  answerReveal: null,
  answerCard: null,
  roundMarks: [],
  roundComplete: null,
  player: null,
  leaderboard: null,
  leaderboardScope: "total",
  challengeRequestSeq: 0,
  feedbackSubmitting: false,
};

const els = {
  arenaGrid: document.querySelector("#arena-grid"),
  questionRoot: document.querySelector("#question-root"),
  roundTrack: document.querySelector("#round-track"),
  battleStage: document.querySelector(".battle-stage"),
  modePanel: document.querySelector("#mode-panel"),
  articlePanel: document.querySelector("#article-panel"),
  articleCatalog: document.querySelector("#article-catalog"),
  leaderboardRoot: document.querySelector("#leaderboard-root"),
  leaderboardMeta: document.querySelector("#leaderboard-meta"),
  accountSummary: document.querySelector("#account-summary"),
  rankBadge: document.querySelector("#rank-badge"),
  rankName: document.querySelector("#rank-name"),
  rankMode: document.querySelector("#rank-mode"),
  roundFraction: document.querySelector("#round-fraction"),
  roundGoal: document.querySelector("#round-goal"),
  themeSelect: document.querySelector("#theme-select"),
  feedbackModal: document.querySelector("#feedback-modal"),
  feedbackForm: document.querySelector("#feedback-form"),
  feedbackPromptMeta: document.querySelector("#feedback-prompt-meta"),
  feedbackAnonymous: document.querySelector("#feedback-anonymous"),
  feedbackName: document.querySelector("#feedback-name"),
  feedbackMessage: document.querySelector("#feedback-message"),
  feedbackScreenshot: document.querySelector("#feedback-screenshot"),
  feedbackStatus: document.querySelector("#feedback-status"),
  feedbackClose: document.querySelector("#feedback-close"),
  feedbackCancel: document.querySelector("#feedback-cancel"),
  feedbackSubmit: document.querySelector("#feedback-submit"),
  leaderboardTabs: Array.from(document.querySelectorAll(".leaderboard-tab")),
};

els.leaderboardTabs.forEach((button) => {
  button.addEventListener("click", () => {
    state.leaderboardScope = button.dataset.scope || "total";
    renderLeaderboard();
  });
});

els.themeSelect?.addEventListener("change", (event) => {
  const value = event.target instanceof HTMLSelectElement ? event.target.value : "parchment";
  setTheme(value);
});

applyTheme(state.theme);
applyInitialViewMode();

let guestIndex = Math.floor(Math.random() * 10000);
const returnOnly = new URLSearchParams(location.search).get("return") === "1";
let activeView = "";
let invalid = false;
let visibilitySeq = 0;
let pageHidden = false;
let resumeVisibility = null;
let resumeCheck = null;
const sessionCheck = document.querySelector("#session-check");
const sessionRetry = document.querySelector("#session-retry");

function holdView() {
  document.querySelector(".shell").style.visibility = "hidden";
  closeFeedbackModal();
  sessionCheck.hidden = false;
}

sessionRetry.addEventListener("click", checkVisibleView);
window.addEventListener("online", () => { if (!sessionCheck.hidden) void checkVisibleView(); });

function invalidateView() {
  if (invalid) return;
  invalid = true;
  sessionCheck.hidden = true;
  resumeCheck?.resolve();
  resumeCheck = null;
  resumeVisibility?.resolve();
  resumeVisibility = null;
  ++state.challengeRequestSeq;
  activeView = "";
  resetRoundState();
  state.bootstrap = state.player = state.leaderboard = state.activeArticle = null;
  els.feedbackForm?.reset();
  els.feedbackPromptMeta.textContent = "";
  setFeedbackStatus("");
  renderShell();
  showNotice("登入狀態已變更或無法確認，已隱藏作答。請重新開啟。");
}

function showNotice(message) {
  const shell = document.querySelector(".shell");
  shell.style.visibility = "";
  const box = document.createElement("section");
  box.className = "question-card return-card";
  box.innerHTML = `<p>${escapeHtml(message)}</p><nav><a href="/">返回練習</a> · <a href="/?return=1">重新核對作答</a></nav>`;
  shell.replaceChildren(box);
}

// One extra read shared by startup and its identity check. Never include
// challenge creation (also a GET), answers or any established session.
let openingRetry = true;
async function openingRead(url, init, timeout, current) {
  const read = async () => {
    const response = await fetch(url, {...init, signal: AbortSignal.timeout(timeout)});
    return {response, payload: response.ok ? await response.json() : null};
  };
  const canRetry = () => !invalid && !activeView && current();
  try {
    const result = await read();
    const status = result.response.status;
    if (!openingRetry || !canRetry() || (status !== 408 && status < 500)) return result;
  } catch (error) {
    if (!openingRetry || !canRetry() || !["TypeError", "TimeoutError", "AbortError"].includes(error.name)) throw error;
  }
  openingRetry = false;
  await new Promise(resolve => setTimeout(resolve, 450));
  if (!canRetry()) throw new Error("Opening interrupted");
  return read();
}

async function verifyView(expected, opening = false) {
  const marker = globalThis.window?.localStorage?.getItem("wy:logout:v2");
  if (expected !== "public" && (marker?.startsWith("pending:") || marker === expected?.slice(0, 16))) {
    throw new Error("Session changed");
  }
  const init = { credentials: "include", cache: "no-store" };
  const seq = visibilitySeq;
  const {response, payload} = await openingRead("/api/identity", init, opening ? 15000 : 10000,
    () => opening && seq === visibilitySeq && !document.hidden && !pageHidden).catch(() => ({}));
  if (response?.status === 401 || response?.status === 403) throw new Error("Session changed");
  const view = payload?.view;
  if (typeof view !== "string" || !view) {
    throw Object.assign(new Error("暫時無法核對帳號"), { temporary: true });
  }
  if (!expected || view !== expected ||
      globalThis.window?.localStorage?.getItem("wy:logout:v2") !== marker) throw new Error("Session changed");
  // A verified guest or a different verified session retires the old refusal.
  if (marker) localStorage.removeItem("wy:logout:v2");
}

// Keep a completed response private until a fresh identity read succeeds.
// Only foreground or an explicit retry can resume it. Never replay the request.
async function verifyForDisplay(expected) {
  while (!invalid) {
    if (pageHidden || document.hidden) {
      resumeVisibility ??= Promise.withResolvers();
      await resumeVisibility.promise;
      continue;
    }
    const seq = visibilitySeq;
    try {
      await verifyView(expected, !activeView);
    } catch (error) {
      if (invalid || seq !== visibilitySeq) continue;
      if (!error.temporary) throw error;
      holdView();
      resumeCheck ??= Promise.withResolvers();
      await resumeCheck.promise;
      continue;
    }
    if (!invalid && seq === visibilitySeq && !pageHidden && !document.hidden) {
      sessionCheck.hidden = true;
      document.querySelector(".shell").style.visibility = "";
      return seq;
    }
  }
  throw new Error("Session changed");
}

async function checkVisibleView() {
  if (invalid) return;
  const seq = ++visibilitySeq;
  const shell = document.querySelector(".shell");
  if (activeView) shell.style.visibility = "hidden";
  if (pageHidden || document.hidden) return;
  resumeVisibility?.resolve();
  resumeVisibility = null;
  if (resumeCheck) {
    resumeCheck.resolve();
    resumeCheck = null;
    return;
  }
  if (!activeView) return;
  try {
    await verifyView(activeView);
    if (!invalid && seq === visibilitySeq && !document.hidden && !pageHidden) {
      sessionCheck.hidden = true;
      shell.style.visibility = "";
    }
  } catch (error) {
    if (invalid || seq !== visibilitySeq) return;
    if (error.temporary) holdView();
    else invalidateView();
  }
}

// UC emits before logout. Hide other WY tabs even while the request is in flight.
const logoutSignal = "wy:logout:v2";
// If logout precedes the first verified view, there is no safe old marker to compare.
// The widget changes to guest even on failure, so require a fresh Worker confirmation.
function watchLogout(marker) {
  const panel = window.BdfzIdentity?.ensureWidget?.()?.panel;
  if (!panel) return;
  const observer = new MutationObserver(() => {
    if (!panel.querySelector(".bdfz-guest")) return;
    observer.disconnect();
    clearTimeout(deadline);
    if (localStorage.getItem(logoutSignal) === marker) void verifyView("public").catch(() => {});
  });
  const deadline = setTimeout(() => observer.disconnect(), 30000);
  observer.observe(panel, { childList: true, subtree: true });
}

for (const target of [window, document]) target.addEventListener("bdfz:session-invalidated", () => {
  try {
    // A verification failure hides the page but does not revoke the SDK session.
    // An old tab can log out a later session. Never suppress that event based
    // on a previous session marker. Preserve an unresolved logout in place.
    const previous = localStorage.getItem(logoutSignal);
    if (previous?.startsWith("pending:")) {
      watchLogout(previous);
      return invalidateView();
    }
    const known = activeView && activeView !== "public";
    const marker = known ? activeView.slice(0, 16) : "pending:" + crypto.randomUUID();
    localStorage.setItem(logoutSignal, marker);
    if (!known) watchLogout(marker);
  } catch { /* Focus still revalidates. */ }
  invalidateView();
});
window.addEventListener("storage", event => {
  if (event.key === logoutSignal && event.newValue) {
    invalidateView();
  }
});
// Visibility, pageshow and focus can describe one return, even after a fast response.
let returnCheck;
function leaveWindow() { returnCheck = null; }
async function foreground() {
  if (document.hidden || returnCheck) return returnCheck;
  const read = checkVisibleView();
  returnCheck = read;
  try { await read; }
  finally {
    if (returnCheck === read && (!document.hasFocus?.() || !(activeView && sessionCheck.hidden))) leaveWindow();
  }
}
window.addEventListener("blur", leaveWindow);
window.addEventListener("pagehide", () => {
  leaveWindow();
  pageHidden = true;
  ++visibilitySeq;
  if (activeView) document.querySelector(".shell").style.visibility = "hidden";
  closeFeedbackModal();
});
window.addEventListener("pageshow", event => {
  pageHidden = false;
  if (event.persisted) void foreground();
});
window.addEventListener("focus", foreground);
document.addEventListener("visibilitychange", () => {
  if (!document.hidden) return void foreground();
  leaveWindow();
  closeFeedbackModal();
  void checkVisibleView();
});

function draftKey(owner, id) {
  return owner && id ? "wy:draft:v2:" + owner + ":" + id : "";
}

function readDraft(owner, id) {
  const key = draftKey(owner, id);
  try {
    return key ? JSON.parse(localStorage.getItem(key) || "null") : null;
  } catch {
    return null;
  }
}

function draftConflict(item, message = "其他分頁已更改草稿或提交。請回到作答紀錄核對，此頁未送出。") {
  if (invalid || state.currentItem !== item) return;
  item.warning = message;
  item.blocked = true;
  renderQuestion();
}

function sameRevision(item, stored) {
  return !stored?.recorded && item.draft?.revision === stored?.revision && item.choice === stored?.label;
}

async function selectOption(label) {
  const item = state.currentItem;
  if (!item || invalid || item.blocked || state.answered || state.submitting) return;
  const owner = state.bootstrap?.player?.ownerId;
  const key = draftKey(owner, item.id);
  if (!key) {
    item.choice = label;
    return renderQuestion();
  }
  try {
    await navigator.locks.request(key, () => {
      if (invalid || state.currentItem !== item || item.blocked || state.answered || state.submitting) return;
      if (!sameRevision(item, readDraft(owner, item.id))) return draftConflict(item);
      const draft = { label, revision: crypto.randomUUID() };
      localStorage.setItem(key, JSON.stringify(draft));
      item.draft = draft;
      item.choice = label;
      renderQuestion();
    });
  } catch {
    draftConflict(item, "本機無法安全保存選擇，未提交。請確認瀏覽器允許本機儲存。");
  }
}

window.addEventListener("storage", event => {
  const item = state.currentItem;
  const owner = state.bootstrap?.player?.ownerId;
  if (!item || !owner || state.answered || state.submitting || invalid) return;
  if (event.key !== null && event.key !== draftKey(owner, item.id)) return;
  if (!sameRevision(item, readDraft(owner, item.id))) draftConflict(item);
});

function restoreChoice(item) {
  if (!item) return;
  const draft = readDraft(state.bootstrap?.player?.ownerId, item.id);
  if (draft && item.prompt.options.some(option => (option.label || option.key) === draft.label)) {
    item.choice = draft.label;
    item.draft = draft;
  }
}

function historyCard(row, ownerId) {
  const retained = readDraft(ownerId, row.id);
  const options = row.prompt.options.map(option =>
    `<p>${escapeHtml(option.label || option.key)}　${renderOptionInlineText(row.prompt, option, termHeadword(row.prompt.termId))}</p>`
  ).join("");
  const analyses = (row.feedback?.option_analyses || []).map(option =>
    `<p>${escapeHtml(option.label)}　${escapeHtml(option.analysis)}</p>`
  ).join("");
  return `<article class="question-card return-card">
    <small>${escapeHtml(row.at)} UTC · ${escapeHtml(row.prompt.articleTitle || row.prompt.sourceTitle || "練習")}</small>
    <h2 class="question-stem">${escapeHtml(row.prompt.stem)}</h2>
    <p>${escapeHtml(row.prompt.passage || row.prompt.sentence || "")}</p>${options}
    <section class="analysis-card ${row.correct ? "good" : "bad"}">
      <strong>原答 ${escapeHtml(row.submitted.label || row.submitted.keys?.join("、"))}（${row.correct ? "答對" : "答錯"}，${escapeHtml(String(row.score))} 分） · 當時正解 ${escapeHtml(row.answer.label || row.answer.keys?.join("、"))}</strong>
      ${retained ? `<p role="status">本機另存選項 ${escapeHtml(retained.label)}，未覆蓋原答，請勿重送。</p>` : ""}
      <p>${escapeHtml(row.feedback?.explanation || "無法核對當時解析，僅顯示原判。")}</p>${analyses}
    </section></article>`;
}

async function readLastAnswer() {
  const before = new URLSearchParams(location.search).get("before");
  try {
    const {response, payload} = await openingRead("/api/challenge/return" + (before ? "?before=" + encodeURIComponent(before) : ""),
      {credentials: "include", cache: "no-store"}, 15000, () => !activeView);
    if (invalid) return;
    if (!response.ok) {
      if (![401, 403].includes(response.status)) return showNotice("暫時無法讀取作答紀錄，請稍後重新核對。");
      if (response.status === 401 && localStorage.getItem(logoutSignal)?.startsWith("pending:")) {
        await verifyView("public");
      }
      if (!invalid) showNotice("請登入本人帳戶後再核對作答紀錄。");
      return;
    }
    const { view, ownerId, pending, rows, progress, before: next } = payload;
    const verified = await verifyForDisplay(view);
    if (invalid || verified !== visibilitySeq || pageHidden || document.hidden) return invalidateView();
    activeView = view;
    const drafts = pending.map((id, index) => {
      const local = readDraft(ownerId, id);
      const title = local
        ? `繼續本機草稿 ${index + 1}（已選 ${escapeHtml(local.label)}，尚未提交）`
        : `繼續未答題 ${index + 1}（本機尚未選填）`;
      return `<p><a href="/?draft=${encodeURIComponent(id)}">${title}</a></p>`;
    }).join("");
    document.querySelector(".shell").innerHTML = `<section class="question-card return-card">
      <nav><a href="/">返回練習</a>${before ? ' · <a href="/?return=1">最新紀錄</a>' : ""}</nav>
      <h1>作答紀錄與進度</h1>
      <p>已答 ${Number(progress.answered)} 題 · 答對 ${Number(progress.correct)} 題 · 共 ${Number(progress.runs)} 輪</p>
      <p>僅顯示已核實屬於本人的作答。舊紀錄保留原樣，未確認歸屬的不會列出。</p>${drafts}
      </section>${rows.map(row => historyCard(row, ownerId)).join("")}
      ${next ? `<a class="return-card" href="/?return=1&before=${encodeURIComponent(next)}">更早的作答</a>` : ""}`;
  } catch (error) {
    if (invalid) return;
    if (error.message === "Session changed") invalidateView();
    else showNotice("暫時無法讀取作答紀錄，請稍後重新核對。");
  }
}

boot().catch((error) => {
  if (invalid) return;
  console.error(error);
  renderError(error.message || String(error));
});

async function boot() {
  if (window.BdfzIdentity?.ensureWidget) {
    window.BdfzIdentity.ensureWidget({
      siteKey: "wy",
      insetBottom: 20,
      mobileInsetBottom: 84,
      mobileInsetSide: 12,
    });
  }
  if (returnOnly) return readLastAnswer();
  initFeedbackModal();
  // Bootstrap is a read. Challenge creation and answer submission are never retried.
  while (!invalid) {
    try {
      await refreshBootstrap();
      break;
    } catch {
      if (invalid) return;
      holdView();
      resumeCheck ??= Promise.withResolvers();
      await resumeCheck.promise;
    }
  }
  if (invalid) return;
  const draftId = new URLSearchParams(location.search).get("draft");
  // A pending question belongs to the verified owner. Only its choice is local.
  if (draftId) {
    const seq = state.challengeRequestSeq;
    const draft = await api("/api/challenge/draft?id=" + encodeURIComponent(draftId)).catch(() => null);
    if (invalid || seq !== state.challengeRequestSeq) return;
    if (!draft) return showNotice("此題可能已提交，請在作答紀錄核對原答與本機選項。");
    const { item, run } = draft;
    if (invalid || seq !== state.challengeRequestSeq || item.id !== draftId) return;
    state.kind = run.kind;
    state.mode = run.mode;
    state.articleId = run.targetKey;
    state.activeArticle = currentArticle(run.targetKey);
    state.run = run;
    state.player = currentPlayerState();
    state.currentItem = item;
    restoreChoice(item);
    renderShell();
    return;
  }
  const requested = initialRoute();
  if (requested.articleId) {
    await startChallenge(MIXED_KIND, requested.articleId, "ladder", "", { focus: "question", scroll: false });
    return;
  }
  await chooseTrack(MIXED_KIND, { scroll: false });
}

function initialRoute() {
  const params = new URLSearchParams(window.location.search);
  const kind = params.get("kind") || "";
  const articleId = params.get("articleId") || params.get("article_id") || "";
  if (kind === MIXED_KIND && articleId) {
    return { kind, articleId };
  }
  return { kind: "", articleId: "" };
}

function applyInitialViewMode() {
  const params = new URLSearchParams(window.location.search);
  if (params.get("embed") === "1") {
    document.body.classList.add("embed-mode");
  }
}

async function refreshBootstrap() {
  const seq = state.challengeRequestSeq;
  const payload = await api("/api/bootstrap", { signal: AbortSignal.timeout(18000) });
  if (invalid || seq !== state.challengeRequestSeq) return;
  state.bootstrap = payload;
  state.leaderboard = state.bootstrap?.leaderboard || state.leaderboard;
  state.player = currentPlayerState();
  state.activeArticle = currentArticle();
}

function resetRoundState() {
  closeFeedbackModal();
  state.run = null;
  state.currentItem = null;
  state.answered = false;
  state.submitting = false;
  state.answerReveal = null;
  state.answerCard = null;
  state.roundMarks = [];
  state.roundComplete = null;
}

async function chooseTrack(kind, viewOptions = {}) {
  if (invalid) return;
  const requestSeq = ++state.challengeRequestSeq;
  state.kind = kind;
  state.articleId = "";
  state.activeArticle = null;
  state.mode = "ladder";
  state.sourceRunId = "";
  resetRoundState();
  state.player = currentPlayerState(kind);
  renderShell();
  revealInteractionTarget(kind === MIXED_KIND ? "articles" : "question", viewOptions);
  try {
    await loadLeaderboard(kind, requestSeq);
  } catch (error) {
    if (requestSeq !== state.challengeRequestSeq) return;
    console.error(error);
    renderError(error.message || String(error));
  }
}

async function startChallenge(kind = state.kind, articleId = "", mode = "ladder", sourceRunId = "", viewOptions = {}) {
  if (invalid) return;
  const requestSeq = ++state.challengeRequestSeq;
  state.kind = kind;
  state.articleId = kind === MIXED_KIND ? articleId : "";
  state.activeArticle = kind === MIXED_KIND ? currentArticle(articleId) : null;
  state.mode = mode;
  state.sourceRunId = sourceRunId;
  resetRoundState();
  state.player = currentPlayerState(kind);
  renderShell();
  try {
    await loadLeaderboard(kind, requestSeq);
    if (invalid || requestSeq !== state.challengeRequestSeq) return;
    if (kind === MIXED_KIND && !state.articleId && mode !== "review") {
      revealInteractionTarget("articles", viewOptions);
      return;
    }
    await loadNextQuestion(requestSeq, {
      focus: viewOptions.focus || "question",
      scroll: viewOptions.scroll,
    });
  } catch (error) {
    if (requestSeq !== state.challengeRequestSeq) return;
    if (kind === MIXED_KIND && articleId !== state.articleId) return;
    console.error(error);
    renderError(error.message || String(error));
  }
}

async function loadLeaderboard(kind, requestSeq = state.challengeRequestSeq) {
  const payload = await api(`/api/leaderboard?kind=${encodeURIComponent(kind || state.kind || GAOKAO_KIND)}&limit=10`);
  if (requestSeq !== state.challengeRequestSeq) return;
  state.leaderboard = payload;
  renderLeaderboard();
}

async function loadNextQuestion(requestSeq = state.challengeRequestSeq, viewOptions = {}) {
  if (invalid || requestSeq !== state.challengeRequestSeq) return;
  if (state.kind === MIXED_KIND && !state.articleId && state.mode !== "review") {
    renderShell();
    revealInteractionTarget("articles", viewOptions);
    return;
  }
  const requestedKind = state.kind || GAOKAO_KIND;
  const requestedArticleId = state.articleId;
  const search = new URLSearchParams({ kind: requestedKind });
  search.set("mode", state.mode || "ladder");
  if (requestedArticleId && state.mode !== "review") {
    search.set("articleId", requestedArticleId);
  }
  if (state.run?.id && !state.roundComplete) {
    search.set("runId", state.run.id);
  }
  if (!state.run?.id && state.sourceRunId) {
    search.set("sourceRunId", state.sourceRunId);
  }
  if (activeView === "public") search.set("index", String(guestIndex++));
  const payload = await api(`/api/challenge/next?${search.toString()}`);
  if (requestSeq !== state.challengeRequestSeq) return;
  if (requestedKind === MIXED_KIND && requestedArticleId !== state.articleId) return;
  state.run = payload.run || null;
  state.mode = payload.run?.mode || state.mode || "ladder";
  state.currentItem = payload.item || null;
  restoreChoice(state.currentItem);
  state.answered = false;
  state.submitting = false;
  state.answerReveal = null;
  state.answerCard = null;
  state.roundComplete = payload.roundCompleted ? payload.round || null : null;
  state.player = payload.player || currentPlayerState();
  state.activeArticle = currentArticle(requestedArticleId || payload.run?.targetKey || payload.item?.prompt?.articleId || "");
  if (state.roundComplete && !state.currentItem) {
    await refreshBootstrap();
    if (requestSeq !== state.challengeRequestSeq) return;
    if (requestedKind === MIXED_KIND && requestedArticleId !== state.articleId) return;
    state.player = currentPlayerState();
    await loadLeaderboard(requestedKind, requestSeq);
  }
  renderShell();
  revealInteractionTarget(viewOptions.focus || "question", viewOptions);
}

function renderShell() {
  renderStatus();
  renderModeSelector();
  renderArticleCatalog();
  renderQuestion();
  renderRoundTrack();
  renderLeaderboard();
}

function renderStatus() {
  const player = state.player || currentPlayerState();
  els.rankName.textContent = player?.tierName || "工蜂";
  els.rankMode.textContent = player?.modeName || "常規排位";
  const answeredCount = Number(state.run?.answeredCount || state.roundMarks.length || 0);
  const targetCount = Number(state.run?.targetCount || state.roundComplete?.targetCount || ROUND_SIZE);
  const correctCount = Number(state.run?.correctCount || countTrue(state.roundMarks) || 0);
  els.roundFraction.textContent = activeView === "public" ? String(answeredCount) : `${answeredCount} / ${targetCount}`;
  els.roundGoal.textContent = activeView === "public" ? String(correctCount) : `${correctCount} / ${targetCount}`;
  els.rankBadge.dataset.kind = state.kind || player?.kind || "";
  const summary = activeView === "public" ? "訪客練習僅留在當頁，不保存紀錄、積分或報告。" : buildAccountSummary(player);
  if (els.accountSummary) {
    els.accountSummary.textContent = summary;
    els.accountSummary.hidden = !summary;
  }
}

function renderModeSelector() {
  if (!els.modePanel) return;
  const gaokaoActive = state.kind === GAOKAO_KIND;
  const articleActive = state.kind === MIXED_KIND;
  els.modePanel.innerHTML = `
    <div class="mode-switch" role="tablist" aria-label="挑戰模式">
      <button class="mode-switch-btn ${gaokaoActive ? "active" : ""}" type="button" data-track="${GAOKAO_KIND}">
        高考混編
      </button>
      <button class="mode-switch-btn ${articleActive ? "active" : ""}" type="button" data-track="${MIXED_KIND}">
        選篇掌握
      </button>
    </div>
  `;
  els.modePanel.querySelector(`[data-track="${GAOKAO_KIND}"]`)?.addEventListener("click", () => {
    void startChallenge(GAOKAO_KIND, "", "ladder", "", { focus: "question" });
  });
  els.modePanel.querySelector(`[data-track="${MIXED_KIND}"]`)?.addEventListener("click", () => {
    void chooseTrack(MIXED_KIND, { focus: "articles" });
  });
}

function renderArticleCatalog() {
  if (els.articlePanel) {
    els.articlePanel.hidden = state.kind !== MIXED_KIND;
  }
  if (els.arenaGrid) {
    els.arenaGrid.classList.toggle("no-left", state.kind !== MIXED_KIND);
  }
  if (!els.articleCatalog) return;
  if (state.kind !== MIXED_KIND) {
    els.articleCatalog.innerHTML = "";
    return;
  }
  const articles = Array.isArray(state.bootstrap?.articles) ? state.bootstrap.articles : [];
  if (!articles.length) {
    els.articleCatalog.innerHTML = "";
    return;
  }
  const grouped = new Map();
  articles.forEach((article) => {
    const key = article.book_title || article.book_key || "教材";
    if (!grouped.has(key)) grouped.set(key, []);
    grouped.get(key).push(article);
  });
  els.articleCatalog.innerHTML = [...grouped.entries()]
    .map(([groupTitle, items]) => {
      return `
        <section class="article-group">
          <h2 class="article-group-title">${escapeHtml(groupTitle)}</h2>
          <div class="article-grid">
            ${items
              .map((article) => {
                const active = article.article_id === state.articleId;
                return `
                  <button
                    class="article-entry ${active ? "active" : ""}"
                    type="button"
                    data-article-id="${escapeAttr(article.article_id || "")}"
                  >
                    <span class="article-entry-line">
                      <strong>${escapeHtml(article.title || "")}</strong>
                      <span class="article-entry-count">${Number(article.challenge_count || 0)}</span>
                    </span>
                  </button>
                `;
              })
              .join("")}
          </div>
        </section>
      `;
    })
    .join("");
  els.articleCatalog.querySelectorAll("[data-article-id]").forEach((button) => {
    button.addEventListener("click", () => {
      void startChallenge(MIXED_KIND, button.dataset.articleId || "", "ladder", "", { focus: "question" });
    });
  });
}

function renderQuestion() {
  if (state.kind === MIXED_KIND && !state.articleId && state.mode !== "review") {
    els.questionRoot.innerHTML = `<div class="empty-state empty-state-quiet"></div>`;
    return;
  }

  if (!state.currentItem?.prompt && !state.run && !state.roundComplete) {
    els.questionRoot.innerHTML = `<div class="empty-state empty-state-quiet"></div>`;
    return;
  }

  if (!state.currentItem?.prompt) {
    renderRoundCompletion();
    return;
  }

  const prompt = state.currentItem.prompt;
  const headword = termHeadword(prompt.termId);
  const visibleContext = buildVisibleContextForPrompt(prompt, headword);
  const focusTexts = collectFocusTexts(prompt);
  const parts = [
    `<article class="question-card">`,
    prompt.sourceLabel ? `<div class="question-source">${escapeHtml(prompt.sourceLabel)}</div>` : "",
    `<h2 class="question-stem">${escapeHtml(prompt.stem)}</h2>`,
  ];

  if (visibleContext.length) {
    parts.push(
      `<div class="question-context context-preview" title="${escapeAttr(contextTooltip(prompt.contextWindow || [], prompt.sentence || prompt.passage || "", headword))}">
        ${visibleContext
          .map((line) => {
            const focus = focusTexts.some((focusText) => isFocusContextLine(line, focusText, headword)) ||
              isFocusContextLine(line, prompt.sentence || prompt.passage || "", headword);
            const headwords = collectHighlightHeadwords(prompt, headword);
            return `<p class="context-line ${focus ? "is-focus" : ""}">${highlightTerms(line, headwords)}</p>`;
          })
          .join("")}
      </div>`
    );
  } else if (prompt.sentence) {
    parts.push(
      `<div class="question-context" title="${escapeAttr(contextTooltip(prompt.contextWindow || [], prompt.sentence || "", headword))}">${highlightTerm(prompt.sentence, headword)}</div>`
    );
  }
  if (prompt.passage) {
    parts.push(
      `<div class="question-passage" title="${escapeAttr(contextTooltip(prompt.contextWindow || [], prompt.passage || "", headword))}">${highlightTerm(prompt.passage, headword)}</div>`
    );
  }

  parts.push(`<div class="option-list">`);
  prompt.options.forEach((option) => {
    const key = option.label || option.key || "";
    const visual = optionState(prompt, option, key);
    const classes = [
      "option-card",
      visual.selected || (!state.answered && state.currentItem.choice === key) ? "selected" : "",
      visual.correct ? "correct" : "",
      visual.incorrect ? "incorrect" : "",
      visual.dimmed ? "dimmed" : "",
    ]
      .filter(Boolean)
      .join(" ");

    parts.push(`
      <button class="${classes}" type="button" data-option="${escapeAttr(key)}" title="${escapeAttr(optionTooltip(prompt, option, headword))}" aria-pressed="${state.answered ? visual.selected : state.currentItem.choice === key}" ${state.answered || state.submitting || state.currentItem.blocked ? "disabled" : ""}>
        <div class="option-line">
          <span class="option-tag">${escapeHtml(key)}</span>
          <span class="option-line-text">${renderOptionInlineText(prompt, option, headword)}</span>
        </div>
      </button>
    `);
  });
  parts.push(`</div>`);

  if (state.currentItem.warning) {
    parts.push(`<p role="alert">${escapeHtml(state.currentItem.warning)} <a href="/?return=1">核對作答紀錄</a></p>`);
  }
  if (!state.answered && !state.currentItem.blocked) {
    const { choice } = state.currentItem;
    parts.push(`<div class="analysis-actions">
      <span role="status">${choice ? "已選 " + escapeHtml(choice) + "，尚未提交" : "選擇後請提交"}</span>
      <button id="submit-answer" class="next-round-btn" type="button" ${!choice || state.submitting ? "disabled" : ""}>${state.submitting ? "提交中" : "提交答案"}</button>
    </div>`);
  }
  if (state.answered && state.answerCard) {
    parts.push(renderAnalysisCard());
  }

  if (state.roundComplete) {
    parts.push(renderCompletionCard());
  }

  parts.push(`</article>`);
  els.questionRoot.innerHTML = parts.join("");
  els.questionRoot.querySelectorAll("[data-option]").forEach((button) => {
    button.addEventListener("click", () => selectOption(button.dataset.option || ""));
  });
  els.questionRoot.querySelector("#submit-answer")?.addEventListener("click", () => submitAnswer(state.currentItem.choice));
  els.questionRoot.querySelector("#continue-btn")?.addEventListener("click", () => {
    const seq = ++state.challengeRequestSeq;
    void loadNextQuestion(seq, { focus: "question" }).catch(error => {
      if (!invalid && seq === state.challengeRequestSeq) renderError(error.message);
    });
  });
  els.questionRoot.querySelector("#feedback-btn")?.addEventListener("click", () => {
    openFeedbackModal();
  });
  els.questionRoot.querySelector("#redo-mistakes-btn")?.addEventListener("click", () => {
    void startChallenge(state.kind, state.articleId, "review", state.run?.id || "");
  });
  els.questionRoot.querySelector("#next-round-btn")?.addEventListener("click", () => {
    void startChallenge(state.kind, state.articleId || state.activeArticle?.article_id || "", "ladder");
  });
}

function renderAnalysisCard() {
  const answerKey = state.answerCard;
  if (!answerKey) return "";
  const summaryTone = state.roundMarks[state.roundMarks.length - 1] ? "good" : "bad";
  const analyses = Array.isArray(answerKey.option_analyses) ? answerKey.option_analyses : [];
  const supports = [
    ...(Array.isArray(answerKey.dict_support) ? answerKey.dict_support.slice(0, 1).map((item) => item.summary) : []),
    ...(Array.isArray(answerKey.textbook_support) ? answerKey.textbook_support.slice(0, 1).map((item) => item.note_block || item.sentence) : []),
  ]
    .map((text) => cleanInline(text))
    .filter(Boolean)
    .slice(0, 2);
  return `
    <section class="analysis-card ${summaryTone}">
      <header class="analysis-head">
        <strong>正解 ${escapeHtml(answerKey.correct_label || "")}</strong>
        <span>${escapeHtml(answerKey.correct_text || "")}</span>
      </header>
      <p class="analysis-summary">${escapeHtml(answerKey.explanation || "")}</p>
      <div class="analysis-list">
        ${analyses
          .map(
            (item) => `
              <div class="analysis-item ${item.is_correct ? "is-correct" : ""}">
                <span>${escapeHtml(item.label)}</span>
                <p>${escapeHtml(item.analysis)}</p>
              </div>
            `
          )
          .join("")}
      </div>
      ${
        supports.length
          ? `<div class="analysis-support">${supports
              .map((item) => `<span class="support-chip">${escapeHtml(item)}</span>`)
              .join("")}</div>`
          : ""
      }
      ${
        `<div class="analysis-actions">
          ${activeView === "public" ? "" : '<button id="feedback-btn" class="ghost-btn" type="button">問題反饋</button>'}
          ${!state.roundComplete ? `<button id="continue-btn" class="next-round-btn" type="button">下一題</button>` : ""}
        </div>`
      }
    </section>
  `;
}

function renderCompletionCard() {
  if (!state.roundComplete) return "";
  const promoted = Boolean(state.roundComplete.promoted);
  const toTier = state.roundComplete.toTier || {};
  const fromTier = state.roundComplete.fromTier || {};
  const reviewAvailable = Boolean(state.roundComplete.reviewAvailable);
  const isReview = (state.roundComplete.mode || state.mode) === "review";
  const challengeDoneLabel = state.kind === MIXED_KIND ? "通篇完成" : "本輪完成";
  return `
    <section class="completion-card ${promoted ? "up" : "hold"}">
      <div class="completion-crest">${escapeHtml(toTier.tierName || fromTier.tierName || "工蜂")}</div>
      <div class="completion-copy">
        <strong>${
          isReview
            ? "錯題回看"
            : promoted && state.kind === MIXED_KIND
              ? "通篇完成"
              : challengeDoneLabel
        }</strong>
        <span>${state.roundComplete.correctCount} / ${state.roundComplete.targetCount || ROUND_SIZE}</span>
      </div>
      <div class="completion-actions">
        ${
          reviewAvailable
            ? `<button id="redo-mistakes-btn" class="ghost-btn" type="button">錯題再來一遍</button>`
            : ""
        }
        <button id="next-round-btn" class="next-round-btn" type="button">${isReview ? "返回常規題" : "再來一輪"}</button>
      </div>
    </section>
  `;
}

function renderRoundCompletion() {
  els.questionRoot.innerHTML = renderCompletionCard() || `<div class="empty-state empty-state-quiet"></div>`;
  els.questionRoot.querySelector("#redo-mistakes-btn")?.addEventListener("click", () => {
    void startChallenge(state.kind, state.articleId, "review", state.run?.id || "");
  });
  els.questionRoot.querySelector("#next-round-btn")?.addEventListener("click", () => {
    void startChallenge(state.kind, state.articleId || state.activeArticle?.article_id || "", "ladder");
  });
}

function renderRoundTrack() {
  const targetCount = Number(state.run?.targetCount || state.roundComplete?.targetCount || ROUND_SIZE);
  const marks = state.roundMarks.slice(-targetCount);
  const currentIndex = state.currentItem?.prompt && !state.roundComplete ? Math.min(marks.length, targetCount - 1) : -1;
  const hasQuestion = Boolean(state.currentItem?.prompt || state.roundComplete);
  const hasAnswer = Boolean(state.answered || state.answerCard || state.roundComplete);
  placeRoundTrack(hasAnswer);
  els.roundTrack.classList.toggle("is-idle", !hasQuestion);
  els.roundTrack.classList.toggle("after-answer", hasAnswer);
  els.questionRoot.classList.toggle("has-answer", hasAnswer);
  els.questionRoot.classList.toggle("is-idle", !hasQuestion);
  els.roundTrack.style.gridTemplateColumns = `repeat(${targetCount}, minmax(0, 1fr))`;
  els.roundTrack.innerHTML = Array.from({ length: targetCount }, (_, index) => {
    const status =
      index < marks.length ? (marks[index] ? "hit" : "miss") : index === currentIndex ? "current" : "pending";
    return `<span class="track-slot ${status}" aria-label="slot-${index + 1}"></span>`;
  }).join("");
}

function placeRoundTrack(hasAnswer) {
  if (!els.roundTrack) return;
  if (hasAnswer) {
    if (els.roundTrack.parentElement !== els.questionRoot) {
      els.questionRoot.appendChild(els.roundTrack);
    }
    return;
  }
  if (els.battleStage && els.roundTrack.parentElement !== els.battleStage) {
    els.battleStage.appendChild(els.roundTrack);
  }
}

function renderLeaderboard() {
  els.leaderboardTabs.forEach((button) => {
    button.classList.toggle("active", button.dataset.scope === state.leaderboardScope);
  });
  if (els.leaderboardMeta) {
    els.leaderboardMeta.textContent = formatPeriodLabel(state.leaderboardScope, state.leaderboard?.period);
  }
  const entries = Array.isArray(state.leaderboard?.[state.leaderboardScope]) ? state.leaderboard[state.leaderboardScope] : [];
  const me = state.leaderboard?.me?.[state.leaderboardScope] || null;
  if (!entries.length && !me) {
    els.leaderboardRoot.innerHTML = `<div class="leaderboard-empty">暫無榜單資料。</div>`;
    return;
  }
  const topRows = entries.slice(0, state.leaderboardScope === "total" ? 10 : 8);
  const meShown = Boolean(me && topRows.some((entry) => entry.sessionId === me.sessionId));
  const parts = topRows.map((entry) => renderLeaderboardRow(entry, Boolean(me && entry.sessionId === me.sessionId)));
  if (me && !meShown) {
    parts.push(`<div class="leaderboard-divider">我的位置</div>`);
    parts.push(renderLeaderboardRow(me, true, true));
  }
  els.leaderboardRoot.innerHTML = parts.join("");
}

function optionState(prompt, option, key) {
  const selected = state.answerReveal ? state.answerReveal.submitted.has(key) : false;
  const correct = state.answerReveal ? state.answerReveal.correct.has(key) : false;
  const incorrect = state.answered && selected && !correct;
  const dimmed = state.answered && !selected && !correct;
  return { selected, correct, incorrect, dimmed };
}

async function submitAnswer(label) {
  const item = state.currentItem;
  if (!item || invalid || item.blocked || state.submitting || state.answered) return;
  const owner = state.bootstrap?.player?.ownerId;
  const key = draftKey(owner, item.id);
  if (!key) return sendChoice(label, item);
  // Keep a separate submission lock through the response. Another tab may edit meanwhile.
  try {
    await navigator.locks.request(key + ":submit", { ifAvailable: true }, async lock => {
      if (invalid || state.currentItem !== item || state.answered || state.submitting || item.blocked) return;
      if (!lock || !item.draft || !sameRevision(item, readDraft(owner, item.id)) || item.choice !== label) {
        return draftConflict(item);
      }
      await sendChoice(label, item);
    });
  } catch {
    draftConflict(item, "無法核對草稿，請查閱作答紀錄，勿重送。");
  }
}

async function sendChoice(label, item) {
  if (!label || invalid || !state.currentItem?.answerToken || state.submitting || state.answered) return;
  const seq = state.challengeRequestSeq;
  const current = () => !invalid && seq === state.challengeRequestSeq && state.currentItem === item;
  try {
    state.submitting = true;
    renderQuestion();
    const payload = await api("/api/challenge/answer", {
      method: "POST",
      body: JSON.stringify({
        answerToken: state.currentItem.answerToken,
        answer: { label },
      }),
    });
    if (!current()) return;
    if (!payload?.result || payload.itemId !== item.id) throw new Error("請先核對作答紀錄，勿重送");
    const owner = state.bootstrap?.player?.ownerId;
    const actual = payload.result.submittedAnswer?.label;
    const mismatch = payload.alreadyAnswered || actual !== label;
    if (item.draft && owner) {
      const key = draftKey(owner, item.id);
      await navigator.locks.request(key, () => {
        if (!current()) return;
        const saved = readDraft(owner, item.id);
        if (mismatch || !sameRevision(item, saved)) {
          item.warning = "已記錄原答 " + (actual || "待核對") + "，" +
            (saved ? "本機另存選項 " + saved.label + "，" : "") + "請勿重送。";
          if (saved) localStorage.setItem(key, JSON.stringify({ ...saved, recorded: true }));
        } else {
          localStorage.removeItem(key);
        }
      });
      if (!current()) return;
    } else if (mismatch) {
      return draftConflict(item, "回覆與選項不符，請勿重送。");
    }
    const correct = Boolean(payload?.result?.correct);
    state.run = payload.run || state.run;
    state.answered = true;
    state.answerReveal = buildAnswerReveal(payload?.result?.correctAnswer, payload?.result?.submittedAnswer);
    state.answerCard = payload?.result?.answerKey || null;
    state.player = payload?.player || state.player || currentPlayerState();
    if (!payload?.alreadyAnswered) {
      state.roundMarks.push(correct);
    }
    state.roundComplete = payload?.roundCompleted ? payload.round || null : null;
    renderShell();
    revealInteractionTarget(state.roundComplete ? "completion" : "analysis", { focus: state.roundComplete ? "completion" : "analysis" });
    if (state.roundComplete) {
      await refreshBootstrap();
      if (!current()) return;
      state.player = currentPlayerState();
      await loadLeaderboard(state.kind);
      return;
    }
  } catch (error) {
    if (current()) renderError("請先核對作答紀錄，勿重送。" + error.message);
  } finally {
    if (current()) state.submitting = false;
  }
}

function buildAnswerReveal(correctAnswer, submittedAnswer) {
  const correct = new Set();
  const submitted = new Set();
  if (correctAnswer?.label) correct.add(correctAnswer.label);
  (correctAnswer?.keys || []).forEach((key) => correct.add(key));
  if (submittedAnswer?.label) submitted.add(submittedAnswer.label);
  (submittedAnswer?.keys || []).forEach((key) => submitted.add(key));
  return { correct, submitted };
}

function currentPlayerState(kind = state.kind) {
  if (!state.bootstrap?.player) return null;
  if (kind === GAOKAO_KIND) return state.bootstrap.player.gaokao || null;
  if (kind === MIXED_KIND) return state.bootstrap.player.mixed || null;
  return kind === "function_word" ? state.bootstrap.player.function : state.bootstrap.player.content;
}

function buildAccountSummary(player) {
  const auth = state.bootstrap?.auth;
  if (!auth?.authenticated || !auth.user || !player) return "";
  const displayName = cleanInline(auth.user.displayName || auth.user.slug || "");
  const tierName = cleanInline(player.tierName || "工蜂");
  const modeName = cleanInline(player.modeName || "常規排位");
  const totalScore = Number(player.totalScore || 0);
  const roundsPlayed = Number(player.roundsPlayed || 0);
  return `已登錄：${displayName}｜段位：${tierName}（${modeName}）｜總積分：${totalScore}｜參與：${roundsPlayed} 次`;
}

function currentArticle(articleId = state.articleId) {
  const articles = Array.isArray(state.bootstrap?.articles) ? state.bootstrap.articles : [];
  return articles.find((article) => article.article_id === articleId) || null;
}

function setTheme(theme) {
  const normalized = THEMES.includes(theme) ? theme : "parchment";
  state.theme = normalized;
  applyTheme(normalized);
  window.localStorage.setItem(THEME_KEY, normalized);
}

function applyTheme(theme) {
  document.documentElement.dataset.theme = theme;
  if (els.themeSelect) {
    els.themeSelect.value = theme;
  }
}

function loadTheme() {
  const stored = window.localStorage.getItem(THEME_KEY);
  return THEMES.includes(stored) ? stored : "parchment";
}

function kindLabel(kind) {
  if (kind === GAOKAO_KIND) return "高考混編";
  if (kind === MIXED_KIND) return "選篇掌握";
  return kind === "function_word" ? "虛詞" : "實詞";
}

function formatPeriodLabel(scope, periodInfo) {
  if (!periodInfo) return "統計範圍：全部歷史";
  if (scope === "daily") return `日期：${periodInfo.dailyKey || "-"}`;
  if (scope === "weekly") return `週次：${periodInfo.weeklyKey || "-"}`;
  return "統計範圍：全部歷史";
}

function leaderboardValue(entry, scope) {
  if (scope === "total") {
    return `${Number(entry.tier?.tierIndex || 1)}段`;
  }
  return `${Math.round(Number(entry.score || 0))}分`;
}

function leaderboardSubline(entry, scope) {
  if (scope === "total") {
    return `全對 ${Number(entry.perfectRounds || 0)} 輪｜作答 ${Number(entry.roundsPlayed || 0)} 輪`;
  }
  return `本期 ${Number(entry.runs || 0)} 輪｜段位 ${escapeHtml(entry.tier?.tierName || "工蜂")}`;
}

function renderLeaderboardRow(entry, isMe = false, pinned = false) {
  return `
    <div class="leaderboard-row ${isMe ? "me" : ""} ${pinned ? "pinned" : ""}">
      <span class="leaderboard-rank">#${Number(entry.rank || 0)}</span>
      <div class="leaderboard-main">
        <strong>${escapeHtml(entry.displayName || "")}</strong>
        <div class="leaderboard-tier">${escapeHtml(entry.tier?.tierName || "工蜂")} · ${escapeHtml(entry.tier?.modeName || "常規排位")}</div>
      </div>
      <div class="leaderboard-score">
        ${leaderboardValue(entry, state.leaderboardScope)}
        <small>${leaderboardSubline(entry, state.leaderboardScope)}</small>
      </div>
    </div>
  `;
}

function termHeadword(termId) {
  return String(termId || "").split("::").pop() || "";
}

function optionTooltip(prompt, option, headword) {
  if (prompt.questionType !== "xuci_pair_compare") {
    return contextTooltip(
      option.context_window || prompt.contextWindow || [],
      option.sentence || prompt.sentence || prompt.passage || "",
      option.headword || headword
    );
  }
  const optionHeadword = option.headword || headword;
  const sentences = normalizedOptionSentences(option);
  const contextGroups = Array.isArray(option.sentence_contexts) ? option.sentence_contexts : [];
  const sections = sentences
    .map((sentence, index) => {
      const tooltip = contextTooltip(contextGroups[index] || [], sentence, optionHeadword);
      return cleanInline(tooltip);
    })
    .filter(Boolean);
  return sections.join("\n\n");
}

function renderOptionInlineText(prompt, option, headword) {
  if (prompt.questionType === "xuci_pair_compare") {
    const optionHeadword = option.headword || headword || "";
    const sentences = normalizedOptionSentences(option);
    const sentenceHtml = sentences
      .map((sentence) => highlightTerm(sentence, optionHeadword))
      .filter(Boolean)
      .join(`<span class="option-inline-sep">；</span>`);
    const headwordHtml = optionHeadword
      ? `<strong class="option-inline-headword">${escapeHtml(optionHeadword)}</strong>`
      : "";
    return [headwordHtml, sentenceHtml].filter(Boolean).join(`<span class="option-inline-sep">｜</span>`);
  }

  if (prompt.sourceKind === "exam" && option.sentence) {
    const optionHeadword = option.headword || headword;
    const sentence = cleanInline(option.sentence || "");
    const text = cleanInline(option.text || "");
    if (!text || compactText(text) === compactText(sentence)) {
      return highlightTerm(option.sentence || "", optionHeadword);
    }
    if (compactText(text).includes(compactText(sentence))) {
      return highlightTerm(option.text || "", optionHeadword);
    }
    return `${highlightTerm(option.sentence || "", optionHeadword)}<span class="option-inline-sep">——</span><span class="option-inline-detail">${highlightTerm(option.text || "", optionHeadword)}</span>`;
  }

  return highlightTerm(option.text || "", option.headword || headword);
}

function normalizedOptionSentences(option) {
  if (Array.isArray(option.sentences) && option.sentences.length) {
    return option.sentences.map((item) => cleanInline(item)).filter(Boolean);
  }
  return String(option.text || "")
    .split(/◆|；|;/)
    .map((item) => cleanInline(item))
    .filter(Boolean);
}

function highlightTerm(text, headword) {
  const safe = escapeHtml(text || "");
  if (!headword) return safe;
  const escaped = escapeRegex(escapeHtml(headword));
  return safe.replace(new RegExp(escaped, "g"), `<span class="term-hit">${escapeHtml(headword)}</span>`);
}

function renderError(message) {
  els.questionRoot.innerHTML = `
    <div class="empty-state error-state">
      <p>${escapeHtml(message)}</p>
    </div>
  `;
  revealInteractionTarget("question", { focus: "question" });
}

function revealInteractionTarget(target, options = {}) {
  if (options.scroll === false || !isCompactLayout()) return;
  const element = targetElement(target);
  if (!element) return;
  const behavior = window.matchMedia("(prefers-reduced-motion: reduce)").matches ? "auto" : "smooth";
  window.requestAnimationFrame(() => {
    element.scrollIntoView({ behavior, block: "start", inline: "nearest" });
  });
}

function targetElement(target) {
  if (target === "articles") {
    return els.articlePanel && !els.articlePanel.hidden ? els.articlePanel : els.modePanel;
  }
  if (target === "analysis") {
    return els.questionRoot?.querySelector(".analysis-card") || els.questionRoot;
  }
  if (target === "completion") {
    return els.questionRoot?.querySelector(".completion-card") || els.questionRoot;
  }
  return els.questionRoot?.querySelector(".question-card") || document.querySelector(".battle-stage") || els.questionRoot;
}

function isCompactLayout() {
  return window.matchMedia("(max-width: 980px)").matches;
}

function countTrue(values) {
  return values.filter(Boolean).length;
}

function cleanInline(value) {
  return String(value || "").replace(/\s+/g, " ").trim();
}

function contextTooltip(items, focusText = "", headword = "") {
  const lines = pickContextLines(items, focusText, headword);
  return lines.join("\n");
}

function pickContextLines(items, focusText = "", headword = "") {
  const lines = expandContextSentences(items);
  if (lines.length <= 3) return lines;
  const focus = cleanInline(focusText);
  const compactFocus = compactText(focus);
  const normalizedHeadword = cleanInline(headword);
  const compactHeadword = compactText(normalizedHeadword);
  let index = lines.findIndex((line) => {
    const compactLine = compactText(line);
    return (
      (focus && line.includes(focus)) ||
      (compactFocus && compactLine.includes(compactFocus)) ||
      (normalizedHeadword && line.includes(normalizedHeadword)) ||
      (compactHeadword && compactLine.includes(compactHeadword))
    );
  });
  if (index < 0) index = Math.min(1, lines.length - 1);
  let start = Math.max(0, index - 1);
  let end = Math.min(lines.length, start + 3);
  start = Math.max(0, end - 3);
  return lines.slice(start, end);
}

function buildVisibleContext(prompt, headword = "") {
  return pickContextLines(prompt.contextWindow || [], prompt.sentence || prompt.passage || "", headword);
}

function buildVisibleContextForPrompt(prompt, headword = "") {
  if (prompt.sourceKind === "exam") {
    return expandContextSentences(prompt.contextWindow || []);
  }
  if (prompt.sourceKind === "textbook") {
    return buildVisibleContext(prompt, headword);
  }
  return [];
}

function collectFocusTexts(prompt) {
  const texts = [];
  if (prompt.sentence) texts.push(prompt.sentence);
  if (prompt.passage) texts.push(prompt.passage);
  const options = Array.isArray(prompt.options) ? prompt.options : [];
  options.forEach((option) => {
    if (option?.sentence) texts.push(option.sentence);
    if (Array.isArray(option?.sentences)) {
      option.sentences.forEach((s) => {
        if (s) texts.push(s);
      });
    } else if (prompt.questionType === "xuci_pair_compare") {
      normalizedOptionSentences(option).forEach((s) => texts.push(s));
    }
  });
  return texts;
}

function collectHighlightHeadwords(prompt, fallback = "") {
  const words = new Set();
  if (fallback) words.add(fallback);
  const options = Array.isArray(prompt.options) ? prompt.options : [];
  options.forEach((option) => {
    if (option?.headword) words.add(option.headword);
  });
  return [...words].filter(Boolean);
}

function highlightTerms(text, headwords) {
  if (!headwords || !headwords.length) return escapeHtml(text || "");
  let safe = escapeHtml(text || "");
  const sorted = [...headwords].sort((a, b) => b.length - a.length);
  sorted.forEach((word) => {
    if (!word) return;
    const escaped = escapeRegex(escapeHtml(word));
    safe = safe.replace(new RegExp(escaped, "g"), `<span class="term-hit">${escapeHtml(word)}</span>`);
  });
  return safe;
}

function expandContextSentences(items) {
  return (Array.isArray(items) ? items : [])
    .flatMap((item) => splitContextSentence(String(item || "")))
    .map((item) => cleanInline(item))
    .filter(Boolean);
}

function splitContextSentence(text) {
  const value = cleanInline(text);
  if (!value) return [];
  const pieces = value.match(/[^。！？；]+(?:[。！？；]+|[”」』"])?/g) || [value];
  return pieces.map((piece) => cleanInline(piece)).filter(Boolean);
}

function isFocusContextLine(line, focusText, headword = "") {
  const focus = cleanInline(focusText);
  const token = cleanInline(headword);
  if (!focus && !token) return false;
  return (
    (focus && (cleanInline(line).includes(focus) || compactText(line).includes(compactText(focus)))) ||
    (token && (cleanInline(line).includes(token) || compactText(line).includes(compactText(token))))
  );
}

function compactText(value) {
  return cleanInline(value).replace(/\s+/g, "");
}

function initFeedbackModal() {
  els.feedbackClose?.addEventListener("click", closeFeedbackModal);
  els.feedbackCancel?.addEventListener("click", closeFeedbackModal);
  els.feedbackAnonymous?.addEventListener("change", syncFeedbackReporterState);
  els.feedbackForm?.addEventListener("submit", (event) => {
    event.preventDefault();
    void submitFeedback();
  });
  els.feedbackModal?.addEventListener("click", (event) => {
    if (event.target === els.feedbackModal) {
      closeFeedbackModal();
    }
  });
  document.addEventListener("keydown", (event) => {
    if (event.key === "Escape" && !els.feedbackModal?.hidden) {
      closeFeedbackModal();
    }
  });
}

function openFeedbackModal() {
  if (!state.currentItem?.prompt || !state.answerCard || !els.feedbackModal) return;
  els.feedbackForm?.reset();
  const defaultName = defaultReporterName();
  if (els.feedbackName) {
    els.feedbackName.value = defaultName;
  }
  if (els.feedbackAnonymous) {
    els.feedbackAnonymous.checked = !defaultName;
  }
  const sourceLabel = state.currentItem.prompt.sourceLabel || kindLabel(state.kind);
  const stem = cleanInline(state.currentItem.prompt.stem || "");
  if (els.feedbackPromptMeta) {
    els.feedbackPromptMeta.textContent = `${sourceLabel} · ${stem}`;
  }
  setFeedbackStatus("");
  syncFeedbackReporterState();
  els.feedbackModal.hidden = false;
  document.body.classList.add("modal-open");
  els.feedbackMessage?.focus();
}

function closeFeedbackModal() {
  if (!els.feedbackModal) return;
  els.feedbackModal.hidden = true;
  document.body.classList.remove("modal-open");
  state.feedbackSubmitting = false;
  if (els.feedbackSubmit) {
    els.feedbackSubmit.disabled = false;
  }
}

function syncFeedbackReporterState() {
  const anonymous = Boolean(els.feedbackAnonymous?.checked);
  if (els.feedbackName) {
    els.feedbackName.disabled = anonymous;
    if (anonymous) {
      els.feedbackName.value = "";
    } else if (!els.feedbackName.value) {
      els.feedbackName.value = defaultReporterName();
    }
  }
}

function defaultReporterName() {
  const user = state.bootstrap?.auth?.user;
  return cleanInline(user?.displayName || user?.slug || "");
}

function currentFeedbackPayload() {
  const prompt = state.currentItem?.prompt;
  const answerCard = state.answerCard;
  if (!prompt || !answerCard) return null;
  return {
    challengeId: prompt.challengeId || "",
    kind: prompt.kind || state.kind || "",
    questionType: prompt.questionType || "",
    termId: prompt.termId || "",
    sourceKind: prompt.sourceKind || "",
    sourceLabel: prompt.sourceLabel || "",
    sourceTitle: prompt.sourceTitle || "",
    stem: prompt.stem || "",
    sentence: prompt.sentence || "",
    passage: prompt.passage || "",
    contextWindow: JSON.stringify(prompt.contextWindow || []),
    correctLabel: answerCard.correct_label || "",
    correctText: answerCard.correct_text || "",
    explanation: answerCard.explanation || "",
    optionAnalyses: JSON.stringify(answerCard.option_analyses || []),
    pageUrl: window.location.href,
  };
}

async function submitFeedback() {
  const seq = state.challengeRequestSeq;
  if (state.feedbackSubmitting) return;
  const payload = currentFeedbackPayload();
  if (!payload) {
    setFeedbackStatus("當前題目資料不足，暫時無法提交。", "error");
    return;
  }
  const message = cleanInline(els.feedbackMessage?.value || "");
  if (!message) {
    setFeedbackStatus("請先寫明這道題的問題。", "error");
    els.feedbackMessage?.focus();
    return;
  }
  const file = els.feedbackScreenshot?.files?.[0] || null;
  if (file && (!file.type.startsWith("image/") || file.size > 8 * 1024 * 1024)) {
    setFeedbackStatus("截圖需為圖片，且不能超過 8 MB。", "error");
    return;
  }

  const formData = new FormData();
  Object.entries(payload).forEach(([key, value]) => {
    formData.append(key, value);
  });
  const anonymous = Boolean(els.feedbackAnonymous?.checked);
  formData.append("anonymous", anonymous ? "1" : "0");
  formData.append("reporterName", cleanInline(els.feedbackName?.value || ""));
  formData.append("message", els.feedbackMessage?.value || "");
  if (file) {
    formData.append("screenshot", file, file.name || "feedback-image");
  }

  try {
    state.feedbackSubmitting = true;
    if (els.feedbackSubmit) {
      els.feedbackSubmit.disabled = true;
    }
    setFeedbackStatus("正在提交到 GitHub…");
    const result = await api("/api/feedback", {
      method: "POST",
      body: formData,
    });
    if (seq !== state.challengeRequestSeq) return;
    const issue = result?.issue;
    const issueLabel = issue?.number ? `#${issue.number}` : "issue";
    const issueUrl = issue?.html_url || "";
    setFeedbackStatus(
      issueUrl ? `已提交到 GitHub ${issueLabel}` : "已提交到 GitHub。",
      "success",
      issueUrl
    );
    if (els.feedbackMessage) {
      els.feedbackMessage.value = "";
    }
    if (els.feedbackScreenshot) {
      els.feedbackScreenshot.value = "";
    }
  } catch (error) {
    if (seq !== state.challengeRequestSeq) return;
    console.error(error);
    setFeedbackStatus(error.message || String(error), "error");
  } finally {
    if (seq !== state.challengeRequestSeq) return;
    state.feedbackSubmitting = false;
    if (els.feedbackSubmit) {
      els.feedbackSubmit.disabled = false;
    }
  }
}

function setFeedbackStatus(message, tone = "", link = "") {
  if (!els.feedbackStatus) return;
  els.feedbackStatus.className = `feedback-status ${tone}`.trim();
  if (!message) {
    els.feedbackStatus.textContent = "";
    return;
  }
  els.feedbackStatus.innerHTML = link
    ? `${escapeHtml(message)} <a href="${escapeAttr(link)}" target="_blank" rel="noopener noreferrer">打開 Issue</a>`
    : escapeHtml(message);
}

async function api(url, init = {}) {
  if (invalid) throw new Error("Session changed");
  const seq = state.challengeRequestSeq;
  const headers = new Headers(init.headers || {});
  if (activeView) headers.set("X-WY-View", activeView);
  if (!(init.body instanceof FormData) && !headers.has("Content-Type")) {
    headers.set("Content-Type", "application/json");
  }
  if (init.method === "POST" && activeView !== "public") headers.set("X-WY-Device-Id", getAuditDeviceId());
  const request = {
    ...init,
    cache: "no-store",
    credentials: "include",
    headers,
  };
  const initial = url === "/api/bootstrap" && !init.method && !activeView
    ? await openingRead(url, request, 18000, () => seq === state.challengeRequestSeq)
    : null;
  const response = initial?.response ?? await fetch(url, request);
  const payload = initial ? initial.payload ?? {} : await response.json().catch(() => ({}));
  if (invalid) throw new Error("Session changed");
  if (seq !== state.challengeRequestSeq) throw new Error("Superseded request");
  if ([401, 403, 409].includes(response.status)) invalidateView();
  if (!response.ok) {
    throw new Error(payload.detail || payload.error || `HTTP ${response.status}`);
  }
  const expected = activeView || payload.view;
  try {
    const verified = await verifyForDisplay(expected);
    if (seq !== state.challengeRequestSeq) throw new Error("Superseded request");
    if (invalid || verified !== visibilitySeq || pageHidden || document.hidden ||
        (payload.view && payload.view !== expected)) throw new Error("Session changed");
    activeView = expected;
  } catch (error) {
    if (seq === state.challengeRequestSeq) invalidateView();
    throw error;
  }
  return payload;
}

function getAuditDeviceId() {
  try {
    const existing = window.localStorage.getItem(AUDIT_DEVICE_KEY);
    if (existing && /^[a-z0-9_-]{12,128}$/i.test(existing)) return existing;
    const bytes = new Uint8Array(18);
    crypto.getRandomValues(bytes);
    const generated = Array.from(bytes, (byte) => byte.toString(16).padStart(2, "0")).join("");
    window.localStorage.setItem(AUDIT_DEVICE_KEY, generated);
    return generated;
  } catch (error) {
    return `ephemeral-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 10)}`;
  }
}

function escapeHtml(value) {
  return String(value || "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");
}

function escapeAttr(value) {
  return escapeHtml(value);
}

function escapeRegex(value) {
  return String(value || "").replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}
