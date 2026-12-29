import answerKeysData from "./generated/answer_keys.json";

type Kind = "function_word" | "content_word" | "textbook_word" | "gaokao_mix";
type Mode = "ladder" | "review";
type LeaderboardScope = "total" | "weekly" | "daily";
type QuestionType =
  | "xuci_pair_compare"
  | "function_gloss"
  | "function_profile"
  | "content_gloss"
  | "sentence_meaning"
  | "passage_meaning";

interface Env {
  DB: D1Database;
  REPORTS: R2Bucket;
  ASSETS: Fetcher;
  SITE_KEY: string;
  SITE_TITLE: string;
  PRIMARY_HOST: string;
  USER_CENTER_ORIGIN: string;
  USER_CENTER_SESSION_ENDPOINT: string;
  REPORT_SYNC_ENDPOINT: string;
  ASSET_MAX_BYTES: string;
  TURNSTILE_ENABLED: string;
  TURNSTILE_SITE_KEY: string;
  GITHUB_FEEDBACK_OWNER?: string;
  GITHUB_FEEDBACK_REPO?: string;
  FEEDBACK_MAX_IMAGE_BYTES?: string;
  LOCAL_DEV?: string;
  SIGNING_SECRET?: string;
  GITHUB_FEEDBACK_TOKEN?: string;
}

interface UserCenterUser {
  slug: string;
  displayName?: string;
}

interface UserCenterSession {
  authenticated: boolean;
  user: UserCenterUser | null;
}

interface UsageProfile {
  part_of_speech?: string;
  semantic_value?: string;
  syntactic_function?: string;
  relation?: string;
}

interface TextbookRef {
  ref_id: string;
  school_stage: string;
  book_key: string;
  title: string;
  kind: string;
  page_start: number | null;
  page_end: number | null;
  sentence: string;
  context_window: string[];
  note_block: string;
}

interface TextbookArticleMeta {
  article_id: string;
  book_key: string;
  book_title: string;
  school_stage: string;
  title: string;
  manifest_title?: string;
  author?: string;
  dynasty?: string;
  page_start?: number | null;
  page_end?: number | null;
  note_count?: number;
  challenge_count?: number;
  content_count?: number;
  function_count?: number;
}

interface BasisRecord {
  basis_type: string;
  exam_year: number | null;
  question_number: number | null;
  evidence_sentence: string;
  answer_span: string;
  why_required: string;
  confidence: number;
  needs_manual_review: boolean;
}

interface DictLink {
  entry_id: string | number;
  headword: string;
  summary: string;
  source: string;
}

interface TermRecord {
  term_id: string;
  kind: Kind;
  headword: string;
  display_headword: string;
  must_master: boolean;
  must_master_basis: BasisRecord[];
  beijing_frequency: number;
  national_frequency: number;
  year_range: [number | null, number | null];
  question_type_counts: Record<string, number>;
  frequencies: {
    total: number;
    beijing: number;
    national: number;
  };
  usage_relations: UsageProfile[] | Array<Record<string, unknown>>;
  sample_glosses: string[];
  textbook_refs: TextbookRef[];
  dict_refs: DictLink[];
  idiom_refs: DictLink[];
  priority_level?: string;
  needs_manual_review: boolean;
}

interface BankOption {
  label?: string;
  text?: string;
  key?: string;
  term_id?: string;
  headword?: string;
  sentence?: string;
  context_window?: string[];
  sentences?: string[];
  sentence_contexts?: string[][];
  usage_profile?: UsageProfile[];
}

interface BankAnswer {
  label?: string;
  keys?: string[];
}

interface BankItem {
  challenge_id: string;
  question_type: QuestionType;
  kind: Kind;
  term_id: string;
  term_ids?: string[];
  priority_level?: string;
  source_kind?: string;
  source_label?: string;
  source_title?: string;
  source_meta?: Record<string, unknown>;
  year?: number;
  paper?: string;
  paper_key?: string;
  question_number?: number;
  stem: string;
  article_id?: string;
  article_title?: string;
  term_kind?: "function_word" | "content_word";
  sentence?: string;
  passage?: string;
  context_window?: string[];
  options: BankOption[];
  response_mode?: "single_select" | "multi_select";
}

interface AnswerKeyRecord {
  challenge_id: string;
  kind: Kind;
  question_type: QuestionType;
  term_id: string;
  term_ids?: string[];
  priority_level?: string;
  source_type?: string;
  source_ref?: {
    year?: number | null;
    paper?: string;
    paper_key?: string;
    question_number?: number | null;
  };
  source_meta?: Record<string, unknown>;
  correct_label?: string;
  correct_text?: string;
  explanation: string;
  dict_support?: DictLink[];
  textbook_support?: TextbookRef[];
  option_analyses?: Array<{
    label: string;
    text: string;
    is_correct: boolean;
    analysis: string;
  }>;
}

interface ExamQuestionsPayload {
  built_at: string;
  challenge_bank: Record<QuestionType, BankItem[]>;
}

interface RuntimeManifestShard {
  file_name: string;
  size_bytes: number;
  sha256: string;
}

interface RuntimeManifestAsset {
  kind: "list" | "object";
  shards: RuntimeManifestShard[];
}

interface RuntimeManifest {
  built_at: string;
  asset_max_bytes: number;
  assets: Record<string, RuntimeManifestAsset>;
  stats: Record<string, number>;
}

interface DataQualitySummary {
  generated_at: string;
  source_ok: boolean;
  manifest_stats?: Record<string, unknown>;
  content: {
    term_count: number;
    core_term_count: number;
    secondary_term_count: number;
  };
  function: {
    term_count: number;
    core_term_count: number;
  };
  corpus: {
    textbook_doc_count: number;
    exam_doc_count: number;
    union_token_count: number;
  };
  runtime: {
    challenge_counts: Record<string, number>;
    issue_counts: Record<string, number>;
    answer_key_count: number;
    correct_label_distribution: Record<string, number>;
  };
}

interface RuntimeData {
  manifest: RuntimeManifest;
  termsFunction: TermRecord[];
  termsContent: TermRecord[];
  examQuestions: ExamQuestionsPayload;
  textbookArticleCatalog: TextbookArticleMeta[];
  textbookArticleBank: Record<string, { article: TextbookArticleMeta; items: BankItem[] }>;
  answerKeys: Record<string, AnswerKeyRecord>;
  textbookExamples: Record<string, TextbookRef[]>;
  dictLinks: Record<string, { revised_sense_links: DictLink[]; idiom_links: DictLink[] }>;
  termMap: Map<string, TermRecord>;
  dataQuality: DataQualitySummary | null;
}

interface ChallengePromptPayload {
  challengeId: string;
  questionType: QuestionType;
  kind: Kind;
  termKind?: "function_word" | "content_word";
  termId: string;
  termIds: string[];
  senseKey: string;
  priorityLevel?: string;
  sourceKind?: string;
  sourceLabel?: string;
  sourceTitle?: string;
  articleId?: string;
  articleTitle?: string;
  sourceMeta?: Record<string, unknown>;
  stem: string;
  sentence?: string;
  passage?: string;
  contextWindow?: string[];
  options: BankOption[];
  responseMode: "single_select" | "multi_select";
}

interface ChallengeAnswerPayload {
  label?: string;
  keys?: string[];
}

interface PlayerStateRow {
  session_id: string;
  kind: Kind;
  tier_index: number;
  highest_tier_index: number;
  rounds_played: number;
  perfect_rounds: number;
  total_answered: number;
  total_correct: number;
  perfect_streak: number;
  last_run_id: string | null;
  last_round_answered: number;
  last_round_correct: number;
  last_result: string;
  total_score: number;
  updated_at: string;
}

const DEV_SIGNING_SECRET = "local-dev-only-not-for-production";
const ROUND_SIZE = 10;
const ACTIVE_RUN_REUSE_MS = 12 * 60 * 60 * 1000;
const MIXED_KIND: Kind = "textbook_word";
const GAOKAO_KIND: Kind = "gaokao_mix";
const EXAM_TYPE_PRIORITY: Record<Kind, QuestionType[]> = {
  content_word: ["content_gloss"],
  function_word: ["xuci_pair_compare", "function_gloss"],
  textbook_word: [],
  gaokao_mix: ["content_gloss", "xuci_pair_compare", "function_gloss", "sentence_meaning", "function_profile"],
};
const TEXTBOOK_TYPE_PRIORITY: Record<Kind, QuestionType[]> = {
  content_word: ["sentence_meaning"],
  function_word: ["function_gloss"],
  textbook_word: ["sentence_meaning", "function_gloss"],
  gaokao_mix: [],
};
const ARTICLE_QUESTION_TYPES: QuestionType[] = ["sentence_meaning", "function_gloss"];
// v3：句意题（sentence_meaning）也归入 GAOKAO 题池，以容纳 24 卷北京卷真题中的句意辨析小题。
const GAOKAO_QUESTION_TYPES: QuestionType[] = ["content_gloss", "xuci_pair_compare", "function_gloss", "sentence_meaning", "function_profile"];
const BADGE_DEFS = [
  { key: "first-correct", title: "初鸣勋章", detail: "答对第一题" },
  { key: "streak-3", title: "三连破阵", detail: "连续答对 3 题" },
  { key: "review-tamer", title: "错题驯服者", detail: "清空当前错题追击" },
  { key: "article-first-clear", title: "篇目开卷", detail: "完成第一篇字词挑战" },
  { key: "article-perfect", title: "通篇无失", detail: "单篇字词挑战全对" },
  { key: "article-collector-3", title: "三篇连缀", detail: "完成 3 篇不同篇目字词挑战" },
  { key: "gaokao-first-clear", title: "高考入场", detail: "完成第一轮高考混编" },
  { key: "gaokao-perfect", title: "高考通关", detail: "高考混编一轮全对" },
  { key: "gaokao-collector-3", title: "高考三轮", detail: "完成 3 轮高考混编" },
];

const IDV_TIERS = [
  { tierIndex: 1, tierName: "工蜂", modeName: "常規排位" },
  { tierIndex: 2, tierName: "獵犬", modeName: "常規排位" },
  { tierIndex: 3, tierName: "馴鹿", modeName: "常規排位" },
  { tierIndex: 4, tierName: "猛獁", modeName: "常規排位" },
  { tierIndex: 5, tierName: "獅鷲", modeName: "常規排位" },
  { tierIndex: 6, tierName: "獨角獸", modeName: "常規排位" },
  { tierIndex: 7, tierName: "殿堂勇士", modeName: "殿堂模式" },
  { tierIndex: 8, tierName: "巔峰泰坦", modeName: "巔峰模式" },
] as const;

let runtimeCache: Promise<RuntimeData> | null = null;
let activityLogSchemaReady: Promise<void> | null = null;

export default {
  async fetch(request: Request, env: Env, ctx: ExecutionContext): Promise<Response> {
    const startedAt = Date.now();
    const url = new URL(request.url);
    let response: Response;
    if (url.pathname.endsWith(".bak")) {
      response = json({ error: "Not found" }, 404);
    } else if (url.pathname.startsWith("/api/")) {
      if (url.pathname === "/api/identity" || url.pathname === "/api/challenge/return" || url.pathname === "/api/challenge/draft") {
        // No activity logger, session upsert, synchronization or challenge creation on these reads.
        try {
          return await readCurrentView(request, env, url.pathname);
        } catch {
          return privateJson({ error: "Session unavailable" }, 503);
        }
      }
      response = await routeApi(request, env, url);
      if (["/api/bootstrap", "/api/challenge/answer", "/api/challenge/next", "/api/leaderboard"].includes(url.pathname)) {
        response.headers.set("Cache-Control", "private, no-store");
      }
    } else {
      response = await env.ASSETS.fetch(request);
    }
    if (ctx && typeof ctx.waitUntil === "function" && shouldLogActivity(url, request)) {
      ctx.waitUntil(recordUserActivity(request, env, response, startedAt));
    }
    return response;
  },
};

function shouldLogActivity(url: URL, request: Request): boolean {
  if (request.method.toUpperCase() === "OPTIONS") return false;
  if ((url.pathname === "/" || url.pathname === "/index.html") && (url.searchParams.get("return") === "1" || url.searchParams.has("draft"))) return false;
  if (url.pathname === "/api/bootstrap" || url.pathname === "/api/leaderboard") return false;
  if (url.pathname.startsWith("/api/challenge/") && request.headers.get("X-WY-View") === "public") return false;
  if (url.pathname.startsWith("/api/")) return true;
  return request.method.toUpperCase() === "GET" && (url.pathname === "/" || url.pathname.endsWith(".html"));
}

function auditText(value: unknown, limit = 500): string | null {
  if (value === null || value === undefined) return null;
  const text = String(value)
    .replace(/[\u0000-\u001F\u007F]+/g, " ")
    .replace(/\s+/g, " ")
    .trim();
  return text ? text.slice(0, limit) : null;
}

function auditHeader(request: Request, name: string, limit = 500): string | null {
  return auditText(request.headers.get(name), limit);
}

function auditCfText(request: Request, key: string, limit = 200): string | null {
  const value = (request as Request & { cf?: Record<string, unknown> }).cf?.[key];
  if (typeof value !== "string" && typeof value !== "number") return null;
  return auditText(String(value), limit);
}

function auditCfNumber(request: Request, key: string): number | null {
  const value = (request as Request & { cf?: Record<string, unknown> }).cf?.[key];
  if (typeof value === "number" && Number.isFinite(value)) return value;
  if (typeof value === "string") {
    const parsed = Number.parseInt(value, 10);
    return Number.isFinite(parsed) ? parsed : null;
  }
  return null;
}

function redactQuery(searchParams: URLSearchParams): string | null {
  const redacted = new URLSearchParams();
  for (const [key, value] of searchParams.entries()) {
    if (/token|secret|password|passwd|pwd|key|auth|code/i.test(key)) {
      redacted.set(key, "<redacted>");
    } else {
      redacted.set(key, value.slice(0, 300));
    }
  }
  const text = redacted.toString();
  return text ? text.slice(0, 2000) : null;
}

async function ensureActivityLogSchema(env: Env): Promise<void> {
  if (!activityLogSchemaReady) {
    activityLogSchemaReady = (async () => {
      await env.DB.prepare(
        `CREATE TABLE IF NOT EXISTS user_activity_logs (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          event_id TEXT NOT NULL UNIQUE,
          created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
          event_type TEXT NOT NULL,
          action TEXT NOT NULL,
          anon_session_id TEXT,
          auth_slug TEXT,
          auth_display_name TEXT,
          session_hash TEXT,
          device_id TEXT,
          device_id_hash TEXT,
          method TEXT NOT NULL,
          host TEXT,
          path TEXT NOT NULL,
          query_redacted TEXT,
          status INTEGER,
          duration_ms INTEGER,
          ip TEXT,
          ip_hash TEXT,
          true_client_ip TEXT,
          forwarded_for TEXT,
          cf_ray TEXT,
          cf_colo TEXT,
          cf_country TEXT,
          cf_region TEXT,
          cf_city TEXT,
          cf_timezone TEXT,
          cf_asn INTEGER,
          cf_as_organization TEXT,
          user_agent TEXT,
          accept_language TEXT,
          referer TEXT,
          origin TEXT,
          sec_ch_ua TEXT,
          sec_ch_ua_mobile TEXT,
          sec_ch_ua_platform TEXT,
          sec_fetch_site TEXT,
          sec_fetch_mode TEXT,
          sec_fetch_dest TEXT,
          content_type TEXT,
          content_length INTEGER,
          metadata_json TEXT NOT NULL DEFAULT '{}'
        )`
      ).run();
      await env.DB.prepare("CREATE INDEX IF NOT EXISTS idx_user_activity_logs_created_at ON user_activity_logs(created_at DESC)").run();
      await env.DB.prepare("CREATE INDEX IF NOT EXISTS idx_user_activity_logs_auth_created ON user_activity_logs(auth_slug, created_at DESC)").run();
      await env.DB.prepare("CREATE INDEX IF NOT EXISTS idx_user_activity_logs_anon_created ON user_activity_logs(anon_session_id, created_at DESC)").run();
      await env.DB.prepare("CREATE INDEX IF NOT EXISTS idx_user_activity_logs_ip_created ON user_activity_logs(ip, created_at DESC)").run();
    })().catch((error) => {
      activityLogSchemaReady = null;
      throw error;
    });
  }
  return activityLogSchemaReady;
}

async function recordUserActivity(request: Request, env: Env, response: Response, startedAt: number): Promise<void> {
  try {
    await ensureActivityLogSchema(env);
    const url = new URL(request.url);
    const identity = await studyIdentity(request, env, true);
    const auth = identity?.auth;
    const forwardedFor = auditHeader(request, "X-Forwarded-For", 500);
    const ip = auditHeader(request, "CF-Connecting-IP", 200)
      || auditHeader(request, "True-Client-IP", 200)
      || (forwardedFor ? forwardedFor.split(",")[0]?.trim() || null : null);
    const deviceId = auditHeader(request, "X-WY-Device-Id", 128);
    const secret = getSigningSecret(env, request);
    const contentLengthRaw = request.headers.get("Content-Length");
    const contentLength = contentLengthRaw ? Number.parseInt(contentLengthRaw, 10) : null;
    const safeContentLength = Number.isFinite(contentLength || NaN) ? contentLength : null;
    const eventType = url.pathname.startsWith("/api/") ? "api.request" : "page.view";
    const action = `${request.method.toUpperCase()} ${url.pathname}`;

    await env.DB.prepare(
      `INSERT INTO user_activity_logs (
        event_id, event_type, action, anon_session_id, auth_slug, auth_display_name,
        session_hash, device_id, device_id_hash,
        method, host, path, query_redacted, status, duration_ms,
        ip, ip_hash, true_client_ip, forwarded_for,
        cf_ray, cf_colo, cf_country, cf_region, cf_city, cf_timezone, cf_asn, cf_as_organization,
        user_agent, accept_language, referer, origin,
        sec_ch_ua, sec_ch_ua_mobile, sec_ch_ua_platform, sec_fetch_site, sec_fetch_mode, sec_fetch_dest,
        content_type, content_length, metadata_json
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
    ).bind(
      crypto.randomUUID(),
      eventType,
      action,
      identity?.ownerId || null,
      auth?.user.slug || null,
      auth?.user.displayName || null,
      auth ? (await sha256Hex(`wy-session:${identity?.view}:${secret}`)).slice(0, 32) : null,
      deviceId,
      deviceId ? (await sha256Hex(`wy-device:${deviceId}:${secret}`)).slice(0, 32) : null,
      request.method.toUpperCase(),
      auditHeader(request, "Host", 200),
      url.pathname,
      redactQuery(url.searchParams),
      response.status,
      Math.max(0, Date.now() - startedAt),
      ip,
      ip ? (await sha256Hex(`wy-ip:${ip}:${secret}`)).slice(0, 32) : null,
      auditHeader(request, "True-Client-IP", 200),
      forwardedFor,
      auditHeader(request, "CF-Ray", 200),
      auditCfText(request, "colo", 80),
      auditCfText(request, "country", 80) || auditHeader(request, "CF-IPCountry", 80),
      auditCfText(request, "region", 120) || auditCfText(request, "regionCode", 80),
      auditCfText(request, "city", 120),
      auditCfText(request, "timezone", 120),
      auditCfNumber(request, "asn"),
      auditCfText(request, "asOrganization", 200),
      auditHeader(request, "User-Agent", 1200),
      auditHeader(request, "Accept-Language", 500),
      auditHeader(request, "Referer", 1000),
      auditHeader(request, "Origin", 500),
      auditHeader(request, "Sec-CH-UA", 500),
      auditHeader(request, "Sec-CH-UA-Mobile", 80),
      auditHeader(request, "Sec-CH-UA-Platform", 200),
      auditHeader(request, "Sec-Fetch-Site", 80),
      auditHeader(request, "Sec-Fetch-Mode", 80),
      auditHeader(request, "Sec-Fetch-Dest", 80),
      auditHeader(request, "Content-Type", 300),
      safeContentLength,
      JSON.stringify({ siteKey: env.SITE_KEY || "wy" })
    ).run();
  } catch (error) {
    console.warn("user activity log failed", error);
  }
}

function privateJson(payload: unknown, status = 200): Response {
  const response = json(payload, status);
  response.headers.set("Cache-Control", "private, no-store");
  return response;
}

// The UC context is derived by UC from its authenticated immutable user id.
// Neither a browser field, a display slug nor a device session can select records.
class IdentityUnavailable extends Error {}

async function studyIdentity(request: Request, env: Env, profile = false) {
  const sessions = (request.headers.get("Cookie") || "").split(";")
    .map(part => part.trim()).filter(part => part.startsWith("bdfz_uc_session="));
  if (!sessions.length) return { ownerId: "", view: "public", auth: null };
  if (sessions.length !== 1 || !sessions[0].slice("bdfz_uc_session=".length)) return null;
  const cookieHeader = sessions[0];
  try {
    const response = await fetch(new URL("/api/learning-operations?context=1", env.USER_CENTER_ORIGIN), {
      method: "GET", headers: { Cookie: cookieHeader, "Cache-Control": "no-store" }, redirect: "manual", signal: AbortSignal.timeout(8000),
    });
    if (response.status === 408 || response.status === 429 || response.status >= 500) throw new IdentityUnavailable();
    if (!response.ok) return null;
    const ctx = await response.json<{ ok: boolean; schemaVersion: string; scope: string }>();
    if (ctx?.ok !== true || ctx.schemaVersion !== "bdfz-learning-operation-v1" ||
        typeof ctx.scope !== "string" || !/^[a-f0-9]{64}$/.test(ctx.scope)) throw new IdentityUnavailable();
    const ownerId = "wy2:" + await sha256Hex("wy-owner-v2:" + ctx.scope);
    // The session marker rotates on re-login. Only the stable owner is stored.
    const proof = await signToken(env, request, { type: "wy-view", ownerId, cookieHeader });
    const auth = profile ? await getAuthContext(request, env) : null;
    if (profile && !auth) return null;
    return { ownerId, view: proof.split(".")[1], auth };
  } catch {
    throw new IdentityUnavailable();
  }
}

async function studyAccess(request: Request, env: Env, allowPublic = false) {
  const identity = await studyIdentity(request, env, true);
  if (!identity || (!allowPublic && !identity.auth)) return privateJson({ error: "請登入後再練習" }, 401);
  const expected = request.headers.get("X-WY-View");
  if ((!allowPublic || expected !== null) && expected !== identity.view) {
    return privateJson({ error: "Session changed" }, 409);
  }
  return identity;
}

async function readCurrentView(request: Request, env: Env, path: string): Promise<Response> {
  if (request.method !== "GET") return privateJson({}, 405);
  const identity = await studyIdentity(request, env);
  if (!identity) return privateJson({ error: "無法確認登入狀態" }, 401);
  const { ownerId, view } = identity;
  if (path === "/api/identity") return privateJson({ view });
  if (!ownerId) return privateJson({ error: "請登入後查閱" }, 401);
  const expected = request.headers.get("X-WY-View");
  if (expected && expected !== view) return privateJson({}, 409);
  if (path === "/api/challenge/draft") {
    if (expected !== view) return privateJson({}, 409);
    const id = new URL(request.url).searchParams.get("id") || "";
    const row = await env.DB.prepare(
      "SELECT run_id, prompt_json FROM challenge_items WHERE id = ? AND session_id = ? AND answered_at IS NULL"
    ).bind(id, ownerId).first<{ run_id: string; prompt_json: string }>();
    const run = row && await getRun(env, row.run_id, ownerId);
    if (!row || !run || run.status !== "active") return privateJson({ error: "請核對作答紀錄" }, 404);
    const answerToken = await signToken(env, request, {
      type: "answer", sid: ownerId, rid: row.run_id, iid: id, exp: Math.floor(Date.now() / 1000) + 600,
    });
    return privateJson({ view, run: summarizeRun(run), item: { id, prompt: safeParseObject(row.prompt_json), answerToken } });
  }
  const cursor = new URL(request.url).searchParams.get("before");
  if (cursor && !/^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\|[a-zA-Z0-9_-]{1,100}$/.test(cursor)) {
    return privateJson({}, 400);
  }
  const [stamp, id] = cursor?.split("|") || ["", ""];
  const { results } = await env.DB.prepare(
    `SELECT id, run_id, kind, prompt_json, answer_json, submitted_answer_json, correct, score, answered_at
     FROM challenge_items WHERE session_id = ? AND answered_at IS NOT NULL
       AND (? = '' OR (answered_at, id) < (?, ?))
     ORDER BY answered_at DESC, id DESC LIMIT 21`
  ).bind(ownerId, stamp, stamp, id).all<Record<string, unknown>>();
  const rows = results.slice(0, 20).map(row => {
    const stored = safeParseObject(row.submitted_answer_json);
    return {
      id: row.id, kind: row.kind, at: row.answered_at,
      prompt: safeParseObject(row.prompt_json), submitted: { label: stored.label, keys: stored.keys },
      answer: safeParseObject(row.answer_json), correct: Number(row.correct) === 1, score: row.score,
      feedback: stored.feedback || null,
    };
  });
  const last = rows.at(-1);
  const progress = await env.DB.prepare(
    `SELECT COUNT(*) AS answered, COUNT(DISTINCT run_id) AS runs,
            COALESCE(SUM(correct), 0) AS correct
     FROM challenge_items WHERE session_id = ? AND answered_at IS NOT NULL`
  ).bind(ownerId).first();
  const pending = await env.DB.prepare(
    "SELECT id FROM challenge_items WHERE session_id = ? AND answered_at IS NULL"
  ).bind(ownerId).all<{ id: string }>();
  return privateJson({ view, ownerId, rows, progress, pending: pending.results.map(row => row.id),
    before: results.length > rows.length && last ? last.at + "|" + last.id : null });
}

async function routeApi(request: Request, env: Env, url: URL): Promise<Response> {
  try {
    const path = url.pathname;
    const method = request.method.toUpperCase();
    if (method === "GET" && path === "/api/bootstrap") return await handleBootstrap(request, env);
    if (method === "GET" && path === "/api/challenge/next") return await handleChallengeNext(request, env, url);
    if (method === "POST" && path === "/api/challenge/answer") return await handleChallengeAnswer(request, env);
    if (method === "GET" && path.startsWith("/api/term/")) return await handleTerm(request, env, path.slice("/api/term/".length));
    if (method === "GET" && path === "/api/leaderboard") return await handleLeaderboard(request, env, url);
    if (method === "POST" && path === "/api/report/finalize") return await handleReportFinalize(request, env);
    if (method === "GET" && path.startsWith("/api/report/")) return await handleReportGet(request, env, path.slice("/api/report/".length), url);
    if (method === "POST" && path === "/api/feedback") return await handleFeedbackSubmit(request, env);
    if ((method === "GET" || method === "HEAD") && path.startsWith("/api/feedback/file/")) {
      return await handleFeedbackFile(request, env, path.slice("/api/feedback/file/".length));
    }
    return json({ error: "Not found" }, 404);
  } catch (error) {
    if (error instanceof IdentityUnavailable) return privateJson({ error: "暫時無法核對帳號，請稍後再試。" }, 503);
    console.error("api error", error);
    return json({ error: "Internal error" }, 500);
  }
}

async function handleBootstrap(request: Request, env: Env): Promise<Response> {
  const runtime = await loadRuntime(env, request);
  const owner = await studyAccess(request, env, true);
  if (owner instanceof Response) return owner;
  const { auth, view } = owner;
  const gaokaoState = await getPlayerState(env, owner.ownerId, GAOKAO_KIND, true);
  const mixedState = await getPlayerState(env, owner.ownerId, MIXED_KIND, true);
  const contentState = await getPlayerState(env, owner.ownerId, "content_word", true);
  const functionState = await getPlayerState(env, owner.ownerId, "function_word", true);
  const leaderboard = await loadLeaderboard(env, GAOKAO_KIND, owner.ownerId);
  const manifestStats = runtime.dataQuality?.manifest_stats || {};
  const response = json(
    {
      ok: true,
      view,
      site: {
        siteKey: env.SITE_KEY,
        title: env.SITE_TITLE,
        turnstileEnabled: env.TURNSTILE_ENABLED === "1",
        turnstileSiteKey: env.TURNSTILE_SITE_KEY || "",
      },
      auth: auth
        ? {
            authenticated: true,
            user: { displayName: auth.user.displayName, slug: auth.user.slug },
          }
        : { authenticated: false, user: null },
      player: {
        ownerId: owner.ownerId,
        gaokao: summarizePlayerState(gaokaoState),
        mixed: summarizePlayerState(mixedState),
        content: summarizePlayerState(contentState),
        function: summarizePlayerState(functionState),
      },
      stats: {
        articleCount: runtime.textbookArticleCatalog.length,
        mixedChallenges: runtime.textbookArticleCatalog.reduce(
          (sum, article) => sum + Number(article.challenge_count || 0),
          0
        ),
        gaokaoMixedChallenges: GAOKAO_QUESTION_TYPES.reduce(
          (sum, questionType) =>
            sum +
            (runtime.examQuestions.challenge_bank[questionType]?.filter((item) => String(item.source_kind || "") === "exam")
              .length || 0),
          0
        ),
        functionTerms: runtime.termsFunction.length,
        contentTerms: runtime.termsContent.length,
        textbookNotes: Number(manifestStats["textbook_notes"] || 0),
        textbookContentNotes: Number(manifestStats["textbook_content_notes"] || 0),
        textbookFunctionNotes: Number(manifestStats["textbook_function_notes"] || 0),
        textbookArticleChallenges: Number(manifestStats["textbook_article_challenges"] || 0),
        functionChallenges: ["xuci_pair_compare", "function_gloss"].reduce(
          (sum, questionType) => sum + (runtime.examQuestions.challenge_bank[questionType as QuestionType]?.length || 0),
          0
        ),
        contentChallenges: [...EXAM_TYPE_PRIORITY.content_word, ...TEXTBOOK_TYPE_PRIORITY.content_word].reduce(
          (sum, questionType) => sum + (runtime.examQuestions.challenge_bank[questionType]?.length || 0),
          0
        ),
        validatedFunctionTerms: runtime.termsFunction.filter((term) => !term.needs_manual_review).length,
        validatedContentTerms: runtime.termsContent.filter((term) => !term.needs_manual_review).length,
      },
      articles: runtime.textbookArticleCatalog,
      dataQuality: runtime.dataQuality,
      leaderboard,
    },
    200
  );
  return response;
}

function buildPrompt(bankItem: BankItem, kind: Kind, runArticleId: string): ChallengePromptPayload {
  const senseKey = buildSenseKey(bankItem);
  const prompt: ChallengePromptPayload = {
    challengeId: bankItem.challenge_id,
    questionType: bankItem.question_type,
    kind,
    termKind: (bankItem.source_meta?.term_kind || bankItem.term_kind || bankItem.kind) as "function_word" | "content_word",
    termId: bankItem.term_id,
    termIds: bankItem.term_ids && bankItem.term_ids.length ? bankItem.term_ids : [bankItem.term_id],
    senseKey,
    priorityLevel: bankItem.priority_level,
    sourceKind: bankItem.source_kind,
    sourceLabel: bankItem.source_label,
    sourceTitle: bankItem.source_title,
    articleId: cleanString(String(bankItem.article_id || bankItem.source_meta?.article_id || runArticleId || ""), 120),
    articleTitle: cleanString(String(bankItem.article_title || bankItem.source_meta?.article_title || bankItem.source_title || ""), 120),
    sourceMeta: bankItem.source_meta,
    stem: bankItem.stem,
    sentence: bankItem.sentence,
    passage: bankItem.passage,
    contextWindow: bankItem.context_window || [],
    options: bankItem.options,
    responseMode: bankItem.response_mode || "single_select",
  };
  return prompt;
}

async function guestQuestion(request: Request, env: Env, url: URL, runtime: RuntimeData): Promise<Response> {
  const kind = canonicalKind(url.searchParams.get("kind"));
  const article = cleanString(url.searchParams.get("articleId"), 120);
  const pool = kind === MIXED_KIND
    ? (runtime.textbookArticleBank[article]?.items || []).filter(item => ARTICLE_QUESTION_TYPES.includes(item.question_type))
    : kind === GAOKAO_KIND ? GAOKAO_QUESTION_TYPES.flatMap(type => runtime.examQuestions.challenge_bank[type] || [])
      .filter(item => item.source_kind === "exam") : [];
  const available = pool.filter(item => runtime.answerKeys[item.challenge_id]);
  const index = Number(url.searchParams.get("index")) >>> 0;
  const item = available[index % available.length];
  if (!item) return privateJson({ error: "暫無練習題" }, 404);
  const id = crypto.randomUUID();
  const answerToken = await signToken(env, request, {
    type: "guest-item", iid: id, challenge: item.challenge_id, mode: item.response_mode || "single_select",
    exp: Math.floor(Date.now() / 1000) + 600,
  });
  return privateJson({ view: "public", item: { id, prompt: buildPrompt(item, kind, article), answerToken } });
}

async function handleChallengeNext(request: Request, env: Env, url: URL): Promise<Response> {
  const runtime = await loadRuntime(env, request);
  const owner = await studyAccess(request, env, true);
  if (owner instanceof Response) return owner;
  if (!request.headers.get("X-WY-View")) return privateJson({}, 409);
  const { auth } = owner;
  if (!auth) return guestQuestion(request, env, url, runtime);
  await upsertOwnerSession(env, owner.ownerId, auth.user.slug, auth.user.displayName || auth.user.slug);

  const kind = canonicalKind(url.searchParams.get("kind"));
  const mode = canonicalMode(url.searchParams.get("mode"));
  const requestedArticleId = cleanString(url.searchParams.get("articleId"), 120);
  const requestedRunId = cleanString(url.searchParams.get("runId"), 80);
  let runId = requestedRunId;
  let runRow = runId ? await getRun(env, runId, owner.ownerId) : null;
  const activeArticleId =
    requestedArticleId ||
    cleanString(runRow?.target_key, 120) ||
    cleanString(url.searchParams.get("targetKey"), 120);
  const articleMeta =
    kind === MIXED_KIND && activeArticleId
      ? runtime.textbookArticleCatalog.find((item) => item.article_id === activeArticleId) || null
      : null;
  if (!runRow) {
    runRow = await findActiveRun(env, owner.ownerId, kind, mode, kind === MIXED_KIND ? "article" : "", activeArticleId);
    if (runRow && !requestedRunId && !isReusableActiveRun(runRow) &&
        !(await getLatestPendingRunItem(env, String(runRow.id), owner.ownerId))) {
      await retireRun(env, String(runRow.id || ""), owner.ownerId);
      runRow = null;
    }
    runId = runRow ? String(runRow.id || "") : "";
  }
  const runArticleId = cleanString(runRow?.target_key, 120) || activeArticleId;
  if (kind === MIXED_KIND && mode === "ladder" && !runArticleId) {
    return json({ error: "articleId required" }, 400);
  }
  const playerState = await getPlayerState(env, owner.ownerId, kind);
  if (!runRow) {
    const articleTargetCount =
      kind === MIXED_KIND
        ? Math.max(1, Math.min(ROUND_SIZE, Number(articleMeta?.challenge_count || 0) || ROUND_SIZE))
        : ROUND_SIZE;
    const targetCount =
      mode === "review"
        ? Math.min(ROUND_SIZE, await countPendingReview(env, owner.ownerId, kind))
        : articleTargetCount;
    if (mode === "review" && targetCount <= 0) {
      return json(
        {
          ok: true,
          run: null,
          item: null,
          roundCompleted: true,
          round: {
            mode,
            answeredCount: 0,
            correctCount: 0,
            targetCount: 0,
            reviewAvailable: false,
            reviewCount: 0,
            promoted: false,
            perfect: false,
            fromTier: getTierInfo(playerState.tier_index),
            toTier: getTierInfo(playerState.tier_index),
          },
          player: summarizePlayerState(playerState),
        },
        200
      );
    }
    runId = crypto.randomUUID();
    const sourceRunId = cleanString(url.searchParams.get("sourceRunId"), 80) || null;
    await env.DB.prepare(
      `INSERT INTO challenge_runs (id, session_id, kind, mode, status, started_at, updated_at, target_count, source_run_id, target_scope, target_key, target_label)
       VALUES (?, ?, ?, ?, 'active', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, ?, ?, ?, ?, ?)`
    )
      .bind(
        runId,
        owner.ownerId,
        kind,
        mode,
        targetCount,
        sourceRunId,
        kind === MIXED_KIND ? "article" : "",
        kind === MIXED_KIND ? runArticleId : "",
        kind === MIXED_KIND ? cleanString(articleMeta?.title || articleMeta?.manifest_title || "", 120) : ""
      )
      .run();
    runRow = await getRun(env, runId, owner.ownerId);
  }
  if (!runRow) {
    return json({ error: "Unable to establish challenge run" }, 500);
  }
  if (Number(runRow.answered_count || 0) >= getRunTargetCount(runRow) || String(runRow.status || "") === "finished") {
    return json(
      {
        ok: true,
        run: summarizeRun(runRow),
        item: null,
        roundCompleted: true,
        player: summarizePlayerState(playerState),
      },
      200
    );
  }

  const pendingItem = await getLatestPendingRunItem(env, runId, owner.ownerId);
  if (pendingItem) {
    const answerToken = await signToken(env, request, {
      type: "answer",
      sid: owner.ownerId,
      rid: runId,
      iid: pendingItem.id,
      exp: Math.floor(Date.now() / 1000) + 10 * 60,
    });
    const pendingResponse = json(
      {
        ok: true,
        run: summarizeRun(runRow),
        item: {
          id: pendingItem.id,
          prompt: pendingItem.prompt,
          answerToken,
        },
        roundCompleted: false,
        player: summarizePlayerState(playerState),
      },
      200
    );
    return pendingResponse;
  }

  const usedChallengeIds = await listRunChallengeIds(env, runId, owner.ownerId);
  const historicalChallengeIds =
    mode === "review" ? new Set<string>() : await listHistoricalChallengeIds(env, owner.ownerId, kind, runId);
  const reviewTargets = mode === "review" ? await listPendingReviewTargets(env, owner.ownerId, kind) : [];
  const lastPrompt = await getLastRunPrompt(env, runId, owner.ownerId);
  const bankItem = selectBankItem(
    runtime,
    owner.ownerId,
    runRow,
    kind,
    mode,
    playerState,
    usedChallengeIds,
    historicalChallengeIds,
    reviewTargets,
    lastPrompt,
    runArticleId
  );
  if (!bankItem) {
    if (mode === "review" && String(runRow.status || "") === "active") {
      const roundSummary = await finalizeRound(env, owner.ownerId, runRow);
      if (!roundSummary) return privateJson({ error: "本局進度已變更，請重新核對" }, 409);
      const finalizedRun = await getRun(env, runId, owner.ownerId);
      const finalizedPlayer = await getPlayerState(env, owner.ownerId, kind);
      const reportInfo = finalizedRun
        ? await finalizeRunReport(env, owner.ownerId, finalizedRun, auth, auth?.cookieHeader || "")
        : null;
      return json(
        {
          ok: true,
          run: finalizedRun ? summarizeRun(finalizedRun) : summarizeRun(runRow),
          item: null,
          roundCompleted: true,
          round: roundSummary,
          player: summarizePlayerState(finalizedPlayer),
          report: reportInfo,
        },
        200
      );
    }
    return json({ error: "No challenge item available" }, 404);
  }
  const answerKey = runtime.answerKeys[bankItem.challenge_id];
  if (!answerKey?.correct_label) {
    return json({ error: `Missing answer key for ${bankItem.challenge_id}` }, 500);
  }

  const prompt = buildPrompt(bankItem, kind, runArticleId);
  const senseKey = prompt.senseKey;
  const answer: BankAnswer = { label: answerKey.correct_label };
  const itemId = crypto.randomUUID();
  await env.DB.prepare(
    `INSERT INTO challenge_items (id, run_id, session_id, question_type, kind, term_id, term_ids_json, sense_key, prompt_json, answer_json)
     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
  )
    .bind(
      itemId,
      runId,
      owner.ownerId,
      prompt.questionType,
      kind,
      prompt.termId,
      JSON.stringify(prompt.termIds),
      senseKey,
      JSON.stringify(prompt),
      JSON.stringify(answer)
    )
    .run();

  const answerToken = await signToken(
    env,
    request,
      {
        type: "answer",
        sid: owner.ownerId,
        rid: runId,
        iid: itemId,
        exp: Math.floor(Date.now() / 1000) + 10 * 60,
      }
  );

  const response = json(
    {
      ok: true,
      run: summarizeRun(runRow),
      item: {
        id: itemId,
        prompt,
        answerToken,
      },
      roundCompleted: false,
      player: summarizePlayerState(playerState),
    },
    200
  );
  return response;
}

async function handleChallengeAnswer(request: Request, env: Env): Promise<Response> {
  const runtime = await loadRuntime(env, request);
  const owner = await studyAccess(request, env, true);
  if (owner instanceof Response) return owner;
  if (!request.headers.get("X-WY-View")) return privateJson({}, 409);
  const { auth, view } = owner;
  const ipHash = await sha256Hex(request.headers.get("CF-Connecting-IP") || "");
  if (auth && !(await enforceRateLimit(env, owner.ownerId, auth?.user.slug || "", ipHash))) {
    return json({ error: "Too many submissions. Wait a moment and try again." }, 429);
  }

  const body = (await request.json().catch(() => null)) as Record<string, unknown> | null;
  if (!body) {
    return json({ error: "Invalid JSON body" }, 400);
  }
  const answerToken = cleanString(body.answerToken, 1200);
  const submitted = normalizeSubmittedAnswer(body.answer);
  if (!answerToken || !submitted) {
    return json({ error: "answerToken and answer are required" }, 400);
  }
  const tokenPayload = await verifyToken(env, request, answerToken);
  if (!auth) {
    if (tokenPayload?.type !== "guest-item") return privateJson({ error: "練習已過期" }, 400);
    const answerKey = runtime.answerKeys[String(tokenPayload.challenge)];
    if (!answerKey) return privateJson({}, 404);
    const correctAnswer = { label: answerKey.correct_label };
    const correct = evaluateAnswer(tokenPayload.mode === "multi_select" ? "multi_select" : "single_select", correctAnswer, submitted);
    return privateJson({ view, itemId: tokenPayload.iid, result: { correct, correctAnswer, submittedAnswer: submitted, answerKey } });
  }
  if (
    !tokenPayload ||
    tokenPayload.type !== "answer" ||
    tokenPayload.sid !== owner.ownerId ||
    typeof tokenPayload.rid !== "string" ||
    typeof tokenPayload.iid !== "string"
  ) {
    await logAbuseEvent(env, owner.ownerId, auth?.user.slug || "", ipHash, "invalid_answer_token", {
      answerTokenPresent: Boolean(answerToken),
    });
    return json({ error: "Invalid or expired answer token" }, 401);
  }

  const row = await env.DB.prepare(
    `SELECT id, run_id, question_type, kind, sense_key, prompt_json, answer_json, submitted_answer_json, correct, score, answered_at
     FROM challenge_items WHERE id = ? AND run_id = ? AND session_id = ?`
  )
    .bind(tokenPayload.iid, tokenPayload.rid, owner.ownerId)
    .first<Record<string, unknown>>();
  if (!row) {
    return json({ error: "Challenge item not found" }, 404);
  }

  const prompt = safeParseObject(row.prompt_json) as unknown as ChallengePromptPayload;
  const answer = safeParseObject(row.answer_json) as unknown as BankAnswer;
  const previous = safeParseObject(row.submitted_answer_json);
  const snapshot = previous.feedback as AnswerKeyRecord | undefined;
  const answerKey = row.answered_at ? snapshot : runtime.answerKeys[prompt.challengeId];
  if (row.answered_at && !answerKey) return privateJson({ error: "請至作答紀錄查閱原判" }, 422);
  if (!answerKey || answer.label !== answerKey.correct_label) {
    return privateJson({ error: "此題已更新，原草稿保留，未評分" }, 422);
  }
  if (row.answered_at) {
    const storedSubmitted = normalizeSubmittedAnswer(previous) || {};
    const relevantTermIds = resolveRelevantTermIds(prompt, answer, storedSubmitted);
    const run = await getRun(env, String(row.run_id), owner.ownerId);
    const playerState = await getPlayerState(env, owner.ownerId, String(row.kind || prompt.kind || "content_word") as Kind, true);
    const pendingReviewCount = await countPendingReview(env, owner.ownerId, String(row.kind || prompt.kind || "content_word") as Kind);
    return json(
      {
        ok: true,
        view, itemId: row.id, alreadyAnswered: true,
        result: {
          correct: Number(row.correct || 0) === 1,
          scoreDelta: Number(row.score || 0),
          encouragingFeedback: "",
          explanation: answerKey.explanation,
          pendingReviewCount,
          relatedTerms: relevantTermIds,
          correctAnswer: answer,
          submittedAnswer: storedSubmitted,
          answerKey,
        },
        run: run ? summarizeRun(run) : null,
        badges: [],
        roundCompleted: false,
        round: null,
        player: summarizePlayerState(playerState),
        report: null,
      },
      200
    );
  }
  const correct = evaluateAnswer(prompt.responseMode, answer, submitted);
  const relevantTermIds = resolveRelevantTermIds(prompt, answer, submitted);
  const scoreDelta = scoreForAnswer(prompt.questionType, correct);

  const itemKind = String(row.kind || prompt.kind || "content_word") as Kind;
  const saved = await commitAnswer(env, {
    sessionId: owner.ownerId, runId: String(row.run_id), itemId: String(row.id), kind: itemKind,
    senseKey: String(row.sense_key), questionType: String(row.question_type), reviewType: prompt.questionType,
    termIds: relevantTermIds, correct, scoreDelta, stored: JSON.stringify({ ...submitted, feedback: answerKey }),
  });
  if (!saved) return privateJson({ error: "請至作答紀錄核對，勿重送" }, 422);

  const { run, badges: newlyUnlocked } = saved;
  const pendingReviewCount = await countPendingReview(env, owner.ownerId, itemKind);
  const playerState = await getPlayerState(env, owner.ownerId, itemKind, true);
  const roundSummary = saved.round ? summarizeRound(saved.round, pendingReviewCount) : null;
  // Reports use R2 and the external sync outbox. Only the winning final answer can initiate them.
  const reportInfo = roundSummary
    ? await finalizeRunReport(env, owner.ownerId, run, auth, auth?.cookieHeader || "")
    : null;

  return json(
    {
      ok: true,
      view, itemId: row.id,
      result: {
        correct,
        scoreDelta,
        encouragingFeedback: correct
          ? pickEncouragement(true, prompt.questionType)
          : pickEncouragement(false, prompt.questionType),
        explanation: answerKey.explanation,
        pendingReviewCount,
        relatedTerms: relevantTermIds,
        correctAnswer: answer,
        submittedAnswer: submitted,
        answerKey,
      },
      run: run ? summarizeRun(run) : null,
      badges: newlyUnlocked,
      roundCompleted: Boolean(roundSummary),
      round: roundSummary,
      player: playerState ? summarizePlayerState(playerState) : null,
      report: reportInfo,
    },
    200
  );
}

async function handleTerm(request: Request, env: Env, rawTermId: string): Promise<Response> {
  const runtime = await loadRuntime(env, request);
  const termId = decodeURIComponent(rawTermId);
  const term = runtime.termMap.get(termId);
  if (!term) {
    return json({ error: "Term not found" }, 404);
  }
  const relatedCounts = buildRelatedChallengeCounts(runtime, termId);
  return json(
    {
      ok: true,
      term,
      relatedCounts,
      textbookRefs: runtime.textbookExamples[termId] || term.textbook_refs,
      dictLinks: runtime.dictLinks[termId] || {
        revised_sense_links: term.dict_refs,
        idiom_links: term.idiom_refs,
      },
    },
    200
  );
}

async function handleLeaderboard(request: Request, env: Env, url: URL): Promise<Response> {
  const owner = await studyAccess(request, env, true);
  if (owner instanceof Response) return owner;
  const kind = canonicalKind(url.searchParams.get("kind"));
  const limit = clampNumber(Number(url.searchParams.get("limit") || 10), 1, 30);
  const response = json(await loadLeaderboard(env, kind, owner.ownerId, limit), 200);
  return response;
}

async function handleReportFinalize(request: Request, env: Env): Promise<Response> {
  const owner = await studyAccess(request, env);
  if (owner instanceof Response) return owner;
  const { auth } = owner;
  const body = (await request.json().catch(() => null)) as Record<string, unknown> | null;
  const runId = cleanString(body?.runId, 80);
  if (!runId) {
    return json({ error: "runId required" }, 400);
  }
  const run = await getRun(env, runId, owner.ownerId);
  if (!run) {
    return json({ error: "Run not found" }, 404);
  }
  if (run.report_id) {
    const existing = await buildExistingReportResponse(env, owner.ownerId, String(run.report_id));
    if (existing) {
      return json(
        {
          ok: true,
          ...existing,
          reused: true,
        },
        200
      );
    }
  }
  const items = await listRunItems(env, runId, owner.ownerId);
  if (!items.length) {
    return json({ error: "Run has no answered items yet" }, 400);
  }

  const reportId = crypto.randomUUID();
  const accuracy = Number(run.answered_count) > 0 ? Number(run.correct_count) / Number(run.answered_count) : 0;
  const pendingReviewCount = await countPendingReview(env, owner.ownerId);
  const mistakeTerms = collectMistakeTerms(items);
  const newMasteredTerms = await listMasteredTerms(env, owner.ownerId);
  const reportJsonPayload = {
    report_id: reportId,
    kind: String(run.kind),
    mode: String(run.mode),
    started_at: String(run.started_at),
    finished_at: new Date().toISOString(),
    score: Number(run.score),
    accuracy,
    mistake_terms: mistakeTerms,
    new_mastered_terms: newMasteredTerms.slice(0, 20),
    queue_after_run: pendingReviewCount,
    download_files: {
      markdown: `/api/report/${reportId}?format=markdown`,
      json: `/api/report/${reportId}?format=json`,
    },
  };
  const reportMarkdown = buildReportMarkdown(run, items, reportJsonPayload);
  const reportJson = JSON.stringify(reportJsonPayload, null, 2);
  const reportMarkdownKey = `reports/${reportId}/report.md`;
  const reportJsonKey = `reports/${reportId}/report.json`;

  await env.REPORTS.put(reportMarkdownKey, reportMarkdown, {
    httpMetadata: { contentType: "text/markdown; charset=utf-8" },
  });
  await env.REPORTS.put(reportJsonKey, reportJson, {
    httpMetadata: { contentType: "application/json; charset=utf-8" },
  });

  await env.DB.prepare(
    `INSERT INTO session_reports
     (id, run_id, session_id, kind, mode, score, accuracy, summary_markdown, summary_json, report_markdown_key, report_json_key, content_hash, started_at, finished_at)
     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
  )
    .bind(
      reportId,
      runId,
      owner.ownerId,
      String(run.kind),
      String(run.mode),
      Number(run.score),
      accuracy,
      reportMarkdown.slice(0, 1200),
      JSON.stringify({ mistake_terms: mistakeTerms, queue_after_run: pendingReviewCount }),
      reportMarkdownKey,
      reportJsonKey,
      await sha256Hex(reportMarkdown + reportJson),
      String(run.started_at),
      reportJsonPayload.finished_at
    )
    .run();

  await env.DB.prepare(
    `UPDATE challenge_runs
     SET status = 'finished', finished_at = ?, updated_at = ?, report_id = ?
     WHERE id = ? AND session_id = ?`
  )
    .bind(reportJsonPayload.finished_at, reportJsonPayload.finished_at, reportId, runId, owner.ownerId)
    .run();

  if (auth) {
    const progressId = await queueSyncEvent(env, owner.ownerId, auth.user.slug, "progress_sync", buildProgressSyncPayload(run, accuracy));
    const eventId = await queueSyncEvent(
      env,
      owner.ownerId,
      auth.user.slug,
      "mastery_report",
      buildMasterySyncPayload(run, accuracy, reportId)
    );
    await flushSyncOutbox(env, owner.ownerId, auth.user.slug, auth.cookieHeader, [progressId, eventId]);
  }

  return json(
    {
      ok: true,
      reportId,
      markdownUrl: `/api/report/${reportId}?format=markdown`,
      jsonUrl: `/api/report/${reportId}?format=json`,
      summary: reportJsonPayload,
    },
    200
  );
}

async function handleReportGet(request: Request, env: Env, reportId: string, url: URL): Promise<Response> {
  const owner = await studyAccess(request, env, true);
  if (owner instanceof Response) return owner;
  const { auth } = owner;
  if (!auth) return privateJson({}, 401);
  const report = await env.DB.prepare(
    `SELECT id, session_id, report_markdown_key, report_json_key, download_count
     FROM session_reports WHERE id = ? AND session_id = ?`
  )
    .bind(reportId, owner.ownerId)
    .first<Record<string, unknown>>();
  if (!report) {
    return json({ error: "Report not found" }, 404);
  }

  const format = cleanString(url.searchParams.get("format"), 12) === "markdown" ? "markdown" : "json";
  const key = format === "markdown" ? String(report.report_markdown_key) : String(report.report_json_key);
  const object = await env.REPORTS.get(key);
  if (!object) {
    return json({ error: "Report object missing from storage" }, 404);
  }

  await env.DB.prepare(
    `UPDATE session_reports SET download_count = download_count + 1 WHERE id = ?`
  )
    .bind(reportId)
    .run();

  if (auth) {
    const eventId = await queueSyncEvent(
      env,
      owner.ownerId,
      auth.user.slug,
      "download_record",
      buildDownloadSyncPayload(reportId, format)
    );
    await flushSyncOutbox(env, owner.ownerId, auth.user.slug, auth.cookieHeader, [eventId]);
  }

  const headers = new Headers();
  headers.set("Content-Type", format === "markdown" ? "text/markdown; charset=utf-8" : "application/json; charset=utf-8");
  headers.set(
    "Content-Disposition",
    `attachment; filename="${format === "markdown" ? `${reportId}.md` : `${reportId}.json`}"`
  );
  return new Response(object.body, { headers });
}

async function handleFeedbackSubmit(request: Request, env: Env): Promise<Response> {
  const owner = await studyAccess(request, env);
  if (owner instanceof Response) return owner;
  const { auth } = owner;
  const origin = new URL(request.url).origin;
  const ipRaw = cleanString(request.headers.get("CF-Connecting-IP") || request.headers.get("x-forwarded-for"), 200);
  const ipHash = ipRaw ? await sha256Hex(`feedback:${ipRaw}`) : "";
  if (!(await enforceFeedbackSubmitRateLimit(env, owner.ownerId, auth?.user?.slug || "", ipHash))) {
    return json({ error: "Feedback rate limit exceeded" }, 429);
  }

  const form = await request.formData();
  const challengeId = formString(form, "challengeId", 200);
  const stem = formString(form, "stem", 2000);
  const message = formString(form, "message", 4000);
  if (!challengeId || !stem || !message) {
    return json({ error: "challengeId, stem, and message are required" }, 400);
  }

  const anonymous = formBoolean(form, "anonymous");
  const requestedReporter = formString(form, "reporterName", 80);
  const reporterName =
    anonymous
      ? "匿名"
      : requestedReporter || cleanInlineText(auth?.user?.displayName || auth?.user?.slug || "匿名");

  const feedbackId = crypto.randomUUID();
  const screenshotFile = asUploadedFile(form.get("screenshot"));
  let screenshotUrl = "";
  let screenshotKey = "";
  if (screenshotFile && Number(screenshotFile.size || 0) > 0) {
    const maxImageBytes = clampNumber(Number(env.FEEDBACK_MAX_IMAGE_BYTES || 8 * 1024 * 1024), 1024, 25 * 1024 * 1024);
    if (!screenshotFile.type.startsWith("image/")) {
      return json({ error: "Screenshot must be an image" }, 400);
    }
    if (Number(screenshotFile.size || 0) > maxImageBytes) {
      return json({ error: `Screenshot exceeds ${maxImageBytes} bytes` }, 400);
    }
    const extension = imageExtensionForMime(screenshotFile.type);
    const filename = `screenshot.${extension}`;
    screenshotKey = `feedback/${feedbackId}/${filename}`;
    await env.REPORTS.put(screenshotKey, await screenshotFile.arrayBuffer(), {
      httpMetadata: {
        contentType: screenshotFile.type,
        cacheControl: "public, max-age=31536000, immutable",
        contentDisposition: `inline; filename="${filename}"`,
      },
    });
    screenshotUrl = `${origin}/api/feedback/file/${feedbackId}/${filename}`;
  }

  try {
    const issueTitle = buildFeedbackIssueTitle(formString(form, "sourceLabel", 160), stem, challengeId);
    const issueBody = buildFeedbackIssueBody({
      reporterName,
      anonymous,
      challengeId,
      kind: formString(form, "kind", 40),
      questionType: formString(form, "questionType", 80),
      termId: formString(form, "termId", 160),
      sourceKind: formString(form, "sourceKind", 40),
      sourceLabel: formString(form, "sourceLabel", 160),
      sourceTitle: formString(form, "sourceTitle", 240),
      stem,
      sentence: formString(form, "sentence", 4000),
      passage: formString(form, "passage", 8000),
      contextWindow: safeParseStringArray(form.get("contextWindow")),
      correctLabel: formString(form, "correctLabel", 8),
      correctText: formString(form, "correctText", 500),
      explanation: formString(form, "explanation", 6000),
      optionAnalyses: safeParseFeedbackAnalyses(form.get("optionAnalyses")),
      message,
      pageUrl: formString(form, "pageUrl", 500),
      screenshotUrl,
    });
    const issue = await createGitHubIssue(env, issueTitle, issueBody);
    await logAbuseEvent(env, owner.ownerId, auth?.user?.slug || "", ipHash, "feedback_submit", {
      challengeId,
      issueNumber: issue.number,
      sourceLabel: formString(form, "sourceLabel", 160),
    });
    return json(
      {
        ok: true,
        feedbackId,
        issue,
        screenshotUrl,
      },
      200
    );
  } catch (error) {
    if (screenshotKey) {
      await env.REPORTS.delete(screenshotKey).catch(() => null);
    }
    throw error;
  }
}

async function handleFeedbackFile(request: Request, env: Env, tail: string): Promise<Response> {
  const [feedbackId, ...filenameParts] = tail.split("/").filter(Boolean);
  const filename = sanitizeFilename(filenameParts.join("/"));
  if (!feedbackId || !filename) {
    return json({ error: "Not found" }, 404);
  }
  const key = `feedback/${feedbackId}/${filename}`;
  const object = await env.REPORTS.get(key);
  if (!object) {
    return json({ error: "Not found" }, 404);
  }
  const headers = new Headers();
  object.writeHttpMetadata(headers);
  headers.set("Cache-Control", "public, max-age=31536000, immutable");
  headers.set("Content-Disposition", `inline; filename="${filename}"`);
  if (object.httpEtag) {
    headers.set("ETag", object.httpEtag);
  }
  return new Response(request.method.toUpperCase() === "HEAD" ? null : object.body, { headers });
}

async function buildExistingReportResponse(
  env: Env,
  sessionId: string,
  reportId: string
): Promise<Record<string, unknown> | null> {
  const row = await env.DB.prepare(
    `SELECT id, score, accuracy, summary_json
     FROM session_reports
     WHERE id = ? AND session_id = ?`
  )
    .bind(reportId, sessionId)
    .first<Record<string, unknown>>();
  if (!row) {
    return null;
  }
  const summary = safeParseObject(row.summary_json) as Record<string, unknown>;
  return {
    reportId,
    markdownUrl: `/api/report/${reportId}?format=markdown`,
    jsonUrl: `/api/report/${reportId}?format=json`,
    summary: {
      report_id: reportId,
      score: Number(row.score || 0),
      accuracy: Number(row.accuracy || 0),
      ...(summary || {}),
    },
  };
}

async function loadRuntime(env: Env, request: Request): Promise<RuntimeData> {
  if (!runtimeCache) {
    runtimeCache = (async () => {
      const manifest = (await fetchRuntimeAsset<RuntimeManifest>(env, request, "manifest.json")) as RuntimeManifest;
      const termsFunction = await loadShardedAsset<TermRecord[]>(env, request, manifest, "terms_function");
      const termsContent = await loadShardedAsset<TermRecord[]>(env, request, manifest, "terms_content");
      const rawExamQuestions = await loadShardedAsset<ExamQuestionsPayload>(env, request, manifest, "exam_questions");
      const textbookExamples = await loadShardedAsset<Record<string, TextbookRef[]>>(
        env,
        request,
        manifest,
        "textbook_examples"
      );
      const dictLinks = await loadShardedAsset<Record<string, { revised_sense_links: DictLink[]; idiom_links: DictLink[] }>>(
        env,
        request,
        manifest,
        "dict_links"
      );
      const dataQuality = await fetchOptionalRuntimeAsset<DataQualitySummary>(env, request, "data_quality.json");
      const answerKeyMap = answerKeysData as Record<string, AnswerKeyRecord>;
      const filteredChallengeBank = Object.fromEntries(
        Object.entries(rawExamQuestions.challenge_bank || {}).map(([questionType, items]) => [
          questionType,
          Array.isArray(items)
            ? items.filter((item) => Boolean(answerKeyMap[String(item?.challenge_id || "")]))
            : [],
        ])
      ) as ExamQuestionsPayload["challenge_bank"];
      const examQuestions = {
        ...rawExamQuestions,
        challenge_bank: filteredChallengeBank,
      };
      const textbookArticleCatalog = await loadShardedAsset<TextbookArticleMeta[]>(
        env,
        request,
        manifest,
        "textbook_article_catalog"
      );
      const textbookArticleBank = await loadShardedAsset<Record<string, { article: TextbookArticleMeta; items: BankItem[] }>>(
        env,
        request,
        manifest,
        "textbook_article_bank"
      );
      const termMap = new Map<string, TermRecord>();
      [...termsFunction, ...termsContent].forEach((term) => termMap.set(term.term_id, term));
      return {
        manifest,
        termsFunction,
        termsContent,
        examQuestions,
        textbookArticleCatalog,
        textbookArticleBank,
        answerKeys: answerKeyMap,
        textbookExamples,
        dictLinks,
        termMap,
        dataQuality,
      };
    })();
  }
  return runtimeCache;
}

async function fetchRuntimeAsset<T>(env: Env, request: Request, fileName: string): Promise<T> {
  const assetUrl = new URL(`/runtime/${fileName}`, request.url);
  const response = await env.ASSETS.fetch(new Request(assetUrl.toString(), { method: "GET" }));
  if (!response.ok) {
    throw new Error(`Runtime asset missing: ${fileName} (${response.status})`);
  }
  return (await response.json()) as T;
}

async function fetchOptionalRuntimeAsset<T>(env: Env, request: Request, fileName: string): Promise<T | null> {
  const assetUrl = new URL(`/runtime/${fileName}`, request.url);
  const bindingResponse = await env.ASSETS.fetch(new Request(assetUrl.toString(), { method: "GET" }));
  if (bindingResponse.ok) {
    return (await bindingResponse.json()) as T;
  }
  if (bindingResponse.status !== 404) {
    throw new Error(`Runtime asset missing: ${fileName} (${bindingResponse.status})`);
  }
  const fallbackResponse = await fetch(assetUrl.toString(), { method: "GET" });
  if (fallbackResponse.status === 404) {
    return null;
  }
  if (!fallbackResponse.ok) {
    throw new Error(`Runtime asset missing: ${fileName} (${fallbackResponse.status})`);
  }
  return (await fallbackResponse.json()) as T;
}

async function loadShardedAsset<T>(env: Env, request: Request, manifest: RuntimeManifest, assetKey: string): Promise<T> {
  const asset = manifest.assets[assetKey];
  if (!asset) {
    throw new Error(`Manifest missing asset ${assetKey}`);
  }
  const payloads: unknown[] = [];
  for (const shard of asset.shards) {
    payloads.push(await fetchRuntimeAsset<unknown>(env, request, shard.file_name));
  }
  if (asset.kind === "list") {
    return payloads.flat() as T;
  }
  return Object.assign({}, ...payloads) as T;
}

function selectBankItem(
  runtime: RuntimeData,
  ownerId: string,
  runRow: Record<string, unknown>,
  kind: Kind,
  mode: Mode,
  playerState: PlayerStateRow,
  usedChallengeIds: Set<string>,
  historicalChallengeIds: Set<string>,
  reviewTargets: Array<Record<string, unknown>>,
  lastPrompt: ChallengePromptPayload | null,
  articleId = ""
): BankItem | null {
  if (kind === MIXED_KIND) {
    const answeredCount = Number(runRow.answered_count || 0);
    const recentTermIds = uniqueStrings(lastPrompt?.termIds?.length ? lastPrompt.termIds : [lastPrompt?.termId || ""]);
    const blockedChallengeIds =
      mode === "review" ? usedChallengeIds : new Set<string>([...usedChallengeIds, ...historicalChallengeIds]);
    const allArticleItems = Object.values(runtime.textbookArticleBank)
      .flatMap((bucket) => Array.isArray(bucket?.items) ? bucket.items : [])
      .filter((item) => ARTICLE_QUESTION_TYPES.includes(item.question_type));
    const pool =
      mode === "review"
        ? allArticleItems
        : (runtime.textbookArticleBank[articleId]?.items || []).filter((item) => ARTICLE_QUESTION_TYPES.includes(item.question_type));

    const pickMixedPool = (blocked: Set<string>): BankItem | null => {
      if (mode === "review") {
        for (const reviewTarget of reviewTargets) {
          const reviewTermId = String(reviewTarget.term_id || "");
          const reviewQuestionType = String(reviewTarget.question_type || "") as QuestionType;
          const candidates = pool.filter(
            (item) =>
              item.question_type === reviewQuestionType &&
              !usedChallengeIds.has(String(item.challenge_id || "")) &&
              ((item.term_ids && item.term_ids.includes(reviewTermId)) || item.term_id === reviewTermId)
          );
          const selected = chooseUnusedItem(
            candidates,
            usedChallengeIds,
            `${ownerId}:${String(runRow.id)}:review:${reviewQuestionType}:${reviewTermId}:${answeredCount}`
          );
          if (selected) return selected;
        }
        return null;
      }

      const preferredTermKind =
        lastPrompt?.termKind === "content_word"
          ? "function_word"
          : lastPrompt?.termKind === "function_word"
            ? "content_word"
            : "";
      const relatedFirst = recentTermIds.length
        ? pool.filter((item) => sharesRelatedTerm(item, recentTermIds))
        : [];
      const priorityBuckets = [
        preferredTermKind
          ? (relatedFirst.length ? relatedFirst : pool).filter(
              (item) => cleanString(item.source_meta?.term_kind || item.term_kind, 40) === preferredTermKind
            )
          : [],
        relatedFirst,
        pool,
      ];
      for (const candidates of priorityBuckets) {
        if (!candidates.length) continue;
        const selected = chooseUnusedItem(
          candidates,
          blocked,
          `${ownerId}:${String(runRow.id)}:${articleId}:${answeredCount}:${preferredTermKind}:${recentTermIds.join(",")}`
        );
        if (selected) return selected;
      }
      return null;
    };

    const selected = pickMixedPool(blockedChallengeIds);
    if (selected || mode === "review" || historicalChallengeIds.size === 0) {
      return selected;
    }
    return pickMixedPool(new Set<string>(usedChallengeIds));
  }

  if (kind === GAOKAO_KIND) {
    const bank = runtime.examQuestions.challenge_bank;
    const answeredCount = Number(runRow.answered_count || 0);
    const recentTermIds = uniqueStrings(lastPrompt?.termIds?.length ? lastPrompt.termIds : [lastPrompt?.termId || ""]);
    const examPool = GAOKAO_QUESTION_TYPES.flatMap((questionType) => bank[questionType] || []).filter(
      (item) => GAOKAO_QUESTION_TYPES.includes(item.question_type) && String(item.source_kind || "") === "exam"
    );
    const pickGaokaoPool = (blockedChallengeIds: Set<string>): BankItem | null => {
      if (mode === "review") {
        for (const reviewTarget of reviewTargets) {
          const reviewTermId = String(reviewTarget.term_id || "");
          const reviewQuestionType = String(reviewTarget.question_type || "") as QuestionType;
          const candidates = examPool.filter(
            (item) =>
              item.question_type === reviewQuestionType &&
              !usedChallengeIds.has(String(item.challenge_id || "")) &&
              ((item.term_ids && item.term_ids.includes(reviewTermId)) || item.term_id === reviewTermId)
          );
          const selected = chooseUnusedItem(
            pickBankByPriority(candidates, playerState),
            usedChallengeIds,
            `${ownerId}:${String(runRow.id)}:gaokao-review:${reviewQuestionType}:${reviewTermId}:${answeredCount}`
          );
          if (selected) return selected;
        }
        return null;
      }

      const preferredTermKind =
        lastPrompt?.termKind === "content_word"
          ? "function_word"
          : lastPrompt?.termKind === "function_word"
            ? "content_word"
            : "";
      const relatedFirst = recentTermIds.length ? examPool.filter((item) => sharesRelatedTerm(item, recentTermIds)) : [];
      const priorityBuckets = [
        preferredTermKind
          ? (relatedFirst.length ? relatedFirst : examPool).filter((item) => String(item.kind || "") === preferredTermKind)
          : [],
        relatedFirst,
        examPool,
      ];
      for (const candidates of priorityBuckets) {
        if (!candidates.length) continue;
        const selected = chooseUnusedItem(
          pickBankByPriority(candidates, playerState),
          blockedChallengeIds,
          `${ownerId}:${String(runRow.id)}:gaokao:${answeredCount}:${preferredTermKind}:${recentTermIds.join(",")}`
        );
        if (selected) return selected;
      }
      return null;
    };

    const blockedChallengeIds =
      mode === "review" ? usedChallengeIds : new Set<string>([...usedChallengeIds, ...historicalChallengeIds]);
    const selected = pickGaokaoPool(blockedChallengeIds);
    if (selected || mode === "review" || historicalChallengeIds.size === 0) {
      return selected;
    }
    return pickGaokaoPool(new Set<string>(usedChallengeIds));
  }

  const bank = runtime.examQuestions.challenge_bank;
  const answeredCount = Number(runRow.answered_count || 0);
  const recentTermIds = uniqueStrings(lastPrompt?.termIds?.length ? lastPrompt.termIds : [lastPrompt?.termId || ""]);
  const pickWithBlocked = (blockedChallengeIds: Set<string>): BankItem | null => {
    if (mode === "review") {
      for (const reviewTarget of reviewTargets) {
        const reviewTermId = String(reviewTarget.term_id || "");
        const reviewQuestionType = String(reviewTarget.question_type || "") as QuestionType;
        const candidates = (bank[reviewQuestionType] || []).filter((item) =>
          !usedChallengeIds.has(String(item.challenge_id || "")) &&
          ((item.term_ids && item.term_ids.includes(reviewTermId)) || item.term_id === reviewTermId)
        );
        const selected = chooseUnusedItem(
          candidates,
          usedChallengeIds,
          `${ownerId}:${String(runRow.id)}:${reviewQuestionType}:${reviewTermId}:${answeredCount}`
        );
        if (selected) {
          return selected;
        }
      }
      return null;
    }

    const desiredSourceKind = answeredCount % ROUND_SIZE === 0 ? "exam" : "textbook";
    const sourceBuckets = desiredSourceKind === "exam" ? EXAM_TYPE_PRIORITY[kind] : TEXTBOOK_TYPE_PRIORITY[kind];
    for (const qType of sourceBuckets) {
      const sourceItems = (bank[qType] || []).filter((item) => String(item.source_kind || "") === desiredSourceKind);
      const relatedItems = recentTermIds.length ? sourceItems.filter((item) => sharesRelatedTerm(item, recentTermIds)) : [];
      const items = pickBankByPriority(relatedItems.length ? relatedItems : sourceItems, playerState);
      const selected = chooseUnusedItem(
        items,
        blockedChallengeIds,
        `${ownerId}:${String(runRow.id)}:${desiredSourceKind}:${qType}:${answeredCount}:${recentTermIds.join(",")}`
      );
      if (selected) {
        return selected;
      }
    }

    const fallbackBuckets = desiredSourceKind === "exam" ? TEXTBOOK_TYPE_PRIORITY[kind] : EXAM_TYPE_PRIORITY[kind];
    for (const qType of fallbackBuckets) {
      const fallbackSource = desiredSourceKind === "exam" ? "textbook" : "exam";
      const sourceItems = (bank[qType] || []).filter((item) => String(item.source_kind || "") === fallbackSource);
      const relatedItems = recentTermIds.length ? sourceItems.filter((item) => sharesRelatedTerm(item, recentTermIds)) : [];
      const items = pickBankByPriority(relatedItems.length ? relatedItems : sourceItems, playerState);
      const selected = chooseUnusedItem(
        items,
        blockedChallengeIds,
        `${ownerId}:${String(runRow.id)}:${fallbackSource}:${qType}:${answeredCount}:${recentTermIds.join(",")}`
      );
      if (selected) {
        return selected;
      }
    }

    for (const qType of [...EXAM_TYPE_PRIORITY[kind], ...TEXTBOOK_TYPE_PRIORITY[kind]]) {
      const items = pickBankByPriority(bank[qType] || [], playerState);
      const selected = chooseUnusedItem(items, blockedChallengeIds, `${ownerId}:${String(runRow.id)}:fallback:${qType}:${answeredCount}`);
      if (selected) {
        return selected;
      }
    }
    return null;
  };

  const blockedChallengeIds =
    mode === "review" ? usedChallengeIds : new Set<string>([...usedChallengeIds, ...historicalChallengeIds]);
  const selected = pickWithBlocked(blockedChallengeIds);
  if (selected || mode === "review" || historicalChallengeIds.size === 0) {
    return selected;
  }
  return pickWithBlocked(new Set<string>(usedChallengeIds));
}

function buildSenseKey(item: BankItem): string {
  if (item.options.length) {
    const focus = item.options[0];
    return `${item.question_type}:${cleanString(focus.text || focus.headword || item.challenge_id, 80)}`;
  }
  return `${item.question_type}:${item.challenge_id}`;
}

function evaluateAnswer(
  responseMode: "single_select" | "multi_select",
  answer: BankAnswer,
  submitted: ChallengeAnswerPayload
): boolean {
  if (responseMode === "multi_select") {
    const expected = [...(answer.keys || [])].sort();
    const actual = [...(submitted.keys || [])].sort();
    return JSON.stringify(expected) === JSON.stringify(actual);
  }
  return Boolean(answer.label && submitted.label && answer.label === submitted.label);
}

function resolveRelevantTermIds(
  prompt: ChallengePromptPayload,
  answer: BankAnswer,
  submitted: ChallengeAnswerPayload
): string[] {
  if (prompt.questionType === "xuci_pair_compare") {
    const correctOption = prompt.options.find((option) => option.label === answer.label);
    const selectedOption = prompt.options.find((option) => option.label === submitted.label);
    return uniqueStrings([
      correctOption?.term_id || "",
      selectedOption?.term_id || "",
      ...prompt.termIds,
    ]);
  }
  return uniqueStrings(prompt.termIds);
}

function scoreForAnswer(questionType: QuestionType, correct: boolean): number {
  if (!correct) return -4;
  if (questionType === "xuci_pair_compare") return 14;
  if (questionType === "passage_meaning") return 14;
  return 12;
}

interface AnswerWrite {
  sessionId: string;
  runId: string;
  itemId: string;
  kind: Kind;
  senseKey: string;
  questionType: string;
  reviewType: QuestionType;
  termIds: string[];
  correct: boolean;
  scoreDelta: number;
  stored: string;
}

type AnswerGuard = { sql: string; args: (string | number)[] };

// All dependent statements use this private, transaction-only marker. A stale read or
// duplicate POST changes zero rows throughout the batch. No marker survives a commit.
async function commitAnswer(env: Env, input: AnswerWrite) {
  const { sessionId, runId, itemId, kind, senseKey, questionType, correct, scoreDelta, stored } = input;
  const ids = uniqueStrings(input.termIds);
  const reads = [env.DB.prepare(
    `SELECT r.mode, r.target_count, r.answered_count, r.correct_count, r.streak, r.max_streak, r.score
     FROM challenge_runs r
     JOIN challenge_items i ON i.run_id = r.id AND i.session_id = r.session_id
     WHERE i.id = ? AND r.id = ? AND r.session_id = ? AND r.kind = ? AND r.status = 'active'
       AND i.answered_at IS NULL`
  ).bind(itemId, runId, sessionId, kind)];
  for (let i = 0; i < ids.length; i += 64) {
    const chunk = ids.slice(i, i + 64);
    reads.push(env.DB.prepare(
      `SELECT term_id, mastery_score, stability_score, attempts, correct_attempts, best_streak,
              consecutive_correct, correct_after_delay, decay_factor, next_review_at
       FROM user_term_mastery
       WHERE session_id = ? AND term_id IN (${chunk.map(() => "?").join(", ")}) AND sense_key = ? AND question_type = ?`
    ).bind(sessionId, ...chunk, senseKey, questionType));
  }

  for (let attempt = 0; attempt < 3; attempt++) {
    const snapshot = await env.DB.batch<Record<string, unknown>>(reads);
    if (snapshot.length !== reads.length || snapshot.some(r => !r.success)) throw new Error("Answer snapshot incomplete");
    const [header, ...chunks] = snapshot;
    const run = header.results[0];
    if (!run || Number(run.answered_count) >= getRunTargetCount(run)) return null;
    const rows = new Map(chunks.flatMap(({ results }) => results.map(row => [String(row.term_id), row] as const)));
    const revisions = ids.map(id => [id, rows.get(id)?.attempts ?? null]);
    const marker = crypto.randomUUID();
    const guard = {
      sql: `EXISTS (SELECT 1 FROM challenge_items WHERE id = ? AND answered_at IS NULL AND submitted_answer_json = ?)`,
      args: [itemId, marker],
    };
    // attempts increases once per answer. NULL denotes an absent row, distinct from zero attempts.
    const writes = [env.DB.prepare(
      `UPDATE challenge_items SET submitted_answer_json = ?
       WHERE id = ? AND run_id = ? AND session_id = ? AND answered_at IS NULL
         AND EXISTS (SELECT 1 FROM challenge_runs WHERE id = ? AND session_id = ?
                     AND status = 'active' AND answered_count = ? AND target_count = ?)
         AND NOT EXISTS (
           SELECT 1 FROM json_each(?) revision
           LEFT JOIN user_term_mastery m ON m.session_id = ? AND m.term_id = json_extract(revision.value, '$[0]')
             AND m.sense_key = ? AND m.question_type = ?
           WHERE m.attempts IS NOT json_extract(revision.value, '$[1]')
         )`
    ).bind(marker, itemId, runId, sessionId, runId, sessionId, run.answered_count, run.target_count,
           JSON.stringify(revisions), sessionId, senseKey, questionType)];

    const now = Date.now();
    const nowIso = new Date(now).toISOString();
    prepareMastery(env, writes, guard, input, ids, rows, now);
    prepareReview(env, writes, guard, input, ids, nowIso);
    const streak = correct ? Number(run.streak) + 1 : 0;
    const next = {
      id: runId, kind, mode: run.mode, target_count: run.target_count,
      answered_count: Number(run.answered_count) + 1, correct_count: Number(run.correct_count) + Number(correct),
      streak, max_streak: Math.max(Number(run.max_streak), streak),
      score: Number(run.score) + scoreDelta,
    };
    const badges = prepareBadges(env, writes, guard, sessionId, next, nowIso);
    const final = next.answered_count >= getRunTargetCount(next);
    const readRound = final ? prepareRound(env, writes, guard, sessionId, next) : null;
    const runIndex = writes.length;
    writes.push(env.DB.prepare(
      `UPDATE challenge_runs
       SET correct_count = ?, answered_count = ?, streak = ?, max_streak = ?, score = ?, updated_at = CURRENT_TIMESTAMP,
           status = ?, finished_at = CASE WHEN ? THEN CURRENT_TIMESTAMP ELSE finished_at END
       WHERE id = ? AND session_id = ? AND ${guard.sql}
       RETURNING *`
    ).bind(next.correct_count, next.answered_count, next.streak, next.max_streak, next.score,
           final ? "finished" : "active", Number(final), runId, sessionId, ...guard.args));
    writes.push(env.DB.prepare(
      `UPDATE challenge_items SET submitted_answer_json = ?, score = ?, correct = ?, answered_at = CURRENT_TIMESTAMP
       WHERE id = ? AND answered_at IS NULL AND submitted_answer_json = ?`
    ).bind(stored, scoreDelta, Number(correct), ...guard.args));

    // A rejection or an incomplete response can conceal a successful commit. Never replay either.
    const result = await env.DB.batch<Record<string, unknown>>(writes);
    if (result.length !== writes.length || result.some(r => !r.success || !Number.isInteger(r.meta?.changes))) {
      throw new Error("Answer batch incomplete");
    }
    if (result.every(r => r.meta.changes === 0)) continue;
    const committed = result[runIndex].results[0];
    if (!committed || result[0].meta.changes !== 1 || result.at(-1)?.meta.changes !== 1) {
      throw new Error("Answer outcome unknown");
    }
    return {
      run: committed,
      badges: badges.filter(b => result[b.index].meta.changes === 1).map(b => b.badge),
      round: readRound?.(result),
    };
  }
  return null;
}

function prepareMastery(
  env: Env, writes: D1PreparedStatement[], guard: AnswerGuard, input: AnswerWrite,
  ids: string[], rows: Map<string, Record<string, unknown>>, now: number
) {
  const { sessionId, senseKey, questionType, correct } = input;
  const values = ids.map(termId => {
    const existing = rows.get(termId);
    const attempts = Number(existing?.attempts || 0) + 1;
    const previousConsecutive = Number(existing?.consecutive_correct || 0);
    const consecutiveCorrect = correct ? previousConsecutive + 1 : 0;
    const correctAttempts = Number(existing?.correct_attempts || 0) + (correct ? 1 : 0);
    const delayedCorrect =
      correct &&
      typeof existing?.next_review_at === "string" &&
      Date.parse(existing.next_review_at) < now
        ? 1
        : 0;
    const correctAfterDelay = Number(existing?.correct_after_delay || 0) + delayedCorrect;
    const baseMastery = Number(existing?.mastery_score || 0);
    const baseStability = Number(existing?.stability_score || 0);
    const decayFactor = correct
      ? Math.max(0.7, Number(existing?.decay_factor || 1) * 0.94)
      : Math.min(1.45, Number(existing?.decay_factor || 1) * 1.12);
    const masteryScore = clampNumber(baseMastery + (correct ? 0.2 : -0.12) + delayedCorrect * 0.1, 0, 1.4);
    const stabilityScore = clampNumber(baseStability + (correct ? 0.16 : -0.1) + delayedCorrect * 0.12, 0, 1.2);
    const nextReviewAt = new Date(now + computeReviewDelayMs(consecutiveCorrect, stabilityScore, correct)).toISOString();
    return [
      termId, masteryScore, stabilityScore, attempts, correctAttempts,
      Math.max(Number(existing?.best_streak || 0), consecutiveCorrect),
      consecutiveCorrect, correctAfterDelay, decayFactor, nextReviewAt,
    ];
  });

  // Bind numeric values directly to keep JavaScript scoring and date parsing unchanged.
  for (let i = 0; i < values.length; i += 8) {
    const chunk = values.slice(i, i + 8);
    writes.push(env.DB.prepare(
      `WITH data(term, mastery, stability, attempts, correct, best, streak, delay, decay, due) AS
         (VALUES ${chunk.map(() => "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)").join(", ")})
       INSERT INTO user_term_mastery
         (session_id, term_id, sense_key, question_type, mastery_score, stability_score, attempts,
          correct_attempts, best_streak, consecutive_correct, correct_after_delay, decay_factor,
          last_result, last_seen_at, next_review_at, updated_at)
       SELECT ?, term, ?, ?, mastery, stability, attempts, correct, best, streak, delay, decay, ?, ?, due, CURRENT_TIMESTAMP
       FROM data WHERE ${guard.sql}
       ON CONFLICT(session_id, term_id, sense_key, question_type) DO UPDATE SET
         mastery_score = excluded.mastery_score, stability_score = excluded.stability_score,
         attempts = excluded.attempts, correct_attempts = excluded.correct_attempts, best_streak = excluded.best_streak,
         consecutive_correct = excluded.consecutive_correct, correct_after_delay = excluded.correct_after_delay,
         decay_factor = excluded.decay_factor, last_result = excluded.last_result, last_seen_at = excluded.last_seen_at,
         next_review_at = excluded.next_review_at, updated_at = CURRENT_TIMESTAMP`
    ).bind(...chunk.flat(), sessionId, senseKey, questionType, correct ? "correct" : "wrong",
           new Date(now).toISOString(), ...guard.args));
  }
}

function computeReviewDelayMs(consecutiveCorrect: number, stabilityScore: number, correct: boolean): number {
  if (!correct) return 8 * 60 * 1000;
  if (consecutiveCorrect <= 1) return 20 * 60 * 1000;
  if (consecutiveCorrect === 2) return 6 * 60 * 60 * 1000;
  if (stabilityScore > 0.7) return 2 * 24 * 60 * 60 * 1000;
  return 24 * 60 * 60 * 1000;
}

function prepareReview(
  env: Env, writes: D1PreparedStatement[], guard: AnswerGuard, input: AnswerWrite, ids: string[], now: string
) {
  if (!ids.length) return;
  const { sessionId, senseKey, reviewType, itemId } = input;
  const key = [sessionId, senseKey, reviewType];
  const pending = `session_id = ? AND sense_key = ? AND question_type = ? AND status = 'pending'`;
  if (input.correct) {
    writes.push(env.DB.prepare(
      `UPDATE review_queue SET status = 'done', updated_at = CURRENT_TIMESTAMP
       WHERE ${pending} AND term_id IN (SELECT value FROM json_each(?)) AND ${guard.sql}`
    ).bind(...key, JSON.stringify(ids), ...guard.args));
    return;
  }

  // Preserve historical duplicates. Only refresh the oldest pending row, then insert missing rows.
  // A generated ID collision fails the whole transaction instead of overwriting another owner's review.
  writes.push(env.DB.prepare(
    `WITH ranked AS (
       SELECT id, ROW_NUMBER() OVER (PARTITION BY term_id ORDER BY created_at) AS position
       FROM review_queue WHERE ${pending} AND term_id IN (SELECT value FROM json_each(?))
     )
     UPDATE review_queue SET priority = 10, due_at = ?, source_item_id = ?, updated_at = CURRENT_TIMESTAMP
     WHERE ${guard.sql} AND id IN (SELECT id FROM ranked WHERE position = 1)`
  ).bind(...key, JSON.stringify(ids), now, itemId, ...guard.args));
  writes.push(env.DB.prepare(
    `INSERT INTO review_queue (id, session_id, term_id, sense_key, question_type, priority, due_at, source_item_id)
     SELECT json_extract(term.value, '$[1]'), ?, json_extract(term.value, '$[0]'), ?, ?, 10, ?, ?
     FROM json_each(?) term
     WHERE ${guard.sql} AND json_extract(term.value, '$[0]') NOT IN (
       SELECT term_id FROM review_queue WHERE ${pending}
     )`
  ).bind(...key, now, itemId, JSON.stringify(ids.map(id => [id, crypto.randomUUID()])), ...guard.args, ...key));
}

const PENDING_REVIEW_SQL = `SELECT rq.id, rq.term_id, rq.sense_key, rq.question_type, rq.priority, rq.source_item_id, rq.created_at,
            ci.prompt_json AS source_prompt_json
     FROM review_queue rq
     LEFT JOIN challenge_items ci
       ON ci.id = rq.source_item_id AND ci.session_id = rq.session_id
     WHERE rq.session_id = ? AND rq.status = 'pending' AND rq.due_at <= ?
     ORDER BY rq.priority DESC, rq.created_at ASC
     LIMIT 200`;

async function listPendingReviewTargets(
  env: Env,
  sessionId: string,
  kind?: Kind
): Promise<Array<Record<string, unknown>>> {
  const { results } = await env.DB.prepare(
    PENDING_REVIEW_SQL
  )
    .bind(sessionId, new Date().toISOString())
    .all<Record<string, unknown>>();
  const deduped = new Map<string, Record<string, unknown>>();
  for (const row of results || []) {
    const questionType = String(row.question_type || "") as QuestionType;
    if (!reviewKindMatches(kind, questionType)) continue;
    const sourcePrompt = safeParseObject(row.source_prompt_json) as unknown as ChallengePromptPayload;
    if (kind === MIXED_KIND && cleanString(sourcePrompt?.sourceKind, 20) !== "textbook") continue;
    if (kind === GAOKAO_KIND && cleanString(sourcePrompt?.sourceKind, 20) !== "exam") continue;
    const key = buildReviewTargetKey(String(row.term_id || ""), String(row.sense_key || ""), questionType);
    if (!deduped.has(key)) {
      deduped.set(key, row);
    }
  }
  return [...deduped.values()];
}

async function countPendingReview(env: Env, sessionId: string, kind?: Kind): Promise<number> {
  return (await listPendingReviewTargets(env, sessionId, kind)).length;
}

async function listMasteredTerms(env: Env, sessionId: string): Promise<string[]> {
  const { results } = await env.DB.prepare(
    `SELECT DISTINCT term_id FROM user_term_mastery
     WHERE session_id = ? AND mastery_score >= 1 AND stability_score >= 0.65 AND correct_after_delay >= 1 AND consecutive_correct >= 2
     ORDER BY updated_at DESC`
  )
    .bind(sessionId)
    .all<Record<string, unknown>>();
  return (results || []).map((row) => String(row.term_id || ""));
}

function prepareBadges(
  env: Env, writes: D1PreparedStatement[], guard: AnswerGuard, sessionId: string,
  run: Record<string, unknown>, now: string
) {
  const conditions = new Map<string, { sql: string; args: string[] }>();
  const add = (key: string, sql = "1", args: string[] = []) => conditions.set(key, { sql, args });
  const answered = Number(run.answered_count);
  const correct = Number(run.correct_count);
  const kind = run.kind;
  if (correct >= 1) add("first-correct");
  if (Number(run.max_streak) >= 3) add("streak-3");
  if (answered >= 4) {
    // Test for zero matching targets after this answer, within the same 200-row window as the UI.
    let match: string;
    let args: string[];
    if (kind === MIXED_KIND || kind === GAOKAO_KIND) {
      match = `question_type IN (SELECT value FROM json_each(?))
        AND CASE WHEN json_valid(source_prompt_json) THEN trim(json_extract(source_prompt_json, '$.sourceKind')) END = ?`;
      args = kind === MIXED_KIND ? [JSON.stringify(ARTICLE_QUESTION_TYPES), "textbook"]
                                : [JSON.stringify(GAOKAO_QUESTION_TYPES), "exam"];
    } else {
      match = `question_type ${kind === "function_word" ? "" : "NOT"} IN (SELECT value FROM json_each(?))`;
      args = [JSON.stringify(FUNCTION_QUESTION_TYPES)];
    }
    add("review-tamer", `NOT EXISTS (SELECT 1 FROM (${PENDING_REVIEW_SQL}) WHERE ${match})`, [sessionId, now, ...args]);
  }
  if (kind === MIXED_KIND || kind === GAOKAO_KIND) {
    const article = kind === MIXED_KIND;
    const prefix = article ? "article" : "gaokao";
    if (answered >= (article ? getRunTargetCount(run) : ROUND_SIZE)) {
      add(prefix + "-first-clear");
      if (correct === answered) add(prefix + "-perfect");
    }
    add(prefix + "-collector-3",
      `(SELECT COUNT(${article ? "DISTINCT NULLIF(target_key, '')" : "*"}) FROM challenge_runs
        WHERE session_id = ? AND kind = ? AND mode = 'ladder' AND status = 'finished') >= 3`,
      [sessionId, String(kind)]);
  }
  const candidates = [];
  for (const badge of BADGE_DEFS) {
    const condition = conditions.get(badge.key);
    if (!condition) continue;
    candidates.push({ index: writes.length, badge });
    writes.push(env.DB.prepare(
      `INSERT INTO badge_unlocks (session_id, badge_key, meta_json)
       SELECT ?, ?, ? WHERE ${guard.sql} AND ${condition.sql}
       ON CONFLICT(session_id, badge_key) DO NOTHING`
    ).bind(sessionId, badge.key, JSON.stringify(badge), ...guard.args, ...condition.args));
  }
  return candidates;
}

async function getRun(env: Env, runId: string, sessionId: string): Promise<Record<string, unknown> | null> {
  return (
    (await env.DB.prepare(
      `SELECT id, session_id, kind, mode, status, started_at, updated_at, finished_at, score, correct_count, answered_count, streak, max_streak, rating_delta, report_id, target_count, source_run_id, target_scope, target_key, target_label
       FROM challenge_runs WHERE id = ? AND session_id = ?`
    )
      .bind(runId, sessionId)
      .first<Record<string, unknown>>()) || null
  );
}

async function findActiveRun(
  env: Env,
  sessionId: string,
  kind: Kind,
  mode: Mode,
  targetScope = "",
  targetKey = ""
): Promise<Record<string, unknown> | null> {
  return (
    (await env.DB.prepare(
      `SELECT id, session_id, kind, mode, status, started_at, updated_at, finished_at, score, correct_count, answered_count, streak, max_streak, rating_delta, report_id, target_count, source_run_id, target_scope, target_key, target_label
       FROM challenge_runs
       WHERE session_id = ? AND kind = ? AND mode = ? AND status = 'active'
         AND COALESCE(target_scope, '') = ? AND COALESCE(target_key, '') = ?
       ORDER BY updated_at DESC
       LIMIT 1`
    )
      .bind(sessionId, kind, mode, targetScope, targetKey)
      .first<Record<string, unknown>>()) || null
  );
}

function isReusableActiveRun(run: Record<string, unknown>): boolean {
  const updatedAt = Date.parse(String(run.updated_at || ""));
  if (!Number.isFinite(updatedAt)) return false;
  return Date.now() - updatedAt <= ACTIVE_RUN_REUSE_MS;
}

async function retireRun(env: Env, runId: string, sessionId: string): Promise<void> {
  if (!runId) return;
  await env.DB.prepare(
    `UPDATE challenge_runs
     SET status = 'finished', finished_at = CURRENT_TIMESTAMP, updated_at = CURRENT_TIMESTAMP
     WHERE id = ? AND session_id = ? AND status = 'active'`
  )
    .bind(runId, sessionId)
    .run();
}

async function listRunItems(env: Env, runId: string, sessionId: string): Promise<Array<Record<string, unknown>>> {
  const { results } = await env.DB.prepare(
    `SELECT question_type, term_id, prompt_json, submitted_answer_json, correct, score
     FROM challenge_items
     WHERE run_id = ? AND session_id = ? AND answered_at IS NOT NULL
     ORDER BY answered_at ASC`
  )
    .bind(runId, sessionId)
    .all<Record<string, unknown>>();
  return results || [];
}

function summarizeRun(run: Record<string, unknown>): Record<string, unknown> {
  return {
    id: run.id,
    kind: run.kind,
    mode: run.mode,
    status: run.status,
    score: Number(run.score || 0),
    correctCount: Number(run.correct_count || 0),
    answeredCount: Number(run.answered_count || 0),
    streak: Number(run.streak || 0),
    maxStreak: Number(run.max_streak || 0),
    reportId: run.report_id || null,
    targetCount: getRunTargetCount(run),
    sourceRunId: run.source_run_id || null,
    targetScope: run.target_scope || "",
    targetKey: run.target_key || "",
    targetLabel: run.target_label || "",
  };
}

function collectMistakeTerms(items: Array<Record<string, unknown>>): string[] {
  const mistakes = new Set<string>();
  items.forEach((item) => {
    if (Number(item.correct || 0) === 1) return;
    const prompt = safeParseObject(item.prompt_json) as unknown as ChallengePromptPayload;
    uniqueStrings(prompt.termIds || [prompt.termId]).forEach((termId) => mistakes.add(termId));
  });
  return [...mistakes];
}

function buildReportMarkdown(
  run: Record<string, unknown>,
  items: Array<Record<string, unknown>>,
  payload: Record<string, unknown>
): string {
  const targetLabel = cleanString(run.target_label, 120);
  const runTitle =
    String(run.kind) === MIXED_KIND
      ? `${targetLabel || "篇目"}字词挑战`
      : String(run.kind) === GAOKAO_KIND
        ? "高考混编挑战"
      : `${String(run.kind) === "function_word" ? "虚词" : "实词"}挑战`;
  const lines = [
    "# AI 字词本次报告",
    "",
    `- 挑战类型：${runTitle}`,
    `- 模式：${String(run.mode)}`,
    `- 得分：${Number(run.score || 0)}`,
    `- 正确率：${Math.round(Number(payload.accuracy || 0) * 100)}%`,
    `- 已答题数：${Number(run.answered_count || 0)}`,
    `- 最大连胜：${Number(run.max_streak || 0)}`,
    `- 错题追击队列：${Number(payload.queue_after_run || 0)}`,
    ...(targetLabel ? [`- 篇目：${targetLabel}`] : []),
    "",
    "## 错题词",
    ...(Array.isArray(payload.mistake_terms) && payload.mistake_terms.length
      ? (payload.mistake_terms as string[]).map((item) => `- ${item}`)
      : ["- 本次暂无错题"]),
    "",
    "## 新掌握词",
    ...(Array.isArray(payload.new_mastered_terms) && payload.new_mastered_terms.length
      ? (payload.new_mastered_terms as string[]).map((item) => `- ${item}`)
      : ["- 本次暂无新增彻底掌握词"]),
    "",
    "## 作答流水",
  ];
  items.forEach((item, index) => {
    const prompt = safeParseObject(item.prompt_json) as unknown as ChallengePromptPayload;
    lines.push(
      `- ${index + 1}. [${Number(item.correct || 0) === 1 ? "对" : "错"}] ${prompt.questionType} / ${prompt.termIds.join(", ")}`
    );
  });
  lines.push("", "## 下载入口", `- Markdown：${String(payload.download_files && (payload.download_files as Record<string, unknown>).markdown || "")}`);
  lines.push(`- JSON：${String(payload.download_files && (payload.download_files as Record<string, unknown>).json || "")}`);
  return lines.join("\n");
}

async function upsertOwnerSession(env: Env, ownerId: string, alias: string, displayName: string): Promise<void> {
  await env.DB.prepare(
    `INSERT INTO anon_sessions (id, alias, display_name, created_at, last_seen_at)
     VALUES (?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
     ON CONFLICT(id) DO UPDATE SET alias = excluded.alias, display_name = excluded.display_name, last_seen_at = CURRENT_TIMESTAMP`
  )
    .bind(ownerId, alias || displayName || ownerId, displayName || alias || ownerId)
    .run();
}

async function getPlayerState(env: Env, sessionId: string, kind: Kind, readOnly = false): Promise<PlayerStateRow> {
  const existing = await env.DB.prepare(
    `SELECT session_id, kind, tier_index, highest_tier_index, rounds_played, perfect_rounds, total_answered, total_correct, perfect_streak, last_run_id, last_round_answered, last_round_correct, last_result, updated_at,
            COALESCE((
              SELECT SUM(CASE WHEN cr.score > 0 THEN cr.score ELSE 0 END)
              FROM challenge_runs cr
              WHERE cr.session_id = player_kind_state.session_id
                AND cr.kind = player_kind_state.kind
                AND cr.mode = 'ladder'
                AND cr.status = 'finished'
            ), 0) AS total_score
     FROM player_kind_state WHERE session_id = ? AND kind = ?`
  )
    .bind(sessionId, kind)
    .first<PlayerStateRow>();
  if (existing || readOnly) return normalizePlayerState(existing || ({} as PlayerStateRow), kind, sessionId);

  await env.DB.prepare(
    `INSERT INTO player_kind_state
     (session_id, kind, tier_index, highest_tier_index, rounds_played, perfect_rounds, total_answered, total_correct, perfect_streak, last_result, created_at, updated_at)
     VALUES (?, ?, 1, 1, 0, 0, 0, 0, 0, 'idle', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)`
  )
    .bind(sessionId, kind)
    .run();
  const created = await env.DB.prepare(
    `SELECT session_id, kind, tier_index, highest_tier_index, rounds_played, perfect_rounds, total_answered, total_correct, perfect_streak, last_run_id, last_round_answered, last_round_correct, last_result, updated_at,
            COALESCE((
              SELECT SUM(CASE WHEN cr.score > 0 THEN cr.score ELSE 0 END)
              FROM challenge_runs cr
              WHERE cr.session_id = player_kind_state.session_id
                AND cr.kind = player_kind_state.kind
                AND cr.mode = 'ladder'
                AND cr.status = 'finished'
            ), 0) AS total_score
     FROM player_kind_state WHERE session_id = ? AND kind = ?`
  )
    .bind(sessionId, kind)
    .first<PlayerStateRow>();
  return normalizePlayerState(created || ({} as PlayerStateRow), kind, sessionId);
}

function normalizePlayerState(row: PlayerStateRow, kind: Kind, sessionId: string): PlayerStateRow {
  return {
    session_id: sessionId,
    kind,
    tier_index: Math.max(1, Number(row?.tier_index || 1)),
    highest_tier_index: Math.max(1, Number(row?.highest_tier_index || row?.tier_index || 1)),
    rounds_played: Number(row?.rounds_played || 0),
    perfect_rounds: Number(row?.perfect_rounds || 0),
    total_answered: Number(row?.total_answered || 0),
    total_correct: Number(row?.total_correct || 0),
    perfect_streak: Number(row?.perfect_streak || 0),
    last_run_id: row?.last_run_id || null,
    last_round_answered: Number(row?.last_round_answered || 0),
    last_round_correct: Number(row?.last_round_correct || 0),
    last_result: String(row?.last_result || "idle"),
    total_score: Math.round(Number(row?.total_score || 0)),
    updated_at: String(row?.updated_at || ""),
  };
}

function summarizePlayerState(row: PlayerStateRow): Record<string, unknown> {
  const tier = getTierInfo(row.tier_index);
  const accuracy = row.total_answered > 0 ? Math.round((row.total_correct / row.total_answered) * 100) : 0;
  return {
    kind: row.kind,
    tierIndex: tier.tierIndex,
    tierName: tier.tierName,
    modeName: tier.modeName,
    nextTierName: tier.nextTierName,
    roundsPlayed: row.rounds_played,
    perfectRounds: row.perfect_rounds,
    totalAnswered: row.total_answered,
    totalCorrect: row.total_correct,
    totalScore: row.total_score,
    accuracy,
    perfectStreak: row.perfect_streak,
    lastRunId: row.last_run_id,
    lastRoundAnswered: row.last_round_answered,
    lastRoundCorrect: row.last_round_correct,
    lastResult: row.last_result,
    progressPercent: tier.progressPercent,
  };
}

function getTierInfo(tierIndex: number): Record<string, unknown> {
  const normalized = clampNumber(Math.round(tierIndex || 1), 1, IDV_TIERS.length);
  const current = IDV_TIERS[normalized - 1];
  const next = IDV_TIERS[normalized] || null;
  return {
    tierIndex: current.tierIndex,
    tierName: current.tierName,
    modeName: current.modeName,
    nextTierName: next?.tierName || null,
    progressPercent: normalized >= IDV_TIERS.length ? 100 : Math.round((normalized / IDV_TIERS.length) * 100),
  };
}

function pickBankByPriority(items: BankItem[], playerState: PlayerStateRow): BankItem[] {
  const preferCore = playerState.tier_index <= 4;
  return [...items].sort((left, right) => {
    const leftScore = (preferCore && left.priority_level === "core" ? 0 : 1) + (left.year ? -left.year / 10000 : 0);
    const rightScore = (preferCore && right.priority_level === "core" ? 0 : 1) + (right.year ? -right.year / 10000 : 0);
    if (leftScore !== rightScore) return leftScore - rightScore;
    return String(left.challenge_id).localeCompare(String(right.challenge_id));
  });
}

function chooseUnusedItem(items: BankItem[], usedChallengeIds: Set<string>, seed: string): BankItem | null {
  const candidates = items.filter((item) => !usedChallengeIds.has(String(item.challenge_id || "")));
  if (!candidates.length) return null;
  const offset = stableNumber(seed, candidates.length);
  return candidates[offset] || null;
}

function sharesRelatedTerm(item: BankItem, recentTermIds: string[]): boolean {
  if (!recentTermIds.length) return false;
  const itemTermIds = uniqueStrings([item.term_id, ...(item.term_ids || [])]);
  return itemTermIds.some((termId) => recentTermIds.includes(termId));
}

async function listRunChallengeIds(env: Env, runId: string, sessionId: string): Promise<Set<string>> {
  const { results } = await env.DB.prepare(
    `SELECT prompt_json FROM challenge_items WHERE run_id = ? AND session_id = ? ORDER BY created_at ASC`
  )
    .bind(runId, sessionId)
    .all<Record<string, unknown>>();
  const challengeIds = new Set<string>();
  for (const row of results || []) {
    const prompt = safeParseObject(row.prompt_json) as unknown as ChallengePromptPayload;
    if (prompt.challengeId) challengeIds.add(prompt.challengeId);
  }
  return challengeIds;
}

async function listHistoricalChallengeIds(env: Env, sessionId: string, kind: Kind, currentRunId: string): Promise<Set<string>> {
  const { results } = await env.DB.prepare(
    `SELECT ci.prompt_json
     FROM challenge_items ci
     JOIN challenge_runs cr ON cr.id = ci.run_id AND cr.session_id = ci.session_id
     WHERE ci.session_id = ? AND cr.kind = ? AND ci.answered_at IS NOT NULL AND ci.run_id <> ?
     ORDER BY ci.answered_at DESC
     LIMIT 5000`
  )
    .bind(sessionId, kind, currentRunId)
    .all<Record<string, unknown>>();
  const challengeIds = new Set<string>();
  for (const row of results || []) {
    const prompt = safeParseObject(row.prompt_json) as unknown as ChallengePromptPayload;
    if (prompt?.challengeId) challengeIds.add(prompt.challengeId);
  }
  return challengeIds;
}

async function getLatestPendingRunItem(
  env: Env,
  runId: string,
  sessionId: string
): Promise<{ id: string; prompt: ChallengePromptPayload } | null> {
  const row = await env.DB.prepare(
    `SELECT id, prompt_json
     FROM challenge_items
     WHERE run_id = ? AND session_id = ? AND answered_at IS NULL
     ORDER BY created_at DESC, id DESC
     LIMIT 1`
  )
    .bind(runId, sessionId)
    .first<Record<string, unknown>>();
  if (!row?.id || !row?.prompt_json) return null;
  const prompt = safeParseObject(row.prompt_json) as unknown as ChallengePromptPayload;
  if (!prompt?.challengeId) return null;
  return {
    id: String(row.id),
    prompt,
  };
}

async function getLastRunPrompt(env: Env, runId: string, sessionId: string): Promise<ChallengePromptPayload | null> {
  const row = await env.DB.prepare(
    `SELECT prompt_json
     FROM challenge_items
     WHERE run_id = ? AND session_id = ?
     ORDER BY created_at DESC, id DESC
     LIMIT 1`
  )
    .bind(runId, sessionId)
    .first<Record<string, unknown>>();
  if (!row?.prompt_json) return null;
  const prompt = safeParseObject(row.prompt_json) as unknown as ChallengePromptPayload;
  return prompt?.challengeId ? prompt : null;
}

function prepareRound(
  env: Env, writes: D1PreparedStatement[], guard: AnswerGuard, sessionId: string, run: Record<string, unknown>
) {
  const kind = String(run.kind || "content_word") as Kind;
  const mode = canonicalMode(run.mode);
  const answeredCount = Number(run.answered_count || 0);
  const correctCount = Number(run.correct_count || 0);
  const targetCount = getRunTargetCount(run);
  const perfect = answeredCount >= targetCount && correctCount === targetCount;
  const ladder = mode === "ladder";
  const promote = ladder && perfect;
  const tierIndex = writes.length;
  writes.push(env.DB.prepare(
    `SELECT tier_index FROM player_kind_state WHERE session_id = ? AND kind = ?`
  ).bind(sessionId, kind));
  // Concurrent runs for one player must each advance the latest counters and tier, exactly once.
  const tier = promote ? `MIN(${IDV_TIERS.length}, MAX(1, tier_index) + 1)` : "MAX(1, tier_index)";
  const ladderUpdate = ladder ? `
    tier_index = ${tier}, highest_tier_index = MAX(highest_tier_index, ${tier}),
    rounds_played = rounds_played + 1, perfect_rounds = perfect_rounds + excluded.perfect_rounds,
    total_answered = total_answered + excluded.total_answered, total_correct = total_correct + excluded.total_correct,
    perfect_streak = (perfect_streak + 1) * excluded.perfect_rounds,` : "";
  writes.push(env.DB.prepare(
    `INSERT INTO player_kind_state
       (session_id, kind, tier_index, highest_tier_index, rounds_played, perfect_rounds, total_answered,
        total_correct, perfect_streak, last_run_id, last_round_answered, last_round_correct, last_result)
     SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ? WHERE ${guard.sql}
     ON CONFLICT(session_id, kind) DO UPDATE SET ${ladderUpdate}
       last_run_id = excluded.last_run_id, last_round_answered = excluded.last_round_answered,
       last_round_correct = excluded.last_round_correct, last_result = excluded.last_result, updated_at = CURRENT_TIMESTAMP`
  ).bind(sessionId, kind, promote ? 2 : 1, promote ? 2 : 1, Number(ladder), Number(promote),
         ladder ? answeredCount : 0, ladder ? correctCount : 0, Number(promote), String(run.id),
         answeredCount, correctCount, ladder ? (perfect ? "promoted" : "held") : "reviewed", ...guard.args));
  return (result: D1Result<Record<string, unknown>>[]) => {
    const from = Math.max(1, Number(result[tierIndex].results[0]?.tier_index || 1));
    const to = promote ? Math.min(IDV_TIERS.length, from + 1) : from;
    return {
      mode, answeredCount, correctCount, targetCount, perfect, promoted: to > from,
      fromTier: getTierInfo(from), toTier: getTierInfo(to),
    };
  };
}

function summarizeRound(round: Record<string, unknown>, reviewCount: number) {
  return { ...round, reviewAvailable: reviewCount > 0, reviewCount };
}

// A review run can end before target when there are no more matching questions.
async function finalizeRound(env: Env, sessionId: string, run: Record<string, unknown>) {
  const guard = {
    sql: `EXISTS (SELECT 1 FROM challenge_runs WHERE id = ? AND session_id = ?
                  AND status = 'active' AND answered_count = ?)`,
    args: [String(run.id), sessionId, Number(run.answered_count)],
  };
  const writes: D1PreparedStatement[] = [];
  const readRound = prepareRound(env, writes, guard, sessionId, run);
  writes.push(env.DB.prepare(
    `UPDATE challenge_runs SET status = 'finished', finished_at = CURRENT_TIMESTAMP, updated_at = CURRENT_TIMESTAMP
     WHERE id = ? AND session_id = ? AND status = 'active' AND answered_count = ?`
  ).bind(String(run.id), sessionId, run.answered_count));
  const result = await env.DB.batch<Record<string, unknown>>(writes);
  if (result.at(-1)?.meta.changes !== 1) return null;
  return summarizeRound(readRound(result), await countPendingReview(env, sessionId, run.kind as Kind));
}

async function finalizeRunReport(
  env: Env,
  sessionId: string,
  run: Record<string, unknown>,
  auth: { user: UserCenterUser; cookieHeader: string } | null,
  cookieHeader: string
): Promise<Record<string, unknown> | null> {
  if (run.report_id) {
    return buildExistingReportResponse(env, sessionId, String(run.report_id));
  }
  const items = await listRunItems(env, String(run.id), sessionId);
  if (!items.length) return null;
  const reportId = crypto.randomUUID();
  const accuracy = Number(run.answered_count) > 0 ? Number(run.correct_count) / Number(run.answered_count) : 0;
  const pendingReviewCount = await countPendingReview(env, sessionId);
  const mistakeTerms = collectMistakeTerms(items);
  const newMasteredTerms = await listMasteredTerms(env, sessionId);
  const reportJsonPayload = {
    report_id: reportId,
    kind: String(run.kind),
    mode: String(run.mode),
    started_at: String(run.started_at),
    finished_at: new Date().toISOString(),
    score: Number(run.score),
    accuracy,
    mistake_terms: mistakeTerms,
    new_mastered_terms: newMasteredTerms.slice(0, 20),
    queue_after_run: pendingReviewCount,
    download_files: {
      markdown: `/api/report/${reportId}?format=markdown`,
      json: `/api/report/${reportId}?format=json`,
    },
  };
  const reportMarkdown = buildReportMarkdown(run, items, reportJsonPayload);
  const reportJson = JSON.stringify(reportJsonPayload, null, 2);
  const reportMarkdownKey = `reports/${reportId}/report.md`;
  const reportJsonKey = `reports/${reportId}/report.json`;
  await env.REPORTS.put(reportMarkdownKey, reportMarkdown, {
    httpMetadata: { contentType: "text/markdown; charset=utf-8" },
  });
  await env.REPORTS.put(reportJsonKey, reportJson, {
    httpMetadata: { contentType: "application/json; charset=utf-8" },
  });
  await env.DB.prepare(
    `INSERT INTO session_reports
     (id, run_id, session_id, kind, mode, score, accuracy, summary_markdown, summary_json, report_markdown_key, report_json_key, content_hash, started_at, finished_at)
     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
  )
    .bind(
      reportId,
      String(run.id),
      sessionId,
      String(run.kind),
      String(run.mode),
      Number(run.score),
      accuracy,
      reportMarkdown.slice(0, 1200),
      JSON.stringify({ mistake_terms: mistakeTerms, queue_after_run: pendingReviewCount }),
      reportMarkdownKey,
      reportJsonKey,
      await sha256Hex(reportMarkdown + reportJson),
      String(run.started_at),
      reportJsonPayload.finished_at
    )
    .run();
  await env.DB.prepare(
    `UPDATE challenge_runs SET report_id = ?, updated_at = CURRENT_TIMESTAMP WHERE id = ? AND session_id = ?`
  )
    .bind(reportId, String(run.id), sessionId)
    .run();
  if (auth) {
    const progressId = await queueSyncEvent(env, sessionId, auth.user.slug, "progress_sync", buildProgressSyncPayload(run, accuracy));
    const eventId = await queueSyncEvent(env, sessionId, auth.user.slug, "mastery_report", buildMasterySyncPayload(run, accuracy, reportId));
    await flushSyncOutbox(env, sessionId, auth.user.slug, cookieHeader, [progressId, eventId]);
  }
  return {
    reportId,
    markdownUrl: `/api/report/${reportId}?format=markdown`,
    jsonUrl: `/api/report/${reportId}?format=json`,
    summary: reportJsonPayload,
  };
}

function getChinaDateParts(nowMs: number): { year: number; month: number; day: number } {
  const shifted = new Date(nowMs + 8 * 60 * 60 * 1000);
  return {
    year: shifted.getUTCFullYear(),
    month: shifted.getUTCMonth() + 1,
    day: shifted.getUTCDate(),
  };
}

function getDailyKey(nowMs = Date.now()): string {
  const { year, month, day } = getChinaDateParts(nowMs);
  return `${year}-${String(month).padStart(2, "0")}-${String(day).padStart(2, "0")}`;
}

function getWeeklyKey(nowMs = Date.now()): string {
  const { year, month, day } = getChinaDateParts(nowMs);
  const date = new Date(Date.UTC(year, month - 1, day));
  const weekday = date.getUTCDay() || 7;
  date.setUTCDate(date.getUTCDate() + 4 - weekday);
  const weekYear = date.getUTCFullYear();
  const yearStart = new Date(Date.UTC(weekYear, 0, 1));
  const weekNo = Math.ceil((((date.getTime() - yearStart.getTime()) / 86400000) + 1) / 7);
  return `${weekYear}-W${String(weekNo).padStart(2, "0")}`;
}

function formatSqlUtc(ms: number): string {
  const date = new Date(ms);
  const year = date.getUTCFullYear();
  const month = String(date.getUTCMonth() + 1).padStart(2, "0");
  const day = String(date.getUTCDate()).padStart(2, "0");
  const hour = String(date.getUTCHours()).padStart(2, "0");
  const minute = String(date.getUTCMinutes()).padStart(2, "0");
  const second = String(date.getUTCSeconds()).padStart(2, "0");
  return `${year}-${month}-${day} ${hour}:${minute}:${second}`;
}

function getChinaPeriodBounds(scope: Exclude<LeaderboardScope, "total">, nowMs = Date.now()): { start: string; end: string } {
  const { year, month, day } = getChinaDateParts(nowMs);
  const todayStartUtcMs = Date.UTC(year, month - 1, day) - 8 * 60 * 60 * 1000;
  if (scope === "daily") {
    return {
      start: formatSqlUtc(todayStartUtcMs),
      end: formatSqlUtc(todayStartUtcMs + 24 * 60 * 60 * 1000),
    };
  }
  const date = new Date(Date.UTC(year, month - 1, day));
  const weekday = date.getUTCDay() || 7;
  const weekStartUtcMs = todayStartUtcMs - (weekday - 1) * 24 * 60 * 60 * 1000;
  return {
    start: formatSqlUtc(weekStartUtcMs),
    end: formatSqlUtc(weekStartUtcMs + 7 * 24 * 60 * 60 * 1000),
  };
}

function toLeaderboardEntry(row: Record<string, unknown>): Record<string, unknown> {
  const totalAnswered = Number(row.total_answered || 0);
  const totalCorrect = Number(row.total_correct || 0);
  return {
    rank: Number(row.rank || 0),
    sessionId: String(row.session_id || ""),
    displayName: cleanString(row.display_name || row.alias || "佚名考生", 80) || "佚名考生",
    tier: getTierInfo(Number(row.tier_index || 1)),
    roundsPlayed: Number(row.rounds_played || 0),
    perfectRounds: Number(row.perfect_rounds || 0),
    totalAnswered,
    totalCorrect,
    accuracy: totalAnswered > 0 ? Math.round((totalCorrect / totalAnswered) * 100) : 0,
    score: Math.round(Number(row.score || 0)),
    runs: Number(row.runs || 0),
    updatedAt: String(row.updated_at || ""),
  };
}

async function readTotalLeaderboard(
  env: Env,
  kind: Kind,
  ownerId: string,
  limit: number
): Promise<{ top: Record<string, unknown>[]; me: Record<string, unknown> | null }> {
  const { results } = await env.DB.prepare(
    `WITH ranked AS (
       SELECT p.session_id, a.display_name, a.alias, p.tier_index, p.rounds_played, p.perfect_rounds, p.total_answered, p.total_correct, p.updated_at,
              ROW_NUMBER() OVER (
                ORDER BY p.tier_index DESC, p.perfect_rounds DESC, p.total_correct DESC, p.rounds_played DESC, p.updated_at ASC, p.session_id ASC
              ) AS rank
       FROM player_kind_state p
       JOIN anon_sessions a ON a.id = p.session_id
       WHERE p.kind = ?
     )
     SELECT * FROM ranked
     WHERE rank <= ? OR session_id = ?
     ORDER BY rank ASC`
  )
    .bind(kind, limit, ownerId || "__none__")
    .all<Record<string, unknown>>();
  const entries = (results || []).map(toLeaderboardEntry);
  return {
    top: entries.filter((entry) => Number(entry.rank || 0) <= limit),
    me: entries.find((entry) => String(entry.sessionId || "") === ownerId) || null,
  };
}

async function readScopedLeaderboard(
  env: Env,
  kind: Kind,
  scope: Exclude<LeaderboardScope, "total">,
  ownerId: string,
  limit: number
): Promise<{ top: Record<string, unknown>[]; me: Record<string, unknown> | null }> {
  const { start, end } = getChinaPeriodBounds(scope);
  const { results } = await env.DB.prepare(
    `WITH aggregated AS (
       SELECT cr.session_id,
              SUM(CASE WHEN cr.score > 0 THEN cr.score ELSE 0 END) AS score,
              COUNT(*) AS runs,
              MAX(cr.updated_at) AS updated_at
       FROM challenge_runs cr
       WHERE cr.kind = ? AND cr.mode = 'ladder' AND cr.status = 'finished' AND cr.started_at >= ? AND cr.started_at < ?
       GROUP BY cr.session_id
     ),
     ranked AS (
       SELECT ag.session_id, a.display_name, a.alias,
              COALESCE(p.tier_index, 1) AS tier_index,
              COALESCE(p.rounds_played, 0) AS rounds_played,
              COALESCE(p.perfect_rounds, 0) AS perfect_rounds,
              COALESCE(p.total_answered, 0) AS total_answered,
              COALESCE(p.total_correct, 0) AS total_correct,
              ag.score, ag.runs, ag.updated_at,
              ROW_NUMBER() OVER (
                ORDER BY ag.score DESC, ag.runs DESC, p.tier_index DESC, p.perfect_rounds DESC, ag.updated_at ASC, ag.session_id ASC
              ) AS rank
       FROM aggregated ag
       JOIN anon_sessions a ON a.id = ag.session_id
       LEFT JOIN player_kind_state p ON p.session_id = ag.session_id AND p.kind = ?
     )
     SELECT * FROM ranked
     WHERE rank <= ? OR session_id = ?
     ORDER BY rank ASC`
  )
    .bind(kind, start, end, kind, limit, ownerId || "__none__")
    .all<Record<string, unknown>>();
  const entries = (results || []).map(toLeaderboardEntry);
  return {
    top: entries.filter((entry) => Number(entry.rank || 0) <= limit),
    me: entries.find((entry) => String(entry.sessionId || "") === ownerId) || null,
  };
}

async function loadLeaderboard(
  env: Env,
  kind: Kind,
  ownerId = "",
  limit = 10
): Promise<Record<string, unknown>> {
  const safeLimit = clampNumber(Math.round(limit || 10), 1, 30);
  const now = Date.now();
  const dailyKey = getDailyKey(now);
  const weeklyKey = getWeeklyKey(now);
  const [total, weekly, daily] = await Promise.all([
    readTotalLeaderboard(env, kind, ownerId, safeLimit),
    readScopedLeaderboard(env, kind, "weekly", ownerId, safeLimit),
    readScopedLeaderboard(env, kind, "daily", ownerId, safeLimit),
  ]);
  // Use response-local labels, never expose stable account or draft identifiers.
  for (const list of [total, weekly, daily]) {
    const labels = new Map<string, string>();
    for (const row of new Set([...list.top, ...(list.me ? [list.me] : [])])) {
      const id = String(row.sessionId);
      if (!labels.has(id)) labels.set(id, String(labels.size + 1));
      row.sessionId = labels.get(id);
    }
  }
  return {
    kind,
    period: { dailyKey, weeklyKey },
    total: total.top,
    weekly: weekly.top,
    daily: daily.top,
    me: {
      total: total.me,
      weekly: weekly.me,
      daily: daily.me,
    },
    entries: total.top,
  };
}

async function getAuthContext(request: Request, env: Env): Promise<{ user: UserCenterUser; cookieHeader: string } | null> {
  const cookieHeader = (request.headers.get("Cookie") || "").split(";")
    .map(part => part.trim()).find(part => part.startsWith("bdfz_uc_session="));
  if (!cookieHeader) return null;
  const response = await fetch(env.USER_CENTER_SESSION_ENDPOINT, {
    method: "GET",
    headers: { Cookie: cookieHeader }, redirect: "manual", signal: AbortSignal.timeout(8000),
  });
  if (response.status === 408 || response.status === 429 || response.status >= 500) throw new IdentityUnavailable();
  if (!response.ok) return null;
  const payload = (await response.json()) as UserCenterSession | null;
  if (payload?.authenticated === false) return null;
  if (!payload?.authenticated || !payload.user?.slug) throw new IdentityUnavailable();
  return {
    user: payload.user,
    cookieHeader,
  };
}

async function queueSyncEvent(
  env: Env,
  sessionId: string,
  authSubject: string,
  eventType: string,
  payload: Record<string, unknown>
): Promise<string> {
  const id = crypto.randomUUID();
  await env.DB.prepare(
    `INSERT INTO sync_outbox (id, session_id, auth_subject, event_type, payload_json, status, retry_count, updated_at)
     VALUES (?, ?, ?, ?, ?, 'pending', 0, CURRENT_TIMESTAMP)`
  )
    .bind(id, sessionId, authSubject, eventType, JSON.stringify(payload))
    .run();
  return id;
}

async function flushSyncOutbox(env: Env, sessionId: string, authSubject: string, cookieHeader: string, ids: string[]): Promise<void> {
  const { results } = await env.DB.prepare(
    `SELECT id, event_type, payload_json, retry_count
     FROM sync_outbox
     WHERE session_id = ? AND auth_subject = ? AND status = 'pending'
       AND id IN (${ids.map(() => "?").join(",")})
     ORDER BY created_at ASC
     LIMIT 30`
  )
    .bind(sessionId, authSubject, ...ids)
    .all<Record<string, unknown>>();
  for (const row of results || []) {
    try {
      const eventType = String(row.event_type || "");
      const payload = safeParseObject(row.payload_json);
      let endpoint = "";
      let method = "POST";
      if (eventType === "progress_sync") {
        endpoint = `${env.USER_CENTER_ORIGIN}/api/progress`;
        method = "PUT";
      } else if (eventType === "download_record") {
        endpoint = `${env.USER_CENTER_ORIGIN}/api/data-records`;
        method = "PUT";
      } else if (eventType === "mastery_report") {
        endpoint = env.REPORT_SYNC_ENDPOINT;
        method = "POST";
      } else {
        throw new Error(`Unknown sync event ${eventType}`);
      }
      const response = await fetch(endpoint, {
        method,
        headers: {
          "Content-Type": "application/json",
          Cookie: cookieHeader,
        },
        body: JSON.stringify(payload),
      });
      if (!response.ok) {
        throw new Error(`sync failed ${response.status}`);
      }
      await env.DB.prepare(
        `UPDATE sync_outbox SET status = 'done', updated_at = CURRENT_TIMESTAMP WHERE id = ?`
      )
        .bind(String(row.id))
        .run();
    } catch (error) {
      await env.DB.prepare(
        `UPDATE sync_outbox
         SET retry_count = retry_count + 1, last_error = ?, updated_at = CURRENT_TIMESTAMP
         WHERE id = ?`
      )
        .bind(error instanceof Error ? error.message.slice(0, 500) : String(error), String(row.id))
        .run();
    }
  }
}

function buildProgressSyncPayload(run: Record<string, unknown>, accuracy: number): Record<string, unknown> {
  const kind = String(run.kind || "");
  const targetLabel = cleanString(run.target_label, 120);
  const itemTitle =
    kind === MIXED_KIND
      ? `${targetLabel || "篇目"}字词挑战`
      : kind === GAOKAO_KIND
        ? "高考混编挑战"
      : `${kind === "function_word" ? "虚词" : "实词"}挑战`;
  return {
    siteKey: "wy",
    itemKey: `run:${String(run.id)}`,
    itemTitle,
    itemGroup: kind,
    itemType: "challenge_run",
    state: "done",
    completed: true,
    score: Math.round(accuracy * 100),
    meta: {
      progressPercent: Math.round(accuracy * 100),
      answeredCount: Number(run.answered_count || 0),
      correctCount: Number(run.correct_count || 0),
      runMode: String(run.mode || ""),
      targetCount: getRunTargetCount(run),
      targetLabel,
      targetKey: cleanString(run.target_key, 120),
    },
  };
}

function buildMasterySyncPayload(
  run: Record<string, unknown>,
  accuracy: number,
  reportId: string
): Record<string, unknown> {
  const kind = String(run.kind || "");
  const targetLabel = cleanString(run.target_label, 120);
  return {
    siteKey: "wy",
    itemKey: `run:${String(run.id)}`,
    itemTitle:
      kind === MIXED_KIND
        ? `${targetLabel || "篇目"}字词挑战`
        : kind === GAOKAO_KIND
          ? "高考混编挑战"
        : `${kind === "function_word" ? "虚词" : "实词"}挑战`,
    scorePercent: Math.round(accuracy * 100),
    isPerfect: accuracy === 1,
    challengeType: kind === MIXED_KIND ? "article" : kind === GAOKAO_KIND ? "gaokao_mix" : "gaokao",
    challengeIdentifier: kind === MIXED_KIND ? cleanString(run.target_key, 120) || reportId : reportId,
  };
}

function buildDownloadSyncPayload(reportId: string, format: "markdown" | "json"): Record<string, unknown> {
  return {
    siteKey: "wy",
    recordKind: "download",
    recordKey: `report:${reportId}:${format}`,
    sessionKey: `report:${reportId}`,
    title: `本次报告 ${format === "markdown" ? "Markdown" : "JSON"}`,
    summary: `report-${reportId}.${format === "markdown" ? "md" : "json"}`,
    itemGroup: "download",
    itemType: "report",
    contentFormat: "download-meta-v1",
    sourceUrl: `/api/report/${reportId}?format=${format}`,
    payload: {
      fileName: `report-${reportId}.${format === "markdown" ? "md" : "json"}`,
      fileUrl: `/api/report/${reportId}?format=${format}`,
      format,
      fileType: "report",
      sourceSessionKey: `report:${reportId}`,
    },
  };
}

function getRunTargetCount(run: Record<string, unknown>): number {
  return Math.max(1, Number(run.target_count || ROUND_SIZE));
}

function canonicalMode(rawMode: unknown): Mode {
  return String(rawMode || "").trim().toLowerCase() === "review" ? "review" : "ladder";
}

const FUNCTION_QUESTION_TYPES: QuestionType[] = ["xuci_pair_compare", "function_gloss", "function_profile"];

function kindForQuestionType(questionType: QuestionType): Kind {
  return FUNCTION_QUESTION_TYPES.includes(questionType)
    ? "function_word"
    : "content_word";
}

function reviewKindMatches(kind: Kind | undefined, questionType: QuestionType): boolean {
  if (!kind) return true;
  if (kind === MIXED_KIND) return ARTICLE_QUESTION_TYPES.includes(questionType);
  if (kind === GAOKAO_KIND) return GAOKAO_QUESTION_TYPES.includes(questionType);
  return kindForQuestionType(questionType) === kind;
}

function buildReviewTargetKey(termId: string, senseKey: string, questionType: QuestionType): string {
  return `${termId}::${senseKey}::${questionType}`;
}

async function signToken(env: Env, request: Request, payload: Record<string, unknown>): Promise<string> {
  const secret = getSigningSecret(env, request);
  const body = encoder.encode(JSON.stringify(payload));
  const key = await importHmacKey(secret);
  const signature = await crypto.subtle.sign("HMAC", key, body);
  return `${toBase64Url(body)}.${toBase64Url(new Uint8Array(signature))}`;
}

async function verifyToken(
  env: Env,
  request: Request,
  token: string
): Promise<Record<string, unknown> | null> {
  const [bodyPart, sigPart] = token.split(".");
  if (!bodyPart || !sigPart) return null;
  const secret = getSigningSecret(env, request);
  const key = await importHmacKey(secret);
  const bodyBytes = fromBase64Url(bodyPart);
  const sigBytes = fromBase64Url(sigPart);
  const valid = await crypto.subtle.verify("HMAC", key, sigBytes, bodyBytes);
  if (!valid) return null;
  const payload = safeParseObject(decoder.decode(bodyBytes));
  const exp = Number(payload.exp || 0);
  if (exp && exp < Math.floor(Date.now() / 1000)) return null;
  return payload;
}

async function importHmacKey(secret: string): Promise<CryptoKey> {
  return crypto.subtle.importKey(
    "raw",
    encoder.encode(secret),
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["sign", "verify"]
  );
}

function getSigningSecret(env: Env, request: Request): string {
  if (env.SIGNING_SECRET) return env.SIGNING_SECRET;
  const url = new URL(request.url);
  const hostname = url.hostname.toLowerCase();
  const hostHeader = (request.headers.get("Host") || "").split(":")[0].toLowerCase();
  const isLocalHost =
    hostname === "127.0.0.1" ||
    hostname === "localhost" ||
    hostHeader === "127.0.0.1" ||
    hostHeader === "localhost" ||
    url.protocol === "http:";
  if (isLocalHost || hostname.endsWith(".workers.dev")) {
    return DEV_SIGNING_SECRET;
  }
  throw new Error("SIGNING_SECRET is required in non-local environments");
}

async function enforceRateLimit(env: Env, sessionId: string, authSubject: string, ipHash: string): Promise<boolean> {
  const row = await env.DB.prepare(
    `SELECT COUNT(*) AS c
     FROM challenge_items
     WHERE session_id = ? AND answered_at IS NOT NULL AND answered_at >= datetime('now', '-60 seconds')`
  )
    .bind(sessionId)
    .first<Record<string, unknown>>();
  const count = Number(row?.c || 0);
  if (count <= 40) return true;
  await logAbuseEvent(env, sessionId, authSubject, ipHash, "rate_limit", { count });
  return false;
}

async function enforceFeedbackSubmitRateLimit(
  env: Env,
  sessionId: string,
  authSubject: string,
  ipHash: string
): Promise<boolean> {
  const row = await env.DB.prepare(
    `SELECT COUNT(*) AS c
     FROM abuse_events
     WHERE event_type = 'feedback_submit'
       AND (
         session_id = ?
         OR (? <> '' AND ip_hash = ?)
       )
       AND created_at >= datetime('now', '-60 minutes')`
  )
    .bind(sessionId, ipHash, ipHash)
    .first<Record<string, unknown>>();
  const count = Number(row?.c || 0);
  if (count < 10) return true;
  await logAbuseEvent(env, sessionId, authSubject, ipHash, "feedback_rate_limit", { count });
  return false;
}

async function logAbuseEvent(
  env: Env,
  sessionId: string,
  authSubject: string,
  ipHash: string,
  eventType: string,
  detail: Record<string, unknown>
): Promise<void> {
  await env.DB.prepare(
    `INSERT INTO abuse_events (id, session_id, auth_subject, ip_hash, event_type, detail_json)
     VALUES (?, ?, ?, ?, ?, ?)`
  )
    .bind(crypto.randomUUID(), sessionId, authSubject, ipHash, eventType, JSON.stringify(detail))
    .run();
}

function buildRelatedChallengeCounts(runtime: RuntimeData, termId: string): Record<string, number> {
  const counts: Record<string, number> = {};
  (Object.keys(runtime.examQuestions.challenge_bank) as QuestionType[]).forEach((questionType) => {
    counts[questionType] = (runtime.examQuestions.challenge_bank[questionType] || []).filter(
      (item) => item.term_id === termId || item.term_ids?.includes(termId)
    ).length;
  });
  return counts;
}

function pickEncouragement(correct: boolean, questionType: QuestionType): string {
  if (correct) {
    const options = {
      xuci_pair_compare: ["这一组关系抓得很稳。", "意义和用法都落点准确。", "这种北京卷对照题你已经上手了。"],
      default: ["这个义项拿住了。", "这一步判断是对的。", "语境义把得住，后面会更稳。"],
    };
    return stablePickText(
      questionType === "xuci_pair_compare" ? options.xuci_pair_compare : options.default,
      questionType
    );
  }
  const options = {
    xuci_pair_compare: ["这题先别急，下一轮会先追同词同考点。", "这组关系容易混，马上补一题相近干扰。", "先把这两个句子的连接关系分清。"],
    default: ["这题记住语境义，下一题会追同词复练。", "先把词义落稳，再进句意就顺了。", "错得有价值，后面会给你更贴近的追击题。"],
  };
  return stablePickText(
    questionType === "xuci_pair_compare" ? options.xuci_pair_compare : options.default,
    `${questionType}:wrong`
  );
}

function stablePickText(values: string[], seed: string): string {
  return values[stableNumber(seed, values.length)] || values[0] || "";
}

function normalizeSubmittedAnswer(value: unknown): ChallengeAnswerPayload | null {
  if (!value || typeof value !== "object") return null;
  const input = value as Record<string, unknown>;
  const label = cleanString(input.label, 2).toUpperCase();
  const keys = Array.isArray(input.keys)
    ? uniqueStrings(input.keys.map((item) => cleanString(item, 2).toUpperCase()))
    : [];
  if (label) return { label };
  if (keys.length) return { keys };
  return null;
}

function canonicalKind(value: unknown): Kind {
  const raw = cleanString(value, 40).toLowerCase();
  if (raw === "textbook_word" || raw === "mixed" || raw === "article" || raw === "ai_zici") return MIXED_KIND;
  if (raw === "gaokao_mix" || raw === "gaokao" || raw === "gaokao_mixed") return GAOKAO_KIND;
  if (raw === "xuci" || raw === "function_word") return "function_word";
  if (raw === "content_word") return "content_word";
  return GAOKAO_KIND;
}

function cleanString(value: unknown, maxLength: number): string {
  return String(value || "").trim().slice(0, maxLength);
}

function safeParseObject(input: unknown): Record<string, unknown> {
  if (!input) return {};
  if (typeof input === "object" && !Array.isArray(input)) return input as Record<string, unknown>;
  if (typeof input !== "string") return {};
  try {
    const parsed = JSON.parse(input) as unknown;
    return typeof parsed === "object" && parsed && !Array.isArray(parsed)
      ? (parsed as Record<string, unknown>)
      : {};
  } catch {
    return {};
  }
}

function safeParseStringArray(input: unknown): string[] {
  if (!input) return [];
  if (Array.isArray(input)) {
    return input.map((item) => cleanInlineText(item)).filter(Boolean);
  }
  if (typeof input !== "string") return [];
  try {
    const parsed = JSON.parse(input) as unknown;
    return Array.isArray(parsed) ? parsed.map((item) => cleanInlineText(item)).filter(Boolean) : [];
  } catch {
    return [];
  }
}

function safeParseFeedbackAnalyses(
  input: unknown
): Array<{ label: string; text: string; is_correct: boolean; analysis: string }> {
  if (!input || typeof input !== "string") return [];
  try {
    const parsed = JSON.parse(input) as unknown;
    if (!Array.isArray(parsed)) return [];
    return parsed
      .map((item) => {
        const row = item as Record<string, unknown>;
        return {
          label: cleanInlineText(row.label),
          text: cleanInlineText(row.text),
          is_correct: Boolean(row.is_correct),
          analysis: cleanInlineText(row.analysis),
        };
      })
      .filter((item) => item.label || item.text || item.analysis);
  } catch {
    return [];
  }
}

function formString(form: FormData, key: string, maxLength: number): string {
  const value = form.get(key);
  return typeof value === "string" ? cleanString(value, maxLength) : "";
}

function formBoolean(form: FormData, key: string): boolean {
  const value = form.get(key);
  if (typeof value !== "string") return false;
  const normalized = value.trim().toLowerCase();
  return normalized === "1" || normalized === "true" || normalized === "yes" || normalized === "on";
}

function asUploadedFile(
  value: unknown
): { size: number; type: string; arrayBuffer: () => Promise<ArrayBuffer> } | null {
  if (!value || typeof value !== "object") return null;
  const candidate = value as Record<string, unknown>;
  return typeof candidate.arrayBuffer === "function" && typeof candidate.type === "string"
    ? {
        size: Number(candidate.size || 0),
        type: String(candidate.type || ""),
        arrayBuffer: () => (candidate.arrayBuffer as () => Promise<ArrayBuffer>)(),
      }
    : null;
}

function cleanInlineText(value: unknown): string {
  return String(value || "").replace(/\s+/g, " ").trim();
}

function imageExtensionForMime(mime: string): string {
  const normalized = cleanInlineText(mime).toLowerCase();
  if (normalized === "image/jpeg" || normalized === "image/jpg") return "jpg";
  if (normalized === "image/webp") return "webp";
  if (normalized === "image/gif") return "gif";
  if (normalized === "image/svg+xml") return "svg";
  return "png";
}

function sanitizeFilename(value: string): string {
  return cleanInlineText(decodeURIComponent(value || "")).replace(/[^a-zA-Z0-9._-]+/g, "-").slice(0, 120);
}

function buildFeedbackIssueTitle(sourceLabel: string, stem: string, challengeId: string): string {
  const source = cleanInlineText(sourceLabel) || "題目";
  const stemSnippet = cleanInlineText(stem).slice(0, 56);
  return `[題目反饋] ${source} · ${stemSnippet || challengeId || "未命名題目"}`;
}

function buildFeedbackIssueBody(input: {
  reporterName: string;
  anonymous: boolean;
  challengeId: string;
  kind: string;
  questionType: string;
  termId: string;
  sourceKind: string;
  sourceLabel: string;
  sourceTitle: string;
  stem: string;
  sentence: string;
  passage: string;
  contextWindow: string[];
  correctLabel: string;
  correctText: string;
  explanation: string;
  optionAnalyses: Array<{ label: string; text: string; is_correct: boolean; analysis: string }>;
  message: string;
  pageUrl: string;
  screenshotUrl: string;
}): string {
  const contextBlock = input.contextWindow.length
    ? input.contextWindow.map((line) => `- ${line}`).join("\n")
    : "- （無）";
  const optionBlock = input.optionAnalyses.length
    ? input.optionAnalyses
        .map(
          (item) =>
            `- ${item.label || "?"} ${item.text || ""}${item.is_correct ? " [正解]" : ""}\n  - ${item.analysis || "（無解析）"}`
        )
        .join("\n")
    : "- （無）";
  const screenshotBlock = input.screenshotUrl
    ? `\n## 截圖\n\n[打開截圖](${input.screenshotUrl})\n\n![](${input.screenshotUrl})\n`
    : "";
  return `## 用戶反饋

- 反饋人：${input.reporterName}${input.anonymous ? "（匿名）" : ""}
- challenge_id：${input.challengeId}
- 詞類：${input.kind}
- 題型：${input.questionType}
- term_id：${input.termId}
- 題源類型：${input.sourceKind}
- 題源標籤：${input.sourceLabel || "（無）"}
- 題源篇目：${input.sourceTitle || "（無）"}
- 回報頁面：${input.pageUrl || "（無）"}

## 問題描述

${input.message}

## 題幹

${input.stem}

## 原句 / 片段

${input.sentence || input.passage || "（無）"}

## 上下文

${contextBlock}

## 正解與解析

- 正解：${input.correctLabel || "（無）"} ${input.correctText || ""}
- 總解析：${input.explanation || "（無）"}

## 選項逐項解析

${optionBlock}${screenshotBlock}
`;
}

async function createGitHubIssue(
  env: Env,
  title: string,
  body: string
): Promise<{ number: number; html_url: string }> {
  const owner = cleanInlineText(env.GITHUB_FEEDBACK_OWNER);
  const repo = cleanInlineText(env.GITHUB_FEEDBACK_REPO);
  const token = cleanInlineText(env.GITHUB_FEEDBACK_TOKEN);
  if (!owner || !repo || !token) {
    throw new Error("GitHub feedback integration is not configured");
  }
  const response = await fetch(`https://api.github.com/repos/${owner}/${repo}/issues`, {
    method: "POST",
    headers: {
      Accept: "application/vnd.github+json",
      Authorization: `Bearer ${token}`,
      "Content-Type": "application/json",
      "User-Agent": "wenyan-shixuci-feedback",
      "X-GitHub-Api-Version": "2022-11-28",
    },
    body: JSON.stringify({ title, body }),
  });
  const payload = (await response.json().catch(() => null)) as Record<string, unknown> | null;
  if (!response.ok) {
    throw new Error(
      cleanInlineText(payload?.message) || `GitHub issue creation failed with ${response.status}`
    );
  }
  return {
    number: Number(payload?.number || 0),
    html_url: cleanInlineText(payload?.html_url),
  };
}

function json(payload: unknown, status = 200): Response {
  return new Response(JSON.stringify(payload), {
    status,
    headers: { "Content-Type": "application/json; charset=utf-8" },
  });
}

function clampNumber(value: number, min: number, max: number): number {
  return Math.max(min, Math.min(max, value));
}

function uniqueStrings(values: string[]): string[] {
  return [...new Set(values.filter(Boolean))];
}

function stableNumber(seed: string, modulo: number): number {
  if (modulo <= 0) return 0;
  const digest = hashSync(seed);
  return parseInt(digest.slice(0, 8), 16) % modulo;
}

function hashSync(value: string): string {
  const bytes = encoder.encode(value);
  let hash = 2166136261;
  for (const byte of bytes) {
    hash ^= byte;
    hash = Math.imul(hash, 16777619);
  }
  return Math.abs(hash >>> 0).toString(16).padStart(8, "0");
}

async function sha256Hex(value: string): Promise<string> {
  const digest = await crypto.subtle.digest("SHA-256", encoder.encode(value));
  return [...new Uint8Array(digest)].map((byte) => byte.toString(16).padStart(2, "0")).join("");
}

function toBase64Url(input: Uint8Array | ArrayBuffer): string {
  const bytes = input instanceof Uint8Array ? input : new Uint8Array(input);
  let binary = "";
  bytes.forEach((byte) => {
    binary += String.fromCharCode(byte);
  });
  return btoa(binary).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/g, "");
}

function fromBase64Url(value: string): Uint8Array {
  const normalized = value.replace(/-/g, "+").replace(/_/g, "/");
  const padded = normalized + "===".slice((normalized.length + 3) % 4);
  const binary = atob(padded);
  const bytes = new Uint8Array(binary.length);
  for (let index = 0; index < binary.length; index += 1) {
    bytes[index] = binary.charCodeAt(index);
  }
  return bytes;
}

const encoder = new TextEncoder();
const decoder = new TextDecoder();
