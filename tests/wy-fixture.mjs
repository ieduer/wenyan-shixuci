import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { stripTypeScriptTypes } from "node:module";
import { DatabaseSync } from "node:sqlite";
import vm from "node:vm";

export function fixture() {
  const source = readFileSync(new URL("../src/index.ts", import.meta.url), "utf8");
  const db = new DatabaseSync(":memory:");
  for (const migration of ["0001_init", "0002_player_kind_state", "0003_review_run_targets", "0004_article_targets", "0005_user_activity_logs"]) {
    db.exec(readFileSync(new URL("../migrations/" + migration + ".sql", import.meta.url), "utf8"));
  }
  db.exec(`INSERT INTO anon_sessions(id, alias) VALUES ('auth:a','a'), ('device','guest');
    INSERT INTO challenge_runs(id,session_id,kind,mode) VALUES ('old','auth:a','content_word','ladder');
    INSERT INTO challenge_items(id,run_id,session_id,question_type,kind,term_id,sense_key,prompt_json,answer_json,answered_at)
    VALUES ('legacy','old','auth:a','content_gloss','content_word','term','sense','{}','{}',CURRENT_TIMESTAMP);
    INSERT INTO sync_outbox(id,session_id,auth_subject,event_type,payload_json) VALUES ('old','auth:a','a','progress_sync','{}')`);
  const account = { session: "first", slug: "a", scope: "a".repeat(64), events: 0 };
  const item = { challenge_id: "q", term_id: "content::顧", kind: "content_word", priority_level: 1,
    question_type: "content_gloss", source_kind: "exam", stem: "「顧」在句中是什麼意思？", sentence: "顧野有麥場。",
    options: [{label:"A", text:"照顧"}, {label:"B", text:"回頭看"}] };
  const runtime = {
    termsFunction: [], termsContent: [], textbookArticleCatalog: [{article_id:"x",title:"狼",challenge_count:10}],
    textbookArticleBank: { x: { items: [{ ...item, question_type:"sentence_meaning", source_kind:"textbook", article_id:"x" }] } },
    examQuestions: { challenge_bank: { content_gloss: [item] } },
    answerKeys: { q: { explanation: "原解析：顧，回頭看。", correct_label: "B", correct_text: "回頭看" } },
  };
  const env = {
    SIGNING_SECRET: crypto.randomUUID(), USER_CENTER_ORIGIN: "https://uc.invalid",
    USER_CENTER_SESSION_ENDPOINT: "https://uc.invalid/session",
    REPORT_SYNC_ENDPOINT: "https://uc.invalid/report",
    ASSETS: { fetch: () => new Response("asset") },
    DB: { batch(statements) {
      db.exec("BEGIN");
      try {
        const results = statements.map(s => s.execute());
        db.exec("COMMIT");
        return results;
      } catch (error) {
        db.exec("ROLLBACK");
        throw error;
      }
    }, prepare(sql) {
      return { bind: (...args) => ({
        execute() {
          assert.ok(args.length <= 100);
          const changes = () => db.prepare("SELECT total_changes() n").get().n;
          const before = changes();
          const results = db.prepare(sql).all(...args);
          return { success: true, results, meta: { changes: changes() - before } };
        },
        first: () => db.prepare(sql).get(...args),
        all: () => ({ results: db.prepare(sql).all(...args) }),
        run: () => ({ meta: db.prepare(sql).run(...args) }),
      }) };
    } },
  };
  const sandbox = {
    crypto, AbortSignal, TextEncoder, TextDecoder, Response, Request, Headers, URL, btoa, atob, console, runtime,
    fetch: async (url, init) => {
      if (init.method === "PUT" && url === env.USER_CENTER_ORIGIN + "/api/progress") return Response.json({ok:true});
      if (init.method === "POST" && url === env.REPORT_SYNC_ENDPOINT) return Response.json({ok:true});
      assert.equal(init.method, "GET");
      assert.equal(init.redirect, "manual");
      const profile = String(url) === env.USER_CENTER_SESSION_ENDPOINT;
      if (account.redirect === (profile ? "profile" : "context")) {
        return new Response(null, { status: account.status, headers: { Location: "https://invalid.test/redirect" } });
      }
      assert.equal(init.headers.Cookie, "bdfz_uc_session=" + account.session);
      if (!account.scope) return new Response(null, {status:401});
      if (String(url) === env.USER_CENTER_SESSION_ENDPOINT) {
        return Response.json({ authenticated:true, user: { slug:account.slug, displayName:"同名" } });
      }
      assert.equal(String(url), env.USER_CENTER_ORIGIN + "/api/learning-operations?context=1");
      return Response.json({ ok:true, schemaVersion:"bdfz-learning-operation-v1", scope:account.scope });
    },
  };
  const code = stripTypeScriptTypes(source.replace(/^import .*;$/m, "").replace("export default {", "const worker = {"));
  const { worker, commitAnswer, finalizeRound } = vm.runInNewContext(code + "\nloadRuntime = () => runtime; ({ worker, commitAnswer, finalizeRound })", sandbox);
  function request(path, view, body, track = !body && !path.startsWith("/api/challenge/next")) {
    const headers = { Cookie:"wy_session=old" + (account.session ? "; bdfz_uc_session=" + account.session : "") };
    if (view) headers["X-WY-View"] = view;
    const req = new Request("https://wy.invalid" + path, { headers, method:body ? "POST" : "GET", body });
    return worker.fetch(req, env, track ? { waitUntil() { account.events++; } } : undefined);
  }
  return { db, account, runtime, request, env, commitAnswer, finalizeRound };
}
