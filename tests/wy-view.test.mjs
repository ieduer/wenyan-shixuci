import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { stripTypeScriptTypes } from "node:module";
import { DatabaseSync } from "node:sqlite";
import vm from "node:vm";
import { test } from "node:test";

test("original submission receipt reads only that answered row in the same UC session", async () => {
  const source = readFileSync(new URL("../src/index.ts", import.meta.url), "utf8");
  const db = new DatabaseSync(":memory:");
  db.exec(readFileSync(new URL("../migrations/0001_init.sql", import.meta.url), "utf8"));
  db.exec(`INSERT INTO anon_sessions(id,alias) VALUES ('auth:a','a');
    INSERT INTO challenge_runs(id,session_id,kind,mode) VALUES ('r','auth:a','content_word','ladder');
    INSERT INTO challenge_items(id,run_id,session_id,question_type,kind,term_id,sense_key,prompt_json,answer_json)
    VALUES ('i','r','auth:a','content_gloss','content_word','term','sense',
      '{"challengeId":"q","questionType":"content_gloss","responseMode":"single_select","termIds":[],"options":[]}',
      '{"label":"B"}')`);
  let readOnly = false;
  let user = "a";
  const keys = { q: { explanation: "original", correct_label: "B" } };
  const env = {
    SIGNING_SECRET: crypto.randomUUID(),
    USER_CENTER_SESSION_ENDPOINT: "https://invalid.test/session",
    DB: { prepare(sql) {
      if (readOnly) assert.match(sql, /^SELECT prompt_json, answer_json, submitted_answer_json, correct\s+FROM challenge_items/);
      return { bind: (...args) => ({
        first: () => db.prepare(sql).get(...args),
        run: () => db.prepare(sql).run(...args),
      }) };
    } },
  };
  const sandbox = {
    crypto, TextEncoder, TextDecoder, Response, URL, btoa, atob, console,
    answerKeysData: keys,
    fetch: async (url, init) => {
      assert.equal(url, env.USER_CENTER_SESSION_ENDPOINT);
      assert.equal(init.method, "GET");
      return user ? Response.json({ authenticated: true, user: { slug: user } }) : new Response(null, { status: 503 });
    },
  };
  const code = stripTypeScriptTypes(source.replace(/^import .*;$/m, "").replace("export default {", "const worker = {"));
  const { worker, signToken } = vm.runInNewContext(code + `
    loadRuntime = () => ({answerKeys:answerKeysData});
    ensureAnonSession = () => ({id:"guest"});
    enforceRateLimit = () => true;
    getRun = () => null;
    resolveRelevantTermIds = () => [];
    countPendingReview = () => 0;
    flushSyncOutbox = updateRunAfterAnswer = updateMasteryRows = updateReviewQueue = () => {};
    ({worker, signToken})`, sandbox);
  let session = "first";
  function req(path, headers = {}, body) {
    return new Request("https://invalid.test/api/" + path, {
      headers: { Cookie: "bdfz_uc_session=" + session, ...headers },
      method: body ? "POST" : "GET", body: body && JSON.stringify(body),
    });
  }
  let events = 0;
  const read = r => worker.fetch(r, env, { waitUntil() { events++; } });
  env.ASSETS = { fetch: () => new Response("fixture") };
  await read(new Request("https://invalid.test/?return=1"));
  await read(new Request("https://invalid.test/index.html?return=1"));
  assert.equal(events, 0);
  const { view } = await (await read(req("identity"))).json();
  assert.ok(view);
  const token = await signToken(env, req("identity"), { type: "answer", sid: "auth:a", iid: "i", rid: "r" });
  const submit = () => worker.fetch(req("challenge/answer", { "X-WY-View": view },
    { answerToken: token, answer: { label: "A" } }), env);
  session = "different";
  assert.equal((await submit()).status, 409);
  assert.equal(db.prepare("SELECT answered_at FROM challenge_items").get().answered_at, null);
  session = "first";
  const { returnReceipt } = await (await submit()).json();
  assert.ok(returnReceipt);
  const original = db.prepare("SELECT * FROM challenge_items").get();
  const count = () => db.prepare("SELECT total_changes() AS n").get().n;
  const before = count();
  readOnly = true;
  const reopen = (receipt = returnReceipt) => read(req("challenge/return", { "X-WY-Return": receipt }));
  const result = await reopen();
  assert.match(result.headers.get("cache-control"), /no-store/);
  const body = await result.json();
  assert.equal(body.submitted.label, "A");
  assert.equal(body.answer.label, "B");
  assert.equal(body.correct, false);
  assert.equal(body.explanation, "original");
  keys.q.explanation = "new";
  assert.equal((await (await reopen()).json()).explanation, null);
  session = "second";
  assert.equal((await reopen()).status, 403);
  session = "first";
  for (user of ["b", null]) assert.equal((await reopen()).status, 403);
  user = "a";
  assert.equal((await reopen(token)).status, 403);
  assert.equal((await reopen("invalid")).status, 403);
  const claims = JSON.parse(Buffer.from(returnReceipt.split(".")[0], "base64url"));
  const expired = await signToken(env, req("identity"), { ...claims, exp: 1 });
  assert.equal((await reopen(expired)).status, 403);
  assert.equal(count(), before);
  assert.deepEqual(db.prepare("SELECT * FROM challenge_items").get(), original);
  db.exec("UPDATE challenge_items SET correct=1");
  assert.equal((await reopen()).status, 403);
  db.exec("UPDATE challenge_items SET correct=0, answered_at=NULL");
  assert.equal((await reopen()).status, 403);
  assert.equal(events, 0);
  db.close();
});
