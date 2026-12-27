import assert from "node:assert/strict";
import { test } from "node:test";
import { fixture } from "./wy-fixture.mjs";

test("scoped recovery, immutable feedback, pending draft, guest and account isolation", async () => {
  const { db, account, runtime, request } = fixture();
  const changes = () => db.prepare("SELECT total_changes() n").get().n;
  const get = async (path, view, body, track) => {
    const r = await request("/api/" + path, view, body && JSON.stringify(body), track);
    assert.equal(r.headers.get("set-cookie"), null);
    const data = await r.json();
    assert.equal(r.status, 200, JSON.stringify(data));
    return data;
  };
  await request("/?return=1");
  await request("/index.html?return=1");
  await request("/?draft=fixture");
  const baseline = changes();
  const { view, player } = await get("bootstrap");
  assert.match(player.ownerId, /^wy2:[0-9a-f]{64}$/);
  assert.equal((await get("challenge/return")).rows.length, 0);
  assert.equal(changes(), baseline);
  const next = "challenge/next?kind=gaokao_mix";
  const { item } = await get(next, view);
  const draft = "challenge/draft?id=" + item.id;
  const before = changes();
  account.session = "second";
  account.slug = "renamed";
  const second = (await get("identity")).view;
  assert.notEqual(second, view);
  assert.equal((await request("/api/" + next, view)).status, 409);
  const resumed = await get(draft, second);
  assert.equal(resumed.item.id, item.id);
  assert.doesNotMatch(JSON.stringify(resumed), /原解析|correct_label/);
  assert.deepEqual((await get("challenge/return")).pending, [item.id]);
  assert.equal(changes(), before);
  const post = { answerToken:resumed.item.answerToken, answer:{label:"A"} };
  const result = await get("challenge/answer", second, post);
  assert.equal(result.result.scoreDelta, -4);
  assert.equal(result.itemId, item.id);
  runtime.answerKeys.q.explanation = "新版";
  const repeated = await get("challenge/answer", second, post);
  assert.equal(repeated.alreadyAnswered, true);
  assert.match(repeated.result.answerKey.explanation, /原解析/);
  assert.equal(db.prepare("SELECT answered_count n FROM challenge_runs WHERE id != 'old'").get().n, 1);
  assert.equal((await request("/api/" + draft, second)).status, 404);
  db.prepare("UPDATE challenge_runs SET status='finished' WHERE id=?").run(resumed.run.id);
  const again = await get(next, second);
  assert.notEqual(again.item.id, item.id);
  assert.equal(again.item.prompt.challengeId, item.prompt.challengeId);
  const another = await get("challenge/answer", second, { ...post, answerToken:again.item.answerToken });
  assert.equal(another.result.scoreDelta, -4);
  assert.equal(another.result.answerKey.explanation, "新版");
  const clone = db.prepare(`INSERT INTO challenge_items
    (id,run_id,session_id,question_type,kind,term_id,sense_key,prompt_json,answer_json,submitted_answer_json,correct,score,answered_at)
    SELECT ?,run_id,session_id,question_type,kind,term_id,sense_key,prompt_json,answer_json,submitted_answer_json,0,0,answered_at
    FROM challenge_items WHERE id = ?`);
  for (let i = 0; i < 21; i++) clone.run("test" + i, item.id);
  const frozen = changes();
  const history = await get("challenge/return");
  const tail = await get("challenge/return?before=" + encodeURIComponent(history.before));
  const rows = history.rows.concat(tail.rows);
  assert.equal(new Set(rows.map(row => row.id)).size, 23);
  assert.equal(rows.filter(row => row.score === 0).length, 21);
  assert.equal(rows.filter(row => row.feedback.explanation.includes("原解析")).length, 22);
  assert.equal(rows.find(row => row.id === again.item.id).feedback.explanation, "新版");
  assert.deepEqual(history.progress, {answered:23, runs:2, correct:0});
  account.scope = "b".repeat(64);
  assert.deepEqual((await get("challenge/return")).rows, []);
  assert.equal((await request("/api/challenge/answer", second, JSON.stringify(post))).status, 409);
  account.scope = "";
  assert.equal((await request("/api/bootstrap")).status, 401);
  account.scope = "malformed";
  assert.equal((await request("/api/challenge/return")).status, 503);
  account.session = "";
  assert.equal((await request("/api/challenge/return")).status, 401);
  assert.equal((await get("bootstrap")).view, "public");
  for (const path of [next, "challenge/next?kind=textbook_word&articleId=x"]) {
    const guest = await get(path, "public", null, true);
    const answer = await get("challenge/answer", "public", { ...post, answerToken:guest.item.answerToken }, true);
    assert.equal(answer.result.answerKey.correct_label, "B");
  }
  assert.equal(changes(), frozen);
  assert.equal(account.events, 0);
  assert.equal(db.prepare("SELECT status FROM sync_outbox WHERE id='old'").get().status, "pending");
  assert.equal(db.prepare("SELECT session_id FROM challenge_items WHERE id='legacy'").get().session_id, "auth:a");
  db.close();
});

test("UC context and profile redirects are terminal", async () => {
  const { db, account, request } = fixture();
  for (account.redirect of ["context","profile"]) {
    for (account.status of [301,302,303,307,308]) {
      assert.equal((await request("/api/bootstrap")).status, 401);
    }
  }
  db.close();
});

test("UC context or profile outage is unavailable, not a guest or confirmed logout", async () => {
  const {db, account, request} = fixture();
  try {
    const baseline = db.prepare("SELECT total_changes() n").get().n;
    const view = (await (await request("/api/identity")).json()).view;
    for (account.redirect of ["context", "profile"]) {
      for (account.status of [408, 429, 502, 503]) {
        const result = await request("/api/bootstrap");
        assert.equal(result.status, 503);
        assert.match(result.headers.get("cache-control"), /no-store/);
        if (account.redirect === "context") {
          assert.equal((await request("/api/identity")).status, 503);
          assert.equal((await request("/api/challenge/return")).status, 503);
        }
      }
    }
    account.redirect = null;
    assert.equal((await (await request("/api/identity")).json()).view, view);
    assert.equal(db.prepare("SELECT total_changes() n").get().n, baseline);
  } finally { db.close(); }
});
