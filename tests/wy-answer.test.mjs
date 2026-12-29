import assert from "node:assert/strict";
import { test } from "node:test";
import { fixture } from "./wy-fixture.mjs";

const terms = ["名", "故", "古", "顧", "名", ""];
const tables = ["challenge_items", "challenge_runs", "user_term_mastery", "review_queue", "player_kind_state", "badge_unlocks"];
const snapshot = db => tables.map(t => db.prepare("SELECT * FROM " + t + " ORDER BY rowid").all());

function setup(target = 2, mode = "ladder") {
  const f = fixture();
  const { db, env } = f;
  db.exec("INSERT INTO anon_sessions(id,alias) VALUES ('P','P'), ('Q','Q')");
  const run = id => db.prepare("INSERT INTO challenge_runs(id,session_id,kind,mode,target_count) VALUES(?,'P','content_word',?,?)")
    .run(id, mode, target);
  const item = (id, rid) => db.prepare(`INSERT INTO challenge_items
    (id, run_id, session_id, question_type, kind, term_id, sense_key, prompt_json, answer_json)
    VALUES(?,?,'P','content_gloss','content_word','名','K','{}','{}')`).run(id, rid);
  run("U");
  item("a", "U");
  item("b", "U");
  const commit = (itemId = "a", correct = true, termIds = terms, runId = "U") =>
    f.commitAnswer(env, { sessionId:"P", runId, itemId, kind:"content_word", senseKey:"K",
      questionType:"content_gloss", reviewType:"content_gloss", termIds, correct,
      scoreDelta:correct ? 12 : -4, stored:JSON.stringify({label:correct ? "B" : "A"}) });
  return { ...f, commit, run, item };
}

test("same signed item in two clients, conflicting answers and replay preserve the winner", async () => {
  const { db, request, runtime, env } = fixture();
  try {
    runtime.examQuestions.challenge_bank.content_gloss[0].term_ids = terms;
    const { view } = await (await request("/api/bootstrap")).json();
    const { item, run } = await (await request("/api/challenge/next?kind=gaokao_mix", view)).json();
    db.prepare("UPDATE challenge_runs SET target_count=1 WHERE id=?").run(run.id);
    const objects = [];
    env.REPORTS = { put: async key => objects.push(key) };
    const post = async label => {
      const body = JSON.stringify({answerToken: item.answerToken, answer:{label}});
      const res = await request("/api/challenge/answer", view, body);
      return { status:res.status, ...await res.json() };
    };
    const results = await Promise.all([post("A"), post("B")]);
    const wins = results.filter(r => r.roundCompleted);
    assert.equal(wins.length, 1);
    const winner = wins[0].result;
    assert.ok(results.every(r => r.status === 200 || r.status === 422));
    assert.equal(db.prepare("SELECT COUNT(*) n FROM session_reports").get().n, 1);
    assert.equal(objects.length, 2);
    assert.equal(db.prepare("SELECT COUNT(*) n FROM sync_outbox WHERE session_id!='auth:a' AND status='done'").get().n, 2);
    const saved = snapshot(db);
    const replay = await post(winner.correct ? "A" : "B");
    assert.ok(replay.alreadyAnswered);
    assert.deepEqual(replay.result.submittedAnswer, winner.submittedAnswer);
    assert.deepEqual(snapshot(db), saved);
    assert.equal(db.prepare("SELECT rounds_played n FROM player_kind_state").get().n, 1);
    assert.equal(db.prepare("SELECT max(attempts) n FROM user_term_mastery").get().n, 1);
    assert.equal(objects.length, 2);
  } finally { db.close(); }
});

test("every intermediate failure including final item update rolls back all answer and tier writes", async () => {
  for (const correct of [true,false]) {
    const { db, env, commit } = setup(1);
    try {
      const baseline = snapshot(db);
      const batch = env.DB.batch;
      let count;
      let fail = 0;
      env.DB.batch = statements => {
        if (statements.length > 2) {
          count = statements.length;
          if (fail < count) statements[fail].execute = () => { throw new Error("injected"); };
        }
        return batch(statements);
      };
      do {
        await assert.rejects(commit("a", correct), /injected/);
        assert.deepEqual(snapshot(db), baseline);
      } while (++fail < count);
      assert.ok(count >= 7);
      assert.ok((await commit("a", correct)).round);
      assert.equal(await commit("a", !correct), null);
    } finally { db.close(); }
  }
});

test("a real SQL constraint failure halfway through a multi-chunk answer leaves no partial result", async () => {
  const {db,commit} = setup(1);
  try {
    const baseline = snapshot(db);
    const ids = Array.from({length:130}, (_,i) => "term" + i);
    db.exec(`CREATE TRIGGER late_error BEFORE INSERT ON user_term_mastery WHEN new.term_id='term128'
      BEGIN SELECT RAISE(ABORT, 'injected'); END`);
    await assert.rejects(commit("a",false,ids), /injected/);
    assert.deepEqual(snapshot(db), baseline);
    db.exec("DROP TRIGGER late_error");
    await commit("a",false,ids);
    for (const t of ["user_term_mastery","review_queue"]) {
      assert.equal(db.prepare("SELECT COUNT(*) n FROM " + t).get().n, 130);
    }
  } finally { db.close(); }
});

test("a lost or incomplete write response never retries a possible commit", async () => {
  for (const fail of ["transport", "metadata", "truncated"]) {
    const { db, env, commit } = setup(1);
    try {
      const batch = env.DB.batch;
      let writes = 0;
      env.DB.batch = statements => {
        const result = batch(statements);
        if (statements.length > 2) {
          writes++;
          if (fail === "transport") throw new Error("transport");
          if (fail === "truncated") result.pop();
          if (fail === "metadata") delete result[0].meta.changes;
        }
        return result;
      };
      await assert.rejects(commit(), /transport|unknown|incomplete/);
      assert.equal(writes, 1);
      const committed = snapshot(db);
      assert.equal(await commit("a",false), null);
      assert.deepEqual(snapshot(db), committed);
      assert.equal(db.prepare("SELECT answered_count n FROM challenge_runs WHERE id='U'").get().n, 1);
    } finally { db.close(); }
  }
});

test("three stale term revisions have no effect on the item, other terms or round", async () => {
  const { db, env, commit } = setup(1);
  try {
    db.exec(`INSERT INTO user_term_mastery(session_id,term_id,sense_key,question_type) VALUES('P','顧','K','content_gloss')`);
    const batch = env.DB.batch;
    let writes = 0;
    env.DB.batch = statements => {
      if (statements.length > 2) {
        writes++;
        db.exec("UPDATE user_term_mastery SET attempts=attempts+1");
      }
      return batch(statements);
    };
    assert.equal(await commit("a",false), null);
    assert.equal(writes, 3);
    assert.equal(db.prepare("SELECT submitted_answer_json FROM challenge_items WHERE id='a'").get().submitted_answer_json, null);
    assert.equal(db.prepare("SELECT answered_count n FROM challenge_runs WHERE id='U'").get().n, 0);
    assert.deepEqual([...db.prepare("SELECT attempts FROM user_term_mastery").all()].map(x=>x.attempts), [3]);
    assert.equal(db.prepare("SELECT COUNT(*) n FROM review_queue").get().n, 0);
    env.DB.batch = batch;
    assert.ok(await commit("a",false));
    assert.equal(db.prepare("SELECT attempts n FROM user_term_mastery WHERE term_id='顧'").get().n, 4);
  } finally { db.close(); }
});

test("two distinct items finishing a round cannot double-promote or exceed the target", async () => {
  for (const target of [1,2]) {
    const { db, commit } = setup(target);
    try {
      const results = await Promise.all([commit("a"),commit("b")]);
      assert.equal(results.filter(Boolean).length, target);
      assert.equal(results.filter(r => r?.round).length, 1);
      assert.equal(results.flatMap(r => r?.badges ?? []).length, 1);
      const run = db.prepare("SELECT * FROM challenge_runs WHERE id='U'").get();
      assert.equal(run.answered_count, target);
      assert.equal(run.status, "finished");
      assert.equal(run.score, target*12);
      const player = db.prepare("SELECT * FROM player_kind_state").get();
      assert.equal(player.rounds_played, 1);
      assert.equal(player.total_answered, target);
      assert.equal(player.tier_index, 2);
      assert.equal(db.prepare("SELECT COUNT(*) n FROM user_term_mastery WHERE attempts=?").get(target).n, 4);
    } finally { db.close(); }
  }
});

test("simultaneous independent runs award one shared badge and both promotions", async () => {
  const { db, commit, run, item } = setup(1);
  try {
    run("V");
    item("c","V");
    const results = await Promise.all([commit(),commit("c",true,["義"],"V")]);
    assert.equal(results.flatMap(r=>r.badges).length,1);
    assert.deepEqual(results.map(r=>r.round.fromTier.tierIndex), [1,2]);
    const player = db.prepare("SELECT * FROM player_kind_state").get();
    assert.equal(player.tier_index,3);
    assert.equal(player.perfect_streak,2);
    assert.equal(player.rounds_played,2);
  } finally { db.close(); }
});

test("a stale early-end of review cannot replace the last answer or promote the player", async () => {
  const {db,env,commit,finalizeRound} = setup(1, "review");
  try {
    const run = db.prepare("SELECT * FROM challenge_runs WHERE id='U'").get();
    const answer = await commit();
    assert.ok(answer.round.perfect && !answer.round.promoted);
    const before = snapshot(db);
    assert.equal(await finalizeRound(env,"P",run),null);
    assert.deepEqual(snapshot(db),before);
    const player = db.prepare("SELECT * FROM player_kind_state").get();
    assert.equal(player.rounds_played,0);
    assert.equal(player.last_result,"reviewed");
  } finally { db.close(); }
});

test("an old pending review is marked done before badge checks, other owners remain untouched", async () => {
  for (const correct of [true, false]) {
    const {db,commit} = setup(4);
    try {
      db.exec(`UPDATE challenge_runs SET answered_count=3, correct_count=3, streak=3, max_streak=3 WHERE id='U';
        INSERT INTO review_queue(id,session_id,term_id,sense_key,question_type,due_at)
        VALUES ('x','P','名','K','content_gloss','2020'),('y','Q','名','K','content_gloss','2020')`);
      const saved = await commit("a",correct);
      assert.equal(saved.badges.some(b=>b.key==="review-tamer"),correct);
      assert.equal(db.prepare("SELECT status FROM review_queue WHERE id='y'").get().status,"pending");
      assert.equal(db.prepare("SELECT status FROM review_queue WHERE id='x'").get().status,correct ? "done" : "pending");
    } finally { db.close(); }
  }
});

test("a previously finished run or a different owner cannot consume an unanswered item", async () => {
  const {db,commit} = setup(4);
  try {
    db.exec("UPDATE challenge_items SET session_id='Q' WHERE id='a'");
    const snapshotA = snapshot(db);
    assert.equal(await commit(),null);
    assert.deepEqual(snapshot(db),snapshotA);
    db.exec("UPDATE challenge_runs SET status='finished' WHERE id='U'");
    const snapshotB = snapshot(db);
    assert.equal(await commit("b"),null);
    assert.deepEqual(snapshot(db),snapshotB);
  } finally { db.close(); }
});
