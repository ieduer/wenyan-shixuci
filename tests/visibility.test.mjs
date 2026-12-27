import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import vm from "node:vm";
import { setImmediate as tick } from "node:timers/promises";

const app = readFileSync(new URL("../public/app.js", import.meta.url), "utf8");

for (const review of [true, false]) {
  for (const owner of ["B", "A"]) {
    test(`${review ? "return" : "bootstrap"}: delayed A identity after foregrounding as ${owner}`, async () => {
      const calls = [], paints = [];
      const shell = {
        style: {},
        set innerHTML(value) { if (value.includes("private-A")) paints.push("A"); },
        replaceChildren() {},
      };
      const window = new EventTarget();
      const document = Object.assign(new EventTarget(), {
        hidden: false, documentElement: { dataset: {} },
        querySelector: key => key === ".shell" ? shell : { addEventListener() {}, reset() {} },
        querySelectorAll: () => [], createElement: () => ({}),
      });
      const location = { search: review ? "?return=1" : "" };
      Object.assign(window, { location, localStorage: { getItem: () => null } });
      let who = "A";
      const first = Promise.withResolvers();
      const fetch = async (url, init) => {
        calls.push([url, init.method || "GET"]);
        if (url === "/api/identity") {
          if (calls.length === 2) await first.promise;
          return Response.json({ view: calls.length === 2 ? "A" : who });
        }
        return Response.json({
          view: "A", pending: [], progress: {}, rows: [{ prompt: { stem: "private-A", options: [] },
          answer: { label: "B" }, submitted: { label: "A" } }],
        });
      };
      const ctx = vm.createContext({ window, document, location, fetch, AbortSignal, Headers, FormData,
        sessionStorage: { getItem: () => "fixture" }, URLSearchParams, console });
      // Keep the real startup, visibility listeners, API and return renderer.
      vm.runInContext(app + `
        function getAuditDeviceId() { return "synthetic"; }
        function closeFeedbackModal() {}
        function renderShell() {}
        function setFeedbackStatus() {}
        function chooseTrack() { if (state.bootstrap) record(); }
      `, Object.assign(ctx, { record: () => paints.push("A") }));
      await tick();
      assert.deepEqual(calls.map(c => c[0]), [review ? "/api/challenge/return" : "/api/bootstrap", "/api/identity"]);
      document.hidden = true;
      document.dispatchEvent(new Event("visibilitychange"));
      who = owner;
      document.hidden = false;
      document.dispatchEvent(new Event("visibilitychange"));
      window.dispatchEvent(new Event("focus"));
      first.resolve();
      await tick();
      assert.deepEqual(paints, owner === "A" ? ["A"] : []);
      assert.equal(calls.length, 3);
      assert.deepEqual(calls[2], ["/api/identity", "GET"]);
      assert.ok(calls.every(([, method]) => method === "GET"));
      assert.notEqual(shell.style.visibility, "hidden");
    });
  }
}

test("obsolete leaderboard identity cannot start a challenge after switching", async () => {
  const delayed = Promise.withResolvers();
  const calls = [];
  let checks = 0;
  const ctx = vm.createContext({
    AbortSignal, Headers, FormData, URLSearchParams, console, document: { hidden: false, querySelector: () => ({ style: {} }) },
    fetch: async url => {
      calls.push(url);
      if (url === "/api/identity" && ++checks === 1) await delayed.promise;
      return Response.json({ view: "A" });
    },
  });
  const fn = name => {
    const start = app.search(new RegExp("^(?:async )?function " + name + "\\(", "m"));
    return start < 0 ? "" : app.slice(start, app.indexOf("\n}", start) + 2);
  };
  const start = vm.runInContext(`
    const sessionCheck = {}, state = { challengeRequestSeq: 0 }, MIXED_KIND = "textbook_word";
    let activeView = "A", invalid = false, visibilitySeq = 0, pageHidden = false;
    function renderShell() {}
    function renderLeaderboard() {}
    function resetRoundState() {}
    function currentPlayerState() {}
    function currentArticle() {}
    function revealInteractionTarget() {}
    function getAuditDeviceId() {}
    function renderError(message) { throw Error(message); }
    let openingRetry = true;
    ${["startChallenge", "loadLeaderboard", "loadNextQuestion", "restoreChoice", "api", "openingRead", "verifyView", "verifyForDisplay"].map(fn).join("\n")}
    startChallenge
  `, ctx);
  const first = start("textbook_word", "old");
  await tick();
  assert.equal(checks, 1);
  await start("textbook_word", "new");
  delayed.resolve();
  await first;
  const next = calls.filter(path => path.startsWith("/api/challenge/next"));
  assert.equal(next.length, 1);
  assert.match(next[0], /articleId=new/);
});

function recoveryPage(identity, initial = [], delay = callback => callback(), search = "?return=1") {
  const calls = [], elements = new Map();
  const shell = {style:{}, replaceChildren() { this.innerHTML = "closed"; }};
  const element = key => {
    if (key === ".shell") return shell;
    if (!elements.has(key)) elements.set(key, Object.assign(new EventTarget(), {hidden:true, reset() {}}));
    return elements.get(key);
  };
  const location = {search};
  const window = Object.assign(new EventTarget(), {location, localStorage:{getItem:()=>null}});
  const document = Object.assign(new EventTarget(), {
    hidden:false, documentElement:{dataset:{}}, querySelector:element,
    querySelectorAll:()=>[], createElement:()=>({}),
  });
  const fetch = async (url, init) => {
    calls.push([url, init.method || "GET"]);
    if (url === "/api/identity") {
      const next = identity.shift();
      if (next instanceof Error) throw next;
      return typeof next === "string" ? Response.json({view:next}) : next;
    }
    if (url === "/api/challenge/answer") return Response.json({view:"A",result:{correct:true}});
    if (initial.length) return initial.shift();
    return Response.json({view:"A", pending:[], rows:[], progress:{answered:5,correct:3,runs:1}});
  };
  const context = vm.createContext({window, document, location, AbortSignal, fetch, Headers, FormData, setTimeout:delay,
    URLSearchParams, console, sessionStorage:{getItem:()=>"fixture"}});
  vm.runInContext(app + `
    function closeFeedbackModal() {}
    function renderShell() {}
    function setFeedbackStatus() {}
    function getAuditDeviceId() { return "synthetic"; }
    function chooseTrack() { if (state.bootstrap) document.querySelector(".shell").innerHTML = "ready"; }
  `, context);
  return {shell, window, document, calls, context,
    retry:() => element("#session-retry").dispatchEvent(new Event("click")), panel:element("#session-check")};
}

test("opening a tab automatically retries only the interrupted read", async () => {
  for (const search of ["?return=1", ""]) {
    const path = search ? "/api/challenge/return" : "/api/bootstrap";
    const unavailable = () => new Response(null, {status:503});
    for (const first of [path, "/api/identity"]) {
      const {shell, calls} = recoveryPage(first === path ? ["A"] : [unavailable(), "A"],
        first === path ? [unavailable()] : [], undefined, search);
      await tick();
      assert.match(shell.innerHTML, search ? /已答 5 題/ : /ready/);
      assert.deepEqual(calls, [path,first,"/api/identity"].map(url => [url,"GET"]));
    }
  }
});

test("the opening retry cannot cross a refusal, account switch or logout", async () => {
  for (const status of [401,403,429]) {
    const {shell, calls} = recoveryPage([new Response(null,{status}),"A"]);
    await tick();
    assert.equal(calls.length, 2);
    assert.doesNotMatch(shell.innerHTML || "", /已答/);
  }
  const changed = recoveryPage([new TypeError("offline"),"B"]);
  await tick();
  assert.equal(changed.shell.innerHTML,"closed");
  const pending = [];
  const {shell, window, calls} = recoveryPage([new TypeError("offline"),"A"], [], cb => pending.push(cb));
  await tick();
  window.dispatchEvent(new Event("bdfz:session-invalidated"));
  pending.shift()();
  await tick();
  assert.equal(calls.length,2);
  assert.equal(shell.innerHTML,"closed");
});

test("a stalled body shares the single retry with the identity read", async () => {
  const stalled = {ok:true, json:async () => { throw new DOMException("slow stream", "TimeoutError"); }};
  const {calls, shell, panel, retry} = recoveryPage([new Response(null,{status:503}), "A"], [stalled]);
  await tick();
  assert.deepEqual(calls.map(([url]) => url), ["/api/challenge/return", "/api/challenge/return", "/api/identity"]);
  assert.equal(panel.hidden, false);
  assert.equal(shell.style.visibility, "hidden");
  retry();
  await tick();
  assert.match(shell.innerHTML, /已答 5 題/);
  assert.equal(calls.length, 4);
});

test("history survives transient identity failure at first display and after returning", async () => {
  const {shell, panel, calls, document, retry} = recoveryPage([
    new TypeError("offline"), new Response(null, {status:503}), "A", new Response(null, {status:503}), "A", "B",
  ]);
  await tick();
  assert.equal(panel.hidden, false);
  assert.equal(shell.style.visibility, "hidden");
  retry();
  await tick();
  const prior = shell.innerHTML;
  assert.match(prior, /已答 5 題/);
  document.hidden = true;
  document.dispatchEvent(new Event("visibilitychange"));
  document.hidden = false;
  document.dispatchEvent(new Event("visibilitychange"));
  await tick();
  assert.equal(panel.hidden, false);
  assert.equal(shell.style.visibility, "hidden");
  retry();
  await tick();
  assert.equal(panel.hidden, true);
  assert.equal(shell.style.visibility, "");
  assert.equal(shell.innerHTML, prior);
  assert.equal(calls.filter(([url]) => url !== "/api/identity").length, 1);
  document.dispatchEvent(new Event("visibilitychange"));
  await tick();
  assert.equal(shell.innerHTML, "closed");
});

test("a completed submission can be verified again without resubmitting", async () => {
  const {calls, panel, context, retry, shell} = recoveryPage(["A", new Response("invalid"), "A"]);
  await tick();
  const pending = vm.runInContext('api("/api/challenge/answer", {method:"POST",body:"{}"})', context);
  await tick();
  assert.equal(panel.hidden, false);
  assert.equal(shell.style.visibility, "hidden");
  retry();
  assert.equal((await pending).result.correct, true);
  assert.equal(panel.hidden, true);
  assert.equal(shell.style.visibility, "");
  assert.equal(calls.filter(([,method]) => method === "POST").length, 1);
});

test("signout during a failed BFCache check cannot be undone by late recovery", async () => {
  const {window, retry, shell, panel} = recoveryPage(["A", new Error("offline"), "A"]);
  await tick();
  window.dispatchEvent(new Event("pagehide"));
  window.dispatchEvent(Object.assign(new Event("pageshow"), {persisted:true}));
  await tick();
  assert.equal(panel.hidden, false);
  window.dispatchEvent(new Event("bdfz:session-invalidated"));
  retry();
  await tick();
  assert.equal(shell.innerHTML, "closed");
  assert.equal(panel.hidden, true);
});
