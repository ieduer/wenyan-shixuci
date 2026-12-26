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
      const ctx = vm.createContext({ window, document, location, fetch, Headers, FormData,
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
    Headers, FormData, URLSearchParams, console, document: { hidden: false, querySelector: () => ({ style: {} }) },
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
    const state = { challengeRequestSeq: 0 }, MIXED_KIND = "textbook_word";
    let activeView = "A", invalid = false, visibilitySeq = 0, pageHidden = false;
    function renderShell() {}
    function renderLeaderboard() {}
    function resetRoundState() {}
    function currentPlayerState() {}
    function currentArticle() {}
    function revealInteractionTarget() {}
    function getAuditDeviceId() {}
    function renderError(message) { throw Error(message); }
    ${["startChallenge", "loadLeaderboard", "loadNextQuestion", "restoreChoice", "api", "verifyView", "verifyForDisplay"].map(fn).join("\n")}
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
