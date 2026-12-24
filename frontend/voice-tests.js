/* Simulated voice-layer self-tests — drive the REAL controller state
   machine (createVoiceController in voice-core.js) with scripted test
   doubles: a fake SpeechRecognition, a fake speechSynthesis, and a fake
   assistant ask(). NO microphone, speaker, network, or model is used
   here. These checks establish the state machine (listening/
   transcribing/thinking/speaking/stopped/error), echo suppression,
   barge-in, editable transcript behavior, and spoken-text grounding —
   NOT real-device speech quality, which is the owner's manual
   acceptance test in docs/voice-agent.md. Importing the PURE
   voice-core.js (not voice.js) keeps this page free of app.js's
   page-init side effects. */
"use strict";

import { createVoiceController } from "./voice-core.js";

const list = document.getElementById("selftest-results");
let pass = 0, fail = 0;

function record(name, ok, detail) {
  if (ok) pass += 1; else fail += 1;
  const li = document.createElement("li");
  li.className = "card";
  const badge = document.createElement("span");
  badge.className = "badge " + (ok ? "badge-explicit" : "badge-sql-only");
  badge.textContent = ok ? "PASS" : "FAIL";
  const p = document.createElement("strong");
  p.textContent = name;
  li.append(badge, " ", p);
  if (detail) {
    const d = document.createElement("p");
    d.className = "muted";
    d.textContent = detail;
    li.append(d);
  }
  list.append(li);
}

function tick(ms) { return new Promise((res) => setTimeout(res, ms || 0)); }

function fakeEls(autoSendChecked) {
  const start = document.createElement("button");
  const stop = document.createElement("button");
  const state = document.createElement("span");
  const error = document.createElement("p");
  const input = document.createElement("input");
  input.type = "text";
  const autoSend = document.createElement("input");
  autoSend.type = "checkbox";
  autoSend.checked = autoSendChecked !== false;
  return { start: start, stop: stop, state: state, error: error,
           input: input, autoSend: autoSend };
}

function fakeRecognition(events) {
  return {
    started: 0, stopped: 0,
    start: function () { this.started += 1; if (events) events.push("mic-start"); },
    stop: function () { this.stopped += 1; if (events) events.push("mic-stop"); },
  };
}

function fakeSynthesis(supported, events) {
  const s = {
    supported: supported !== false, spoken: [], cancelled: 0, last: null,
    speak: function (text, handlers) {
      this.spoken.push(text); this.last = handlers;
      if (events) events.push("speak");
    },
    cancel: function () {
      this.cancelled += 1; this.last = null;
      if (events) events.push("speech-cancel");
    },
  };
  return s;
}

const SPEECH_1 = "1 record(s) matched \"dialysis\" in Jaipur. They include Fixture Hospital. Exact quotations and clickable sources are shown on screen. To confirm anything that matters, contact the facility directly.";
const SPEECH_2 = "Comparison of 2 records, from server-verified data. Comparing Fixture Hospital and Second Hospital. Exact quotations and clickable sources are shown on screen.";

function fixtureReply(speech) {
  return {
    conversation_id: "c1", status: "ok",
    reply: {
      kind: "results",
      text: "1 record(s) matched \"dialysis\" in Jaipur.",
      cards: [{ facility_name: "Fixture Hospital" }],
      notes: [],
      footer: "Contact the facility directly to confirm services, availability, and costs.",
      speech: speech || SPEECH_1,
    },
    tool_trace: [], fresh: false,
  };
}

async function driveTurn(els, rec, ask, finalText) {
  els.start.click();
  rec.onstart();
  rec.onresult({ resultIndex: 0,
                 results: [{ isFinal: true, 0: { transcript: finalText } }] });
  await tick();
  await tick();
}

const tests = [];
function test(name, fn) { tests.push([name, fn]); }

// 1. Explicit start only — never a mic start without a user action.
test("Starts idle; microphone starts only after the Talk press", async () => {
  const els = fakeEls(); const rec = fakeRecognition();
  const syn = fakeSynthesis();
  let askCalls = 0;
  const ask = async () => { askCalls += 1; return fixtureReply(); };
  const c = createVoiceController({ recognition: rec, synthesis: syn, ask: ask, els: els });
  if (c.state() !== "idle") throw new Error("initial state was " + c.state());
  if (rec.started !== 0) throw new Error("mic started before any user action");
  els.start.click();
  rec.onstart();
  if (c.state() !== "listening") throw new Error("state was " + c.state());
  if (rec.started !== 1) throw new Error("recognition.start not called once");
  if (askCalls !== 0) throw new Error("assistant called without speech");
});

// 2. Interim results → transcribing state + live editable text.
test("Interim transcript shows transcribing state and editable text", async () => {
  const els = fakeEls(); const rec = fakeRecognition();
  const syn = fakeSynthesis();
  const ask = async () => fixtureReply();
  const c = createVoiceController({ recognition: rec, synthesis: syn, ask: ask, els: els });
  els.start.click(); rec.onstart();
  rec.onresult({ resultIndex: 0,
                 results: [{ isFinal: false, 0: { transcript: "dialysis in " } }] });
  if (c.state() !== "transcribing") throw new Error("state was " + c.state());
  if (els.input.value !== "dialysis in ") throw new Error("interim text not shown");
  els.input.value = els.input.value + "Jaipur";  // remains editable live
});

// 3. Final transcript auto-send → thinking → speaking, server speech verbatim.
test("Final transcript is sent and the server speech summary is spoken verbatim", async () => {
  const els = fakeEls(); const rec = fakeRecognition();
  const syn = fakeSynthesis();
  const asked = [];
  const ask = async (text) => { asked.push(text); return fixtureReply(); };
  const c = createVoiceController({ recognition: rec, synthesis: syn, ask: ask, els: els });
  els.start.click(); rec.onstart();
  rec.onresult({ resultIndex: 0,
                 results: [{ isFinal: true, 0: { transcript: "dialysis in Jaipur" } }] });
  await tick(); await tick();
  if (c.state() !== "speaking") throw new Error("state was " + c.state());
  if (asked.length !== 1 || asked[0] !== "dialysis in Jaipur") throw new Error("ask args " + JSON.stringify(asked));
  if (syn.spoken.length !== 1 || syn.spoken[0] !== SPEECH_1) {
    throw new Error("spoken text was not the server speech field");
  }
  syn.last.onend();
  if (c.state() !== "idle") throw new Error("state after speech end was " + c.state());
});

// 4. Stop during speaking.
test("Stop button cancels spoken output and shows stopped state", async () => {
  const els = fakeEls(); const rec = fakeRecognition();
  const syn = fakeSynthesis();
  const ask = async () => fixtureReply();
  const c = createVoiceController({ recognition: rec, synthesis: syn, ask: ask, els: els });
  await driveTurn(els, rec, ask, "dialysis in Jaipur");
  if (c.state() !== "speaking") throw new Error("setup failed: " + c.state());
  els.stop.click();
  if (c.state() !== "stopped") throw new Error("state was " + c.state());
  if (syn.cancelled !== 1) throw new Error("synthesis not cancelled");
});

// 5. Barge-in: Talk while speaking cancels speech BEFORE the mic starts.
test("Barge-in: Talk while speaking cancels speech before the mic starts", async () => {
  const events = [];
  const els = fakeEls(); const rec = fakeRecognition(events);
  const syn = fakeSynthesis(true, events);
  const ask = async () => fixtureReply();
  const c = createVoiceController({ recognition: rec, synthesis: syn, ask: ask, els: els });
  await driveTurn(els, rec, ask, "dialysis in Jaipur");
  if (c.state() !== "speaking") throw new Error("setup failed: " + c.state());
  els.start.click();
  if (c.state() !== "listening") throw new Error("state was " + c.state());
  if (rec.started !== 2) throw new Error("mic did not restart");
  // Echo-suppression ordering: the agent's speech is cancelled first.
  const tail = events.slice(-2);
  if (tail[0] !== "speech-cancel" || tail[1] !== "mic-start") {
    throw new Error("ordering was " + JSON.stringify(tail));
  }
});

// 6. Recognition failure is honest; typed path unaffected.
test("Recognition failure shows error state with a typed-path fallback message", async () => {
  const els = fakeEls(); const rec = fakeRecognition();
  const syn = fakeSynthesis();
  const ask = async () => fixtureReply();
  const c = createVoiceController({ recognition: rec, synthesis: syn, ask: ask, els: els });
  els.start.click(); rec.onstart();
  rec.onerror({ error: "not-allowed" });
  if (c.state() !== "error") throw new Error("state was " + c.state());
  if (!/typed/i.test(els.error.textContent)) throw new Error("no typed fallback hint: " + els.error.textContent);
});

// 7. Silence (no final result) is honest.
test("No final speech ends in idle with an explicit hint", async () => {
  const els = fakeEls(); const rec = fakeRecognition();
  const syn = fakeSynthesis();
  const ask = async () => fixtureReply();
  const c = createVoiceController({ recognition: rec, synthesis: syn, ask: ask, els: els });
  els.start.click(); rec.onstart();
  rec.onend();
  if (c.state() !== "idle") throw new Error("state was " + c.state());
  if (!els.error.hidden || !/No final speech/.test(els.error.textContent)) {
    throw new Error("hint missing: " + els.error.textContent);
  }
});

// 8. Assistant failure → error state, nothing spoken.
test("Assistant failure shows error state and speaks nothing", async () => {
  const els = fakeEls(); const rec = fakeRecognition();
  const syn = fakeSynthesis();
  const ask = async () => { throw new Error("The assistant is not enabled on this deployment. Use the search form above."); };
  const c = createVoiceController({ recognition: rec, synthesis: syn, ask: ask, els: els });
  await driveTurn(els, rec, ask, "dialysis in Jaipur");
  if (c.state() !== "error") throw new Error("state was " + c.state());
  if (syn.spoken.length !== 0) throw new Error("spoke despite failure");
  if (!/not enabled/.test(els.error.textContent)) throw new Error("error text: " + els.error.textContent);
});

// 9. Auto-send off keeps the transcript editable and un-sent.
test("Auto-send off keeps the recognized transcript editable and un-sent", async () => {
  const els = fakeEls(false); const rec = fakeRecognition();
  const syn = fakeSynthesis();
  let askCalls = 0;
  const ask = async () => { askCalls += 1; return fixtureReply(); };
  const c = createVoiceController({ recognition: rec, synthesis: syn, ask: ask, els: els });
  els.start.click(); rec.onstart();
  rec.onresult({ resultIndex: 0,
                 results: [{ isFinal: true, 0: { transcript: "dialysis in Jaipur" } }] });
  await tick();
  if (askCalls !== 0) throw new Error("sent without user confirmation");
  if (els.input.value !== "dialysis in Jaipur") throw new Error("transcript not kept: " + els.input.value);
  if (c.state() !== "idle") throw new Error("state was " + c.state());
});

// 10. Unsupported synthesis: typed reply stands, nothing spoken.
test("Unsupported speech synthesis: reply stands, nothing spoken", async () => {
  const els = fakeEls(); const rec = fakeRecognition();
  const syn = fakeSynthesis(false);
  const ask = async () => fixtureReply();
  const c = createVoiceController({ recognition: rec, synthesis: syn, ask: ask, els: els });
  await driveTurn(els, rec, ask, "dialysis in Jaipur");
  if (c.state() !== "idle") throw new Error("state was " + c.state());
  if (syn.spoken.length !== 0) throw new Error("spoke without synthesis support");
});

// 11. Multi-turn: a second spoken turn speaks the new server reply.
test("Second turn speaks the new server speech summary", async () => {
  const els = fakeEls(); const rec = fakeRecognition();
  const syn = fakeSynthesis();
  let n = 0;
  const ask = async () => { n += 1; return fixtureReply(n === 1 ? SPEECH_1 : SPEECH_2); };
  const c = createVoiceController({ recognition: rec, synthesis: syn, ask: ask, els: els });
  await driveTurn(els, rec, ask, "dialysis in Jaipur");
  syn.last.onend();
  await driveTurn(els, rec, ask, "compare it with the other one");
  if (syn.spoken.length !== 2 || syn.spoken[1] !== SPEECH_2) {
    throw new Error("second turn speech wrong: " + JSON.stringify(syn.spoken));
  }
  if (c.state() !== "speaking") throw new Error("state was " + c.state());
});

(async function run() {
  for (const [name, fn] of tests) {
    try {
      await fn();
      record(name, true, "");
    } catch (e) {
      record(name, false, String((e && e.message) || e));
    }
  }
  const summary = document.createElement("p");
  summary.className = "muted";
  summary.textContent = pass + " passed, " + fail + " failed (simulated — no audio, no model).";
  document.querySelector("main").append(summary);
})();
