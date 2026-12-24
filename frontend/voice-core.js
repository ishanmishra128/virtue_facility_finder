/* Virtue Foundation — voice conversation state machine (English,
   turn-based). Pure logic, NO imports and NO page side effects: the
   browser wiring lives in voice.js, and the simulated self-tests
   (selftest-voice.html) import this module directly with test doubles.

   Invariants pinned by design and by tests:
   - The microphone starts ONLY when a user action calls beginListening()
     (Talk press), and NEVER while the assistant is speaking — so the
     agent's own speech cannot be transcribed as the user's words
     (turn-based echo suppression).
   - The only text ever spoken is the SERVER-authored `reply.speech`
     summary from the grounded assistant reply, or an explicit local
     error message — never raw model output, quotations, URLs, or phone
     numbers (those stay on screen as clickable sources).
   - Recognized speech becomes editable text in the shared assistant
     input; with auto-send off it is sent only when the user submits.
   - Every failure lands in an explicit error state; typed conversation
     and the ordinary search form are unaffected at all times. */
"use strict";

const STATE_LABELS = {
  idle: "Ready",
  listening: "Listening…",
  transcribing: "Heard: …",
  thinking: "Thinking…",
  speaking: "Speaking…",
  stopped: "Stopped",
  error: "Error",
};

const RECOG_ERRORS = {
  "not-allowed": "Microphone permission was denied. Voice needs microphone access — typed conversation below still works.",
  "service-not-allowed": "The browser blocked its speech service for this page. Typed conversation below still works.",
  "no-speech": "No speech was heard — press Talk and speak again, or type your question.",
  "audio-capture": "No microphone was found — type your question instead.",
  "network": "The browser speech service could not be reached (network). Typed conversation below still works.",
};

const BUSY_STATES = ["listening", "transcribing", "thinking", "speaking"];

// deps: { recognition, synthesis, ask, els }
// - recognition: SpeechRecognition-like: start()/stop() plus
//   onstart/onresult/onerror/onend handler slots (assigned here).
// - synthesis: { supported, speak(text, {onend, onerror}), cancel() }
// - ask(text): async -> assistant reply object (throws on failure)
// - els: { start, stop, state, error, input, autoSend } DOM elements
//   (autoSend may be null/unchecked for review-before-send).
export function createVoiceController(deps) {
  const recognition = deps.recognition;
  const synthesis = deps.synthesis;
  const ask = deps.ask;
  const els = deps.els;
  const st = { state: "idle", lastFinal: "" };

  function setState(next, msg) {
    st.state = next;
    if (els.state) {
      els.state.textContent = STATE_LABELS[next] || next;
      els.state.dataset.state = next;
    }
    const busy = BUSY_STATES.indexOf(next) >= 0;
    if (els.stop) els.stop.hidden = !busy;
    if (els.error) {
      if (next === "error" && msg) {
        els.error.textContent = msg;
        els.error.hidden = false;
      } else if (next !== "error") {
        els.error.hidden = true;
      }
    }
  }

  function beginListening() {
    // Barge-in: pressing Talk while the assistant speaks stops the speech
    // FIRST, so the microphone cannot pick up the agent's own voice.
    if (st.state === "speaking" && synthesis && synthesis.cancel) {
      synthesis.cancel();
    }
    if (st.state === "listening" || st.state === "transcribing") return;
    if (st.state === "thinking") return; // a turn is already in flight
    if (els.input) els.input.value = "";
    setState("listening");
    try {
      recognition.start();
    } catch (e) {
      /* already started — nothing to do */
    }
  }

  recognition.onstart = function () {
    if (st.state === "listening" || st.state === "transcribing") {
      setState("listening");
    }
  };

  recognition.onresult = function (event) {
    let interim = "";
    let final = "";
    const start = event.resultIndex || 0;
    for (let i = start; i < event.results.length; i++) {
      const r = event.results[i];
      if (r.isFinal) final += r[0].transcript;
      else interim += r[0].transcript;
    }
    const live = (final || interim).trim();
    if (els.input && live) els.input.value = live;
    if (final && final.trim()) {
      st.lastFinal = final.trim();
      const auto = !els.autoSend || els.autoSend.checked !== false;
      if (auto) {
        send(st.lastFinal);
      } else {
        // Recognized text is in the editable box — the user reviews and
        // sends it with the normal Ask button (typed path).
        setState("idle");
      }
    } else {
      setState("transcribing");
    }
  };

  recognition.onerror = function (event) {
    const code = event && event.error;
    if (code === "aborted") {
      setState("stopped");
      return;
    }
    setState("error", RECOG_ERRORS[code] || "Speech recognition failed — type your question instead.");
  };

  recognition.onend = function () {
    if (st.state === "listening" || st.state === "transcribing") {
      setState("idle");
      if (els.error) {
        els.error.textContent = "No final speech was recognized — press Talk and speak again, or type.";
        els.error.hidden = false;
      }
    }
  };

  async function send(text) {
    setState("thinking");
    try {
      const out = await ask(text);
      const reply = (out && out.reply) || {};
      const speech = reply.speech || reply.text || "";
      if (!speech || !synthesis || !synthesis.supported) {
        setState("idle");
        return;
      }
      setState("speaking");
      synthesis.speak(speech, {
        onend: function () { if (st.state === "speaking") setState("idle"); },
        onerror: function () { if (st.state === "speaking") setState("idle"); },
      });
    } catch (err) {
      setState("error", String((err && err.message) || err || "The assistant could not answer — type your question, or use the search form."));
    }
  }

  function stop() {
    if (synthesis && synthesis.cancel) synthesis.cancel();
    try { recognition.stop(); } catch (e) { /* not running */ }
    setState("stopped");
  }

  if (els.start) els.start.addEventListener("click", beginListening);
  if (els.stop) els.stop.addEventListener("click", stop);

  setState("idle");
  return { state: function () { return st.state; }, beginListening: beginListening, stop: stop, send: send };
}
