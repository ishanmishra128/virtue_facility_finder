/* Virtue Foundation — conversational voice layer (English, turn-based) for
   the grounded text assistant. Browser Web Speech API ONLY:

   - SpeechRecognition (speech-to-text) is provided by the browser/OS. In
     Chromium browsers the audio is processed by the browser vendor's
     speech service over the network; this app never records, stores, or
     logs audio. Only the recognized TEXT is sent — exactly like a typed
     message — to the SAME grounded assistant route (same identity, same
     request budget, same limits). Microphone capture starts ONLY after
     you press Talk.
   - speechSynthesis (text-to-speech) uses the browser's on-device voices.
     The spoken text is the SERVER-authored \"speech\" summary from the
     assistant reply (or an explicit local error message) — never raw
     model output, never quotations, URLs, or phone numbers (those stay
     on screen as clickable sources).

   Turn-based by design (NOT full-duplex realtime audio): the microphone
   never listens while the assistant is speaking, so the agent's own
   speech cannot be transcribed as your words. Press Talk while it is
   speaking to interrupt (barge-in) and start your next turn; press Stop
   to silence it without a new turn. Typed conversation stays available
   and equivalent at all times; if speech or the assistant fails, the
   ordinary search form and the typed chat are unaffected. */

import { assistantAsk } from "./app.js";
import { createVoiceController } from "./voice-core.js";

// The state machine now lives in voice-core.js (pure, importable without
// page side effects); this module is the browser wiring only.

// ------------------------------------------------------------ browser wiring
function browserRecognition() {
  const SR = window.SpeechRecognition || window.webkitSpeechRecognition;
  if (!SR) return null;
  const r = new SR();
  r.lang = "en-US"; // English milestone: Hindi is a separate acceptance gate.
  r.continuous = false;
  r.interimResults = true;
  r.maxAlternatives = 1;
  return r;
}

function makeBrowserSynthesis() {
  return {
    supported: "speechSynthesis" in window,
    speak: function (text, handlers) {
      const u = new SpeechSynthesisUtterance(text);
      u.lang = "en-US";
      u.onend = handlers.onend;
      u.onerror = handlers.onerror;
      window.speechSynthesis.cancel(); // never overlap utterances
      window.speechSynthesis.speak(u);
    },
    cancel: function () { window.speechSynthesis.cancel(); },
  };
}

function initVoice() {
  const chatEl = document.getElementById("assistant-chat");
  const bar = document.getElementById("voice-bar");
  if (!chatEl || !bar) return;
  const attach = function () {
    bar.hidden = false;
    const startBtn = document.getElementById("voice-start");
    const recognition = browserRecognition();
    const synthesis = makeBrowserSynthesis();
    if (!recognition) {
      // Honest unsupported state — typed conversation and search stay usable.
      startBtn.setAttribute("disabled", "");
      const err = document.getElementById("voice-error");
      if (err) {
        err.textContent = "Voice input is not supported in this browser — typed conversation below works the same way.";
        err.hidden = false;
      }
      return;
    }
    createVoiceController({
      recognition: recognition,
      synthesis: synthesis,
      ask: assistantAsk,
      els: {
        bar: bar,
        start: startBtn,
        stop: document.getElementById("voice-stop"),
        state: document.getElementById("voice-state"),
        error: document.getElementById("voice-error"),
        input: document.getElementById("assistant-input"),
        autoSend: document.getElementById("voice-auto-send"),
      },
    });
  };
  if (!chatEl.hidden) attach();
  else document.addEventListener("assistant-chat-shown", attach, { once: true });
}

initVoice();
