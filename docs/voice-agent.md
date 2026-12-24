# Conversational voice agent (browser) — design, cost path, and release gates

Status: **implemented and deployed DISABLED** (release candidate). The
ordinary search app is unchanged; the voice UI appears only inside the
assistant panel, which stays hidden while `ASSISTANT_ENABLED=false`.

This milestone adds a **turn-based conversational voice layer** on top of
the existing grounded server-side text assistant — not speech-to-text form
filling and not a scripted search flow. The user can speak naturally,
receive spoken replies, answer clarification questions, ask follow-ups,
compare records, correct misunderstandings, and change service or location
within the conversation, exactly as with the typed assistant, because the
voice layer reuses the SAME conversation route, identity binding, request
budget, and evaluation gate.

## 1. What was added

- `server/assistant.py`: a server-owned **spoken-summary builder**
  (`_spoken_text`) added to every reply (`reply.speech`). It is derived
  ONLY from the same server-authored fields the UI renders (reply text,
  card names, first card issues, first two notes, footer). Quotations,
  URLs, and phone numbers are NEVER spoken — exact quotations and
  clickable sources stay on screen. Bounded by `SPEECH_CAP = 1000`.
  Provider prose has no channel into speech, exactly as it has none into
  the visible reply.
- `frontend/voice-core.js`: the **voice state machine** (pure module, no
  imports, no side effects) with the states `listening / transcribing /
  thinking / speaking / stopped / error`, echo suppression (the microphone
  NEVER listens while the assistant speaks), barge-in (Talk while speaking
  cancels speech FIRST, then starts the mic), Stop (silence without a new
  turn), auto-send on/off (off = recognized text stays in the editable
  input for review before the normal Ask), and honest error states that
  always point back to the typed path.
- `frontend/voice.js`: browser wiring — builds the real Web Speech objects
  and attaches the controller to the assistant panel only after the
  deployment's assistant is confirmed enabled AND configured (app.js
  dispatches `assistant-chat-shown`). Unsupported browsers get an honest
  note; typed conversation and search are unaffected.
- `frontend/app.js`: the typed submit handler was refactored into ONE
  shared `ask(text)` used by both the form and the voice layer, and
  exported as `assistantAsk` — identical route, identity, and budget.
- `frontend/index.html`: the voice bar (Talk/Stop, state pill, auto-send
  checkbox, privacy note, error line) inside the assistant chat, plus a
  link to the voice self-test page.
- `frontend/selftest-voice.html` + `frontend/voice-tests.js`: simulated
  speech self-tests (fake recognition/synthesis/assistant doubles; no
  microphone, no audio).
- `tests/test_voice_speech.py`: controlled-provider tests pinning the
  speech field (11 tests).

## 2. Cost path (zero new charges)

Findings from the workspace and current Databricks documentation:

1. **Candidate endpoints exist.** The workspace has 11 READY Foundation
   Model API endpoints with `llm/v1/chat` task APIs (e.g.
   `databricks-gpt-oss-120b`, `databricks-meta-llama-3-3-70b-instruct`).
2. **These are pay-per-token, metered as DBUs.** Databricks documents FM
   APIs as pay-per-token; the per-model quotas shown in the UI are rate
   limits, not free allowances.
3. **This workspace already meters inference as billable usage.**
   `system.billing.usage` shows `PREMIUM_SERVERLESS_REAL_TIME_INFERENCE`
   TOKEN-billed DBUs on active days (74.3 DBU on 2026-12-24; 110.6 on
   2026-12-22; 562.3 on 2026-11-22; activity 2026-11-20 → 2026-12-24).
   The only free SKU observed in recent usage is `GENIE_FREE_USAGE`.
   Presence of DBU usage is NOT proof the account pays cash — a
   commitment/allowance could cover it — but that fact is NOT visible
   from workspace-level access.
4. **No blocking budget is verifiable from here.** The account budget
   endpoints (`/api/2.1/accounts/{id}/budgets` and its spend statuses)
   return 404 for this workspace-level caller, so whether overage would be
   blocked or would become billable cannot be established from here.
5. **The app identity has no serving permission today (fail-closed).**
   `app.yaml` declares no serving-endpoint resource, so the app's service
   principal cannot invoke any model endpoint even if the flag were on.

**Verdict: coverage is UNVERIFIED.** Inference by this app is NOT
established as zero-charge, so the assistant flag stays `false`, no model
has been invoked, and the voice UI ships inert on disabled deployments.
Controlled-provider tests proceed with zero model calls.

**What the owner must verify before enabling live inference** (account
console, not visible to the workspace):

- Whether the account's commercial agreement (prepaid/committed DBUs,
   credits, or on-demand) absorbs `PREMIUM_SERVERLESS_REAL_TIME_INFERENCE`
   usage, and what happens when it is exhausted (blocked vs billed).
- Optionally, create a **budget with "Block usage"** in the account
   console for a hard spend ceiling before enabling (creates no charge).
- The remaining allowance and its expiry on the usage dashboard.

**Exact proposed grant (NOT applied — needs explicit owner approval):**
add a serving-endpoint resource to the app so its service principal can
query ONE endpoint, via apps create-update with `update_mask
"resources"`:

```json
{"name": "virtue-facility-finder",
 "resources": [{"name": "assistant-model",
                "serving_endpoint": {"name": "<chosen-endpoint>"}}]}
```

with permission `CAN_QUERY` on that endpoint only. Nothing else changes;
the app's existing warehouse grant is untouched. Then set
`ASSISTANT_ENABLED=true` and `ASSISTANT_MODEL_ENDPOINT=<chosen-endpoint>`
in the deployment env — the same budget (eval gate, 40-request total
limit), timeouts, and turn budget apply unchanged to voice and text.

**Browser audio layer: zero project charge.** SpeechRecognition and
speechSynthesis are browser-provided. Limitations (documented, not
hidden): Chrome/Edge send microphone audio to the vendor's network
speech service (so voice input needs connectivity and is processed
outside Databricks); Safari support is partial (recent versions route
through Siri dictation); Firefox has no usable SpeechRecognition. The
recognition language is set to `en-US` (English milestone; Hindi is a
separate later milestone with its own acceptance gate). speechSynthesis
uses on-device voices (no network). The app records, stores, and logs NO
audio — only recognized text, sent exactly like a typed message. There is
NO telephony in this milestone.

## 3. Tests

RUN (controlled, zero model calls, zero audio):

- `tests/test_voice_speech.py` — 11/11 passed (speech field for every
  reply kind; spoken names == visible card names; quotes/URLs/phones
  never spoken; correction updates speech and drops stale records;
  eval-budget exhaustion speech is the honest server text).
- `tests/test_assistant_tools.py` — 52/52 passed after the change
  (regression: orchestration, clarifications, references, comparisons,
  corrections, isolation, bounds, eval gate).
- Multi-turn clarification / references / comparison / corrections /
  service+location changes / no-results / unsupported-claims /
  malicious-source-instruction / rate-limit / budget-exhaustion behaviors
  are all covered by the existing milestone suites; the voice path reuses
  them identically.

WRITTEN but NOT executed by the implementer (no browser/JS runtime on the
authoring compute):

- `frontend/selftest-voice.html` (11 simulated speech checks: state
  machine, echo suppression ordering, barge-in, stop, recognition
  failure, assistant failure, auto-send off, unsupported synthesis,
  multi-turn speech). Desk-verified against `voice-core.js`; **the owner
  runs this page as step 1 of the acceptance script below.**

NOT RUN (explicit release gates, unchanged):

- **Live-model evaluation** — blocked on the coverage verification above;
  remains owner-armed (≤40 requests total, owner-only, never re-armed
  silently after a restart).
- **Real microphone/speaker conversation** — the owner's 5-minute
  acceptance script below.

## 4. Enabling voice (owner checklist)

1. Verify the account-level cost facts in section 2.
2. Approve and apply the exact serving-endpoint grant in section 2.
3. Set `ASSISTANT_ENABLED=true` + `ASSISTANT_MODEL_ENDPOINT=<endpoint>`
   in the deployment environment (nothing else changes).
4. Open the app, confirm the assistant panel reports enabled.
5. Run `/selftest-voice.html` (all checks must pass).
6. Run the 5-minute conversation script below.
7. Only then arm the evaluation if desired:
   `POST /api/assistant/eval/arm` (owner identity) — the 40-request total
   limit still applies; `POST /api/assistant/eval/stop` stops it; a
   process restart leaves the gate DISARMED.

## 5. The 5-minute manual voice conversation test (owner, in Chrome)

Preconditions: assistant enabled (above), signed in to Databricks,
microphone permitted, speakers on.

1. Open `/selftest-voice.html` — expect 11/11 PASS (simulated; no mic).
2. Open the app, expand "Ask the assistant (text or voice…)".
3. Press **Talk**; say: "I'm looking for dialysis in Jaipur." Watch the
   state pill go Listening → Heard → Thinking; the recognized sentence
   appears in the box (editable); the reply is spoken. Verify the spoken
   words name the same facilities as the cards on screen, and that exact
   quotations/links are shown — NOT read aloud.
4. Press **Talk** while it is still speaking (barge-in); the speech must
   stop immediately, the mic must start only AFTER the speech stopped,
   and the state must show Listening. Say: "Actually, I need peritoneal
   dialysis." The next reply must reflect peritoneal dialysis and NOT
   silently fall back to generic dialysis; the previous records are gone.
5. Say: "Compare the first two." (or "Compare it with <other facility>")
   — spoken reply must name both compared records and say the exact
   comparison is on screen.
6. Say: "What should I confirm before contacting them?" — the spoken
   reply must stay within the dataset wording (no availability, price, or
   eligibility claims) and end by telling you to confirm directly with
   the facility.
7. Say: "Now the same in Pune." — reply must switch location and drop the
   Jaipur records.
8. Press **Stop** mid-speech — output must silence, state shows Stopped,
   and typed input still works: type a question and press Ask.
9. Uncheck "Send recognized text automatically", press Talk and speak —
   the text must wait in the box for you to edit and send with Ask.
10. Open a private window WITHOUT signing in, or block the mic — verify
    the error states are explicit and the ordinary search form still
    works throughout.

## 6. Release record

- Release candidate: `v1.0.0-rc4` (voice milestone), deployed DISABLED
  with the assistant flag off; the ordinary search app is unchanged.
- Rollback anchors preserved: rc3 (and earlier) deployments remain
  available for one-click rollback in the Apps UI.
- See README.md changelog for the exact commit and deployment IDs.
