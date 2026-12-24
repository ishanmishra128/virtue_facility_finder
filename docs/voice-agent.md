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

1. **Candidate endpoints exist — ONE is now named.** Verified live via
   the serving-endpoints API on 2026-12-24: `databricks-gpt-oss-20b`,
   `databricks-gpt-oss-120b`, `databricks-meta-llama-3-3-70b-instruct`,
   `databricks-qwen3-next-80b-a3b-instruct`, `databricks-qwen35-122b-a10b`,
   `databricks-gemma-3-12b`, `databricks-meta-llama-3-1-8b-instruct`
   (and more) are all READY with `llm/v1/chat`. The apparent change from
   the earlier `gpt-oss-20b` recommendation to the rc4 draft's
   `120b`/`Llama 70B` examples was EDITORIAL, not an availability
   change — all three endpoints exist today. **Chosen endpoint:
   `databricks-gpt-oss-20b`** (single, concrete): the official
   limits-and-quotas doc's model-selection guidance recommends GPT OSS
   20B for high-throughput tasks and reserves GPT OSS 120B for maximum
   capability; this assistant is a bounded, server-validated
   tool-selection task (≤4 tool calls, ≤512 output tokens, one
   corrective retry), so 20B is the documented capability fit. Per-token
   price is NOT exposed in workspace-level evidence and allowance
   coverage is unverified — this is a capability choice, NOT a
   "cheapest" claim.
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
   Console navigation verified from docs: account console → **Subscription
   & billing** (account admins see payment method and active/expired
   credits, incl. free-trial credits — see
   https://docs.databricks.com/aws/en/admin/account-settings/account/);
   account console sidebar → **Usage** (DBU/USD spend view; Pricing menu
   notes actual cost varies with your contract — see
   https://docs.databricks.com/aws/en/getting-started/starter-journey/cost-monitoring/import-usage-dashboard/).
- **Budgets are ALERTS, not enforcement, for this app's inference path.**
   Per current docs, a budget's "Block usage" action exists ONLY for
   budgets scoped to Unity Gateway (Resource types = Unity Gateway) and is
   not available when Resource types = All
   (https://docs.databricks.com/aws/en/admin/account-settings/budgets/).
   This app invokes the classic pay-per-token serving-endpoint path
   (/api/2.0/serving-endpoints/<endpoint>/invocations), NOT a Unity
   Gateway model service, and December's metered inference did not appear
   in `system.ai_gateway.usage` — so its traffic does not currently
   route through Unity Gateway, the only blockable path. Conclusion: no
   documented enforceable spending stop exists for THIS app's inference
   path; an account budget would only alert. Do not treat a budget as a
   hard ceiling unless the account admin confirms the workspace routes
   pay-per-token traffic through Unity Gateway (see
   https://docs.databricks.com/aws/en/ai-gateway/migrate-to-unity-gateway/).
- The remaining allowance and its expiry on the usage dashboard.

**Exact proposed grant (NOT applied — needs explicit owner approval).**
Per the official "Add resources to a Databricks app" doc, an apps
create-update with `update_mask "resources"` **REPLACES the app's full
resource list — it does NOT merge**; every existing resource must be
included or it is dropped.

BEFORE — current resources of the active rc4 deployment (from its
app.yaml; `apps get` exposes no separate resource list):

```json
[{"name": "sql-warehouse",
  "sql_warehouse": {"id": "dd4ed05a32ad7435", "permission": "CAN_USE"}}]
```

AFTER — the ONLY change is one added entry (the existing SQL warehouse
and every unrelated resource are preserved verbatim; no credentials
involved):

```json
{"update_mask": "resources",
 "app": {"resources": [
   {"name": "sql-warehouse",
    "sql_warehouse": {"id": "dd4ed05a32ad7435", "permission": "CAN_USE"}},
   {"name": "assistant-model",
    "serving_endpoint": {"name": "databricks-gpt-oss-20b",
                          "permission": "CAN_QUERY"}}]}}
```

`CAN_QUERY` is the minimum documented permission for a
serving-endpoint resource (CAN_VIEW / CAN_QUERY / CAN_MANAGE).
**To revoke:** run the same create-update with the BEFORE list (drop
the `assistant-model` entry) — per the docs, removing the resource
removes the app service principal's access; the endpoint itself is
unchanged. Then set `ASSISTANT_ENABLED=true` and
`ASSISTANT_MODEL_ENDPOINT=databricks-gpt-oss-20b` in the deployment
env — the same budget (eval gate, 40-request total limit), timeouts,
and turn budget apply unchanged to voice and text.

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
- `tests/test_shutdown_transition.py` — 10/10 passed (runbook pass,
  controlled provider): eval mode restricts turns to the allow-list and
counts EVERY provider request against the armed budget; disarm keeps
  restrictions active; **the hazard state — eval mode OFF while the
  flag is ON — gives every authenticated workspace user turns with NO
  budget at all** (pinned so the runbook never stops there); flag off
  fails closed (status disabled, no provider constructed, route refuses
  before any model work); the full shutdown order never weakens
  restrictions before the disabled state is verified.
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
3. Set `ASSISTANT_ENABLED=true` +
   `ASSISTANT_MODEL_ENDPOINT=databricks-gpt-oss-20b` plus the FULL
   evaluation configuration from section 7 (evaluation mode ON,
   allow-list = owner only) in the deployment environment.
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

## 7. Activation runbook (CONDITIONAL — do NOT run until the owner has
   confirmed applicable allowance AND explicitly approved the exact
   one-endpoint grant in section 2)

Portfolio status until then: **Conversational browser voice integration
implemented; live-model and microphone acceptance pending.** No telephone
line, no Hindi support, no public assistant, no guaranteed zero-cost
operation, and no completed live evaluation is claimed anywhere.

Shutdown facts this runbook relies on (pinned by
`tests/test_shutdown_transition.py`, 10/10, controlled provider, zero
model calls):

- `ASSISTANT_EVALUATION_MODE=false` while `ASSISTANT_ENABLED=true` is a
  FORBIDDEN state: every authenticated workspace user gets turns and NO
  request budget applies at all (the allow-list and the 40-request cap
  exist only while evaluation mode is on). The runbook never removes
  owner-only restrictions while the assistant is enabled.
- `POST /api/assistant/eval/stop` (disarm) is safe at any time: the
  allow-list and budget restrictions stay active and turns are refused
  until the owner re-arms.
- With `ASSISTANT_ENABLED='false'`: status reports disabled,
  `get_provider()` is None, and the turn route refuses BEFORE any
  provider work (503) — fail-closed, verified.
- Env is read per turn and every fresh process starts DISARMED: a
  restart or redeploy never silently grants another allowance.

Copy-paste prompt for a future agent session (kept verbatim here so the
owner does not depend on chat history):

---

ACTIVATE VOICE (owner-approved, coverage-confirmed). Preconditions, all
stated by the owner in-session BEFORE any model call: (1) the owner
confirms the applicable allowance covers pay-per-token Foundation Model
API inference by this app on this workspace, states its expiry, and
states the overage behavior (stops vs continues billable); (2) the owner
explicitly approves the exact grant in docs/voice-agent.md §2 for
endpoint `databricks-gpt-oss-20b` only; (3) no other change is bundled.
Then execute strictly in order, stopping on any failure:

1. Apply the grant EXACTLY as written in §2 — a FULL-LIST apps
   create-update (`update_mask "resources"`) that preserves the
   existing `sql-warehouse` resource (dd4ed05a32ad7435, CAN_USE) and
   every other resource verbatim, adding only `assistant-model` →
   `databricks-gpt-oss-20b` (CAN_QUERY). The update REPLACES the
   resource list — a one-item list would DROP the warehouse. Change
   nothing else; if access fails, stop and report; do not widen grants.
2. Deploy a SNAPSHOT with the FULL eval configuration — not just the
   flag: ASSISTANT_ENABLED='true',
   ASSISTANT_MODEL_ENDPOINT='databricks-gpt-oss-20b',
   ASSISTANT_EVALUATION_MODE='true',
   ASSISTANT_EVALUATION_ALLOWLIST=<owner gateway username ONLY>,
   ASSISTANT_EVALUATION_MAX_REQUESTS='40'. All prior rollback anchors
   stay intact. The search routes and startup self-test must pass
   before any assistant step.
3. Verify via GET /api/assistant/status: enabled, configured,
   evaluation present, allowlist_size == 1. Read every value back; any
   mismatch stops the run. The gate starts DISARMED — no provider
   request is possible until step 4.
4. Smoke test: arm via POST /api/assistant/eval/arm with budget 12 —
   at most 12 provider requests (retries and failed calls included)
   within the cumulative 40-request TOTAL. Smoke checks (owner
   identity only — all testing in this runbook is owner-only): one
   clarification, one Jaipur dialysis search, one mid-conversation
   correction, one comparison.
5. Manual microphone conversation: re-arm with the REMAINING budget
   (40 minus smoke requests actually used, reconciled from the
   `ASSISTANT eval usage` log lines) so the remaining requests are
   reserved for the owner's real-browser voice acceptance (section 5,
   starting with /selftest-voice.html). After any restart the gate is
   DISARMED by design: reconcile used requests, then re-arm with the
   remaining budget only. Never raise the total above 40; never
   re-arm silently.
6. Stop immediately and disarm (POST /api/assistant/eval/stop) on: any
   access/permission error (401/403/PERMISSION_DENIED), any billing or
   coverage indication (unexpected SKU or spend), any grounding failure
   (model prose reaching the user, ungrounded facility claim,
   substituted dialysis modality, dropped pediatric/emergency modifier),
   or budget exhaustion. Do not retry; report. Billing alerts and
   account budgets are DELAYED and alert-only for this inference path —
   they are NEVER a guarantee against charges and must never be relied
   on as a stop.
7. Report each layer separately with its own harness label: live-model
   results (this run), simulated speech checks (/selftest-voice.html,
   browser JS — executed by the owner only), real microphone/speaker
   checks (owner, real device), controlled-provider Python suites (no
   model). Never aggregate them; NO "voice functionality verified"
   claim unless the browser checks passed.
8. SHUTDOWN BY DEFAULT — verified, in this exact order: (a) disarm via
   POST /api/assistant/eval/stop (restrictions stay active); (b) deploy
   a SNAPSHOT with ASSISTANT_ENABLED='false' while KEEPING
   ASSISTANT_EVALUATION_MODE='true' and the allow-list set — never
   remove owner-only restrictions before the disabled state is
   verified (evaluation-mode-off with the flag on is the forbidden
   open state, pinned by tests); (c) verify: GET
   /api/assistant/status reports enabled=false; an authenticated POST
   /api/assistant/turn returns 503; deployment logs show zero provider
   invocations. Only after that verification may the eval env vars be
   dropped in a later cleanup deployment. Evaluation never remains
   available unless the owner explicitly requests it in-session.
9. Record and push: commit an evaluation report (markdown) with exact
   request counts used vs budget, pass/fail per check per harness,
   errors, and NOT-RUN items — no secrets, no raw personal
   conversations (status counts and short de-identified excerpts
   only) — and push it with the deployment and rollback IDs.

---
