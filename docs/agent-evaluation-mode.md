# Agent evaluation mode — owner-only controlled live evaluation (NOT ACTIVE)

Status: **implemented and DISABLED. Not active in any deployment. No model has
been invoked.** This document specifies the evaluation gate implemented in
`server/assistant.py` (milestone 2) and the exact owner steps to activate a
bounded, owner-only live-model evaluation without enabling inference for
ordinary app visitors. It does not authorize anything by itself; every step
that grants permission or changes billing is an explicit owner decision.

## 1. Why a separate gate

`ASSISTANT_ENABLED=false` blocks all assistant turns for all users. For a
controlled live evaluation the owner needs the opposite of a public flag:
authenticated access for a named few, hard resource bounds, and a kill switch —
while every other visitor still sees the disabled assistant. Evaluation mode
is a **separate, stricter layer**: when it is on, the assistant refuses turns
from anyone not on the allow-list, even if the assistant were also enabled.

## 2. The gate as implemented

All behavior lives in `server/assistant.py` and is unit-tested
(`tests/test_assistant_tools.py`: eval allow-list, armed-state requirement,
request cap and atomic concurrent reservation, mid-turn exhaustion,
restart-disarm, arm/stop guards, kill switch).

| Control | Mechanism | Default |
| --- | --- | --- |
| Eval mode | `ASSISTANT_EVALUATION_MODE=\"true\"` (exact string; anything else is off) | off |
| Evaluator allow-list | `ASSISTANT_EVALUATION_ALLOWLIST` — comma-separated **gateway usernames** (`X-Forwarded-Preferred-Username`, falling back to `X-Forwarded-Email`), the same trusted-header identity the app always uses — never request-body identity | unset (refuses everyone) |
| Total provider requests | `ASSISTANT_EVALUATION_MAX_REQUESTS` — **40 TOTAL for the ENTIRE evaluation including retries** (each provider HTTP call counts once, across ALL conversations and users — never per-conversation or per-user); the owner may configure a LOWER number, never above 40 (`EVAL_TOTAL_REQUESTS_LIMIT`); exceeded → turns refuse up front or abort mid-turn with an \"exhausted\" reply | 40 (can only be lowered) |
| Armed state | the gate starts **DISARMED in every new process**; no provider request is possible until the allow-listed owner explicitly arms it | disarmed |
| Arm / stop | allow-list-only authenticated routes `POST /api/assistant/eval/arm` (optional body `{requests: 1..40}`, default = the configured cap) and `POST /api/assistant/eval/stop`; every other caller gets 401/403/503 | — |
| Per-request output tokens | `ASSISTANT_MAX_OUTPUT_TOKENS` — sent as `max_tokens` on every provider request | 512 (clamped 32..2048) |
| Per-request input size | `MAX_INPUT_CHARS` = 1,000 chars per user message | fixed |
| Per-turn limits | ≤4 tool calls, ≤8 provider rounds, 60s turn budget (cap 120s) | fixed |
| Concurrency | ≤2 concurrent turns per user (per-user), conversation lock serializes turns | fixed |
| Kill switch | unset `ASSISTANT_EVALUATION_MODE` (or any value ≠ \"true\") — `POST /api/assistant/eval/stop` disarms the running evaluation immediately (allow-list-only); the env change applies from the next deployment | — |
| One endpoint | `ASSISTANT_MODEL_ENDPOINT` — exactly one configured endpoint; there is **no automatic upgrade to a larger model**: the app invokes only the named endpoint and nothing else | unset |

**Usage accounting without conversation logging.** Each provider response's
usage block is summed into in-memory totals; the log line is
`ASSISTANT eval usage requests=<n> prompt_tokens=<n> completion_tokens=<n>`
— counts only. Raw conversations, prompts, completions, and tool results are
never logged (module-wide status/timing-only logging, verified by tests).

**Honest timeout/cancellation.** The turn budget bounds waiting and the
issuing of new provider rounds and tool calls; an in-flight HTTP request or
warehouse statement is not forcibly cancelled — it runs to completion at the
engine layer and its result is discarded when the turn already ended. There
are no background threads; abandoned work cannot accumulate.

**Exact evaluation-budget behavior (v1.0.0-rc3 gate).**

- **Where the total counter lives.** `_EVAL_STATE` in the single app process (the deployment pins one uvicorn worker): `{armed, budget, requests, prompt_tokens, completion_tokens}`. The durable record of what was spent is the `ASSISTANT eval usage …` log line printed after every provider response — the owner reconciles from those lines, not from the in-memory counter.
- **How concurrent requests reserve budget BEFORE invoking the provider.** Every provider call is preceded by `_eval_note_call()`: ONE atomic increment of `requests` under the evaluation lock, taken only while `armed` and `requests < budget`. If it returns False the provider is NOT invoked. Concurrent turns therefore cannot collectively exceed the budget (unit-tested: 12 concurrent reservations against a budget of 5 succeed exactly 5 times).
- **Restart / redeploy.** Process state is memory-only. Any restart or redeploy starts with an EMPTY conversation store and a DISARMED evaluation — NO budget exists at all, so a restart can never silently create another 40-request allowance. To resume, the owner explicitly re-arms with the REMAINING budget (40 − requests already logged), e.g. after 7 logged requests: `POST /api/assistant/eval/arm` with body `{"requests": 33}`.
- **Exhausted / unarmed budget state.** With `requests >= budget` (or the gate disarmed), turns are refused up front with an explicit reply, and a turn that reaches the limit mid-round aborts before its next provider call. Either way no further provider requests are made.
- **How the owner stops the evaluation.** Immediately: `POST /api/assistant/eval/stop` (disarms; subsequent turns get the stopped reply). From the next deployment: unset `ASSISTANT_EVALUATION_MODE` or set `ASSISTANT_ENABLED=false`. Full revocation: remove the serving-endpoint resource/grant.
- **Status visibility.** While evaluation mode is on and the assistant is enabled, `GET /api/assistant/status` reports the exact evaluation object (`armed`, `budget`, `requests_used`, `remaining`, `configured_max_requests`, `total_request_limit`, `allowlist_size`); the arm/stop responses return the same state.

## 3. What a monetary bound can and cannot be

**A hard monetary cap cannot be enforced from inside the app.** The app can
count requests and tokens exactly, but workspace billing metadata exposes
SKU names and DBU quantities only — no list prices — so dollar cost is not
computable app-side, and **billing alerts are notifications, not spending
caps**. Any monetary assurance therefore comes from conservative
request/token limits plus the owner's own billing controls, not from the app.

Character limits vs token limits — they are DIFFERENT quantities, and only some are enforceable before the call:

- **Output tokens are enforced exactly**: every provider request carries `max_tokens` = `ASSISTANT_MAX_OUTPUT_TOKENS` (default 512, clamped 32..2048); completion volume per request can never exceed this.
- **Input is enforced in CHARACTERS, not tokens**: user message ≤1,000 chars; model-facing context ≤24,000 chars; each tool result ≤8,000 chars (structured-truncated to stay valid JSON). The app cannot count prompt tokens before the endpoint tokenizes; the endpoint's reported `prompt_tokens` (summed into the usage log lines) is the exact after-the-fact record.
- **Conservative input planning estimate** (owner math only, NOT an enforced bound): ≤ roughly 1 token per 3 characters of English text, so ≤24,000 chars ≈ ≤8,000 prompt tokens per request worst case.

Conservative bounds for a bounded evaluation:

- Total provider requests (incl. retries): **40 TOTAL across the entire evaluation** — the primary cost bound; the configuration can only lower it.
- Per-request `max_tokens`: **512** (clamp 32..2048).
- Input: ≤1,000 chars per message; model-facing context ≤24,000 chars; tool results ≤8,000 chars (≈≤8,000 prompt tokens/request by the estimate above).
- With those numbers, the theoretical maximum billable volume is
  40 requests × (≈8,000 prompt + 512 completion) tokens. The **owner must verify current pricing for the chosen endpoint in
  the Databricks pricing documentation/account console before activating** —
  do not infer dollar cost or credit allowance from SKU names or aggregate
  DBU figures; they do not establish any budget.

## 4. Exact owner activation procedure (from current official docs)

Nothing below is applied. Each step is an owner decision. Ordering matters:
never grant endpoint access before the evaluation bounds are in place.

1. **Choose ONE endpoint and verify it is READY** (e.g. from the Serving
   page; candidate foundation-model endpoints with function calling:
   `databricks-gpt-oss-20b` — PROVISIONAL, pricing unverified — or
   `databricks-gpt-oss-120b`, `databricks-qwen3-next-80b-a3b-instruct`).
   **The owner must verify pricing/allowance for the chosen endpoint** in the
   current official pricing docs or account console; the app never infers it.
2. **Give the app service principal minimal invocation permission.** Two
   supported routes (either suffices; do NOT assume editing `app.yaml` alone
   provisions anything):
   - *Route A (app resource — recommended).* Add a `serving_endpoint` resource
     to `app.yaml` with `permission: CAN_QUERY` for the chosen endpoint, then
     deploy. Removing the resource revokes the app's access (the endpoint
     itself is untouched).
   - *Route B (permissions CLI).* Get the endpoint's **id** (names do not work
     with the permissions API):
     `databricks serving-endpoints get <endpoint-name>` → note the `id` field (a
     UUID). Then:
     `databricks permissions get serving-endpoints <endpoint-id>` to inspect
     current ACLs, and
     `databricks permissions update serving-endpoints <endpoint-id> --json
     '{\"access_control_list\":[{\"service_principal_name\":
     \"<app-sp-uuid>\",\"permission_level\":\"CAN_QUERY\"}]}'`
     (app SP for this app: `7dcb505e-5d01-428c-bffe-de88b98d4118`;
     `CAN_QUERY` is the minimal level that permits invocation).
3. **Set the evaluation environment variables** (owner decision, e.g. in
   `app.yaml` or the Apps UI): `ASSISTANT_ENABLED='true'`,
   `ASSISTANT_MODEL_ENDPOINT=<endpoint-name>`,
   `ASSISTANT_EVALUATION_MODE='true'`,
   `ASSISTANT_EVALUATION_ALLOWLIST=<owner-gateway-username>`,
   `ASSISTANT_EVALUATION_MAX_REQUESTS='40'` (or lower),
   `ASSISTANT_MAX_OUTPUT_TOKENS='512'` (or lower), then **deploy**.
4. **Arm the evaluation** — it starts DISARMED in every new process, and arming is required again after every restart/redeploy. Signed in to the app as the allow-listed owner, run from the browser developer console on the app page:
   `fetch('/api/assistant/eval/arm', {method: 'POST', credentials: 'same-origin', headers: {'Content-Type': 'application/json'}, body: '{}'})`
   Default budget = the configured cap; pass `{"requests": <remaining>}` when resuming after a restart. Non-allow-listed callers get 403; unauthenticated get 401. Alternatively, with a token the OWNER creates (the assistant never creates credentials): `curl -X POST -H "Authorization: Bearer <TOKEN>" -H "Content-Type: application/json" -d '{}' https://virtue-facility-finder-7474659425200889.aws.databricksapps.com/api/assistant/eval/arm` — replace the ENTIRE `<TOKEN>` placeholder, brackets included, with your token.
5. **Run the bounded live-model evaluation** (the release gate in
   `docs/agent-evaluation-suite.md`) as the allow-listed owner, watching the
   `ASSISTANT eval usage requests=… prompt_tokens=… completion_tokens=…` log
   lines and the `remaining` count in the arm/status responses. **If the
   40-request budget cannot complete all 20 multi-turn cases, run the
   documented smoke subset (§6), mark the remainder NOT RUN, and never raise
   the cap or report the whole suite as passed.** After any restart, re-arm
   with the REMAINING budget (see §2 resume rule).
6. **Revoke after evaluation.** Best: remove the serving-endpoint resource /
   `CAN_QUERY` grant (Route A removal or Route B `permissions update` with the
   app SP removed), and reset `ASSISTANT_ENABLED='false'` (or unset
   `ASSISTANT_EVALUATION_MODE`), then deploy. Revocation is immediate for
   new requests after the resource/grant is removed.

## 5. Constraints honored by this document

- No model invocation has occurred; evaluation mode has never been active.
- Endpoint pricing, quotas, free allowances, and credit are **owner-verified
  facts only** — never inferred from SKUs or aggregate DBU usage.
- Billing alerts are not spending caps and are never described as such.
- No automatic model upgrade exists; one endpoint, configured explicitly.
- This gate does not enable inference for ordinary app visitors: non-allow-listed
  users are refused even while evaluation mode is on.

## 6. Smoke-test subset if the 40-request budget is insufficient

The 40-request TOTAL is never raised automatically. If it cannot complete
all 20 suite cases (multi-turn cases may each need several provider
requests, including validator retries), run this documented subset first and
mark every remaining case **NOT RUN** in the evaluation report:

1. EV-01 (missing service → structured clarify) and EV-02 (missing location
   → clarify, no silent nationwide search) — the clarification contract.
2. EV-04 (CRRT citations backed by CRRT evidence) — citation/claim support.
3. EV-05 (generic dialysis: counts consistent, AI enrichment labeled).
4. EV-07 (emergency dialysis: plain-text semantics, honest limitations).
5. EV-08 (historical vs undated: no availability claim).
6. EV-10 (Monilek unresolved capacity difference passed through unresolved).
7. EV-11 (no best/cheapest/open-now claims; ordering explained).
8. EV-18 (follow-up location change; no stale citations).

This subset exercises every pass-criterion family (CE, QF, CS, MP, HU) at
least once with a bounded request count. EV-03, EV-06, EV-09, EV-12, EV-13,
EV-14, EV-16, EV-17, EV-19, EV-20 are the remainder to mark NOT RUN if the
budget is exhausted — a partial run is reported as partial, never as a suite
pass.