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
(`tests/test_assistant_tools.py`: eval allow-list, request cap, mid-turn
exhaustion, kill switch).

| Control | Mechanism | Default |
| --- | --- | --- |
| Eval mode | `ASSISTANT_EVALUATION_MODE=\"true\"` (exact string; anything else is off) | off |
| Evaluator allow-list | `ASSISTANT_EVALUATION_ALLOWLIST` — comma-separated **gateway usernames** (`X-Forwarded-Preferred-Username`, falling back to `X-Forwarded-Email`), the same trusted-header identity the app always uses — never request-body identity | unset (refuses everyone) |
| Total provider requests | `ASSISTANT_EVALUATION_MAX_REQUESTS` — counted across the **entire evaluation including retries** (each provider HTTP call counts once); exceeded → turns refuse up front or abort mid-turn with an \"exhausted\" reply | 40 (hard ceiling 500) |
| Per-request output tokens | `ASSISTANT_MAX_OUTPUT_TOKENS` — sent as `max_tokens` on every provider request | 512 (clamped 32..2048) |
| Per-request input size | `MAX_INPUT_CHARS` = 1,000 chars per user message | fixed |
| Per-turn limits | ≤4 tool calls, ≤8 provider rounds, 60s turn budget (cap 120s) | fixed |
| Concurrency | ≤2 concurrent turns per user (per-user), conversation lock serializes turns | fixed |
| Kill switch | unset `ASSISTANT_EVALUATION_MODE` (or any value ≠ \"true\") — takes effect on the next deployment; within a running deployment the owner can also set `ASSISTANT_ENABLED=false` | — |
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

## 3. What a monetary bound can and cannot be

**A hard monetary cap cannot be enforced from inside the app.** The app can
count requests and tokens exactly, but workspace billing metadata exposes
SKU names and DBU quantities only — no list prices — so dollar cost is not
computable app-side, and **billing alerts are notifications, not spending
caps**. Any monetary assurance therefore comes from conservative
request/token limits plus the owner's own billing controls, not from the app.

Conservative bounds for a bounded evaluation (defaults in the deployment):

- Total provider requests (incl. retries): **40** (ceiling 500) — the primary cost bound.
- Per-request `max_tokens`: **512** (clamp 32..2048).
- Input: ≤1,000 chars per message; model-facing context ≤24,000 chars; tool results ≤8,000 chars.
- With those numbers, the theoretical maximum billable volume is
  40 requests × 512 completion tokens; prompt-side size is bounded by the caps
  above. The **owner must verify current pricing for the chosen endpoint in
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
4. **Run the bounded live-model evaluation** (the release gate in
   `docs/agent-evaluation-suite.md`) as the allow-listed owner, watching the
   `ASSISTANT eval usage requests=… prompt_tokens=… completion_tokens=…` log
   lines and the request counter.
5. **Revoke after evaluation.** Best: remove the serving-endpoint resource /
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