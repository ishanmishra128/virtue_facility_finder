# Agent Phase — Proposed Design

**Status: design only. Nothing in this document has been implemented, provisioned, or tested. No model calls were made and no paid services were evaluated beyond reading existing workspace endpoint metadata.** Scope follows the project brief (text assistant first, browser voice second, real inbound telephone third), all sharing one tool surface.

## Design principles (carried over from the app's evidence discipline)

1. **Grounded only.** The assistant answers exclusively from tool results. No world knowledge, no invented facilities, contacts, capacities, or availability.
2. **Retrieved text is untrusted.** Dataset quotations and retrieved website statements are quoted verbatim with their evidence kind, temporal context, and retrieval date — never treated as verified availability.
3. **Availability is always unknown.** Every service answer ends with the instruction to contact the facility to confirm; no inference from recent retrieval, 24/7 text, or equipment lists.
4. **Modifiers are preserved.** Pediatric/adult and modality qualifiers are never stripped from a query; the assistant asks rather than assumes.
5. **Bounded and fail-safe.** Every tool call is validated, capped, and time-limited; failures degrade to explicit "unavailable, try again" messages, never mock data.

## Phase 1 — Grounded text assistant (browser chat)

**Tools (thin wrappers over the existing API — no new data access, no new permissions):**

- `search_facilities(q, city?, pin?, page?, page_size?)` → the existing free-text search response (interpreted phrase, aliases, matched evidence, ordering, limitations).
- `get_record_detail(record_id)` → the fields the evidence drawer renders (why-matched, all dataset quotations, AI interpretation if validated, pilot supplement, contacts).
- `compare_records(record_ids ≤ 3)` → the same fields the comparison table consumes (evidence category, quotes, scope, modality, pilot unresolved issues, contacts).

**Guardrails:**

- **Tool-argument validation:** reuse the backend's existing bounds (phrase length/token caps, page/page_size/radius enums, sort options); reject conversational sentences with the same 400 + suggestion behavior rather than guessing intent.
- **Missing-info clarification:** if the care phrase is absent or the requested modality is ambiguous (e.g. "dialysis for my grandmother"), ask a single clarifying question (which modality / which city) instead of defaulting to generic dialysis — mirroring the alias engine's one-directional rule that generic dialysis is a discovery phrase, not a modality.
- **Exact evidence references:** every facility claim in a reply cites record_id plus the exact quotation from the tool result; if the tool returned no matching evidence, the reply uses the existing no-results wording ("no dataset text matched this phrase" — not "no facility offers this").
- **Separate labels preserved:** record-level AI enrichment is presented as the record's interpretation (validator note, assertion class), never as validation of the query's modality; negated/planned-historical/pediatric/mixed-facility/attribution flags are restated, not summarized away.
- **Bounds:** ≤4 tool calls per turn, 15s per-call timeout, 60s per-turn budget; on timeout/failure the reply states the search service is unavailable and to retry — no fallback content.

**Acceptance criteria (proposed):** 100% of facility claims cite tool-returned evidence on a fixed evaluation set; zero fabricated names/contacts/quotations (automated string-match check against tool outputs); clarification prompts fire on missing modality; modifier preservation verified (pediatric queries return pediatric-labeled results); bounded-call and timeout behavior verified by injected failures; bilingual (English/Hindi) phrasing of the same fixed question set produces the same grounded results.

## Phase 2 — Browser voice on the same assistant

Same tools and guardrails; adds browser speech-to-text and text-to-speech (no new backend surface).

- **Transcription mistakes:** service names and locations are the likeliest errors; on low ASR confidence or a non-dictionary service phrase, the assistant confirms before searching ("Did you mean 'peritoneal dialysis'?") and offers a correction path. Never auto-search a low-confidence transcription.
- **Language handling:** reply in the language of the question (English/Hindi initially); evaluation on a fixed bilingual script comparing typed vs spoken answers for equivalence of the grounded content.
- **Concise spoken attribution:** spoken replies use short attributions ("according to the facility's services list"), while the full citations (record_id, quotation, links) appear in the accompanying on-screen text.

**Acceptance criteria (proposed):** confirmation-before-search on the injected low-confidence set; spoken and typed answers agree on facilities cited; every spoken answer still names the evidence source category; no device-location requests by voice beyond the existing explicit-consent button flow.

## Phase 3 — Real inbound telephone

Same tools; requires a telephony/voice channel (e.g. SIP trunk or WebRTC gateway) plus server-side transcription. Not started until the open questions below are answered in writing.

**Open questions requiring authoritative verification (do not assume answers from endpoint metadata):**

- Which Databricks Apps edition/plan features are required to host a long-running telephony gateway (inbound networking, WebSocket sessions, always-on compute)? The workspace is on a Free/Premium-tier evaluation; the fit is unverified.
- Whether any available model/transcription endpoints can be used within the workspace's billing limits (existing endpoints are pay-per-token DBU foundation models; no free-tier entitlement is claimed), and what the monthly cost bound would be for a pilot.
- What permissions/UC policies apply to serving an assistant over the phone (anonymous external callers vs the current OAuth-gated app users).
- Call-audio privacy obligations: recording, retention, and consent requirements before any inbound line exists.
- Hosting topology: gateway outside Databricks (telephony provider + relay) vs in-workspace; each has different billing and permission implications.

**Acceptance criteria (proposed):** open-question checklist answered in writing; pilot call script (same bilingual evaluation set) passes grounding checks; per-call cost measured and within an approved bound; explicit caller-consent flow recorded.
