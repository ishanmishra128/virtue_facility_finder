# Virtue Foundation Facility Finder

An evidence-backed facility finder for NGO coordinators and healthcare planners: search care-service mentions across the Virtue Foundation national facility dataset, understand exactly why each record appears, compare facilities side by side, and see results on an interactive map — before investigating or contacting facilities.

The app never claims "best hospital", confirmed availability, or clinical suitability. Every result explains **why it appears** and **how the system decided**.

Live deployment (Databricks App — requires Databricks sign-in with access to this workspace; this is **not a public demo**, access is limited to workspace members):
https://virtue-facility-finder-7474659425200889.aws.databricksapps.com

## User-facing features

- **Search:** six quick-search service buttons (dialysis, MRI, NICU, cardiac surgery, C-section, burn care) plus free-text care phrases (e.g. `cataract surgery`), with optional city and PIN-code text filters. One result per source record, with aggregated evidence.
- **Evidence-first ordering (default):** a documented, deterministic provisional shortlist policy computed over the complete result set **before** pagination — never a medical ranking. Alternative sorts: facility name, or straight-line distance.
- **Distance search:** optionally share your device location (browser geolocation, explicit consent) with a chosen radius (0.5–500 km). Coordinates travel **only in the POST request body** — never in a URL — and are never logged or persisted. Location and city/PIN filters are mutually exclusive.
- **Side-by-side comparison:** select up to 3 facilities from result cards; a tray tracks selections across pagination, and a modal compares name, location, distance, contact provenance, availability, evidence quality, patient scope, and dialysis interpretation, with explicit "not recorded" placeholders instead of misleading blanks.
- **Interactive map:** Leaflet 1.9.4 (BSD-2-Clause, self-hosted — no CDN, no build step) with OpenStreetMap raster tiles (open data, ODbL). Markers plot the records' real recorded coordinates (never independently verified), distinguish compared facilities, show the search radius circle around a shared device location, and expose popups with evidence category and straight-line distance. If basemap tiles cannot load, an explicit notice appears — there is never a silent schematic fallback.
- **Evidence drawer:** per-record detail with source-field provenance, exact evidence quotations, review flags, contact notes ("Unverified — copied from source"), and dialysis AI-interpretation status with limitations.
- **Accessibility & mobile:** skip link, ARIA roles/labels, keyboard-reachable controls, focus management, responsive layout.
- **Built-in self-test:** the served app exposes `/selftest.html` — browser checks covering chips, a live search, evidence rendering, the comparison flow, and a live basemap-tile load check.

## Architecture

- **Backend:** FastAPI (`app.py`, `server/`) — parameterized SQL (named `:parameters` only) over Unity Catalog views via DBSQL, using the Databricks App's managed identity. No tokens in code; credentials are resolved at request time. A non-fatal startup self-test exercises the real connector and logs a summary to app logs. Errors never fall back to mock data.
- **Frontend:** no-build static HTML/CSS/JS (`frontend/`) served from the same origin — same-origin `/api/*` fetches only, no CDN dependencies, Leaflet vendored locally.
- **Deployment:** Databricks Apps V2 (`app.yaml` — uvicorn; `DATABRICKS_WAREHOUSE_ID` env; SQL warehouse `CAN_USE` resource).

## API contract

`GET /api/health` → `{"status": "ok"}`

`GET /api/release` → `{release, source_commit, released_utc}` — non-sensitive release identity (see [Release identity](#release-identity)).

`GET /api/facilities/services` → `{services: [{code, label}...], note}`

`GET /api/facilities/search?q=<care phrase>|service=<code>&city=<text>&pin=<text>&page=<1..>&page_size=<1..100>&sort=evidence|name`

`POST /api/facilities/search` — same engine and filters as GET, plus an optional device origin for distance search (`origin: {lat, lng, accuracy_m}`, `radius_km`) and `sort=distance`. Precise coordinates are accepted only in the POST body, used solely for the requested search, never logged or persisted, and never combined silently with city/PIN (that combination is rejected with 400).

- Provide **either** `q` (free-text care phrase) **or** `service` (legacy code, translated server-side to its canonical care phrase and run through the SAME token-boundary engine). Supplying both or neither → 400. Invalid service code → 400.
- **One matching engine** for typed phrases and quick-search buttons: token-boundary phrase match of the normalized query (or an audited orthographic alias, e.g. `physiotherapy` / `physical therapy`) within a single evidence element — fragments are never combined across fields. Input is treated as literal text (never regex/SQL), bounded to 120 chars / 8 words. Conversational sentences ("I need the best...") → 400 with a suggestion to try a shorter care phrase. No model calls or embeddings.
- **Alias rules (audited):** `mri`/`nicu` abbreviations require token boundaries (full-name equivalents included); cardiac surgery requires surgical context; `cardiac surgeon`-style matches are labeled `specialist_mention` — a named specialist is not proof surgery is performed onsite; verified `Caesarian` spelling variants and explicit burn-surgery phrases are included; modifiers like `pediatric` are preserved in every expanded alias. Modality precision (2026-11-26): **CRRT** matches only CRRT / continuous renal replacement therapy; **peritoneal dialysis**, **hemodialysis/haemodialysis**, and **hemofiltration/haemofiltration** each match only their own orthographic variants — a modality query never broadens to other modalities or to generic dialysis text. Only the generic **dialysis** query (the quick-search button) broadly discovers the whole dialysis family, one-directionally, with modifiers preserved. Alias substitution is single-pass from the base phrase, so composite artifacts like "peritoneal peritoneal dialysis" cannot occur.
- **Ordering:** `evidence` (default — documented shortlist policy over the full result set before pagination), `name`, or `distance` (requires an origin). Ties broken deterministically.
- **Dialysis AI interpretation and Jaipur pilot evidence** attach only when the interpreted query maps unambiguously to the dialysis service family; other free-text results carry explicit `null` enrichment and a stated limitation.
- **Response:** `{total_count, page, page_size, query: {interpreted, aliases_used, ...}, ordering: {rules, first_result_explanation, exclusions?}, results: [...]}`. Each result: `record_id`, `facility_name`, `location {city, state, pincode, latitude, longitude, coordinate_status}`, `sql_evidence {items[{source_field, evidence_text, matched_terms}], count, matched_terms}`, `ordering {category_label, category_detail, distance_km?, unresolved_reasons}`, `ai_enrichment_status`, `ai_interpretation{...} | null`, `jaipur_pilot_supplement{...} | null`, `contacts {phones, websites, note, branch_warning}` — contacts are copied from source data and always labeled unverified.
- Unusable coordinates (missing/invalid, outside India's bounding rectangle, known location conflict) are excluded from distance search and map markers, and counted in `ordering.exclusions`.

## Release identity

The running app carries a non-sensitive release identity that matches it to a documented Git commit:

- `GET /api/release` returns `{release, source_commit, released_utc}`.
- The app footer displays the same release label and short commit hash.
- `release.json` in the app root is the manifest: a release label, the `source_commit` the deployment's application code corresponds to, and a UTC timestamp. It contains nothing else — no environment values, credentials, internal paths, or logs.
- A release's `source_commit` points to a pushed commit; the manifest itself may be added in the immediately following commit.

## Authentication & privacy

The Databricks Apps gateway enforces Databricks OAuth for both the page and the API. The frontend uses same-origin `/api/*` fetches, which ride the authenticated browser session — no tokens or PATs in browser code. Cross-origin access is not supported. Device location, when explicitly shared, is sent only in the POST body, used for the one requested search, and never logged or persisted.

## Data sources (read-only)

- `vf.app.vw_facility_search_documents` — narrow app-facing view over the persisted free-text search index `vf.search.facility_search_documents_v1` (built once from `vf.silver.facilities_current_v1` — 579,335 normalized text elements covering 9,997 of 10,077 records)
- `vf.app.vw_facilities_public` — narrow public record view (name, city, state, pincode, review flags)
- `vf.app.vw_facilities_coordinates` — recorded coordinates with coordinate status (used for distance search and map markers)
- `vf.app.vw_facilities_contacts` — contact provenance
- `vf.gold.facility_service_mentions_v2` — national record/service pairs, including validated dialysis AI enrichments
- `vf.gold.dialysis_jaipur_pilot_v2` — Jaipur dialysis pilot supplement (retrieved website evidence, 1:1 join)

The app's service principal is granted SELECT only on the narrow `vf.app` views and the `vf.gold` tables it needs — never on internal silver/search tables beyond the exposed views.

## Project layout

```
virtue-facility-finder/
  app.py            # FastAPI app: API routes, static frontend mount, startup self-test
  app.yaml          # Databricks App config (command, env, SQL warehouse resource)
  requirements.txt
  README.md
  server/
    config.py       # managed-identity / local auth, warehouse + host resolution
    sql.py           # DBSQL wrapper with named :parameters
    facilities.py    # token-boundary matching engine, ordering, distance, enrichment
    assistant.py     # grounded text assistant (milestones 1-2, DISABLED BY DEFAULT)
  frontend/
    index.html      # no-build shell
    styles.css      # design system (local, no CDN)
    app.js          # search, drawer, comparison, map, pagination
    leaflet.js/.css # Leaflet 1.9.4 (BSD-2-Clause), vendored
    images/         # Leaflet marker/layer icons
    selftest.html/js # served browser self-test page
```

## Running and deploying

The app is designed for Databricks Apps V2. With the Databricks CLI:

```bash
databricks apps get <app-name>                 # confirm compute is ACTIVE before deploying
databricks apps deploy <app-name> --source-code-path <this folder>
```

`app.yaml` pins the uvicorn command, sets `DATABRICKS_WAREHOUSE_ID`, and requests `CAN_USE` on the SQL warehouse. Python dependencies are in `requirements.txt`. For local development, `server/config.py` falls back to ambient or `DATABRICKS_PROFILE`-based auth; the app raises rather than serving mock data on failure.

## Testing

- **Unit/fixture (no database needed):** `python tests/test_alias_engine.py` (12 tests — variant expansion, modality precision, anti-recursive-substitution) and `python tests/test_modality_evidence.py` (16 tests — query interpretation, dialysis-family gating, parameter-only SQL construction, evidence-supports-the-requested-modality, separate/labeled AI enrichment, verbatim preservation of negation, temporal context, patient scope, pilot unresolved issues, and attribution flags). Both load the real `server/facilities.py` with a stubbed `server.sql` — every facility record in them is a synthetic fixture, not a real finding.
- **Assistant (controlled provider, no database, no model):** `python tests/test_assistant_tools.py` (49 tests) covers the frozen evaluation suite EV-01..EV-20 as far as controlled provider responses allow — clarification without searching, the nationwide guard, modifier preservation, honest zero-result handling, temporal/attribution/capacity labels, untrusted-instruction text, fabricated record IDs and quotations, malformed tool arguments, provider unavailability, exhausted budgets, follow-up city/service changes, personal-data non-echo — plus focused tests for gateway-identity binding, cross-user conversation-token rejection, same-conversation concurrency, per-user rate limits, conversation-id validation, input bounds, structured truncation with resolvable ids, the evaluation gate (allow-list, request cap, kill switch), conversation expiry, disabled/unconfigured behavior, and fallbacks. The provider is a scripted test double; the tests establish **determinism of the orchestration, validation, and rendering for CONTROLLED (scripted) outputs, and that model-authored prose has no channel to the user** — NOT safety over arbitrary real-model output and NOT that a real model interprets requests reliably (see below).
- **Backend:** a startup self-test runs in the deployed runtime under the app's managed identity and logs per-check results (connector, managed-identity DBSQL, free-text/alias searches, evidence ordering, distance + coordinate exclusions, contacts) to the app logs — non-fatal, no mock fallback.
- **Frontend:** open `/selftest.html` (while signed in) for browser checks of chips, live search, evidence rendering, the comparison flow, the interactive map, and live basemap-tile loading.

## Credits and licences

- Map library: [Leaflet 1.9.4](https://leafletjs.com) (BSD-2-Clause), vendored in `frontend/`.
- Basemap: © OpenStreetMap contributors, tiles from `tile.openstreetmap.org` under the [ODbL licence](https://www.openstreetmap.org/copyright). No API keys; no paid services.

## Evidence-rendering fixes and verification (2026-11-25, deployment `01f1e8eb43771b9ba393ab5011a2448c`)

Each fix was verified before deploy with bounded tests — backend: 25/25 checks against the real gold/pilot rows for the affected records (Monilek, Soni, Deep, KKS, CKS, Vaishali, Liberty); frontend: 36/36 DOM-stub runtime checks in a real JS engine; both files parse-verified; live smoke: OAuth 302 on the page and 401 on the API for unauthenticated calls, as designed.

1. **AI quotation normalization** — `ai_evidence_quotations` in the gold table is an array of plain strings; the backend repackages each into `{source_field, exact_quote}` and the frontend double-guards, so the Monilek drawer shows the real quotation (previously “(no text)”). Quotations are never fabricated or completed.
2. **Temporal state rendered faithfully** — website badges and drawer notes derive from the actual `retrieved_temporal_context` (`undated_statement`, `dated_historical_statement`, or none). Only Vaishali Hospital (dated 2023 statement) is labeled historical; Monilek and CKS show “undated statement”.
3. **Attribution branches split** — records flagged for attribution review *without* retrieved evidence (Soni, Deep, KKS) show “Source attribution for this record is unresolved — no retrieved website evidence is available for it yet”; only records with an actual retrieved page (e.g. CKS) carry the “Retrieved website attribution unresolved” branch assessment.
4. **Capacity differences not overstated** — Monilek's 12-machines vs 23-stations note is labeled “Unresolved capacity difference”, passing the issue text through verbatim (the source explicitly says it is NOT automatically a contradiction).
5. **Comparison UX** — conspicuous sticky compare tray with live selection count; the wide comparison table scrolls horizontally with a visible hint and a keyboard-focusable region (`tabindex="0"`, `role="region"`, `aria-label`); Escape closes dialogs and restores focus; the capacity row reads “No live appointment or treatment-capacity information is available.” (previously a false dataset-wide-absence claim).
6. **Plain-language enums** — `unspecified_dialysis` → “Dialysis — type not specified in the source text”; `peritoneal_dialysis`, `CRRT` and the temporal enums are similarly labeled; raw snake_case values never reach the UI.
7. **Deterministic excerpt selection** — cards prefer a present-tense supporting claim when one exists (Liberty shows “Provides dialysis services”, not “Dialysis wing started in 2003”); when every matching element is historical, the excerpt is labeled historical context and never claims availability.
8. **Exact quotations with safe links** — long quotations (>300 chars) collapse behind a “Show full exact quotation” toggle (`aria-expanded`); stored excerpts ending mid-sentence are marked “reproduced exactly as recorded — nothing has been added”; source URLs render as clickable HTTP(S)-only links (`target="_blank"`, `rel="noopener noreferrer nofollow"`) — `javascript:`/`data:` schemes are never linked and nothing auto-navigates. The Leaflet/OSM map is unchanged.

## Reproducibility / submission package

The GitHub submission repository packages everything needed to rebuild and audit the app:

```
notebooks/         # 20 pipeline notebooks (00–17 + manual step-1 cleaning), SOURCE format, outputs stripped
sql/app_schema.sql # DDL export: the 5 narrow vf.app views (SHOW CREATE) + DESCRIBE of the 4 base tables
data/              # Parquet exports of the 7 app tables (row-count-verified) + provenance README
docs/screenshots/  # UI screenshots captured 2026-11-22 against live data (historical — they predate the evidence-rendering fixes of 2026-11-25 and the comparison/modality fixes of 2026-11-26)
tests/             # alias-engine (12) + modality-evidence (16) regression tests (no database required)
.env.example       # configuration template — names only, no secrets
THIRD-PARTY-NOTICES.md
app.py, server/, frontend/   # the app source (this folder, verbatim)
```

Honest gaps, stated here rather than papered over: notebook `00_profile_sources` was originally exported as an empty placeholder; it has since been **recovered in full from the author's workspace original** (read-only source profiling, executed 2026-11-21, recovered 2026-12-22) — no placeholder, reconstruction, or invented code is involved. `02_clean_facilities_silver` remains an empty placeholder (the substantive step-1 cleaning lives in `01_facilities_cleaning_step1`; the silver build logic lives in `04_flag_record_integrity` and `05_publish_silver_review_views`). There are two `04_` and two `11_` notebooks (parallel steps) and no `01_`-numbered notebook. Raw source data (original spreadsheets, volunteered facility lists) is intentionally **not** included — `data/` carries only the derived app-facing tables. The AI-enrichment and pilot-retrieval notebooks document their prompts and validation rules; re-running them requires a model provider and retrieved pages not shipped in this package, so their **validated outputs** are exported instead.

## Modality-precision fix and verified count reconciliation (2026-11-26, deployment `01f1e9c29bf913a6a0981a5f2a75d3c0`)

Before this fix, the dialysis family was a single symmetric alias group mixing the generic phrase with every modality, and variant expansion substituted recursively to a fixpoint — so `crrt`, `peritoneal dialysis`, `hemodialysis`, `hemofiltration`, and `dialysis` all expanded to the same 24-variant set (capped by MAX_MATCH_VARIANTS, padded with composites like "peritoneal peritoneal dialysis") and returned **identical result sets**. Fixed by splitting each modality into its own equivalence group, making broad family discovery a one-directional rule from the generic phrase only, and making substitution single-pass/longest-match-first. Verified with `tests/test_alias_engine.py` (12/12, pure logic, no DB) and a read-only reconciliation against the search index (distinct matching records):

| Query | Before | After | Why the count changed |
| --- | --- | --- | --- |
| dialysis | 1,055 | 1,055 | broad generic discovery preserved exactly |
| crrt | 1,055 | 61 | now only CRRT + continuous renal replacement therapy (+ plural) |
| peritoneal dialysis | 1,055 | 108 | now only peritoneal dialysis itself |
| hemodialysis / haemodialysis | 1,055 | 273 | now only the two spellings of that modality |
| hemofiltration | 1,055 | 5 | now only the two spellings of that modality |
| pediatric dialysis | 13 | 12 | one record previously reachable only via the composite "paediatric haemodialysis"; it remains findable by its own modality query |
| physio therapy | 1,205 | 1,205 | removed composites ("physiotherapy therapy") matched nothing |
| cesarean | 443 | 445 | +2: the old 24-variant cap had crowded out legitimate plurals ("c sections") that the clean expansion fits |

## Comparison-parity and safe-link fixes (2026-11-26, deployment `01f1e9c396ab1ce5ae1f890fcda0f3d7`)

Both gaps were first observed in live-browser verification (Firefox, by the author) on the restored deployment; both were then fixed and verified with bounded DOM-stub checks (11/11):

1. **Comparison preserves every "needs checking" item the drawer shows** — the comparison's "Needs checking" row previously listed only current availability; it now mirrors the drawer exactly, including the recorded unresolved issues (e.g. Monilek's "Unresolved capacity difference —" with the issue text passed through verbatim), the CRRT-distinction note, unspecified-scope and mixed-facility flags, and pediatric-scope items.
2. **Consistent safe HTTP(S) links** — unattributed candidate URLs in the evidence drawer and contact websites in the comparison table now render as clickable links using the same safe pattern as source links (`target="_blank"`, `rel="noopener noreferrer nofollow"`, HTTP(S) only; `javascript:`/`data:` schemes are never linked). Labels still state the URLs are unattributed/unverified — linking never implies attribution, and a non-HTTP(S) candidate is preserved as plain text, not linked.

## Release candidate: scan cleanup, narrow-screen comparison, modality-evidence tests (2026-12-22, release `v1.0.0-rc1`)

1. **SQL construction without f-string interpolation** — the build-time semgrep scan flagged five f-string SQL constructions in `server/facilities.py` (legacy count SQL, per-variant UNION-ALL match arms, and count/where clauses). All interpolated pieces were module constants, server-validated integers, or `:name` parameter references — never user text — but they are now built by plain concatenation so no SQL text is f-string interpolated at all; user phrases travel exclusively as bound named parameters. Pinned by the match-CTE tests in `tests/test_modality_evidence.py`.
2. **Release identity** — `release.json` + `GET /api/release` + footer label + startup log line, as described under [Release identity](#release-identity).
3. **Narrow-screen comparison (320–390px)** — the pinned aspect column no longer consumes nearly all available width: at ≤520px it is unpinned with wrappable labels, record columns keep a readable minimum width, and the table scrolls horizontally; the selected-record tray becomes one compact scrollable row instead of wrapping into a tall block. Desktop behavior is unchanged (the aspect column stays pinned).
4. **Modality-evidence test suite** — `tests/test_modality_evidence.py` (16 tests) covering the complete modality-evidence path beyond variant expansion.
5. **Notebook recovery** — `00_profile_sources` recovered in full from the author's workspace original (see [Reproducibility](#reproducibility--submission-package)).

## Text assistant milestone 1 (2026-12-22, implemented — DISABLED BY DEFAULT)

The first grounded text-assistant milestone is implemented in `server/assistant.py` behind the `ASSISTANT_ENABLED` feature flag (`"false"` in `app.yaml`; enabling also requires `ASSISTANT_MODEL_ENDPOINT`). At its own commit nothing was deployed and no model was invoked; the integration first shipped — still disabled — with milestone 2 below.

**Division of responsibility** — the model only proposes ONE short clarifying question, a tool call, or a done signal; the server validates arguments, runs the existing search engine, retains the authoritative record evidence in a server-side conversation store (bounded, expiring, isolated per conversation), enforces all budgets, and renders every facility fact, quotation, and comparison itself from the server-stored records; the frontend renders those structured cards with `textContent` only. No model-authored facility summary reaches the user in v1 — the only model text that can appear is a validator-screened clarifying question (no availability/price/ranking/eligibility claims, no quotations, no URLs). *(Milestone 2 removed this last channel as well: the model returns structured missing-field codes only, and every clarifying question the user sees is server-owned — see the milestone-2 section.)*

**Grounding properties** — record IDs resolve only against records the server itself fetched for that conversation; unknown, expired, or cross-conversation IDs are rejected (fabricated IDs can never be rendered); a zero-result search says explicitly that it does not mean no facility offers the service; nationwide search happens only when the user's words request it; modality and pediatric/emergency modifiers are enforced server-side in the search phrase; dataset evidence, retrieved website statements, historical-vs-undated context, and attribution concerns stay distinct and labeled; instruction-like text inside records is flagged as untrusted data and never followed.

**Bounds and failures** — input ≤1,000 chars; ≤4 tool calls and ≤8 provider rounds per turn; one bounded retry per failure class; 60s turn budget (env-tunable, capped 120s); tool results capped at 8,000 chars; ≤25 records per search; ≤24 stored messages per conversation, 30-minute conversation expiry. Hitting the deadline stops issuing new work and says so — it does not cancel in-flight warehouse/HTTP work (the remaining cancellation limit, documented in the module); there are no background threads. When the model is unavailable or produces invalid output, the reply says the assistant is unavailable/invalid and points at the ordinary search page — which never depends on the assistant.

**Prerequisites (not yet met — no account changes were made)** — `app.yaml` declares no model-serving resource, so the app identity currently cannot invoke any serving endpoint; the app-SP's per-endpoint ACLs could not be read (the permissions API rejects system endpoint names), so effective invocation permission is unverified; `databricks-gpt-oss-20b` is a PROVISIONAL candidate (its pricing was not verified and it is not asserted to be the cheapest), along with `databricks-gpt-oss-120b` and `databricks-qwen3-next-80b-a3b-instruct` (all three report function-calling capability). Activation requires an owner-approved serving-endpoint resource/grant, a billing/quota decision, and setting the two environment variables. The production provider is implemented from current docs but has never executed: **live-model evaluation is an explicit release gate and has not been run**, and browser acceptance of the assistant UI has not been run either. See `docs/agent-implementation-spec.md`, `docs/agent-evaluation-suite.md`, and `docs/agent-milestone1-amendments.md`.

## Text assistant milestone 2 (2026-12-22, deployed DISABLED — release `v1.0.0-rc2`)

The milestone-1 assistant was hardened per the security and grounding review, verified at three separate layers, and deployed still disabled (deployment id in the dated changelog entry below; rollback anchor `01f1fdf04bb216c1b0180410c1417916` preserved). `ASSISTANT_ENABLED` stays `'false'`; **no model was invoked before, during, or after this deployment**.

**Identity and conversation security** — each server-side conversation is bound to the authenticated Databricks user taken ONLY from the Apps gateway's verified `X-Forwarded-Preferred-Username` / `X-Forwarded-Email` headers, never from a request body; requests without gateway identity get 401 before any provider work. A conversation token presented by a different user is treated as unknown — the other user's conversation is neither read nor evicted. Each conversation is serialized by a non-blocking lock (a second concurrent turn is refused without state changes); per-user limits: ≤2 concurrent assistant turns, ≤20 turns per rolling 10 minutes, input ≤1,000 characters; conversation ids are format-validated. The store is in-memory in a single pinned worker: restart clears it and clients get an explicit expired-conversation reply; expiry (30 minutes) recovers the same way.

**No provider-prose channel (clarify redesign)** — the model's clarifying output is structured missing-field codes (`{"missing":["service","location"]}`); prose or malformed content is discarded and the server renders its own template question. Capped at one clarification round per conversation, then a fixed server fallback. No model-authored text of any kind reaches the user.

**Structured truncation** — oversized tool results are reduced by dropping whole records from the end with explicit `truncated`/`records_dropped` markers (never string-slicing JSON), degrading to a valid minimal marker at worst; dropped records remain resolvable by `record_id` in the server-side evidence store.

**Detail-rendering defect found and fixed** — real-database checks found that a `get_record_detail` turn rendered only the top search cards, so an inspected record ranked below the top five (e.g. Monilek Hospital's unresolved 12-vs-23 capacity difference) could never reach the user. Detail turns now render the inspected record from server-stored evidence (new `detail` reply kind).

**Owner-only evaluation gate (implemented, OFF)** — for the future bounded live evaluation: authenticated evaluator allow-list, one configured endpoint (no automatic upgrade), a global provider-request cap of **40 TOTAL requests for the whole evaluation including retries (lowerable only)** — the initial default-40-with-ceiling-500 formulation was tightened on 2026-12-24 (see the release-blocker-closure section below) — per-request output-token cap (default 512, 32..2048), per-turn call limits, per-user concurrency/rate limits, an **armed-state gate** (every new process starts DISARMED; owner-only `POST /api/assistant/eval/arm` / `eval/stop` routes; a restart never silently grants another allowance), kill switch, and totals-only token accounting (raw conversations never logged). `docs/agent-evaluation-mode.md` documents the design, the exact owner activation/revocation procedure, and the disclosed limitation that a monetary bound cannot be enforced from accessible account metadata (billing alerts are not spending caps).

**Routes** — `GET /api/assistant/status` (honest availability report); `POST /api/assistant/turn` (401 without gateway identity; 503 while disabled or unconfigured — never a simulated answer).

**Verification (three layers, reported separately)** — (1) fixture/controlled-provider tests: 49/49 assistant + 16/16 modality + 12/12 alias; (2) real-database adapter checks through the production engine with a scripted provider, zero model calls: 15/15 — CRRT Jaipur (2 records), peritoneal dialysis Jaipur (1), honest no-result, follow-up service change with no stale records, Monilek's unresolved capacity difference rendered verbatim with neither count asserted, exact-record compare, nationwide payloads within the 8,000-char cap, beyond-card ids resolvable, model-facing context bounded; (3) deployment verification on the disabled release — server-side release-identity log, startup self-test under the app identity, unauthenticated gateway gates, zero provider log lines (changelog entry below); authenticated HTTP API and browser checks were NOT run programmatically and remain owner checklist items.

## Assistant milestone 2 deployment (2026-12-22, release `v1.0.0-rc2`, deployment `01f1fe0316971d5f815a73e5281728a5`)

Deployed with `ASSISTANT_ENABLED='false'` — **no model invoked; no v1.0 tag**. Rollback anchor `01f1fdf04bb216c1b0180410c1417916` (v1.0.0-rc1) preserved. Source = pushed commits `43c9a2271b92a741f78e4c1df58a4d1d9613389e` (code/tests/docs) and `fa0ba9444d340e9c60a82a451bc5f24d133b6082` (release manifest); remote main verified at `fa0ba9444d34`. Verified on the deployment: the startup release-identity log line reports `v1.0.0-rc2` / `43c9a227…` (matches `release.json` and the pushed source commit); the startup self-test under the app's managed identity passes (connector, managed-identity DBSQL `jaipur_dialysis_total=13`, free-text physiotherapy 1205, c-section 445, MRI 945, cesarean-equivalence, evidence ordering, distance, contacts) — ordinary search is unaffected by the assistant code; unauthenticated requests gate as designed (page 302, every `/api/*` route 401, including `/api/assistant/status` and `POST /api/assistant/turn`); zero provider/assistant log entries (no invocation occurred). Security scan completed with **1 finding** (not clean; review it in the Apps deployment details before relying on the scan). Authenticated HTTP API and browser checks were NOT run programmatically — the app gateway requires a browser OAuth session, and no credentials were created; those checks are owner checklist items (see `docs/agent-evaluation-mode.md` and the milestone-2 section above).

## Release-blocker closure: evaluation-budget gate + arm/stop routes (2026-12-24, release `v1.0.0-rc3`, deployment `01f1ff49410e1238b647f628dfee8bbb`)

Deployed with `ASSISTANT_ENABLED='false'` — **no model invoked; no v1.0 tag**. The workspace app compute had been stopped by the platform on 2026-12-22 ("workspace or account status"); starting it again produced this SNAPSHOT deployment of the then-current source, and the app's own startup RELEASE-identity log line verifies it is running `v1.0.0-rc3` / `3a11dae3433def227e00df7982850a513b34210b` (the pushed commit). Rollback anchors preserved: `01f1fe0316971d5f815a73e5281728a5` (v1.0.0-rc2) and `01f1fdf04bb216c1b0180410c1417916` (v1.0.0-rc1).

Changes (source commit `3a11dae3433def227e00df7982850a513b34210b`):

1. **Evaluation budget made unambiguous** — 40 TOTAL provider requests for the ENTIRE evaluation including retries, across ALL conversations and users; the configurable cap can only be LOWERED (`EVAL_TOTAL_REQUESTS_LIMIT = 40`); the ambiguous 500-request ceiling was removed everywhere (code, `app.yaml` comments, docs).
2. **Armed-state gate** — every new process starts DISARMED: a restart or redeploy never silently grants another allowance. The owner explicitly arms via the allow-list-only authenticated `POST /api/assistant/eval/arm` (body `requests` 1..40, default = the configured cap; 401 unauthenticated / 403 non-allow-listed / 503 when evaluation mode is off) and stops via `POST /api/assistant/eval/stop`. Resuming after a restart = re-arm with the REMAINING budget, reconciled from the `ASSISTANT eval usage` log lines. Reservation remains one atomic locked increment taken BEFORE the provider is invoked; exhausted or unarmed state blocks all further provider calls. `GET /api/assistant/status` (while enabled) reports the exact evaluation object (`armed`, `budget`, `requests_used`, `remaining`, limits).
3. **Docs** — `docs/agent-evaluation-mode.md`: exact budget behavior (counter location, concurrent reservation, restart/redeploy, exhaustion, owner stop, resume procedure); the character-vs-token distinction (input bounded in CHARACTERS — ≤1,000 per message, ≤24,000 context, ≤8,000 per tool result; output tokens enforced exactly via `max_tokens` 512, clamp 32..2048; conservative input estimate ≈≤8,000 prompt tokens/request); and a documented smoke-test subset with a NOT RUN policy if 40 requests cannot complete all 20 suite cases — the cap is never raised automatically and a partial run is never reported as a suite pass.

**Security-finding disposition (identical on the rc2 and rc3 deployments):** the single Semgrep WARNING `databricks.auth.hardcoded-secret-assignment` (`server/assistant.py`, line 99 at rc2 / line 103 at rc3) is a **false positive with evidence**: the flagged line assigns the environment-variable NAME constant `ENV_MAX_OUTPUT_TOKENS = "ASSISTANT_MAX_OUTPUT_TOKENS"`, used solely as an `os.environ` lookup key — no secret value exists on the line and no user-controlled input reaches it. It was NOT renamed merely to evade the scanner pattern; the owner may dismiss the finding in the Apps UI or rename the constant at their discretion.

**Verification (layers reported separately):** (1) fixture tests **52/52** assistant (rewritten eval-cap test plus new arm/stop guards, atomic concurrent reservation, and process-restart-disarm tests) + **16/16** modality + **12/12** alias regressions; (2) app-level ASGI checks (the OAuth gateway excluded by construction): all new routes exist and fail closed — 401 without trusted identity, 503 with identity while the assistant/evaluation is disabled, status 200 honest-disabled; (3) deployment verification: startup RELEASE identity matches `release.json` and the pushed commit; startup self-test under the app identity passes (connector, managed-identity DBSQL `jaipur_dialysis_total=13`, free-text physiotherapy 1205, c-section 445, MRI 945, cesarean-equivalence, evidence ordering, distance + coordinate exclusions, contacts); unauthenticated requests gate as designed (page 302 to OAuth, every `/api/*` route 401 — including both new eval routes); zero assistant/provider log lines (no invocation); security scan completed with 1 finding (dispositioned above). Milestone-2 real-DB adapter checks (15/15) are unchanged — no engine/SQL code changed in this pass. Authenticated HTTP API and browser checks were NOT run programmatically (the gateway requires a browser OAuth session; no credentials were created) and remain owner checklist items (see `docs/agent-evaluation-mode.md` §4).

## Voice milestone: browser conversational voice agent (2026-12-24, release `v1.0.0-rc4`, deployment `01f1ff79229410acbbcd9eeb2e0a8ded`)

Deployed with `ASSISTANT_ENABLED='false'` — **no model invoked; no v1.0 tag; no new charges; no permission changes**. Rollback anchors preserved: `01f1ff49410e1238b647f628dfee8bbb` (v1.0.0-rc3), `01f1fe0316971d5f815a73e5281728a5` (v1.0.0-rc2), `01f1fdf04bb216c1b0180410c1417916` (v1.0.0-rc1). Source = pushed commits `524767a2d6431fa0e138bc04ead26e953b599838` (code/tests/docs) and `36d50058aa8efe69a6253dd22331f8cfac854e12` (release manifest); remote main verified at `36d5005` via `git ls-remote`. Verified on the deployment: the startup RELEASE-identity log line reports `v1.0.0-rc4` / `524767a…` (matches `release.json` and the pushed commit); the startup self-test under the app's managed identity passes (connector, managed-identity DBSQL `jaipur_dialysis_total=13`, free-text physiotherapy 1205, c-section 445, MRI 945, cesarean-equivalence, evidence ordering, distance + coordinate exclusions, contacts); zero assistant/provider log lines (no invocation); security scan completed with 1 finding (the same dispositioned false positive as rc2/rc3); the voice build artifacts are confirmed in the deployment (`voice-core.js`, `voice.js`, `voice-tests.js`, `selftest-voice.html`, `docs/voice-agent.md`). Authenticated HTTP API and browser checks were NOT run programmatically — owner checklist items.

This is a **turn-based conversational voice layer** over the existing grounded text assistant — not speech-to-text form filling and not a scripted search. The user speaks naturally; recognized text goes to the SAME assistant turn route with the same identity binding, conversation store, references/clarifications/corrections behavior, request budget, and evaluation gate as typed input; the spoken reply is a **server-owned summary** of the grounded reply. English only (Hindi is a separate later milestone); no telephony; the app records, stores, and logs NO audio — only recognized text is sent, exactly like a typed message.

1. **Server-owned spoken summaries (`reply.speech`)** — derived ONLY from the same server-authored reply fields the UI renders (reply text, card names, first issues, first two notes, footer; `SPEECH_CAP = 1000`). Quotations, URLs, and phone numbers are NEVER spoken — exact quotations and clickable sources stay on screen, and the spoken reply says so. Provider prose has no channel into speech, exactly as it has none into the visible reply. Pinned by `tests/test_voice_speech.py` (11 tests).
2. **Pure voice state machine (`frontend/voice-core.js`)** — states `listening / transcribing / thinking / speaking / stopped / error`; echo suppression (the microphone NEVER listens while the assistant speaks); barge-in (Talk while speaking cancels speech FIRST, then starts the mic — ordering pinned by the simulated test); Stop (silence without a new turn); auto-send on/off (off = recognized text stays in the editable assistant input for review before the normal Ask); honest error states that always point back to typed conversation and search.
3. **Browser wiring (`frontend/voice.js`)** — real Web Speech objects (SpeechRecognition `en-US`; speechSynthesis on-device voices); the voice bar attaches only after the deployment's assistant is confirmed enabled AND configured (app.js `assistant-chat-shown`); unsupported browsers get an honest note with typed conversation unaffected.
4. **One shared typed/voice path (`frontend/app.js`)** — the form handler was refactored into a single `ask(text)` (exported as `assistantAsk`) used by both input modes, so budgets, identity, and grounding are identical by construction.

**Cost coverage verdict: UNVERIFIED — live inference stays disabled** (full analysis and exact owner checklist in `docs/voice-agent.md` §2): FM API endpoints exist and are pay-per-token; this workspace already meters `PREMIUM_SERVERLESS_REAL_TIME_INFERENCE` TOKEN-billed DBUs on active days (74.3 DBU on 2026-12-24; 110.6 on 2026-12-22; 562.3 on 2026-11-22) — which is NOT proof the account pays cash, but coverage is not visible from workspace-level access; the account budget endpoints return 404 for a workspace-level caller, so whether overage is blocked or billable cannot be verified from here; and the app's service principal has no serving-endpoint resource (fail-closed — it cannot invoke any model even with the flag on). The exact proposed grant (one endpoint, `CAN_QUERY`, via apps update `resources`) is documented but NOT applied — it needs explicit owner approval. The browser audio layer adds no project charge (Chromium processes microphone audio in the vendor's network speech service — stated on screen; speechSynthesis uses on-device voices).

**Tests run (controlled, zero model calls, zero audio):** `test_voice_speech.py` **11/11** (speech for every reply kind; spoken names == visible card names; quotes/URLs/phones never spoken; mid-conversation correction updates speech and drops stale records; eval-budget exhaustion speaks the honest server text), `test_assistant_tools.py` **52/52** regression, `test_modality_evidence.py` **16/16**, `test_alias_engine.py` **12/12** — all re-run from the exact repo copy that was committed and deployed. **NOT RUN (explicit release gates):** the browser simulated-speech self-test page `/selftest-voice.html` (11 checks — the authoring compute has no browser/JS runtime; the owner runs it as step 1 of the 5-minute acceptance script in `docs/voice-agent.md` §5), live-model evaluation (unchanged: blocked on coverage), and the real-microphone conversation test.

## Known limitations

- The evidence ordering is a documented, deterministic shortlist policy — not a clinically validated ranking; mention counts and confidence scores are never used.
- Recorded coordinates and contacts are copied from source data, never independently verified; distances are straight-line, not travel time.
- AI dialysis interpretation: `equipment_only` does not establish service delivery; `extraction_needs_review` rows withhold the interpretation and show the dataset quotations instead.
- Retrieved website evidence carries a retrieval date, not a service-verification date; attribution-review flags and unresolved-issue notes pass through verbatim and are never silently resolved.
- No live appointment or capacity information exists anywhere in the pipeline; the app never claims availability — it says so explicitly wherever the topic arises.
- Enrichment attaches only to dialysis-family queries; all other services carry explicit nulls with a stated limitation.
- Text assistant (milestone 2, deployed disabled): NO model-authored text reaches the user (clarifications are structured codes rendered into server-owned templates), but controlled-provider tests prove only orchestration determinism for scripted outputs — never real-model reliability; live-model evaluation and browser acceptance remain outstanding release gates. The turn deadline stops new work but does not cancel in-flight statements; conversation state is in-memory in a single worker (cleared on restart with an explicit expired-conversation reply, isolated per conversation, never logged).
- Voice (milestone 3, deployed disabled): speech recognition and synthesis are browser-provided only — Chromium processes microphone audio in the vendor's network speech service (the app retains no audio), `en-US` only (Hindi is a later milestone), turn-based rather than full-duplex (barge-in stops the speech first). The simulated-speech self-tests were not executed by the author (no JS runtime on the authoring compute) — real-device behavior is the owner's acceptance script; the spoken summary deliberately omits quotations, URLs, and phone numbers, which remain on screen.
