# Release record — v1.0.0-rc1

Deployment: `01f1fdf04bb216c1b0180410c1417916` (SNAPSHOT, SUCCEEDED, 2026-12-22T10:13Z). Browser acceptance of this release candidate is performed separately by the author and is **not yet recorded**; no `v1.0` tag exists.

## 1. The two commits and what each covers

- **`b29216b`** (`b29216b1b789566c428382b5f704cfd59bab4295`) — the **application code checkpoint**: `app.py`, `server/facilities.py`, `frontend/{index.html, app.js, styles.css}`, `tests/test_modality_evidence.py` (new), `notebooks/00_profile_sources.py` (recovered), `README.md`, `notebooks/README.md`, `docs/agent-phase-design.md`. It contains no release manifest.
- **`27d4d02`** (`27d4d021b780597d1995a86bb626f31543ba5d57`) — **adds `release.json` only** (5 lines of metadata: release label, source commit, UTC timestamp). No application code changes.
- The manifest's `source_commit` field points to `b29216b`: the **running application code corresponds to `b29216b`**, and the manifest itself was added in the immediately following commit. This is the documented mechanism in the README's *Release identity* section (a release's `source_commit` points to a pushed commit; the manifest may be added in the next commit).

## 2. What the release identifier covers

- **Covers**: the application runtime (`app.py`, `app.yaml` unchanged, `server/`, `frontend/`), `release.json` itself, and the repo-visible supporting content (tests, docs, notebooks) at those two commits.
- **Equality evidence**: at deploy time every changed workspace file was verified md5-identical to the repo at `27d4d02` (`app.py`, `server/facilities.py`, `frontend/{index.html, app.js, styles.css}`, `tests/test_modality_evidence.py`, `release.json`); `app.yaml`, `server/sql.py`, `server/config.py`, and the remaining frontend assets were unchanged since the previously verified commit. The startup log line confirms the loaded manifest (`v1.0.0-rc1` / `b29216b…` / `2026-12-22T10:12:04Z`).
- **What is not claimed**: the deployed snapshot directory is not readable from the user session, so the linkage rests on the manifest plus the verified workspace↔repo equality — not on a byte-diff of the deployed copy itself.

## 3. The SQL change, stated accurately

The safety property is **parameter binding plus controlled SQL structure**:

1. Every user-controlled value — query-phrase variants, city, PIN, coordinates, radius — travels **only as bound named SQL parameters** (`:p0…`, `:city`, `:olat`, …). Query-derived text never appears in SQL text.
2. SQL text is assembled exclusively from **module constants and server-validated integers** (page, page size, limits).

The build scanner flagged five f-string SQL constructions in `server/facilities.py`; the refactor replaced them with plain **concatenation of those same constants and validated integers**. Replacing f-strings with concatenation **alone does not provide any safety property** — concatenating untrusted input is exactly as injectable as f-string interpolation. The guarantee is that nothing untrusted is ever interpolated into SQL text; the refactor removed the flagged pattern, and two tests pin the actual property:

- `test_matches_cte_binds_every_variant_as_named_parameter` — every variant is a bound parameter (`:p{i}`), and the variant text never appears in the SQL string;
- `test_matches_cte_treats_hostile_phrases_as_bound_data_only` — a hostile phrase (`dialysis'; DROP TABLE facilities; --`) is bound as data and never reaches the SQL text.

## 4. Security-scan status (caveat retained — not a clean scan)

- **Previous deployment** `01f1fdebae9c1a599611e724aedf72ab`: 5 ERROR-severity semgrep findings (`databricks.sql-injection.fstring-select` / `fstring-where`) — addressed by the `b29216b` refactor.
- **This deployment** `01f1fdf04bb216c1b0180410c1417916`: the scan **"completed with 1 scanner error; results may be incomplete"**, and the deployment findings API returned no findings. Because the scanner errored, this deployment must **not** be reported as a clean security scan. Accurate statement: *no findings were returned for this deployment, but the scanner reported an error, so completeness is not guaranteed.*
