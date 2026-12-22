"""Modality-evidence path tests (beyond variant expansion).

Complements tests/test_alias_engine.py. Verifies the query interpretation ->
matching -> evidence-shaping path for CRRT, peritoneal dialysis,
hemodialysis, pediatric CRRT, emergency dialysis, and generic dialysis:

* the interpreted phrase is the normalized query, and the dialysis service
  family (whose records may carry AI enrichment) attaches ONLY for true
  modality/family phrasings — never for "emergency dialysis" or
  "kidney dialysis", which are plain literal text searches;
* the SQL match construction binds every variant as a named parameter — no
  query-derived literal ever appears in the SQL text;
* matched SQL evidence supports the REQUESTED modality (the phrase set that
  can match is exactly the modality's variant set, so a generic dialysis
  text element cannot be returned as evidence for a CRRT query);
* record-level AI enrichment is a separate, labeled object — a generic
  dialysis mention never validates the requested modality, and enrichment
  describing other modalities is shown as-is, separately;
* negation, planned/historical context, patient scope, temporal context,
  and attribution concerns survive shaping verbatim;
* AI content awaiting review is never exposed.

Every record below is a synthetic fixture — nothing here is a real facility
finding. No database required: server.sql is stubbed, but the real production
facilities.py matching/shaping code is exercised.

Run standalone:  python tests/test_modality_evidence.py
Or with pytest:   pytest tests/test_modality_evidence.py
"""
import importlib.util
import os
import sys
import types

HERE = os.path.dirname(os.path.abspath(__file__))
APP = os.path.dirname(HERE)

MODALITY_QUERIES = ["crrt", "peritoneal dialysis", "hemodialysis",
                    "pediatric crrt", "dialysis"]
PLAIN_TEXT_QUERIES = ["emergency dialysis", "kidney dialysis"]

# Holder wired into the stubbed server.sql so each test controls the rows
# the "database" returns, exactly as the real connector would deliver them.
HOLDER = {"count": [], "rows": []}


def _load_facilities():
    pkg = types.ModuleType("server")
    pkg.__path__ = []
    sys.modules.setdefault("server", pkg)
    sqlstub = types.ModuleType("server.sql")

    def run_query(sql, params):
        if "COUNT" in sql:
            return HOLDER["count"]
        return HOLDER["rows"]

    def run_query_pair(count_sql, count_params, data_sql, data_params):
        return HOLDER["count"], HOLDER["rows"]

    sqlstub.run_query = run_query
    sqlstub.run_query_pair = run_query_pair
    sys.modules["server.sql"] = sqlstub
    spec = importlib.util.spec_from_file_location(
        "server.facilities", os.path.join(APP, "server", "facilities.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


F = _load_facilities()


def _v(query):
    return F._expand_variants(F._norm_text(query))


def _resp(q, phrases, rows):
    HOLDER["count"] = [{"total_count": len(rows), "phrases_matched": phrases}]
    HOLDER["rows"] = rows
    return F.search_facilities_text(q, page=1, page_size=5)


def _row(**over):
    """Synthetic fixture row shaped exactly like the dialysis join's output
    (see the _SELECT column aliases in facilities.py). NOT a real facility."""
    row = {
        "record_id": 1, "service_code": "dialysis", "facility_name": "Fixture Hospital",
        "city": "Jaipur", "state": "Rajasthan", "pincode": "302001",
        "coordinate_status": "recorded", "latitude": 26.9, "longitude": 75.8,
        "review_priority": None, "review_reason_codes": None,
        "evidence": [{"source_field": "description",
                      "evidence_text": "CRRT services available for critically ill patients",
                      "matched_terms": ["crrt"]}],
        "evidence_count": 1, "matched_terms_all": ["crrt"],
        "current_availability_status": "unknown", "verification_status": "unverified",
        "human_review_status": "pending", "notice": None,
        "ai_enrichment_status": "validated_extraction",
        "ai_assertion": "explicit_service_claim",
        "ai_patient_scope": "unspecified",
        "ai_treatment_types_for_display": ["CRRT"],
        "ai_has_generic_dialysis_mention": False,
        "ai_facility_attribution": "single_facility",
        "ai_possible_mixed_facility_record": False,
        "ai_evidence_quotations": ["The hospital provides CRRT round the clock"],
        "ai_validator_version": "v-test", "ai_enrichment_note": None,
        "pilot_record_id": None,
    }
    row.update(over)
    return row


# ------------------------------------------------------- query interpretation
def test_interpreted_phrase_is_normalized_query():
    for q, expect in [("CRRT", "crrt"), ("Peritoneal Dialysis", "peritoneal dialysis"),
                      ("HEMODIALYSIS", "hemodialysis"),
                      ("Emergency Dialysis", "emergency dialysis")]:
        resp = _resp(q, [expect], [])
        assert resp["query"]["interpreted"] == expect, (q, resp["query"]["interpreted"])


def test_dialysis_family_gating_matrix():
    """AI-enrichment-bearing service family attaches only for true modality
    phrasings; emergency/kidney dialysis are plain text search."""
    for q in MODALITY_QUERIES:
        resp = _resp(q, [], [])
        assert resp["query"]["service_family"] == "dialysis", q
        assert not any("does not map to the dialysis service family" in s
                       for s in resp["query"]["limitations"]), q
    for q in PLAIN_TEXT_QUERIES + ["mri"]:
        resp = _resp(q, [], [])
        assert resp["query"]["service_family"] is None, q
        assert any("does not map to the dialysis service family" in s
                   for s in resp["query"]["limitations"]), q


def test_plain_text_phrases_never_broaden_to_modality_or_generic_dialysis():
    for q in PLAIN_TEXT_QUERIES:
        vs = _v(q)
        assert vs == [F._norm_text(q)], (q, vs)  # plain literal — no expansion
        assert "dialysis" not in vs, q
        for phrase in F.DIALYSIS_MODALITY_PHRASES:
            assert phrase not in vs, (q, phrase)


# ----------------------------------------------------------- SQL construction
def test_matches_cte_binds_every_variant_as_named_parameter():
    for q in MODALITY_QUERIES + PLAIN_TEXT_QUERIES:
        variants = _v(q)
        sql, params = F._matches_cte(variants)
        assert list(params.values()) == variants, q
        assert sql.count("UNION ALL") == len(variants) - 1, q
        for i in range(len(variants)):
            assert (":p%d" % i) in sql, (q, i)
            # The phrase value itself never appears as a literal in SQL text.
            assert variants[i] not in sql, (q, variants[i])
        assert F.SEARCH_DOCS in sql


def test_matches_cte_treats_hostile_phrases_as_bound_data_only():
    hostile = "dialysis'; DROP TABLE facilities; --"
    variants = [hostile]
    sql, params = F._matches_cte(variants)
    assert params == {"p0": hostile}
    assert hostile not in sql
    assert "DROP TABLE" not in sql


# ------------------------------------------------- evidence supports modality
def test_response_evidence_supports_requested_modality():
    """For a CRRT query, only CRRT variants can match, so the matched phrases,
    aliases, and per-item matched_terms all belong to the CRRT variant set —
    a generic dialysis text element cannot be returned as CRRT evidence."""
    variants = set(_v("crrt"))
    resp = _resp("crrt", ["crrt", "crrts"], [_row()])
    assert resp["query"]["aliases_used"] == ["crrts"]
    for r in resp["results"]:
        for item in r["sql_evidence"]["items"]:
            assert set(item["matched_terms"]) & variants, item
            assert item["evidence_text"] == "CRRT services available for critically ill patients"


def test_sql_evidence_items_preserved_verbatim():
    r = F._shape_row(_row())
    assert r["sql_evidence"]["items"] == [{
        "source_field": "description",
        "evidence_text": "CRRT services available for critically ill patients",
        "matched_terms": ["crrt"],
    }]
    assert r["sql_evidence"]["count"] == 1
    assert r["sql_evidence"]["matched_terms"] == ["crrt"]


# ----------------------------------------------- AI enrichment is separate
def test_ai_enrichment_separate_and_labeled():
    r = F._shape_row(_row())
    ai = r["ai_interpretation"]
    assert ai is not None
    # Separate object from the SQL evidence, with its own labeling note.
    assert "sql_evidence" in r and "ai_interpretation" in r
    assert ai["note"] and "validated" in ai["note"].lower()
    assert ai["validator_version"] == "v-test"
    assert ai["is_crrt"] is True
    assert ai["treatment_types"] == ["CRRT"]
    # Record-level AI quotation repackaged verbatim, never invented.
    assert ai["evidence_quotations"] == [
        {"source_field": None, "exact_quote": "The hospital provides CRRT round the clock"}]


def test_generic_dialysis_mention_does_not_validate_modality():
    """A record whose AI interpretation describes OTHER modalities (and only a
    generic dialysis mention) is shaped as-is: the SQL evidence still matched
    CRRT, while the AI interpretation separately reports hemodialysis. The
    generic dialysis flag is exposed as a flag — never as modality validation."""
    r = F._shape_row(_row(
        ai_treatment_types_for_display=["hemodialysis"],
        ai_has_generic_dialysis_mention=True,
        ai_assertion="procedure_list_claim"))
    ai = r["ai_interpretation"]
    assert ai["treatment_types"] == ["hemodialysis"]
    assert ai["is_crrt"] is False
    assert ai["has_generic_dialysis_mention"] is True
    assert ai["assertion_class"] == "procedure_list_claim"
    # The SQL evidence is untouched by the AI interpretation's modality mix.
    assert r["sql_evidence"]["items"][0]["matched_terms"] == ["crrt"]


def test_needs_review_ai_content_never_exposed():
    r = F._shape_row(_row(
        ai_enrichment_status="extraction_needs_review",
        ai_evidence_quotations=["failed extraction content"]))
    assert r["ai_interpretation"] is None
    assert r["ai_interpretation_awaiting_review"] is True
    assert r["awaiting_review_note"]
    assert "failed extraction content" not in str(r)


def test_non_family_response_carries_no_ai_fields():
    """A non-dialysis query selects no AI columns, so its rows are shaped
    without any AI interpretation — the fixture row mirrors that."""
    row = _row()
    for k in list(row):
        if k.startswith("ai_"):
            row[k] = None
    resp = _resp("mri", ["mri"], [row])
    r = resp["results"][0]
    assert r["ai_enrichment_status"] is None
    assert r["ai_interpretation"] is None
    assert r["jaipur_pilot_supplement"] is None


# -------------------------------------- negation / historical / scope / attribution
def test_negation_and_planned_historical_assertions_preserved():
    for assertion in ["negated", "planned_or_historical_only", "not_mentioned"]:
        r = F._shape_row(_row(ai_assertion=assertion))
        ai = r["ai_interpretation"]
        assert ai["assertion"] == assertion
        assert ai["assertion_class"] == assertion
        assert ai["explicit_service_claim"] is False


def test_temporal_note_distinguishes_historical_from_undated():
    hist = F._temporal_note("dated_historical_statement")
    undated = F._temporal_note("undated_statement")
    assert "past" in hist
    assert "historical" in hist
    assert "current availability" in hist
    assert "no date" in undated
    # An undated statement is NEVER described as historical or past.
    assert "historical" not in undated
    assert "past" not in undated
    assert F._temporal_note(None).startswith("Retrieved website evidence")


def test_pilot_issues_and_attribution_pass_through_verbatim():
    issue = ("Unresolved difference in quantities between the website and the "
             "dataset — recorded as an open issue, not a correction")
    r = F._shape_row(_row(
        pilot_record_id=1,
        evidence_label="website_statement",
        retrieved_evidence_quote="Facility runs 20 dialysis beds.",
        retrieved_evidence_url="https://example.org/fixture",
        retrieved_evidence_retrieved_at="2026-11-20",
        retrieved_temporal_context="undated_statement",
        retrieved_unresolved_issues=issue,
        pilot_unattributed_urls=["https://example.org/unattributed"],
        pilot_needs_attribution_review=True))
    p = r["jaipur_pilot_supplement"]
    assert p["retrieved_unresolved_issues"] == issue  # verbatim — drawer AND comparison render this
    assert p["needs_attribution_review"] is True
    assert p["unattributed_source_url_candidates"] == ["https://example.org/unattributed"]
    assert p["retrieved_evidence_quote"] == "Facility runs 20 dialysis beds."
    assert "no date" in p["temporal_note"]  # rendered from the ACTUAL recorded context


def test_patient_scope_preserved():
    ped = F._shape_row(_row(ai_patient_scope="pediatric"))
    assert ped["ai_interpretation"]["patient_scope"] == "pediatric"
    assert ped["ai_interpretation"]["pediatric_scope"] is True
    unspec = F._shape_row(_row(ai_patient_scope="unspecified"))
    assert unspec["ai_interpretation"]["patient_scope"] == "unspecified"
    assert unspec["ai_interpretation"]["pediatric_scope"] is False


def test_mixed_facility_warning_preserved():
    r = F._shape_row(_row(ai_possible_mixed_facility_record=True))
    ai = r["ai_interpretation"]
    assert ai["possible_mixed_facility_record"] is True
    assert ai["mixed_facility_warning"]


if __name__ == "__main__":
    tests = [fn for name, fn in sorted(globals().items())
             if name.startswith("test_") and callable(fn)]
    failed = 0
    for fn in tests:
        try:
            fn()
            print(f"PASS {fn.__name__}")
        except AssertionError as exc:
            failed += 1
            print(f"FAIL {fn.__name__}: {exc}")
    print(f"\n{len(tests) - failed}/{len(tests)} modality-evidence tests passed")
    sys.exit(1 if failed else 0)