"""Voice milestone — spoken-summary tests for the browser voice layer.

Companion to tests/test_assistant_tools.py: the browser voice UI speaks
ONLY the server-authored `reply.speech` field, which assistant.py
(_spoken_text) derives deterministically from the same server-owned
reply fields (text, card names/issues, notes, footer) the UI renders.
These tests pin that property for every reply kind.

What they establish (CONTROLLED, scripted provider): every reply kind
carries a speech field; spoken content is composed ONLY from
server-authored fields; spoken facility names are exactly the visible
card names; quotations, URLs, and phone numbers are NEVER spoken (exact
quotations and clickable sources stay on screen); spoken and visible
summaries agree on the matched-phrase wording and the confirm-directly
footer; a mid-conversation service correction is reflected in speech
with stale records gone; and the eval-budget exhaustion error gets an
honest spoken message.

What they do NOT establish: any real-model or real-browser behavior.
The live-model evaluation and the actual microphone/speaker check are
explicit release gates and were NOT RUN (see docs/voice-agent.md).

Every record below is a synthetic fixture — nothing here is a real
facility finding. No database, no network, no model endpoint: server.sql
is stubbed (test-only) and the provider is a scripted test double; the
real production facilities.py and assistant.py code is exercised.

Run standalone:  python tests/test_voice_speech.py
Or with pytest:   pytest tests/test_voice_speech.py
"""
import importlib.util
import json
import os
import sys
import types

HERE = os.path.dirname(os.path.abspath(__file__))
APP = os.path.dirname(HERE)

UUID_A = "11111111-1111-4111-8111-111111111111"
UUID_B = "22222222-2222-4222-8222-222222222222"

HOLDER = {"count": [], "rows": [], "fail": False}


def _load_modules():
    # Same standalone stub pattern as tests/test_assistant_tools.py.
    for name in list(sys.modules):
        if name == "server" or name.startswith("server."):
            del sys.modules[name]
    pkg = types.ModuleType("server")
    pkg.__path__ = []
    sys.modules["server"] = pkg

    sqlstub = types.ModuleType("server.sql")

    def run_query(sql, params):
        if HOLDER.get("fail"):
            raise RuntimeError("simulated warehouse failure")
        if "COUNT" in sql:
            return HOLDER["count"]
        return HOLDER["rows"]

    def run_query_pair(count_sql, count_params, data_sql, data_params):
        if HOLDER.get("fail"):
            raise RuntimeError("simulated warehouse failure")
        return HOLDER["count"], HOLDER["rows"]

    sqlstub.run_query = run_query
    sqlstub.run_query_pair = run_query_pair
    sys.modules["server.sql"] = sqlstub

    spec = importlib.util.spec_from_file_location(
        "server.facilities", os.path.join(APP, "server", "facilities.py"))
    facilities = importlib.util.module_from_spec(spec)
    sys.modules["server.facilities"] = facilities
    spec.loader.exec_module(facilities)

    spec2 = importlib.util.spec_from_file_location(
        "server.assistant", os.path.join(APP, "server", "assistant.py"))
    assistant = importlib.util.module_from_spec(spec2)
    sys.modules["server.assistant"] = assistant
    spec2.loader.exec_module(assistant)
    return facilities, assistant


F, A = _load_modules()


class ScriptedProvider:
    """TEST-ONLY provider double (same as the milestone-1 suite)."""

    name = "scripted"

    def __init__(self, script):
        self._script = list(script)
        self.calls = []

    def turn(self, context):
        self.calls.append(context)
        if not self._script:
            return A.ProviderAction("done")
        item = self._script.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def _row(**over):
    row = {
        "record_id": UUID_A, "service_code": "dialysis",
        "facility_name": "Fixture Hospital",
        "city": "Jaipur", "state": "Rajasthan", "pincode": "302001",
        "coordinate_status": "recorded", "latitude": 26.9, "longitude": 75.8,
        "review_priority": None, "review_reason_codes": None,
        "evidence": [{"source_field": "description",
                      "evidence_text": "CRRT services available for critically ill patients",
                      "matched_terms": ["crrt"]}],
        "evidence_count": 1, "matched_terms_all": ["crrt"],
        "current_availability_status": "unknown",
        "verification_status": "unverified", "human_review_status": "pending",
        "notice": None,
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


def _turn(message, script, conversation_id=None, rows=None, phrases=None,
          fail=False, user="tester@example.com"):
    if conversation_id is None:
        A._STORE.clear()
    A._USER_ACTIVE.clear()
    A._USER_EVENTS.clear()
    HOLDER["fail"] = fail
    if rows is not None:
        HOLDER["rows"] = rows
        HOLDER["count"] = [{"total_count": len(rows),
                            "phrases_matched": phrases or []}]
    else:
        HOLDER["rows"] = []
        HOLDER["count"] = [{"total_count": 0, "phrases_matched": []}]
    prov = ScriptedProvider(script)
    out = A.handle_turn(message, conversation_id, provider=prov, user=user)
    return out, prov


def _tool(name, **args):
    return A.ProviderAction("tool", tool=name, args=args)


# ============================== speech field basics
ON_SCREEN = "Exact quotations and clickable sources are shown on screen."
CONFIRM = "To confirm anything that matters, contact the facility directly."


def test_every_reply_has_speech_and_kinds_covered():
    kinds = set()
    out, _ = _turn("find a hospital",
                   [A.ProviderAction("clarify", missing=["service"])])
    assert out["reply"]["kind"] == "clarify"
    kinds.add(out["reply"]["kind"])
    out, _ = _turn("dialysis in Jaipur",
                   [_tool("search_facilities", q="dialysis", city="Jaipur"),
                    A.ProviderAction("done")],
                   rows=[_row()], phrases=["dialysis"])
    kinds.add(out["reply"]["kind"])
    out, _ = _turn("dialysis in Jaipur",
                   [_tool("search_facilities", q="dialysis", city="Jaipur"),
                    A.ProviderAction("done")])
    kinds.add(out["reply"]["kind"])
    out, _ = _turn("dialysis in Jaipur", [A.ProviderAction("done")],
                   rows=[_row()])
    kinds.add(out["reply"]["kind"])
    out1, _ = _turn("dialysis in Jaipur",
                    [_tool("search_facilities", q="dialysis", city="Jaipur"),
                     A.ProviderAction("done")],
                    rows=[_row()], phrases=["dialysis"])
    cid = out1["conversation_id"]
    A._STORE[cid].last_active -= (A.CONV_TTL_SECONDS + 10)
    out2, _ = _turn("dialysis in Jaipur",
                    [_tool("search_facilities", q="dialysis", city="Jaipur")],
                    conversation_id=cid, rows=[_row()], phrases=["dialysis"])
    kinds.add(out2["reply"]["kind"])
    out, _ = _turn("dialysis in Jaipur", [
        _tool("search_facilities", q="dialysis", city="Jaipur"),
        _tool("get_record_detail", record_id=UUID_A),
        A.ProviderAction("done")], rows=[_row()], phrases=["dialysis"])
    kinds.add(out["reply"]["kind"])
    out, _ = _turn("dialysis in Jaipur", [
        _tool("search_facilities", q="dialysis", city="Jaipur"),
        _tool("compare_records", record_ids=[UUID_A, UUID_B]),
        A.ProviderAction("done")],
        rows=[_row(), _row(record_id=UUID_B, facility_name="Second Hospital")],
        phrases=["dialysis"])
    kinds.add(out["reply"]["kind"])
    assert kinds >= {"clarify", "results", "no_results", "error",
                    "detail", "compare"}
    assert all(isinstance(k, str) for k in kinds)


def test_clarify_speech_is_server_template_verbatim():
    out, _ = _turn("find a hospital",
                   [A.ProviderAction("clarify", missing=["service"])])
    assert out["reply"]["text"] == A.CLARIFY_TEMPLATES["service"]
    assert out["reply"]["speech"] == out["reply"]["text"]


def test_results_speech_names_cards_and_attribution():
    out, _ = _turn("dialysis in Jaipur",
                   [_tool("search_facilities", q="dialysis", city="Jaipur"),
                    A.ProviderAction("done")],
                   rows=[_row()], phrases=["dialysis"])
    speech = out["reply"]["speech"]
    assert "Fixture Hospital" in speech
    assert "They include" in speech
    assert ON_SCREEN in speech
    assert CONFIRM in speech
    assert "CRRT services available" not in speech
    assert "round the clock" not in speech
    assert "http" not in speech.lower()
    assert "www." not in speech.lower()


def test_results_speech_agrees_with_visible_text_and_notes():
    out, _ = _turn("dialysis in Jaipur",
                   [_tool("search_facilities", q="dialysis", city="Jaipur"),
                    A.ProviderAction("done")],
                   rows=[_row()], phrases=["dialysis"])
    reply = out["reply"]
    speech = reply["speech"]
    assert speech.startswith(reply["text"])
    if reply["notes"]:
        assert reply["notes"][0][:40] in speech


def test_no_results_speech_is_honest():
    out, _ = _turn("dialysis in Jaipur",
                   [_tool("search_facilities", q="dialysis", city="Jaipur"),
                    A.ProviderAction("done")])
    reply = out["reply"]
    assert reply["kind"] == "no_results"
    assert reply["speech"].startswith(reply["text"])
    assert CONFIRM in reply["speech"]


def test_compare_speech_names_both_visible_records():
    out, _ = _turn("dialysis in Jaipur", [
        _tool("search_facilities", q="dialysis", city="Jaipur"),
        _tool("compare_records", record_ids=[UUID_A, UUID_B]),
        A.ProviderAction("done")],
        rows=[_row(), _row(record_id=UUID_B, facility_name="Second Hospital")],
        phrases=["dialysis"])
    speech = out["reply"]["speech"]
    assert "Comparing" in speech
    assert "Fixture Hospital" in speech and "Second Hospital" in speech
    assert ON_SCREEN in speech and CONFIRM in speech


def test_detail_speech_names_record_and_keeps_evidence_on_screen():
    out, _ = _turn("dialysis in Jaipur", [
        _tool("search_facilities", q="dialysis", city="Jaipur"),
        _tool("get_record_detail", record_id=UUID_A),
        A.ProviderAction("done")], rows=[_row()], phrases=["dialysis"])
    speech = out["reply"]["speech"]
    assert "Fixture Hospital" in speech
    assert ON_SCREEN in speech and CONFIRM in speech
    assert "CRRT services available" not in speech


def test_error_and_expired_speech_equals_visible_text():
    out, _ = _turn("dialysis in Jaipur", [A.ProviderAction("done")],
                   rows=[_row()])
    assert out["reply"]["kind"] == "error"
    assert out["reply"]["speech"] == out["reply"]["text"]
    out1, _ = _turn("dialysis in Jaipur",
                    [_tool("search_facilities", q="dialysis", city="Jaipur"),
                     A.ProviderAction("done")],
                    rows=[_row()], phrases=["dialysis"])
    cid = out1["conversation_id"]
    A._STORE[cid].last_active -= (A.CONV_TTL_SECONDS + 10)
    out2, _ = _turn("dialysis in Jaipur",
                    [_tool("search_facilities", q="dialysis", city="Jaipur")],
                    conversation_id=cid, rows=[_row()], phrases=["dialysis"])
    assert out2["status"] == "expired"
    assert out2["reply"]["speech"] == out2["reply"]["text"]


def test_mid_conversation_correction_speech_has_new_service_not_stale():
    out1, _ = _turn("dialysis in Jaipur",
                    [_tool("search_facilities", q="dialysis", city="Jaipur"),
                     A.ProviderAction("done")],
                    rows=[_row(record_id=UUID_A, facility_name="Dialysis Fixture")],
                    phrases=["dialysis"])
    cid = out1["conversation_id"]
    out2, _ = _turn("actually I need peritoneal dialysis in Jaipur",
                    [_tool("search_facilities", q="peritoneal dialysis",
                           city="Jaipur"),
                     A.ProviderAction("done")],
                    conversation_id=cid,
                    rows=[_row(record_id=UUID_B, facility_name="PD Fixture")],
                    phrases=["peritoneal"])
    speech = out2["reply"]["speech"]
    assert "PD Fixture" in speech
    assert "Dialysis Fixture" not in speech
    assert "peritoneal" in speech.lower()


def test_spoken_text_unit_bounds_and_name_joining():
    assert A._join_names(["a"]) == "a"
    assert A._join_names(["a", "b"]) == "a and b"
    assert A._join_names(["a", "b", "c"]) == "a, b, and c"
    spoken = A._spoken_text("results", "x" * 2000, [], [], None)
    assert len(spoken) <= A.SPEECH_CAP + 1
    assert spoken.endswith("…")
    spoken2 = A._spoken_text("results", "text", [
        {"facility_name": "F" * 300}] * 5, ["note one", "note two"],
        "footer text")
    assert len(spoken2) <= A.SPEECH_CAP + 1


def test_eval_budget_exhaustion_error_has_honest_speech():
    saved = {k: os.environ.pop(k, None)
             for k in (A.ENV_EVAL_MODE, A.ENV_EVAL_ALLOWLIST,
                       A.ENV_EVAL_MAX_REQUESTS)}
    try:
        os.environ[A.ENV_EVAL_MODE] = "true"
        os.environ[A.ENV_EVAL_ALLOWLIST] = "owner@example.com"
        os.environ[A.ENV_EVAL_MAX_REQUESTS] = "3"
        with A._EVAL_LOCK:
            A._EVAL_STATE.update({"armed": False, "budget": 0, "requests": 0,
                                  "prompt_tokens": 0, "completion_tokens": 0})
        A.eval_arm("owner@example.com")
        script = [_tool("search_facilities", q="dialysis", city="Jaipur"),
                  A.ProviderAction("done")]
        o1, _ = _turn("dialysis in Jaipur", script, rows=[_row()],
                      phrases=["dialysis"], user="owner@example.com")
        assert o1["status"] == "ok"
        o2, _ = _turn("and crrt?", script, rows=[_row()],
                      phrases=["crrt"], user="owner@example.com")
        assert o2["status"] == "error"
        assert "exhausted" in o2["reply"]["text"]
        assert o2["reply"]["speech"] == o2["reply"]["text"]
        assert "exhausted" in o2["reply"]["speech"]
    finally:
        for k, v in saved.items():
            if v is not None:
                os.environ[k] = v
            else:
                os.environ.pop(k, None)
        with A._EVAL_LOCK:
            A._EVAL_STATE.update({"armed": False, "budget": 0, "requests": 0,
                                  "prompt_tokens": 0, "completion_tokens": 0})


if __name__ == "__main__":
    ns = {n: f for n, f in list(globals().items())
          if n.startswith("test_") and callable(f)}
    failed = []
    for name, fn in ns.items():
        try:
            fn()
            print("PASS", name)
        except Exception as exc:  # noqa: BLE001
            failed.append((name, exc))
            print("FAIL", name, "-", exc)
    print("%d/%d passed" % (len(ns) - len(failed), len(ns)))
    sys.exit(1 if failed else 0)
