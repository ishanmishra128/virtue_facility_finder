"""Safe-shutdown transition tests for the assistant enable/eval gate.

Pins the exact state machine the activation runbook relies on
(docs/voice-agent.md §7), with a CONTROLLED provider (scripted test
double — zero model calls, zero network, zero audio):

1. EVAL MODE ON + ENABLED: only allow-listed users get turns; every
   provider request is counted against the armed budget.
2. Disarm (eval_stop) keeps the allow-list and budget restrictions
   active — turns are refused until re-armed. Arm/stop themselves are
   allow-list-only.
3. THE HAZARD: EVAL MODE OFF + ENABLED — every authenticated workspace
   user gets turns and NO request budget applies at all. This
   combination must never be deployed; the runbook's shutdown keeps
   evaluation mode ON while it disables and verifies the assistant.
4. ENABLED='false': status reports disabled, get_provider() is None,
   and the turn route refuses BEFORE any provider work (fail-closed).
5. The full runbook shutdown ORDER never weakens restrictions before
   the disabled state is verified.

Run standalone:  python tests/test_shutdown_transition.py
Or with pytest:   pytest tests/test_shutdown_transition.py
"""
import importlib.util
import os
import sys
import types

HERE = os.path.dirname(os.path.abspath(__file__))
APP = os.path.dirname(HERE)

OWNER = "owner@example.com"
STRANGER = "stranger@example.com"

EVAL_ENV = {
    "ASSISTANT_ENABLED": "true",
    "ASSISTANT_MODEL_ENDPOINT": "databricks-gpt-oss-20b",
    "ASSISTANT_EVALUATION_MODE": "true",
    "ASSISTANT_EVALUATION_ALLOWLIST": OWNER,
    "ASSISTANT_EVALUATION_MAX_REQUESTS": "40",
}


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
        return []

    def run_query_pair(count_sql, count_params, data_sql, data_params):
        return [{"total_count": 0, "phrases_matched": []}], []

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

_ENV_KEYS = ("ASSISTANT_ENABLED", "ASSISTANT_MODEL_ENDPOINT",
             "ASSISTANT_EVALUATION_MODE", "ASSISTANT_EVALUATION_ALLOWLIST",
             "ASSISTANT_EVALUATION_MAX_REQUESTS")


def _setenv(mapping):
    for k in _ENV_KEYS:
        os.environ.pop(k, None)
    for k, v in mapping.items():
        os.environ[k] = v


def _clearenv():
    for k in _ENV_KEYS:
        os.environ.pop(k, None)


def _reset_runtime():
    A._STORE.clear()
    A._USER_ACTIVE.clear()
    A._USER_EVENTS.clear()
    with A._EVAL_LOCK:
        A._EVAL_STATE.update({"armed": False, "budget": 0, "requests": 0,
                              "prompt_tokens": 0, "completion_tokens": 0})


class ScriptedProvider:
    """TEST-ONLY provider double (same as the milestone suites)."""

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


CLARIFY = lambda: A.ProviderAction("clarify", missing=["service"])


def _turn(message="find a hospital", user=OWNER, script=None):
    prov = ScriptedProvider(script or [CLARIFY()])
    out = A.handle_turn(message, None, provider=prov, user=user)
    return out, prov


# ===================== 1. eval mode on: owner-only, budget-counted

def test_eval_mode_refuses_non_allowlisted_user():
    try:
        _setenv(EVAL_ENV)
        _reset_runtime()
        A.eval_arm(OWNER, 40)
        out, prov = _turn(user=STRANGER)
        assert out["status"] == "error"
        assert "allow-list" in out["reply"]["text"]
        assert prov.calls == []  # provider NEVER invoked for a stranger
    finally:
        _clearenv()


def test_armed_owner_turn_counts_budget():
    try:
        _setenv(EVAL_ENV)
        _reset_runtime()
        A.eval_arm(OWNER, 40)
        out, prov = _turn(user=OWNER)
        assert out["status"] == "ok"
        assert out["reply"]["kind"] == "clarify"
        assert len(prov.calls) == 1
        with A._EVAL_LOCK:
            assert A._EVAL_STATE["requests"] == 1  # counted, retries included
    finally:
        _clearenv()


# ===================== 2. disarm keeps restrictions active

def test_disarm_refuses_turns_but_keeps_restrictions():
    try:
        _setenv(EVAL_ENV)
        _reset_runtime()
        A.eval_arm(OWNER, 40)
        A.eval_stop(OWNER)
        out, prov = _turn(user=OWNER)
        assert out["status"] == "error"
        assert "stopped" in out["reply"]["text"]
        assert prov.calls == []
        # A stranger is still refused by the allow-list, not opened up:
        out2, prov2 = _turn(user=STRANGER)
        assert "allow-list" in out2["reply"]["text"]
        assert prov2.calls == []
    finally:
        _clearenv()


def test_arm_and_stop_are_allowlist_only():
    try:
        _setenv(EVAL_ENV)
        _reset_runtime()
        for action in (lambda: A.eval_arm(STRANGER),
                       lambda: A.eval_arm(None),
                       lambda: A.eval_stop(STRANGER),
                       lambda: A.eval_stop(None)):
            try:
                action()
                raise AssertionError("must refuse non-owner arm/stop")
            except (A.AssistantForbidden, A.AssistantUnauthorized):
                pass
        with A._EVAL_LOCK:
            assert A._EVAL_STATE["armed"] is False  # nothing armed
    finally:
        _clearenv()


def test_arm_rejects_budget_above_40():
    try:
        _setenv(EVAL_ENV)
        _reset_runtime()
        try:
            A.eval_arm(OWNER, 41)
            raise AssertionError("arm must reject >40")
        except ValueError:
            pass
    finally:
        _clearenv()


def test_exhausted_budget_refuses_without_provider_call():
    try:
        _setenv(EVAL_ENV)
        _reset_runtime()
        A.eval_arm(OWNER, 1)
        out1, prov1 = _turn(user=OWNER)
        assert out1["status"] == "ok"
        assert len(prov1.calls) == 1
        out2, prov2 = _turn(user=OWNER)
        assert out2["status"] == "error"
        assert "exhausted" in out2["reply"]["text"]
        assert prov2.calls == []
    finally:
        _clearenv()


# ===================== 3. the hazard: eval off while enabled

def test_eval_off_while_enabled_opens_to_everyone_uncapped():
    # This test PINS the forbidden intermediate state: with the eval gate
    # off and the assistant enabled, ANY authenticated user gets turns and
    # NO request budget applies. The runbook therefore keeps evaluation
    # mode ON while it disables and verifies the assistant.
    try:
        env = dict(EVAL_ENV)
        del env["ASSISTANT_EVALUATION_MODE"]  # = 'false'/unset
        _setenv(env)
        _reset_runtime()
        # Simulate a process that was ALREADY armed when the deployment
        # dropped ASSISTANT_EVALUATION_MODE while leaving the flag on:
        # even an armed gate is IGNORED once the mode is off (and eval_arm
        # itself correctly refuses to arm in this state).
        try:
            A.eval_arm(OWNER, 40)
            raise AssertionError("arm must refuse when eval mode is off")
        except A.AssistantDisabled:
            pass
        with A._EVAL_LOCK:
            A._EVAL_STATE.update({"armed": True, "budget": 40, "requests": 0})
        out, prov = _turn(user=STRANGER)
        assert out["status"] == "ok"  # the stranger now gets a full turn
        assert len(prov.calls) == 1
        with A._EVAL_LOCK:
            assert A._EVAL_STATE["requests"] == 0  # and NOTHING is counted
    finally:
        _clearenv()


# ===================== 4. disabled / unconfigured: fail closed

def test_disabled_flag_fails_closed():
    try:
        env = dict(EVAL_ENV)
        env["ASSISTANT_ENABLED"] = "false"
        _setenv(env)  # eval restrictions still configured — must not matter
        _reset_runtime()
        status = A.assistant_status()
        assert status["enabled"] is False
        assert "ASSISTANT_ENABLED" in status["reason"]
        assert A.get_provider() is None  # no provider is ever constructed
        try:
            A.assistant_turn_route(None, "find a hospital", user=OWNER)
            raise AssertionError("route must refuse when disabled")
        except A.AssistantDisabled:
            pass
        # Eval-mode env is still set: the restrictions were never removed,
        # yet the assistant is fully off — the safe end state.
        out, prov = _turn(user=STRANGER)
        assert out["status"] == "error"
        assert "not on the evaluation allow-list" in out["reply"]["text"]
        assert prov.calls == []
    finally:
        _clearenv()


def test_enabled_without_endpoint_is_unconfigured_fail_closed():
    try:
        env = dict(EVAL_ENV)
        del env["ASSISTANT_MODEL_ENDPOINT"]
        _setenv(env)
        _reset_runtime()
        status = A.assistant_status()
        assert status["enabled"] is False and status["configured"] is False
        assert "ASSISTANT_MODEL_ENDPOINT" in status["reason"]
        assert A.get_provider() is None
        try:
            A.assistant_turn_route(None, "find a hospital", user=OWNER)
            raise AssertionError("route must refuse when unconfigured")
        except A.AssistantDisabled:
            pass
    finally:
        _clearenv()


# ===================== 5. the runbook shutdown ORDER end to end

def test_runbook_shutdown_order_never_weakens_restrictions():
    # Sequence: armed eval → disarm (still restricted) → flag off
    # (disabled; restrictions retained) → verified. At no point does a
    # non-allowlisted user reach the provider, and the provider is never
    # invoked after the disarm step.
    try:
        _setenv(EVAL_ENV)
        _reset_runtime()
        A.eval_arm(OWNER, 40)
        out, prov = _turn(user=OWNER)  # the one allowed turn
        assert out["status"] == "ok"
        used = 1

        A.eval_stop(OWNER)  # step (a): disarm — restrictions stay on
        for u in (OWNER, STRANGER):
            o, p = _turn(user=u)
            assert o["status"] == "error"
            assert p.calls == []

        # step (b): deploy disabled — flag off, eval restrictions KEPT
        env = dict(EVAL_ENV)
        env["ASSISTANT_ENABLED"] = "false"
        _setenv(env)
        assert A.assistant_status()["enabled"] is False

        # step (c): verify — status disabled + turns cannot invoke a provider
        try:
            A.assistant_turn_route(None, "find a hospital", user=OWNER)
            raise AssertionError("route must refuse when disabled")
        except A.AssistantDisabled:
            pass
        o, p = _turn(user=OWNER)  # even a direct handle_turn stays gated
        assert o["status"] == "error" and p.calls == []
        o2, p2 = _turn(user=STRANGER)
        assert o2["status"] == "error" and p2.calls == []

        # Only NOW may eval env be dropped — the assistant is still off:
        env2 = {"ASSISTANT_ENABLED": "false",
                "ASSISTANT_MODEL_ENDPOINT": "databricks-gpt-oss-20b"}
        _setenv(env2)
        assert A.assistant_status()["enabled"] is False
        try:
            A.assistant_turn_route(None, "find a hospital", user=OWNER)
            raise AssertionError("route must still refuse after cleanup")
        except A.AssistantDisabled:
            pass
        with A._EVAL_LOCK:
            assert A._EVAL_STATE["requests"] == used  # no extra allowance
    finally:
        _clearenv()


# ===================== runner

def _main():
    tests = [(n, f) for n, f in sorted(globals().items())
             if n.startswith("test_") and callable(f)]
    failed = 0
    for name, fn in tests:
        try:
            fn()
            print(f"PASS {name}")
        except Exception as exc:  # noqa: BLE001
            failed += 1
            print(f"FAIL {name}: {type(exc).__name__}: {exc}")
    print(f"{len(tests) - failed}/{len(tests)} passed "
          "(controlled provider — no model, no network, no audio)")
    return failed


if __name__ == "__main__":
    sys.exit(1 if _main() else 0)
