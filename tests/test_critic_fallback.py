"""Build critic: Gemini 3.1 Pro first, DeepSeek when Gemini fails twice; ops critic stays on DeepSeek."""
import asyncio

import pytest

import config
from agent import critic
from agent.artifacts import BuildArtifacts
from agent.context import RunContext
from agent.spec import RequestSpec

PRIMARY, FALLBACK = "vertex_ai/gemini-3.1-pro-preview", "vertex_ai/deepseek-ai/deepseek-v4.1-flash-maas"
SPEC = RequestSpec(goal="g", output_name="t", grain=["a"], required_columns=["a"], verbatim_request="r")
ART = BuildArtifacts(output_name="t", source_cte="SELECT a FROM databrickslearning.silver.trips",
                     select_sql="SELECT a FROM src")
APPROVE = {"verdict": "approve", "summary": "fine", "issues": []}


@pytest.fixture
def models(monkeypatch):
    monkeypatch.setattr(config, "CRITIC_MODEL", PRIMARY)
    monkeypatch.setattr(config, "CRITIC_FALLBACK_MODEL", FALLBACK)


def run(monkeypatch, replies: dict):
    """replies: model -> list of dicts / exceptions, consumed in order. Returns (verdict, calls, events)."""
    calls = []

    async def fake(prompt, usage, model=None, temperature=0.2):
        calls.append(model)
        r = replies[model].pop(0)
        if isinstance(r, Exception):
            raise r
        return r

    monkeypatch.setattr(critic, "critic_json", fake)
    ctx = RunContext(run_id="build_test", mode="build", request="r", spec=SPEC)
    verdict = asyncio.run(critic.review(ctx, SPEC, ART, []))
    return verdict, calls, [e["payload"] for e in ctx._events]


def test_primary_reviews_when_it_answers(monkeypatch, models):
    verdict, calls, _ = run(monkeypatch, {PRIMARY: [APPROVE]})
    assert calls == [PRIMARY] and verdict.verdict == "approve" and verdict.model == PRIMARY


def test_one_bad_reply_is_retried_on_the_same_model(monkeypatch, models):
    verdict, calls, _ = run(monkeypatch, {PRIMARY: [ValueError("not JSON"), APPROVE]})
    assert calls == [PRIMARY, PRIMARY] and verdict.model == PRIMARY


def test_rate_limited_primary_falls_back_and_says_so(monkeypatch, models):
    limited = RuntimeError("429 Resource exhausted")
    verdict, calls, events = run(monkeypatch, {PRIMARY: [limited, limited], FALLBACK: [APPROVE]})
    assert calls == [PRIMARY, PRIMARY, FALLBACK]
    assert verdict.verdict == "approve" and verdict.model == FALLBACK
    assert any("Gemini 3.1 Pro failed twice" in e.get("text", "") and "DeepSeek reviews instead" in e["text"]
               for e in events)


def test_both_failing_escalates_with_no_issues(monkeypatch, models):
    err = RuntimeError("down")
    verdict, calls, _ = run(monkeypatch, {PRIMARY: [err, err], FALLBACK: [err, err]})
    assert len(calls) == 4 and verdict.verdict == "revise" and not verdict.issues
    assert "escalating to a human" in verdict.summary


def test_no_fallback_configured_means_primary_only(monkeypatch, models):
    monkeypatch.setattr(config, "CRITIC_FALLBACK_MODEL", "")
    err = RuntimeError("down")
    verdict, calls, _ = run(monkeypatch, {PRIMARY: [err, err]})
    assert calls == [PRIMARY, PRIMARY] and verdict.verdict == "revise" and not verdict.issues


def test_medium_only_revise_is_an_approval(monkeypatch, models):
    reply = {"verdict": "revise", "summary": "s",
             "issues": [{"severity": "medium", "location": "c", "issue": "i"}]}
    verdict, _, _ = run(monkeypatch, {PRIMARY: [reply]})
    assert verdict.verdict == "approve"


def test_defaults_and_ops_critic():
    import importlib
    import os
    saved = {k: os.environ.pop(k, None) for k in ("CRITIC_MODEL", "CRITIC_FALLBACK_MODEL", "OPS_CRITIC_MODEL")}
    try:
        fresh = importlib.reload(config)
        assert fresh.CRITIC_MODEL == PRIMARY and fresh.CRITIC_FALLBACK_MODEL == FALLBACK
        assert fresh.OPS_CRITIC_MODEL == FALLBACK  # ops was tuned and evaluated with DeepSeek
    finally:
        for k, v in saved.items():
            if v is not None:
                os.environ[k] = v
        importlib.reload(config)
