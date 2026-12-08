"""report.py maths on synthetic rows, and the eval-cache default in agent.runner.toolset."""
import math

import pytest

from evals.report import Row, ablation, cost, markdown, pass_at_1, pass_hat_k, summarize


def rows(kind, outcomes: dict[str, list[bool]], critic=True, **stats):
    return [Row(kind=kind, critic=critic, sample_id=s, epoch=e + 1, passed=p, scores={}, stats=dict(stats))
            for s, eps in outcomes.items() for e, p in enumerate(eps)]


def test_pass_at_1_is_the_mean_over_samples_and_epochs():
    r = rows("build", {"a": [True, True, False], "b": [True, False, False]})
    assert pass_at_1(r) == pytest.approx(0.5)


def test_pass_hat_k_needs_every_epoch_and_uses_the_fewest_epochs():
    r = rows("build", {"a": [True, True, True], "b": [True, False, True], "c": [True, True]})
    value, k = pass_hat_k(r)
    assert k == 2 and value == pytest.approx(2 / 3)   # b fails epoch 2; c passes both of its 2
    assert pass_hat_k([]) == (None, 0)


def test_ablation_reports_margin_and_does_not_call_noise_a_win():
    on = rows("build", {f"s{i}": [i < 12] for i in range(16)})               # 75%
    off = rows("build", {f"s{i}": [i < 10] for i in range(16)}, critic=False)  # 62.5%
    a = ablation(on + off)
    assert a["n"] == 16 and a["margin"] == pytest.approx(1 / math.sqrt(16))
    assert a["difference"] == pytest.approx(0.125) and a["within_margin"]
    assert ablation(on) is None


def test_cost_dollars_stay_unknown_until_every_run_has_a_price():
    r = rows("build", {"a": [True]}, tokens=1000, dollars=0.02, warehouse_seconds=30, latency_s=100, rounds=2)
    r += rows("build", {"b": [False]}, tokens=3000, dollars=None, warehouse_seconds=10, latency_s=50, rounds=3,
              escalated=True)
    c = cost(r)
    assert c["tokens"] == 2000 and c["dollars"] is None and c["escalation_rate"] == 0.5 and c["rounds"] == 2.5


def test_summary_headline_uses_the_critic_arm_and_markdown_renders():
    r = rows("build", {"a": [True, True], "b": [False, True]}) + rows("build", {"a": [False, False]}, critic=False)
    for x in r:
        x.scores["gold_spec_checks"] = 0.8
    spec = rows("spec", {"a": [True], "b": [False]})
    spec[0].scores["spec_accuracy"], spec[1].scores["spec_accuracy"] = 1.0, 0.6
    s = summarize(r + spec)
    assert s["build"]["pass_at_1"] == 0.75 and s["build"]["pass_hat_k"] == 0.5 and s["build"]["fidelity"] == 0.8
    assert s["spec"]["spec_accuracy"] == pytest.approx(0.8) and s["spec"]["spec_exact"] == 0.5
    md = markdown(s)
    assert "| build | 2 | 4 | 75%" in md and "Critic ablation" in md and "n/a" in md


def test_toolset_eval_cache_defaults_to_the_environment(monkeypatch):
    from agent import runner
    seen = []
    monkeypatch.setattr(runner, "McpToolset", lambda connection_params, tool_filter: seen.append(
        connection_params.headers) or object())
    ctx = type("Ctx", (), {"run_id": "r1"})()
    monkeypatch.setenv("LAKEHOUSE_EVAL_CACHE", "1")
    runner.toolset(ctx, ["search_tables"])
    monkeypatch.setenv("LAKEHOUSE_EVAL_CACHE", "0")
    runner.toolset(ctx, ["search_tables"])
    runner.toolset(ctx, ["search_tables"], eval_cache=True)
    assert [h.get("X-Eval-Cache") for h in seen] == ["1", None, "1"]


def test_dollars_are_computed_from_tokens_when_the_run_recorded_none():
    from evals.report import run_dollars
    prices = {"g": {"input": 1.5, "output": 9.0}, "d": {"input": 0.3, "output": 1.2}}
    stats = {"dollars": None, "tokens_by_model": {"g": {"in": 1_000_000, "out": 100_000}, "d": {"in": 10_000, "out": 0}}}
    assert abs(run_dollars(stats, prices) - (1.5 + 0.9 + 0.003)) < 1e-9
    assert run_dollars({"dollars": 0.42}, prices) == 0.42
    assert run_dollars({"tokens_by_model": {"x": {"in": 1, "out": 1}}}, prices) is None


def test_runs_without_any_usage_record_do_not_hide_the_dollars():
    r = rows("build", {"a": [True]}, tokens=1000, dollars=0.02)
    r += rows("build", {"b": [False]}, tokens=None, dollars=None, error="ValidationError")
    c = cost(r)
    assert c["dollars"] == pytest.approx(0.02) and c["unpriced"] == 1
    assert "$0.02*" in markdown(summarize(r))
