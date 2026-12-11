"""Critic (brief §6): Gemini 3.1 Pro on Vertex (config.CRITIC_MODEL), with DeepSeek MaaS as the fallback.

The brief chose DeepSeek, a different family from the Gemini builder. A direct test (evals/critic_swap: 23 planted
mistakes that pass every code check, plus 16 clean builds) found Gemini 3.1 Pro caught 97% vs DeepSeek's 78%,
both with 0 false alarms, so it is now the primary critic. If it fails twice (e.g. a 429 on the preview model),
DeepSeek reviews instead, so a capacity error never escalates a run on its own.

Sees ONLY the verbatim request, the confirmed spec, the final artifacts and the checker results; never the
builder's reasoning. Judges what code cannot: intent match, sensible definitions, naming, documentation, and whether the
values are plausible (from the output_profile and source_value_tails evidence the fast checker computes).
Only `high` issues send work back to the builder.
"""
import json
from typing import Literal

from pydantic import BaseModel

import config

from agent.artifacts import BuildArtifacts, CheckResult
from agent.context import RunContext
from agent import prompt_examples
from agent.llm import critic_json
from agent.spec import RequestSpec


class Issue(BaseModel):
    severity: Literal["high", "medium", "low"]
    location: str
    issue: str
    suggested_fix: str = ""


class CriticVerdict(BaseModel):
    verdict: Literal["approve", "revise"]
    issues: list[Issue] = []
    summary: str = ""
    model: str = ""  # which model gave this verdict (set by code, not by the model)

    def high(self) -> list[Issue]:
        return [i for i in self.issues if i.severity == "high"]


PROMPT = """You are the reviewer of a new dataset built for a business analyst on a Databricks lakehouse.
Automated checks have ALREADY verified everything listed under CHECK RESULTS (they all passed); do not re-check
those. Judge only what code cannot:
1. Intent: does the SQL compute what the analyst asked, with the right definitions (e.g. what "tip percentage"
   means, which rows count, the right grain)? Any requirement in the request that the spec missed?
2. Correctness traps: double counting from joins, averages of ratios vs ratios of sums when it matters, wrong
   date boundaries, silent filtering.
3. Naming and documentation: clear column names; comments a new analyst could trust.
4. Plausibility: read output_profile (min / median / max of every numeric output column, with the grain values
   where they occur) and source_value_tails in CHECK RESULTS. If values are implausible for what a column claims
   (e.g. a taxi fare of $0.36 per mile, a share above 100%, a 20-hour average trip), usually because a few extreme
   source rows dominate a sum, that is a "high" issue: the analyst would get a misleading table. Suggest excluding
   those rows in source_cte with an explicit bound (e.g. trip_distance <= 100) and stating it in table_comment,
   unless the spec already handles them. A check marked VACUOUS proves nothing: if it was meant to protect a
   requirement, judge that requirement yourself.
Ground rules:
- The spec's `definitions` were CONFIRMED BY THE ANALYST. If the SQL follows them, the formula is correct by
  decision: never raise an issue asking for a different formula (mention alternatives as "low" at most). The
  definitions do not require keeping rows that are clearly data errors (item 4).
- The analyst's explicit words win over item 4. If the request or the spec says how to treat outliers (e.g. "apply
  no other outlier filter", "keep all trips") or which rows to keep, implausible values are "medium" at most:
  suggest documenting them in table_comment / column comments, never excluding rows the analyst said to keep.
- Facts in CHECK RESULTS are verified by code (e.g. nulls kept, rows excluded, grain unique): never contradict them.
- Stay consistent with your earlier reviews of this run (below): do not reverse a fix you asked for.
Severity: "high" = the analyst would get a wrong or misleading table (must be fixed); "medium" = worth fixing but
usable; "low" = polish. Use "revise" only if there is at least one high issue. Be concrete and brief.

<analyst_request>
{request}
</analyst_request>
<spec>
{spec}
</spec>
<artifacts>
{artifacts}
</artifacts>
<check_results>
{checks}
</check_results>
<your_earlier_reviews_of_this_run>
{earlier}
</your_earlier_reviews_of_this_run>

Reply with JSON only:
{{"verdict": "approve" | "revise", "summary": "<one sentence>",
  "issues": [{{"severity": "high" | "medium" | "low", "location": "<column / clause>", "issue": "<what is wrong>",
              "suggested_fix": "<how to fix it>"}}]}}"""


def _detail_limit(name: str) -> int:
    return 2500 if name in ("output_profile", "source_value_tails") else 300


async def review(ctx: RunContext, spec: RequestSpec, art: BuildArtifacts, checks: list[CheckResult]) -> CriticVerdict:
    prompt = prompt_examples.localize(PROMPT, prompt_examples.critic_pairs, ctx.dataset_id).format(
        request=ctx.request, spec=spec.model_dump_json(indent=1),
        artifacts=json.dumps({"full_query": art.full_query(), "expectations": [e.model_dump() for e in art.expectations],
                              "table_comment": art.table_comment, "column_comments": art.column_comments,
                              "notes": art.notes}, indent=1),
        checks="\n".join(f"- {c.name}: {'PASS' if c.passed else 'FAIL'} ({c.details[:_detail_limit(c.name)]})"
                         for c in checks),
        earlier=json.dumps([{"round": r, "verdict": v.get("verdict"), "issues": v.get("issues")}
                            for r, v in sorted(ctx.verdicts.items())], indent=1) or "none")
    models = [config.CRITIC_MODEL]
    if config.CRITIC_FALLBACK_MODEL and config.CRITIC_FALLBACK_MODEL != config.CRITIC_MODEL:
        models.append(config.CRITIC_FALLBACK_MODEL)
    errors: list[str] = []
    for n, model in enumerate(models):
        await ctx.event("stage", {"stage": "critic", "text": f"Critic reviewing ({label(model)})"})
        for _ in range(2):  # one retry (unparseable reply, or an API error litellm's own retries didn't clear)
            try:
                verdict = CriticVerdict.model_validate(await critic_json(prompt, ctx.usage, model=model))
                if verdict.verdict == "revise" and not verdict.high():
                    verdict = verdict.model_copy(update={"verdict": "approve"})  # only high issues block
                return verdict.model_copy(update={"model": model})
            except Exception as e:
                errors.append(f"{label(model)}: {type(e).__name__}: {str(e)[:200]}")
        if n + 1 < len(models):
            await ctx.event("warn", {"text": f"{label(model)} failed twice ({errors[-1][:160]}); "
                                             f"{label(models[n + 1])} reviews instead"})
    return CriticVerdict(verdict="revise", summary=f"critic failed ({'; '.join(errors[-2:])}); escalating to a "
                                                   f"human", issues=[])


def label(model: str) -> str:
    """Short display name for a critic model id."""
    m = model.lower()
    if "gemini-3.1-pro" in m:
        return "Gemini 3.1 Pro"
    if "deepseek" in m:
        return "DeepSeek"
    return model.rsplit("/", 1)[-1]
