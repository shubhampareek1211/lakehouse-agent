"""Ops mode agents: the investigator (Gemini via ADK, read-only tools) and the ops critic (DeepSeek).

  investigate(ctx, feedback, previous, silver_text)  -> Diagnosis (category, evidence, root cause, patched dev file)
  review(ctx, diagnosis, checks, silver_text)        -> CriticVerdict (same contract as the build critic)
  ops_hash(run_id, diagnosis, patch)                 -> the fingerprint an ops approval is bound to

The investigator only reads: it never writes the pipeline file, runs an update or records a finding. The
orchestrator guards its patch (check_pipeline_file, folder silver, target dev), applies it in the dev pipeline and
lets agent/checker/ops_checks.py decide whether the symptom is gone. Its diagnosis is checked against code's own
measurements of bronze, so a confident but wrong category fails a check instead of reaching the human.
"""
import difflib
import hashlib
import json
import re
from typing import Literal

from pydantic import BaseModel, Field, field_validator

import config
from agent.faults import FAULT_TYPES
from agent.ops_contract import TAXI, OpsContract, for_dataset
from agent.prompt_rules import PARALLEL_CALLS

C = config.CATALOG
CATEGORIES = FAULT_TYPES + ("none", "other")
Category = Literal["schema_drift", "type_change", "duplicate_file", "null_spike", "bad_join_key", "none", "other"]
OPS_TOOLS = ["get_pipeline_status", "read_event_log", "get_expectation_results", "profile_table", "describe_table",
             "sample_rows", "run_sql_readonly", "search_past_findings", "read_pipeline_file"]
DEFAULT_REQUEST = ("Something looks wrong in the dev pipeline since the last load. Investigate, name the root cause "
                   "with evidence, and propose a fix.")
RESOLUTION = "resolved in dev; prod unaffected: the fault was injected into dev data"

INSTRUCTION = f"""You are the on-call data engineer for the DEV pipeline of a Databricks lakehouse (NYC yellow-taxi
trips). Something may be wrong with data that landed since the last load. Find out what, prove it with numbers, and
propose a fix.
The dev pipeline (which='dev' in the pipeline tools):
- bronze {C}.sandbox.yellow_trips: Auto Loader over the Parquet files in /Volumes/{C}/sandbox/raw_dev/yellow/ with
  schemaEvolutionMode addNewColumns (new columns are added) and _rescued_data (a JSON string holding values that did
  not fit the schema). source_file is the landed file name. Raw TLC column names (PULocationID, tip_amount, ...).
- silver {C}.sandbox.trips: the file silver/trips.sql (its current text is in the prompt): typed, joined to
  {C}.raw.taxi_zones (location_id, borough, zone), one row per trip.
Categories (pick exactly one; "none" if the data is healthy, "other" if it is none of these):
  schema_drift    a landed file renamed or added columns (new columns in bronze, a column NULL for one file)
  type_change     a column arrived with another type (its values end up in _rescued_data, NULL in the column)
  duplicate_file  the same trips landed twice under different file names
  null_spike      a key column is NULL far more often than before, concentrated in one file
  bad_join_key    key values with no match in the lookup table (e.g. pickup zone ids not in taxi_zones)
Method (about 10-15 tool calls): in your FIRST turn call get_pipeline_status, read_event_log (no update_id: the
latest update) and profile_table on {C}.sandbox.yellow_trips together, since none needs another's result (errors,
expectation failures, and vs_previous showing what changed since the last profile); then confirm with
run_sql_readonly, grouping by source_file (rows, null rates, zone ids without a match, trips present in more than one
file, non-null _rescued_data), sending independent queries in the same turn. Call search_past_findings ONCE, with one
broad keyword (e.g. the column name).
{PARALLEL_CALLS}
Stop investigating as soon as the evidence names one category: every extra call resends the whole conversation.
Never query {C}.agent_ops or {C}.governance: they are the agent's own bookkeeping, not evidence (code checks this).
Return ONLY a JSON object with these fields:
- category; affected_column (the raw or silver column, null for duplicate_file); evidence (the numbers you measured,
  with file names); root_cause (what changed in the source and how it reaches silver); fix_summary (one or two
  sentences: what the fix changes and which rows it affects).
- fix: the COMPLETE new text of the dev file silver/trips.sql (not a diff), or null when category is "none".
  Keep CREATE OR REFRESH MATERIALIZED VIEW ${{silver}}.trips, keep reading ${{bronze}}.yellow_trips and
  ${{zones_table}}, keep every output column with the same name and type, and change only what the fault needs.
  Prefer recovering values (coalesce with a renamed column; get_json_object(_rescued_data, '$.<column>') cast to the
  right type) over dropping rows. When values cannot be recovered, drop the bad rows with a
  CONSTRAINT <name> EXPECT (...) ON VIOLATION DROP ROW (the event log counts them; say "dropped", not "quarantined",
  and give the row count in fix_summary). Remove duplicate trips with QUALIFY row_number() OVER
  (PARTITION BY <the trip's columns> ORDER BY source_file) = 1. The file is exactly one CREATE ... AS SELECT
  statement (column list of CONSTRAINTs, COMMENT and TBLPROPERTIES allowed); nothing else.
Code then checks your category against its own measurements of bronze, guards your file, runs it in the dev pipeline
and measures the symptom in silver. Be exact.
{{untrusted}}"""

def generic_instruction(c: OpsContract) -> str:
    """The investigator's instruction for a dataset with a declarative ops contract (TAXI keeps INSTRUCTION, written
    by hand for the original pipeline). Same method and output contract; the tables and columns are the dataset's."""
    lookup_col = c.spike[0]
    return f"""You are the on-call data engineer for the DEV pipeline of a Databricks lakehouse ({c.title}).
Something may be wrong with data that landed since the last load. Find out what, prove it with numbers, and propose
a fix.
The dev pipeline (which='dev' in the pipeline tools):
- bronze {C}.sandbox.{c.bronze}: Auto Loader over the Parquet files in {c.landing}/ with schemaEvolutionMode
  addNewColumns (new columns are added) and _rescued_data (a JSON string holding values that did not fit the schema).
  source_file is the landed file name. Landed columns: {", ".join(c.raw_columns)}.
- silver {C}.sandbox.{c.silver}: the file silver/{c.silver_file} (its current text is in the prompt): typed, one row
  per {c.entity_one}. {lookup_col} references {c.lookup_table}.{c.lookup_key}.
Categories (pick exactly one; "none" if the data is healthy, "other" if it is none of these):
  schema_drift    a landed file renamed or added columns (new columns in bronze, a column NULL for one file)
  type_change     a column arrived with another type (its values end up in _rescued_data, NULL in the column)
  duplicate_file  the same {c.entity} landed twice under different file names
  null_spike      a key column is NULL far more often than before, concentrated in one file
  bad_join_key    key values with no match in the lookup table (e.g. {lookup_col} values not in {c.lookup_label})
Method (about 10-15 tool calls): in your FIRST turn call get_pipeline_status, read_event_log (no update_id: the
latest update) and profile_table on {C}.sandbox.{c.bronze} together, since none needs another's result (errors,
expectation failures, and vs_previous showing what changed since the last profile); then confirm with
run_sql_readonly, grouping by source_file (rows, null rates, {lookup_col} values without a match, {c.entity} present in
more than one file, non-null _rescued_data), sending independent queries in the same turn. Call search_past_findings
ONCE, with one broad keyword (e.g. the column name).
{{PARALLEL_CALLS}}
Stop investigating as soon as the evidence names one category: every extra call resends the whole conversation.
Never query {C}.agent_ops or {C}.governance: they are the agent's own bookkeeping, not evidence (code checks this).
Return ONLY a JSON object with these fields:
- category; affected_column (the landed or silver column, null for duplicate_file); evidence (the numbers you
  measured, with file names); root_cause (what changed in the source and how it reaches silver); fix_summary (one or
  two sentences: what the fix changes and which rows it affects).
- fix: the COMPLETE new text of the dev file silver/{c.silver_file} (not a diff), or null when category is "none".
  Keep CREATE OR REFRESH MATERIALIZED VIEW ${{silver}}.{c.silver}, keep reading ${{bronze}}.{c.bronze}, keep
  every output column with the same name and type, and change only what the fault needs.
  Prefer recovering values (coalesce with a renamed column; get_json_object(_rescued_data, '$.<column>') cast to the
  right type) over dropping rows. When values cannot be recovered, drop the bad rows with a
  CONSTRAINT <name> EXPECT (...) ON VIOLATION DROP ROW (the event log counts them; say "dropped", not "quarantined",
  and give the row count in fix_summary). Remove duplicate {c.entity} with QUALIFY row_number() OVER
  (PARTITION BY <the {c.entity_one}'s columns> ORDER BY source_file) = 1. The file is exactly one CREATE ... AS SELECT
  statement (column list of CONSTRAINTs, COMMENT and TBLPROPERTIES allowed); nothing else.
Code then checks your category against its own measurements of bronze, guards your file, runs it in the dev pipeline
and measures the symptom in silver. Be exact.
{{{{untrusted}}}}""".replace("{PARALLEL_CALLS}", PARALLEL_CALLS).replace("{{untrusted}}", "{untrusted}")


def contract_of(ctx) -> OpsContract:
    """The run's ops contract (the default dataset's when the run has none)."""
    return for_dataset(getattr(ctx, "dataset_id", "") or None) or TAXI


def instruction(c: OpsContract) -> str:
    return INSTRUCTION if c.builtin else generic_instruction(c)


CRITIC_PROMPT = """You review an incident diagnosis for the DEV pipeline of a Databricks lakehouse (NYC taxi trips).
Code has ALREADY checked what is listed under CHECK RESULTS (the category matches its own measurements of the bronze
table, the patched file passes the pipeline guard); do not re-check those. Judge only what code cannot:
1. Evidence: do the numbers and file names in `evidence` support `root_cause`? Is anything asserted without evidence?
2. Fix: is it minimal and safe? It must change only what the fault needs, keep every output column, not drop healthy
   rows, and recover values where that is possible (a renamed column, a value in _rescued_data). When CHECK RESULTS
   say code measured that the values are lost (no recovery is possible), dropping exactly those rows with an
   expectation is the correct fix: do not ask for recovery.
3. Honesty: does fix_summary describe the diff accurately (which rows are dropped, recovered or deduplicated)?
Severity: "high" = the diagnosis is unsupported or the fix is wrong or harmful (must be fixed); "medium" = worth
fixing but acceptable; "low" = polish. Use "revise" only with at least one high issue. Stay consistent with your
earlier reviews of this run: an issue the investigator has since answered with evidence (or that code measured) is
resolved, not repeated. Wording alone (e.g. "quarantine" for a dropped row) is at most "medium". Be concrete and brief.

<request>
{request}
</request>
<diagnosis>
{diagnosis}
</diagnosis>
<patch_diff>
{diff}
</patch_diff>
<check_results>
{checks}
</check_results>
<your_earlier_reviews_of_this_run>
{earlier}
</your_earlier_reviews_of_this_run>

Reply with JSON only:
{{"verdict": "approve" | "revise", "summary": "<one sentence>",
  "issues": [{{"severity": "high" | "medium" | "low", "location": "<field / clause>", "issue": "<what is wrong>",
              "suggested_fix": "<how to fix it>"}}]}}"""


class Diagnosis(BaseModel):
    category: Category
    affected_column: str | None = None
    evidence: str = ""
    root_cause: str = ""
    fix_summary: str = ""
    fix: str | None = Field(default=None, description="complete patched text of the dev silver/trips.sql, or null")
    notes: str = ""

    @field_validator("category", mode="before")
    @classmethod
    def _category(cls, v):
        return re.sub(r"[\s-]+", "_", str(v).strip().lower()) if v is not None else v

    @field_validator("affected_column", "fix", mode="before")
    @classmethod
    def _blank_is_none(cls, v):
        if v is None:
            return None
        v = str(v)
        return None if not v.strip() or v.strip().lower() in ("null", "none", "n/a") else v

    def public(self) -> dict:
        """The contract shape of ctx.result["diagnosis"] (the patch is stored separately)."""
        return {"category": self.category, "affected_column": self.affected_column, "evidence": self.evidence,
                "root_cause": self.root_cause, "fix_summary": self.fix_summary}


def ops_hash(run_id: str, diagnosis: dict, patch: str | None) -> str:
    """Fingerprint of exactly what the human approves: the diagnosis and the dev patch, bound to the run."""
    canon = json.dumps({"run_id": run_id, "diagnosis": diagnosis, "patch": patch}, sort_keys=True,
                       separators=(",", ":"), default=str)
    return hashlib.sha256(canon.encode()).hexdigest()


def patch_diff(before: str, after: str | None, limit: int = 6000, silver_file: str = "trips.sql") -> str:
    if not after:
        return "(no patch)"
    d = "".join(difflib.unified_diff(before.splitlines(keepends=True), after.splitlines(keepends=True),
                                     f"silver/{silver_file} (dev, before)", f"silver/{silver_file} (patched)"))
    return (d or "(patch is identical to the current file)")[:limit]


def record_diagnosis(ctx, diag: Diagnosis) -> None:
    """Append this round's diagnosis + patch to agent_ops.artifacts (kind 'ops'); approve_ops re-hashes it."""
    payload = {"diagnosis": diag.public(), "patch": diag.fix, "notes": diag.notes,
               "artifact_hash": ops_hash(ctx.run_id, diag.public(), diag.fix)}
    ctx._rows["artifacts"].append({"run_id": ctx.run_id, "seq": ctx._next(), "ts": _now(), "round": ctx.round,
                                   "kind": "ops", "payload": payload})


def _now() -> str:
    from datetime import datetime, timezone
    return datetime.now(timezone.utc).isoformat()


async def investigate(ctx, feedback: list | None, previous: Diagnosis | None, silver_text: str) -> Diagnosis:
    from agent.builder import UNTRUSTED, _feedback_text, _run
    c = contract_of(ctx)
    prompt = (f"REQUEST (verbatim):\n{ctx.request}\n\nCURRENT DEV FILE silver/{c.silver_file}:\n{silver_text}\n")
    if previous is not None:
        prompt += (f"\nYOUR PREVIOUS DIAGNOSIS (round {ctx.round - 1}):\n{previous.model_dump_json(indent=1)}\n"
                   f"\nWHAT MUST BE FIXED:\n{_feedback_text(feedback)}\n"
                   f"Do not start over: re-check only what failed (at most 3 tool calls), then answer.\n")
    await ctx.event("stage", {"stage": "investigator", "text": f"Investigator round {ctx.round}"})
    return await _run("OpsInvestigator", instruction(c).replace("{untrusted}", UNTRUSTED), prompt, ctx, OPS_TOOLS,
                      Diagnosis, config.BUILDER_MODEL, max_llm_calls=25)


async def review(ctx, diag: Diagnosis, checks: list, silver_text: str):
    from agent.critic import CriticVerdict
    from agent.llm import critic_json
    c = contract_of(ctx)
    template = CRITIC_PROMPT if c.builtin else CRITIC_PROMPT.replace("(NYC taxi trips)", f"({c.title})")
    prompt = template.format(
        request=ctx.request, diagnosis=json.dumps(diag.public() | {"notes": diag.notes}, indent=1),
        diff=patch_diff(silver_text, diag.fix, silver_file=c.silver_file),
        checks="\n".join(f"- {c.name}: {'PASS' if c.passed else 'FAIL'} ({c.details[:400]})" for c in checks),
        earlier=json.dumps([{"round": r, "verdict": v.get("verdict"), "issues": v.get("issues")}
                            for r, v in sorted(ctx.verdicts.items())], indent=1) or "none")
    await ctx.event("stage", {"stage": "critic", "text": "Critic reviewing the diagnosis (DeepSeek)"})
    last_error = ""
    for _ in range(2):  # one retry on an unparseable reply
        try:
            verdict = CriticVerdict.model_validate(await critic_json(prompt, ctx.usage, model=config.OPS_CRITIC_MODEL))
            if verdict.verdict == "revise" and not verdict.high():
                verdict = verdict.model_copy(update={"verdict": "approve"})  # only high issues block
            return verdict
        except Exception as e:
            last_error = f"{type(e).__name__}: {str(e)[:200]}"
    return CriticVerdict(verdict="revise", summary=f"critic failed twice ({last_error}); escalating to a human",
                         issues=[])
