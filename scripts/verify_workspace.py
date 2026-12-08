"""Check that everything the agent needs is reachable, AS THE AGENT (agent-sp), plus both LLMs (plan step 0.6).

  uv run scripts/verify_workspace.py            # all checks
  uv run scripts/verify_workspace.py --no-llm   # skip the two model calls

Read-only on Databricks. The LLM checks cost a few tokens on GCP.
"""
import argparse
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from databricks.sdk import WorkspaceClient  # noqa: E402
from databricks.sdk.service.sql import StatementState  # noqa: E402

import config  # noqa: E402

RESULTS: list[tuple[str, bool, str]] = []


def check(name: str):
    def wrap(fn):
        t0 = time.monotonic()
        try:
            detail = fn() or ""
            RESULTS.append((name, True, f"{detail} ({time.monotonic() - t0:.1f}s)"))
        except Exception as e:
            RESULTS.append((name, False, f"{type(e).__name__}: {str(e)[:160]}"))
        return fn
    return wrap


def sql(w: WorkspaceClient, statement: str) -> list[list]:
    r = w.statement_execution.execute_statement(warehouse_id=config.WAREHOUSE_ID, statement=statement,
                                                wait_timeout="30s")
    while r.status.state in (StatementState.PENDING, StatementState.RUNNING):
        time.sleep(2)
        r = w.statement_execution.get_statement(r.statement_id)
    if r.status.state != StatementState.SUCCEEDED:
        raise RuntimeError(r.status.error.message if r.status.error else str(r.status.state))
    return r.result.data_array if r.result and r.result.data_array else []


def main(llm: bool) -> int:
    agent = WorkspaceClient(**config.agent_identity(), auth_type="oauth-m2m")
    promoter = WorkspaceClient(**config.promoter_identity(), auth_type="oauth-m2m")
    c = config.CATALOG

    check("agent-sp authenticates")(lambda: agent.current_user.me().display_name)
    check("promoter-sp authenticates")(lambda: promoter.current_user.me().display_name)
    check("warehouse runs SELECT 1 as agent-sp")(lambda: f"warehouse {config.WAREHOUSE_ID}: {sql(agent, 'SELECT 1')}")
    check("schemas exist")(lambda: ", ".join(sorted(
        r[0] for r in sql(agent, f"SHOW SCHEMAS IN {c}")
        if r[0] in {"raw", "bronze", "silver", "gold", "sandbox", "agent_ops"})))
    check("volumes exist")(lambda: ", ".join(
        f"{s}.{r[-1]}" for s in ("raw", "sandbox") for r in sql(agent, f"SHOW VOLUMES IN {c}.{s}")))
    check("agent_ops tables exist")(lambda: f"{len(sql(agent, f'SHOW TABLES IN {c}.agent_ops'))} tables/views")
    check("agent-sp cannot write gold (expected)")(lambda: _expect_denied(agent, f"CREATE TABLE {c}.gold._verify (x INT)"))

    lineage = {}

    def _lineage():
        try:
            sql(agent, "SELECT 1 FROM system.access.table_lineage LIMIT 1")
            lineage["ok"] = True
            return "available"
        except Exception:
            lineage["ok"] = False
            return "NOT available -> get_lineage returns available:false"
    check("lineage system table")(_lineage)
    check("dev workspace folder visible to agent-sp")(lambda: f"{len(list(agent.workspace.list(config.DEV_ROOT)))} entries")
    check("MLflow experiment visible to agent-sp")(
        lambda: agent.experiments.get_by_name(config.MLFLOW_EXPERIMENT).experiment.experiment_id)

    if llm:
        def _gemini():
            from google import genai
            client = genai.Client()  # keep a reference: a temporary client is closed before the call returns
            r = client.models.generate_content(model=config.BUILDER_MODEL, contents="Reply with the word OK.")
            return f"{config.BUILDER_MODEL}: {r.text.strip()[:20]!r}"

        def _litellm(model):
            def probe():
                import litellm
                litellm.suppress_debug_info = True
                r = litellm.completion(model=model, vertex_location=config.CRITIC_LOCATION,
                                       vertex_project=os.environ.get("GOOGLE_CLOUD_PROJECT"),
                                       messages=[{"role": "user", "content": "Reply with the word OK."}],
                                       timeout=60, num_retries=1)
                return f"{model}: {(r.choices[0].message.content or '').strip()[:20]!r}"
            return probe
        check("builder model (Gemini, Vertex)")(_gemini)
        check("critic model (Vertex via LiteLLM)")(_litellm(config.CRITIC_MODEL))
        if config.CRITIC_FALLBACK_MODEL:
            check("critic fallback model (Vertex via LiteLLM)")(_litellm(config.CRITIC_FALLBACK_MODEL))
        if config.OPS_CRITIC_MODEL not in (config.CRITIC_MODEL, config.CRITIC_FALLBACK_MODEL):
            check("ops critic model (Vertex via LiteLLM)")(_litellm(config.OPS_CRITIC_MODEL))

    width = max(len(n) for n, _, _ in RESULTS)
    for name, ok, detail in RESULTS:
        print(f"{'PASS' if ok else 'FAIL'}  {name:<{width}}  {detail}")
    failed = [n for n, ok, _ in RESULTS if not ok]
    print(f"\n{len(RESULTS) - len(failed)}/{len(RESULTS)} passed")
    return 1 if failed else 0


def _expect_denied(w: WorkspaceClient, statement: str) -> str:
    try:
        sql(w, statement)
    except RuntimeError as e:
        if "PERMISSION_DENIED" in str(e) or "does not have" in str(e):
            return "denied"
        raise
    raise AssertionError("write to gold SUCCEEDED: grants are too broad")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--no-llm", action="store_true")
    sys.exit(main(llm=not ap.parse_args().no_llm))
