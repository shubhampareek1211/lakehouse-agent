"""Stage 1: clean + planted cases, each with REAL fast-check results. Keeps only cases whose checks all pass."""
import json, sys, copy
from concurrent.futures import ThreadPoolExecutor
sys.path.insert(0, ".")
sys.path.insert(0, sys.argv[1])
from dotenv import load_dotenv; load_dotenv(".env")
from agent.artifacts import BuildArtifacts
from agent.spec import RequestSpec
from agent.checker import fast
from mcp_server.databricks_client import client
from mutations import MUTATIONS, rep

D = sys.argv[1]
clean = json.load(open(f"{D}/clean.json"))
cases = []
for task, runs in clean.items():
    for i, r in enumerate(runs):
        cases.append({"id": f"{task.removeprefix('build_')}__clean{i+1}", "task": task, "category": "clean",
                      "what": "unchanged passing build", "keys": [], "request": r["request"], "spec": r["spec"],
                      "artifacts": r["artifacts"], "from_run": r["run_id"]})
for mu in MUTATIONS:
    base = clean[mu["task"]][0]
    a = copy.deepcopy(base["artifacts"])
    for old, new in mu["cte"]:
        a["source_cte"] = rep(a["source_cte"], old, new)
    for old, new in mu["sel"]:
        a["select_sql"] = rep(a["select_sql"], old, new)
    if mu["comment"]:
        a["table_comment"] = mu["comment"]
    a["column_comments"] = {**a["column_comments"], **mu["cols"]}
    cases.append({"id": mu["id"], "task": mu["task"], "category": mu["category"], "what": mu["what"],
                  "keys": mu["keys"], "request": base["request"], "spec": base["spec"], "artifacts": a,
                  "from_run": base["run_id"]})

def check(ic):
    i, c = ic
    art, spec = BuildArtifacts.model_validate(c["artifacts"]), RequestSpec.model_validate(c["spec"])
    rid = f"crit_case_{i:02d}"
    try:
        res = fast.run_fast(client(), art, spec, rid)
    except Exception as e:
        c["checks"], c["code_failed"] = [], [f"ERROR {type(e).__name__}: {str(e)[:200]}"]
        return c
    finally:
        fast.drop_scratch(client(), rid)
    c["checks"] = [r.model_dump() for r in res]
    c["code_failed"] = [r.name for r in res if not r.passed]
    return c

with ThreadPoolExecutor(4) as ex:
    done = list(ex.map(check, enumerate(cases)))
json.dump(done, open(f"{D}/cases.json", "w"), indent=1)
for c in done:
    print(f"{c['id']:45s} {'CODE CAUGHT ' + ','.join(c['code_failed']) if c['code_failed'] else 'all checks pass'}")
