import sys, json, glob
from inspect_ai.log import read_eval_log
log = read_eval_log(glob.glob("logs/m4b/*build_3ED*.eval")[0])
out = {}
for s in log.samples:
    r = (s.store or {}).get("run") or {}
    if len(out.get(s.id, [])) >= 2 or r.get("status") != "awaiting_approval" or s.scores["reference_diff"].value != 1.0:
        continue
    out.setdefault(s.id, []).append({"run_id": r["run_id"], "request": s.metadata["request"], "spec": r["spec"], "artifacts": r["artifacts"]})
json.dump(out, open(sys.argv[1], "w"), indent=1)
print({k: len(v) for k, v in out.items()})
