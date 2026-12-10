"""Check a dataset config before agents rely on it (config/datasets/<id>.yaml). A person runs this after editing one.

  uv run python scripts/check_dataset.py bakehouse              # offline checks + live checks on the SQL warehouse
  uv run python scripts/check_dataset.py bakehouse --offline    # offline only (what CI runs for every config)
  uv run python scripts/check_dataset.py bakehouse --record     # also print each question's cells, to paste as
                                                                # `answer: {cells: [...]}` once you have checked them

Offline: the config validates; every gold spec is a valid RequestSpec whose output name carries the gold prefix;
every question and reference query passes the read-only guard and reads a governed table; glossary SQL parses as
an expression; no sample query selects a sensitive column.
Live (read-only, agent identity): every preferred and sensitive column exists; each question's query returns one
row equal to its recorded `answer.cells`; each reference query runs and its gold grain is unique.
Prints a pass/fail table; the exit code is the number of failures.
"""
import argparse
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import sqlglot  # noqa: E402
from sqlglot import exp  # noqa: E402

import config  # noqa: E402
from agent import datasets  # noqa: E402
from agent.spec import RequestSpec  # noqa: E402
from agent.verify import evidence_problem  # noqa: E402

Result = tuple[str, bool, str]


def _selected_columns(sql: str) -> set[str]:
    try:
        tree = sqlglot.parse_one(sql, read="databricks")
    except sqlglot.errors.SqlglotError:
        return set()
    return {c.name.lower() for c in tree.find_all(exp.Column)}


def glossary_parses(sql: str) -> bool:
    if ";" in sql:
        return False
    try:
        tree = sqlglot.parse_one(f"SELECT {sql} FROM t", read="databricks")
    except sqlglot.errors.SqlglotError:
        return False
    return isinstance(tree, exp.Select) and len(tree.expressions) == 1


def offline_checks(ds: datasets.DatasetConfig) -> list[Result]:
    out: list[Result] = []
    sensitive = {c.split(".")[-1].lower() for c in ds.sensitive}
    for g in ds.glossary:  # prompt text, never executed: it only has to be one parseable SQL expression
        out.append((f"glossary '{g.term}' parses as SQL", glossary_parses(g.sql), g.sql))
    for q in ds.examples.questions:
        if not q.sql:
            out.append((f"question {q.id}", True, "no sql yet (not an eval task)"))
            continue
        why = evidence_problem(q.sql)
        out.append((f"question {q.id}: guard + governed table", why is None, why or "ok"))
        leak = _selected_columns(q.sql) & sensitive
        out.append((f"question {q.id}: no sensitive column", not leak, ", ".join(sorted(leak)) or "ok"))
        out.append((f"question {q.id}: answer recorded", bool(q.answer.get("cells")),
                    str(q.answer.get("cells")) if q.answer.get("cells") else "run with --record, check, then paste"))
    for r in ds.examples.requests:
        if not r.gold_spec:
            continue
        try:
            spec = RequestSpec.model_validate({**r.gold_spec, "verbatim_request": " ".join(r.request.split())})
            out.append((f"request {r.id}: gold spec valid", True, spec.output_name))
            out.append((f"request {r.id}: name has the gold prefix", spec.output_name.startswith(ds.gold_prefix),
                        f"{spec.output_name} (prefix '{ds.gold_prefix}')"))
        except Exception as e:  # noqa: BLE001 - reported, not raised
            out.append((f"request {r.id}: gold spec valid", False, str(e).splitlines()[0][:200]))
        if r.reference_sql:
            why = evidence_problem(r.reference_sql)
            out.append((f"request {r.id}: reference guard + governed table", why is None, why or "ok"))
    return out


def _num(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def cells_match(got: list, want: list, tolerance: float) -> bool:
    if len(got) != len(want):
        return False
    for g, w in zip(got, want):
        gn, wn = _num(g), _num(w)
        if gn is not None and wn is not None:
            if abs(gn - wn) > tolerance * max(abs(gn), abs(wn)) + 1e-9:
                return False
        elif str(g).strip().lower() != str(w).strip().lower():
            return False
    return True


def live_checks(ds: datasets.DatasetConfig, runner, record: bool = False) -> list[Result]:
    """Read-only checks on the warehouse. `runner` has .sql(statement, max_rows=..., raise_on_error=False)."""
    out: list[Result] = []
    for t in ds.prefer:
        cat, sch, tbl = t.table.split(".")
        r = runner.sql(f"SELECT column_name FROM {cat}.information_schema.columns WHERE table_schema = '{sch}' "
                       f"AND table_name = '{tbl.lower()}'", max_rows=500, raise_on_error=False)
        have = {row[0].lower() for row in (r.rows or [])}
        missing = [c for c in t.columns if c.lower() not in have]
        out.append((f"table {t.table}: exists with the noted columns", bool(have) and not missing,
                    f"missing {missing}" if missing else ("not found" if not have else f"{len(have)} columns")))
    for c in ds.sensitive:
        cat, sch, tbl, col = c.split(".")
        r = runner.sql(f"SELECT count(*) FROM {cat}.information_schema.columns WHERE table_schema = '{sch}' "
                       f"AND table_name = '{tbl.lower()}' AND lower(column_name) = '{col.lower()}'", max_rows=1,
                       raise_on_error=False)
        out.append((f"sensitive {c} exists", bool(r.rows) and int(r.rows[0][0] or 0) == 1, "ok"))
    for q in ds.examples.questions:
        if not q.sql:
            continue
        r = runner.sql(q.sql, max_rows=3, raise_on_error=False)
        if r.error:
            out.append((f"question {q.id}: runs", False, r.error[:200]))
            continue
        rows = r.rows or []
        if len(rows) != 1:
            out.append((f"question {q.id}: one row", False, f"{len(rows)} rows"))
            continue
        if record:
            print(f"  {q.id}: answer: {{cells: {rows[0]}}}")
        want = q.answer.get("cells")
        out.append((f"question {q.id}: answer reproduces",
                    bool(want) and cells_match(rows[0], want, max(q.tolerance, 1e-6)),
                    f"got {rows[0]}, recorded {want}"))
    for rq in ds.examples.requests:
        if not (rq.reference_sql and rq.gold_spec):
            continue
        grain = [g for g in rq.gold_spec.get("grain", []) if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", g)]
        sql = rq.reference_sql.strip().rstrip(";")
        # The build eval materializes the reference with CREATE TABLE AS, where Spark analyzes some queries more
        # strictly than a plain SELECT (12/10: an ordinal GROUP BY next to a window PARTITION BY on the same
        # expression). EXPLAIN plans that statement without running it, so nothing is written.
        plan = runner.sql(f"EXPLAIN CREATE OR REPLACE TABLE {config.CATALOG}.sandbox._check_dataset_probe AS {sql}",
                          max_rows=5, raise_on_error=False)
        plan_text = plan.error or " ".join(str(x) for row in (plan.rows or []) for x in row)
        if plan.error or "Error occurred during query planning" in plan_text or "Exception" in plan_text:
            out.append((f"request {rq.id}: reference materializes as the eval does", False, plan_text[:200]))
            continue
        keys = ", ".join(grain) or "1"
        r = runner.sql(f"SELECT count(*), count(DISTINCT {keys}) FROM ({sql})", max_rows=1, raise_on_error=False)
        if r.error:
            out.append((f"request {rq.id}: reference runs", False, r.error[:200]))
            continue
        n, distinct = (int(x or 0) for x in r.rows[0])
        out.append((f"request {rq.id}: reference runs, grain unique", n > 0 and n == distinct,
                    f"{n} rows, {distinct} distinct {grain}"))
    return out


def report(results: list[Result]) -> int:
    for name, ok, detail in results:
        print(f"{'PASS' if ok else 'FAIL'}  {name}  ({detail})")
    failed = sum(not ok for _, ok, _ in results)
    print(f"\n{len(results) - failed} passed, {failed} failed")
    return failed


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("dataset")
    ap.add_argument("--offline", action="store_true")
    ap.add_argument("--record", action="store_true", help="print each question's result row to paste as its answer")
    a = ap.parse_args()
    ds = datasets.get(a.dataset)
    results = offline_checks(ds)
    if not a.offline:
        from mcp_server.databricks_client import client
        results += live_checks(ds, client(), record=a.record)
    sys.exit(min(report(results), 100))


if __name__ == "__main__":
    main()
