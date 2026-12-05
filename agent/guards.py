"""Guardrails that run before any SQL or pipeline file reaches Databricks (brief §5).

Allow-list, fail closed: anything that does not parse, or that is not explicitly allowed, is rejected.
These guards are the first line of defense; Unity Catalog grants on agent-sp are the real boundary.

  check_sql(sql, "readonly")   one SELECT / WITH / DESCRIBE / SHOW / EXPLAIN statement, nothing that writes
  check_sql(sql, "sandbox")    may also write, but every write target is <catalog>.sandbox.<name>, fully qualified
  check_pipeline_file(...)     Lakeflow dataset files (sqlglot cannot parse that syntax): structure + inner SELECT
  check_target(name)           a docs/tags target is a sandbox table or column
"""
import re
from typing import Literal

import sqlglot
from pydantic import BaseModel
from sqlglot import exp

import config

Mode = Literal["readonly", "sandbox"]

# Statement roots allowed in read-only mode.
_READ_ROOTS = (exp.Select, exp.Union, exp.Intersect, exp.Except, exp.Describe, exp.Show)
# Nodes that write. In sandbox mode each one's target must be in the sandbox schema.
_WRITE_NODES = (exp.Create, exp.Insert, exp.Merge, exp.Update, exp.Delete, exp.Drop, exp.Alter, exp.Comment,
                exp.TruncateTable)
# Never allowed, in any mode.
_FORBIDDEN_NODES = (exp.Grant, exp.Revoke, exp.Use, exp.Set, exp.Transaction, exp.Commit, exp.Rollback)
_CREATE_KINDS = {"TABLE", "VIEW"}
_FORBIDDEN_FUNCS = {"http_request", "ai_query", "java_method", "reflect", "secret", "try_secret"}
_FORBIDDEN_TEXT = re.compile(r"\b(OWNER\s+TO|GRANT|REVOKE|SET\s+OWNER)\b", re.I)


class GuardResult(BaseModel):
    allowed: bool
    reason: str = ""
    kind: str = ""                 # statement type, e.g. "Select", "Create"
    targets: list[str] = []        # write targets (fully qualified, lower case)

    @classmethod
    def deny(cls, reason: str, **kw) -> "GuardResult":
        return cls(allowed=False, reason=reason, **kw)


def _qualified(t: exp.Table) -> str:
    return ".".join(p for p in (t.catalog, t.db, t.name) if p).lower()


def _in_sandbox(t: exp.Table) -> bool:
    return (t.catalog or "").lower() == config.CATALOG.lower() and (t.db or "").lower() == "sandbox" and bool(t.name)


def _write_targets(node: exp.Expression) -> list[exp.Table] | None:
    """The objects a write node changes, as exp.Table nodes (None if any target isn't table-like: fail closed).
    DROP and TRUNCATE keep their targets in a list ('tables' / 'expressions'); the others use 'this'."""
    if isinstance(node, exp.Drop) and node.args.get("tables"):
        raw = node.args["tables"]
    elif isinstance(node, exp.TruncateTable):
        raw = node.expressions
    else:
        raw = [node.this]
    targets = [t.this if isinstance(t, exp.Schema) else t for t in raw]  # CREATE TABLE t (cols) / INSERT INTO t (cols)
    return targets if targets and all(isinstance(t, exp.Table) for t in targets) else None


def check_sql(sql: str, mode: Mode) -> GuardResult:
    if not sql or not sql.strip():
        return GuardResult.deny("empty statement")
    if _FORBIDDEN_TEXT.search(sql):
        return GuardResult.deny("GRANT / REVOKE / ownership changes are never allowed")
    try:
        statements = [s for s in sqlglot.parse(sql, read="databricks") if s is not None]
    except sqlglot.errors.SqlglotError as e:
        return GuardResult.deny(f"could not parse SQL (rejected, fail closed): {str(e).splitlines()[0][:200]}")
    if len(statements) != 1:
        return GuardResult.deny(f"exactly one statement allowed, got {len(statements)}")
    stmt = statements[0]
    kind = type(stmt).__name__

    # EXPLAIN / SHOW / unsupported syntax come back as exp.Command.
    if isinstance(stmt, exp.Command):
        word = (stmt.this or "").upper()
        if word == "EXPLAIN":
            inner = stmt.expression.name if isinstance(stmt.expression, exp.Literal) else str(stmt.expression or "")
            inner = re.sub(r"^\s*(EXTENDED|CODEGEN|COST|FORMATTED)\s+", "", inner, flags=re.I)
            res = check_sql(inner, "readonly")
            return res.model_copy(update={"kind": "Explain"}) if res.allowed else res
        if word == "SHOW":
            return GuardResult(allowed=True, kind="Show")
        return GuardResult.deny(f"statement type '{word or kind}' is not allowed (rejected, fail closed)", kind=kind)

    if any(stmt.find_all(*_FORBIDDEN_NODES)):
        return GuardResult.deny("GRANT / REVOKE / USE / SET / transactions are never allowed", kind=kind)
    for fn in stmt.find_all(exp.Anonymous, exp.Func):
        name = (fn.name if isinstance(fn, exp.Anonymous) else fn.sql_name()).lower()
        if name in _FORBIDDEN_FUNCS:
            return GuardResult.deny(f"function {name}() is not allowed", kind=kind)
    if isinstance(stmt, exp.Select) and stmt.args.get("into"):
        return GuardResult.deny("SELECT ... INTO writes a table; use CREATE TABLE ... AS in sandbox", kind=kind)

    writes = [n for n in stmt.walk() if isinstance(n, _WRITE_NODES)]
    if mode == "readonly":
        if writes or not isinstance(stmt, _READ_ROOTS):
            return GuardResult.deny(f"read-only tool: '{kind}' statements are not allowed (only SELECT, WITH, "
                                    f"DESCRIBE, SHOW, EXPLAIN)", kind=kind)
        return GuardResult(allowed=True, kind=kind)

    # sandbox mode
    if not isinstance(stmt, _READ_ROOTS + _WRITE_NODES):
        return GuardResult.deny(f"statement type '{kind}' is not allowed", kind=kind)
    targets = []
    for node in writes:
        if isinstance(node, (exp.Create, exp.Drop)):
            k = (node.args.get("kind") or "").upper()
            if k not in _CREATE_KINDS:
                return GuardResult.deny(f"{type(node).__name__} {k or '?'} is not allowed; only TABLE and VIEW",
                                        kind=kind)
        found = _write_targets(node)
        if found is None:
            return GuardResult.deny(f"could not determine the target of {type(node).__name__} (fail closed)",
                                    kind=kind)
        for t in found:
            if not _in_sandbox(t):
                return GuardResult.deny(f"write target '{_qualified(t)}' is outside the sandbox. Writes must target "
                                        f"{config.CATALOG}.sandbox.<name>, fully qualified.", kind=kind,
                                        targets=[_qualified(t)])
            targets.append(_qualified(t))
    return GuardResult(allowed=True, kind=kind, targets=targets)


def check_target(name: str) -> GuardResult:
    """A comment/tag target: <catalog>.sandbox.<table> or <catalog>.sandbox.<table>.<column>."""
    parts = [p.strip("`").lower() for p in name.split(".")]
    ok = len(parts) in (3, 4) and parts[0] == config.CATALOG.lower() and parts[1] == "sandbox" and all(
        re.fullmatch(r"[a-z_][a-z0-9_]*", p) for p in parts)
    return GuardResult(allowed=True, targets=[".".join(parts)]) if ok else GuardResult.deny(
        f"docs target '{name}' must be {config.CATALOG}.sandbox.<table>[.<column>]")


# ----------------------------------------------------------------------------------------------- pipeline files
PIPELINE_FOLDERS = {"analyst", "bronze", "silver"}  # dev pipeline folders the agent may write
_FILE_NAME = re.compile(r"[a-z][a-z0-9_]{0,63}\.sql")
_CREATE = re.compile(r"^\s*CREATE\s+(?:OR\s+REFRESH\s+)?(STREAMING\s+TABLE|MATERIALIZED\s+VIEW|TEMPORARY\s+VIEW|VIEW)"
                     r"\s+([`\w.${}]+)", re.I)
_EXPECT = re.compile(r"CONSTRAINT\s+(\w+)\s+EXPECT\s*\(", re.I)


def _strip_comments(sql: str) -> str:
    sql = re.sub(r"/\*.*?\*/", " ", sql, flags=re.S)
    return re.sub(r"--[^\n]*", "", sql)


def _balanced(text: str, start: int) -> tuple[str, int]:
    """Return the text inside the parenthesis opening at text[start] and the index after its close."""
    depth, i, quote = 0, start, None
    while i < len(text):
        ch = text[i]
        if quote:
            if ch == quote:
                quote = None
        elif ch in "'\"`":
            quote = ch
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                return text[start + 1:i], i + 1
        i += 1
    raise ValueError("unbalanced parentheses")


def _query_start(text: str) -> int:
    """Index of the defining query: the first top-level 'AS SELECT' / 'AS WITH' outside quotes and parens."""
    depth, quote = 0, None
    for i, ch in enumerate(text):
        if quote:
            if ch == quote:
                quote = None
            continue
        if ch in "'\"`":
            quote = ch
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        elif depth == 0 and re.match(r"\bAS\s+(SELECT|WITH)\b", text[i:i + 12], re.I) and (
                i == 0 or not (text[i - 1].isalnum() or text[i - 1] == "_")):
            return i + 2
    raise ValueError("no top-level 'AS SELECT' / 'AS WITH' found")


def check_pipeline_file(file_name: str, folder: str, sql: str) -> GuardResult:
    """Validate one dev-pipeline dataset file before it is written. Lakeflow syntax (CREATE OR REFRESH, EXPECT,
    STREAM) is not parseable by sqlglot, so the structure is checked by pattern and the query by check_sql."""
    if folder not in PIPELINE_FOLDERS:
        return GuardResult.deny(f"folder '{folder}' is not writable; allowed: {sorted(PIPELINE_FOLDERS)}")
    if not _FILE_NAME.fullmatch(file_name):
        return GuardResult.deny(f"file name '{file_name}' must match {_FILE_NAME.pattern} (no paths)")
    text = _strip_comments(sql).strip().rstrip(";").strip()
    if ";" in re.sub(r"'(?:[^']|'')*'", "''", text):
        return GuardResult.deny("exactly one dataset definition per file")
    m = _CREATE.match(text)
    if not m:
        return GuardResult.deny("file must start with CREATE OR REFRESH STREAMING TABLE | MATERIALIZED VIEW <name>")
    name = m.group(2).strip("`")
    if folder == "analyst" and "${" in text:
        return GuardResult.deny("analyst files may not use ${...} pipeline parameters")
    parts = name.lower().split(".")
    placeholder_ok = folder != "analyst" and len(parts) == 2 and parts[0] in ("${bronze}", "${silver}")
    if not (len(parts) == 1 or placeholder_ok or
            (len(parts) == 3 and parts[0] == config.CATALOG.lower() and parts[1] == "sandbox")):
        return GuardResult.deny(f"dataset '{name}' must be unqualified (published to the dev pipeline's sandbox) "
                                f"or {config.CATALOG}.sandbox.<name>")
    for em in _EXPECT.finditer(text):
        expr, _ = _balanced(text, em.end() - 1)
        try:
            parsed = sqlglot.parse_one(f"SELECT 1 WHERE {expr}", read="databricks")
        except sqlglot.errors.SqlglotError:
            return GuardResult.deny(f"expectation {em.group(1)} does not parse: {expr[:80]}")
        if any(parsed.find_all(exp.Subquery)):
            return GuardResult.deny(f"expectation {em.group(1)} may not contain a subquery")
    try:
        query = text[_query_start(text):]
    except ValueError as e:
        return GuardResult.deny(str(e))
    for path in re.findall(r"read_files\s*\(\s*'([^']*)'", query, re.I):
        # ${source_path}/${zones_path} are set in the dev pipeline's configuration by setup (sandbox volumes).
        if not path.startswith(f"/Volumes/{config.CATALOG}/sandbox/") and path not in ("${source_path}",
                                                                                         "${zones_path}"):
            return GuardResult.deny(f"read_files path '{path}' is outside the sandbox volumes")
    # Make the Lakeflow-only parts plain SQL so the query can go through the read-only check.
    query = re.sub(r"\bSTREAM\s*\(\s*([^()]+?)\s*\)", r"\1", query, flags=re.I)
    query = re.sub(r"\bSTREAM\s+", "", query, flags=re.I)
    query = re.sub(r"\$\{(\w+)\}", r"\1", query)
    inner = check_sql(query, "readonly")
    if not inner.allowed:
        return GuardResult.deny(f"defining query rejected: {inner.reason}")
    return GuardResult(allowed=True, kind=m.group(1).upper(), targets=[name.lower()])
