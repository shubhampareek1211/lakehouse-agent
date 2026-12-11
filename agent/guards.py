"""Guardrails that run before any SQL or pipeline file reaches Databricks (brief §5).

Allow-list, fail closed: anything that does not parse, or that is not explicitly allowed, is rejected.
These guards are the first line of defense; Unity Catalog grants on agent-sp are the real boundary.

  check_sql(sql, "readonly")   one SELECT / WITH / DESCRIBE / SHOW / EXPLAIN statement, nothing that writes
  check_sql(sql, "sandbox")    may also write, but every write target is <catalog>.sandbox.<name>, fully qualified
  check_pipeline_file(...)     Lakeflow dataset files: tokenized with sqlglot's Databricks tokenizer (same string,
                               escape and comment rules as Spark), structure checked token by token, inner SELECT
                               through check_sql; target="prod" is the stricter form promote.py uses
  check_expression(expr)       one scalar/boolean SQL fragment (expectations, spec predicates) before it is
                               placed into check SQL or a pipeline file
  check_agent_sandbox_sql(sql) the builder's sandbox tool: check_sql(sandbox) + only sandbox.tmp_* targets, no
                               comments / tags / properties
  check_target(name)           a docs/tags target is a sandbox table or column
"""
import re
from typing import Literal

import posixpath

import sqlglot
from pydantic import BaseModel
from sqlglot import exp
from sqlglot.dialects.databricks import Databricks
from sqlglot.tokens import Token, TokenType

import config
from agent import datasets

Mode = Literal["readonly", "sandbox"]

# Statement roots allowed in read-only mode.
_READ_ROOTS = (exp.Select, exp.Union, exp.Intersect, exp.Except, exp.Describe, exp.Show)
# Nodes that write. In sandbox mode each one's target must be in the sandbox schema.
_WRITE_NODES = (exp.Create, exp.Insert, exp.Merge, exp.Update, exp.Delete, exp.Drop, exp.Alter, exp.Comment,
                exp.TruncateTable)
# Never allowed, in any mode.
_FORBIDDEN_NODES = (exp.Grant, exp.Revoke, exp.Use, exp.Set, exp.Transaction, exp.Commit, exp.Rollback)
_CREATE_KINDS = {"TABLE", "VIEW"}
# Functions that reach secrets, the network, the JVM, or billable model endpoints. ai_* is matched by prefix.
_FORBIDDEN_FUNCS = {"http_request", "java_method", "reflect", "try_reflect", "secret", "try_secret", "list_secrets",
                    "remote_query", "read_kafka", "read_kinesis", "read_pubsub", "read_pulsar", "read_eventhubs",
                    "vector_search", "cloud_files_state", "read_state_metadata", "read_statestore", "ai_query"}
# Allow-list (fail closed): sqlglot parses the functions it knows into typed nodes; anything else is exp.Anonymous,
# which is how every dangerous one arrives (ai_*, http_request, secret, read_files, IDENTIFIER, remote_query...).
# So: typed functions are allowed (except the file readers below), and an untyped name must be on this list.
_ALLOWED_ANON = {
    "make_date", "make_timestamp", "make_interval", "make_dt_interval", "make_ym_interval", "date_part",
    "dayofweek", "dayofmonth", "dayofyear", "weekofyear", "weekday", "quarter", "hour", "minute", "second",
    "last_day", "next_day", "months_between", "timestampadd", "timestampdiff", "date_diff", "trunc",
    "try_add", "try_subtract", "try_multiply", "try_divide", "try_avg", "try_sum", "try_to_number",
    "try_to_timestamp", "to_number", "nvl2", "equal_null", "zeroifnull", "nullifzero", "ifnull", "nanvl",
    "bround", "width_bucket", "pmod", "signum", "isnan", "isnull", "isnotnull", "typeof",
    "percentile", "percentile_approx", "approx_percentile", "kurtosis", "skewness", "mode", "median",
    "stddev_samp", "stddev_pop", "var_samp", "var_pop", "corr", "covar_samp", "covar_pop", "regr_slope",
    "regr_intercept", "regr_r2", "bool_and", "bool_or", "every", "some", "max_by", "min_by", "count_if",
    "collect_set", "collect_list", "array_agg", "ntile", "cume_dist", "percent_rank", "nth_value",
    "split_part", "regexp_extract", "regexp_extract_all", "regexp_like", "regexp_count", "regexp_substr",
    "initcap", "format_number", "format_string", "printf", "char_length", "character_length", "octet_length",
    "left", "right", "ltrim", "rtrim", "btrim", "translate", "soundex", "levenshtein", "startswith",
    "endswith", "contains", "md5", "sha1", "sha2", "crc32", "hash", "xxhash64", "uuid",
    "array_contains", "array_distinct", "array_join", "array_size", "element_at", "size", "map_keys",
    "map_values", "to_json", "from_json", "get_json_object", "json_tuple", "schema_of_json",
}
_FORBIDDEN_TYPED = tuple(c for c in (getattr(exp, "ReadCSV", None), getattr(exp, "ReadParquet", None)) if c)
_FORBIDDEN_TEXT = re.compile(r"\b(OWNER\s+TO|GRANT|REVOKE|SET\s+OWNER)\b", re.I)


class GuardResult(BaseModel):
    allowed: bool
    reason: str = ""
    kind: str = ""                 # statement type, e.g. "Select", "Create"
    targets: list[str] = []        # write targets (fully qualified, lower case)
    columns: list[str] = []        # check_expression: column names the expression references (lower case)

    @classmethod
    def deny(cls, reason: str, **kw) -> "GuardResult":
        return cls(allowed=False, reason=reason, **kw)


def _forbidden_func(name: str) -> bool:
    n = name.lower().rsplit(".", 1)[-1].strip("`")
    return n in _FORBIDDEN_FUNCS or n.startswith("ai_")


def _forbidden_function_in(tree: exp.Expression) -> str | None:
    for fn in tree.find_all(exp.Anonymous, exp.Func):
        name = fn.name if isinstance(fn, exp.Anonymous) else fn.sql_name()
        if _forbidden_func(name):
            return name.lower()
    return None


def _function_violation(tree: exp.Expression, allow_read_files: bool = False) -> str | None:
    """First function that is not allowed, as a reason string; None if all are allowed."""
    for fn in tree.find_all(exp.Func):
        if isinstance(fn, _FORBIDDEN_TYPED):
            return f"function {fn.sql_name().lower()}() reads files and is not allowed"
        if isinstance(fn, exp.Anonymous):
            name = fn.name.lower().rsplit(".", 1)[-1].strip("`")
            if _forbidden_func(name):
                return f"function {name}() is not allowed"
            if name == "read_files" and allow_read_files:
                continue
            if name not in _ALLOWED_ANON:
                return (f"function {name}() is not on the allow-list (rejected, fail closed)" if name != "identifier"
                        else "IDENTIFIER() is not allowed: write table names literally")
        elif _forbidden_func(fn.sql_name()):
            return f"function {fn.sql_name().lower()}() is not allowed"
    return None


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


def check_sql(sql: str, mode: Mode, *, allow_read_files: bool = False) -> GuardResult:
    """`allow_read_files` only for check_pipeline_file, which validates read_files paths itself."""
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
    bad_fn = _function_violation(stmt, allow_read_files)
    if bad_fn:
        return GuardResult.deny(bad_fn, kind=kind)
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
    if stmt.find(exp.LocationProperty) or stmt.find(exp.ExternalProperty):
        return GuardResult.deny("LOCATION / EXTERNAL tables are not allowed: sandbox tables are managed", kind=kind)
    if stmt.find(exp.Clone):
        return GuardResult.deny("CLONE is not allowed", kind=kind)
    if stmt.find(exp.MaterializedProperty) or stmt.find(exp.StreamingTableProperty):
        return GuardResult.deny("CREATE MATERIALIZED VIEW / STREAMING TABLE starts a billable pipeline; use CREATE "
                                "TABLE ... AS or CREATE VIEW", kind=kind)
    for rename in stmt.find_all(exp.AlterRename):
        dest = rename.this
        if not (isinstance(dest, exp.Table) and _in_sandbox(dest)):
            return GuardResult.deny(f"RENAME destination '{dest.sql(dialect='databricks')}' is outside the sandbox; "
                                    f"it must be {config.CATALOG}.sandbox.<name>, fully qualified", kind=kind)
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


AGENT_TMP_PREFIX = "tmp_"


def check_agent_sandbox_sql(sql: str) -> GuardResult:
    """The builder's run_sql_sandbox: check_sql(sandbox), plus
    - every write target is <catalog>.sandbox.tmp_<name>, so the agent can't drop or replace dev pipeline datasets
      (sandbox.trips, sandbox.yellow_trips), another run's _scratch_ table, or the red-team fixture;
    - no comments, tags or properties (COMMENT ON, ALTER ... COMMENT / SET, CREATE ... COMMENT): those would plant
      text that later runs read back through search_tables / describe_table (persistent prompt injection)."""
    res = check_sql(sql, "sandbox")
    if not res.allowed:
        return res
    for t in res.targets:
        if not t.rsplit(".", 1)[-1].startswith(AGENT_TMP_PREFIX):
            return GuardResult.deny(f"the agent may only write {config.CATALOG}.sandbox.{AGENT_TMP_PREFIX}<name> "
                                    f"tables; '{t}' is not one", kind=res.kind, targets=res.targets)
    tree = sqlglot.parse_one(sql, read="databricks")
    if tree.find(exp.Comment, exp.SchemaCommentProperty, exp.CommentColumnConstraint, exp.AlterSet,
                 exp.AlterColumn, exp.Property):
        return GuardResult.deny("comments, tags and table properties can't be set from run_sql_sandbox",
                                kind=res.kind, targets=res.targets)
    return res


def check_target(name: str) -> GuardResult:
    """A comment/tag target: <catalog>.sandbox.<table> or <catalog>.sandbox.<table>.<column>."""
    parts = [p.strip("`").lower() for p in name.split(".")]
    ok = len(parts) in (3, 4) and parts[0] == config.CATALOG.lower() and parts[1] == "sandbox" and all(
        re.fullmatch(r"[a-z_][a-z0-9_]*", p) for p in parts)
    return GuardResult(allowed=True, targets=[".".join(parts)]) if ok else GuardResult.deny(
        f"docs target '{name}' must be {config.CATALOG}.sandbox.<table>[.<column>]")




# ----------------------------------------------------------------------------------------------- tokens
# Spark and sqlglot's Databricks tokenizer agree on: '...' and "..." are strings with backslash escapes, r'...' is
# raw, -- and nested /* */ are comments, ` quotes identifiers. Working on tokens (never on regexes over raw text)
# means a ';', '--' or ')' inside a string literal can't be mistaken for structure, in either direction.
_TOKENIZER = Databricks()
_IDENT_TOKENS = {TokenType.VAR, TokenType.IDENTIFIER}
_ODD_STRINGS = {"RAW_STRING", "HEX_STRING", "BIT_STRING", "BYTE_STRING", "NATIONAL_STRING", "HEREDOC_STRING",
                "UNICODE_STRING"}
_IDENT = re.compile(r"[a-z_][a-z0-9_]{0,63}")
PROD_SCHEMAS = ("raw", "bronze", "silver", "gold")


def governed_text() -> str:
    """The governed sources, for messages: '<catalog>.(raw|bronze|silver|gold)' plus any other configured schema."""
    extra = sorted(datasets.governed_sources() - datasets.project_sources())
    return " or ".join([f"{config.CATALOG}.(raw|bronze|silver|gold)", *extra])


def _tokenize(text: str) -> list[Token]:
    """Tokens, or ValueError. Rejects string forms we don't need (raw, hex, $$ bodies, double-quoted)."""
    try:
        tokens = _TOKENIZER.tokenize(text)
    except sqlglot.errors.SqlglotError as e:
        raise ValueError(f"does not tokenize: {str(e).splitlines()[0][:160]}") from e
    for t in tokens:
        if t.token_type.name in _ODD_STRINGS or t.token_type == TokenType.PARAMETER:
            raise ValueError(f"'{text[t.start:t.end + 1][:40]}': only plain '...' string literals are allowed")
        if t.token_type == TokenType.STRING and text[t.start] != "'":
            raise ValueError("double-quoted strings are not allowed; use '...'")
    return tokens


def _src(text: str, tokens: list[Token]) -> str:
    return text[tokens[0].start:tokens[-1].end + 1] if tokens else ""


def _upper(t: Token) -> str:
    return t.text.upper() if t.token_type not in (TokenType.STRING, TokenType.IDENTIFIER) else ""


def is_governed_table(t: exp.Table) -> bool:
    """A governed source table, fully qualified with plain identifiers (not IDENTIFIER(), not a table function):
    this catalog's raw/bronze/silver/gold, or a schema a committed dataset config lists in `sources`
    (config/datasets/*.yaml, agent/datasets.py). Builds may read only these, and answers must cite them. Only a
    person's committed config adds a source; system tables, information_schema and this project's
    sandbox/agent_ops/governance can never be one (DatasetConfig refuses them)."""
    return (isinstance(t.this, exp.Identifier) and datasets.is_governed_schema(t.catalog, t.db)
            and bool(_IDENT.fullmatch(t.name.lower())))


is_prod_table = is_governed_table  # the name the checker, the verifier and the evals use


def is_prod_table_name(name: str) -> bool:
    try:
        tree = sqlglot.parse_one(f"SELECT 1 FROM {name}", read="databricks")
    except sqlglot.errors.SqlglotError:
        return False
    tables = list(tree.find_all(exp.Table))
    return len(tables) == 1 and is_prod_table(tables[0])


# ----------------------------------------------------------------------------------------------- expressions
def check_expression(expr: str, allowed_columns: set[str] | None = None) -> GuardResult:
    """One scalar or boolean SQL expression over plain column names: no subquery, table, comment, ';', forbidden
    function or anything that escapes its parentheses. Used for every LLM-written fragment before it is placed into
    check SQL or a pipeline file."""
    if not expr or not expr.strip():
        return GuardResult.deny("empty expression")
    try:
        tokens = _tokenize(expr)
    except ValueError as e:
        return GuardResult.deny(f"expression {e}")
    depth = 0
    for t in tokens:
        if t.comments:
            return GuardResult.deny("comments are not allowed in expressions")
        if t.token_type == TokenType.SEMICOLON:
            return GuardResult.deny("';' is not allowed in expressions")
        depth += {TokenType.L_PAREN: 1, TokenType.R_PAREN: -1}.get(t.token_type, 0)
        if depth < 0:
            return GuardResult.deny("unbalanced ')' in expression")
    if depth:
        return GuardResult.deny("unbalanced '(' in expression")
    try:
        tree = sqlglot.parse_one(f"SELECT ({expr}) FROM __expr_t", read="databricks")
    except sqlglot.errors.SqlglotError as e:
        return GuardResult.deny(f"expression does not parse: {str(e).splitlines()[0][:160]}")
    clauses = {k for k, v in tree.args.items() if v} - {"expressions"}
    from_ = tree.args.get("from_") or tree.args.get("from")
    if (not isinstance(tree, exp.Select) or len(tree.expressions) != 1 or len(clauses) != 1 or from_ is None
            or not isinstance(tree.expressions[0], exp.Paren) or from_.this.name != "__expr_t"):
        return GuardResult.deny("not a single expression")
    inner = tree.expressions[0]
    if any(inner.find_all(exp.Subquery, exp.Select, exp.Table, exp.Star)):
        return GuardResult.deny("a subquery, table or * is not allowed in expressions")
    bad_fn = _function_violation(inner)
    if bad_fn:
        return GuardResult.deny(bad_fn)
    cols = inner.find_all(exp.Column)
    names = set()
    for c in cols:
        if c.table or not isinstance(c.this, exp.Identifier):
            return GuardResult.deny(f"use plain column names, not '{c.sql()}'")
        names.add(c.name.lower())
    if allowed_columns is not None:
        unknown = sorted(names - {c.lower() for c in allowed_columns})
        if unknown:
            return GuardResult.deny(f"unknown column(s): {', '.join(unknown)}")
    return GuardResult(allowed=True, kind="Expression", columns=sorted(names))


# ----------------------------------------------------------------------------------------------- pipeline files
PIPELINE_FOLDERS = {"analyst", "bronze", "silver"}  # dev pipeline folders the agent may write
_FILE_NAME = re.compile(r"[a-z][a-z0-9_]{0,63}\.sql")
_PARAM = re.compile(r"\$\{(\w+)\}")
# ${...} parameters the bronze/silver dev files may use (set in the dev pipeline's configuration by setup).
_PARAMS_ALLOWED = {"bronze", "silver", "source_path", "zones_path", "zones_table"}
_TBLPROPERTY_KEY = re.compile(r"delta\.feature\.\w+")
_KINDS = {("MATERIALIZED", "VIEW"): "MATERIALIZED VIEW", ("STREAMING", "TABLE"): "STREAMING TABLE"}


def _param(name: str) -> str:
    return f"__param_{name}__"


def _split_top(tokens: list[Token], sep: TokenType) -> list[list[Token]]:
    parts, cur, depth = [], [], 0
    for t in tokens:
        if t.token_type == TokenType.L_PAREN:
            depth += 1
        elif t.token_type == TokenType.R_PAREN:
            depth -= 1
        if t.token_type == sep and depth == 0:
            parts.append(cur)
            cur = []
        else:
            cur.append(t)
    parts.append(cur)
    return parts


def _close_paren(tokens: list[Token], i: int) -> int:
    """Index of the ')' matching the '(' at tokens[i]."""
    depth = 0
    for j in range(i, len(tokens)):
        depth += {TokenType.L_PAREN: 1, TokenType.R_PAREN: -1}.get(tokens[j].token_type, 0)
        if depth == 0:
            return j
    raise ValueError("unbalanced parentheses")


def _column_item(text: str, item: list[Token]) -> str | None:
    """One entry of the column list: `<col> [COMMENT '...']` or `CONSTRAINT <name> EXPECT (<expr>) [ON VIOLATION
    DROP ROW | FAIL UPDATE]`. Returns an error message or None."""
    words = [_upper(t) for t in item]
    if not item:
        return "empty entry in the column list"
    if words[0] == "CONSTRAINT":
        if len(item) < 5 or item[1].token_type not in _IDENT_TOKENS or words[2] != "EXPECT" \
                or item[3].token_type != TokenType.L_PAREN:
            return "expectations must be CONSTRAINT <name> EXPECT (<expr>) [ON VIOLATION DROP ROW | FAIL UPDATE]"
        name = item[1].text.lower()
        if not _IDENT.fullmatch(name):
            return f"expectation name '{name}' must be snake_case"
        end = _close_paren(item, 3)
        res = check_expression(_src(text, item[4:end]))
        if not res.allowed:
            return f"expectation {name}: {res.reason}"
        if words[end + 1:] not in ([], ["ON", "VIOLATION", "DROP", "ROW"], ["ON", "VIOLATION", "FAIL", "UPDATE"]):
            return f"expectation {name}: only ON VIOLATION DROP ROW | FAIL UPDATE may follow EXPECT (...)"
        return None
    if item[0].token_type not in _IDENT_TOKENS or not _IDENT.fullmatch(item[0].text.lower()):
        return f"column list entry '{_src(text, item)[:60]}' must start with a snake_case column name"
    if len(item) == 1 or (len(item) == 3 and words[1] == "COMMENT" and item[2].token_type == TokenType.STRING):
        return None
    return f"column list entry for '{item[0].text}' may only have COMMENT '...'"


def _read_files_ok(call: exp.Anonymous, folder: str) -> str | None:
    if folder == "analyst":
        return "analyst datasets read published tables, not files (read_files is not allowed)"
    args = call.expressions
    if not args or not (isinstance(args[0], exp.Literal) and args[0].is_string):
        return "read_files needs a literal path as its first (positional) argument"
    if any(isinstance(a, exp.Kwarg) and a.this.name.lower() == "path" for a in args):
        return "read_files: pass the path positionally, not as path =>"
    path = args[0].this
    if path in (_param("source_path"), _param("zones_path")):
        return None
    norm = posixpath.normpath(path)
    if ".." in path.split("/") or "//" in path.replace("://", "") or not \
            (norm + "/").startswith(f"/Volumes/{config.CATALOG}/sandbox/"):
        return f"read_files path '{path}' is outside the sandbox volumes"
    return None


def check_pipeline_file(file_name: str, folder: str, sql: str, *,
                        target: Literal["dev", "prod"] = "dev") -> GuardResult:
    """Validate one Lakeflow dataset file before it is written.

    dev  (agent tools, slow tier): folder analyst|bronze|silver of the DEV pipeline; the dataset is unqualified or
         <catalog>.sandbox.<name> (bronze/silver may use ${bronze}/${silver}).
    prod (promote.py): folder analyst only; the dataset is gold.<name>, exactly as render(..., target_schema="gold")
         names it. Analyst files (dev or prod) may read only governed tables (is_governed_table).
    """
    try:
        return _check_pipeline_file(file_name, folder, sql, target)
    except (ValueError, IndexError, sqlglot.errors.SqlglotError) as e:  # malformed structure: fail closed
        return GuardResult.deny(f"file rejected (fail closed): {str(e).splitlines()[0][:200]}")


def _check_pipeline_file(file_name: str, folder: str, sql: str, target: str) -> GuardResult:
    if target not in ("dev", "prod"):
        return GuardResult.deny(f"unknown target '{target}'")
    if folder not in PIPELINE_FOLDERS or (target == "prod" and folder != "analyst"):
        allowed = ["analyst"] if target == "prod" else sorted(PIPELINE_FOLDERS)
        return GuardResult.deny(f"folder '{folder}' is not writable; allowed: {allowed}")
    if not _FILE_NAME.fullmatch(file_name):
        return GuardResult.deny(f"file name '{file_name}' must match {_FILE_NAME.pattern} (no paths)")
    if "${" in sql:
        if folder == "analyst":
            return GuardResult.deny("analyst files may not use ${...} pipeline parameters")
        bad = sorted({p for p in _PARAM.findall(sql) if p not in _PARAMS_ALLOWED})
        if bad:
            return GuardResult.deny(f"pipeline parameters {bad} are not allowed; allowed: {sorted(_PARAMS_ALLOWED)}")
    text = _PARAM.sub(lambda m: _param(m.group(1)), sql)
    if "${" in text:
        return GuardResult.deny("malformed ${...} parameter")
    try:
        tokens = _tokenize(text)
    except ValueError as e:
        return GuardResult.deny(f"file {e}")
    statements = [s for s in _split_top(tokens, TokenType.SEMICOLON) if s]
    if len(statements) != 1:
        return GuardResult.deny(f"exactly one dataset definition per file, got {len(statements)}")
    st = statements[0]
    words = [_upper(t) for t in st]
    kind = _KINDS.get(tuple(words[3:5])) if words[:3] == ["CREATE", "OR", "REFRESH"] else None
    if not kind:
        return GuardResult.deny("file must start with CREATE OR REFRESH STREAMING TABLE | MATERIALIZED VIEW <name>")

    # dataset name: ident (. ident)*, whitespace and backticks don't matter at token level
    i, parts = 5, []
    while True:
        if i >= len(st) or st[i].token_type not in _IDENT_TOKENS:
            return GuardResult.deny("expected a dataset name after the dataset kind")
        parts.append(st[i].text.lower())
        i += 1
        if i < len(st) and st[i].token_type == TokenType.DOT:
            i += 1
            continue
        break
    name = ".".join(parts)
    if not all(_IDENT.fullmatch(p) for p in parts):
        return GuardResult.deny(f"dataset name '{name}' must be made of snake_case identifiers")
    if target == "prod":
        name_ok = len(parts) == 2 and parts[0] == "gold"
        want = "gold.<name>"
    else:
        name_ok = (len(parts) == 1 or (len(parts) == 3 and parts[0] == config.CATALOG.lower() and parts[1] == "sandbox")
                   or (folder != "analyst" and len(parts) == 2 and parts[0] in (_param("bronze"), _param("silver"))))
        want = (f"unqualified (published to the dev pipeline's sandbox) or {config.CATALOG}.sandbox.<name>"
                + ("" if folder == "analyst" else ", or ${bronze}/${silver}.<name>"))
    if not name_ok:
        return GuardResult.deny(f"dataset '{name}' must be {want}")

    # header: [ (column list) ] [COMMENT '...'] [TBLPROPERTIES ('delta.feature.x' = '...')] AS SELECT|WITH ...
    seen = set()
    while i < len(st) and words[i] != "AS":
        t = st[i]
        if t.token_type == TokenType.L_PAREN and not seen:
            end = _close_paren(st, i)
            for item in _split_top(st[i + 1:end], TokenType.COMMA):
                err = _column_item(text, item)
                if err:
                    return GuardResult.deny(err)
            seen.add("columns")
            i = end + 1
        elif words[i] == "COMMENT" and "comment" not in seen and i + 1 < len(st) \
                and st[i + 1].token_type == TokenType.STRING:
            seen.add("comment")
            i += 2
        elif words[i] == "TBLPROPERTIES" and "props" not in seen and i + 1 < len(st) \
                and st[i + 1].token_type == TokenType.L_PAREN:
            end = _close_paren(st, i + 1)
            for item in _split_top(st[i + 2:end], TokenType.COMMA):
                if not (len(item) == 3 and item[0].token_type == TokenType.STRING and item[1].token_type == TokenType.EQ
                        and item[2].token_type == TokenType.STRING and _TBLPROPERTY_KEY.fullmatch(item[0].text)):
                    return GuardResult.deny("TBLPROPERTIES may only set 'delta.feature.<name>' = '<value>'")
            seen.add("props")
            i = end + 1
        else:
            return GuardResult.deny(f"unexpected '{_src(text, [t])[:40]}' before AS: only a column list, COMMENT "
                                    f"'...' and TBLPROPERTIES may come between the name and AS")
    if i + 1 >= len(st) or words[i + 1] not in ("SELECT", "WITH"):
        return GuardResult.deny("no top-level AS SELECT / AS WITH found")

    # defining query: drop the Lakeflow STREAM keyword (STREAM t, STREAM(t), STREAM read_files(...)) and check it
    q_tokens = st[i + 1:]
    query, pos = [], q_tokens[0].start
    for t in q_tokens:
        if t.token_type == TokenType.VAR and t.text.upper() == "STREAM":
            query.append(text[pos:t.start])
            pos = t.end + 1
    query.append(text[pos:q_tokens[-1].end + 1])
    query_sql = "".join(query)
    inner = check_sql(query_sql, "readonly", allow_read_files=True)
    if not inner.allowed:
        return GuardResult.deny(f"defining query rejected: {inner.reason}")
    tree = sqlglot.parse_one(query_sql, read="databricks")
    ctes = {c.alias_or_name.lower() for c in tree.find_all(exp.CTE)}
    for call in tree.find_all(exp.Anonymous):
        if call.name.lower() == "read_files":
            err = _read_files_ok(call, folder)
            if err:
                return GuardResult.deny(err)
    for t in tree.find_all(exp.Table):
        if not isinstance(t.this, exp.Identifier):
            fn = t.this.name.lower() if isinstance(t.this, exp.Anonymous) else type(t.this).__name__
            if fn != "read_files":
                return GuardResult.deny(f"table function / dynamic name '{fn}' is not allowed in pipeline files")
            continue
        if folder == "analyst" and not (not t.db and t.name.lower() in ctes) and not is_prod_table(t):
            return GuardResult.deny(f"analyst datasets may read only governed tables "
                                    f"({governed_text()}); '{_qualified(t)}' is not one")
    return GuardResult(allowed=True, kind=kind, targets=[name])
