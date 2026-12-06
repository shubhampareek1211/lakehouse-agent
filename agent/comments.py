"""Column comments on the materialized table (review of build_1206_190248_04802d).

Lakeflow accepted `col COMMENT '...'` in the dataset's column list but did not apply it: the dev and prod tables of
that run had 0 of 6 column comments, while docs_coverage (which reads the artifacts) passed. So after each pipeline
update, code sets every comment with ALTER ... ALTER COLUMN and then reads the table back to verify. The slow tier
does this on the dev table (as agent-sp) and turns a mismatch into a failed check; promote does it on gold (as
promoter-sp).

Names are re-checked against IDENT and comment text goes through render._lit (Spark string escaping).
"""
from agent.artifacts import IDENT, BuildArtifacts
from agent.render import _lit


def comment_statements(art: BuildArtifacts, table: str) -> list[str]:
    out = []
    for col, text in art.column_comments.items():
        if not IDENT.fullmatch(str(col)) or not text.strip():
            continue
        out.append(f"ALTER MATERIALIZED VIEW {table} ALTER COLUMN {col} COMMENT {_lit(text.strip())}")
    return out


def table_column_comments(db, table: str) -> dict[str, str]:
    """{column: comment} as the table reports it (DESCRIBE TABLE, up to the first '#' section)."""
    r = db.sql(f"DESCRIBE TABLE {table}", max_rows=500, raise_on_error=False)
    if r.error:
        raise RuntimeError(r.error)
    out = {}
    for row in r.rows:
        name = (row[0] or "").strip()
        if not name or name.startswith("#"):
            break
        out[name.lower()] = (row[2] or "") if len(row) > 2 else ""
    return out


def apply_and_verify(db, table: str, art: BuildArtifacts) -> tuple[bool, str]:
    """Set every column comment on `table`, then read them back. (ok, details)."""
    errors = []
    for stmt in comment_statements(art, table):
        r = db.sql(stmt, max_rows=1, raise_on_error=False)
        if r.error:
            errors.append(r.error[:200])
    try:
        actual = table_column_comments(db, table)
    except RuntimeError as e:
        return False, f"could not read back column comments of {table}: {str(e)[:300]}"
    want = {c.lower(): t.strip() for c, t in art.column_comments.items() if t.strip()}
    wrong = sorted(c for c, t in want.items() if actual.get(c, "").strip() != t)
    ok = not wrong and not errors
    details = (f"{len(want) - len(wrong)} of {len(want)} column comments are set on {table}"
               + (f"; missing or different: {wrong}" if wrong else "")
               + (f"; errors: {' | '.join(errors)[:600]}" if errors else ""))
    return ok, details
