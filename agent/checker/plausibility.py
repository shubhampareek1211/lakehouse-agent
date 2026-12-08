"""Plausibility evidence, computed by code (review of build_1206_190248_04802d).

That run was correct to the letter and still misleading: avg_fare_per_mile = sum(fare) / sum(distance) was
dominated by a few hundred trips with impossible distances (up to 312,722 miles), so Staten Island showed $0.36 per
mile. Every check passed because none of them looked at whether values were believable. This module supplies that:

  column_tails      heavy upper tails of numeric columns: max far above p99 AND the rows above 10 x p99 carrying a
                    real share of the column's sum (so a sum, ratio of sums or average over it is distorted)
  spec_problems     before the analyst confirms: nulls_kept on a column with no NULLs (the check could never fail),
                    and heavy tails in source columns a definition uses that the spec doesn't handle
  source_value_tails / output_profile   informational fast-tier checks; the critic reads them in full

Column names reaching SQL here come from the database's own result columns or pass safe_ident.
"""
import re

import sqlglot
from sqlglot import exp

from agent.artifacts import BuildArtifacts, CheckResult
from agent.checker.constraints import (Runner, UnsafeFragment, _cols, _one, _row_filters, _src, base_tables,
                                       safe_ident)
from agent.spec import NotNullKept, RequestSpec

NUMERIC = re.compile(r"^(tinyint|smallint|int|integer|bigint|hugeint|long|short|byte|float|double|real|decimal|"
                     r"numeric|ubigint|uinteger|usmallint|utinyint)", re.I)
TAIL_RATIO = 50      # max more than 50 x p99 ...
TAIL_FACTOR = 10     # ... and rows above 10 x p99 ...
TAIL_SHARE = 0.01    # ... carry at least 1% of sum(column)
MAX_COLUMNS = 12


class Tail:
    def __init__(self, column: str, p99: float, max_: float, n_above: int, share: float, threshold: float):
        self.column, self.p99, self.max, self.n_above, self.share, self.threshold = \
            column, p99, max_, n_above, share, threshold

    def text(self) -> str:
        return (f"{self.column}: p99 {self.p99:,.4g}, max {self.max:,.6g}; {self.n_above:,} rows above "
                f"{self.threshold:,.4g} carry {100 * self.share:.1f}% of sum({self.column})")


def _plain(cols: list[str]) -> list[str]:
    out = []
    for c in cols:
        try:
            out.append(safe_ident(c))
        except UnsafeFragment:
            pass
    return out


def numeric_columns(runner: Runner, relation_sql: str, cols: list[str]) -> list[str]:
    """Which of `cols` (plain identifiers) are numeric in `relation_sql`, by typeof() on one row."""
    cols = _plain(cols)[:40]
    if not cols:
        return []
    r = runner.sql(f"SELECT {', '.join(f'typeof({c})' for c in cols)} FROM ({relation_sql}) AS _q LIMIT 1",
                   max_rows=1, raise_on_error=False)
    if getattr(r, "error", None) or not r.rows:
        return []
    return [c for c, t in zip(cols, r.rows[0]) if t and NUMERIC.match(str(t))]


def column_tails(runner: Runner, relation_sql: str, cols: list[str]) -> list[Tail]:
    """Heavy upper tails among numeric `cols` of `relation_sql`. Two queries: quantiles, then tail mass."""
    cols = numeric_columns(runner, relation_sql, cols)[:MAX_COLUMNS]
    if not cols:
        return []
    exprs = [f"percentile_approx({c}, 0.99), max({c})" for c in cols]
    row = _one(runner, f"SELECT {', '.join(exprs)} FROM ({relation_sql}) AS _q")
    candidates = []
    for i, c in enumerate(cols):
        p99, mx = row[2 * i], row[2 * i + 1]
        if p99 is None or mx is None:
            continue
        p99, mx = float(p99), float(mx)
        if p99 > 0 and mx > TAIL_RATIO * p99:
            candidates.append((c, p99, mx, TAIL_FACTOR * p99))
    if not candidates:
        return []
    exprs = [f"count_if({c} > {t!r}), sum(CASE WHEN {c} > {t!r} THEN {c} END), sum(CASE WHEN {c} > 0 THEN {c} END)"
             for c, _, _, t in candidates]
    row = _one(runner, f"SELECT {', '.join(exprs)} FROM ({relation_sql}) AS _q")
    tails = []
    for i, (c, p99, mx, t) in enumerate(candidates):
        n, tail_sum, pos_sum = row[3 * i: 3 * i + 3]
        share = float(tail_sum or 0) / float(pos_sum) if pos_sum else 0.0
        if share >= TAIL_SHARE:
            tails.append(Tail(c, p99, mx, int(n or 0), share, t))
    return tails


def _select_columns(art: BuildArtifacts) -> set[str]:
    try:
        tree = sqlglot.parse_one(art.select_sql, read="databricks")
    except sqlglot.errors.SqlglotError:
        return set()
    return {c.name.lower() for c in tree.find_all(exp.Column)}


def source_value_tails(runner: Runner, art: BuildArtifacts) -> CheckResult:
    """Informational: heavy tails in the src columns select_sql aggregates or projects."""
    name = "source_value_tails"
    rel = f"{_src(art)}SELECT * FROM src"
    try:
        used = [c for c in _cols(runner, rel) if c in _select_columns(art)]
        tails = column_tails(runner, rel, used)
    except RuntimeError as e:
        return CheckResult(name=name, passed=True, details=f"not computed: {str(e)[:300]}")
    if not tails:
        return CheckResult(name=name, passed=True,
                           details=f"no src column used by select_sql has an extreme upper tail (max > {TAIL_RATIO}x "
                                   f"p99 with the rows above {TAIL_FACTOR}x p99 carrying >= {100 * TAIL_SHARE:g}% of "
                                   f"its sum)")
    return CheckResult(name=name, passed=True,
                       details="WARNING heavy upper tail in src: " + "; ".join(t.text() for t in tails)
                               + ". Sums, ratios of sums and averages over these columns are dominated by those rows; "
                                 "unless the spec already handles them, exclude them in source_cte with an explicit "
                                 "bound and state it in table_comment.")


def output_profile(runner: Runner, scratch: str, out_cols: list[str], grain: list[str]) -> CheckResult:
    """Informational: per numeric output column, min / median / max and the grain values where min and max occur,
    so a reviewer can see e.g. 'avg_fare_per_mile min 0.36 at 2024-03-01 / Staten Island'."""
    name = "output_profile"
    try:
        keys = [g for g in _plain(grain) if g in out_cols]
        cols = [c for c in numeric_columns(runner, f"SELECT * FROM {scratch}", out_cols) if c not in keys]
        cols = cols[:MAX_COLUMNS]
        if not cols:
            return CheckResult(name=name, passed=True, details="no numeric output columns")
        key = (f"concat_ws(' / ', {', '.join(f'CAST({k} AS STRING)' for k in keys)})" if keys else "'(all)'")
        exprs = [f"min({c}), percentile_approx({c}, 0.5), max({c}), min_by({key}, {c}), max_by({key}, {c})"
                 for c in cols]
        row = _one(runner, f"SELECT {', '.join(exprs)} FROM {scratch}")
    except RuntimeError as e:
        return CheckResult(name=name, passed=True, details=f"not computed: {str(e)[:300]}")

    def f(v) -> str:
        try:
            return f"{float(v):,.6g}"
        except (TypeError, ValueError):
            return str(v)
    parts = []
    for i, c in enumerate(cols):
        mn, med, mx, at_min, at_max = row[5 * i: 5 * i + 5]
        parts.append(f"{c}: min {f(mn)} ({at_min}), median {f(med)}, max {f(mx)} ({at_max})")
    return CheckResult(name=name, passed=True, details="; ".join(parts))


_NO_OUTLIER = re.compile(r"\b(no|without|don'?t|do not)\b[^.;]{0,30}\boutlier", re.I)


def outlier_policy_stated(request: str | None) -> bool:
    """True when the request itself says how to treat outliers ("Apply no (other) outlier filter")."""
    return bool(request and _NO_OUTLIER.search(request))


def spec_problems(runner: Runner, spec: RequestSpec) -> list[str]:
    """Data-backed problems with a draft spec, for the extractor's repair turn and the confirm screen."""
    problems: list[str] = []
    tables = base_tables(spec)
    if not tables:
        return problems
    base = tables[0]
    try:
        base_cols = set(_cols(runner, f"SELECT * FROM {base}"))
        filters = _row_filters(spec, base_cols)
    except (RuntimeError, UnsafeFragment):
        return problems
    rel = f"SELECT * FROM {base}" + (f" WHERE {' AND '.join(filters)}" if filters else "")

    for c in spec.constraints:
        if not isinstance(c, NotNullKept):
            continue
        try:
            col = safe_ident(c.column)
        except UnsafeFragment:
            continue
        if col not in base_cols:
            continue
        try:
            n = int(_one(runner, f"SELECT count_if({col} IS NULL) FROM ({rel}) AS _q")[0] or 0)
        except RuntimeError:
            continue
        if n == 0:
            problems.append(f"nulls_kept {col}: {col} has no NULL values in {base} (after the spec's filters), so "
                            f"this constraint can never fail and proves nothing. If the request means placeholder "
                            f"values (e.g. 'Unknown', 'N/A') must stay, use rows_kept with a predicate such as "
                            f"\"{col} IN ('Unknown', 'N/A')\" instead (check the actual values first).")

    if outlier_policy_stated(spec.verbatim_request):
        return problems  # the analyst already decided about outliers: don't push the extractor to add a filter
    text = " ".join(spec.definitions.values()).lower()
    used = [c for c in base_cols if re.search(rf"\b{re.escape(c)}\b", text)]
    try:
        tails = column_tails(runner, rel, used)
    except RuntimeError:
        tails = []
    for t in tails:
        problems.append(f"heavy tail in {t.column} ({t.text()}): definitions that sum, average or divide by "
                        f"{t.column} would be dominated by these rows, which look like data errors. Propose a "
                        f"rows_excluded with an explicit bound (e.g. \"{t.column} > <sensible max>\") and say so in "
                        f"the affected definitions, so the analyst can confirm or remove it.")
    return problems
