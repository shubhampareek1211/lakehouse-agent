"""Explore-mode answer verification (review item 8): code, not the model, decides whether an answer is supported.

  1. The evidence SQL must pass the read-only guard and read at least one prod table
     (<catalog>.raw|bronze|silver|gold); `SELECT 4321987 AS trips` proves nothing.
  2. The numbers to verify are extracted from the answer TEXT by code (plus the model's `numbers` list), so an answer
     can't claim numbers it leaves out of `numbers`. Years, numbers copied from the question, small counts
     (<= 12: "3 airports", "6 months") and dates ("May 17", "1-17 May", "2024-05-17") are not treated as claims.
  3. Each claimed number must equal some cell of the evidence result at the precision it was written with
     ("58,464" exactly, "1.63%" to 0.005, "1.5 million" to 50,000); a share may be stored as a fraction (0.0163).
  4. The evidence result must not be truncated (all of it was compared).
"""
import re

import sqlglot
from sqlglot import exp

from agent.guards import check_sql, is_prod_table

_NUM = re.compile(r"(?<![\w.])(-?\d{1,3}(?:,\d{3})+|-?\d+)(\.\d+)?\s*(%|percent\b|million\b|billion\b|thousand\b|k\b)?",
                  re.I)
_SCALE = {"thousand": 1e3, "k": 1e3, "million": 1e6, "billion": 1e9}
# Dates are not claims: "May 1 and May 17" made a day (17) a number to verify (bakehouse, 12/10). Month names
# only when capitalized, so "may" the verb never starts a date.
_MONTH = (r"(?:Jan(?:uary)?|Feb(?:ruary)?|Mar(?:ch)?|Apr(?:il)?|May|June?|July?|Aug(?:ust)?|Sep(?:t(?:ember)?)?|"
          r"Oct(?:ober)?|Nov(?:ember)?|Dec(?:ember)?)\.?")
_DAY = r"\d{1,2}(?:st|nd|rd|th)?"
_SPAN = r"\s*(?:-|\u2013|\u2014|to|through)\s*"
_DATE = re.compile(rf"\b\d{{4}}-\d{{2}}-\d{{2}}\b"                       # 2024-05-17
                   rf"|\b{_MONTH}\s+{_DAY}(?:{_SPAN}{_DAY}\b)?(?!\d)"      # May 17, May 1-17
                   rf"|\b{_DAY}(?:{_SPAN}{_DAY})?\s+(?:of\s+)?{_MONTH}\b")  # 17 May, 1-17 May, 17th of May


class Claim:
    def __init__(self, value: float, tol: float, percent: bool, text: str):
        self.value, self.tol, self.percent, self.text = value, tol, percent, text

    def __repr__(self) -> str:
        return self.text


def extract_claims(text: str) -> list[Claim]:
    out = []
    dates = [d.span() for d in _DATE.finditer(text or "")]
    for m in _NUM.finditer(text or ""):
        end = m.end(2) if m.group(2) else m.end(1)  # the digits only: the match may carry trailing whitespace
        if any(a <= m.start(1) and end <= b for a, b in dates):
            continue
        whole, frac, unit = m.group(1), m.group(2) or "", (m.group(3) or "").lower()
        decimals = len(frac) - 1 if frac else 0
        scale = _SCALE.get(unit, 1.0)
        value = float(whole.replace(",", "") + frac) * scale
        out.append(Claim(value, 0.5 * 10 ** -decimals * scale + 1e-9, unit in ("%", "percent"), m.group(0).strip()))
    return out


def _is_incidental(c: Claim, question: str) -> bool:
    if c.percent:
        return False
    if c.value.is_integer() and 1900 <= c.value <= 2100:  # a year
        return True
    if c.value.is_integer() and abs(c.value) <= 12:        # small counts / months / days
        return True
    return any(abs(q.value - c.value) <= 1e-9 for q in extract_claims(question))


def claims_to_verify(answer_text: str, numbers: list[float], question: str) -> list[Claim]:
    claims = [c for c in extract_claims(answer_text) if not _is_incidental(c, question)]
    for n in numbers:  # the model's list: verify those too, at 3 significant digits unless already covered
        if not any(abs(c.value - n) <= c.tol for c in claims) and not (float(n).is_integer() and abs(n) <= 12) and \
                not (float(n).is_integer() and 1900 <= n <= 2100):
            claims.append(Claim(float(n), max(abs(n) * 0.005, 0.005), False, f"{n:g}"))
    return claims


def evidence_problem(evidence_sql: str) -> str | None:
    """Why the evidence SQL can't serve as evidence, or None."""
    if not (evidence_sql or "").strip():
        return "no evidence SQL"
    g = check_sql(evidence_sql, "readonly")
    if not g.allowed:
        return f"evidence SQL rejected by the guard: {g.reason}"
    try:
        tree = sqlglot.parse_one(evidence_sql, read="databricks")
    except sqlglot.errors.SqlglotError as e:
        return f"evidence SQL does not parse: {str(e)[:120]}"
    if not any(is_prod_table(t) for t in tree.find_all(exp.Table)):
        return "evidence SQL reads no governed table (raw/bronze/silver/gold or a dataset's sources), so it cannot " \
               "support the answer"
    return None


def match(claims: list[Claim], columns: list[str], rows: list[list]) -> tuple[list[str], list[Claim]]:
    """(how each claim matched, claims that matched nothing)."""
    cells = []
    for i, row in enumerate(rows):
        for col, v in zip(columns, row):
            try:
                cells.append((float(v), f"{col} (row {i + 1})"))
            except (TypeError, ValueError):
                pass
    found, missing = [], []
    for c in claims:
        hit = next((where for v, where in cells if abs(v - c.value) <= c.tol), None)
        if hit is None and c.percent:  # a share stored as a fraction
            hit = next((where for v, where in cells if abs(v * 100 - c.value) <= c.tol), None)
        (found.append(f"{c.text} = {hit}") if hit else missing.append(c))
    return found, missing
