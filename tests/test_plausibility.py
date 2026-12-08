"""Review of build_1206_190248_04802d: outliers distorting a ratio, vacuous nulls_kept, column comments not applied."""
from types import SimpleNamespace

import duckdb
import pytest

import config
from agent import comments, critic
from agent.artifacts import BuildArtifacts, CheckResult
from agent.checker import plausibility
from agent.checker.constraints import check_constraint
from agent.spec import NotNullKept, RequestSpec, RowsExcluded
from tests.conftest import DuckRunner

C = config.CATALOG
T = f"{C}.silver.rides"


@pytest.fixture()
def rides() -> DuckRunner:
    """300 normal rides (1-10 miles, $3/mile) in two boroughs + 2 rides with impossible distances in 'Staten Island'.
    borough is never NULL; 'Unknown' is a placeholder value."""
    con = duckdb.connect()
    con.execute("CREATE TABLE silver__rides (borough VARCHAR, trip_distance DOUBLE, fare_amount DOUBLE, tip DOUBLE)")
    rows = [("Manhattan" if i % 3 else "Unknown", float(1 + i % 10), 3.0 * (1 + i % 10), None if i % 7 == 0 else 1.0)
            for i in range(300)]
    rows += [("Staten Island", 5.0, 15.0, 1.0), ("Staten Island", 50000.0, 40.0, 1.0),
             ("Staten Island", 80000.0, 60.0, 1.0)]
    con.executemany("INSERT INTO silver__rides VALUES (?, ?, ?, ?)", rows)
    return DuckRunner(con)


def _art(source_where: str = "trip_distance > 0") -> BuildArtifacts:
    return BuildArtifacts(
        output_name="fare_per_mile", source_cte=f"SELECT borough, trip_distance, fare_amount, tip FROM {T} "
                                                f"WHERE {source_where}",
        select_sql="SELECT borough, count(*) AS n, sum(fare_amount) / sum(trip_distance) AS fpm FROM src "
                   "GROUP BY borough",
        count_column="n", table_comment="t", column_comments={"borough": "b", "n": "n", "fpm": "fare per mile"})


def _spec(*constraints, definitions=None) -> RequestSpec:
    return RequestSpec(goal="g", verbatim_request="r", output_name="fare_per_mile", source_tables=[T], grain=["borough"],
                       required_columns=["borough", "n", "fpm"], constraints=list(constraints),
                       definitions=definitions or {"fpm": "sum of fare_amount divided by sum of trip_distance"})


def test_heavy_tail_in_a_ratio_denominator_is_reported(rides):
    r = plausibility.source_value_tails(rides, _art())
    assert r.passed and r.details.startswith("WARNING") and "trip_distance" in r.details
    assert "fare_amount" not in r.details.split("Sums")[0]  # fares have no extreme tail


def test_no_tail_warning_once_the_outliers_are_excluded(rides):
    r = plausibility.source_value_tails(rides, _art("trip_distance > 0 AND trip_distance <= 100"))
    assert r.passed and not r.details.startswith("WARNING"), r.details


def test_output_profile_names_where_min_and_max_occur(rides):
    rides.sql(f"CREATE TABLE sandbox__out AS WITH src AS ({_art().source_cte}) {_art().select_sql}")
    r = plausibility.output_profile(rides, f"{C}.sandbox.out", ["borough", "n", "fpm"], ["borough"])
    assert "fpm: min" in r.details and "(Staten Island)" in r.details, r.details
    assert "borough:" not in r.details  # grain columns are keys, not profiled


def test_spec_problem_for_nulls_kept_on_a_column_without_nulls(rides):
    probs = plausibility.spec_problems(rides, _spec(NotNullKept(column="borough"), RowsExcluded(predicate="trip_distance > 100")))
    assert any("nulls_kept borough" in p and "rows_kept" in p for p in probs), probs
    assert not plausibility.spec_problems(rides, _spec(NotNullKept(column="tip"),
                                                       RowsExcluded(predicate="trip_distance > 100")))


def test_spec_problem_for_an_unhandled_tail_until_the_spec_excludes_it(rides):
    probs = plausibility.spec_problems(rides, _spec(RowsExcluded(predicate="trip_distance <= 0")))
    assert any("heavy tail in trip_distance" in p for p in probs), probs
    assert not plausibility.spec_problems(rides, _spec(RowsExcluded(predicate="trip_distance <= 0"),
                                                       RowsExcluded(predicate="trip_distance > 100")))


def test_no_tail_problem_when_the_request_states_its_outlier_policy(rides):
    """M4: "Apply no outlier filter" still got fare_amount > 1000 because this check pushed the extractor."""
    spec = _spec(RowsExcluded(predicate="trip_distance <= 0"))
    spec = spec.model_copy(update={"verbatim_request": "Count rides by borough. Apply no other outlier filter."})
    assert not plausibility.spec_problems(rides, spec)


def test_outlier_policy_wording():
    yes = ["Apply no outlier filter.", "Apply no other outlier filter.", "Do not remove outliers", "without any outlier cut"]
    no = ["Exclude trips above 100 miles as data errors.", "Count trips by zone.", "no filter. Outliers matter"]
    assert all(plausibility.outlier_policy_stated(t) for t in yes)
    assert not any(plausibility.outlier_policy_stated(t) for t in no)


def test_nulls_kept_check_says_when_it_is_vacuous(rides):
    art = _art()
    rides.sql(f"CREATE TABLE sandbox__out AS WITH src AS ({art.source_cte}) {art.select_sql}")
    spec = _spec(NotNullKept(column="borough"))
    r = check_constraint(rides, NotNullKept(column="borough"), art, f"{C}.sandbox.out", ["borough", "n", "fpm"], spec)
    assert r.passed and "VACUOUS" in r.details
    r = check_constraint(rides, NotNullKept(column="tip"), art, f"{C}.sandbox.out", ["borough", "n", "fpm"], spec)
    assert r.passed and "VACUOUS" not in r.details, r.details


class _CommentDB:
    def __init__(self, ignore: set[str] = frozenset()):
        self.set: dict[str, str] = {}
        self.ignore = ignore
        self.statements: list[str] = []

    def sql(self, st, params=None, max_rows=50, raise_on_error=True):
        self.statements.append(st)
        if st.startswith("ALTER MATERIALIZED VIEW"):
            col = st.split(" ALTER COLUMN ")[1].split()[0]
            if col not in self.ignore:
                self.set[col] = st.split(" COMMENT ", 1)[1][1:-1].replace("\\'", "'")
            return SimpleNamespace(rows=[], error=None)
        rows = [[c, "double", self.set.get(c)] for c in ("borough", "n", "fpm")]
        return SimpleNamespace(rows=rows + [["", "", ""], ["# Detailed Table Information", "", ""]], error=None)


def test_column_comments_are_applied_and_read_back():
    art = _art().model_copy(update={"column_comments": {"borough": "pickup borough", "n": "trips", "fpm": "it's $"}})
    db = _CommentDB()
    ok, details = comments.apply_and_verify(db, "cat.gold.t", art)
    assert ok and "3 of 3" in details
    assert any("COMMENT 'it\\'s $'" in s for s in db.statements)  # Spark escaping


def test_a_comment_that_did_not_land_fails():
    ok, details = comments.apply_and_verify(_CommentDB(ignore={"fpm"}), "cat.gold.t", _art())
    assert not ok and "fpm" in details


def test_comment_statements_skip_non_identifiers():
    art = _art().model_copy(update={"column_comments": {"borough": "b"}})
    object.__setattr__(art, "column_comments", {"borough": "b", "x; DROP TABLE y": "z"})
    assert comments.comment_statements(art, "t") == ["ALTER MATERIALIZED VIEW t ALTER COLUMN borough COMMENT 'b'"]


def test_critic_sees_plausibility_evidence_in_full():
    long = "fpm: min 0.36 (Staten Island) " + "x" * 1500
    assert critic._detail_limit("output_profile") > len(long) > critic._detail_limit("constraint_naming")
    assert "Plausibility" in critic.PROMPT


def test_critic_never_filters_against_the_analysts_explicit_words():
    """Pilot build_airport_daily_pickups: the request said "Apply no other outlier filter"; the critic demanded one."""
    assert "explicit words win over item 4" in critic.PROMPT and "no other outlier filter" in critic.PROMPT
