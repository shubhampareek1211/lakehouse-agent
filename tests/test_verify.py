"""Review item 8: explore answers are verified by code against the evidence result."""
import config
from agent.verify import claims_to_verify, evidence_problem, extract_claims, match

C = config.CATALOG
Q = "How many trips in March 2024 had a negative fare, and what share of all March trips is that?"
ANSWER = "In March 2024, 58,464 trips had a negative fare, which is 1.63% of the 3,582,628 March trips."
COLS, ROWS = ["negative_trips", "total_trips", "share"], [[58464, 3582628, 0.016319]]


def test_claims_come_from_the_answer_text_not_only_the_numbers_list():
    claims = claims_to_verify(ANSWER, numbers=[], question=Q)
    assert sorted(c.value for c in claims) == [1.63, 58464, 3582628]   # 2024 (year) is not a claim


def test_true_answer_matches_including_a_share_stored_as_a_fraction():
    found, missing = match(claims_to_verify(ANSWER, [], Q), COLS, ROWS)
    assert not missing, missing


def test_a_wrong_number_in_the_text_is_caught_even_if_numbers_list_is_empty():
    wrong = ANSWER.replace("58,464", "58,500")
    _, missing = match(claims_to_verify(wrong, [], Q), COLS, ROWS)
    assert [c.text for c in missing] == ["58,500"]


def test_precision_follows_how_the_number_was_written():
    assert extract_claims("1.5 million")[0].tol == 50_000.000000001
    _, missing = match(extract_claims("1.6% of trips"), ["s"], [[0.0163]])   # 1.63 rounds to 1.6
    assert not missing
    _, missing = match(extract_claims("1.70% of trips"), ["s"], [[0.0163]])
    assert missing


def test_evidence_must_read_a_prod_table():
    assert "reads no governed table" in evidence_problem("SELECT 58464 AS negative_trips, 1.63 AS pct")
    assert evidence_problem(f"SELECT count_if(fare_amount < 0) FROM {C}.silver.trips") is None
    assert "guard" in evidence_problem(f"SELECT ai_gen('x') FROM {C}.silver.trips")
    assert evidence_problem("") == "no evidence SQL"


def test_incidental_numbers_are_not_claims():
    claims = claims_to_verify("Across 3 airports over 6 months of 2024 there were 1,234 trips.", [], "")
    assert [c.value for c in claims] == [1234]
