"""Examples inside the spec, builder and critic instructions, per dataset.

The instructions were written for NYC taxi, and their examples say so ("fare_amount <= 0", "a 300,000-mile trip",
"a taxi fare of $0.36 per mile"). Taxi keeps them word for word (tests/snapshots/prompts_nyc_taxi.json). Every other
dataset gets neutral examples instead, plus the first aggregate from its own glossary as the definitions example,
so a bakehouse run never reads about taxi trips. Each pair below is (taxi text, neutral text); a test asserts that
every taxi text still occurs exactly once in the taxi instruction, so an edit to an instruction can't silently
leave a taxi example behind.
"""
import re

from agent import datasets

TAXI_ID = "nyc_taxi"
_AGGREGATE = re.compile(r"(?i)\b(sum|count|avg|mean|median|min|max|percentile\w*|count_if)\s*\(")


def _definition(ds: datasets.DatasetConfig) -> str:
    """The definitions example: the dataset's first glossary aggregate, else a neutral one."""
    for g in ds.glossary:
        if _AGGREGATE.search(g.sql):
            name = re.sub(r"[^a-z0-9]+", "_", g.term.lower()).strip("_") or "value"
            return f'"{name}": "{" ".join(g.sql.split())}"'
    return '"avg_discount_pct": "mean over orders of discount / amount * 100"'


def spec_pairs(ds: datasets.DatasetConfig) -> list[tuple[str, str]]:
    return [
        ('as SQL over SOURCE columns, e.g. "fare_amount <= 0"', 'as SQL over SOURCE columns, e.g. "amount <= 0"'),
        ('("keep trips to Newark",\n                               "include payment_type 0")',
         '("keep the test accounts",\n                               "include status 0")'),
        ('("card trips only",\n                               "with fare_amount > 0", "picked up at the airports")',
         '("card payments only",\n                               "with amount > 0", "online orders only")'),
        ('("payment_type <> 1", "fare_amount <= 0",\n                               "pickup_zone NOT IN (...)")',
         '("payment_method <> \'card\'", "amount <= 0",\n                               "channel <> \'online\'")'),
        ('"keep\n                               rows whose borough is Unknown or N/A" is rows_kept '
         '{"pickup_borough IN (\'Unknown\', \'N/A\')"}',
         '"keep\n                               rows whose region is Unknown or N/A" is rows_kept '
         '{"region IN (\'Unknown\', \'N/A\')"}'),
        ('  "avg_tip_pct": "mean over trips of tip_amount / fare_amount * 100".', f"  {_definition(ds)}."),
        ('(e.g. a\n  trip_distance of 300,000 miles, a negative duration)',
         '(e.g. a\n  quantity of 300,000 in one record, a negative duration)'),
        ('(e.g. "trip_distance > 100")', '(e.g. "quantity > 1000")'),
        ('(e.g. "exclude trip_distance above 100 miles")', '(e.g. "exclude quantities above 1000")'),
    ]


def builder_pairs(ds: datasets.DatasetConfig) -> list[tuple[str, str]]:
    return [
        ("(a 300,000-mile trip, a negative duration)", "(a quantity of 300,000 in one record, a negative duration)"),
        ("(e.g. fare_amount,\n  passenger_count, pickup_date)", "(e.g. amount,\n  status, order_date)"),
        ("(e.g. count(*) AS trip_count)", "(e.g. count(*) AS row_count)"),
        ('{"domain": "mobility", "built_by": "lakehouse-agent"}',
         '{"domain": "' + ds.id + '", "built_by": "lakehouse-agent"}'),
    ]


def critic_pairs(ds: datasets.DatasetConfig) -> list[tuple[str, str]]:
    return [
        ('(e.g. what "tip percentage"\n   means,', '(e.g. what "share of revenue"\n   means,'),
        ("(e.g. a taxi fare of $0.36 per mile, a share above 100%, a 20-hour average trip)",
         "(e.g. a price far below any real one, a share above 100%, a 20-hour average duration)"),
        ("(e.g. trip_distance <= 100)", "(e.g. quantity <= 1000)"),
        ('"keep all trips"', '"keep all rows"'),
    ]


def localize(text: str, pairs_for, dataset_id: str | None) -> str:
    """The instruction as `dataset_id` should read it: unchanged for taxi, neutral examples for any other dataset."""
    ds = datasets.get(dataset_id)
    if ds.id == TAXI_ID:
        return text
    for old, new in pairs_for(ds):
        text = text.replace(old, new)
    return text
