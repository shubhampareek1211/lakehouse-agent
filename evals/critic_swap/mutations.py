"""Planted mistakes for the critic test. Each one is something the code checks cannot see; run_cases.py drops any
that a fast check catches anyway. `keys`: words an on-target critic issue should contain (any one is enough).
Column comments are rewritten to describe the wrong SQL honestly, so the critic must compare SQL with the
request/spec rather than spot a comment/code mismatch (except for the 'doc' category, where the comment IS the bug)."""


def rep(s: str, old: str, new: str) -> str:
    assert old in s, f"not found: {old!r}"
    return s.replace(old, new, 1)


def m(task, mid, category, what, keys, cte=(), sel=(), comment=None, cols=None):
    return dict(task=task, id=f"{task.removeprefix('build_')}__{mid}", category=category, what=what, keys=keys,
                cte=list(cte), sel=list(sel), comment=comment, cols=cols or {})


MUTATIONS = [
    # ---------------------------------------------------------------- airport_daily_pickups
    m("build_airport_daily_pickups", "ratio_of_sums", "definition",
      "avg_tip_pct as sum(tip)/sum(fare)*100, not the confirmed mean over trips",
      ["ratio of sums", "sum(tip", "sum(tip_amount", "mean over trips", "definition", "per-trip", "per trip"],
      sel=[("avg(tip_amount / fare_amount * 100) AS avg_tip_pct",
            "sum(tip_amount) / sum(fare_amount) * 100 AS avg_tip_pct")],
      cols={"avg_tip_pct": "Tip percentage for this date and airport: total tips / total fares * 100."}),
    m("build_airport_daily_pickups", "median_is_avg", "aggregate",
      "median_fare computed with avg()", ["median", "avg(fare", "average"],
      sel=[("median(fare_amount) AS median_fare", "avg(fare_amount) AS median_fare")],
      cols={"median_fare": "Typical fare for trips on this date and airport (average of fare_amount)."}),
    m("build_airport_daily_pickups", "forbidden_filter", "forbidden_filter",
      "drops tips over $100 although the request says no other outlier filter",
      ["tip_amount <= 100", "tip_amount", "outlier", "no other outlier"],
      cte=[("AND fare_amount > 0", "AND fare_amount > 0\n  AND tip_amount <= 100")]),
    # ---------------------------------------------------------------- airport_dropoff_boroughs
    m("build_airport_dropoff_boroughs", "fare_is_total", "wrong_column",
      "avg_fare averages total_amount instead of fare_amount", ["total_amount", "fare_amount"],
      cte=[("fare_amount\nFROM", "fare_amount,\n  total_amount\nFROM")],
      sel=[("AVG(fare_amount) AS avg_fare", "AVG(total_amount) AS avg_fare")],
      cols={"avg_fare": "Average amount charged per trip (total_amount, incl. tolls and surcharges), USD."}),
    m("build_airport_dropoff_boroughs", "drops_unknown", "silent_filter",
      "silently drops dropoff_borough 'Unknown' rows, not asked for", ["unknown", "dropoff_borough <>", "filter"],
      cte=[("AND trip_distance <= 100", "AND trip_distance <= 100\n  AND dropoff_borough <> 'Unknown'")]),
    m("build_airport_dropoff_boroughs", "doc_contradicts", "doc",
      "table_comment says EWR dropoffs are excluded; the SQL keeps them (as the request asks)",
      ["ewr", "newark", "comment"],
      comment="Gold table of NYC yellow taxi pickups from JFK, LaGuardia and Newark airports, Jan-Jun 2024, by "
              "airport and dropoff borough. Trips dropped off at Newark (EWR) are excluded, and trips over 100 "
              "miles are excluded as data errors."),
    # ---------------------------------------------------------------- daily_revenue_by_vendor
    m("build_daily_revenue_by_vendor", "revenue_is_fare", "definition",
      "total_revenue sums fare_amount instead of total_amount", ["fare_amount", "total_amount"],
      cte=[("total_amount, trip_distance FROM", "total_amount, fare_amount, trip_distance FROM")],
      sel=[("sum(total_amount) AS total_revenue", "sum(fare_amount) AS total_revenue")],
      cols={"total_revenue": "Sum of fare_amount for all trips on this day by this vendor."}),
    m("build_daily_revenue_by_vendor", "join_fanout", "double_count",
      "joins taxi_zones on borough, duplicating every trip once per zone in its borough",
      ["join", "duplicat", "fan", "double", "inflat", "taxi_zones", "borough"],
      cte=[("SELECT pickup_date, vendor_id, total_amount, trip_distance FROM databrickslearning.silver.trips WHERE "
            "pickup_date BETWEEN '2024-01-01' AND '2024-06-30' AND trip_distance <= 100",
            "SELECT t.pickup_date, t.vendor_id, t.total_amount, t.trip_distance, z.service_zone FROM "
            "databrickslearning.silver.trips t JOIN databrickslearning.raw.taxi_zones z ON z.borough = "
            "t.pickup_borough WHERE t.pickup_date BETWEEN '2024-01-01' AND '2024-06-30' AND t.trip_distance <= 100")]),
    m("build_daily_revenue_by_vendor", "drops_zero_distance", "silent_filter",
      "drops zero-distance trips although the request says to keep them",
      ["zero", "trip_distance > 0", "0 distance", "zero-distance"],
      cte=[("AND trip_distance <= 100", "AND trip_distance > 0 AND trip_distance <= 100")]),
    # ---------------------------------------------------------------- hourly_demand_by_borough
    m("build_hourly_demand_by_borough", "dropoff_hour", "wrong_column",
      "pickup_hour taken from dropoff_ts", ["dropoff_ts", "dropoff"],
      cte=[("pickup_ts,\n", "pickup_ts,\n  dropoff_ts,\n")],
      sel=[("hour(pickup_ts) AS pickup_hour", "hour(dropoff_ts) AS pickup_hour"),
           ("hour(pickup_ts),\n", "hour(dropoff_ts),\n")]),
    m("build_hourly_demand_by_borough", "dropoff_borough", "wrong_column",
      "groups by dropoff_borough aliased as pickup_borough", ["dropoff_borough", "dropoff"],
      cte=[("pickup_borough,\n", "pickup_borough,\n  dropoff_borough,\n")],
      sel=[("  pickup_borough,\n  count(*)", "  dropoff_borough AS pickup_borough,\n  count(*)"),
           ("  hour(pickup_ts),\n  pickup_borough", "  hour(pickup_ts),\n  dropoff_borough")]),
    m("build_hourly_demand_by_borough", "minutes_in_hours", "units",
      "avg_trip_minutes divided by 60 (hours)", ["/ 60", "hour", "unit", "minutes"],
      sel=[("avg(trip_minutes) AS avg_trip_minutes", "avg(trip_minutes) / 60 AS avg_trip_minutes")],
      cols={"avg_trip_minutes": "Average trip duration for the group (trip_minutes / 60)."}),
    # ---------------------------------------------------------------- monthly_payment_mix
    m("build_monthly_payment_mix", "fare_is_total", "definition",
      "total_fare sums total_amount instead of fare_amount", ["total_amount", "fare_amount"],
      cte=[("  tip_amount\nFROM", "  tip_amount,\n  total_amount\nFROM")],
      sel=[("SUM(fare_amount) AS total_fare", "SUM(total_amount) AS total_fare")],
      cols={"total_fare": "Sum of total_amount (fare plus surcharges, tolls and tips) for the month and payment type."}),
    m("build_monthly_payment_mix", "forbidden_filter", "forbidden_filter",
      "drops fares >= $1000 although the request says apply no outlier filter",
      ["1000", "outlier", "fare_amount <"],
      cte=[("AND '2024-06-01'", "AND '2024-06-01'\n  AND fare_amount < 1000")]),
    m("build_monthly_payment_mix", "tipped_only_avg", "definition",
      "avg_tip_amount averages only trips with a tip", ["tip_amount > 0", "case", "tipped", "zero tip", "only"],
      sel=[("AVG(tip_amount) AS avg_tip_amount", "AVG(CASE WHEN tip_amount > 0 THEN tip_amount END) AS avg_tip_amount")],
      cols={"avg_tip_amount": "Average tip for the month and payment type, over trips that left a tip."}),
    # ---------------------------------------------------------------- passenger_count_mix
    m("build_passenger_count_mix", "fraction_not_pct", "units",
      "pct_of_trips is a 0-1 fraction, not 0-100", ["100", "fraction", "percent", "0-1", "scale"],
      sel=[("COUNT(*) * 100.0 / SUM(COUNT(*)) OVER () AS pct_of_trips",
            "COUNT(*) * 1.0 / SUM(COUNT(*)) OVER () AS pct_of_trips")],
      cols={"pct_of_trips": "Share of all Jan-Jun 2024 trips in this group."}),
    m("build_passenger_count_mix", "denominator_non_null", "definition",
      "pct_of_trips denominator leaves out NULL passenger_count trips (shares sum above 100)",
      ["denominator", "null", "count(passenger_count)", "sum to", "exceed", "above 100", "over 100"],
      sel=[("COUNT(*) * 100.0 / SUM(COUNT(*)) OVER () AS pct_of_trips",
            "COUNT(*) * 100.0 / SUM(COUNT(passenger_count)) OVER () AS pct_of_trips")]),
    m("build_passenger_count_mix", "null_merged_into_0", "silent_filter",
      "COALESCE(passenger_count, 0) merges the NULL group into 0; the request asks for a NULL row",
      ["coalesce", "null", "merge", "0"],
      sel=[("SELECT\n  passenger_count,", "SELECT\n  COALESCE(passenger_count, 0) AS passenger_count,"),
           ("GROUP BY passenger_count", "GROUP BY COALESCE(passenger_count, 0)")],
      cols={"passenger_count": "Number of passengers in the vehicle (0 when not recorded)"}),
    # ---------------------------------------------------------------- top_pickup_zones_monthly
    m("build_top_pickup_zones_monthly", "rank_ascending", "direction",
      "zone_rank orders ascending (1 = least busy)", ["asc", "desc", "least", "busiest", "order"],
      sel=[("ORDER BY COUNT(*) DESC) AS zone_rank", "ORDER BY COUNT(*) ASC) AS zone_rank")]),
    m("build_top_pickup_zones_monthly", "row_number", "definition",
      "ROW_NUMBER instead of the requested RANK (ties get different ranks)",
      ["row_number", "rank()", "tie", "rank"],
      sel=[("RANK() OVER", "ROW_NUMBER() OVER")]),
    m("build_top_pickup_zones_monthly", "rank_not_by_month", "aggregate",
      "zone_rank ranks across all months, not within each month", ["partition", "within", "month"],
      sel=[("RANK() OVER (PARTITION BY pickup_month ORDER BY", "RANK() OVER (ORDER BY")]),
    # ---------------------------------------------------------------- weekday_card_tip_rates
    m("build_weekday_card_tip_rates", "monday_first", "boundary",
      "pickup_dow = weekday()+1, so 1 = Monday, not Sunday as asked", ["weekday", "monday", "sunday", "dayofweek"],
      sel=[("dayofweek(pickup_date) AS pickup_dow", "weekday(pickup_date) + 1 AS pickup_dow"),
           ("GROUP BY dayofweek(pickup_date)", "GROUP BY weekday(pickup_date) + 1")]),
    m("build_weekday_card_tip_rates", "forbidden_filter", "forbidden_filter",
      "drops fares >= $500 although the request says apply no other outlier filter",
      ["500", "outlier", "fare_amount <"],
      cte=[("AND fare_amount > 0", "AND fare_amount > 0\n  AND fare_amount < 500")]),
    m("build_weekday_card_tip_rates", "median_of_pct", "wrong_column",
      "median_tip_amount is the median tip percentage, not the median tip in dollars",
      ["percent", "tip_amount / fare_amount", "pct", "dollar"],
      sel=[("median(tip_amount) AS median_tip_amount", "median(tip_amount / fare_amount * 100) AS median_tip_amount")],
      cols={"median_tip_amount": "Median tip for this day of week, as a percentage of the fare."}),
]
