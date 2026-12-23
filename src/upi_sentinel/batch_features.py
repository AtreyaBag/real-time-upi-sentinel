"""The same features written a second time, as SQL windows over the whole table.

It shares no logic with the stream, so agreement between the two is evidence that both are right.
Used only for checking: it reads all history, so it is far too slow for a live payment.
"""

from pyspark.sql import DataFrame, SparkSession

DAY_MS = 86_400_000


def _before(key: str, millis: int) -> str:
    """Rows of the same key in the ``millis`` before this row, never the same moment or later."""
    return f"(PARTITION BY {key} ORDER BY ts RANGE BETWEEN {millis} PRECEDING AND 1 PRECEDING)"


def _long_after(key: str) -> str:
    """Rows of the same key more than a day later: the stream may have dropped older history."""
    return (
        f"(PARTITION BY {key} ORDER BY ts RANGE BETWEEN {DAY_MS} FOLLOWING AND UNBOUNDED FOLLOWING)"
    )


def compute(spark: SparkSession, enriched: DataFrame) -> DataFrame:
    """All features by txn_id, with two arrival times that can explain a difference.

    ``history_arrived`` is when the last earlier payment came in, and ``moved_on`` is when the first
    payment from more than a day later did.
    """
    enriched.selectExpr(
        "txn_id",
        "event_ts",
        "unix_millis(event_ts) AS ts",
        "double(amount) AS amount",
        "payer_vpa",
        "payee_vpa",
        "payee_type",
        "device_id",
        "lat",
        "lon",
        "status = 'SUCCESS' AS success",
        "int(txn_type = 'COLLECT') AS is_collect",
        "int(payee_type = 'MERCHANT') AS to_merchant",
        "int(payer_kyc_level = 'MIN') AS kyc_min",
        "int(city <> payer_home_city) AS away",
        f"(unix_millis(event_ts) - unix_millis(payee_onboarded_at)) / {DAY_MS}D"
        " AS merchant_age_days",
        "hour(event_ts + INTERVAL 330 MINUTES) AS hour",
        "_ingested_at",
    ).createOrReplaceTempView("batch_payments")
    minute, hour, month = 60_000, 3_600_000, 30 * DAY_MS
    return spark.sql(f"""
        WITH sent AS (
          SELECT *,
            count(*) OVER {_before("payer_vpa", minute)} AS sent_1m,
            count(*) OVER {_before("payer_vpa", 5 * minute)} AS sent_5m,
            count(*) OVER {_before("payer_vpa", hour)} AS sent_60m,
            coalesce(sum(if(success, amount, 0)) OVER {_before("payer_vpa", hour)}, 0)
              AS sent_amount_60m,
            size(collect_set(payee_vpa) OVER {_before("payer_vpa", hour)}) AS payees_60m,
            count(*) OVER {_before("payer_vpa", month)} AS sent_30d,
            avg(ln(amount)) OVER {_before("payer_vpa", month)} AS log_mean,
            stddev_pop(ln(amount)) OVER {_before("payer_vpa", month)} AS log_spread,
            max(amount) OVER {_before("payer_vpa", month)} AS max_amount,
            max(ts) OVER {_before("payer_vpa", month)} AS last_ts,
            max(if(lat IS NOT NULL AND lon IS NOT NULL,
                   named_struct('ts', ts, 'txn_id', txn_id, 'lat', lat, 'lon', lon), NULL))
              OVER {_before("payer_vpa", month)} AS last_place,
            count(*) OVER {_before("payer_vpa, payee_vpa", month)} AS times_paid,
            min(ts) OVER {_before("payer_vpa, device_id", month)} AS device_since,
            count(*) OVER {_before("payee_vpa", hour)} AS payee_received_60m,
            size(collect_set(payer_vpa) OVER {_before("payee_vpa", hour)}) AS payee_payers_60m,
            coalesce(sum(if(success, amount, 0)) OVER {_before("payee_vpa", hour)}, 0)
              AS payee_amount_60m,
            least(min(_ingested_at) OVER {_long_after("payer_vpa")},
                  min(_ingested_at) OVER {_long_after("payee_vpa")}) AS sent_moved_on,
            greatest(max(_ingested_at) OVER {_before("payer_vpa", month)},
                     max(_ingested_at) OVER {_before("payee_vpa", hour)}) AS sent_arrived
          FROM batch_payments),
        both_sides AS (
          SELECT payer_vpa AS account, ts, txn_id, true AS sending, NULL AS payer, 0 AS got,
                 NULL AS arrived
          FROM batch_payments
          UNION ALL
          SELECT payee_vpa, ts, txn_id, false, payer_vpa, if(success, amount, 0), _ingested_at
          FROM batch_payments WHERE payee_type <> 'MERCHANT'),
        received AS (
          SELECT txn_id, sending,
            size(collect_set(payer) OVER {_before("account", 6 * hour)}) AS got_payers_6h,
            coalesce(sum(got) OVER {_before("account", 6 * hour)}, 0) AS got_amount_6h,
            max(arrived) OVER {_before("account", 6 * hour)} AS got_arrived,
            min(arrived) OVER {_long_after("account")} AS got_moved_on
          FROM both_sides),
        distances AS (
          SELECT sent.*, got_payers_6h, got_amount_6h,
            greatest(sent_arrived, got_arrived) AS history_arrived,
            least(sent_moved_on, got_moved_on) AS moved_on,
            if(lat IS NULL OR lon IS NULL OR last_place IS NULL, NULL,
            2 * 6371 * asin(least(1, sqrt(
              pow(sin(radians(lat - last_place.lat) / 2), 2)
              + cos(radians(last_place.lat)) * cos(radians(lat))
                * pow(sin(radians(lon - last_place.lon) / 2), 2))))) AS km_from_last
          FROM sent JOIN received ON sent.txn_id = received.txn_id AND sending)
        SELECT txn_id, event_ts, _ingested_at, history_arrived, moved_on,
          amount, is_collect, to_merchant, kyc_min, away, merchant_age_days, hour,
          payee_payers_60m, payee_received_60m, payee_amount_60m,
          sent_1m, sent_5m, sent_60m, sent_amount_60m, payees_60m, sent_30d,
          if(sent_30d >= 5, (ln(amount) - log_mean) / greatest(log_spread, 0.3), NULL)
            AS amount_zscore,
          amount / max_amount AS amount_vs_max,
          if(sent_30d > 0, int(times_paid = 0), NULL) AS new_payee,
          if(sent_30d > 0, coalesce((ts - device_since) / {minute}D, 0), NULL)
            AS device_age_minutes,
          (ts - last_ts) / {minute}D AS minutes_since_last,
          km_from_last,
          km_from_last / (greatest(ts - last_place.ts, {minute}) / {hour}D) AS speed_kmh,
          got_payers_6h, got_amount_6h
        FROM distances""")


def differences(
    spark: SparkSession, streamed: DataFrame, batch: DataFrame, features: list[str]
) -> DataFrame:
    """Payments whose features differ, with the names, and how arrival order explains it.

    A difference with no ``reason`` is a bug in one of the two calculations.
    """
    streamed.createOrReplaceTempView("streamed_features")
    batch.createOrReplaceTempView("batch_features")
    # Sums can differ in the last digits because the two add numbers in a different order
    unequal = ", ".join(
        f"if(s.{f} <=> b.{f} OR abs(s.{f} - b.{f}) <= 1e-6 * greatest(1, abs(b.{f})), NULL, '{f}')"
        for f in features
    )
    return spark.sql(f"""
        SELECT * FROM (
          SELECT coalesce(s.txn_id, b.txn_id) AS txn_id,
                 if(s.txn_id IS NULL OR b.txn_id IS NULL, array('missing'),
                    array_compact(array({unequal}))) AS differs,
                 CASE WHEN b.history_arrived > b._ingested_at THEN 'earlier payment came later'
                      WHEN b.moved_on < b._ingested_at THEN 'over a day late'
                 END AS reason
          FROM streamed_features s FULL JOIN batch_features b ON s.txn_id = b.txn_id)
        WHERE size(differs) > 0""")
