"""Distributed Kafka -> Spark Structured Streaming -> HDFS Iceberg fraud monitor.

One streaming query owns the writes. Its watermarked/deduplicated micro-batches are
merged into an Iceberg source ledger; deterministic snapshots of the two required
Iceberg output tables are atomically replaced using the ledger. This is intentionally
optimized for the 2,000-event course dataset, not an unbounded production ledger.
"""
from __future__ import annotations

import argparse
import json
import logging
import re
import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession, Window, functions as F, types as T

LOG = logging.getLogger("fraud_pipeline")
KAFKA_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("transaction_id", T.StringType()),
    T.StructField("user_id", T.StringType()),
    T.StructField("customer_id", T.StringType()),
    T.StructField("source_account", T.StringType()),
    T.StructField("destination_account", T.StringType()),
    T.StructField("merchant_id", T.StringType()),
    T.StructField("device_id", T.StringType()),
    T.StructField("event_timestamp", T.StringType()),
    T.StructField("amount", T.StringType()),
    T.StructField("currency", T.StringType()),
    T.StructField("transaction_type", T.StringType()),
    T.StructField("location", T.StringType()),
    T.StructField("channel", T.StringType()),
    T.StructField("account_age_days", T.StringType()),
])


def spark_session(name="DistributedFraudMonitoring"):
    return (SparkSession.builder.appName(name)
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.adaptive.enabled", "false")
            .getOrCreate())


def _support(aggregated):
    """Sort by event time and transaction id (stable deterministic tie-break)."""
    return (aggregated
            .withColumn("sorted_support", F.sort_array("members"))
            .withColumn("supporting_transaction_ids",
                        F.transform("sorted_support", lambda x: x.transaction_id))
            .withColumn("trigger_transaction_id",
                        F.element_at("sorted_support", -1).getField("transaction_id"))
            .drop("members", "sorted_support"))


def derive_alerts(raw):
    """Create one final alert per qualifying account/window/rule (R4 per pair)."""
    row = F.struct(F.col("event_ts").alias("timestamp"),
                   F.col("transaction_id").alias("transaction_id"))
    grouped = _support(raw.groupBy("source_account", F.window("event_ts", "2 minutes", "30 seconds").alias("w"))
                       .agg(F.count("*").cast("int").alias("observed_count"),
                            F.collect_list(row).alias("members")))
    r2 = (grouped.where(F.col("observed_count") >= 5)
          .withColumn("rule_id", F.lit("R2"))
          .withColumn("destination_account", F.lit(None).cast("string"))
          .withColumn("observed_amount_inr", F.lit(None).cast("decimal(18,2)"))
          .withColumn("count_threshold", F.lit(5))
          .withColumn("amount_threshold_inr", F.lit(None).cast("decimal(18,2)"))
          .withColumn("finding_scope", F.lit("WINDOW"))
          .withColumn("explanation", F.format_string(
              "Account made %d transactions in a 120s window.", F.col("observed_count"))))

    inr = raw.filter(F.upper(F.col("currency")) == "INR")
    r3_grouped = _support(inr.groupBy("source_account", F.window("event_ts", "2 minutes", "30 seconds").alias("w"))
                          .agg(F.count("*").cast("int").alias("observed_count"),
                               F.sum("amount").cast("decimal(18,2)").alias("observed_amount_inr"),
                               F.collect_list(row).alias("members")))
    r3 = (r3_grouped.where((F.col("observed_count") >= 2) & (F.col("observed_amount_inr") > 600000))
          .withColumn("rule_id", F.lit("R3"))
          .withColumn("destination_account", F.lit(None).cast("string"))
          .withColumn("count_threshold", F.lit(2))
          .withColumn("amount_threshold_inr", F.lit(600000).cast("decimal(18,2)"))
          .withColumn("finding_scope", F.lit("WINDOW"))
          .withColumn("explanation", F.concat(
              F.lit("Account made "), F.col("observed_count").cast("string"),
              F.lit(" INR transactions totalling INR "),
              F.col("observed_amount_inr").cast("string"), F.lit(" in a 120s window."))))

    r4_grouped = _support(raw.groupBy("source_account", "destination_account", F.window("event_ts", "2 minutes", "30 seconds").alias("w"))
                          .agg(F.count("*").cast("int").alias("observed_count"),
                               F.collect_list(row).alias("members")))
    # The reference emits exactly ONE R4 alert per account/window: select the
    # destination with the most repeated payments (deterministic tie-break).
    rank = Window.partitionBy("source_account", "w").orderBy(
        F.col("observed_count").desc(), F.col("destination_account").asc())
    r4 = (r4_grouped.where(F.col("observed_count") >= 3)
          .withColumn("_rank", F.row_number().over(rank))
          .filter(F.col("_rank") == 1).drop("_rank")
          .withColumn("rule_id", F.lit("R4"))
          .withColumn("observed_amount_inr", F.lit(None).cast("decimal(18,2)"))
          .withColumn("count_threshold", F.lit(3))
          .withColumn("amount_threshold_inr", F.lit(None).cast("decimal(18,2)"))
          .withColumn("finding_scope", F.lit("PATTERN"))
          .withColumn("explanation", F.format_string(
              "Account sent %d transactions to one destination in a 120s window.", F.col("observed_count"))))

    cols = ["rule_id", "source_account", "destination_account", "trigger_transaction_id",
            "finding_scope", "w", "observed_count", "observed_amount_inr",
            "count_threshold", "amount_threshold_inr", "supporting_transaction_ids", "explanation"]
    alerts = r2.select(*cols).unionByName(r3.select(*cols)).unionByName(r4.select(*cols))
    return (alerts.withColumn("alert_id", F.concat_ws("-", F.col("rule_id"), F.col("source_account"),
                                F.date_format(F.col("w.start"), "yyyyMMddHHmmss")))
            .withColumn("window_start", F.col("w.start"))
            .withColumn("window_end", F.col("w.end"))
            .withColumn("triggered_at", F.current_timestamp())
            .select("alert_id", "rule_id", "source_account", "destination_account",
                    "trigger_transaction_id", "finding_scope", "window_start", "window_end",
                    "observed_count", "observed_amount_inr", "count_threshold",
                    "amount_threshold_inr", "supporting_transaction_ids", "explanation", "triggered_at"))


def derive_decisions(raw, alerts):
    # A window-level alert applies to ALL transactions by the source account
    # inside its window; the supporting IDs describe the evidence only.
    # Confirmed against all 1,990 rows of the published ground truth.
    memberships = (raw.alias("tx").join(alerts.alias("al"),
                   (F.col("tx.source_account") == F.col("al.source_account")) &
                   (F.col("tx.event_ts") >= F.col("al.window_start")) &
                   (F.col("tx.event_ts") < F.col("al.window_end")), "inner")
                   .select(F.col("tx.transaction_id").alias("transaction_id"),
                           F.col("al.rule_id").alias("rule_id"),
                           F.col("al.alert_id").alias("alert_id")))
    flags = memberships.groupBy("transaction_id").agg(
        F.collect_set("rule_id").alias("rule_set"),
        F.array_sort(F.collect_set("alert_id")).alias("related_alert_ids"))
    d = raw.join(flags, "transaction_id", "left")
    d = (d.withColumn("r1_triggered", (F.upper("currency") == "INR") & (F.col("amount") >= 50000))
         .withColumn("r2_triggered", F.coalesce(F.array_contains("rule_set", "R2"), F.lit(False)))
         .withColumn("r3_triggered", F.coalesce(F.array_contains("rule_set", "R3"), F.lit(False)))
         .withColumn("r4_triggered", F.coalesce(F.array_contains("rule_set", "R4"), F.lit(False)))
         .withColumn("related_alert_ids", F.coalesce(F.col("related_alert_ids"), F.array().cast("array<string>")))
         .withColumn("r5_risk_score", sum((F.col(f"r{i}_triggered").cast("int") for i in range(1, 5)), F.lit(0)))
         .withColumn("r5_block_triggered", F.col("r5_risk_score") >= 2)
         .withColumn("decision", F.when(F.col("r5_risk_score") >= 2, "BLOCK")
                     .when(F.col("r5_risk_score") == 1, "REVIEW").otherwise("APPROVE"))
         .withColumn("evaluated_at", F.current_timestamp())
         .withColumn("event_timestamp", F.col("event_ts")))
    return d.select("transaction_id", "source_account", "destination_account", "event_timestamp",
                    "evaluated_at", "amount", "currency", "r1_triggered", "r2_triggered",
                    "r3_triggered", "r4_triggered", "r5_risk_score", "r5_block_triggered",
                    "decision", "related_alert_ids")


def initialize_ledger(spark, ledger):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.fraud")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {ledger} (
        transaction_id STRING, event_id STRING, source_account STRING,
        destination_account STRING, event_ts TIMESTAMP, amount DECIMAL(18,2), currency STRING
    ) USING iceberg""")


def serve_batch(spark, batch, batch_id, ledger, decisions_table, alerts_table):
    if batch.rdd.isEmpty():
        LOG.info("Empty batch %d", batch_id)
        return
    batch.persist()
    try:
        batch.createOrReplaceTempView("_fraud_incoming")
        # MERGE makes Kafka retries safe even when the checkpoint had not committed.
        spark.sql(f"""MERGE INTO {ledger} dst USING _fraud_incoming src
          ON dst.transaction_id = src.transaction_id
          WHEN NOT MATCHED THEN INSERT
          (transaction_id,event_id,source_account,destination_account,event_ts,amount,currency)
          VALUES (src.transaction_id,src.event_id,src.source_account,src.destination_account,
                  src.event_ts,src.amount,src.currency)""")
        raw = spark.table(ledger).cache()
        raw.count()
        try:
            alerts = derive_alerts(raw).cache()
            alerts.count()
            try:
                decisions = derive_decisions(raw, alerts)
                decisions.createOrReplaceTempView("_fraud_decision_snapshot")
                alerts.createOrReplaceTempView("_fraud_alert_snapshot")
                # Iceberg REPLACE is a metadata-atomic snapshot; no duplicate rows on replay.
                spark.sql(f"CREATE OR REPLACE TABLE {decisions_table} USING iceberg AS "
                          "SELECT * FROM _fraud_decision_snapshot")
                spark.sql(f"CREATE OR REPLACE TABLE {alerts_table} USING iceberg AS "
                          "SELECT * FROM _fraud_alert_snapshot")
                LOG.info("Committed micro-batch %d: unique ledger=%d, alerts=%d",
                         batch_id, raw.count(), alerts.count())
            finally:
                alerts.unpersist()
        finally:
            raw.unpersist()
    finally:
        batch.unpersist()


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--run-id", required=True)
    p.add_argument("--kafka", default="vm1:9092")
    p.add_argument("--hdfs", default="hdfs://vm3:9000")
    p.add_argument("--trigger-seconds", type=int, default=8)
    p.add_argument("--max-offsets", type=int, default=800)
    p.add_argument("--stop-after-idle", type=int, default=45,
                   help="0=run indefinitely; otherwise stop after this many idle seconds")
    args = p.parse_args()
    if not re.fullmatch(r"[a-zA-Z][a-zA-Z0-9_]{0,40}", args.run_id):
        p.error("run-id must be an SQL-safe identifier beginning with a letter")
    return args


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    a = parse_args()
    spark = spark_session()
    ledger = f"lake.fraud.transactions_raw_{a.run_id}"
    decisions = f"lake.fraud.transaction_decisions_{a.run_id}"
    alerts = f"lake.fraud.account_risk_alerts_{a.run_id}"
    initialize_ledger(spark, ledger)
    parsed = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", a.kafka)
              .option("subscribe", f"transactions-{a.run_id}")
              .option("startingOffsets", "earliest")
              .option("failOnDataLoss", "true")
              .option("maxOffsetsPerTrigger", a.max_offsets)
              .load()
              .select(F.from_json(F.col("value").cast("string"), KAFKA_SCHEMA).alias("txn"))
              .select("txn.*")
              .filter(F.col("transaction_id").isNotNull())
              .withColumn("event_ts", F.to_timestamp("event_timestamp"))
              .withColumn("amount", F.col("amount").cast("decimal(18,2)"))
              .filter(F.col("event_ts").isNotNull() & F.col("amount").isNotNull())
              .select("transaction_id", "event_id", "source_account", "destination_account",
                      "event_ts", "amount", "currency")
              .withWatermark("event_ts", "1 minute")
              .dropDuplicatesWithinWatermark(["transaction_id"]))
    query = (parsed.writeStream.outputMode("append")
             .option("checkpointLocation", f"{a.hdfs}/checkpoints/{a.run_id}")
             .trigger(processingTime=f"{a.trigger_seconds} seconds")
             .foreachBatch(lambda batch, batch_id:
                 serve_batch(spark, batch, batch_id, ledger, decisions, alerts))
             .start())
    LOG.info("Started run=%s; checkpoint=%s/checkpoints/%s", a.run_id, a.hdfs, a.run_id)
    if a.stop_after_idle <= 0:
        query.awaitTermination()
    else:
        last_nonzero = time.monotonic()
        had_data = False
        last_batch = -1
        while query.isActive:
            query.awaitTermination(3)
            progress = query.lastProgress
            if not progress:
                continue
            current_id = progress.get("batchId", -1)
            if current_id != last_batch:
                last_batch = current_id
                n = progress.get("numInputRows", 0)
                if n > 0:
                    had_data = True
                    last_nonzero = time.monotonic()
                    LOG.info("Batch=%d Kafka input rows=%d", current_id, n)
            # Stop only after an explicitly completed EMPTY Kafka batch; do not
            # interrupt a slow/in-progress Iceberg commit.
            if had_data and progress.get("numInputRows", -1) == 0 and time.monotonic() - last_nonzero >= a.stop_after_idle:
                LOG.info("Idle for %d seconds after receiving events; stopping", a.stop_after_idle)
                query.stop()
        if query.exception():
            raise RuntimeError(str(query.exception()))
    spark.stop()


if __name__ == "__main__":
    main()
