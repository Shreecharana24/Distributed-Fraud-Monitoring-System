"""Streamlit dashboard on VM4, querying the two Iceberg tables on HDFS."""
from __future__ import annotations
import re
import json

import pandas as pd
import streamlit as st
from pyspark.sql import SparkSession

st.set_page_config(page_title="Distributed Fraud Monitor", page_icon="🛡️", layout="wide")


@st.cache_resource

def get_spark():
    return (SparkSession.builder.master("local[1]")
            .appName("FraudInvestigationDashboard")
            .config("spark.driver.memory", "1g")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.jars.packages", "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.12.0")
            .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.lake.type", "hadoop")
            .config("spark.sql.catalog.lake.warehouse", "hdfs://vm3:9000/warehouse")
            .getOrCreate())


@st.cache_data(ttl=12, show_spinner=False)
def load_tables(run_id, _spark):
    decision_table = f"lake.fraud.transaction_decisions_{run_id}"
    alert_table = f"lake.fraud.account_risk_alerts_{run_id}"
    _spark.catalog.refreshTable(decision_table)
    _spark.catalog.refreshTable(alert_table)
    decisions = _spark.table(decision_table).toPandas()
    alerts = _spark.table(alert_table).toPandas()
    for name in ("event_timestamp",):
        if name in decisions:
            decisions[name] = pd.to_datetime(decisions[name], errors="coerce")
    for name in ("window_start", "window_end", "triggered_at"):
        if name in alerts:
            alerts[name] = pd.to_datetime(alerts[name], errors="coerce")
    return decisions, alerts


st.title("🛡️ Distributed Fraud Monitoring")
st.caption("Kafka → Spark Structured Streaming → HDFS / Iceberg  ·  2-minute windows, 30-second slide, 1-minute watermark")
with st.sidebar:
    st.header("Investigation filters")
    run_id = st.text_input("Experiment run", "run1").strip()
    if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,40}", run_id):
        st.error("Run ID must be alphanumeric/underscore and begin with a letter.")
        st.stop()
    st.caption("Data refreshes approximately every 12 seconds.")
    if st.button("Refresh tables"):
        load_tables.clear()

try:
    spark = get_spark()
    transactions, alerts = load_tables(run_id, spark)
except Exception as exc:
    st.error("Could not load the Iceberg tables from HDFS. Check that VM3 is healthy, the run has produced output, and the Hadoop/Iceberg configuration is correct.")
    st.code(str(exc))
    st.info(f"Expected tables: lake.fraud.transaction_decisions_{run_id} and lake.fraud.account_risk_alerts_{run_id}")
    st.stop()

if transactions.empty:
    st.warning("The transaction decision table is empty. Run the producer and Spark pipeline first.")
    st.stop()

with st.sidebar:
    min_day = transactions.event_timestamp.min().date()
    max_day = transactions.event_timestamp.max().date()
    days = st.date_input("Event time range", value=(min_day, max_day), min_value=min_day, max_value=max_day)
    accounts = sorted(str(x) for x in transactions.source_account.dropna().unique())
    account = st.selectbox("Source account", ["All accounts"] + accounts)
    rule = st.selectbox("Rule", ["All rules", "R1", "R2", "R3", "R4"])

start_day = min_day
end_day = max_day
if isinstance(days, (tuple, list)) and len(days) == 2:
    start_day, end_day = days
elif not isinstance(days, (tuple, list)):
    start_day = end_day = days

filtered_tx = transactions.loc[(transactions.event_timestamp.dt.date >= start_day) &
                               (transactions.event_timestamp.dt.date <= end_day)].copy()
filtered_alerts = alerts.loc[(alerts.window_start.dt.date >= start_day) &
                             (alerts.window_start.dt.date <= end_day)].copy()
if account != "All accounts":
    filtered_tx = filtered_tx.loc[filtered_tx.source_account.astype(str) == account]
    filtered_alerts = filtered_alerts.loc[filtered_alerts.source_account.astype(str) == account]
if rule != "All rules":
    filtered_tx = filtered_tx.loc[filtered_tx[f"{rule.lower()}_triggered"].fillna(False).astype(bool)]
    filtered_alerts = filtered_alerts.loc[filtered_alerts.rule_id == rule]

flagged_accounts = filtered_tx.loc[filtered_tx.decision != "APPROVE", "source_account"].nunique()
columns = st.columns(4)
columns[0].metric("Transactions", f"{len(filtered_tx):,}")
columns[1].metric("Window alerts (R2–R4)", f"{len(filtered_alerts):,}")
columns[2].metric("Flagged accounts", f"{flagged_accounts:,}")
columns[3].metric("BLOCK decisions", f"{(filtered_tx.decision == 'BLOCK').sum():,}")

chart_left, chart_right = st.columns(2)
with chart_left:
    st.subheader("Alerts by rule")
    counts = filtered_alerts.rule_id.value_counts().reindex(["R2", "R3", "R4"], fill_value=0)
    # R1 is a transaction-level flag, not a row in account_risk_alerts.
    r1_count = int(filtered_tx.r1_triggered.fillna(False).astype(bool).sum())
    combined = pd.concat([pd.Series({"R1 (transaction flags)": r1_count}), counts])
    st.bar_chart(combined.rename("count"))
with chart_right:
    st.subheader("Volume per minute")
    tx_by_minute = (filtered_tx.assign(minute=filtered_tx.event_timestamp.dt.floor("min"))
                    .groupby("minute").size().rename("Transactions"))
    alert_by_minute = (filtered_alerts.assign(minute=filtered_alerts.window_start.dt.floor("min"))
                       .groupby("minute").size().rename("Alerts"))
    volume = pd.concat([tx_by_minute, alert_by_minute], axis=1).fillna(0).sort_index()
    st.line_chart(volume)

left, right = st.columns([1, 2])
with left:
    st.subheader("Flagged accounts")
    flagged = filtered_tx.loc[filtered_tx.decision != "APPROVE"]
    if flagged.empty:
        st.info("No flagged accounts match the filters.")
    else:
        by_account = (flagged.groupby("source_account", as_index=False)
                      .agg(flagged_transactions=("transaction_id", "nunique"),
                           blocks=("r5_block_triggered", "sum"))
                      .sort_values(["blocks", "flagged_transactions"], ascending=False))
        st.dataframe(by_account, hide_index=True, use_container_width=True)
with right:
    st.subheader("Alert details")
    if filtered_alerts.empty:
        st.info("No window alerts match these filters. R1 is transaction-only.")
    else:
        st.dataframe(filtered_alerts[["alert_id", "rule_id", "source_account",
                                     "destination_account", "window_start", "observed_count",
                                     "observed_amount_inr", "explanation"]],
                     hide_index=True, use_container_width=True)

st.divider()
st.subheader("Alert investigation")
if filtered_alerts.empty:
    st.info("Select a wider time range, another account, or R2–R4 to investigate an alert.")
else:
    chosen_id = st.selectbox("Select alert", sorted(filtered_alerts.alert_id.astype(str).unique()))
    alert = filtered_alerts.loc[filtered_alerts.alert_id == chosen_id].iloc[0]
    st.markdown(f"**Why this alert fired:** {alert.explanation}")
    st.write(f"**Rule:** {alert.rule_id}  ·  **Account:** `{alert.source_account}`  ·  "
             f"**Window:** {alert.window_start} — {alert.window_end}")
    supporting = alert.supporting_transaction_ids
    if isinstance(supporting, str):
        supporting = json.loads(supporting)
    elif supporting is None:
        supporting = []
    # Spark's toPandas() may produce Python lists or NumPy arrays depending on Arrow.
    st.write("**Supporting transactions:**", ", ".join(map(str, supporting)))
    match = transactions.loc[transactions.transaction_id == alert.trigger_transaction_id]
    st.markdown("**Trigger transaction**")
    if match.empty:
        st.warning("The trigger transaction was not found in the decision table.")
    else:
        st.dataframe(match[["transaction_id", "event_timestamp", "source_account",
                            "destination_account", "amount", "currency", "decision",
                            "r5_risk_score", "related_alert_ids"]],
                     hide_index=True, use_container_width=True)
    st.markdown("**Account's last 20 transactions (up to the alert window end)**")
    history = (transactions.loc[(transactions.source_account == alert.source_account) &
                                (transactions.event_timestamp <= alert.window_end)]
               .sort_values(["event_timestamp", "transaction_id"], ascending=False).head(20))
    st.dataframe(history[["event_timestamp", "transaction_id", "destination_account",
                          "amount", "currency", "decision", "r5_risk_score"]],
                 hide_index=True, use_container_width=True)
