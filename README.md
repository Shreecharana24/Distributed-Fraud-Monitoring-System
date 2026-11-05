# Distributed Fraud Monitoring System

A real-time, distributed fraud detection and monitoring platform built using **Apache Kafka, Apache Spark Structured Streaming, HDFS, Apache Iceberg and Streamlit**.

The system processes continuous financial transactions, detects potentially fraudulent activity using event-time-based rules, generates account-level risk alerts, and provides an interactive dashboard for monitoring and investigation.

---

## 1. Project Overview

Financial institutions process thousands of transactions continuously, making real-time fraud detection essential. Traditional batch-based approaches may introduce delays in identifying suspicious activity.

This project implements a distributed, real-time fraud monitoring pipeline that:

- Ingests financial transactions continuously through Apache Kafka.
- Processes transaction streams using Apache Spark Structured Streaming.
- Detects suspicious activity using five predefined fraud detection rules.
- Handles duplicate events, out-of-order arrivals and late data.
- Stores transaction decisions and account-level risk alerts using Apache Iceberg on HDFS.
- Provides an interactive dashboard for fraud monitoring and investigation.
- Validates system correctness against a predefined ground-truth dataset.
- Evaluates fault tolerance and recovery through controlled failure experiments.

The primary focus is not only detecting fraudulent transactions but also evaluating the correctness, reliability and fault tolerance of a distributed streaming system.

## 2. Objectives

1. Build a multi-machine distributed streaming architecture.
2. Integrate Apache Kafka with Spark Structured Streaming.
3. Implement event-time-based fraud detection using sliding windows.
4. Handle duplicate transactions and late-arriving events.
5. Persist streaming results using Apache Iceberg and HDFS.
6. Develop an interactive fraud monitoring dashboard.
7. Implement an automated verification system against ground truth.
8. Evaluate system behaviour under failures and out-of-order event delivery.

## 3. System Architecture

The system consists of four virtual machines, each responsible for a specific part of the distributed pipeline.

![System Architecture](https://images.spr.so/cdn-cgi/imagedelivery/j42No7y-dcokJuNgXeA0ig/138e2880-2eaa-45f8-aab8-00e0d90a14de/image/w=1920,quality=90,fit=scale-down)

### Virtual Machine Responsibilities

| VM | Components | Responsibilities |
|---|---|---|
| VM1 | Kafka Producer + Broker | Generates synthetic transactions and publishes them to Kafka. |
| VM2 | Kafka Consumer + Spark Master + Driver | Consumes Kafka streams, executes fraud detection logic and coordinates distributed processing. |
| VM3 | Spark Worker + HDFS + Iceberg | Provides distributed computation, persistent storage, Iceberg tables and automated verification. |
| VM4 | Spark Worker + Dashboard | Provides distributed computation and the interactive fraud monitoring dashboard. |

**Application deployment:** The main Spark application is maintained and submitted from VM2. Spark distributes computation across the workers on VM3 and VM4. VM3 and VM4 do not require separate copies of the main Spark application.

HDFS is hosted on a single node in this project and is not configured as a distributed HDFS cluster.

### Data Flow

1. VM1 generates transactions from the input dataset.
2. Transactions are published continuously to a Kafka topic.
3. VM2 consumes the Kafka stream.
4. Spark Structured Streaming processes transactions using event-time windows and fraud detection rules.
5. Transaction decisions and account-level alerts are generated.
6. Results are persisted into Apache Iceberg tables backed by HDFS.
7. VM4's dashboard reads the stored results and presents fraud analytics.
8. VM3's verifier compares the generated outputs against ground truth.

## 4. Technology Stack

| Category | Technology | Purpose |
|---|---|---|
| Programming Language | Python | Producer, streaming application, verifier and dashboard |
| Message Broker | Apache Kafka | Transaction ingestion and event streaming |
| Stream Processing | Apache Spark Structured Streaming | Real-time transaction processing |
| Distributed Processing | Apache Spark | Distributed execution across workers |
| Distributed Storage | Hadoop HDFS | Persistent storage and checkpoints |
| Table Format | Apache Iceberg | Analytical tables, snapshots and metadata management |
| Query Engine | Spark SQL | Querying and analysing transaction data |
| Dashboard | Streamlit | Interactive fraud monitoring and investigation |
| Data Format | CSV / JSON / Parquet | Input and processed data |
| Version Control | Git + GitHub | Collaborative development and version management |

## 5. Dataset

The project uses a predefined transaction dataset containing 2,000 financial payment events.

**Input dataset:** [transactions.csv](https://github.com/Siya-Moghe/project-datasets/tree/main/fraud_monitoring_system/input)

The dataset contains transaction information such as:

- `event_id`
- `transaction_id`
- `source_account`
- `destination_account`
- `event_timestamp`
- `amount`
- `currency`

The dataset includes duplicate transactions to test deduplication and correctness.

### Ground Truth

The expected transaction decisions and account-level risk alerts are provided separately.

**Ground truth:** [Fraud Monitoring Ground Truth](https://github.com/Siya-Moghe/project-datasets/tree/main/fraud_monitoring_system/ground_truth)

Ground truth represents the expected output when events are processed in order and on time under the specified fraud detection rules.

It is used as the reference for the baseline run and subsequent verification experiments.

## 6. Fraud Detection Rules

The system implements five predefined rules.

| Rule | Description | Condition |
|---|---|---|
| R1 | High-value transaction | A single INR transaction of ₹50,000 or more. |
| R2 | High transaction frequency | Five or more payments from the same source account. |
| R3 | High cumulative transaction value | Two or more INR payments from the same source account totalling over ₹6,00,000. |
| R4 | Repeated destination | Three or more payments from the same source account to the same destination. |
| R5 | Final risk decision | Determines whether the transaction is approved, reviewed or blocked based on active rules. |

### R5: Decision Logic

The number of active rules determines the final transaction decision.

| Active Rules | Decision |
|---|---|
| 0 | APPROVE |
| Exactly 1 | REVIEW |
| 2 or more | BLOCK |

The system also records the number of triggered rules as the transaction's risk score.

### Event-Time Processing

The system uses event time rather than processing time.

- **Window duration:** 2 minutes.
- **Slide interval:** 30 seconds.
- **Allowed lateness:** 1 minute.
- **Deduplication:** Each `transaction_id` must be processed and decided only once.

R2, R3 and R4 evaluate rolling account activity across overlapping event-time windows.

A transaction can belong to multiple overlapping windows and is flagged if any applicable window satisfies the corresponding rule.

## 7. Data Storage

The system maintains two primary Apache Iceberg tables backed by HDFS.

### 7.1 `transaction_decisions`

Stores the final evaluation of each unique transaction.

| Column | Description |
|---|---|
| `transaction_id` | Unique transaction identifier |
| `source_account` | Sender account |
| `destination_account` | Receiver account |
| `event_timestamp` | Transaction event time |
| `evaluated_at` | Time at which the transaction was evaluated |
| `amount` | Transaction amount |
| `currency` | Transaction currency |
| `r1_triggered` – `r4_triggered` | Individual fraud rule results |
| `r5_risk_score` | Number of active rules |
| `r5_block_triggered` | Whether the blocking condition was satisfied |
| `decision` | APPROVE, REVIEW or BLOCK |
| `related_alert_ids` | Associated account-level alerts |

### 7.2 `account_risk_alerts`

Stores account-level alerts generated by R2, R3 and R4.

| Column | Description |
|---|---|
| `alert_id` | Unique alert identifier |
| `rule_id` | Triggered rule (R2, R3 or R4) |
| `source_account` | Account associated with the alert |
| `destination_account` | Destination account, applicable to R4 |
| `trigger_transaction_id` | Transaction associated with the trigger |
| `finding_scope` | WINDOW or PATTERN |
| `window_start` | Observation window start |
| `window_end` | Observation window end |
| `observed_count` | Number of observed transactions |
| `observed_amount_inr` | Total observed INR amount |
| `count_threshold` | Applicable count threshold |
| `amount_threshold_inr` | Applicable amount threshold |
| `supporting_transaction_ids` | Transactions supporting the alert |
| `explanation` | Human-readable explanation |
| `triggered_at` | Alert generation time |

## 8. Dashboard

The Streamlit dashboard provides an interactive interface for monitoring suspicious financial activity.

### Dashboard Features

**1. Key Performance Indicators**
- Total transactions processed.
- Total fraud alerts generated.
- Number of flagged accounts.
- Distribution of transaction decisions.

**2. Filters**
- Time range.
- Source account.
- Fraud detection rule.

**3. Visual Analytics**
- Alerts grouped by fraud detection rule.
- Transaction volume per minute.
- Alert volume per minute.
- Distribution of APPROVE, REVIEW and BLOCK decisions.

**4. Account Monitoring**
- List of flagged accounts.
- Associated fraud rules.
- Alert details and risk information.

**5. Transaction Investigation**

For a selected alert, the dashboard provides:
- Alert explanation.
- Associated transaction details.
- Account transaction history.
- Last 20 transactions associated with the account.
- Supporting information behind the fraud detection decision.

**6. Error Handling**

The dashboard displays clear error messages when data cannot be loaded or the underlying storage is unavailable.

## 9. Automated Verification

An automated verification script runs on VM3 to validate the correctness of the system's outputs.

The verifier compares the generated Iceberg table records against the provided ground-truth data.

### Verification Checks

- Missing transaction decisions.
- Duplicate transaction decisions.
- Incorrect fraud rule evaluations.
- Incorrect risk scores.
- Incorrect final decisions.
- Missing or unexpected account-level alerts.
- Incorrect alert metadata and supporting transactions.

The verifier reports discrepancies clearly so that the system can be evaluated after every experiment.

### Baseline Run

Before performing stress experiments, a clean baseline run is executed.

The baseline run uses:
- A fresh Kafka topic.
- A fresh HDFS checkpoint directory.
- Fresh Iceberg output tables.
- Events delivered in order and on time.

The resulting outputs are compared against ground truth to establish the correctness of the implementation.

## 10. Fault Tolerance and Stress Experiments

The system is evaluated under four controlled failure and disorder scenarios.

Each experiment is performed after the baseline run, and the verifier is executed to evaluate the resulting output.

| Experiment | Scenario | Objective |
|---|---|---|
| 1 | Kill and restart a Spark executor | Evaluate distributed task recovery. |
| 2 | Kill and restart the Spark master and driver using the same checkpoint | Evaluate streaming recovery and checkpoint-based state restoration. |
| 3 | Deliver events out of order by less than one minute | Evaluate handling of late-arriving events within the allowed lateness. |
| 4 | Deliver events out of order by more than one minute | Evaluate the effect of events arriving beyond the watermark threshold. |

### Experiment Evaluation

For every experiment, the following information is documented:

1. Initial system state.
2. Failure or disorder introduced.
3. Observed system behaviour.
4. Changes in generated transaction decisions.
5. Changes in account-level alerts.
6. Verification results against ground truth.
7. Final conclusion.

Screenshots, logs, Spark UI observations and verifier outputs are maintained as experimental evidence.

Each experiment is expected to complete within approximately 20 minutes.

## 11. Project Structure

The repository is organized into separate modules for each component.

```text
distributed-fraud-monitoring/
│
├── producer/
│   ├── producer.py
│   ├── transaction_generator.py
│   └── config.py
│
├── spark_app/
│   ├── fraud_streaming.py
│   ├── fraud_rules.py
│   ├── config.py
│   └── utils.py
│
├── storage/
│   ├── iceberg_tables.sql
│   └── hdfs_config/
│
├── verifier/
│   ├── verify.py
│   ├── ground_truth/
│   └── comparison.py
│
├── dashboard/
│   ├── app.py
│   ├── queries.py
│   └── components/
│
├── experiments/
│   ├── experiment_1/
│   ├── experiment_2/
│   ├── experiment_3/
│   └── experiment_4/
│
├── config/
│
├── screenshots/
│
├── requirements.txt
├── .gitignore
└── README.md
```
*The repository structure may evolve as implementation progresses.*

## 12. Execution and Deployment

The project follows a multi-VM deployment model.

| Machine | Execution |
| :--- | :--- |
| **VM1** | Start Kafka broker, create topic, and execute the transaction producer. |
| **VM2** | Start Spark master and submit the Structured Streaming application. |
| **VM3** | Run HDFS services, maintain Iceberg storage, and execute the verifier. |
| **VM4** | Start Spark worker and launch the Streamlit dashboard. |

The Spark application is submitted from VM2 and distributed across the registered Spark workers.

### Checkpoints

Streaming checkpoints are maintained on HDFS rather than local VM storage.

Separate topics, checkpoints, and Iceberg output tables are maintained for independent experimental runs.

**Example naming convention:**

| Run | Kafka Topic | Checkpoint | Decisions Table |
| :--- | :--- | :--- | :--- |
| **Run 1** | `transactions-run1` | `/checkpoints/run1` | `transaction_decisions_run1` |
| **Run 2** | `transactions-run2` | `/checkpoints/run2` | `transaction_decisions_run2` |

For the master and driver restart experiment, the same checkpoint and run-specific resources must be reused to test recovery.

---

## 13. Getting Started

### Prerequisites

- Four virtual machines with network connectivity.
- Python 3.x
- Apache Kafka
- Apache Spark with PySpark
- Hadoop HDFS
- Apache Iceberg
- Streamlit
- Git

### Clone the Repository

```bash
git clone https://github.com/Shreecharana24/Distributed-Fraud-Monitoring-System.git
cd distributed-fraud-monitoring
```

### Install Python Dependencies

``` bash
pip install -r requirements.txt
```

### Deployment

1.  Configure Kafka on VM1.
2.  Configure Spark Master and Driver on VM2.
3.  Configure Spark Worker, HDFS and Iceberg on VM3.
4.  Configure Spark Worker and dashboard dependencies on VM4.
5.  Verify network connectivity between all machines.
6.  Start the services in the required order.
7.  Execute the producer and submit the Spark application.
8.  Verify the generated Iceberg tables.
9.  Launch the dashboard.

*Detailed machine-specific installation and execution commands will be
documented as the implementation is finalized.*

## 14. Team Contributions

The project is developed collaboratively using Git and GitHub.

  Team Member   Assigned VM   Primary Responsibility
  ------------- ------------- -------------------------------------------------
  Member 1      VM1           Kafka Producer and Transaction Generation
  Member 2      VM2           Kafka Consumer and Spark Structured Streaming
  Member 3      VM3           HDFS, Apache Iceberg and Automated Verification
  Member 4      VM4           Spark Worker and Streamlit Dashboard

*Team member names and additional contributions will be updated here.*

## 15. Expected Outcomes

By completing this project, we aim to demonstrate:

-   A functioning distributed real-time transaction processing pipeline.
-   Accurate fraud detection using event-time-based rules.
-   Correct handling of duplicates and late-arriving events.
-   Persistent analytical storage using Apache Iceberg and HDFS.
-   Automated validation against known-correct ground truth.
-   Fault tolerance and recovery under controlled failures.
-   Interactive fraud monitoring and transaction investigation.

The final evaluation will focus on both functional correctness and the
system's behaviour under failure and disorder.

## 16. References

-   [Apache Kafka
    Documentation](https://kafka.apache.org/documentation/)
-   [Apache Spark Structured
    Streaming](https://spark.apache.org/docs/latest/streaming/index.html)
-   [Apache Hadoop Documentation](https://hadoop.apache.org/docs/)
-   [Apache Iceberg
    Documentation](https://iceberg.apache.org/docs/latest/)
-   [Streamlit Documentation](https://docs.streamlit.io/)
-   [Project Dataset and Ground
    Truth](https://github.com/Siya-Moghe/project-datasets/tree/main/fraud_monitoring_system/input)

------------------------------------------------------------------------

**Project:** Distributed Fraud Monitoring System\
**Domain:** Distributed Systems \| Real-Time Data Engineering \|
Financial Fraud Detection\
**Technologies:** Apache Kafka · Apache Spark · PySpark · HDFS · Apache
Iceberg · Spark SQL · Streamlit
