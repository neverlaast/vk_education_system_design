# VK Education: Data Warehousing

My solutions to hands-on assignments from the VK Education DWH (Data Storage Technologies) course (Technopark, Bauman Moscow State Technical University).
The work covers batch processing with Hadoop and Spark, a sharded ClickHouse cluster, historical dimensions (SCD2), Airflow orchestration, and an end-to-end warehouse for an online cinema.

## Homeworks

| # | Topic | What was done |
|---|-------|---------------|
| [1.1](hw1_1) | Hadoop MapReduce | Hadoop Streaming jobs in Python: word count and top-5 sites per date |
| [1.2](hw1_2) | Apache Spark | The same two tasks with the RDD and DataFrame APIs, results compared with the MapReduce output |
| [1.3](hw1_3) | ClickHouse | Replicated and distributed tables on a 2-shard, 2-replica cluster: raw layer with TTL, materialized views for aggregates and counters, deduplication, query performance comparison |
| [2.1](hw2_1) | SCD Type 2 | User profile history built from an event log with Spark window functions, stored as Parquet in S3-compatible storage |
| [2.2](hw2_2) | Spark JOIN optimization | Comparison of JOIN strategies (auto, broadcast, sort-merge, shuffle hash), data skew analysis with broadcast and salted joins, user feature calculation |
| [2.3](hw_2_3) | Airflow orchestration | Scheduled DAG that builds daily SCD2 snapshots and a point-in-time campaign recipient mart, with idempotent reruns and data quality checks |

## Final Project

| Project | What was done |
|---------|---------------|
| [Online cinema DWH](final_project/solution) | Kafka ingestion, a live layer in ClickHouse, raw archive in MinIO, Spark batch recalculation (deduplication, SCD2, historical JOIN, data marts) orchestrated by Airflow, and a unified report that combines batch and live data without double counting |

Architecture diagram: [architecture.png](final_project/solution/architecture.png). Design rationale (in Russian): [design_decisions.md](final_project/solution/design_decisions.md).

## Stack

Python, SQL, Apache Hadoop, Apache Spark (PySpark), Apache Hive, ClickHouse, Apache Kafka, Apache Airflow, MinIO, RustFS, PostgreSQL, Docker Compose

Large input datasets for some assignments are not included in the repository. Credentials in the configuration files are for local training containers only.
