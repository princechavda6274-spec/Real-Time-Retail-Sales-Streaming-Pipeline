# Real-Time Retail Sales Streaming Pipeline

A real-time data pipeline that streams simulated retail sales through Kafka, processes them with Spark Structured Streaming, validates the data, and stores it as Parquet in AWS S3.

## Architecture

```mermaid
flowchart LR
    A[producer.py<br/>fake sales] -->|push| B[Kafka<br/>retail-sales]
    B -->|pull| C[Spark Structured Streaming<br/>Docker, 1-min window]
    C -->|valid records| D[S3<br/>sales_per_minute_docker_v2]
    C -->|invalid records| E[S3<br/>bad_records_docker_v3]
    D --> F[Spark SQL queries]
```

## Tech Stack

- Python, Apache Kafka (Docker), Apache Spark 3.5.1 (Docker) / PySpark 4.3.0 (local)
- Parquet, AWS S3 (direct `s3a://` write), AWS CLI
- Spark SQL, Git/GitHub

## What it does

1. `producer.py` generates fake sales for 5 stores and pushes them to Kafka (key = `store_id`). About 10% of records are intentionally invalid.
2. `spark_to_s3.py` reads the stream, validates each record, computes a 1-minute window total per store (with watermark), and writes Parquet directly to S3.
3. Invalid records go to a separate dead-letter folder in S3 with a failure `reason`.
4. `query_sales.py` runs Spark SQL (store-wise and minute-wise totals) on the local Parquet output.
5. `query_dq.py` runs inside Docker Spark to check good sales totals and bad-record counts grouped by `reason`.

## Output schema

- Valid (`sales_per_minute_docker_v2`): `window_start, window_end, store_id, total_sales`
- Invalid (`bad_records_docker_v3`): `raw_value, reason, received_at`

## Run with Docker (Spark in Linux)

Prerequisite: a `.env` file with `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and `AWS_DEFAULT_REGION` (never committed).

```bash
docker compose up -d
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --create --topic retail-sales --partitions 3 --bootstrap-server localhost:9092
python producer.py
MSYS_NO_PATHCONV=1 docker exec -it spark /opt/spark/bin/spark-submit \
  --master "local[*]" \
  --conf spark.jars.ivy=/tmp/ivy \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.apache.hadoop:hadoop-aws:3.3.4 \
  /app/spark_to_s3.py
```

Valid output: `s3://<your-bucket>/sales_per_minute_docker_v2/`
Invalid records: `s3://<your-bucket>/bad_records_docker_v3/`

## Run locally (Windows, older method)

1. `docker compose up -d` and create topic `retail-sales` (3 partitions)
2. `python producer.py`
3. `python spark_to_parquet.py`
4. `aws s3 cp output/sales_per_minute s3://<your-bucket>/sales_per_minute --recursive`
5. `python query_sales.py`

## Notes

- Direct `s3a://` streaming write hit a Windows state-store issue, so Spark runs in Docker (Linux) with `RocksDBStateStoreProvider` and a 30-second trigger.
- When resetting a checkpoint or changing the output schema, use a new S3 folder (e.g. `_v2`, `_v3`) so Spark does not skip batches that already exist in `_spark_metadata/`.
- AWS keys are never stored in the repo (`.env`, `output/`, `checkpoint/`, and `spark.log` are in `.gitignore`).