# Real-Time Retail Sales Streaming Pipeline

A real-time data pipeline that streams simulated retail sales through Kafka, processes them with Spark Structured Streaming, deduplicates and validates the data, and stores it as Parquet in AWS S3.

## Architecture
## Tech Stack
- Python, Apache Kafka (Docker), Apache Spark 3.5.1 (Docker) / PySpark 4.3.0 (local)
- Parquet, AWS S3 (direct `s3a://` write), AWS CLI
- Spark SQL, Git/GitHub

## What it does
- `producer.py` generates fake sales for 5 stores and pushes them to Kafka (`key = store_id`). About 10% of records are intentionally invalid and ~5% of valid records are duplicated.
- `spark_to_s3.py` reads the stream, validates each record (with a failure reason), deduplicates valid sales using composite key `["sale_id", "store_id", "event_time"]`, computes a 1-minute window total per store (with watermark), and writes Parquet directly to S3.
- Invalid records go to a separate dead-letter folder in S3 with `raw_value`, `reason`, and `received_at`.
- `query_dq.py` runs inside Docker Spark to check good sales totals and bad-record counts grouped by reason.
- `test_dq.py` runs offline DQ and deduplication checks (valid, corrupt JSON, missing store, bad quantity, negative/text price, bad timestamp, and duplicate/restart cases).
- `query_sales.py` runs Spark SQL (store-wise and minute-wise totals) on the older local Parquet output.

## Output schema
- Valid (`sales_per_minute_docker_v4`): `window_start`, `window_end`, `store_id`, `total_sales`
- Invalid (`bad_records_docker_v4`): `raw_value`, `reason`, `received_at`
- `reason` values: `not_json_or_corrupt`, `store_missing`, `bad_quantity`, `bad_price`, `bad_timestamp`

## Run with Docker (Spark in Linux)

Prerequisite: copy `.env.example` to `.env` and fill in `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and `AWS_DEFAULT_REGION` (never commit `.env`).

```bash
docker compose up -d
MSYS_NO_PATHCONV=1 docker exec -u root spark chown -R 185:185 /tmp/ckpt
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --create --topic retail-sales --partitions 3 --bootstrap-server localhost:9092
python producer.py
MSYS_NO_PATHCONV=1 docker exec -it spark /opt/spark/bin/spark-submit \
  --master "local[*]" \
  --conf spark.jars.ivy=/tmp/ivy \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.apache.hadoop:hadoop-aws:3.3.4 \
  /app/spark_to_s3.py
```

Valid output: `s3://<your-bucket>/sales_per_minute_docker_v4/`  
Invalid records: `s3://<your-bucket>/bad_records_docker_v4/`

## Run offline DQ test
```bash
MSYS_NO_PATHCONV=1 docker exec spark /opt/spark/bin/spark-submit --master "local[*]" /app/test_dq.py
```

## Run locally (Windows, older method)
- `docker compose up -d` and create topic `retail-sales` (3 partitions)
- `python producer.py`
- `python spark_to_parquet.py`
- `aws s3 cp output/sales_per_minute s3://<your-bucket>/sales_per_minute --recursive`
- `python query_sales.py`

## Notes
- Direct `s3a://` streaming write hit a Windows state-store issue, so Spark runs in Docker (Linux) with `RocksDBStateStoreProvider` and a 30-second trigger.
- Checkpoints persist in the Docker named volume `spark_ckpt` (`/tmp/ckpt`). Avoid `docker compose down -v` if you want to keep checkpoints.
- When resetting a checkpoint or changing the output schema, use a new S3 folder (e.g. `_v2`, `_v3`, `_v4`) so Spark does not skip batches that already exist in `_spark_metadata/`.
- Deduplication uses `["sale_id", "store_id", "event_time"]` (not `sale_id` alone) so producer restarts don't drop valid sales and watermark state cleanup works properly.
- AWS keys are never stored in the repo (`.env`, `output/`, `checkpoint/`, `error_log.txt`, and `spark.log` are in `.gitignore`).
