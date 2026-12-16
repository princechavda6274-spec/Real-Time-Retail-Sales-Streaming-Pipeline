# Real-Time Retail Sales Streaming Pipeline

A real-time data pipeline that streams simulated retail sales through Kafka, processes them with Spark Structured Streaming, stores them as Parquet, and uploads them to AWS S3.


## architecture

```mermaid
flowchart LR
    A[producer.py<br/>fake sales] -->|push| B[Kafka<br/>retail-sales]
    B -->|pull| C[Spark Structured Streaming<br/>1-min window]
    C --> D[Parquet<br/>laptop]
    D -->|aws s3 cp| E[AWS S3]
    E --> F[Spark SQL queries]
```


## Tech Stack

- Python, Apache Kafka (Docker), PySpark 4.3.0
- Parquet, AWS S3, AWS CLI
- Spark SQL, Git/GitHub

## What it does

1. `producer.py` generates fake sales for 5 stores and pushes them to Kafka (key = store_id).
2. `spark_to_parquet.py` reads the stream, computes a 1-minute window total per store (with watermark), and writes Parquet.
3. Parquet files are uploaded to S3 with `aws s3 cp`.
4. `query_sales.py` runs Spark SQL (store-wise and minute-wise totals).

## Output schema

window_start, window_end, store_id, total_sales

## How to run

1. `docker compose up -d` and create topic `retail-sales` (3 partitions)
2. `python producer.py`
3. `python spark_to_parquet.py`
4. `aws s3 cp output/sales_per_minute s3://<your-bucket>/sales_per_minute --recursive`
5. `python query_sales.py`

## Notes

- Direct `s3a://` streaming write hit a Windows state-store issue, so Parquet is written locally and uploaded with the AWS CLI.
- AWS keys are never stored in the repo.
