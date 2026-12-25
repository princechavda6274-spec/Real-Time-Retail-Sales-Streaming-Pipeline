from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("query-dq")
    .master("local[*]")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

print("=== 1) GOOD SALES (sales_per_minute_docker_v2) ===")
good = spark.read.parquet("/app/output/sales_v2")
good.createOrReplaceTempView("sales")
print("Good rows:", good.count())
spark.sql("""
    SELECT store_id, SUM(total_sales) AS total, COUNT(*) AS windows
    FROM sales
    GROUP BY store_id
    ORDER BY total DESC
""").show()

print("=== 2) BAD RECORDS (bad_records_docker_v3) ===")
bad = spark.read.parquet("/app/output/bad_v3")
bad.createOrReplaceTempView("bad")
print("Bad rows:", bad.count())
spark.sql("""
    SELECT reason, COUNT(*) AS cnt
    FROM bad
    GROUP BY reason
    ORDER BY cnt DESC
""").show(truncate=False)

print("=== 3) SAMPLE BAD RECORDS ===")
bad.select("reason", "raw_value").show(10, truncate=False)

spark.stop()