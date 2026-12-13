from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, to_timestamp, window, sum as _sum
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

spark = (
    SparkSession.builder.appName("retail-parquet")
    .master("local[*]")
        .config("spark.driver.host", "localhost")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .config("spark.executor.heartbeatInterval", "60s")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0,org.apache.hadoop:hadoop-aws:3.4.1")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("sale_id", IntegerType()),
    StructField("store_id", StringType()),
    StructField("product", StringType()),
    StructField("quantity", IntegerType()),
    StructField("price", IntegerType()),
    StructField("timestamp", StringType()),
])

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "retail-sales")
    .option("startingOffsets", "latest")
    .load()
)

sales = (
    raw.select(from_json(col("value").cast("string"), schema).alias("d"))
    .select("d.*")
    .withColumn("event_time", to_timestamp("timestamp"))
    .withColumn("amount", col("quantity") * col("price"))
)

per_minute = (
    sales.withWatermark("event_time", "1 minute")
    .groupBy(window("event_time", "1 minute"), "store_id")
    .agg(_sum("amount").alias("total_sales"))
    .select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        "store_id",
        "total_sales",
    )
)

query = (
    per_minute.writeStream.outputMode("append")
    .format("parquet")
    .option("path", "C:/kafka-setup/output/sales_per_minute")
    .option("checkpointLocation", "C:/kafka-setup/checkpoint/sales_per_minute")
    .start()
)
query.awaitTermination()