from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, to_timestamp, window, sum as _sum, current_timestamp, when
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

spark = (
    SparkSession.builder.appName("retail-s3")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.apache.hadoop:hadoop-aws:3.3.4")
    .config("spark.hadoop.fs.s3a.endpoint", "s3" + ".ap-southeast-2." + "amazonaws.com")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.sql.streaming.stateStore.providerClass",
            "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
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
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "retail-sales")
    .option("startingOffsets", "latest")
    .load()
)

parsed = raw.select(
    col("value").cast("string").alias("raw_value"),
    from_json(col("value").cast("string"), schema).alias("d"),
).withColumn(
    "event_time_parsed", to_timestamp(col("d.timestamp"), "yyyy-MM-dd HH:mm:ss")
).withColumn(
    "reason",
    when(
        col("d").isNull()
        | (
            col("d.sale_id").isNull()
            & col("d.store_id").isNull()
            & col("d.product").isNull()
            & col("d.quantity").isNull()
            & col("d.price").isNull()
            & col("d.timestamp").isNull()
        ),
        "not_json_or_corrupt",
    )
    .when(col("d.store_id").isNull() | (col("d.store_id") == ""), "store_missing")
    .when(col("d.quantity").isNull() | (col("d.quantity") <= 0), "bad_quantity")
    .when(col("d.price").isNull() | (col("d.price") <= 0), "bad_price")
    .when(col("event_time_parsed").isNull(), "bad_timestamp")
)

sales = (
    parsed.filter(col("reason").isNull())
    .select("d.*", "event_time_parsed")
    .withColumnRenamed("event_time_parsed", "event_time")
    .withColumn("amount", col("quantity") * col("price"))
)
bad = (
    parsed.filter(col("reason").isNotNull())
    .select("raw_value", "reason", current_timestamp().alias("received_at"))
)

deduped = (
    sales.withWatermark("event_time", "1 minute")
    .dropDuplicates(["sale_id", "store_id", "event_time"])
)

per_minute = (
    deduped.groupBy(window("event_time", "1 minute"), "store_id")
    .agg(_sum("amount").alias("total_sales"))
    .select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        "store_id",
        "total_sales",
    )
)

good_q = (
    per_minute.writeStream.outputMode("append")
    .format("parquet")
    .option("path", "s3a://prince.chavda-6274/sales_per_minute_docker_v4")
    .option("checkpointLocation", "/tmp/ckpt/sales_per_minute_v6")
    .trigger(processingTime="30 seconds")
    .start()
)
bad_q = (
    bad.writeStream.outputMode("append")
    .format("parquet")
    .option("path", "s3a://prince.chavda-6274/bad_records_docker_v4")
    .option("checkpointLocation", "/tmp/ckpt/bad_records_v4")
    .trigger(processingTime="30 seconds")
    .start()
)

spark.streams.awaitAnyTermination()

