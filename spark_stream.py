from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, sum as _sum
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

spark = (
    SparkSession.builder.appName("retail-stream")
    .master("local[*]")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0")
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
)

totals = (
    sales.withColumn("amount", col("quantity") * col("price"))
    .groupBy("store_id")
    .agg(_sum("amount").alias("total_sales"))
)

query = (
    totals.writeStream.outputMode("complete")
    .format("console")
    .start()
)
query.awaitTermination()
