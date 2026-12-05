from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("read")
    .master("local[*]")
    .config("spark.driver.host", "localhost")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

df = spark.read.parquet("C:/kafka-setup/output/sales_per_minute")
df.orderBy("window_start", "store_id").show(20, truncate=False)
print("Total rows:", df.count())