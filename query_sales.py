from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("query")
    .master("local[*]")
    .config("spark.driver.host", "localhost")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

df = spark.read.parquet("C:/kafka-setup/output/sales_per_minute")
df.createOrReplaceTempView("sales")

print("1) Store-wise total sales")
spark.sql("""
    SELECT store_id, SUM(total_sales) AS total
    FROM sales
    GROUP BY store_id
    ORDER BY total DESC
""").show()

print("2) Minute-wise total (badha stores)")
spark.sql("""
    SELECT window_start, SUM(total_sales) AS total
    FROM sales
    GROUP BY window_start
    ORDER BY window_start
""").show(truncate=False)

