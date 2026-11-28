from pyspark.sql import SparkSession

spark =( 
     SparkSession.builder
    .appName("test")
    .master("local[*]")
    .config("spark.driver.host", "127.0.0.1")
    .getOrCreate()
)

data = [
    ("S01", "Milk", 2, 60),
    ("S02", "Bread", 1, 40),
    ("S01", "Rice", 3, 120),
    ("S03", "Oil", 1, 150),
    ("S02", "Milk", 4, 60),
]
df = spark.createDataFrame(data, ["store_id", "product", "quantity", "price"])

df.show()

df.groupBy("store_id").sum("quantity").show()
