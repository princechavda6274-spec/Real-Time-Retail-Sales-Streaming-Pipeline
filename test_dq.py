from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, to_timestamp, when
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

spark = SparkSession.builder.appName("test-dq").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

schema = StructType([
    StructField("sale_id", IntegerType()),
    StructField("store_id", StringType()),
    StructField("product", StringType()),
    StructField("quantity", IntegerType()),
    StructField("price", IntegerType()),
    StructField("timestamp", StringType()),
])

rows = [
    ("valid_1", '{"sale_id":1,"store_id":"S01","product":"Milk","quantity":2,"price":60,"timestamp":"2026-12-25 12:00:00"}'),
    ("valid_dup", '{"sale_id":1,"store_id":"S01","product":"Milk","quantity":2,"price":60,"timestamp":"2026-12-25 12:00:00"}'),
    ("valid_restart", '{"sale_id":1,"store_id":"S01","product":"Milk","quantity":2,"price":60,"timestamp":"2026-12-25 12:05:00"}'),
    ("corrupt_json", '{bad'),
    ("no_store", '{"sale_id":2,"store_id":"","product":"Bread","quantity":1,"price":40,"timestamp":"2026-12-25 12:00:00"}'),
    ("bad_qty", '{"sale_id":3,"store_id":"S02","product":"Rice","quantity":0,"price":120,"timestamp":"2026-12-25 12:00:00"}'),
    ("neg_price", '{"sale_id":4,"store_id":"S03","product":"Oil","quantity":1,"price":-150,"timestamp":"2026-12-25 12:00:00"}'),
    ("text_price", '{"sale_id":5,"store_id":"S04","product":"Soap","quantity":1,"price":"abc","timestamp":"2026-12-25 12:00:00"}'),
    ("bad_ts", '{"sale_id":6,"store_id":"S05","product":"Milk","quantity":1,"price":60,"timestamp":"not-a-time"}'),
]

raw = spark.createDataFrame(rows, ["case", "raw_value"])

parsed = raw.select(
    "case",
    "raw_value",
    from_json(col("raw_value"), schema).alias("d"),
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

print("=== DQ RESULTS ===")
parsed.select("case", "reason").show(truncate=False)

results = {r["case"]: r["reason"] for r in parsed.select("case", "reason").collect()}
assert results["valid_1"] is None
assert results["corrupt_json"] == "not_json_or_corrupt"
assert results["no_store"] == "store_missing"
assert results["bad_qty"] == "bad_quantity"
assert results["neg_price"] == "bad_price"
assert results["bad_ts"] == "bad_timestamp"
assert results["text_price"] in ("bad_price", "not_json_or_corrupt")

deduped = (
    parsed.filter(col("reason").isNull())
    .select("d.*", col("event_time_parsed").alias("event_time"))
    .dropDuplicates(["sale_id", "store_id", "event_time"])
)
cnt = deduped.count()
print("Valid rows after dedup (expected 2):", cnt)
assert cnt == 2

print("ALL TESTS PASSED!")
spark.stop()