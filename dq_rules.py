from pyspark.sql.functions import col, current_timestamp, from_json, to_timestamp, when
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

SALE_SCHEMA = StructType([
    StructField("sale_id", IntegerType()),
    StructField("store_id", StringType()),
    StructField("product", StringType()),
    StructField("quantity", IntegerType()),
    StructField("price", IntegerType()),
    StructField("timestamp", StringType()),
])


def parse_and_validate(raw_df, value_col="raw_value"):
    return (
        raw_df.select(
            col(value_col).cast("string").alias("raw_value"),
            from_json(col(value_col).cast("string"), SALE_SCHEMA).alias("d"),
        )
        .withColumn(
            "event_time_parsed",
            to_timestamp(col("d.timestamp"), "yyyy-MM-dd HH:mm:ss"),
        )
        .withColumn(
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
            .when(col("event_time_parsed").isNull(), "bad_timestamp"),
        )
    )


def split_good_bad(parsed_df):
    sales = (
        parsed_df.filter(col("reason").isNull())
        .select("d.*", "event_time_parsed")
        .withColumnRenamed("event_time_parsed", "event_time")
        .withColumn("amount", col("quantity") * col("price"))
    )
    bad = (
        parsed_df.filter(col("reason").isNotNull())
        .select("raw_value", "reason", current_timestamp().alias("received_at"))
    )
    return sales, bad


def dedup_sales(sales_df, with_watermark=False):
    df = sales_df.withWatermark("event_time", "1 minute") if with_watermark else sales_df
    return df.dropDuplicates(["sale_id", "store_id", "event_time"])
