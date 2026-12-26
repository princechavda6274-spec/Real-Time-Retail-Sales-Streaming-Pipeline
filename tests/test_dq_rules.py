import pytest
from pyspark.sql import SparkSession
from dq_rules import dedup_sales, parse_and_validate, split_good_bad


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.appName("pytest-dq")
        .master("local[*]")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def test_valid_record_and_amount(spark):
    raw = spark.createDataFrame(
        [('{"sale_id":1,"store_id":"S01","product":"Milk","quantity":2,"price":60,"timestamp":"2026-12-26 12:00:00"}',)],
        ["raw_value"],
    )
    sales, bad = split_good_bad(parse_and_validate(raw))
    rows = sales.collect()
    assert len(rows) == 1
    assert rows[0]["amount"] == 120
    assert bad.count() == 0


@pytest.mark.parametrize(
    "payload,expected_reason",
    [
        ("{bad", "not_json_or_corrupt"),
        ('{"sale_id":2,"store_id":"","product":"Bread","quantity":1,"price":40,"timestamp":"2026-12-26 12:00:00"}', "store_missing"),
        ('{"sale_id":3,"store_id":"S02","product":"Rice","quantity":0,"price":120,"timestamp":"2026-12-26 12:00:00"}', "bad_quantity"),
        ('{"sale_id":4,"store_id":"S03","product":"Oil","quantity":1,"price":-150,"timestamp":"2026-12-26 12:00:00"}', "bad_price"),
        ('{"sale_id":5,"store_id":"S04","product":"Soap","quantity":1,"price":"abc","timestamp":"2026-12-26 12:00:00"}', "bad_price"),
        ('{"sale_id":6,"store_id":"S05","product":"Milk","quantity":1,"price":60,"timestamp":"not-a-time"}', "bad_timestamp"),
    ],
)
def test_invalid_reasons(spark, payload, expected_reason):
    raw = spark.createDataFrame([(payload,)], ["raw_value"])
    sales, bad = split_good_bad(parse_and_validate(raw))
    assert sales.count() == 0
    bad_rows = bad.collect()
    assert len(bad_rows) == 1
    assert bad_rows[0]["reason"] == expected_reason
    assert set(bad.columns) == {"raw_value", "reason", "received_at"}


def test_dedup_composite_key_allows_producer_restart(spark):
    rows = [
        ('{"sale_id":1,"store_id":"S01","product":"Milk","quantity":2,"price":60,"timestamp":"2026-12-26 12:00:00"}',),
        ('{"sale_id":1,"store_id":"S01","product":"Milk","quantity":2,"price":60,"timestamp":"2026-12-26 12:00:00"}',),
        ('{"sale_id":1,"store_id":"S01","product":"Milk","quantity":2,"price":60,"timestamp":"2026-12-26 12:05:00"}',),
    ]
    raw = spark.createDataFrame(rows, ["raw_value"])
    sales, _ = split_good_bad(parse_and_validate(raw))
    deduped = dedup_sales(sales, with_watermark=False)
    assert deduped.count() == 2
