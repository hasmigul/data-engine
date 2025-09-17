import pytest
from pyspark.sql import SparkSession
from etl.transforms import apply_schema_and_rename, apply_business_rules

@pytest.fixture(scope='session')
def spark_session():
    spark = SparkSession.builder.master("local[1]").appName("pytest-spark").getOrCreate()
    yield spark
    spark.stop()

def test_apply_business_rules(spark_session):
    data = [("A1", "100.0", "2025-09-01 10:00:00")]
    df = spark_session.createDataFrame(data, schema=["accountId", "amt", "createdAt"])
    df2 = apply_schema_and_rename(df)
    rules = {'tax_pct': 0.05, 'discount_threshold': 50}
    df3 = apply_business_rules(df2, rules)
    row = df3.collect()[0]
    assert abs(row['tax'] - 5.0) < 1e-6
    assert row['discount_flag'] is True
