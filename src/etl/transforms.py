from pyspark.sql.functions import col, when, lit, to_timestamp, concat_ws, year, month
from pyspark.sql import DataFrame

def apply_schema_and_rename(df: DataFrame) -> DataFrame:
    # Rename and cast columns according to common mapping
    df2 = df.withColumnRenamed('accountId', 'account_id')                     .withColumnRenamed('amt', 'amount')                     .withColumn('amount', col('amount').cast('double'))                     .withColumn('created_at', to_timestamp(col('createdAt')))
    return df2

def apply_business_rules(df: DataFrame, rules: dict) -> DataFrame:
    # rules example: {'tax_pct': 0.06, 'discount_threshold': 1200}
    df = df.withColumn('tax', when(col('amount').isNotNull(), col('amount') * lit(rules['tax_pct'])).otherwise(lit(None)))
    df = df.withColumn('final_amount', when(col('amount').isNotNull(), col('amount') + col('tax')).otherwise(lit(None)))
    df = df.withColumn('discount_flag', when(col('amount') >= rules['discount_threshold'], lit(True)).otherwise(lit(False)))
    # add partition columns
    df = df.withColumn('yyyy_mm', concat_ws('_', year(col('created_at')), month(col('created_at'))))
    return df

def validate_rows(df: DataFrame):
    valid = df.filter(col('account_id').isNotNull() & col('amount').isNotNull())
    invalid = df.subtract(valid)
    return valid, invalid
