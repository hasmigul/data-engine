from pyspark.sql import SparkSession

def create_spark(app_name="bs-etl"):
    return SparkSession.builder.appName(app_name).master("local[*]").getOrCreate()

def read_csv(spark, path, header=True):
    return spark.read.option("header", str(header).lower()).csv(path)
