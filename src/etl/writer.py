def write_parquet(df, path, partition_by=None, mode='append'):
    # For local/testing we write parquet files. In production, could write to Hive or S3.
    if partition_by:
        df.write.mode(mode).partitionBy(*partition_by).parquet(path)
    else:
        df.write.mode(mode).parquet(path)
