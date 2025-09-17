import sys
import yaml
from etl.reader import create_spark, read_csv
from etl.transforms import apply_schema_and_rename, apply_business_rules, validate_rows
from etl.writer import write_parquet
import os

def load_conf(path):
    with open(path) as f:
        return yaml.safe_load(f)

def ensure_output(path):
    os.makedirs(path, exist_ok=True)

def run(conf_path="conf/env.yaml"):
    cfg = load_conf(conf_path)
    spark = create_spark("bs-etl-local")
    df_raw = read_csv(spark, cfg['source']['path'], header=cfg['source'].get('header', True))
    df = apply_schema_and_rename(df_raw)
    rules = cfg['business_rules'][cfg['rules_version']]
    df = apply_business_rules(df, rules)
    valid, invalid = validate_rows(df)

    out_path = cfg['target']['path']
    ensure_output(out_path)
    write_parquet(valid, out_path, partition_by=cfg['target'].get('partition_by', None), mode='append')
    # write invalid to quarantine folder
    write_parquet(invalid, os.path.join(out_path, "quarantine"), mode='overwrite')

    print("Job completed. Valid rows:", valid.count(), "Invalid rows:", invalid.count())

if __name__ == '__main__':
    conf = sys.argv[1] if len(sys.argv) > 1 else "conf/env.yaml"
    run(conf)
