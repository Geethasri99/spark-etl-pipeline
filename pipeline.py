"""
spark-etl-pipeline/pipeline.py
PySpark ETL: ingest from S3/local -> transform -> write Parquet
"""

import logging
import yaml
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, TimestampType
)
from transformations import clean_nulls, normalize_columns, apply_business_rules

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


def load_config(path="config/config.yaml"):
      with open(path) as f:
                return yaml.safe_load(f)


def build_spark(app_name):
      return (
                SparkSession.builder
                .appName(app_name)
                .config("spark.sql.parquet.compression.codec", "snappy")
                .config("spark.sql.shuffle.partitions", "200")
                .getOrCreate()
      )


RAW_SCHEMA = StructType([
      StructField("event_id",   StringType(),    True),
      StructField("user_id",    StringType(),    True),
      StructField("event_type", StringType(),    True),
      StructField("amount",     DoubleType(),    True),
      StructField("currency",   StringType(),    True),
      StructField("timestamp",  TimestampType(), True),
      StructField("region",     StringType(),    True),
])


def extract(spark, source):
      fmt, path = source.get("format", "csv"), source["path"]
      logger.info(f"Extracting {path} [{fmt}]")
      if fmt == "csv":
                return spark.read.schema(RAW_SCHEMA).option("header", True).csv(path)
elif fmt == "json":
        return spark.read.schema(RAW_SCHEMA).json(path)
    return spark.read.parquet(path)


def transform(df):
      df = clean_nulls(df, key_cols=["event_id", "user_id", "amount"])
      df = normalize_columns(df)
      df = apply_business_rules(df)
      return (
          df.withColumn("processed_at", F.current_timestamp())
            .withColumn("year",  F.year("timestamp"))
            .withColumn("month", F.month("timestamp"))
            .withColumn("day",   F.dayofmonth("timestamp"))
      )


def load(df, sink):
      df.write.mode(sink.get("mode", "overwrite")) \
          .partitionBy(*sink.get("partition_by", ["year", "month"])) \
          .parquet(sink["path"])
      logger.info(f"Data written to {sink['path']}")


def run():
      cfg   = load_config()
      spark = build_spark(cfg["app"]["name"])
      try:
                df = extract(spark, cfg["source"])
                df = transform(df)
                load(df, cfg["sink"])
                logger.info("Pipeline finished successfully")
except Exception as e:
        logger.error(f"Pipeline failed: {e}")
        raise
finally:
        spark.stop()


if __name__ == "__main__":
      run()
