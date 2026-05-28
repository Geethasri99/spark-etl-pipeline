"""
transformations.py - Reusable PySpark transformation functions
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
import logging

logger = logging.getLogger(__name__)


def clean_nulls(df: DataFrame, key_cols: list) -> DataFrame:
      """Drop rows with nulls in critical columns."""
      before = df.count()
      df = df.dropna(subset=key_cols)
      dropped = before - df.count()
      if dropped:
                logger.warning(f"Dropped {dropped} rows with null key columns")
            return df


def normalize_columns(df: DataFrame) -> DataFrame:
      """Standardize string columns: lowercase + trim."""
    str_cols = [f.name for f in df.schema.fields if str(f.dataType) == "StringType()"]
    for col in str_cols:
              df = df.withColumn(col, F.lower(F.trim(F.col(col))))
          return df


def apply_business_rules(df: DataFrame) -> DataFrame:
      """Enforce domain-specific data quality rules."""
    df = df.filter(F.col("amount") > 0)
    df = df.withColumn(
              "amount_usd",
              F.when(F.col("currency") == "eur", F.col("amount") * 1.08)
               .when(F.col("currency") == "gbp", F.col("amount") * 1.27)
               .otherwise(F.col("amount"))
    )
    df = df.withColumn(
              "event_category",
              F.when(F.col("amount_usd") >= 10000, "high_value")
               .when(F.col("amount_usd") >= 1000,  "mid_value")
               .otherwise("standard")
    )
    return df


def deduplicate(df: DataFrame, key_cols: list, order_col: str = "timestamp") -> DataFrame:
      """Keep the latest record per key."""
    from pyspark.sql.window import Window
    w = Window.partitionBy(key_cols).orderBy(F.col(order_col).desc())
    return (
              df.withColumn("_rn", F.row_number().over(w))
                .filter(F.col("_rn") == 1)
                .drop("_rn")
    )
