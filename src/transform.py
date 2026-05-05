"""
transform.py
------------
Stage 3: PySpark transformations — clean, deduplicate, and aggregate
validated data. Outputs Parquet files partitioned by date for efficient
downstream analytics queries.
"""

import logging
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, FloatType, DateType

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

OUTPUT_PATH = "output/transformed"


def get_spark_session(app_name: str = "NGO_Pipeline_Transform") -> SparkSession:
    """Initialize and return a SparkSession."""
    spark = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.shuffle.partitions", "8")     # tune for dataset size
        .config("spark.sql.parquet.compression.codec", "snappy")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def define_schema() -> StructType:
    """Define the expected input schema for the NGO operations dataset."""
    return StructType([
        StructField("record_id",  IntegerType(), nullable=False),
        StructField("date",       StringType(),  nullable=False),
        StructField("department", StringType(),  nullable=True),
        StructField("amount",     FloatType(),   nullable=True),
        StructField("status",     StringType(),  nullable=True),
        StructField("region",     StringType(),  nullable=True),
    ])


def read_data(spark: SparkSession, filepath: str) -> DataFrame:
    """Read validated CSV data into a Spark DataFrame."""
    logger.info(f"Reading data from: {filepath}")
    df = spark.read.csv(filepath, header=True, schema=define_schema())
    logger.info(f"Loaded {df.count():,} rows.")
    return df


def clean_data(df: DataFrame) -> DataFrame:
    """
    Clean operations:
    - Cast date string to DateType
    - Standardize status and department to lowercase
    - Drop rows with null amount or record_id
    - Deduplicate on record_id (keep first occurrence)
    """
    logger.info("Running cleaning transformations...")

    df = (
        df
        .withColumn("date",       F.to_date(F.col("date"), "yyyy-MM-dd"))
        .withColumn("status",     F.lower(F.trim(F.col("status"))))
        .withColumn("department", F.lower(F.trim(F.col("department"))))
        .dropna(subset=["record_id", "amount"])
        .dropDuplicates(["record_id"])
    )

    logger.info(f"After cleaning: {df.count():,} rows.")
    return df


def add_derived_columns(df: DataFrame) -> DataFrame:
    """
    Add analytical derived columns:
    - year, month partitioning columns
    - amount_category: 'low' / 'medium' / 'high'
    - is_active flag
    """
    logger.info("Adding derived columns...")

    df = (
        df
        .withColumn("year",  F.year(F.col("date")))
        .withColumn("month", F.month(F.col("date")))
        .withColumn(
            "amount_category",
            F.when(F.col("amount") < 500,  F.lit("low"))
             .when(F.col("amount") < 2000, F.lit("medium"))
             .otherwise(F.lit("high"))
        )
        .withColumn("is_active", F.when(F.col("status") == "active", F.lit(1)).otherwise(F.lit(0)))
    )

    return df


def aggregate_by_department(df: DataFrame) -> DataFrame:
    """
    Aggregate total spend and record counts per department per month.
    Used for downstream reporting dashboards.
    """
    logger.info("Aggregating by department and month...")

    agg_df = (
        df
        .groupBy("year", "month", "department", "region")
        .agg(
            F.sum("amount").alias("total_amount"),
            F.count("record_id").alias("record_count"),
            F.avg("amount").alias("avg_amount"),
            F.sum("is_active").alias("active_count"),
        )
        .orderBy("year", "month", "department")
    )

    return agg_df


def write_parquet(df: DataFrame, path: str, partition_cols: list = None) -> None:
    """
    Write DataFrame to Parquet, optionally partitioned.

    Args:
        df:             DataFrame to write.
        path:           Output path (local or ADLS abfss:// URI).
        partition_cols: List of column names to partition by.
    """
    writer = df.write.mode("overwrite").format("parquet")
    if partition_cols:
        writer = writer.partitionBy(*partition_cols)
    writer.save(path)
    logger.info(f"Wrote Parquet data to: {path}")


def run_transform(input_path: str, output_path: str = OUTPUT_PATH) -> None:
    """
    Full transform flow: read → clean → enrich → aggregate → write.

    Args:
        input_path:  Path to validated CSV input (local or ADLS).
        output_path: Path to write Parquet output.
    """
    spark = get_spark_session()

    df = read_data(spark, input_path)
    df = clean_data(df)
    df = add_derived_columns(df)

    # Write clean detail records partitioned by year/month
    write_parquet(df, f"{output_path}/detail", partition_cols=["year", "month"])

    # Write aggregated summary
    agg_df = aggregate_by_department(df)
    write_parquet(agg_df, f"{output_path}/summary")

    logger.info("Transform stage complete.")
    spark.stop()


if __name__ == "__main__":
    run_transform(input_path="data/sample/sample_input.csv")
