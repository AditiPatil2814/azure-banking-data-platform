import os
import uuid
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, lit
from delta import configure_spark_with_delta_pip

# --------------------------------------------------
# 1. Azure Storage Configuration
# --------------------------------------------------

STORAGE_ACCOUNT = "bankingp2026"
STORAGE_KEY = os.environ["AZURE_STORAGE_KEY"]

LANDING_PATH = (
    f"abfss://landing@{STORAGE_ACCOUNT}"
    ".dfs.core.windows.net/"
)

BRONZE_PATH = (
    f"abfss://bronze@{STORAGE_ACCOUNT}"
    ".dfs.core.windows.net/"
)

# --------------------------------------------------
# 2. Spark and Delta Configuration
# --------------------------------------------------

builder = (
    SparkSession.builder
    .appName("BankingBronzeIngestion")
    .master("local[*]")
    .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension"
    )
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog"
    )
)

builder = configure_spark_with_delta_pip(
    builder,
    extra_packages=[
        "org.apache.hadoop:hadoop-azure:3.3.4"
    ]
)

spark = builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# --------------------------------------------------
# 3. Azure Authentication
# --------------------------------------------------

hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()

hadoop_conf.set(
    f"fs.azure.account.key.{STORAGE_ACCOUNT}.dfs.core.windows.net",
    STORAGE_KEY
)

# --------------------------------------------------
# 4. Dataset Names
# --------------------------------------------------

datasets = [
    "customers",
    "accounts",
    "transactions",
    "loans",
    "branches"
]

# --------------------------------------------------
# 5. Generate Batch ID
# --------------------------------------------------

batch_id = str(uuid.uuid4())

print("\nStarting Bronze ingestion")
print("Batch ID:", batch_id)

# --------------------------------------------------
# 6. Read CSV and Write Delta
# --------------------------------------------------

try:

    for table in datasets:

        print(f"\nProcessing {table}...")

        source_path = f"{LANDING_PATH}{table}.csv"
        target_path = f"{BRONZE_PATH}{table}"

        # Read source CSV
        df = (
            spark.read
            .option("header", True)
            .option("inferSchema", True)
            .csv(source_path)
        )

        # Add ingestion metadata
        df = (
            df
            .withColumn(
                "_ingestion_timestamp",
                current_timestamp()
            )
            .withColumn(
                "_batch_id",
                lit(batch_id)
            )
        )

        # Write Delta table
        df.write \
            .format("delta") \
            .mode("errorifexists") \
            .save(target_path)

        print(f"{table} successfully loaded into Bronze")
        print("Records:", df.count())

    print("\nBronze ingestion completed successfully!")

except Exception as e:

    print("\nBronze ingestion failed!")
    print(str(e))
    raise

finally:
    spark.stop()