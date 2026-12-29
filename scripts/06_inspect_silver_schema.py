import os

from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

STORAGE_ACCOUNT = "bankingp2026"
STORAGE_KEY = os.environ["AZURE_STORAGE_KEY"]

builder = (
    SparkSession.builder
    .appName("InspectSilverSchema")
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

hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()

hadoop_conf.set(
    f"fs.azure.account.key.{STORAGE_ACCOUNT}.dfs.core.windows.net",
    STORAGE_KEY
)

tables = [
    "customers",
    "accounts",
    "transactions",
    "loans",
    "branches"
]

for table in tables:
    path = (
        f"abfss://silver@{STORAGE_ACCOUNT}"
        f".dfs.core.windows.net/{table}"
    )

    df = spark.read.format("delta").load(path)

    print(f"\n{'=' * 50}")
    print(f"TABLE: {table}")
    print(f"{'=' * 50}")

    df.printSchema()

    print("Record count:", df.count())

spark.stop()