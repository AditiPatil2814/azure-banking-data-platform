import os

from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

# 1. Azure configuration
STORAGE_ACCOUNT = "bankingp2026"
STORAGE_KEY = os.environ["AZURE_STORAGE_KEY"]

# 2. Configure Spark
builder = (
    SparkSession.builder
    .appName("AzureConnectionTest")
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

# 3. Load Delta Lake and Hadoop Azure connector together
builder = configure_spark_with_delta_pip(
    builder,
    extra_packages=[
        "org.apache.hadoop:hadoop-azure:3.3.4"
    ]
)

spark = builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

try:
    # 4. Configure Azure authentication
    hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()

    hadoop_conf.set(
        f"fs.azure.account.key.{STORAGE_ACCOUNT}.dfs.core.windows.net",
        STORAGE_KEY
    )

    # 5. Connect to ADLS Gen2
    path = (
        f"abfss://landing@{STORAGE_ACCOUNT}"
        ".dfs.core.windows.net/"
    )

    azure_path = spark._jvm.org.apache.hadoop.fs.Path(path)
    fs = azure_path.getFileSystem(hadoop_conf)

    files = fs.listStatus(azure_path)

    print("\nAzure connection successful!")
    print("\nFiles available in landing container:")

    for file in files:
        print("-", file.getPath().getName())

    print("\nTotal files:", len(files))

except Exception as e:
    print("\nAzure connection failed!")
    print(str(e))
    raise

finally:
    spark.stop()