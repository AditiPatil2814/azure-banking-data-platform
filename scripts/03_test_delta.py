from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip
from pathlib import Path
import shutil

# Configure Spark with Delta Lake
builder = (
    SparkSession.builder
    .appName("DeltaLakeLocalTest")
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

spark = configure_spark_with_delta_pip(builder).getOrCreate()

# Sample banking data
data = [
    (1, "ACC001", 5000),
    (2, "ACC002", 7500),
    (3, "ACC003", 9000)
]

columns = ["customer_id", "account_id", "balance"]

df = spark.createDataFrame(data, columns)

# Save as a Delta table
output_path = "data/delta_test"

if Path(output_path).exists():
    shutil.rmtree(output_path)

df.write.format("delta").mode("overwrite").save(output_path)

# Read Delta table
result = spark.read.format("delta").load(output_path)

print("Delta Lake test successful!")
result.show()

spark.stop()