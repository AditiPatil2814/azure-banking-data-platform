import os
import uuid

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    lit,
    current_timestamp,
    trim,
    when
)
from delta import configure_spark_with_delta_pip

# --------------------------------------------------
# 1. CONFIGURATION
# --------------------------------------------------

STORAGE_ACCOUNT = "bankingp2026"
STORAGE_KEY = os.environ["AZURE_STORAGE_KEY"]

BRONZE_PATH = (
    f"abfss://bronze@{STORAGE_ACCOUNT}"
    ".dfs.core.windows.net/"
)

SILVER_PATH = (
    f"abfss://silver@{STORAGE_ACCOUNT}"
    ".dfs.core.windows.net/"
)

REJECTED_PATH = (
    f"abfss://rejected@{STORAGE_ACCOUNT}"
    ".dfs.core.windows.net/"
)

# --------------------------------------------------
# 2. SPARK CONFIGURATION
# --------------------------------------------------

builder = (
    SparkSession.builder
    .appName("BankingSilverTransformation")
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
# 3. AZURE AUTHENTICATION
# --------------------------------------------------

hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()

hadoop_conf.set(
    f"fs.azure.account.key.{STORAGE_ACCOUNT}.dfs.core.windows.net",
    STORAGE_KEY
)

batch_id = str(uuid.uuid4())

# --------------------------------------------------
# 4. HELPER FUNCTIONS
# --------------------------------------------------

def clean_dataframe(df):

    # Trim whitespace and convert empty strings to null
    for field in df.schema.fields:

        if field.dataType.simpleString() == "string":

            df = df.withColumn(
                field.name,
                when(
                    trim(col(field.name)) == "",
                    None
                ).otherwise(trim(col(field.name)))
            )

    return df


def save_rejected(df, table_name):

    if df.limit(1).count() > 0:

        rejected_df = (
            df
            .withColumn(
                "_rejection_timestamp",
                current_timestamp()
            )
            .withColumn(
                "_batch_id",
                lit(batch_id)
            )
        )

        target = f"{REJECTED_PATH}{table_name}"

        rejected_df.write \
            .format("delta") \
            .mode("errorifexists") \
            .save(target)

        print(
            f"{table_name}: rejected records = "
            f"{rejected_df.count()}"
        )


def remove_invalid_primary_keys(df, primary_key):

    # Separate records with missing primary keys
    invalid = df.filter(
        col(primary_key).isNull()
    ).withColumn(
        "rejection_reason",
        lit("Missing primary key")
    )

    valid = df.filter(
        col(primary_key).isNotNull()
    )

    # Keep one record per primary key
    duplicate_keys = (
        valid.groupBy(primary_key)
        .count()
        .filter(col("count") > 1)
        .select(primary_key)
    )

    duplicates = (
        valid.join(
            duplicate_keys,
            on=primary_key,
            how="inner"
        )
        .withColumn(
            "rejection_reason",
            lit("Duplicate primary key")
        )
    )

    # Keep one record for each duplicated key
    cleaned = valid.dropDuplicates([primary_key])

    return cleaned, invalid, duplicates


def validate_foreign_key(
    df,
    parent_df,
    foreign_key,
    parent_key
):

    invalid = (
        df.filter(col(foreign_key).isNotNull())
        .join(
            parent_df.select(parent_key),
            df[foreign_key] == parent_df[parent_key],
            "left_anti"
        )
        .withColumn(
            "rejection_reason",
            lit(f"Invalid foreign key: {foreign_key}")
        )
    )

    valid = df.join(
        invalid.select(*df.columns),
        on=df.columns,
        how="left_anti"
    )

    return valid, invalid


# --------------------------------------------------
# 5. READ BRONZE TABLES
# --------------------------------------------------

tables = [
    "customers",
    "branches",
    "accounts",
    "transactions",
    "loans"
]

bronze_data = {}

for table in tables:

    print(f"Reading Bronze table: {table}")

    path = f"{BRONZE_PATH}{table}"

    df = spark.read.format("delta").load(path)

    bronze_data[table] = clean_dataframe(df)


# --------------------------------------------------
# 6. PRIMARY KEY VALIDATION
# --------------------------------------------------

primary_keys = {
    "customers": "customer_id",
    "branches": "branch_id",
    "accounts": "account_id",
    "transactions": "transaction_id",
    "loans": "loan_id"
}

silver_data = {}
rejected_data = {}

for table, primary_key in primary_keys.items():

    print(f"Cleaning {table}...")

    cleaned, invalid, duplicates = (
        remove_invalid_primary_keys(
            bronze_data[table],
            primary_key
        )
    )

    silver_data[table] = cleaned

    rejected_data[table] = invalid.unionByName(
        duplicates,
        allowMissingColumns=True
    )

# --------------------------------------------------
# 7. FOREIGN KEY VALIDATION
# --------------------------------------------------

# Accounts -> Customers
silver_data["accounts"], invalid = validate_foreign_key(
    silver_data["accounts"],
    silver_data["customers"],
    "customer_id",
    "customer_id"
)

rejected_data["accounts"] = (
    rejected_data["accounts"].unionByName(
        invalid,
        allowMissingColumns=True
    )
)

# Accounts -> Branches
silver_data["accounts"], invalid = validate_foreign_key(
    silver_data["accounts"],
    silver_data["branches"],
    "branch_id",
    "branch_id"
)

rejected_data["accounts"] = (
    rejected_data["accounts"].unionByName(
        invalid,
        allowMissingColumns=True
    )
)

# Transactions -> Accounts
silver_data["transactions"], invalid = validate_foreign_key(
    silver_data["transactions"],
    silver_data["accounts"],
    "account_id",
    "account_id"
)

rejected_data["transactions"] = (
    rejected_data["transactions"].unionByName(
        invalid,
        allowMissingColumns=True
    )
)

# Loans -> Customers
silver_data["loans"], invalid = validate_foreign_key(
    silver_data["loans"],
    silver_data["customers"],
    "customer_id",
    "customer_id"
)

rejected_data["loans"] = (
    rejected_data["loans"].unionByName(
        invalid,
        allowMissingColumns=True
    )
)

# --------------------------------------------------
# 8. WRITE SILVER AND REJECTED DATA
# --------------------------------------------------

print("\nStarting Silver layer load...")
print("Batch ID:", batch_id)

for table in tables:

    print(f"\nWriting {table}...")

    # Save cleaned data
    silver_df = (
        silver_data[table]
        .withColumn("_silver_batch_id", lit(batch_id))
        .withColumn("_silver_timestamp", current_timestamp())
    )

    silver_target = f"{SILVER_PATH}{table}"

    silver_df.write \
        .format("delta") \
        .mode("errorifexists") \
        .save(silver_target)

    print("Silver records:", silver_df.count())

    # Save rejected data
    save_rejected(
        rejected_data[table],
        table
    )

print("\nSilver transformation completed successfully!")

spark.stop()