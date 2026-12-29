import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, when
from delta import configure_spark_with_delta_pip


# =====================================================
# 1. SPARK SESSION CONFIGURATION
# =====================================================

builder = (
    SparkSession.builder
    .appName("Azure Banking Gold Validation")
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


# =====================================================
# 2. AZURE CONFIGURATION
# =====================================================

storage_account = "bankingp2026"
storage_key = os.environ.get("AZURE_STORAGE_KEY")

if not storage_key:
    raise ValueError(
        "AZURE_STORAGE_KEY environment variable is missing."
    )

spark.conf.set(
    f"fs.azure.account.key.{storage_account}.dfs.core.windows.net",
    storage_key
)

gold_path = (
    f"abfss://gold@{storage_account}.dfs.core.windows.net"
)


# =====================================================
# 3. TABLE VALIDATION
# =====================================================

print("\n========== GOLD TABLE VALIDATION ==========\n")

tables = [
    "dim_customer",
    "dim_branch",
    "dim_account",
    "dim_loan",
    "dim_date",
    "fact_transactions",
    "fact_account_balance"
]

validation_results = {}

for table_name in tables:

    print(f"\nValidating: {table_name}")

    table_path = f"{gold_path}/{table_name}"

    try:
        df = spark.read.format("delta").load(table_path)

        total_records = df.count()

        print(f"Record count: {total_records}")
        print("Columns:", df.columns)

        validation_results[table_name] = {
            "records": total_records,
            "status": "PASS"
        }

    except Exception as e:
        print(f"FAILED: {str(e)}")

        validation_results[table_name] = {
            "records": 0,
            "status": "FAIL"
        }


# =====================================================
# 4. PRIMARY KEY DUPLICATE VALIDATION
# =====================================================

print("\n========== PRIMARY KEY VALIDATION ==========\n")

primary_keys = {
    "dim_customer": "customer_id",
    "dim_branch": "branch_id",
    "dim_account": "account_id",
    "dim_loan": "loan_id",
    "dim_date": "date_key",
    "fact_transactions": "transaction_id",
    "fact_account_balance": "account_id"
}

for table_name, primary_key in primary_keys.items():

    if validation_results[table_name]["status"] != "PASS":
        continue

    df = spark.read.format("delta").load(
        f"{gold_path}/{table_name}"
    )

    duplicate_count = (
        df.groupBy(primary_key)
        .count()
        .filter(col("count") > 1)
        .count()
    )

    null_count = df.filter(
        col(primary_key).isNull()
    ).count()

    if duplicate_count == 0 and null_count == 0:
        print(f"{table_name}: PASS")
        print("No duplicate or null primary keys.")

    else:
        print(f"{table_name}: FAIL")
        print(f"Duplicate keys: {duplicate_count}")
        print(f"Null keys: {null_count}")


# =====================================================
# 5. FACT TRANSACTION RELATIONSHIP VALIDATION
# =====================================================

print("\n========== FACT RELATIONSHIP VALIDATION ==========\n")

fact_transactions = spark.read.format("delta").load(
    f"{gold_path}/fact_transactions"
)

dim_account = spark.read.format("delta").load(
    f"{gold_path}/dim_account"
)

dim_customer = spark.read.format("delta").load(
    f"{gold_path}/dim_customer"
)

dim_branch = spark.read.format("delta").load(
    f"{gold_path}/dim_branch"
)

dim_date = spark.read.format("delta").load(
    f"{gold_path}/dim_date"
)

checks = [
    ("account_id", dim_account, "account_id"),
    ("customer_id", dim_customer, "customer_id"),
    ("branch_id", dim_branch, "branch_id"),
    ("date_key", dim_date, "date_key")
]

for fact_column, dimension_df, dimension_column in checks:

    unmatched = (
        fact_transactions
        .select(fact_column)
        .distinct()
        .join(
            dimension_df.select(dimension_column).distinct(),
            fact_transactions[fact_column] ==
            dimension_df[dimension_column],
            "left_anti"
        )
        .count()
    )

    if unmatched == 0:
        print(f"{fact_column}: PASS - all values matched")
    else:
        print(
            f"{fact_column}: FAIL - "
            f"{unmatched} unmatched values"
        )


# =====================================================
# 6. ACCOUNT BALANCE VALIDATION
# =====================================================

print("\n========== ACCOUNT BALANCE VALIDATION ==========\n")

fact_account_balance = spark.read.format("delta").load(
    f"{gold_path}/fact_account_balance"
)

invalid_balances = fact_account_balance.filter(
    col("balance").isNull()
).count()

print(f"Null account balances: {invalid_balances}")

if invalid_balances == 0:
    print("Account balance validation: PASS")
else:
    print("Account balance validation: FAIL")


# =====================================================
# 7. FINAL SUMMARY
# =====================================================

print("\n========== FINAL GOLD SUMMARY ==========\n")

for table_name, result in validation_results.items():

    print(
        f"{table_name}: "
        f"{result['status']} | "
        f"Records: {result['records']}"
    )

print("\nGold validation completed.")

spark.stop()