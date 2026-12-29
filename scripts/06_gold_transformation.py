from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    current_date,
    current_timestamp,
    lit,
    monotonically_increasing_id,
    year,
    month,
    dayofmonth,
    quarter,
    date_format,
    dayofweek,
    dayofyear,
    weekofyear
)
from delta import configure_spark_with_delta_pip


# =====================================================
# 1. SPARK SESSION CONFIGURATION
# =====================================================

builder = (
    SparkSession.builder
    .appName("Azure Banking Gold Transformation")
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
# 2. AZURE STORAGE CONFIGURATION
# =====================================================

storage_account = "bankingp2026"

storage_key = __import__("os").environ.get("AZURE_STORAGE_KEY")

if not storage_key:
    raise ValueError(
        "AZURE_STORAGE_KEY environment variable is missing."
    )

spark.conf.set(
    f"fs.azure.account.key.{storage_account}.dfs.core.windows.net",
    storage_key
)

silver_path = (
    f"abfss://silver@{storage_account}.dfs.core.windows.net"
)

gold_path = (
    f"abfss://gold@{storage_account}.dfs.core.windows.net"
)


# =====================================================
# 3. READ SILVER TABLES
# =====================================================

print("\nReading Silver tables...")

customers = spark.read.format("delta").load(
    f"{silver_path}/customers"
)

accounts = spark.read.format("delta").load(
    f"{silver_path}/accounts"
)

transactions = spark.read.format("delta").load(
    f"{silver_path}/transactions"
)

loans = spark.read.format("delta").load(
    f"{silver_path}/loans"
)

branches = spark.read.format("delta").load(
    f"{silver_path}/branches"
)

print("All Silver tables loaded successfully.")


# =====================================================
# 4. CREATE DIM_CUSTOMER
# =====================================================

print("\nCreating dim_customer...")

dim_customer = (
    customers
    .select(
        "customer_id",
        "first_name",
        "last_name",
        "age",
        "gender",
        "city",
        "email",
        "customer_status"
    )
    .dropDuplicates(["customer_id"])
    .withColumn(
        "gold_created_timestamp",
        current_timestamp()
    )
)

dim_customer.write.format("delta").mode(
    "errorifexists"
).save(f"{gold_path}/dim_customer")


# =====================================================
# 5. CREATE DIM_BRANCH
# =====================================================

print("Creating dim_branch...")

dim_branch = (
    branches
    .select(
        "branch_id",
        "branch_name",
        "city",
        "state"
    )
    .dropDuplicates(["branch_id"])
    .withColumn(
        "gold_created_timestamp",
        current_timestamp()
    )
)

dim_branch.write.format("delta").mode(
    "errorifexists"
).save(f"{gold_path}/dim_branch")


# =====================================================
# 6. CREATE DIM_ACCOUNT
# =====================================================

print("Creating dim_account...")

dim_account = (
    accounts
    .select(
        "account_id",
        "customer_id",
        "branch_id",
        "account_type",
        "account_status"
    )
    .dropDuplicates(["account_id"])
    .withColumn(
        "gold_created_timestamp",
        current_timestamp()
    )
)

dim_account.write.format("delta").mode(
    "errorifexists"
).save(f"{gold_path}/dim_account")


# =====================================================
# 7. CREATE DIM_LOAN
# =====================================================

print("Creating dim_loan...")

dim_loan = (
    loans
    .select(
        "loan_id",
        "customer_id",
        "loan_type",
        "loan_amount",
        "interest_rate",
        "loan_status"
    )
    .dropDuplicates(["loan_id"])
    .withColumn(
        "gold_created_timestamp",
        current_timestamp()
    )
)

dim_loan.write.format("delta").mode(
    "errorifexists"
).save(f"{gold_path}/dim_loan")


# =====================================================
# 8. CREATE DIM_DATE
# =====================================================

print("Creating dim_date...")

transaction_dates = (
    transactions
    .select(col("transaction_date").alias("date"))
    .filter(col("date").isNotNull())
    .distinct()
)

dim_date = (
    transaction_dates
    .withColumn("date_key", date_format("date", "yyyyMMdd").cast("int"))
    .withColumn("year", year("date"))
    .withColumn("quarter", quarter("date"))
    .withColumn("month", month("date"))
    .withColumn("month_name", date_format("date", "MMMM"))
    .withColumn("day", dayofmonth("date"))
    .withColumn("day_name", date_format("date", "EEEE"))
    .withColumn("day_of_week", dayofweek("date"))
    .withColumn("day_of_year", dayofyear("date"))
    .withColumn("week_of_year", weekofyear("date"))
    .select(
        "date_key",
        "date",
        "year",
        "quarter",
        "month",
        "month_name",
        "day",
        "day_name",
        "day_of_week",
        "day_of_year",
        "week_of_year"
    )
    .orderBy("date")
)

dim_date.write.format("delta").mode(
    "errorifexists"
).save(f"{gold_path}/dim_date")


# =====================================================
# 9. CREATE FACT_TRANSACTIONS
# =====================================================

print("Creating fact_transactions...")

fact_transactions = (
    transactions
    .join(
        accounts.select(
            "account_id",
            "customer_id",
            "branch_id"
        ),
        on="account_id",
        how="inner"
    )
    .withColumn(
        "date_key",
        date_format(
            col("transaction_date"),
            "yyyyMMdd"
        ).cast("int")
    )
    .select(
        "transaction_id",
        "account_id",
        "customer_id",
        "branch_id",
        "date_key",
        "transaction_type",
        "amount",
        "transaction_date",
        "transaction_status"
    )
    .withColumn(
        "gold_created_timestamp",
        current_timestamp()
    )
)

fact_transactions.write.format("delta").mode(
    "errorifexists"
).save(f"{gold_path}/fact_transactions")


# =====================================================
# 10. CREATE FACT_ACCOUNT_BALANCE
# =====================================================

print("Creating fact_account_balance...")

fact_account_balance = (
    accounts
    .select(
        "account_id",
        "customer_id",
        "branch_id",
        "balance",
        "account_status"
    )
    .withColumn(
        "snapshot_date",
        current_date()
    )
    .withColumn(
        "snapshot_date_key",
        date_format(
            current_date(),
            "yyyyMMdd"
        ).cast("int")
    )
    .withColumn(
        "gold_created_timestamp",
        current_timestamp()
    )
)

fact_account_balance.write.format("delta").mode(
    "errorifexists"
).save(f"{gold_path}/fact_account_balance")


# =====================================================
# 11. DISPLAY GOLD TABLE COUNTS
# =====================================================

print("\n========== GOLD LAYER SUMMARY ==========")

gold_tables = [
    "dim_customer",
    "dim_branch",
    "dim_account",
    "dim_loan",
    "dim_date",
    "fact_transactions",
    "fact_account_balance"
]

for table_name in gold_tables:

    df = spark.read.format("delta").load(
        f"{gold_path}/{table_name}"
    )

    print(
        f"{table_name}: {df.count()} records"
    )


print("\nGold transformation completed successfully!")

spark.stop()