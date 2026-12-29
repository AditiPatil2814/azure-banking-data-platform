import pandas as pd
from pathlib import Path

DATA_DIR = Path("data/generated")

# Load datasets
customers = pd.read_csv(DATA_DIR / "customers.csv")
accounts = pd.read_csv(DATA_DIR / "accounts.csv")
transactions = pd.read_csv(DATA_DIR / "transactions.csv")
loans = pd.read_csv(DATA_DIR / "loans.csv")
branches = pd.read_csv(DATA_DIR / "branches.csv")

datasets = {
    "Customers": (customers, "customer_id"),
    "Accounts": (accounts, "account_id"),
    "Transactions": (transactions, "transaction_id"),
    "Loans": (loans, "loan_id"),
    "Branches": (branches, "branch_id")
}

print("=" * 50)
print("BANKING DATA QUALITY VALIDATION")
print("=" * 50)

# Record count, null and duplicate checks
for name, (df, primary_key) in datasets.items():

    print(f"\n{name}")
    print("Records:", len(df))
    print("Missing values:", df.isnull().sum().sum())
    print("Duplicate rows:", df.duplicated().sum())
    print("Unique primary keys:", df[primary_key].is_unique)

# Foreign key checks
print("\nFOREIGN KEY VALIDATION")

checks = {
    "Accounts -> Customers":
        accounts["customer_id"].isin(customers["customer_id"]).all(),

    "Accounts -> Branches":
        accounts["branch_id"].isin(branches["branch_id"]).all(),

    "Transactions -> Accounts":
        transactions["account_id"].isin(accounts["account_id"]).all(),

    "Loans -> Customers":
        loans["customer_id"].isin(customers["customer_id"]).all()
}

for relationship, result in checks.items():
    print(relationship, ":", "PASS" if result else "FAIL")

print("\nVALIDATION COMPLETED")