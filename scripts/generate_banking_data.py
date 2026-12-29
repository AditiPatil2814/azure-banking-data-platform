import pandas as pd
import numpy as np
from pathlib import Path

# Configuration
np.random.seed(42)

OUTPUT_DIR = Path("data/generated")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# Record counts
NUM_CUSTOMERS = 1000
NUM_ACCOUNTS = 1500
NUM_TRANSACTIONS = 5000
NUM_LOANS = 500
NUM_BRANCHES = 50

cities = [
    "Pune", "Mumbai", "Delhi", "Bangalore",
    "Hyderabad", "Chennai", "Kolkata", "Jaipur"
]

# 1. BRANCHES
branches = pd.DataFrame({
    "branch_id": range(1, NUM_BRANCHES + 1),
    "branch_name": [
        f"Branch_{i}" for i in range(1, NUM_BRANCHES + 1)
    ],
    "city": np.random.choice(cities, NUM_BRANCHES),
    "state": np.random.choice(
        ["Maharashtra", "Karnataka", "Delhi",
         "Tamil Nadu", "Telangana"],
        NUM_BRANCHES
    )
})

# 2. CUSTOMERS
first_names = [
    "Aarav", "Riya", "Rahul", "Priya", "Aditya",
    "Sneha", "Arjun", "Ananya", "Rohan", "Neha"
]

last_names = [
    "Sharma", "Patel", "Mehta", "Verma", "Kumar",
    "Desai", "Joshi", "Singh", "Gupta", "Reddy"
]

customers = pd.DataFrame({
    "customer_id": range(1001, 1001 + NUM_CUSTOMERS),
    "first_name": np.random.choice(first_names, NUM_CUSTOMERS),
    "last_name": np.random.choice(last_names, NUM_CUSTOMERS),
    "age": np.random.randint(18, 75, NUM_CUSTOMERS),
    "gender": np.random.choice(
        ["Male", "Female", "Other"], NUM_CUSTOMERS
    ),
    "city": np.random.choice(cities, NUM_CUSTOMERS),
    "email": [
        f"customer{i}@example.com"
        for i in range(1, NUM_CUSTOMERS + 1)
    ],
    "customer_status": np.random.choice(
        ["Active", "Inactive"], NUM_CUSTOMERS
    )
})

# 3. ACCOUNTS
accounts = pd.DataFrame({
    "account_id": range(2001, 2001 + NUM_ACCOUNTS),
    "customer_id": np.random.choice(
        customers["customer_id"], NUM_ACCOUNTS
    ),
    "branch_id": np.random.choice(
        branches["branch_id"], NUM_ACCOUNTS
    ),
    "account_type": np.random.choice(
        ["Savings", "Current", "Salary", "Fixed Deposit"],
        NUM_ACCOUNTS
    ),
    "balance": np.round(
        np.random.uniform(1000, 500000, NUM_ACCOUNTS), 2
    ),
    "account_status": np.random.choice(
        ["Active", "Inactive", "Closed"], NUM_ACCOUNTS
    )
})

# 4. TRANSACTIONS
transactions = pd.DataFrame({
    "transaction_id": range(300001, 300001 + NUM_TRANSACTIONS),
    "account_id": np.random.choice(
        accounts["account_id"], NUM_TRANSACTIONS
    ),
    "transaction_type": np.random.choice(
        ["Deposit", "Withdrawal", "Transfer", "UPI", "ATM"],
        NUM_TRANSACTIONS
    ),
    "amount": np.round(
        np.random.uniform(100, 100000, NUM_TRANSACTIONS), 2
    ),
    "transaction_date": pd.Timestamp("2025-01-01")
        + pd.to_timedelta(
            np.random.randint(0, 365, NUM_TRANSACTIONS),
            unit="D"
        ),
    "transaction_status": np.random.choice(
        ["Success", "Failed", "Pending"], NUM_TRANSACTIONS
    )
})

# 5. LOANS
loans = pd.DataFrame({
    "loan_id": range(400001, 400001 + NUM_LOANS),
    "customer_id": np.random.choice(
        customers["customer_id"], NUM_LOANS
    ),
    "loan_type": np.random.choice(
        ["Home Loan", "Personal Loan", "Car Loan", "Education Loan"],
        NUM_LOANS
    ),
    "loan_amount": np.round(
        np.random.uniform(50000, 5000000, NUM_LOANS), 2
    ),
    "interest_rate": np.round(
        np.random.uniform(7, 15, NUM_LOANS), 2
    ),
    "loan_status": np.random.choice(
        ["Approved", "Pending", "Rejected", "Active"],
        NUM_LOANS
    )
})

# Save all datasets
datasets = {
    "customers": customers,
    "accounts": accounts,
    "transactions": transactions,
    "loans": loans,
    "branches": branches
}

for name, df in datasets.items():
    file_path = OUTPUT_DIR / f"{name}.csv"
    df.to_csv(file_path, index=False)
    print(f"{name}.csv generated: {len(df)} records")

print("\nAll banking datasets generated successfully!")
print("Output folder:", OUTPUT_DIR)