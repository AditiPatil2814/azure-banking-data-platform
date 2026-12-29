# Azure Banking Data Platform: Power BI report

## Open the report
1. Unzip to `C:\BankingAnalytics_PBIP`.
2. Open `BankingAnalytics.pbip` in a current Power BI Desktop (Windows). If it asks for them, enable the Power BI Project (PBIP) and enhanced report format (PBIR) options under File > Options > Preview features, then reopen.
3. If you unzipped elsewhere: Transform data > Edit parameters > `DataFolder` (keep the trailing backslash).
4. Click **Refresh**. The project holds no data until you do.
5. File > Save as > `.pbix`.

## Check in Power BI Desktop (not yet tested there)
- All four pages render with no error tiles.
- The KPI cards show the values under "Validation".
- Slicers and cross-filtering work; page navigation buttons work (Ctrl+click in Desktop).
- Both Top 10 charts show 10 items (ties can add more).
- Fonts, spacing and the orange/teal donut colours look right.

## Data model
| From (many) | To (one) | Why |
|---|---|---|
| Transactions[transaction_date] | Date[Date] | Chronological months and date slicing |
| Transactions[customer_id] | Customer[customer_id] | Customer ranking and activity |
| Transactions[branch_id] | Branch[branch_id] | Branch charts and slicer |

All are single-direction, so there are no many-to-many or ambiguous paths.

- `transaction_anomalies.csv` is the source of `anomaly_status`. It is merged 1:1 into Transactions in Power Query, after checking that all 5,000 IDs, accounts and amounts match.
- `AccountSummary`, `DataQuality` and `BusinessMetrics` are deliberately disconnected. They have no key that links to transactions.
- `monthly_transaction_summary.csv` is not loaded: months come from the Date table so that slicers work.
- Customer and Branch use the summary files as key lists. Their precomputed totals are hidden, and measures recalculate from Transactions.
- KPI cards use measures, not `business_metrics.csv` directly, because its single row would ignore slicers. The `KPI Check` measure compares the two (add it to a card when unfiltered).
- Source CSVs are not modified; `data/` holds copies.

## Pages
- **Banking Overview:** headline KPIs, monthly trend, type and status mix, branch amounts.
- **Transaction Analysis:** volume, value, status by type, amount bands, top branches and row-level detail.
- **Customer and Accounts:** customer counts and activity, account mix and balances.
- **Anomaly Detection:** Isolation Forest results. These are **potentially suspicious transactions, not confirmed fraud**.

Tooltips are Power BI's default tooltips with extra measures added. There are no custom tooltip pages. The trend chart on page 1 has a dynamic title.

## Visuals

### Banking Overview

| Visual | Title | Field assignments |
|---|---|---|
| slicer | Date range | Values: Date.Date |
| slicer | Transaction type | Values: Transactions.transaction_type |
| slicer | Transaction status | Values: Transactions.transaction_status |
| slicer | Branch | Values: Branch.Branch |
| card | Total Transactions | Values: Total Transactions |
| card | Total Transaction Amount (all statuses) | Values: Total Transaction Amount |
| card | Average Transaction Amount | Values: Average Transaction Amount |
| card | Total Anomalies | Values: Total Anomalies |
| lineChart | Dynamic (Trend Title) | Category: Date.Month; Y: Total Transactions; Tooltips: Total Transaction Amount, Total Anomalies |
| donutChart | Transactions by type | Category: Transactions.transaction_type; Y: Total Transactions; Tooltips: Total Transaction Amount |
| donutChart | Transactions by status | Category: Transactions.transaction_status; Y: Total Transactions; Tooltips: Total Transaction Amount |
| clusteredBarChart | Transaction amount by branch (scroll for all) | Category: Branch.Branch; Y: Total Transaction Amount; Tooltips: Total Transactions, Average Transaction Amount |

### Transaction Analysis

| Visual | Title | Field assignments |
|---|---|---|
| slicer | Date range | Values: Date.Date |
| slicer | Transaction type | Values: Transactions.transaction_type |
| slicer | Transaction status | Values: Transactions.transaction_status |
| slicer | Account ID | Values: Transactions.account_id |
| lineChart | Monthly transaction volume | Category: Date.Month; Y: Total Transactions; Tooltips: Total Transaction Amount, Average Transaction Amount |
| clusteredColumnChart | Transaction amount by type | Category: Transactions.transaction_type; Y: Total Transaction Amount; Tooltips: Total Transactions, Average Transaction Amount |
| barChart | Status breakdown by type | Category: Transactions.transaction_type; Series: Transactions.transaction_status; Y: Total Transactions |
| clusteredColumnChart | Transaction amount distribution | Category: Transactions.amount_band; Y: Total Transactions; Tooltips: Total Transaction Amount |
| clusteredBarChart | Top 10 branches by volume | Category: Branch.Branch; Y: Total Transactions; Tooltips: Total Transaction Amount |
| tableEx | Transaction details | Values: Transactions.transaction_id, Transactions.account_id, Transactions.amount, Transactions.transaction_date, Transactions.transaction_type, Transactions.transaction_status |

### Customer and Accounts

| Visual | Title | Field assignments |
|---|---|---|
| slicer | Date range | Values: Date.Date |
| slicer | Transaction type | Values: Transactions.transaction_type |
| slicer | Branch | Values: Branch.Branch |
| card | Total Customers (not filtered) | Values: Total Customers |
| card | Transacting Customers | Values: Transacting Customers |
| card | Total Accounts (not filtered) | Values: Total Accounts |
| card | Average Balance (not filtered) | Values: Average Account Balance |
| donutChart | Accounts by type (not filtered) | Category: AccountSummary.account_type; Y: Total Accounts |
| clusteredColumnChart | Balance by account type (not filtered) | Category: AccountSummary.account_type; Y: Total Account Balance; Tooltips: Average Account Balance |
| clusteredBarChart | Top 10 customers by amount | Category: Customer.Customer; Y: Total Transaction Amount; Tooltips: Total Transactions |
| tableEx | Customer transaction activity | Values: Customer.Customer, Total Transactions, Total Transaction Amount, Average Transaction Amount, Total Anomalies |

### Anomaly Detection

| Visual | Title | Field assignments |
|---|---|---|
| slicer | Date range | Values: Date.Date |
| slicer | Transaction type | Values: Transactions.transaction_type |
| slicer | Transaction status | Values: Transactions.transaction_status |
| card | Total Anomalies | Values: Total Anomalies |
| card | Transactions Analysed | Values: Total Transactions |
| card | Anomaly Percentage | Values: Anomaly Percentage |
| card | Normal Transactions | Values: Normal Transactions |
| donutChart | Normal vs anomaly | Category: Transactions.anomaly_status; Y: Total Transactions |
| clusteredBarChart | Anomalies by type | Category: Transactions.transaction_type; Y: Total Anomalies; Tooltips: Anomaly Percentage, Total Transactions |
| clusteredColumnChart | Anomaly amount distribution | Category: Transactions.amount_band; Y: Total Anomalies; Tooltips: Anomaly Percentage |
| lineChart | Anomalies by month | Category: Date.Month; Y: Total Anomalies; Tooltips: Anomaly Percentage, Total Transactions |
| tableEx | Potentially suspicious transactions (not confirmed fraud) | Values: Transactions.transaction_id, Transactions.account_id, Transactions.amount, Transactions.transaction_date, Transactions.transaction_type, Transactions.anomaly_status |

## DAX measures
Create them in the `_Measures` table (already included in the project).

```
-- All measures live in the _Measures table

Total Transactions =
    COUNTROWS ( Transactions )

Total Transaction Amount =
    SUM ( Transactions[amount] )

Average Transaction Amount =
    DIVIDE ( [Total Transaction Amount], [Total Transactions] )

Successful Transaction Amount =
    CALCULATE ( [Total Transaction Amount], KEEPFILTERS ( Transactions[transaction_status] = "Success" ) )

Total Anomalies =
    CALCULATE ( COUNTROWS ( Transactions ), KEEPFILTERS ( Transactions[anomaly_status] = "Anomaly" ) ) + 0

Normal Transactions =
    CALCULATE ( COUNTROWS ( Transactions ), KEEPFILTERS ( Transactions[anomaly_status] = "Normal" ) ) + 0

Anomaly Percentage =
    DIVIDE ( [Total Anomalies], [Total Transactions] )

Transacting Customers =
    DISTINCTCOUNT ( Transactions[customer_id] )

Total Customers =
    CALCULATE ( SUM ( DataQuality[total_records] ), DataQuality[table_name] = "customers" )

Total Accounts =
    SUM ( AccountSummary[total_accounts] )

Total Account Balance =
    SUM ( AccountSummary[total_balance] )

Average Account Balance =
    DIVIDE ( [Total Account Balance], [Total Accounts] )

KPI Check =
    VAR Ok = [Total Transactions] = SUM ( BusinessMetrics[total_transactions] ) && ROUND ( [Total Transaction Amount] - SUM ( BusinessMetrics[total_transaction_amount] ), 2 ) = 0 && [Total Anomalies] = SUM ( BusinessMetrics[total_anomalies] ) RETURN IF ( Ok, "Matches business_metrics.csv", "Differs from business_metrics.csv (expected when filtered)" )

Trend Title =
    "Monthly transactions, " & FORMAT ( MIN ( 'Date'[Date] ), "dd MMM yyyy" ) & " to " & FORMAT ( MAX ( 'Date'[Date] ), "dd MMM yyyy" )

```

## Validation (computed from the CSVs outside Power BI)
| Metric | Value |
|---|---|
| Total Transactions | 5,000 |
| Total Transaction Amount | 247,288,616.32 |
| Average Transaction Amount | 49,457.72 |
| Total / Normal Anomalies | 99 / 4,901 |
| Anomaly Percentage | 1.98% |
| Total / Transacting Customers | 1,000 / 766 |
| Total Accounts | 1,500 |
| Average Account Balance | 244,882.45 |
| Successful Transaction Amount | 79,957,066.70 (1,646 transactions) |

Customer and branch summaries reconcile with the transaction rows.

## Limitations
- No account status column, so there is no account status chart.
- No customer attributes, so there is no demographic analysis. No branch names, so branches show as IDs.
- Account type and balance exist only as a summary, so slicers do not filter those visuals (labelled "not filtered").
- Loans are not reported: no loan file was supplied.
- Total Transaction Amount includes Failed and Pending transactions. Only 79.96M of 247.29M succeeded.
- The amount distribution uses fixed 10K bands.
- The data is synthetic.

## Interview note on the anomaly model
All 99 flagged amounts fall outside the range of normal amounts: 62 below the smallest normal amount (1,248.10) and 37 above the largest (99,071.85). This suggests the model is mainly, perhaps only, using amount. Check your training notebook. Adding features such as transaction type, account history or frequency would be a sensible next step.
