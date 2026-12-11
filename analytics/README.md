# CardSignal analytics results

These seven CSV files contain the Spark SQL results for the CardSignal transaction dashboard. Each run reads stored transactions from MongoDB Atlas and writes the tables here. Use `dashboard_summary.csv` for the dashboard totals and `confirmed_alerts.csv` to look up the transactions behind those totals.

## Verified run 
Spark SQL analyzed **100,000 transactions** from `cardsignal_test.transactions` and found **59 confirmed blocked-card alerts** across **2 distinct cards**. Atlas showed 100,000 documents in `transactions` and 59 in `alerts`, matching the two Spark totals. A card can trigger an alert on more than one transaction.

## CSV files

| File | Columns | Use |
| --- | --- | --- |
| `dashboard_summary.csv` | `total_transactions`, `confirmed_blocked_card_alerts`, `distinct_alerted_cards` | One row with totals for the selected period. |
| `daily_activity.csv` | `date`, `transaction_count`, `alert_count` | Plot transactions and confirmed alerts together by day. |
| `monthly_activity.csv` | `month_start`, `transaction_count`, `alert_count` | Compare activity across months. Each month is labeled with its first day. |
| `daily_transactions.csv` | `date`, `transaction_count` | Plot daily transaction volume on its own. |
| `daily_blocked_alerts.csv` | `date`, `alert_count` | Plot the daily confirmed-alert count for days with recorded alert decisions. |
| `top_cards.csv` | `card_id`, `transaction_count` | Rank the ten most active cards by transaction count. Ties are ordered by card ID. |
| `confirmed_alerts.csv` | `event_time`, `card_id`, `transaction_id`, `reason`, `bloom_match`, `exact_check` | Inspect one row per confirmed alert, most recent first. |

## Reading the charts

- Daily and monthly totals use **UTC transaction time**. The tables include periods that contain at least one transaction.
- An alert counts a transaction whose card matched the project's blocklist after the exact check. The `distinct_alerted_cards` metric counts each such card once.
- In the activity tables, an `alert_count` of **0** means at least one decision was recorded and none was confirmed. A blank means the period has no recorded alert decisions.
- Import `card_id` as text when opening a CSV in a spreadsheet so identifiers such as `0-0` keep their original form.

## Regenerating the files

Set `MONGODB_URI` and `MONGODB_DATABASE` in `data/.env` to use the shared Atlas database. For a date-limited export, set `ANALYTICS_START_DATE`, `ANALYTICS_END_DATE`, or both in `YYYY-MM-DD` format. Both endpoints are inclusive. Leave them unset for the full dataset.

From the repository root, run the following command in the **sbt shell**.

```text
runMain analytics.ReadAtlasTransactions
```

The console reports the number of transactions analyzed and the output directory. A successful run replaces the seven CSVs in `analytics/results/`. For a full-dataset run, compare `confirmed_blocked_card_alerts` in the new summary with the document count in the Atlas `alerts` collection.
