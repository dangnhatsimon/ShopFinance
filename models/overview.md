{% docs __overview__ %}

# Jaffle Shop — Finance CDC Analytics Warehouse

This dbt project transforms raw **Debezium/Kafka CDC events** (`orders`, `payments`) and **daily full customer exports** (`customers`) into trusted, PII-safe Finance marts on DuckDB.

---

## End-to-End Data Flow & Lineage

Open the **Lineage Graph** (bottom-right icon) to explore the full DAG interactively:

```text
RAW SOURCES (raw.*)
  ├── raw.cdc_orders    ──► staging.stg_cdc_orders    ──► intermediate.int_orders_current (incremental)   ──┐
  ├── raw.cdc_payments  ──► staging.stg_cdc_payments  ──► intermediate.int_payments_current (incremental) ──┼──► marts.fct_orders
  │                                                                                                         ├──► marts.fct_payments ──► marts.fct_daily_revenue ──► Finance Exposures
  └── raw.customers     ──► pii.stg_customers         ──► pii.snp_customers (SCD2 snapshot) ────────────────┤
                                                            ├──► pii.dim_customers_pii (_history)           │
                                                            └──► marts.dim_customers_history ──► marts.dim_customers ──┘

SEEDS (reference.*)
  └── reference.finance_daily_revenue ──► Reconciliation test (`assert_daily_revenue_matches_finance`) & Exposure
```

---

## Key Architectural Guarantees

1. **Incremental CDC Parity (`intermediate` layer):**
   - Watermarks on warehouse arrival time (`ingested_at`), never `source_ts` or `lsn`, capturing late-arriving Batch 2 events cleanly.
   - Resolves duplicates (including 60 overlapping Kafka offsets `3802..3861`) and out-of-order deliveries using PostgreSQL `lsn DESC` (tie-broken by `ingested_at ASC, kafka_offset ASC`).
   - Guards against LSN regressions (`existing.id is null or incoming.last_lsn > existing.last_lsn`) and preserves soft-deleted orders as tombstones (`is_deleted = true`) so stale updates never resurrect deleted records.
   - Evolves schemas automatically (`on_schema_change='append_new_columns'`) when `payments.gateway` arrives in Batch 2.
2. **SCD Type 2 Customer History (`pii.snp_customers`):**
   - Tracks all 15 customer email updates between Batch 1 and Batch 2 with business-time validity windows (`valid_from`, `valid_to`).
3. **PII Governance (`pii` vs `marts` schemas):**
   - Raw PII (`first_name`, `last_name`, `email`, `phone`) is isolated in the restricted `pii` schema.
   - Finance marts (`marts` schema) expose only salted SHA-256 hashes, masked values, and `email_domain`, enforced on every build by `assert_no_pii_in_finance_marts`.
4. **Finance Reconciliation:**
   - 27 of 31 rows (Apr 10–12, Apr 14–16) match `finance_daily_revenue.csv` identically.
   - All 4 differing rows on `2018-04-13` (-$1,759.00 / -68 order-method pairs) trace to a 4-hour upstream `payments` CDC outage (`2018-04-13 10:00–14:00 UTC`, 66 active orders missing payments, 83 missing `payment_id`s, contiguous `kafka_offset`).

{% enddocs %}
