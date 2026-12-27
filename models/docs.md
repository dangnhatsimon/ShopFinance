{% docs order_id %}
Primary key of the order in the upstream PostgreSQL `orders` table.
{% enddocs %}

{% docs payment_id %}
Primary key of the payment in the upstream PostgreSQL `payments` table.
{% enddocs %}

{% docs customer_id %}
Primary key of the customer (`user_id` in `orders`, `id` in `customers`). Note: orders `400`, `1300`, and `2200` reference orphan customer IDs `900`, `901`, `902` absent from `customers.csv`.
{% enddocs %}

{% docs lsn %}
PostgreSQL Log Sequence Number (`BIGINT`). Authoritative monotonic ordering key for CDC changes within a single PostgreSQL cluster; preferred over `kafka_offset`, `ingested_at`, and `source_ts`.
{% enddocs %}

{% docs cdc_op %}
Debezium CDC operation code: `r` (initial snapshot read), `c` (insert), `u` (update), `d` (hard delete; non-ID payload columns are NULL).
{% enddocs %}

{% docs source_ts %}
UTC timestamp (`TIMESTAMPTZ`) when the change occurred in PostgreSQL.
{% enddocs %}

{% docs ingested_at %}
UTC timestamp (`TIMESTAMPTZ`) when the CDC event landed in the warehouse. Used as the incremental watermark so late-arriving events carrying older `source_ts`/`lsn` are never skipped.
{% enddocs %}

{% docs is_deleted %}
Boolean tombstone flag (`true` when the latest LSN event is `cdc_op = 'd'`). Retained in `intermediate` tables so late stale updates can never resurrect a deleted record; filtered out in Finance marts.
{% enddocs %}

{% docs order_date %}
UTC calendar date extracted from the order's `created_at` using `cast((created_at at time zone 'UTC') as date)` so results are immune to the host machine's local timezone.
{% enddocs %}

{% docs is_revenue_eligible %}
Boolean flag indicating whether the record counts toward Finance's daily revenue: payment `status = 'success'`, parent order exists and is not deleted, order `status != 'returned'`, and customer is not a test account (`coalesce(is_test, false) = false`).
{% enddocs %}

{% docs payment_gateway %}
Payment processor gateway (`stripe`, `adyen`, or `NULL` for pre-migration Batch 1 rows and 15 late-arriving pre-migration Batch 2 events). Introduced via schema evolution in Batch 2.
{% enddocs %}

{% docs email_hash %}
Deterministic salted SHA-256 hash of `lower(trim(email))` using `var('pii_hash_salt')`. Enables cross-table joins and SCD2 change tracking in Finance marts without exposing raw PII.
{% enddocs %}

{% docs phone_hash %}
Deterministic salted SHA-256 hash of `lower(trim(phone))` using `var('pii_hash_salt')`.
{% enddocs %}
