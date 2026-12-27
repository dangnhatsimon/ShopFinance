# Jaffle Shop — Finance CDC dbt Project

A production-structured **dbt + DuckDB** analytics engineering project that transforms raw Debezium/Kafka CDC events (`orders`, `payments`) and daily full customer exports (`customers`) into trusted, PII-safe Finance marts, with verified incremental-vs-full-refresh parity across two sequential data batches.

---

## Quick Start (How to Run)

### Prerequisites
- Python 3.10–3.12 (tested on Python 3.12 with **dbt `2.0.20`** — native Rust Fusion engine with built-in DuckDB adapter — and `duckdb 1.5.6`)

### 1. Setup virtual environment & install dependencies

```bash
python -m venv .venv
# Windows (PowerShell):
.\.venv\Scripts\Activate.ps1
# macOS / Linux:
# source .venv/bin/activate

pip install -r requirements.txt
```

### 2. Run the full two-batch pipeline + parity proof (one command)

```bash
python scripts/run_pipeline.py
```

This resets `warehouse/jaffle_shop.duckdb` and runs the exact sequence:
1. Loads **Batch 1** (`scripts/load_raw.py --batch 1`) and runs `dbt build --profiles-dir .` -> saves logs & warehouse summary to [outputs/batch_1_build.txt](outputs/batch_1_build.txt).
2. Loads **Batch 2** (`scripts/load_raw.py --batch 2`, appending CDC events, evolving `raw.cdc_payments` with `gateway`, and replacing `raw.customers`) and runs incremental `dbt build --profiles-dir .` -> saves logs & summary to [outputs/batch_2_build.txt](outputs/batch_2_build.txt).
3. Verifies exact schema and row-for-row parity between the incremental build and `dbt build --full-refresh --exclude resource_type:snapshot` (`scripts/verify_incremental_parity.py`) -> saves proof to [outputs/incremental_parity_check.txt](outputs/incremental_parity_check.txt).

### Or run each step manually

```bash
# Batch 1
python scripts/load_raw.py --batch 1
dbt build --profiles-dir .

# Batch 2 (incremental + schema evolution + SCD2 snapshot update)
python scripts/load_raw.py --batch 2
dbt build --profiles-dir .

# Prove incremental == full refresh (0 row diffs, identical schemas)
python scripts/verify_incremental_parity.py
```

### Or run with Docker (no local Python setup required)

```bash
# Build the dbt + DuckDB image
docker compose build

# Run the full Batch 1 -> Batch 2 -> Parity Check pipeline
docker compose run --rm dbt

# Or run individual steps inside the container
docker compose run --rm dbt python scripts/load_raw.py --batch 1
docker compose run --rm dbt dbt build
docker compose run --rm dbt python scripts/load_raw.py --batch 2
docker compose run --rm dbt dbt build
docker compose run --rm dbt python scripts/verify_incremental_parity.py

# Optional: open DuckDB Web UI at http://localhost:4213 (read-only)
docker compose --profile ui up duckdb-ui

# Optional: inspect tables interactively with DuckDB CLI
docker compose --profile cli run --rm duckdb
```

> You can also launch the DuckDB Web UI locally without Docker: `python scripts/start_duckdb_ui.py` (then open `http://localhost:4213`).

> **Note on PII hashing salt:** By default, `dbt_project.yml` uses a dev fallback salt via `env_var('DBT_PII_HASH_SALT', 'jaffle_shop_dev_salt_v1')`. In production, inject a secret salt from KMS / Secrets Manager via `DBT_PII_HASH_SALT`.

---

## 1. Project Structure & Design Rationale

```text
.
├── data/                                   # Provided raw CSVs
├── seeds/
│   ├── finance_daily_revenue.csv           # Finance ground-truth extract for reconciliation testing
│   └── _seeds.yml
├── scripts/
│   ├── load_raw.py                         # ELT loader (Batch 1 initial load; Batch 2 append + schema evolution + customer replace)
│   ├── verify_incremental_parity.py        # Automated schema + symmetric-diff proof (incremental == full refresh)
│   └── run_pipeline.py                     # End-to-end reproducible runner generating outputs/
├── macros/
│   ├── generate_schema_name.sql            # Clean schema names (staging, intermediate, marts, pii, reference)
│   ├── pii_utils.sql                       # Deterministic salted SHA-256 hashing, masking, and email domain extraction
│   └── snapshot_get_time.sql               # Emits TIMESTAMPTZ for snapshot hard deletes (dbt 2.0 type parity)
├── snapshots/
│   ├── snp_customers.sql                   # SCD Type 2 customer history (strategy='timestamp' on updated_at)
│   └── _snapshots.yml
├── models/
│   ├── staging/                            # 1:1 cleaned/typed views over raw sources (no business logic or dedup)
│   │   ├── _sources.yml
│   │   ├── _stg_models.yml
│   │   ├── stg_cdc_orders.sql
│   │   ├── stg_cdc_payments.sql            # Dynamically exposes `payment_gateway` when added in Batch 2
│   │   └── pii/
│   │       ├── stg_customers.sql           # Isolated in `pii` schema
│   │       └── _stg_pii_models.yml
│   ├── intermediate/                       # Stateful CDC resolution (incremental tables, 1 row per entity)
│   │   ├── int_orders_current.sql          # LSN-ordered current state + soft-delete tombstones
│   │   ├── int_payments_current.sql        # LSN-ordered current state + on_schema_change='append_new_columns'
│   │   └── _int_models.yml
│   └── marts/
│       ├── finance/                        # General-access, PII-free Finance marts (schema: `marts`)
│       │   ├── dim_customers.sql           # Current PII-safe customer dimension (hashes, masks, email_domain, is_test)
│       │   ├── dim_customers_history.sql   # PII-safe SCD Type 2 history (515 rows after Batch 2: 500 + 15 updates)
│       │   ├── fct_orders.sql              # Active orders enriched with customer flags & payment rollups
│       │   ├── fct_payments.sql            # Active payments enriched with order status, UTC order_date, eligibility
│       │   ├── fct_daily_revenue.sql       # Finance daily revenue mart (by UTC order_date & payment_method)
│       │   └── _finance_models.yml
│       └── pii/                            # Restricted raw-PII vault (schema: `pii`)
│           ├── dim_customers_pii.sql       # Current raw PII (name, email, phone)
│           ├── dim_customers_pii_history.sql # Full SCD2 raw PII history
│           └── _pii_models.yml
├── tests/
│   ├── generic/unique_combination_of_columns.sql
│   ├── assert_daily_revenue_matches_finance.sql          # Reconciles vs Finance CSV (warn + store_failures)
│   ├── assert_daily_revenue_reconciles_to_payments.sql   # Internal accounting tie-out (error)
│   ├── assert_no_pii_in_finance_marts.sql                # Schema-level PII leak guard (error)
│   ├── assert_customer_scd2_integrity.sql                # No overlapping SCD2 windows, 1 current row/customer (error)
│   ├── assert_positive_payment_amounts.sql               # Surfaces negative/zero payments (warn + store_failures)
│   └── assert_no_active_orders_missing_payments.sql      # Surfaces missing-payment CDC gaps (warn + store_failures)
├── outputs/
│   ├── batch_1_build.txt                   # Full dbt build log + warehouse summary after Batch 1
│   ├── batch_2_build.txt                   # Full dbt build log + warehouse summary after Batch 2
│   └── incremental_parity_check.txt        # Proof of 100% incremental == full-refresh parity
├── dbt_project.yml
├── profiles.yml
└── requirements.txt
```

### Why this structure?
- **Separation of concerns (Staging -> Intermediate -> Marts):**
  - **Raw (`raw` schema):** Loaded as `VARCHAR` (`all_varchar=true`) so ingestion never fails on type drift or newly appended columns.
  - **Staging (`staging` & `pii` views):** Lightweight 1:1 cleaning, explicit casting, empty-string-to-`NULL` normalization, and column renaming. Staging intentionally preserves raw CDC events so downstream models control deduplication and state logic.
  - **Intermediate (`intermediate` incremental tables):** Isolates all CDC complexity (deduplication, LSN ordering, out-of-order guards, soft-delete tombstoning, and schema evolution) into `int_orders_current` and `int_payments_current`. Downstream marts never deal with raw CDC mechanics.
  - **Snapshots (`pii.snp_customers`):** Because `customers` arrives as a daily full-replace export with a reliable `updated_at`, a dbt `snapshot` (`strategy='timestamp'`, `invalidate_hard_deletes=True`) cleanly captures SCD Type 2 history with true business-time validity windows (`dbt_valid_from`, `dbt_valid_to`). Across Batch 1 -> Batch 2, it automatically captures all **15 customer email changes** (`515` total history rows).
  - **Marts (`marts` vs `pii` schemas):** Separates general-access Finance analytics (`marts`) from restricted raw PII (`pii`). `fct_daily_revenue` is materialized as a `table` (not incremental) because historical order dates are legitimately restated when later batches bring order returns (**89 Batch 1 orders** transitioned to `returned` in Batch 2) or delayed payment completions (**8 Batch 1 payments** moved `pending -> success` in Batch 2). At a few hundred/thousand daily-method rows, a full table rebuild guarantees zero stale partitions while taking milliseconds.
- **Explicit UTC date extraction:** All `order_date` calculations use `cast((created_at at time zone 'UTC') as date)` rather than `cast(created_at as date)` so Finance revenue dates are 100% immune to the host machine's local timezone.

---

## 2. Incremental Approach & What Could Break It

### How `int_orders_current` and `int_payments_current` work
Both current-state models use `materialized='incremental'`, `incremental_strategy='merge'`, `unique_key`, and `on_schema_change='append_new_columns'`, engineered around **five specific CDC edge cases present in this dataset**:

1. **Watermark on `ingested_at` (never `source_ts` or `lsn`):**
   - Batch 2 contains **24 brand-new late-arriving order events** (with `source_ts` back to `2018-04-11` and `lsn` as low as `50003822` vs Batch 1 max `50145275`) and **14 late payment events** (back to `2018-04-12`).
   - Filtering `where ingested_at >= (select coalesce(max(last_ingested_at), ...) from {{ this }})` reliably captures every new warehouse arrival while remaining idempotent on re-runs.
2. **Authoritative ordering by PostgreSQL `lsn` (never `kafka_offset`, `ingested_at`, or `source_ts`):**
   - `kafka_offset` and `ingested_at` are out of order relative to `lsn` on **77 order events** and **106 payment events**.
   - `source_ts` also disagrees with `lsn` on **all 13 deleted orders** (`op='d'` carries the highest `lsn` despite an earlier `source_ts`).
   - Deduplicating by `row_number() over (partition by id order by lsn desc, ingested_at asc, kafka_offset asc) = 1` guarantees deterministic state resolution and picks the first ingestion timestamp for duplicate `event_id`s (**241** duplicate order events including **60 overlapping Kafka offsets `3802..3861`** across Batch 1 & 2; **123** duplicate payment events), matching `--full-refresh` bit-for-bit on every column.
3. **Anti-regression LSN guard against `{{ this }}`:**
   - **15 orders** and **5 payments** receive an event in Batch 2 with a **lower `lsn`** than the state already merged in Batch 1 (e.g., Payment `1482` received `u/success` at `lsn=50098337` in Batch 1, then its earlier `c/pending` at `lsn=50098318` in Batch 2).
   - Joining `deduped_incoming` to `{{ this }}` and filtering `where existing.id is null or incoming.last_lsn > existing.last_lsn` ensures stale late events never regress persisted state.
4. **Soft-delete tombstones (`is_deleted = true`) instead of physical deletes:**
   - Orders `253` and `697` were deleted (`op='d'`) in Batch 1, and then received stale earlier `op='u'` updates in Batch 2 (`lsn=50016775 < 50016782` for order `253`).
   - If deleted orders were physically removed from `int_orders_current`, Batch 2's late `u` event would see `existing.order_id is null` and **resurrect the deleted order**, breaking parity with full refresh. Keeping soft-deleted rows as tombstones (`is_deleted = true`, preserving `last_lsn`) prevents resurrection; `fct_orders` and `fct_payments` exclude `is_deleted` downstream.
5. **Schema evolution (`on_schema_change='append_new_columns'`):**
   - `batch_1/cdc_payments.csv` has 13 columns (no `gateway`); `batch_2/cdc_payments.csv` introduces `gateway` (`stripe`, `adyen`, plus 15 blank strings on pre-migration late events normalized to `NULL`).
   - `stg_cdc_payments` dynamically inspects source columns via `adapter.get_columns_in_relation(...)`, and `int_payments_current` appends `payment_gateway` on Batch 2 without requiring a full refresh (Batch-1-only rows become `NULL`, identical to full refresh).

### Incremental vs Full-Refresh Parity Result
Verified automatically via `python scripts/verify_incremental_parity.py` (see [outputs/incremental_parity_check.txt](outputs/incremental_parity_check.txt)):

```text
  [PASS] intermediate.int_orders_current      | rows: inc=3,055 vs full=3,055 | cols_match=True | diff=(+0, -0)
  [PASS] intermediate.int_payments_current    | rows: inc=3,633 vs full=3,633 | cols_match=True | diff=(+0, -0)
  [PASS] marts.fct_orders                     | rows: inc=3,042 vs full=3,042 | cols_match=True | diff=(+0, -0)
  [PASS] marts.fct_payments                   | rows: inc=3,633 vs full=3,633 | cols_match=True | diff=(+0, -0)
  [PASS] marts.fct_daily_revenue              | rows: inc=120 vs full=120     | cols_match=True | diff=(+0, -0)
```

### What could break this incremental approach?
1. **Non-monotonic `ingested_at` / parallel loader clock skew:** If a warehouse loader writes a delayed file with an `ingested_at` timestamp *older* than the previous run's `max(last_ingested_at)`, it would be skipped by the watermark. **Mitigation:** Add a configurable lookback buffer (e.g., `max(last_ingested_at) - interval '1 hour'`) or watermark on a strictly monotonic warehouse-assigned `_loaded_batch_id` / micro-batch sequence.
2. **PostgreSQL LSN reset (major upgrade / logical failover / re-seeded replica):** LSNs are only monotonic within a single PostgreSQL timeline/cluster. A reset to a lower LSN would cause all new events to be silently rejected by `incoming.last_lsn > existing.last_lsn`. **Mitigation:** Track a `(source_timeline_id, lsn)` tuple or trigger a controlled `--full-refresh` during planned DB migrations.
3. **Destructive schema changes:** `on_schema_change='append_new_columns'` handles additive columns cleanly, but column renames, type narrowing, or dropped columns will fail or require `sync_all_columns` + explicit migration/backfill.
4. **Debezium `TRUNCATE` (`op='t'`) or PK reuse after hard delete:** Truncate events have no row IDs, and reusing a previously deleted primary key with a non-monotonic LSN would interact poorly with tombstones (Postgres sequences prevent PK reuse under normal operation).
5. **Customer snapshot drift (`strategy='timestamp'`):** If an upstream job modifies a customer column (e.g., flips `is_test` or fixes an email) **without updating `updated_at`**, `strategy='timestamp'` will miss the change. Using `strategy='check'` (on `first_name`, `last_name`, `email`, `phone`, `is_test`) avoids that risk at the cost of using run-time timestamps instead of `updated_at`.
6. **Table rebuild scale for `fct_daily_revenue`:** Rebuilding the entire daily revenue table works effortlessly here, but over multi-year datasets with billions of rows it should shift to an incremental `merge` recomputing only `order_date`s touched by newly changed orders or payments (plus a rolling safety window).

---

## 3. PII Handling

Customer `first_name`, `last_name`, `email`, and `phone` are protected using a **layered vault + pseudonymous mart** pattern:

1. **Schema isolation (`pii` vs `marts`):**
   - All models/snapshots containing raw PII (`pii.stg_customers`, `pii.snp_customers`, `pii.dim_customers_pii`, `pii.dim_customers_pii_history`) live exclusively in the restricted `pii` schema and carry `meta: {contains_pii: true, access_tier: restricted}` plus column-level `meta: {pii: true}` tags.
   - General-access Finance marts live in `marts` (`marts.dim_customers`, `marts.dim_customers_history`, `marts.fct_orders`, `marts.fct_payments`, `marts.fct_daily_revenue`) and **never contain raw PII**.
2. **Pseudonymization & safe derivations (`macros/pii_utils.sql`):**
   - `email_hash`, `phone_hash`, `full_name_hash`: deterministic salted SHA-256 hashes (normalized `lower(trim(...))`), enabling cross-system joins and SCD2 change tracking in `dim_customers_history` without exposing cleartext.
   - `email_domain`, `email_masked` (`m***@mail.example`), `phone_masked` (`*********445`): safe for segmentation/support triage.
3. **Automated governance test (`tests/assert_no_pii_in_finance_marts.sql`):**
   - Runs on every `dbt build` with `severity: error`, querying `information_schema.columns` on the `marts` schema and failing the build if any raw PII column name (`first_name`, `last_name`, `full_name`, `email`, `phone`) ever leaks into Finance marts.
4. **GDPR / RBAC readiness:** In a cloud warehouse (Snowflake / BigQuery / Databricks), `pii` schema access would be locked down via dbt `grants:` + role-based privileges (and Dynamic Data Masking / Policy Tags), while GDPR erasure only needs to scrub `raw.customers` and the `pii` vault without breaking Finance revenue totals.

---

## 4. Reconciliation vs Finance (`finance_daily_revenue.csv`)

After loading **Batch 1 + Batch 2**, **27 of 31 rows** (every single day on **Apr 10, 11, 12, 14, 15, and 16**) match `finance_daily_revenue.csv` **100% identically** on both `order_count` and `amount`.

### Every difference (4 rows, all on `2018-04-13`)

| `order_date` | `payment_method` | Warehouse Orders | Finance Orders | Order Diff | Warehouse Amount | Finance Amount | Amount Diff |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `2018-04-13` | `bank_transfer` | 42 | 52 | **-10** | $1,461.00 | $1,592.00 | **-$131.00** |
| `2018-04-13` | `coupon` | 48 | 57 | **-9** | $805.00 | $944.00 | **-$139.00** |
| `2018-04-13` | `credit_card` | 240 | 279 | **-39** | $7,862.00 | $9,086.00 | **-$1,224.00** |
| `2018-04-13` | `gift_card` | 30 | 40 | **-10** | $1,059.00 | $1,324.00 | **-$265.00** |
| **Total** | | **360** | **428** | **-68** | **$11,187.00** | **$12,946.00** | **-$1,759.00** |

### Root-Cause Diagnosis: 4-Hour Upstream `payments` CDC Outage (`2018-04-13 10:00–14:00 UTC`)

Forensic evidence from the raw CDC tables pinpoints the exact failure:
- **Exact 4-hour silence in `cdc_payments`:** There are **zero** payment events with `source_ts` between `2018-04-13T09:59:15Z` (`kafka_offset = 3545`) and `2018-04-13T14:00:15Z` (`kafka_offset = 3549`) — a **241-minute** gap.
- **`cdc_orders` kept working normally:** **67 orders** were created between `2018-04-13T10:13:34Z` and `2018-04-13T13:52:35Z` (`66` active: **59 completed + 7 returned**; plus `1` deleted order `1587`). **Every single one of them has zero payment records** in `cdc_payments` (surfaced immediately by our `assert_no_active_orders_missing_payments` test with `WARN 66`). Because orders can have split payment methods, those 59 missing revenue-eligible orders explain all **68** missing `(order, payment_method)` pairs and the **-$1,759.00** shortfall.
- **83 missing `payment_id`s:** `cdc_payments` has `max(id) = 3,716` but only `3,633` distinct payments (`83` missing IDs across `1659..2153`, averaging `83 / 67 = 1.24` payment attempts per order).
- **Contiguous `kafka_offset` rules out Kafka/warehouse ingestion loss:** `kafka_offset` in `cdc_payments` has **zero gaps** (`1..7050`; offsets `3546..3548` during 10:00–14:00 UTC are merely 3 late-arriving events from Apr 11). This indicates the events were **never produced to Kafka** — the **most likely cause** is an upstream Debezium/PostgreSQL capture gap scoped specifically to the `payments` table (e.g., `payments` temporarily dropped from the Postgres publication or Debezium `table.include.list`, or a connector misconfiguration/restart during maintenance — plausibly tied to prepping the `payments.gateway` schema migration that went live on `2018-04-14`).
- **Remediation:** Run a targeted Debezium incremental snapshot / backfill of `payments` for `2018-04-13 10:00–14:00 UTC` into `raw.cdc_payments`. Because our incremental model watermarks on `ingested_at`, the next `dbt build` will seamlessly merge the backfilled payments and drop the reconciliation diff to `0`.

### Additional Data Anomalies Discovered & Guarded By Tests
These did **not** cause differences against `finance_daily_revenue.csv` because Finance's own app-DB query exhibits the same data, but each is flagged by tests for production visibility:

1. **Negative payment amount (`payment_id = 2186`, `-$39.00`):** On `order_id = 1800` (`2018-04-14`, `apple_pay`, `status = success`, gateway changed `stripe -> adyen`). Included in Finance's `2018-04-14 apple_pay` total (`$2,317.00`). Flagged via `assert_positive_payment_amounts` (`WARN 4`, alongside 3 legacy `$0` seed payments `id = 10, 74, 87`) so Finance/Engineering can confirm whether negative payments represent refunds or an Apple Pay launch bug.
2. **Orphan customer IDs (`user_id = 900, 901, 902`):** Orders `400` (Apr 10, `$30`), `1300` (Apr 12, `$39`), and `2200` (Apr 14, `$22`) reference customer IDs missing from `customers.csv` (`1..500`). Finance includes them, so `fct_orders` and `fct_payments` use `LEFT JOIN dim_customers` with `coalesce(is_test, false) = false` (an `INNER JOIN` would silently drop `$91.00` of revenue!). Surfaced via `relationships` (`WARN 3`).
3. **Transient cross-topic CDC lag in Batch 1:** Payments `1925`, `2049`, and `2050` arrived in Batch 1 before their parent orders (`1589`, `1688`) landed late in Batch 2. Our `relationships` test on `int_payments_current.order_id` warns (`WARN 3`) in Batch 1 and automatically resolves to `PASS` in Batch 2.
4. **Pre-migration null gateways in Batch 2:** 15 late-arriving Batch 2 payment events from Apr 12–13 have blank `gateway` values; normalized to `NULL` in `stg_cdc_payments`.

---

## 5. What I Would Add Next With More Time

1. **dbt Unit Tests (`unit_tests:`):** Deterministic SQL unit tests mocking out-of-order LSNs, tombstoned deletes followed by stale updates, overlapping Kafka offsets, split payments, and `gateway` schema evolution so CDC logic is tested independently of fixture CSVs.
2. **CDC Observability & Automated Gap Detection:** Add an `ops` layer (`ops_cdc_health`) tracking hourly event volume ratios (`orders` vs `payments`), `ingested_at - source_ts` lag percentiles, and `source_ts` gap alerts (>15 min) plus `dbt source freshness` hooked to Slack/PagerDuty — this would have alerted on the Apr 13 outage within minutes rather than during Finance reconciliation.
3. **Model Contracts & CI/CD:** Enforce `contract: {enforced: true}` on Finance marts, promote `assert_daily_revenue_matches_finance` to `severity: error` once Apr 13 is backfilled, and add GitHub Actions CI with `sqlfluff` linting + Slim CI (`dbt build --select state:modified+`).
4. **Point-in-Time / As-Was Revenue Reporting:** Currently `fct_daily_revenue` reports *restated* current revenue (matching Finance's live app-DB query). For month-end close / auditability, adding SCD Type 2 history on `orders` and `payments` (or daily revenue snapshots) lets Finance compare "revenue as reported on Apr 13" vs "revenue restated after late returns".
5. **Cloud Warehouse RBAC & Partitioned Incremental Marts:** Add dbt `grants:` / Snowflake masking policies / BigQuery policy tags on the `pii` schema, and evolve `fct_daily_revenue` to a partitioned incremental model (recomputing only `order_date`s affected by newly merged CDC rows) for multi-year scale.
