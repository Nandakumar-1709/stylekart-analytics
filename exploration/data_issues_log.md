# StyleKart: Data Issues Log

Issues found while profiling the raw data. Each one becomes a cleaning rule in the dbt Silver layer.

## customers

| # | Column | Issue | Cleaning rule it will become in dbt |
|---|---|---|---|
| 1 | phone | Mixed formats (+91, spaces, hyphens) | Keep digits only, then the last 10 digits |
| 2 | gender | M/Male/male, F/Female/female/W, Other/O/Non-binary, nulls | Map to `M`, `F`, `Other`, `Unknown` |
| 3 | signup_date | Some values with a timestamp, some without | Parse each format, store as a proper date |
| 4 | date_of_birth | Empty values | Keep as null, and flag "age unknown" |
| 5 | marketing_opt_in | Column added in 2026-03 (schema drift); also yes/no/Y/N mixed | Map to `yes` / `no`; before 2026-03 → `not_captured`, after → `not_answered` |
| 6 | customer_id | Same record exported twice with different formatting (same `updated_at`) | Deduplicate on `customer_id + updated_at` after cleaning, keep one row |
| 7 | city, pincode | Customers move city, creating a new row with a later `updated_at` | Keep history as SCD Type 2 using a dbt snapshot (`valid_from` / `valid_to`) |
| 8 | city | Same city written many ways: case, spaces, old names (Bangalore, Bombay), abbreviations (BLR). 92 values for ~30 real cities | Trim + lowercase, then map to the official name with a dbt seed `city_mapping.csv` |
| 9 | state | Full names mixed with codes (KA, MH) and case differences | Map to full official state name via seed `state_mapping.csv` |
| 10 | acquisition_channel, email, full_name | QA test accounts (channel `internal`, emails `@stylekart-test.in`, names like "Test User") | Flag `is_test_customer`; exclude them and their orders in Gold |

## products

| # | Column | Issue | Cleaning rule it will become in dbt |
|---|---|---|---|
| 1 | mrp | Stored as text: `₹1,299`, `Rs. 1299` | Remove ₹, Rs., commas and spaces; cast to number |
| 2 | mrp | Negative and zero prices (active products) | Set to null, flag `is_invalid_price`; report to catalog team |
| 3 | mrp | Nulls | Keep as null; exclude from price-based metrics |
| 4 | is_active | true/TRUE/1/Y vs false/FALSE/0/N | Map to boolean `true` / `false` |
| 5 | cost_price | 18 products with a valid MRP have cost_price > mrp (48 including zero/negative MRPs) | Flag `is_cost_above_mrp`; exclude from margin analysis; report to Finance |
| 6 | product_id | 346 products have multiple rows: price revisions and discontinuations | SCD Type 2 via dbt snapshot; join orders to the price valid on the order date |
| 7 | mrp | Same price written differently across versions (`1299` vs `₹1,299`) | Compare versions only after cleaning mrp |
| 8 | category | Same category with different case/spacing (`western wear`, `WesternWear`, trailing spaces) | Trim, then map to the official name via seed `category_mapping.csv` |
| 9 | brand | Same brand with different case/spacing | Trim + standardise case; map via seed if needed |

## orders

| # | Column | Issue | Cleaning rule it will become in dbt |
|---|---|---|---|
| 1 | (whole record) | One row per status-change event (~2 per order), not per order | `stg_order_events` keeps every event; `stg_orders` keeps the latest event per order (`MAX(updated_at)`) |
| 2 | (whole record) | 98 exact duplicate events (0.41%), at-least-once delivery | Deduplicate before selecting the latest event |
| 3 | created_at | Value drifts by milliseconds between events of the same order | `order_created_at = MIN(created_at)` per order |
| 4 | order_status | Case variants (`PLACED`, `Placed`) and spelling variant `canceled` | `lower(trim())`, map `canceled` → `cancelled`; `accepted_values` test on 5 statuses |
| 5 | order_status | 73 orders still `placed` at the 30 Nov cut-off (in-flight) | Exclude from delivery/return rate denominators; return model uses orders delivered ≥ 15 days before cut-off |
| 6 | created_at | 3 formats likely from different sources: epoch ms (UTC), `YYYY-MM-DD HH:MM:SS` with no zone (verified IST), ISO with `+05:30` | Parse each format; convert to one IST timestamp |
| 7 | updated_at, shipped_at, delivered_at | ISO UTC (`Z`); deliveries between 00:00–05:30 IST fall on the previous day in UTC | Convert to IST before deriving any date |
| 8 | promised_delivery_date | Date-only; timezone not confirmed. On-time KPI depends on it (late: 4,394 if IST vs 3,909 if UTC) | Treat as IST date provisionally; confirm with logistics team before reporting on-time delivery |
