# StyleKart: Data Issues Log

Issues found while profiling the raw data. Each one becomes a cleaning rule in the dbt Silver layer.

## customers

| # | Column | Issue | Cleaning rule it will become in dbt |
|---|---|---|---|
| 1 | phone | Mixed formats (+91, spaces, hyphens) | Keep digits only, then the last 10 digits |
| 2 | gender | M / F / Male / Female… | Map everything to `M`, `F`, `Other`, `Unknown` |
| 3 | signup_date | Some values with a timestamp, some without | Parse each format, store as a proper date |
| 4 | date_of_birth | Empty values | Keep as null, and flag "age unknown" |
| 5 | marketing_opt_in | Column added in 2026-03 (schema drift); also yes/no/Y/N mixed | Map to `yes` / `no`; before 2026-03 → `not_captured`, after → `not_answered` |
| 6 | customer_id | Same record exported twice with different formatting (same `updated_at`) | Deduplicate on `customer_id + updated_at` after cleaning, keep one row |
| 7 | city, pincode | Customers move city, creating a new row with a later `updated_at` | Keep history as SCD Type 2 using a dbt snapshot (`valid_from` / `valid_to`) |
| 8 | city | Same city written many ways: case, spaces, old names (Bangalore, Bombay), abbreviations (BLR). 92 values for ~30 real cities | Trim + lowercase, then map to the official name with a dbt seed `city_mapping.csv` |
| 9 | state | Full names mixed with codes (KA, MH) and case differences | Map to full official state name via seed `state_mapping.csv` |
| 10 | gender | M/Male/male, F/Female/female/W, Other/O/Non-binary, nulls | Map to `M`, `F`, `Other`, `Unknown` |
| 11 | acquisition_channel, email, full_name | QA test accounts (channel `internal`, emails `@stylekart-test.in`, names like "Test User") | Flag `is_test_customer`; exclude them and their orders in Gold |