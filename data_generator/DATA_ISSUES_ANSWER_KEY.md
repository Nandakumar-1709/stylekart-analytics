# StyleKart: data issues answer key

**Don't open this until you've profiled the data yourself.** Spotting problems on your own is the skill interviewers test.

## Across all sources
- **Multiple versions of the same record.** Orders have a `placed` event and a final-status event, returns have `Requested` and a final status, and customers and products get updates. Keep the latest per key using `row_number()` ordered by `updated_at` (or treat history as SCD Type 2 for customers and products).
- **Exact duplicate events**: order events (~0.8%), payment webhooks (~2%, same `payment_id`), customer export rows (~1.2%).
- **Schema drift**: `customers.marketing_opt_in` appears from Mar 2026; `orders.is_gift` and `orders.delivery_slot` appear from Jul 2026.
- **Test data**: customers with emails at `@stylekart-test.in` and names like "Test User" or "QA Automation", with channel `internal`. Their orders must be excluded from all business metrics.

## customers (CSV)
- City spelling variants: Bangalore/BLR/Bengaluru, Bombay, Gurgaon, Calcutta, Madras, Vizag, Mysore, Cochin and others, plus case and whitespace differences.
- State given as full name, abbreviation (KA, MH…), or different case.
- `signup_date` in three formats: `yyyy-MM-dd`, `dd/MM/yyyy` (watch the day/month ambiguity) and ISO UTC `...Z`.
- `date_of_birth`: nulls, the placeholder `1900-01-01`, dates in the future, and mixed `dd-MM-yyyy` / `yyyy-MM-dd` formats.
- Phone formats: `+91 xxxxx xxxxx`, leading `0`, `91` prefix, hyphens, nulls. Normalise to 10 digits.
- Email: upper/title case, surrounding spaces, missing domain endings (`@gmail`), nulls.
- Gender values: F/Female/female/W, M/Male/male, Other/O/Non-binary, nulls.
- Pincode: nulls and 5-digit typos. Pandas also reads pincodes as floats, so cast them to strings.
- Names in upper case or with leading spaces.
- ~7% of customers move city, which creates a second row for the same `customer_id`.

## products (CSV)
- `mrp` stored as text in several forms: `1299`, `₹1,299`, `Rs. 1299`, plus `0`, negative values and nulls.
- `cost_price` higher than `mrp` (~1%).
- Category variants: lower/upper case, spaces removed (`WesternWear` style), trailing spaces.
- Brand case and whitespace variants.
- `is_active` written as true/TRUE/1/Y vs false/FALSE/0/N.
- Price revisions (~18%) and discontinued products (~5%) arrive as new rows. This is the SCD Type 2 case: an order must use the price that was valid on its order date.

## orders (JSON)
- `created_at` comes in three formats depending on app version and channel: **epoch milliseconds** (app 4.x), `yyyy-MM-dd HH:mm:ss` with **no timezone but actually IST**, and ISO with `+05:30` (web / app 6.x). `updated_at` is UTC. Convert everything to one timezone.
- `order_status` casing (DELIVERED/Delivered) and spelling (`canceled` vs `cancelled`).
- Nested `shipping_address` (needs flattening) and an `items` array (needs `explode`).
- City variants inside the address; pincode null / `N/A` / `000000`.
- Item problems: `quantity` 0 or -1, `selling_price` > `mrp`, orphan `product_id`s that start with `P9…` and are not in the catalog.
- `order_amount` doesn't match items − coupon + shipping in ~0.5% of rows.
- `customer_id` null (~0.1%).
- `coupon_code` with case and space variants.
- Orders still in progress at the cut-off show only the `placed` status.

## payments (JSON)
- **Amount units differ by gateway**: Razorpay sends **paise** (integer ×100), PayU sends rupees as a float, Cashfree sends rupees as a string.
- **Status vocabulary differs by gateway**: captured/failed, success/failure, SUCCESS/FAILED, and `collected` for COD.
- **Method codes differ by gateway**: upi/UPI, card/CC/DC/credit_card, netbanking/NB/net_banking, wallet/CASH/app, paylater/BNPL/pay_later.
- `event_time` formats differ: epoch seconds (Razorpay), IST with no timezone (PayU), ISO +05:30 (Cashfree).
- **Late-arriving events**: ~3% arrive 2–72 hours late, sometimes in the next month's file. Incremental models must handle this with a lookback window.
- Several attempts per order: failed, then retried, possibly with a different method. Payment success rate ≠ order success rate.
- COD payments exist only for delivered COD orders.

## returns (CSV)
- Free-text `return_reason` with many variants (size issue / SIZE_ISSUE / Fit not good…). Map them to ~5 standard reason categories.
- Dates in `dd-MM-yyyy`.
- Status variants: Refunded/refunded/REFUND_COMPLETED, Rejected/REJECTED.
- Return requested before the delivery date (~0.6%, invalid).
- Requests outside the 15-day return window (these are rejected).
- `refund_amount` double the item value (~1%, a refund bug worth flagging to finance).

## Patterns built in (for the diagnostic and predictive stages)
- Return rate is higher for: Dresses, Jeans and Heels; extreme sizes (XS/XXL, waist 28/38, UK5/UK11); discounts above 50%; COD; late deliveries; first-time customers; budget brands; tier-1 cities.
- RTO (customer refused at the door) mostly happens with COD, in tier-3 cities and on first orders.
- Payment failures rise during sale-day peak hours (12–2 pm, 8–11 pm) and with certain banks (SBI, PNB, BoB, Yes Bank); netbanking and debit cards fail more often.
- Churn: customers from paid ads and influencer channels stay active for less time than referral and organic customers.
- Demand: growth trend, weekend and payday (1st–5th) bumps, sale spikes, and a dip in the 3 days before big sales.
