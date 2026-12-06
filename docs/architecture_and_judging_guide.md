# Sahulat Real-Time Bookings Platform — Architecture & Oral Judging Guide

## 1. Architecture Diagram (Include in Submission)

```
+-----------------------+     1-min schedule     +---------------------------+
|  Amazon EventBridge   | ---------------------> |  lambda_bookings_ingest   |
+-----------------------+                        +---------------------------+
                                                               |
                                                               | PutObject + Metadata Contract
                                                               v
+---------------------------+  S3 ObjectCreated  +---------------------------+
|    lambda_event_router    | <----------------- |    Amazon S3 Bucket       |
|  (Standard SNS -> FIFO)   |   (Standard SNS)   | femhack-sahulat-842668    |
+---------------------------+                    +---------------------------+
              |
              | Publish (source="bookings", MessageGroupId="bookings")
              v
+---------------------------+   Filter Policy    +---------------------------+
|   SNS FIFO Topic          | -----------------> |   SQS FIFO Queue          |
|   sahulat-events.fifo     |  source="bookings" |   book-queue.fifo         |
+---------------------------+                    +---------------------------+
                                                    |                   |
                                      Max 3 fails   |                   | Poll (up to 10)
                                                    v                   v
                                         +----------------+   +--------------------------+
                                         | bookings-dlq   |   | lambda_bookings_to_      |
                                         | .fifo          |   | snowflake (Concurrency=1)|
                                         +----------------+   +--------------------------+
                                                                        |
                                    +-----------------------------------+
                                    | Secrets Manager (Key-Pair Auth)
                                    v
                       +-------------------------+
                       |   Snowflake (X-Small)   |
                       |  - QUALITY_LOG (DQ)     |
                       |  - STG_BOOKINGS         |
                       |  - BOOKINGS (MERGE)     |
                       |  - RAW_BOOKING_FILES    |
                       |  - VW_BOOKINGS (View)   |
                       +-------------------------+
                                    |
                                    v
                       +-------------------------+
                       |   Power BI Desktop      |
                       |  (DimDate + 4 Measures) |
                       +-------------------------+
```

## 2. How to Explain Every Component to Judges (Oral Evaluation)

1. **Ingest (`lambda_bookings_ingest.py`):**
   - Triggered every 1 minute by EventBridge.
   - Generates 20–50 realistic bookings using exact Karachi areas, 17 services, PKR price ranges, channels, and statuses from the Sahulat Data Pack.
   - Injects 2–3 messy records (~50% of runs) matching `bookings_messy.csv` (negative/missing price, lowercase status, orphan `C99999`, bad date format, duplicate `booking_id`) so we prove our Data Quality pipeline catches real anomalies.
   - Attaches the data contract (`timestamp`, `source="bookings"`, `record_count`, `status="RAW"`) both inside the JSON and as S3 object metadata.

2. **Event Routing (`lambda_event_router.py` + SNS/SQS):**
   - S3 cannot publish directly to an SNS FIFO topic, so S3 sends `ObjectCreated` to a Standard SNS topic (`sahulat-s3-bookings-events`).
   - `lambda_event_router` unquotes the S3 key, sets `source="bookings"`, and republishes to `sahulat-events.fifo` with `MessageGroupId="bookings"` and `MessageDeduplicationId`.
   - The SNS subscription filter policy `{"source": ["bookings"]}` delivers matching events to `book-queue.fifo` (with `bookings-dlq.fifo` after 3 failed attempts).

3. **Snowflake Loader (`lambda_bookings_to_snowflake.py`):**
   - **Security:** Fetches RSA private key & credentials from AWS Secrets Manager (no hardcoded passwords).
   - **Concurrency & Cost:** Reserved concurrency = `1` prevents parallel `MERGE` conflicts on `STG_BOOKINGS`; Snowflake warehouse `SAHULAT_WH` is `XSMALL` with `AUTO_SUSPEND = 60`.
   - **Data Quality:** `validate_record()` checks missing/duplicate IDs, orphan `C99999`, invalid prices, non-standard statuses, and date formats. Bad rows go to `QUALITY_LOG`; clean rows go to `STG_BOOKINGS`.
   - **Idempotency & Reliability:** `MERGE INTO BOOKINGS ON booking_id` ensures re-processing a file never creates duplicate rows. `sqs_client.delete_message()` runs **only after** `conn.commit()` succeeds.

4. **Power BI (`VW_BOOKINGS`):**
   - Connects to `VW_BOOKINGS` + `DimDate` table.
   - Uses 4 DAX measures (`Total Bookings`, `Realized Revenue (PKR)`, `Lost Booking Rate %`, `AI Assistant Share %`) so every visual directly answers a business question.

## 3. Final Submission Checklist (Before 16:15)
- [ ] Screenshots: S3 `raw/bookings/...`, SNS filter policy, SQS `book-queue.fifo`, Lambda logs, Snowflake `BOOKINGS` + `QUALITY_LOG` + `RAW_BOOKING_FILES`, Power BI dashboard.
- [ ] Save `Sahulat_Bookings_Dashboard.pbix` in `powerbi/`.
- [ ] Submit form before **16:15**.
- [ ] **After judging:** Disable both EventBridge rules (`sahulat-ingest-1min` and `sahulat-snowflake-loader-2min`).
