# FemHack 2026 — Sahulat Real-Time Bookings Platform (AWS + Snowflake + Power BI)

**Track:** Multi-Cloud Data Engineering — Final Level (`MCDE-F`)  
**Tech Stack:** AWS (Lambda, EventBridge, S3, SNS Standard & FIFO, SQS FIFO + DLQ, Secrets Manager) · Snowflake · Power BI

---

## Project Overview
**Sahulat** is a proposed Pakistani super app where households book everyday home services, healthcare appointments, utility bills, and tutoring via Mobile App, Web, or an AI Assistant.

This repository implements Sahulat's **real-time event-driven data backbone**:
1. **Ingest (`lambdas/lambda_bookings_ingest.py`)**: Triggered every 1 minute by Amazon EventBridge; generates 20–50 realistic synthetic bookings across 12 Karachi areas and 17 services (plus occasional messy records matching real-world anomalies) and writes JSON files to S3 (`raw/bookings/YYYY/MM/DD/HHMM.json`) with a data contract both inside the payload and as S3 object metadata.
2. **Event Routing (`lambdas/lambda_event_router.py` + SNS/SQS)**: Bridges S3 `ObjectCreated` notifications from Standard SNS to an SNS FIFO topic (`sahulat-events.fifo`) with `MessageGroupId="bookings"` and `source="bookings"`. An SNS Subscription Filter Policy (`aws/sns_filter_policy.json`) routes events to `book-queue.fifo` backed by a Dead-Letter Queue (`bookings-dlq.fifo`, `maxReceiveCount = 3`).
3. **Idempotent Snowflake Load & Data Quality (`lambdas/lambda_bookings_to_snowflake.py`)**: Uses Reserved Concurrency = `1` and fetches RSA key-pair credentials from AWS Secrets Manager. Validates incoming records in Python — logging anomalous rows to `QUALITY_LOG` and staging clean rows into `STG_BOOKINGS` — before executing an idempotent `MERGE INTO BOOKINGS ON booking_id` and recording file metadata in `RAW_BOOKING_FILES`. SQS messages are deleted **only after** the Snowflake transaction commits.
4. **Analytics (`powerbi/Sahulat_Bookings_Dashboard.pbix`)**: Connects to Snowflake reporting view `VW_BOOKINGS` with a `DimDate` table, `Category` mapping, and DAX measures answering area-level realized revenue, booking drop-off rates, and AI Assistant channel adoption.

---

## Architecture

```
EventBridge (1m) ──► lambda_bookings_ingest ──► S3 (raw/bookings/YYYY/MM/DD/HHMM.json + Metadata)
                                                        │
                                                 S3 ObjectCreated
                                                        ▼
                                             Standard SNS Topic
                                                        │
                                                        ▼
                                              lambda_event_router
                                                        │
                                     Publish (source="bookings", FIFO)
                                                        ▼
                                      SNS FIFO (sahulat-events.fifo)
                                                        │
                                       Filter Policy: source="bookings"
                                                        ▼
                                      SQS FIFO (book-queue.fifo) ──(3x fail)──► bookings-dlq.fifo
                                                        │
                                      EventBridge (2m) / Poll up to 10
                                                        ▼
                               lambda_bookings_to_snowflake (Concurrency = 1)
                                   ├── AWS Secrets Manager (RSA Key-Pair Auth)
                                   ├── QUALITY_LOG (Rejected messy records)
                                   ├── STG_BOOKINGS ──► MERGE INTO BOOKINGS
                                   └── RAW_BOOKING_FILES
                                                        │
                                                        ▼
                                    Snowflake View (VW_BOOKINGS) ──► Power BI Dashboard
```

---

## Repository Structure

```text
├── aws/
│   ├── iam_policy.json                # Least-privilege IAM policy for Lambda role
│   └── sns_filter_policy.json         # SNS FIFO subscription filter policy
├── docs/
│   └── architecture_and_judging_guide.md
├── lambdas/
│   ├── lambda_bookings_ingest.py      # 1-minute synthetic event generator -> S3
│   ├── lambda_event_router.py         # Standard SNS -> SNS FIFO event router
│   └── lambda_bookings_to_snowflake.py# SQS FIFO -> Python DQ -> Snowflake MERGE
├── powerbi/
│   ├── Sahulat_Bookings_Dashboard.pbix# Final Power BI report
│   ├── dax_measures.md                # DAX measures & business questions
│   └── sahulat_theme.json             # Custom Power BI color theme
├── screenshots/
│   ├── powerbi_dashboard.png          # Live Power BI analytics dashboard
│   └── snowflake_loaded_files.png     # Snowflake RAW_BOOKING_FILES audit log
├── snowflake/
│   └── 01_setup_snowflake.sql         # Warehouse, tables, QUALITY_LOG & VW_BOOKINGS
└── README.md
```

---

## Live Results Screenshots

### Power BI Analytics Dashboard
![Power BI Dashboard](screenshots/powerbi_dashboard.png)

### Snowflake Loaded Files Audit (`RAW_BOOKING_FILES`)
![Snowflake Loaded Files](screenshots/snowflake_loaded_files.png)

---

## Security & Cost Controls
- **Zero Hardcoded Secrets:** Snowflake authentication uses RSA Key-Pair credentials fetched at runtime from **AWS Secrets Manager** (`keys/` and `*.p8` excluded via `.gitignore`).
- **Snowflake Cost Control:** `SAHULAT_WH` runs on `XSMALL` with `AUTO_SUSPEND = 60` seconds and `AUTO_RESUME = TRUE`.
- **Lambda Concurrency & DLQ:** Loader Lambda uses Reserved Concurrency = `1` to prevent staging table contention, with `bookings-dlq.fifo` isolating poison messages after 3 retries.
- **Teardown:** EventBridge schedules disabled post-evaluation.

---

## AI Assistance Declaration
In accordance with FemHack 2026 rules, AI coding assistance (Google Gemini / Antigravity) was used to help structure AWS Lambda boilerplate, Snowflake SQL DDL/MERGE queries, Power BI DAX measures, and documentation. All pipeline components were deployed, debugged, tested live on AWS and Snowflake, and verified by the author.
