-- 1. Cost-controlled X-Small Warehouse (60s auto-suspend)
CREATE WAREHOUSE IF NOT EXISTS SAHULAT_WH
    WAREHOUSE_SIZE = 'XSMALL'
    AUTO_SUSPEND = 60
    AUTO_RESUME = TRUE
    INITIALLY_SUSPENDED = TRUE;

CREATE DATABASE IF NOT EXISTS SAHULAT_DB;
USE DATABASE SAHULAT_DB;
USE SCHEMA PUBLIC;

-- 2. Tracks every raw S3 file processed by the Loader Lambda
CREATE TABLE IF NOT EXISTS RAW_BOOKING_FILES (
    file_key        VARCHAR(500) PRIMARY KEY,
    load_timestamp  TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    record_count    INTEGER,
    status          VARCHAR(50)
);

-- 3. Staging table (cleared before each batch load)
CREATE TABLE IF NOT EXISTS STG_BOOKINGS (
    booking_id        VARCHAR(30),
    customer_id       VARCHAR(20),
    provider_id       VARCHAR(20),
    service_id        VARCHAR(20),
    area              VARCHAR(100),
    booked_at         TIMESTAMP_NTZ,
    scheduled_for     DATE,
    status            VARCHAR(30),
    quoted_price_pkr  NUMBER(10, 2),
    channel           VARCHAR(30)
);

-- 4. Final target table (idempotent target for MERGE)
CREATE TABLE IF NOT EXISTS BOOKINGS (
    booking_id        VARCHAR(30) PRIMARY KEY,
    customer_id       VARCHAR(20),
    provider_id       VARCHAR(20),
    service_id        VARCHAR(20),
    area              VARCHAR(100),
    booked_at         TIMESTAMP_NTZ,
    scheduled_for     DATE,
    status            VARCHAR(30),
    quoted_price_pkr  NUMBER(10, 2),
    channel           VARCHAR(30),
    updated_at        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- 5. Stretch Goal: Data Quality Log for rejected/anomalous records
CREATE TABLE IF NOT EXISTS QUALITY_LOG (
    log_id          VARCHAR(40) DEFAULT UUID_STRING(),
    file_key        VARCHAR(500),
    booking_id      VARCHAR(30),
    issue_reason    VARCHAR(255),
    raw_record      VARIANT,
    logged_at       TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- 6. Clean reporting view for Power BI
CREATE OR REPLACE VIEW VW_BOOKINGS AS
SELECT
    booking_id,
    customer_id,
    provider_id,
    service_id,
    area,
    booked_at,
    CAST(booked_at AS DATE) AS booking_date,
    scheduled_for,
    status,
    quoted_price_pkr,
    channel,
    CASE WHEN status = 'Completed' THEN quoted_price_pkr ELSE 0 END AS realized_revenue_pkr,
    CASE WHEN status IN ('Cancelled', 'No-show') THEN 1 ELSE 0 END AS is_lost_booking
FROM BOOKINGS;

-- 7. Key-Pair Auth User Setup (replace <PUBLIC_KEY_WITHOUT_HEADERS>)
-- CREATE USER IF NOT EXISTS SAHULAT_LOADER RSA_PUBLIC_KEY='<PUBLIC_KEY_WITHOUT_HEADERS>';
-- GRANT ROLE SYSADMIN TO USER SAHULAT_LOADER;
