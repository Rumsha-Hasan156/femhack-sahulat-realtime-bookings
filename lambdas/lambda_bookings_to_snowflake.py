import json
import os
from datetime import datetime
import boto3
import snowflake.connector
from cryptography.hazmat.backends import default_backend
from cryptography.hazmat.primitives import serialization

sqs_client = boto3.client("sqs")
s3_client = boto3.client("s3")
secrets_client = boto3.client("secretsmanager")

SQS_QUEUE_URL = os.environ["SQS_QUEUE_URL"]
SECRET_NAME = os.environ["SECRET_NAME"]

VALID_STATUSES = {"Completed", "Pending", "In Progress", "Cancelled", "No-show"}

MERGE_SQL = """
MERGE INTO BOOKINGS AS tgt
USING STG_BOOKINGS AS src
   ON tgt.booking_id = src.booking_id
WHEN MATCHED THEN UPDATE SET
    tgt.customer_id      = src.customer_id,
    tgt.provider_id      = src.provider_id,
    tgt.service_id       = src.service_id,
    tgt.area             = src.area,
    tgt.booked_at        = src.booked_at,
    tgt.scheduled_for    = src.scheduled_for,
    tgt.status           = src.status,
    tgt.quoted_price_pkr = src.quoted_price_pkr,
    tgt.channel          = src.channel,
    tgt.updated_at       = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT (
    booking_id, customer_id, provider_id, service_id, area,
    booked_at, scheduled_for, status, quoted_price_pkr, channel
) VALUES (
    src.booking_id, src.customer_id, src.provider_id, src.service_id, src.area,
    src.booked_at, src.scheduled_for, src.status, src.quoted_price_pkr, src.channel
);
"""


def get_snowflake_connection():
    """Fetch key-pair credentials from Secrets Manager and open a Snowflake connection."""
    secret_str = secrets_client.get_secret_value(SecretId=SECRET_NAME)["SecretString"]
    creds = json.loads(secret_str)

    # Convert PEM private key string to DER bytes required by Snowflake connector
    p_key = serialization.load_pem_private_key(
        creds["private_key_pem"].encode("utf-8"),
        password=None,
        backend=default_backend(),
    )
    pkb = p_key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )

    return snowflake.connector.connect(
        user=creds["user"],
        account=creds["account"],
        private_key=pkb,
        warehouse=creds["warehouse"],
        database=creds["database"],
        schema=creds["schema"],
        role=creds["role"],
        autocommit=False,  # Explicit transaction control for safe SQS deletion
    )


def validate_record(rec, seen_ids):
    """Return (is_valid, reason). Catches messy patterns seen in bookings_messy.csv."""
    booking_id = rec.get("booking_id", "")
    if not booking_id:
        return False, "Missing booking_id"

    # Prevent duplicate booking_id in the same batch (avoids Snowflake MERGE ambiguity error)
    if booking_id in seen_ids:
        return False, "Duplicate booking_id in batch"

    if not rec.get("customer_id") or rec.get("customer_id") == "C99999":
        return False, f"Orphan or missing customer_id: {rec.get('customer_id')}"

    # Price must be a positive number
    price = rec.get("quoted_price_pkr")
    try:
        if price == "" or price is None or float(price) <= 0:
            return False, f"Invalid quoted_price_pkr: {price}"
    except (ValueError, TypeError):
        return False, f"Non-numeric quoted_price_pkr: {price}"

    # Status must match standard title-case values
    if rec.get("status") not in VALID_STATUSES:
        return False, f"Non-standard status: {rec.get('status')}"

    # booked_at must be ISO format YYYY-MM-DD HH:MM:SS
    try:
        datetime.strptime(rec.get("booked_at", ""), "%Y-%m-%d %H:%M:%S")
    except ValueError:
        return False, f"Invalid booked_at format: {rec.get('booked_at')}"

    return True, "OK"


def extract_s3_location(sqs_body):
    """Handle both raw SQS delivery and SNS-wrapped SQS message bodies."""
    body = json.loads(sqs_body)
    if "Message" in body:
        body = json.loads(body["Message"])
    return body["bucket"], body["key"]


def lambda_handler(event, context):
    # Poll up to 10 messages from bookings-queue.fifo
    response = sqs_client.receive_message(
        QueueUrl=SQS_QUEUE_URL,
        MaxNumberOfMessages=10,
        WaitTimeSeconds=5,
    )
    messages = response.get("Messages", [])

    if not messages:
        print("No messages in queue.")
        return {"statusCode": 200, "processed_files": 0}

    conn = get_snowflake_connection()
    cursor = conn.cursor()
    cursor.execute("USE WAREHOUSE SAHULAT_WH")
    cursor.execute("USE DATABASE SAHULAT_DB")
    cursor.execute("USE SCHEMA PUBLIC")
    processed_count = 0

    try:
        for msg in messages:
            bucket, s3_key = extract_s3_location(msg["Body"])
            s3_obj = s3_client.get_object(Bucket=bucket, Key=s3_key)
            payload = json.loads(s3_obj["Body"].read().decode("utf-8"))
            records = payload.get("records", [])

            valid_rows = []
            bad_rows = []
            seen_ids = set()

            for rec in records:
                is_valid, reason = validate_record(rec, seen_ids)
                if is_valid:
                    seen_ids.add(rec["booking_id"])
                    valid_rows.append((
                        rec["booking_id"],
                        rec["customer_id"],
                        rec["provider_id"],
                        rec["service_id"],
                        rec["area"],
                        rec["booked_at"],
                        rec["scheduled_for"],
                        rec["status"],
                        float(rec["quoted_price_pkr"]),
                        rec["channel"],
                    ))
                else:
                    bad_rows.append((
                        s3_key,
                        rec.get("booking_id", "UNKNOWN"),
                        reason,
                        json.dumps(rec),
                    ))

            # 1. Log anomalous records to QUALITY_LOG
            for bad_row in bad_rows:
                cursor.execute(
                    "INSERT INTO QUALITY_LOG (file_key, booking_id, issue_reason, raw_record) "
                    "SELECT %s, %s, %s, PARSE_JSON(%s)",
                    bad_row,
                )

            # 2. Load valid rows to STG_BOOKINGS and MERGE into BOOKINGS
            if valid_rows:
                cursor.execute("TRUNCATE TABLE STG_BOOKINGS")
                cursor.executemany(
                    "INSERT INTO STG_BOOKINGS (booking_id, customer_id, provider_id, service_id, "
                    "area, booked_at, scheduled_for, status, quoted_price_pkr, channel) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                    valid_rows,
                )
                cursor.execute(MERGE_SQL)

            # 3. Record file metadata in RAW_BOOKING_FILES
            cursor.execute(
                "INSERT INTO RAW_BOOKING_FILES (file_key, record_count, status) VALUES (%s, %s, %s)",
                (s3_key, len(records), "LOADED"),
            )

            # Commit Snowflake transaction BEFORE deleting the SQS message
            conn.commit()

            sqs_client.delete_message(
                QueueUrl=SQS_QUEUE_URL,
                ReceiptHandle=msg["ReceiptHandle"],
            )
            processed_count += 1
            print(f"Loaded {s3_key}: {len(valid_rows)} valid, {len(bad_rows)} rejected.")

    except Exception as exc:
        conn.rollback()
        print(f"Error loading batch, rolled back Snowflake transaction: {exc}")
        raise
    finally:
        cursor.close()
        conn.close()

    return {"statusCode": 200, "processed_files": processed_count}
