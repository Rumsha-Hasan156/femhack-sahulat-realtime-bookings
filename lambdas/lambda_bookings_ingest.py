import json
import os
import random
import uuid
from datetime import datetime, timedelta, timezone
import boto3

# Initialize S3 client once outside the handler so AWS Lambda reuses the connection
s3_client = boto3.client("s3")
BUCKET_NAME = os.environ["BUCKET_NAME"]

# Real reference data sampled directly from services.csv
SERVICES = [
    {"service_id": "S001", "min_pkr": 2500, "max_pkr": 6000},
    {"service_id": "S002", "min_pkr": 800, "max_pkr": 3000},
    {"service_id": "S003", "min_pkr": 700, "max_pkr": 2800},
    {"service_id": "S004", "min_pkr": 3000, "max_pkr": 9000},
    {"service_id": "S005", "min_pkr": 1000, "max_pkr": 4000},
    {"service_id": "S006", "min_pkr": 2500, "max_pkr": 7000},
    {"service_id": "S007", "min_pkr": 1000, "max_pkr": 2500},
    {"service_id": "S008", "min_pkr": 1500, "max_pkr": 6000},
    {"service_id": "S009", "min_pkr": 2000, "max_pkr": 4500},
    {"service_id": "S010", "min_pkr": 1500, "max_pkr": 4000},
    {"service_id": "S011", "min_pkr": 2000, "max_pkr": 25000},
    {"service_id": "S012", "min_pkr": 100, "max_pkr": 2000},
    {"service_id": "S013", "min_pkr": 2500, "max_pkr": 6000},
    {"service_id": "S014", "min_pkr": 500, "max_pkr": 6000},
    {"service_id": "S015", "min_pkr": 3000, "max_pkr": 12000},
    {"service_id": "S016", "min_pkr": 2500, "max_pkr": 8000},
    {"service_id": "S017", "min_pkr": 4000, "max_pkr": 15000},
]

# Real Karachi areas from bookings.csv and providers.csv
AREAS = [
    "Clifton", "DHA", "FB Area", "Gulistan-e-Johar", "Gulshan-e-Iqbal",
    "Korangi", "Lyari", "Malir", "Nazimabad", "North Nazimabad", "PECHS", "Saddar"
]

# Real booking statuses and channels from bookings.csv (with realistic weights)
STATUSES = ["Completed", "Pending", "In Progress", "Cancelled", "No-show"]
STATUS_WEIGHTS = [50, 13, 13, 12, 12]

CHANNELS = ["App", "Web", "AI Assistant"]
CHANNEL_WEIGHTS = [50, 25, 25]


def generate_clean_booking(now_utc):
    """Create one valid synthetic booking matching the Sahulat bookings.csv schema."""
    service = random.choice(SERVICES)
    # Round price to nearest 10 PKR like the real dataset
    raw_price = random.randint(service["min_pkr"], service["max_pkr"])
    quoted_price = round(raw_price / 10) * 10

    scheduled_date = now_utc + timedelta(days=random.randint(0, 5))

    return {
        "booking_id": f"B{uuid.uuid4().hex[:8].upper()}",
        "customer_id": f"C{random.randint(1, 1200):05d}",
        "provider_id": f"P{random.randint(1, 180):04d}",
        "service_id": service["service_id"],
        "area": random.choice(AREAS),
        "booked_at": now_utc.strftime("%Y-%m-%d %H:%M:%S"),
        "scheduled_for": scheduled_date.strftime("%Y-%m-%d"),
        "status": random.choices(STATUSES, weights=STATUS_WEIGHTS, k=1)[0],
        "quoted_price_pkr": quoted_price,
        "channel": random.choices(CHANNELS, weights=CHANNEL_WEIGHTS, k=1)[0],
    }


def inject_messy_pattern(record, existing_records):
    """Apply a realistic anomaly from bookings_messy.csv so Snowflake DQ checks catch it."""
    issue_type = random.choice([
        "negative_price",
        "missing_price",
        "lowercase_status",
        "orphan_customer",
        "bad_date_format",
        "duplicate_id",
    ])

    if issue_type == "negative_price":
        record["quoted_price_pkr"] = -1
    elif issue_type == "missing_price":
        record["quoted_price_pkr"] = ""
    elif issue_type == "lowercase_status":
        record["status"] = record["status"].lower()
    elif issue_type == "orphan_customer":
        record["customer_id"] = "C99999"
    elif issue_type == "bad_date_format":
        # DD/MM/YYYY HH:MM format seen in bookings_messy.csv
        record["booked_at"] = datetime.now(timezone.utc).strftime("%d/%m/%Y %H:%M")
    elif issue_type == "duplicate_id" and existing_records:
        record["booking_id"] = existing_records[0]["booking_id"]

    return record


def lambda_handler(event, context):
    now_utc = datetime.now(timezone.utc)
    total_records = random.randint(20, 50)
    records = []

    for _ in range(total_records):
        records.append(generate_clean_booking(now_utc))

    # Occasionally inject 2-3 messy records (around 50% of runs)
    if random.random() < 0.5:
        messy_count = random.randint(2, 3)
        for _ in range(messy_count):
            bad_record = generate_clean_booking(now_utc)
            bad_record = inject_messy_pattern(bad_record, records)
            records.append(bad_record)

    # Build data contract shared between JSON payload and S3 object metadata
    contract = {
        "timestamp": now_utc.isoformat(),
        "source": "bookings",
        "record_count": str(len(records)),
        "status": "RAW",
    }

    payload = {
        "contract": {
            "timestamp": contract["timestamp"],
            "source": "bookings",
            "record_count": len(records),
            "status": "RAW",
        },
        "records": records,
    }

    # S3 key format: raw/bookings/YYYY/MM/DD/HHMM.json
    s3_key = now_utc.strftime("raw/bookings/%Y/%m/%d/%H%M.json")

    s3_client.put_object(
        Bucket=BUCKET_NAME,
        Key=s3_key,
        Body=json.dumps(payload),
        ContentType="application/json",
        Metadata=contract,  # S3 metadata requires string values
    )

    print(f"Uploaded {len(records)} records to s3://{BUCKET_NAME}/{s3_key}")
    return {"statusCode": 200, "s3_key": s3_key, "record_count": len(records)}
