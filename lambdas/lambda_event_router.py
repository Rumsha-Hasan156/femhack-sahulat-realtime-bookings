import json
import os
import urllib.parse
import uuid
import boto3

sns_client = boto3.client("sns")
SNS_FIFO_TOPIC_ARN = os.environ["SNS_FIFO_TOPIC_ARN"]


def lambda_handler(event, context):
    # S3 -> Standard SNS wraps the S3 event JSON inside the SNS 'Message' string
    for sns_record in event.get("Records", []):
        sns_message = json.loads(sns_record["Sns"]["Message"])

        for s3_record in sns_message.get("Records", []):
            bucket = s3_record["s3"]["bucket"]["name"]
            # S3 keys in event notifications are URL-encoded (e.g., spaces or %3A)
            key = urllib.parse.unquote_plus(s3_record["s3"]["object"]["key"])

            # Determine source from S3 prefix so the router can support future sources (e.g., payments)
            source = "bookings" if key.startswith("raw/bookings/") else "unknown"

            routed_message = {
                "bucket": bucket,
                "key": key,
                "source": source,
            }

            # Publish to SNS FIFO with MessageGroupId and MessageDeduplicationId
            response = sns_client.publish(
                TopicArn=SNS_FIFO_TOPIC_ARN,
                Message=json.dumps(routed_message),
                MessageGroupId=source,
                MessageDeduplicationId=f"{source}-{uuid.uuid4().hex}",
                MessageAttributes={
                    "source": {
                        "DataType": "String",
                        "StringValue": source,
                    }
                },
            )

            print(f"Routed {bucket}/{key} (source={source}) -> MessageId={response['MessageId']}")

    return {"statusCode": 200}
