import boto3
import json
import random
import time
import uuid
from datetime import datetime, timezone

STREAM_NAME = "p7-data-streanm"
REGION = "us-east-1"

kinesis = boto3.client("kinesis", region_name=REGION)

event_types = ["login", "purchase", "logout", "page_view", "error"]
statuses = ["OK", "OK", "OK", "WARNING", "ERROR"]


def generate_record():
    return {
        "event_id": str(uuid.uuid4()),
        "user_id": random.randint(1, 100),
        "event_type": random.choice(event_types),
        "status": random.choice(statuses),
        "amount": round(random.uniform(5, 300), 2),
        "timestamp": datetime.now(timezone.utc).isoformat()
    }


def main():
    while True:
        record = generate_record()

        response = kinesis.put_record(
            StreamName=STREAM_NAME,
            Data=json.dumps(record),
            PartitionKey=str(record["user_id"])
        )

        print("Enviado:", record)
        print("Shard:", response["ShardId"])
        time.sleep(2)


if __name__ == "__main__":
    main()