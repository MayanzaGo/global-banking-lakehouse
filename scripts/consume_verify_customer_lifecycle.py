
"""Verify ordered customer lifecycle events from Kafka."""

import os
import uuid
from pathlib import Path

import requests
from dotenv import load_dotenv


PROJECT_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(PROJECT_ROOT / ".env")

TOPIC = "bank.customer.events"
CUSTOMER_ID = "CUST-000001"

EXPECTED_LIFECYCLE = [
    {
        "event_id": "b7c63863-ada6-4806-877d-9f4d4bc9a814",
        "event_type": "CUSTOMER_CREATED",
        "event_time": "2026-12-10T11:46:37Z",
        "customer_status": "ACTIVE",
        "risk_rating": "LOW",
    },
    {
        "event_id": "420bc203-a5e9-43d8-ae05-691ae63a42f3",
        "event_type": "CUSTOMER_UPDATED",
        "event_time": "2026-12-10T11:46:38Z",
        "customer_status": "ACTIVE",
        "risk_rating": "HIGH",
    },
    {
        "event_id": "80ca872a-c043-442a-b485-2489735442e8",
        "event_type": "CUSTOMER_UPDATED",
        "event_time": "2026-12-10T11:46:39Z",
        "customer_status": "SUSPENDED",
        "risk_rating": "HIGH",
    },
]


def main():
    rest_url = os.getenv("AIVEN_KAFKA_REST_URL")
    username = os.getenv("AIVEN_KAFKA_REST_USERNAME")
    password = os.getenv("AIVEN_KAFKA_REST_PASSWORD")

    if not all([rest_url, username, password]):
        raise RuntimeError("Aiven REST Proxy configuration is incomplete.")

    group_id = f"banking-lifecycle-verification-{uuid.uuid4().hex[:8]}"
    consumer_name = f"customer-lifecycle-verifier-{uuid.uuid4().hex[:8]}"

    session = requests.Session()
    session.auth = (username, password)

    consumer_uri = None
    found_events = {}

    try:
        create_response = session.post(
            f"{rest_url}/consumers/{group_id}",
            json={
                "name": consumer_name,
                "format": "json",
                "auto.offset.reset": "earliest",
            },
            headers={
                "Content-Type": "application/vnd.kafka.v2+json",
                "Accept": "application/vnd.kafka.v2+json",
            },
            timeout=15,
        )
        create_response.raise_for_status()

        consumer_uri = create_response.json()["base_uri"]
        print("Temporary Kafka consumer created.")

        subscribe_response = session.post(
            f"{consumer_uri}/subscription",
            json={"topics": [TOPIC]},
            headers={
                "Content-Type": "application/vnd.kafka.v2+json",
            },
            timeout=15,
        )
        subscribe_response.raise_for_status()

        print(f"Subscribed to {TOPIC}.")

        expected_ids = {
            event["event_id"] for event in EXPECTED_LIFECYCLE
        }

        for attempt in range(10):
            records_response = session.get(
                f"{consumer_uri}/records",
                params={"timeout": 1000},
                headers={
                    "Accept": "application/vnd.kafka.json.v2+json",
                },
                timeout=15,
            )
            records_response.raise_for_status()

            for record in records_response.json():
                event = record.get("value") or {}
                event_id = event.get("event_id")

                if event_id in expected_ids:
                    found_events[event_id] = {
                        "event": event,
                        "partition": record.get("partition"),
                        "offset": record.get("offset"),
                    }

            if len(found_events) == len(expected_ids):
                break

        missing = expected_ids - set(found_events)

        if missing:
            raise RuntimeError(
                f"Missing lifecycle events: {sorted(missing)}"
            )

        # Reconstruct the lifecycle in Kafka partition-offset order.
        ordered = sorted(
            found_events.values(),
            key=lambda item: item["offset"],
        )

        partitions = {item["partition"] for item in ordered}
        offsets = [item["offset"] for item in ordered]

        if len(partitions) != 1:
            raise RuntimeError("Lifecycle events span multiple partitions.")

        if offsets != sorted(offsets) or len(set(offsets)) != 3:
            raise RuntimeError("Lifecycle offsets are not strictly increasing.")

        for actual, expected in zip(ordered, EXPECTED_LIFECYCLE):
            event = actual["event"]
            payload = event["payload"]

            checks = {
                "event_id": event["event_id"],
                "event_type": event["event_type"],
                "event_time": event["event_time"],
                "customer_status": payload["customer_status"],
                "risk_rating": payload["risk_rating"],
            }

            for field, expected_value in expected.items():
                if checks[field] != expected_value:
                    raise RuntimeError(
                        f"Mismatch in {field}: expected "
                        f"{expected_value}, got {checks[field]}"
                    )

            if event["entity_id"] != CUSTOMER_ID:
                raise RuntimeError("Unexpected customer ID.")

        print("\nSUCCESS: Customer lifecycle verified from Kafka.")
        print(f"Customer ID: {CUSTOMER_ID}")
        print(f"Events retrieved: {len(ordered)}")
        print(f"Partition: {ordered[0]['partition']}")

        for index, item in enumerate(ordered, start=1):
            event = item["event"]
            payload = event["payload"]

            print(f"\nEvent {index}: {event['event_type']}")
            print(f"  Event ID: {event['event_id']}")
            print(f"  Event time: {event['event_time']}")
            print(f"  Status: {payload['customer_status']}")
            print(f"  Risk rating: {payload['risk_rating']}")
            print(f"  Partition: {item['partition']}")
            print(f"  Offset: {item['offset']}")

        print("\nAll lifecycle snapshots and ordering checks passed.")

    finally:
        if consumer_uri:
            delete_response = session.delete(
                consumer_uri,
                timeout=15,
            )

            if delete_response.status_code in (200, 204):
                print("\nTemporary consumer instance deleted.")
            else:
                print(
                    "\nWarning: consumer cleanup returned HTTP "
                    f"{delete_response.status_code}."
                )

        session.close()


if __name__ == "__main__":
    main()
