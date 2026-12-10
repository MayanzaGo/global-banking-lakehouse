"""Verify that all five published customer events can be consumed from Kafka."""

import os
import uuid
from pathlib import Path

import requests
from dotenv import load_dotenv


PROJECT_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(PROJECT_ROOT / ".env")

TOPIC = "bank.customer.events"

EXPECTED_EVENTS = {
    "c6c31ae9-1adc-4cca-ad62-2779bfc0c0e8": "CUST-000001",
    "62202595-5bd9-40fc-9720-80585b3b4a7e": "CUST-000002",
    "da42bff0-10fd-403a-83c5-a55c7a767362": "CUST-000003",
    "50002dcb-794e-4278-a7cf-5b5c7b53f7dd": "CUST-000004",
    "244bf54f-9642-4e92-b68b-99b9b75b235d": "CUST-000005",
}


def main():
    rest_url = os.getenv("AIVEN_KAFKA_REST_URL")
    username = os.getenv("AIVEN_KAFKA_REST_USERNAME")
    password = os.getenv("AIVEN_KAFKA_REST_PASSWORD")

    if not all([rest_url, username, password]):
        raise RuntimeError("Aiven REST Proxy configuration is incomplete.")

    # A fresh group ensures this verification starts at the earliest offset.
    group_id = f"banking-batch-verification-{uuid.uuid4().hex[:8]}"
    consumer_name = f"customer-batch-verifier-{uuid.uuid4().hex[:8]}"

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

        # Poll until all expected event IDs are found or the attempts expire.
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

            records = records_response.json()

            for record in records:
                event = record.get("value") or {}
                event_id = event.get("event_id")

                if event_id in EXPECTED_EVENTS:
                    found_events[event_id] = {
                        "customer_id": event.get("entity_id"),
                        "partition": record.get("partition"),
                        "offset": record.get("offset"),
                    }

            if len(found_events) == len(EXPECTED_EVENTS):
                break

        missing_events = set(EXPECTED_EVENTS) - set(found_events)

        if missing_events:
            print("\nVERIFICATION FAILED.")
            print(f"Expected events: {len(EXPECTED_EVENTS)}")
            print(f"Events found: {len(found_events)}")
            print("Missing event IDs:")
            for event_id in sorted(missing_events):
                print(f"  {event_id}")
            raise RuntimeError("Not all expected events were consumed.")

        print("\nSUCCESS: All five published events were retrieved from Kafka.")
        print(f"Topic: {TOPIC}")
        print(f"Expected events: {len(EXPECTED_EVENTS)}")
        print(f"Events retrieved: {len(found_events)}")

        for event_id, expected_customer_id in EXPECTED_EVENTS.items():
            result = found_events[event_id]

            if result["customer_id"] != expected_customer_id:
                raise RuntimeError(
                    f"Customer ID mismatch for event {event_id}."
                )

            print(f"\nEvent ID: {event_id}")
            print(f"  Customer ID: {result['customer_id']}")
            print(f"  Partition: {result['partition']}")
            print(f"  Offset: {result['offset']}")

    finally:
        if consumer_uri:
            delete_response = session.delete(
                consumer_uri,
                timeout=15,
            )
            if delete_response.status_code not in (200, 204):
                print(
                    "\nWarning: temporary consumer cleanup returned "
                    f"HTTP {delete_response.status_code}."
                )
            else:
                print("\nTemporary consumer instance deleted.")

        session.close()


if __name__ == "__main__":
    main()