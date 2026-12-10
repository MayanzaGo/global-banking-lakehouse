
"""Consume and verify the customer event published to Aiven Kafka."""

import os
import time
from urllib.parse import urlparse

import requests
from dotenv import load_dotenv


load_dotenv()

REST_URL = os.getenv("AIVEN_KAFKA_REST_URL")
USERNAME = os.getenv("AIVEN_KAFKA_REST_USERNAME")
PASSWORD = os.getenv("AIVEN_KAFKA_REST_PASSWORD")

TOPIC = "bank.customer.events"
EXPECTED_EVENT_ID = "9753ff1c-e25b-4a16-a4ad-a5fa3509c949"

CONSUMER_GROUP = "banking-lakehouse-verification"
CONSUMER_NAME = "customer-event-verifier"

REST_HEADERS = {
    "Content-Type": "application/vnd.kafka.v2+json",
    "Accept": "application/vnd.kafka.v2+json",
}


def main():
    if not all([REST_URL, USERNAME, PASSWORD]):
        raise RuntimeError("Aiven REST Proxy environment is not configured.")

    session = requests.Session()
    session.auth = (USERNAME, PASSWORD)

    base_uri = None

    try:
        # 1. Create a consumer instance.
        create_response = session.post(
            f"{REST_URL.rstrip('/')}/consumers/{CONSUMER_GROUP}",
            json={
                "name": CONSUMER_NAME,
                "format": "json",
                "auto.offset.reset": "earliest",
            },
            headers=REST_HEADERS,
            timeout=15,
        )
        create_response.raise_for_status()

        consumer_info = create_response.json()
        base_uri = consumer_info["base_uri"].rstrip("/")

        if urlparse(base_uri).scheme != "https":
            raise RuntimeError("Unexpected consumer base URI scheme.")

        print("Consumer instance created.")

        # 2. Subscribe to the customer topic.
        subscription_response = session.post(
            f"{base_uri}/subscription",
            json={"topics": [TOPIC]},
            headers=REST_HEADERS,
            timeout=15,
        )
        subscription_response.raise_for_status()

        print(f"Subscribed to {TOPIC}.")

        # 3. Poll for the expected event.
        verified_record = None

        for attempt in range(5):
            records_response = session.get(
                f"{base_uri}/records",
                params={"timeout": 1000},
                headers={
                    "Accept": "application/vnd.kafka.json.v2+json"
                },
                timeout=15,
            )
            records_response.raise_for_status()

            records = records_response.json()

            for record in records:
                value = record.get("value", {})

                if (
                    isinstance(value, dict)
                    and value.get("event_id") == EXPECTED_EVENT_ID
                ):
                    verified_record = record
                    break

            if verified_record:
                break

            time.sleep(1)

        # 4. Report the verification result.
        if verified_record:
            value = verified_record["value"]

            print("\nSUCCESS: Published event retrieved from Kafka.")
            print(f"Topic: {verified_record['topic']}")
            print(f"Event ID: {value['event_id']}")
            print(f"Customer ID: {value['entity_id']}")
            print(f"Partition: {verified_record['partition']}")
            print(f"Offset: {verified_record['offset']}")
        else:
            print("\nEvent not found during the polling window.")
            print("Do not publish another event yet.")

    finally:
        # 5. Delete the temporary consumer instance.
        if base_uri:
            try:
                delete_response = session.delete(
                    base_uri,
                    headers=REST_HEADERS,
                    timeout=15,
                )
                delete_response.raise_for_status()
                print("\nTemporary consumer instance deleted.")
            except requests.RequestException:
                print("\nWarning: Could not delete the temporary consumer.")

        session.close()


if __name__ == "__main__":
    main()
