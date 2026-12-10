
"""Publish a three-event customer lifecycle to Kafka."""

from datetime import datetime, timedelta, timezone
from pathlib import Path

from banking_lakehouse.generators.customer_generator import (
    CustomerEventGenerator,
)
from banking_lakehouse.kafka.producer import KafkaRestProducer


PROJECT_ROOT = Path(__file__).resolve().parents[1]

SCHEMA_PATH = (
    PROJECT_ROOT
    / "contracts"
    / "customer"
    / "customer_event_v1.schema.json"
)

TOPIC = "bank.customer.events"


def main():
    generator = CustomerEventGenerator()

    # 1. Create a new customer.
    created_event = generator.generate_created_event()
    customer_id = created_event["entity_id"]

    # Use explicit timestamps to guarantee chronological updates.
    created_at = datetime.fromisoformat(
        created_event["payload"]["updated_at"].replace("Z", "+00:00")
    )

    first_update_time = created_at + timedelta(seconds=1)
    second_update_time = created_at + timedelta(seconds=2)

    # 2. Increase the customer's risk rating.
    risk_event = generator.generate_updated_event(
        customer_id=customer_id,
        updated_fields={"risk_rating": "HIGH"},
        event_time=first_update_time,
    )

    # 3. Suspend the customer.
    status_event = generator.generate_updated_event(
        customer_id=customer_id,
        updated_fields={"customer_status": "SUSPENDED"},
        event_time=second_update_time,
    )

    events = [created_event, risk_event, status_event]

    # Validate the lifecycle before publishing.
    assert all(event["entity_id"] == customer_id for event in events)
    assert len({event["event_id"] for event in events}) == 3

    print("Customer lifecycle generated.")
    print(f"Customer ID: {customer_id}")

    for index, event in enumerate(events, start=1):
        print(f"\nEvent {index}: {event['event_type']}")
        print(f"  Event ID: {event['event_id']}")
        print(f"  Event time: {event['event_time']}")
        print(f"  Customer status: {event['payload']['customer_status']}")
        print(f"  Risk rating: {event['payload']['risk_rating']}")

    # Publish all three events in one batch.
    with KafkaRestProducer.from_env(
        schema_path=SCHEMA_PATH
    ) as producer:
        result = producer.publish_batch(
            events=events,
            topic=TOPIC,
        )

    acknowledgements = result["offsets"]

    print("\nLifecycle successfully acknowledged by Kafka.")

    for index, (event, acknowledgement) in enumerate(
        zip(events, acknowledgements),
        start=1,
    ):
        print(f"\nPublished event {index}")
        print(f"  Event type: {event['event_type']}")
        print(f"  Customer ID: {event['entity_id']}")
        print(f"  Partition: {acknowledgement['partition']}")
        print(f"  Offset: {acknowledgement['offset']}")


if __name__ == "__main__":
    main()
