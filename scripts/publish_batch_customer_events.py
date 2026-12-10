
"""Publish five synthetic customer events in one Kafka REST request."""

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
BATCH_SIZE = 5


def main():
    # Generate five independent synthetic customer creation events.
    generator = CustomerEventGenerator()

    events = [
        generator.generate_created_event()
        for _ in range(BATCH_SIZE)
    ]

    print(f"Generated {len(events)} customer events.")

    # Publish all five events in one REST Proxy request.
    with KafkaRestProducer.from_env(
        schema_path=SCHEMA_PATH
    ) as producer:
        result = producer.publish_batch(
            events=events,
            topic=TOPIC,
        )

    acknowledgements = result["offsets"]

    print("\nBatch successfully acknowledged by Kafka.")
    print(f"Topic: {TOPIC}")
    print(f"Records submitted: {len(events)}")
    print(f"Records acknowledged: {len(acknowledgements)}")

    print("\nPublished records:")

    for index, (event, acknowledgement) in enumerate(
        zip(events, acknowledgements),
        start=1,
    ):
        print(f"\nRecord {index}")
        print(f"  Event ID: {event['event_id']}")
        print(f"  Customer ID: {event['entity_id']}")
        print(f"  Partition: {acknowledgement['partition']}")
        print(f"  Offset: {acknowledgement['offset']}")


if __name__ == "__main__":
    main()
