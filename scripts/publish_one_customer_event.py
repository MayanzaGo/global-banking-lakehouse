
"""Publish one synthetic customer event to Aiven Kafka."""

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
    # Generate one valid synthetic customer event.
    generator = CustomerEventGenerator()
    event = generator.generate_created_event()

    # Publish the event and wait for the broker acknowledgement.
    with KafkaRestProducer.from_env(
        schema_path=SCHEMA_PATH
    ) as producer:
        result = producer.publish(
            event=event,
            topic=TOPIC,
        )

    acknowledgement = result["offsets"][0]

    print("Customer event successfully published!")
    print(f"Topic: {TOPIC}")
    print(f"Event ID: {event['event_id']}")
    print(f"Customer ID: {event['entity_id']}")
    print(f"Partition: {acknowledgement['partition']}")
    print(f"Offset: {acknowledgement['offset']}")


if __name__ == "__main__":
    main()
