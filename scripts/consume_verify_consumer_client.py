"""Live integration test for the reusable Kafka REST consumer."""

import uuid

from banking_lakehouse.kafka.consumer import KafkaRestConsumer


TOPIC = "bank.customer.events"


def main():
    group_id = f"consumer-client-test-{uuid.uuid4().hex[:8]}"
    consumer_name = f"consumer-client-{uuid.uuid4().hex[:8]}"

    total_records = 0
    unique_event_ids = set()

    with KafkaRestConsumer.from_env(
        group_id=group_id,
        consumer_name=consumer_name,
        auto_offset_reset="earliest",
    ) as consumer:

        consumer.create_consumer()
        print("SUCCESS: Consumer instance created.")


        consumer.assign_partitions(
            [
                {"topic": TOPIC, "partition": 0},
                {"topic": TOPIC, "partition": 1},
            ]
        )
        print(f"SUCCESS: Assigned partitions for {TOPIC}.")

        for attempt in range(10):
            records = consumer.poll(timeout_ms=1000)

            print(
                f"Poll {attempt + 1}: "
                f"{len(records)} record(s) retrieved."
            )        

            for record in records:
                total_records += 1

                event = record.get("value") or {}
                event_id = event.get("event_id")

                if event_id:
                    unique_event_ids.add(event_id)

                    print(
                        f"Event: {event_id} | "
                        f"Partition: {record.get('partition')} | "
                        f"Offset: {record.get('offset')}"
                    )

            if total_records:
                break

        if total_records == 0:
            raise RuntimeError(
                "No customer events were retrieved during the polling window."
            )

        print("\nSUCCESS: Live Kafka consumer verification passed.")
        print(f"Records retrieved: {total_records}")
        print(f"Unique event IDs: {len(unique_event_ids)}")

    print("SUCCESS: Consumer cleanup completed.")


if __name__ == "__main__":
    main()