import random
import pytest

from datetime import datetime, timezone, timedelta

from banking_lakehouse.generators.customer_generator import (
    CustomerEventGenerator,
)


FIXED_TIME = datetime(
    2026, 12, 9, 12, 0, 0,
    tzinfo=timezone.utc,
)


def create_generator():
    return CustomerEventGenerator(
        rng=random.Random(42),
        clock=lambda: FIXED_TIME,
    )


def test_generate_customer_created_event():
    generator = create_generator()

    event = generator.generate_created_event()

    assert event["event_type"] == "CUSTOMER_CREATED"
    assert event["event_version"] == "1.0"
    assert event["entity_type"] == "CUSTOMER"
    assert event["entity_id"] == "CUST-000001"

    assert event["payload"]["created_at"] == event["event_time"]
    assert event["payload"]["updated_at"] == event["event_time"]

    assert event["payload"]["customer_status"] in [
        "PENDING",
        "ACTIVE",
    ]


def test_generate_customer_updated_event():
    generator = create_generator()

    created_event = generator.generate_created_event()

    customer_id = created_event["entity_id"]
    original_payload = created_event["payload"].copy()

    update_time = FIXED_TIME + timedelta(minutes=5)

    event = generator.generate_updated_event(
        customer_id=customer_id,
        updated_fields={
            "customer_status": "SUSPENDED",
        },
        event_time=update_time,
    )

    assert event["event_type"] == "CUSTOMER_UPDATED"
    assert event["entity_id"] == customer_id

    assert event["payload"]["customer_status"] == "SUSPENDED"

    # Unchanged attributes must be preserved.
    assert (
        event["payload"]["customer_type"]
        == original_payload["customer_type"]
    )
    assert (
        event["payload"]["customer_segment"]
        == original_payload["customer_segment"]
    )
    assert (
        event["payload"]["country_code"]
        == original_payload["country_code"]
    )
    assert (
        event["payload"]["risk_rating"]
        == original_payload["risk_rating"]
    )

    # Creation timestamp must never change.
    assert (
        event["payload"]["created_at"]
        == original_payload["created_at"]
    )

    assert event["payload"]["updated_at"] == event["event_time"]


def test_customer_ids_increment():
    generator = create_generator()

    event_1 = generator.generate_created_event()
    event_2 = generator.generate_created_event()

    assert event_1["entity_id"] == "CUST-000001"
    assert event_2["entity_id"] == "CUST-000002"


def test_update_cannot_precede_previous_update_time():
    generator = create_generator()

    created_event = generator.generate_created_event()

    with pytest.raises(ValueError, match="later than"):
        generator.generate_updated_event(
            customer_id=created_event["entity_id"],
            updated_fields={
                "customer_status": "SUSPENDED",
            },
            event_time=FIXED_TIME - timedelta(minutes=5),
        )


def test_unknown_customer_cannot_be_updated():
    generator = create_generator()

    with pytest.raises(ValueError, match="not known"):
        generator.generate_updated_event(
            customer_id="CUST-000001",
            updated_fields={
                "customer_status": "SUSPENDED",
            },
        )


def test_immutable_customer_type_cannot_be_updated():
    generator = create_generator()

    created_event = generator.generate_created_event()

    with pytest.raises(ValueError, match="immutable"):
        generator.generate_updated_event(
            customer_id=created_event["entity_id"],
            updated_fields={
                "customer_type": "CORPORATE",
            },
            event_time=FIXED_TIME + timedelta(minutes=5),
        )


def test_sequential_updates_preserve_previous_changes():
    generator = create_generator()

    created_event = generator.generate_created_event()
    customer_id = created_event["entity_id"]

    first_update = generator.generate_updated_event(
        customer_id=customer_id,
        updated_fields={
            "customer_status": "SUSPENDED",
        },
        event_time=FIXED_TIME + timedelta(minutes=5),
    )

    second_update = generator.generate_updated_event(
        customer_id=customer_id,
        updated_fields={
            "risk_rating": "HIGH",
        },
        event_time=FIXED_TIME + timedelta(minutes=10),
    )

    # The second event must preserve the first update.
    assert second_update["payload"]["customer_status"] == "SUSPENDED"
    assert second_update["payload"]["risk_rating"] == "HIGH"

    assert (
        second_update["payload"]["created_at"]
        == created_event["payload"]["created_at"]
    )

    assert (
        second_update["payload"]["updated_at"]
        == second_update["event_time"]
    )