import json
import random

from datetime import datetime, timezone,  timedelta
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker

from banking_lakehouse.generators.customer_generator import (
    CustomerEventGenerator,
)


# Load the actual customer event schema from the repository.
PROJECT_ROOT = Path(__file__).resolve().parents[2]

SCHEMA_PATH = (
    PROJECT_ROOT
    / "contracts"
    / "customer"
    / "customer_event_v1.schema.json"
)

with SCHEMA_PATH.open(encoding="utf-8") as schema_file:
    CUSTOMER_SCHEMA = json.load(schema_file)


VALIDATOR = Draft202012Validator(
    CUSTOMER_SCHEMA,
    format_checker=FormatChecker(),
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

def assert_event_matches_schema(event):
    errors = list(VALIDATOR.iter_errors(event))

    assert errors == [], [
        error.message for error in errors
    ]


def test_generated_customer_created_event_matches_schema():
    generator = create_generator()

    event = generator.generate_created_event()

    errors = list(VALIDATOR.iter_errors(event))

    assert errors == [], [
        error.message for error in errors
    ]




def test_generated_customer_updated_event_matches_schema():
    generator = create_generator()

    # First create the customer so the generator knows its state.
    created_event = generator.generate_created_event()

    # Then generate an update using the customer's existing ID.
    event = generator.generate_updated_event(
        customer_id=created_event["entity_id"],
        updated_fields={
            "customer_status": "SUSPENDED",
            "risk_rating": "HIGH",
        },
        event_time=FIXED_TIME + timedelta(minutes=5),
    )

    assert_event_matches_schema(event)