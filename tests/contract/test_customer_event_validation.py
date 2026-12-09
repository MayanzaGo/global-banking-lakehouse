
import copy
import json
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator, FormatChecker


# ---------------------------------------------------------
# 1. Load the customer event JSON Schema
# ---------------------------------------------------------

ROOT = Path(__file__).resolve().parents[2]

SCHEMA_PATH = (
    ROOT
    / "contracts"
    / "customer"
    / "customer_event_v1.schema.json"
)

with SCHEMA_PATH.open(encoding="utf-8") as file:
    CUSTOMER_SCHEMA = json.load(file)


VALIDATOR = Draft202012Validator(
    CUSTOMER_SCHEMA,
    format_checker=FormatChecker()
)


# ---------------------------------------------------------
# 2. Define a valid customer event
# ---------------------------------------------------------

VALID_CUSTOMER_EVENT = {
    "event_id": "8d51e9e1-23e7-4f22-9d19-4e84b1e6a100",
    "event_type": "CUSTOMER_CREATED",
    "event_version": "1.0",
    "source_system": "CUSTOMER_MASTER",
    "event_time": "2026-12-08T14:30:00Z",
    "entity_type": "CUSTOMER",
    "entity_id": "CUST-000001",
    "correlation_id": "CORR-000001",
    "payload": {
        "customer_type": "INDIVIDUAL",
        "customer_status": "ACTIVE",
        "country_code": "US",
        "customer_segment": "PREMIUM",
        "risk_rating": "LOW",
        "preferred_language": "en",
        "created_at": "2026-12-08T14:30:00Z",
        "updated_at": "2026-12-08T14:30:00Z"
    }
}


# ---------------------------------------------------------
# 3. Positive tests: valid events must be accepted
# ---------------------------------------------------------

def test_valid_customer_created_event():
    errors = list(VALIDATOR.iter_errors(VALID_CUSTOMER_EVENT))

    assert errors == []


def test_valid_customer_updated_event():
    event = copy.deepcopy(VALID_CUSTOMER_EVENT)

    event["event_type"] = "CUSTOMER_UPDATED"
    event["event_time"] = "2026-12-08T15:00:00Z"
    event["payload"]["customer_status"] = "SUSPENDED"
    event["payload"]["updated_at"] = "2026-12-08T15:00:00Z"

    errors = list(VALIDATOR.iter_errors(event))

    assert errors == []


# ---------------------------------------------------------
# 4. Negative tests: invalid events must be rejected
# ---------------------------------------------------------

def test_invalid_event_uuid_is_rejected():
    event = copy.deepcopy(VALID_CUSTOMER_EVENT)

    event["event_id"] = "not-a-valid-uuid"

    errors = list(VALIDATOR.iter_errors(event))

    assert errors


def test_unsupported_customer_status_is_rejected():
    event = copy.deepcopy(VALID_CUSTOMER_EVENT)

    event["payload"]["customer_status"] = "BLOCKED"

    errors = list(VALIDATOR.iter_errors(event))

    assert errors


def test_invalid_country_code_is_rejected():
    event = copy.deepcopy(VALID_CUSTOMER_EVENT)

    event["payload"]["country_code"] = "USA"

    errors = list(VALIDATOR.iter_errors(event))

    assert errors


def test_missing_required_field_is_rejected():
    event = copy.deepcopy(VALID_CUSTOMER_EVENT)

    del event["payload"]["risk_rating"]

    errors = list(VALIDATOR.iter_errors(event))

    assert errors


def test_unexpected_payload_field_is_rejected():
    event = copy.deepcopy(VALID_CUSTOMER_EVENT)

    event["payload"]["customer_email"] = "customer@example.com"

    errors = list(VALIDATOR.iter_errors(event))

    assert errors


def test_invalid_timestamp_is_rejected():
    event = copy.deepcopy(VALID_CUSTOMER_EVENT)

    event["event_time"] = "not-a-timestamp"

    errors = list(VALIDATOR.iter_errors(event))

    assert errors
