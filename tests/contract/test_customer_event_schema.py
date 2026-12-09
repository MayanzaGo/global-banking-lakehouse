import json
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker


ROOT = Path(__file__).resolve().parents[2]

SCHEMA_PATH = (
    ROOT
    / "contracts"
    / "customer"
    / "customer_event_v1.schema.json"
)


def load_schema():
    with SCHEMA_PATH.open(encoding="utf-8") as file:
        return json.load(file)


def test_customer_schema_is_valid():
    schema = load_schema()
    Draft202012Validator.check_schema(schema)


def test_customer_schema_format_validation():
    schema = load_schema()

    validator = Draft202012Validator(
        schema,
        format_checker=FormatChecker()
    )

    valid_event = {
        "event_id": "8d51e9e1-23e7-4f22-9d19-4e84b1e6a100",
        "event_type": "CUSTOMER_CREATED",
        "event_version": "1.0",
        "source_system": "CUSTOMER_MASTER",
        "event_time": "2026-12-08T14:30:00Z",
        "entity_type": "CUSTOMER",
        "entity_id": "CUST-000001",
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

    assert validator.is_valid(valid_event)

    invalid_event = dict(valid_event)
    invalid_event["event_id"] = "not-a-uuid"

    assert not validator.is_valid(invalid_event)