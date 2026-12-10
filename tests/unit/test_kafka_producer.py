
"""Unit tests for the Kafka REST Proxy producer."""

from pathlib import Path
from unittest.mock import MagicMock

import pytest
import requests

from banking_lakehouse.generators.customer_generator import (
    CustomerEventGenerator,
)
from banking_lakehouse.kafka.producer import (
    EventValidationError,
    KafkaPublishError,
    KafkaRestProducer,
)


PROJECT_ROOT = Path(__file__).resolve().parents[2]
SCHEMA_PATH = (
    PROJECT_ROOT
    / "contracts"
    / "customer"
    / "customer_event_v1.schema.json"
)


@pytest.fixture
def event():
    generator = CustomerEventGenerator()
    return generator.generate_created_event()



@pytest.fixture
def customer_events():
    generator = CustomerEventGenerator()
    return [
        generator.generate_created_event()
        for _ in range(3)
    ]



@pytest.fixture
def mock_session():
    session = MagicMock(spec=requests.Session)

    response = MagicMock()
    response.json.return_value = {
        "offsets": [
            {
                "partition": 0,
                "offset": 12,
                "error_code": None,
                "error": None,
            }
        ]
    }

    session.post.return_value = response
    return session


@pytest.fixture
def producer(mock_session):
    return KafkaRestProducer(
        rest_url="https://example.aivencloud.com:12648",
        username="test-user",
        password="test-password",
        schema_path=SCHEMA_PATH,
        timeout_seconds=15,
        session=mock_session,
    )


def test_producer_configures_basic_auth(producer, mock_session):
    assert mock_session.auth == ("test-user", "test-password")


def test_producer_publishes_valid_customer_event(
    producer, mock_session, event
):
    result = producer.publish(
        event=event,
        topic="bank.customer.events",
    )

    assert result["offsets"][0]["offset"] == 12

    mock_session.post.assert_called_once()

    call_args = mock_session.post.call_args

    assert call_args.args[0] == (
        "https://example.aivencloud.com:12648/"
        "topics/bank.customer.events"
    )

    assert call_args.kwargs["json"]["records"][0]["key"] == (
        event["entity_id"]
    )

    assert call_args.kwargs["json"]["records"][0]["value"] == event

    assert (
        call_args.kwargs["headers"]["Content-Type"]
        == "application/vnd.kafka.json.v2+json"
    )

    assert call_args.kwargs["timeout"] == 15


def test_invalid_event_is_not_published(
    producer, mock_session, event
):
    invalid_event = event.copy()
    invalid_event["payload"] = event["payload"].copy()
    invalid_event["payload"]["risk_rating"] = "INVALID_RATING"

    with pytest.raises(EventValidationError):
        producer.publish(
            event=invalid_event,
            topic="bank.customer.events",
        )

    mock_session.post.assert_not_called()


def test_missing_message_key_is_rejected(
    producer, mock_session, event
):
    with pytest.raises(EventValidationError):
        producer.publish(
            event=event,
            topic="bank.customer.events",
            key_field="missing_field",
        )

    mock_session.post.assert_not_called()


def test_timeout_raises_safe_publish_error(
    producer, mock_session, event
):
    mock_session.post.side_effect = requests.Timeout()

    with pytest.raises(KafkaPublishError) as exc_info:
        producer.publish(
            event=event,
            topic="bank.customer.events",
        )

    assert "Timeout" in str(exc_info.value)
    assert "test-password" not in str(exc_info.value)


def test_broker_error_is_not_reported_as_success(
    producer, mock_session, event
):
    response = mock_session.post.return_value
    response.json.return_value = {
        "offsets": [
            {
                "partition": 0,
                "offset": -1,
                "error_code": 2,
                "error": "Invalid request",
            }
        ]
    }

    with pytest.raises(KafkaPublishError):
        producer.publish(
            event=event,
            topic="bank.customer.events",
        )


def test_unexpected_response_is_rejected(
    producer, mock_session, event
):
    response = mock_session.post.return_value
    response.json.return_value = {"unexpected": "response"}

    with pytest.raises(KafkaPublishError):
        producer.publish(
            event=event,
            topic="bank.customer.events",
        )




def test_publish_batch_sends_three_events(
    producer, mock_session, customer_events
):
    """Three valid events are published in one HTTP request."""

    mock_session.post.return_value.json.return_value = {
        "offsets": [
            {"partition": 0, "offset": 10, "error_code": None, "error": None},
            {"partition": 1, "offset": 11, "error_code": None, "error": None},
            {"partition": 0, "offset": 12, "error_code": None, "error": None},
        ]
    }

    result = producer.publish_batch(
        events=customer_events,
        topic="bank.customer.events",
    )

    assert len(result["offsets"]) == 3
    mock_session.post.assert_called_once()

    records = mock_session.post.call_args.kwargs["json"]["records"]

    assert len(records) == 3

    for record, customer_event in zip(records, customer_events):
        assert record["key"] == customer_event["entity_id"]
        assert record["value"] == customer_event


def test_publish_batch_rejects_invalid_event(
    producer, mock_session, customer_events
):
    """An invalid event prevents the entire batch from being sent."""

    invalid_event = customer_events[1].copy()
    invalid_event["event_type"] = "INVALID_EVENT"

    events = [
        customer_events[0],
        invalid_event,
        customer_events[2],
    ]

    with pytest.raises(EventValidationError):
        producer.publish_batch(events, "bank.customer.events")

    mock_session.post.assert_not_called()


def test_publish_batch_rejects_missing_message_key(
    producer, mock_session, customer_events
):
    """Every event must contain a valid message key."""

    with pytest.raises(EventValidationError):
        producer.publish_batch(
            customer_events,
            "bank.customer.events",
            key_field="missing_field",
        )

    mock_session.post.assert_not_called()


def test_publish_batch_rejects_empty_batch(
    producer, mock_session
):
    """An empty batch must not generate an HTTP request."""

    with pytest.raises(ValueError, match="At least one event"):
        producer.publish_batch([], "bank.customer.events")

    mock_session.post.assert_not_called()


def test_publish_batch_rejects_incomplete_acknowledgement(
    producer, mock_session, customer_events
):
    """The REST Proxy must acknowledge every submitted record."""

    mock_session.post.return_value.json.return_value = {
        "offsets": [
            {
                "partition": 0,
                "offset": 10,
                "error_code": None,
                "error": None,
            }
        ]
    }

    with pytest.raises(
        KafkaPublishError,
        match="acknowledge every record",
    ):
        producer.publish_batch(
            customer_events,
            "bank.customer.events",
        )


def test_publish_batch_rejects_broker_error(
    producer, mock_session, customer_events
):
    """A broker error in any record must not be reported as success."""

    mock_session.post.return_value.json.return_value = {
        "offsets": [
            {"partition": 0, "offset": 10, "error_code": None, "error": None},
            {
                "partition": 1,
                "offset": -1,
                "error_code": 2,
                "error": "Broker error",
            },
            {"partition": 0, "offset": 12, "error_code": None, "error": None},
        ]
    }

    with pytest.raises(
        KafkaPublishError,
        match="broker reported an error",
    ):
        producer.publish_batch(
            customer_events,
            "bank.customer.events",
        )
