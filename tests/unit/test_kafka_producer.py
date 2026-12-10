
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
