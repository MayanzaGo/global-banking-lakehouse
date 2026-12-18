"""Unit tests for the Kafka REST Proxy consumer."""

from unittest.mock import MagicMock

import pytest
import requests

from banking_lakehouse.kafka.consumer import (
    KafkaConsumerError,
    KafkaConsumerProtocolError,
    KafkaConsumerRequestError,
    KafkaRestConsumer,
)


REST_URL = "https://kafka.example.com:12648"
CONSUMER_URI = (
    "https://kafka.example.com:12648/"
    "consumers/test-group/instances/test-consumer"
)


@pytest.fixture
def mock_session():
    return MagicMock(spec=requests.Session)


@pytest.fixture
def consumer(mock_session):
    return KafkaRestConsumer(
        rest_url=REST_URL,
        username="test-user",
        password="test-password",
        group_id="test-group",
        consumer_name="test-consumer",
        session=mock_session,
    )


def mock_response(json_data=None, status_code=200):
    response = MagicMock()
    response.status_code = status_code
    response.json.return_value = json_data
    response.raise_for_status.return_value = None
    return response


def test_consumer_configures_basic_auth(consumer, mock_session):
    assert mock_session.auth == ("test-user", "test-password")
    assert consumer.rest_url == REST_URL


def test_create_consumer_returns_base_uri(
    consumer,
    mock_session,
):
    mock_session.post.return_value = mock_response({
        "base_uri": CONSUMER_URI,
    })

    result = consumer.create_consumer()

    assert result == CONSUMER_URI
    assert consumer.consumer_uri == CONSUMER_URI

    args, kwargs = mock_session.post.call_args

    assert args[0] == f"{REST_URL}/consumers/test-group"
    assert kwargs["json"]["name"] == "test-consumer"
    assert kwargs["json"]["format"] == "json"
    assert kwargs["json"]["auto.offset.reset"] == "earliest"
    assert kwargs["json"]["auto.commit.enable"] == "false"


def test_create_consumer_rejects_non_https_uri(
    consumer,
    mock_session,
):
    mock_session.post.return_value = mock_response({
        "base_uri": "http://kafka.example.com:12648/consumer",
    })

    with pytest.raises(KafkaConsumerProtocolError):
        consumer.create_consumer()


def test_create_consumer_rejects_unexpected_host(
    consumer,
    mock_session,
):
    mock_session.post.return_value = mock_response({
        "base_uri": "https://unexpected.example.com/consumer",
    })

    with pytest.raises(KafkaConsumerProtocolError):
        consumer.create_consumer()


def test_consumer_cannot_be_created_twice(
    consumer,
    mock_session,
):
    mock_session.post.return_value = mock_response({
        "base_uri": CONSUMER_URI,
    })

    consumer.create_consumer()

    with pytest.raises(KafkaConsumerError):
        consumer.create_consumer()

    assert mock_session.post.call_count == 1


def test_subscribe_sends_topics(consumer, mock_session):
    consumer.consumer_uri = CONSUMER_URI
    mock_session.post.return_value = mock_response({})

    consumer.subscribe(["bank.customer.events"])

    args, kwargs = mock_session.post.call_args

    assert args[0] == f"{CONSUMER_URI}/subscription"
    assert kwargs["json"] == {
        "topics": ["bank.customer.events"],
    }


def test_assign_partitions_sends_assignments(
    consumer,
    mock_session,
):
    consumer.consumer_uri = CONSUMER_URI
    mock_session.post.return_value = mock_response({})

    consumer.assign_partitions([
        {"topic": "bank.customer.events", "partition": 0},
        {"topic": "bank.customer.events", "partition": 1},
    ])

    args, kwargs = mock_session.post.call_args

    assert args[0] == f"{CONSUMER_URI}/assignments"
    assert kwargs["json"] == {
        "partitions": [
            {"topic": "bank.customer.events", "partition": 0},
            {"topic": "bank.customer.events", "partition": 1},
        ],
    }


def test_assign_partitions_rejects_invalid_partition(
    consumer,
    mock_session,
):
    consumer.consumer_uri = CONSUMER_URI

    with pytest.raises(ValueError):
        consumer.assign_partitions([
            {"topic": "bank.customer.events", "partition": -1},
        ])

    mock_session.post.assert_not_called()


def test_poll_returns_records(consumer, mock_session):
    consumer.consumer_uri = CONSUMER_URI

    expected_records = [
        {
            "topic": "bank.customer.events",
            "partition": 0,
            "offset": 7,
            "value": {"event_id": "event-001"},
        },
    ]

    mock_session.get.return_value = mock_response(expected_records)

    records = consumer.poll(timeout_ms=1000)

    assert records == expected_records

    args, kwargs = mock_session.get.call_args

    assert args[0] == f"{CONSUMER_URI}/records"
    assert kwargs["params"] == {"timeout": 1000}


def test_poll_rejects_invalid_response(consumer, mock_session):
    consumer.consumer_uri = CONSUMER_URI
    mock_session.get.return_value = mock_response({"records": []})

    with pytest.raises(KafkaConsumerProtocolError):
        consumer.poll()


def test_commit_offsets_sends_last_consumed_offsets(
    consumer,
    mock_session,
):
    consumer.consumer_uri = CONSUMER_URI
    mock_session.post.return_value = mock_response({})

    offsets = [
        {
            "topic": "bank.customer.events",
            "partition": 0,
            "offset": 6,
        },
        {
            "topic": "bank.customer.events",
            "partition": 1,
            "offset": 1,
        },
    ]

    consumer.commit_offsets(offsets)

    args, kwargs = mock_session.post.call_args

    assert args[0] == f"{CONSUMER_URI}/offsets"
    assert kwargs["json"] == {"offsets": offsets}


def test_commit_offsets_rejects_duplicate_partitions(
    consumer,
    mock_session,
):
    consumer.consumer_uri = CONSUMER_URI

    with pytest.raises(ValueError):
        consumer.commit_offsets([
            {
                "topic": "bank.customer.events",
                "partition": 0,
                "offset": 5,
            },
            {
                "topic": "bank.customer.events",
                "partition": 0,
                "offset": 6,
            },
        ])

    mock_session.post.assert_not_called()


def test_commit_offsets_rejects_boolean_offset(
    consumer,
    mock_session,
):
    consumer.consumer_uri = CONSUMER_URI

    with pytest.raises(ValueError):
        consumer.commit_offsets([
            {
                "topic": "bank.customer.events",
                "partition": 0,
                "offset": True,
            },
        ])

    mock_session.post.assert_not_called()


def test_http_error_raises_safe_consumer_error(
    consumer,
    mock_session,
):
    response = MagicMock()
    response.status_code = 401

    mock_session.post.side_effect = requests.HTTPError(
        response=response,
    )

    with pytest.raises(
        KafkaConsumerRequestError,
        match="HTTP 401",
    ):
        consumer.create_consumer()


def test_poll_requires_consumer_instance(consumer):
    with pytest.raises(KafkaConsumerError):
        consumer.poll()


def test_delete_consumer_clears_instance(
    consumer,
    mock_session,
):
    consumer.consumer_uri = CONSUMER_URI
    mock_session.delete.return_value = mock_response(
        status_code=204,
    )

    consumer.delete_consumer()

    mock_session.delete.assert_called_once()
    assert consumer.consumer_uri is None


def test_context_manager_deletes_and_closes_session(
    consumer,
    mock_session,
):
    mock_session.post.return_value = mock_response({
        "base_uri": CONSUMER_URI,
    })
    mock_session.delete.return_value = mock_response(
        status_code=204,
    )

    with consumer as active_consumer:
        active_consumer.create_consumer()

    mock_session.delete.assert_called_once_with(
        CONSUMER_URI,
        timeout=15,
        headers=consumer.headers,
    )
    mock_session.close.assert_called_once()



def test_http_timeout_raises_safe_consumer_error(
    consumer,
    mock_session,
):
    mock_session.post.side_effect = requests.Timeout()

    with pytest.raises(
        KafkaConsumerRequestError,
        match="Timeout",
    ):
        consumer.create_consumer()

def test_poll_rejects_malformed_json(
    consumer,
    mock_session,
):
    consumer.consumer_uri = CONSUMER_URI

    response = MagicMock()
    response.json.side_effect = ValueError("Invalid JSON")

    mock_session.get.return_value = response

    with pytest.raises(
        KafkaConsumerProtocolError,
        match="invalid JSON",
    ):
        consumer.poll()

def test_context_manager_cleans_up_after_exception(
    consumer,
    mock_session,
):
    mock_session.post.return_value = mock_response({
        "base_uri": CONSUMER_URI,
    })
    mock_session.delete.return_value = mock_response(
        status_code=204,
    )

    with pytest.raises(RuntimeError, match="Processing failed"):
        with consumer as active_consumer:
            active_consumer.create_consumer()
            raise RuntimeError("Processing failed")

    mock_session.delete.assert_called_once()
    mock_session.close.assert_called_once()
    assert consumer.consumer_uri is None


def test_subscribe_rejects_string_instead_of_topic_list(
    consumer,
):
    consumer.consumer_uri = CONSUMER_URI

    with pytest.raises(ValueError):
        consumer.subscribe("bank.customer.events")

def test_subscribe_rejects_blank_topic_name(consumer):
    consumer.consumer_uri = CONSUMER_URI

    with pytest.raises(ValueError):
        consumer.subscribe(["bank.customer.events", ""])

def test_subscribe_rejects_duplicate_topics(consumer):
    consumer.consumer_uri = CONSUMER_URI

    with pytest.raises(ValueError):
        consumer.subscribe(
            ["bank.customer.events", "bank.customer.events"]
        )

def test_subscribe_rejects_whitespace_topic_name(consumer):
    consumer.consumer_uri = CONSUMER_URI

    with pytest.raises(ValueError):
        consumer.subscribe(["bank.customer.events", "   "])

def test_subscribe_rejects_non_string_topic(consumer):
    consumer.consumer_uri = CONSUMER_URI

    with pytest.raises(ValueError):
        consumer.subscribe(["bank.customer.events", None])

def test_subscribe_rejects_tuple_instead_of_list(consumer):
    consumer.consumer_uri = CONSUMER_URI

    with pytest.raises(ValueError):
        consumer.subscribe(("bank.customer.events",))


def test_assign_partitions_rejects_tuple_instead_of_list(consumer):
    consumer.consumer_uri = CONSUMER_URI

    with pytest.raises(ValueError):
        consumer.assign_partitions(
            ({"topic": "bank.customer.events", "partition": 0},)
        )

def test_assign_partitions_rejects_empty_list(consumer):
    consumer.consumer_uri = CONSUMER_URI

    with pytest.raises(ValueError):
        consumer.assign_partitions([])

def test_assign_partitions_rejects_non_dictionary_assignment(consumer):
    consumer.consumer_uri = CONSUMER_URI

    with pytest.raises(ValueError):
        consumer.assign_partitions(
            ["bank.customer.events"]
        )

def test_assign_partitions_rejects_missing_topic(consumer):
    consumer.consumer_uri = CONSUMER_URI

    with pytest.raises(ValueError):
        consumer.assign_partitions(
            [{"partition": 0}]
        )
def test_assign_partitions_rejects_whitespace_topic(consumer):
    consumer.consumer_uri = CONSUMER_URI

    with pytest.raises(ValueError):
        consumer.assign_partitions(
            [{"topic": "   ", "partition": 0}]
        )
def test_assign_partitions_rejects_negative_partition(consumer):
    consumer.consumer_uri = CONSUMER_URI

    with pytest.raises(ValueError):
        consumer.assign_partitions(
            [{"topic": "bank.customer.events", "partition": -1}]
        )

def test_assign_partitions_rejects_boolean_partition(consumer):
    consumer.consumer_uri = CONSUMER_URI

    with pytest.raises(ValueError):
        consumer.assign_partitions(
            [{"topic": "bank.customer.events", "partition": True}]
        )

def test_assign_partitions_rejects_string_partition(consumer):
    consumer.consumer_uri = CONSUMER_URI

    with pytest.raises(ValueError):
        consumer.assign_partitions(
            [{"topic": "bank.customer.events", "partition": "1"}]
        )

def test_assign_partitions_rejects_duplicate_assignments(consumer):
    consumer.consumer_uri = CONSUMER_URI

    with pytest.raises(ValueError):
        consumer.assign_partitions(
            [
                {"topic": "bank.customer.events", "partition": 0},
                {"topic": "bank.customer.events", "partition": 0},
            ]
        )

def test_poll_rejects_negative_timeout(consumer):
    consumer.consumer_uri = CONSUMER_URI

    with pytest.raises(ValueError):
        consumer.poll(timeout_ms=-1)

def test_poll_rejects_boolean_timeout(consumer):
    consumer.consumer_uri = CONSUMER_URI

    with pytest.raises(ValueError):
        consumer.poll(timeout_ms=True)


def test_poll_rejects_string_timeout(consumer):
    consumer.consumer_uri = CONSUMER_URI

    with pytest.raises(ValueError):
        consumer.poll(timeout_ms="1000")

def test_poll_rejects_float_timeout(consumer):
    consumer.consumer_uri = CONSUMER_URI

    with pytest.raises(ValueError):
        consumer.poll(timeout_ms=1000.5)

def test_poll_rejects_non_dictionary_record(consumer, mock_session):
    consumer.consumer_uri = CONSUMER_URI

    response = mock_session.get.return_value
    response.json.return_value = [
        {"topic": "bank.customer.events", "offset": 1},
        "invalid-record",
    ]

    with pytest.raises(KafkaConsumerProtocolError):
        consumer.poll()