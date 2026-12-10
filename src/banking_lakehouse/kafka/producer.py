
"""Kafka REST Proxy producer for the Global Banking Lakehouse."""

import os
from pathlib import Path
from typing import Any
from urllib.parse import quote

import requests
from dotenv import load_dotenv
from jsonschema import Draft202012Validator, FormatChecker
from jsonschema.exceptions import ValidationError


class KafkaProducerError(Exception):
    """Base exception for Kafka producer errors."""


class EventValidationError(KafkaProducerError):
    """Raised when an event does not satisfy its JSON Schema."""


class KafkaPublishError(KafkaProducerError):
    """Raised when the REST Proxy cannot confirm message publication."""


class KafkaRestProducer:
    """Publish schema-validated JSON events through Kafka REST Proxy."""

    def __init__(
        self,
        rest_url: str,
        username: str,
        password: str,
        schema_path: str | Path,
        timeout_seconds: int = 15,
        session: requests.Session | None = None,
    ) -> None:
        if not rest_url.strip():
            raise ValueError("REST Proxy URL must not be empty.")

        if not username.strip() or not password:
            raise ValueError("Kafka REST Proxy credentials are required.")

        if timeout_seconds <= 0:
            raise ValueError("Timeout must be greater than zero.")

        self.rest_url = rest_url.rstrip("/")
        self.timeout_seconds = timeout_seconds
        self.session = session or requests.Session()

        # Configure Basic Authentication without exposing credentials.
        self.session.auth = (username, password)

        self.headers = {
            "Content-Type": "application/vnd.kafka.json.v2+json",
            "Accept": "application/vnd.kafka.v2+json",
        }

        schema_file = Path(schema_path)

        if not schema_file.is_file():
            raise FileNotFoundError(
                f"Customer event schema not found: {schema_file}"
            )

        import json

        with schema_file.open("r", encoding="utf-8") as file:
            schema = json.load(file)

        Draft202012Validator.check_schema(schema)

        self.validator = Draft202012Validator(
            schema,
            format_checker=FormatChecker(),
        )

    @classmethod
    def from_env(
        cls,
        schema_path: str | Path,
        timeout_seconds: int = 15,
        session: requests.Session | None = None,
    ) -> "KafkaRestProducer":
        """Create a producer using local environment variables."""

        load_dotenv()

        rest_url = os.getenv("AIVEN_KAFKA_REST_URL")
        username = os.getenv("AIVEN_KAFKA_REST_USERNAME")
        password = os.getenv("AIVEN_KAFKA_REST_PASSWORD")

        missing = [
            name
            for name, value in {
                "AIVEN_KAFKA_REST_URL": rest_url,
                "AIVEN_KAFKA_REST_USERNAME": username,
                "AIVEN_KAFKA_REST_PASSWORD": password,
            }.items()
            if not value
        ]

        if missing:
            raise ValueError(
                "Missing required environment variables: "
                + ", ".join(missing)
            )

        return cls(
            rest_url=rest_url,
            username=username,
            password=password,
            schema_path=schema_path,
            timeout_seconds=timeout_seconds,
            session=session,
        )

    def validate_event(self, event: dict[str, Any]) -> None:
        """Validate an event against the configured JSON Schema."""

        if not isinstance(event, dict):
            raise EventValidationError("Event must be a JSON object.")

        errors = sorted(
            self.validator.iter_errors(event),
            key=lambda error: list(error.absolute_path),
        )

        if errors:
            first_error = errors[0]
            location = ".".join(
                str(part) for part in first_error.absolute_path
            ) or "<root>"

            raise EventValidationError(
                f"Event validation failed at {location}: "
                f"{first_error.message}"
            )

    def publish(
        self,
        event: dict[str, Any],
        topic: str,
        key_field: str = "entity_id",
    ) -> dict[str, Any]:
        """Validate and publish one event, returning the broker response."""

        self.validate_event(event)

        if not topic or not topic.strip():
            raise ValueError("Kafka topic must not be empty.")

        message_key = event.get(key_field)

        if not isinstance(message_key, str) or not message_key:
            raise EventValidationError(
                f"Event must contain a non-empty string '{key_field}'."
            )

        encoded_topic = quote(topic, safe="")
        url = f"{self.rest_url}/topics/{encoded_topic}"

        payload = {
            "records": [
                {
                    "key": message_key,
                    "value": event,
                }
            ]
        }

        try:
            response = self.session.post(
                url,
                json=payload,
                headers=self.headers,
                timeout=self.timeout_seconds,
            )
            response.raise_for_status()

        except requests.RequestException as exc:
            # Do not include request headers or credentials in the error.
            status_code = (
                exc.response.status_code
                if exc.response is not None
                else None
            )

            if status_code is not None:
                raise KafkaPublishError(
                    f"Kafka REST Proxy returned HTTP {status_code}."
                ) from None

            raise KafkaPublishError(
                f"Kafka REST Proxy request failed: {type(exc).__name__}."
            ) from None

        try:
            result = response.json()
        except ValueError:
            raise KafkaPublishError(
                "Kafka REST Proxy returned a non-JSON response."
            ) from None

        if not isinstance(result, dict):
            raise KafkaPublishError(
                "Kafka REST Proxy returned an unexpected response."
            )

        offsets = result.get("offsets")

        if not isinstance(offsets, list) or len(offsets) != 1:
            raise KafkaPublishError(
                "Kafka REST Proxy response did not confirm one published record."
            )

        record_result = offsets[0]

        if not isinstance(record_result, dict):
            raise KafkaPublishError(
                "Kafka REST Proxy returned an invalid record acknowledgement."
            )

        if record_result.get("error") or record_result.get("error_code"):
            raise KafkaPublishError(
                "Kafka broker reported an error while publishing the record."
            )

        return result

    def close(self) -> None:
        """Close the underlying HTTP session."""

        self.session.close()

    def __enter__(self) -> "KafkaRestProducer":
        return self

    
    def publish_batch(self, events, topic, key_field="entity_id"):
        """Publish multiple schema-validated events in one REST request."""

        if not topic or not topic.strip():
            raise ValueError("Kafka topic must not be empty.")

        events = list(events)

        if not events:
            raise ValueError("At least one event is required.")

        # Validate every event before making any network request.
        records = []

        for event in events:
            self.validate_event(event)

            message_key = event.get(key_field)

            if not isinstance(message_key, str) or not message_key:
                raise EventValidationError(
                    f"Event must contain a non-empty string '{key_field}'."
                )

            records.append({
                "key": message_key,
                "value": event,
            })

        encoded_topic = quote(topic, safe="")
        url = f"{self.rest_url}/topics/{encoded_topic}"
        payload = {"records": records}

        try:
            response = self.session.post(
                url,
                json=payload,
                headers=self.headers,
                timeout=self.timeout_seconds,
            )
            response.raise_for_status()

        except requests.RequestException as exc:
            status_code = (
                exc.response.status_code
                if exc.response is not None
                else None
            )

            if status_code is not None:
                raise KafkaPublishError(
                    f"Kafka REST Proxy returned HTTP {status_code}."
                ) from None

            raise KafkaPublishError(
                f"Kafka REST Proxy request failed: {type(exc).__name__}."
            ) from None

        try:
            result = response.json()
        except ValueError:
            raise KafkaPublishError(
                "Kafka REST Proxy returned a non-JSON response."
            ) from None

        if not isinstance(result, dict):
            raise KafkaPublishError(
                "Kafka REST Proxy returned an unexpected response."
            )

        offsets = result.get("offsets")

        if not isinstance(offsets, list) or len(offsets) != len(events):
            raise KafkaPublishError(
                "Kafka REST Proxy did not acknowledge every record."
            )

        for acknowledgement in offsets:
            if not isinstance(acknowledgement, dict):
                raise KafkaPublishError(
                    "Kafka REST Proxy returned an invalid acknowledgement."
                )

            if (
                acknowledgement.get("error")
                or acknowledgement.get("error_code")
            ):
                raise KafkaPublishError(
                    "Kafka broker reported an error while publishing a record."
                )

            for field in ("partition", "offset"):
                value = acknowledgement.get(field)

                if (
                    not isinstance(value, int)
                    or isinstance(value, bool)
                    or value < 0
                ):
                    raise KafkaPublishError(
                        f"Kafka acknowledgement has an invalid {field}."
                    )

        return result


    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()
