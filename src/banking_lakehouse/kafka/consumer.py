
"""Reusable Kafka REST Proxy consumer for the Global Banking Lakehouse."""

import os
from typing import Any
from urllib.parse import quote, urlparse

import requests
from dotenv import load_dotenv


class KafkaConsumerError(Exception):
    """Base exception for Kafka consumer errors."""


class KafkaConsumerRequestError(KafkaConsumerError):
    """Raised when a REST Proxy request fails."""


class KafkaConsumerProtocolError(KafkaConsumerError):
    """Raised when the REST Proxy returns an unexpected response."""


class KafkaRestConsumer:
    """Manage a Kafka REST Proxy consumer instance."""

    def __init__(
        self,
        rest_url: str,
        username: str,
        password: str,
        group_id: str,
        consumer_name: str,
        auto_offset_reset: str = "earliest",
        timeout_seconds: int = 15,
        session: requests.Session | None = None,
    ) -> None:
        if not rest_url or not rest_url.strip():
            raise ValueError("REST Proxy URL must not be empty.")

        if not username or not username.strip() or not password:
            raise ValueError("Kafka REST Proxy credentials are required.")

        if not group_id or not group_id.strip():
            raise ValueError("Consumer group ID must not be empty.")

        if not consumer_name or not consumer_name.strip():
            raise ValueError("Consumer name must not be empty.")

        if auto_offset_reset not in {"earliest", "latest", "none"}:
            raise ValueError(
                "auto_offset_reset must be earliest, latest, or none."
            )

        if timeout_seconds <= 0:
            raise ValueError("Timeout must be greater than zero.")

        self.rest_url = rest_url.rstrip("/")
        self.group_id = group_id
        self.consumer_name = consumer_name
        self.auto_offset_reset = auto_offset_reset
        self.timeout_seconds = timeout_seconds

        self.session = session if session is not None else requests.Session()
        self.session.auth = (username, password)

        self.headers = {
            "Content-Type": "application/vnd.kafka.v2+json",
            "Accept": "application/vnd.kafka.v2+json",
        }

        self.consumer_uri: str | None = None

    @classmethod
    def from_env(
        cls,
        group_id: str,
        consumer_name: str,
        auto_offset_reset: str = "earliest",
        timeout_seconds: int = 15,
        session: requests.Session | None = None,
    ) -> "KafkaRestConsumer":
        """Create a consumer using local environment variables."""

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
            group_id=group_id,
            consumer_name=consumer_name,
            auto_offset_reset=auto_offset_reset,
            timeout_seconds=timeout_seconds,
            session=session,
        )

    def _request(
        self,
        method: str,
        url: str,
        **kwargs: Any,
    ) -> requests.Response:
        """Execute an authenticated REST request with safe error handling."""

        request_method = getattr(self.session, method.lower(), None)

        if request_method is None:
            raise ValueError(f"Unsupported HTTP method: {method}")

        kwargs.setdefault("timeout", self.timeout_seconds)

        try:
            response = request_method(url, **kwargs)
            response.raise_for_status()
            return response

        except requests.RequestException as exc:
            status_code = (
                exc.response.status_code
                if exc.response is not None
                else None
            )

            if status_code is not None:
                raise KafkaConsumerRequestError(
                    f"Kafka REST Proxy request failed "
                    f"with HTTP {status_code}."
                ) from None

            raise KafkaConsumerRequestError(
                f"Kafka REST Proxy request failed: {type(exc).__name__}."
            ) from None

    @staticmethod
    def _read_json(response: requests.Response) -> Any:
        """Decode a JSON response or raise a protocol error."""

        try:
            return response.json()
        except (ValueError, requests.exceptions.JSONDecodeError):
            raise KafkaConsumerProtocolError(
                "Kafka REST Proxy returned an invalid JSON response."
            ) from None

    def _require_consumer(self) -> str:
        """Return the consumer URI or raise if no instance exists."""

        if not self.consumer_uri:
            raise KafkaConsumerProtocolError(
                "Consumer instance has not been created."
            )

        return self.consumer_uri

    def _validate_consumer_base_uri(self, base_uri: str) -> str:
        """Validate the broker-specific URI returned by Aiven."""

        try:
            parsed_uri = urlparse(base_uri)
            rest_parsed = urlparse(self.rest_url)

            configured_host = rest_parsed.hostname
            returned_host = parsed_uri.hostname

            # Aiven can return a broker-specific hostname.
            # Both hosts must belong to the same Aiven service domain.
            service_domain = (
                configured_host.split(".", 1)[1]
                if configured_host and "." in configured_host
                else None
            )

            valid_hostname = (
                returned_host is not None
                and service_domain is not None
                and (
                    returned_host == service_domain
                    or returned_host.endswith("." + service_domain)
                )
            )

            valid_uri = (
                parsed_uri.scheme == "https"
                and valid_hostname
                and parsed_uri.port == rest_parsed.port
                and parsed_uri.username is None
                and parsed_uri.password is None
                and not parsed_uri.query
                and not parsed_uri.fragment
            )

        except ValueError:
            valid_uri = False

        if not valid_uri:
            raise KafkaConsumerProtocolError(
                "Consumer base URI must use HTTPS and the configured "
                "Aiven service domain and REST port."
            )

        return base_uri.rstrip("/")

    def create_consumer(self) -> str:
        """Create a consumer instance in the configured consumer group."""

        if self.consumer_uri:
            raise KafkaConsumerProtocolError(
                "A consumer instance already exists."
            )

        group_path = quote(self.group_id, safe="")
        url = f"{self.rest_url}/consumers/{group_path}"

        payload = {
            "name": self.consumer_name,
            "format": "json",
            "auto.offset.reset": self.auto_offset_reset,
            "auto.commit.enable": "false",
        }

        response = self._request(
            "post",
            url,
            json=payload,
            headers=self.headers,
        )

        result = self._read_json(response)

        if not isinstance(result, dict):
            raise KafkaConsumerProtocolError(
                "Consumer creation response must be a JSON object."
            )

        base_uri = result.get("base_uri")

        if not isinstance(base_uri, str) or not base_uri.strip():
            raise KafkaConsumerProtocolError(
                "Consumer creation response did not contain a valid base_uri."
            )

        self.consumer_uri = self._validate_consumer_base_uri(base_uri)

        return self.consumer_uri

    def subscribe(self, topics: list[str]) -> None:
        """Subscribe the consumer to one or more Kafka topics."""

        self._require_consumer()
        
        if not isinstance(topics, list):
            raise ValueError("topics must be a list of topic names")       

        if not topics or any(
            not isinstance(topic, str) or not topic.strip()
            for topic in topics
        ):
            raise ValueError("At least one valid topic is required.")

        if len(set(topics)) != len(topics):
            raise ValueError("Duplicate topic names are not allowed.")

        self._request(
            "post",
            f"{self.consumer_uri}/subscription",
            json={"topics": topics},
            headers=self.headers,
        )

    def assign_partitions(
        self,
        partitions: list[dict[str, Any]],
    ) -> None:
        """Manually assign specific topic partitions to the consumer."""

        self._require_consumer()
        
        if not isinstance(partitions, list):
            raise ValueError("partitions must be a list of assignments")

        if not partitions:
            raise ValueError("At least one partition assignment is required.")

        seen: set[tuple[str, int]] = set()

        for assignment in partitions:
            if not isinstance(assignment, dict):
                raise ValueError("Each partition assignment must be a dictionary.")

            topic = assignment.get("topic")
            partition = assignment.get("partition")

            if not isinstance(topic, str) or not topic.strip():
                raise ValueError("Partition assignment requires a valid topic.")

            if (
                not isinstance(partition, int)
                or isinstance(partition, bool)
                or partition < 0
            ):
                raise ValueError(
                    "Partition number must be a non-negative integer."
                )

            key = (topic, partition)

            if key in seen:
                raise ValueError("Duplicate partition assignments are not allowed.")

            seen.add(key)

        self._request(
            "post",
            f"{self.consumer_uri}/assignments",
            json={"partitions": partitions},
            headers=self.headers,
        )

    def poll(self, timeout_ms: int = 1000) -> list[dict[str, Any]]:
        """Retrieve available records from the consumer instance."""

        self._require_consumer()

        if (
            not isinstance(timeout_ms, int)
            or isinstance(timeout_ms, bool)
            or timeout_ms < 0
        ):
            raise ValueError("timeout_ms must be a non-negative integer.")

        response = self._request(
            "get",
            f"{self.consumer_uri}/records",
            params={"timeout": timeout_ms},
            headers={
                "Accept": "application/vnd.kafka.json.v2+json",
            },
        )

        
        records = self._read_json(response)

        if not isinstance(records, list):
            raise KafkaConsumerProtocolError(
                "Consumer records response must be a JSON array."
            )

        if any(not isinstance(record, dict) for record in records):
            raise KafkaConsumerProtocolError(
                "Consumer records response contains an invalid record."
            )

        return records




    def get_committed_offsets(
        self,
        partitions: list[dict[str, Any]]
    ) -> dict[tuple[str, int], int]:
        """
        Retrieve committed Kafka offsets for the requested partitions.

        Returned offsets represent the next offsets to consume.
        """

        self._require_consumer()

        if not isinstance(partitions, list) or not partitions:
            raise ValueError("At least one partition is required.")

        seen = set()

        for item in partitions:
            if not isinstance(item, dict):
                raise ValueError("Each partition must be a dictionary.")

            topic = item.get("topic")
            partition = item.get("partition")

            if not isinstance(topic, str) or not topic.strip():
                raise ValueError("Partition requires a valid topic.")

            if (
                not isinstance(partition, int)
                or isinstance(partition, bool)
                or partition < 0
            ):
                raise ValueError("Partition must be a non-negative integer.")

            key = (topic, partition)

            if key in seen:
                raise ValueError("Duplicate partitions are not allowed.")

            seen.add(key)

        response = self._request(
            "get",
            f"{self.consumer_uri}/offsets",
            json={"partitions": partitions},
            headers=self.headers
        )

        result = self._read_json(response)

        if not isinstance(result, dict):
            raise KafkaConsumerProtocolError(
                "Committed offsets response must be a JSON object."
            )

        offsets = result.get("offsets")

        if not isinstance(offsets, list):
            raise KafkaConsumerProtocolError(
                "Committed offsets response must contain an offsets array."
            )

        committed = {}

        for item in offsets:
            if not isinstance(item, dict):
                raise KafkaConsumerProtocolError(
                    "Committed offsets response contains an invalid entry."
                )

            topic = item.get("topic")
            partition = item.get("partition")
            offset = item.get("offset")

            if (
                not isinstance(topic, str)
                or not isinstance(partition, int)
                or isinstance(partition, bool)
                or partition < 0
                or not isinstance(offset, int)
                or isinstance(offset, bool)
                or offset < 0
            ):
                raise KafkaConsumerProtocolError(
                    "Committed offsets response contains invalid values."
                )

            key = (topic, partition)

            if key not in seen or key in committed:
                raise KafkaConsumerProtocolError(
                    "Committed offsets response contains an unexpected "
                    "or duplicate partition."
                )

            committed[key] = offset

        return committed


        

        def commit_offsets(
            self,
            last_consumed_offsets: list[dict[str, Any]],
        ) -> None:
            """
            Commit the last consumed offset for each topic partition.

            For the Aiven REST Proxy behavior verified in this project,
            the submitted offset is the last consumed record offset.
            The broker stores the next offset to consume.
            """

            self._require_consumer()

            if not last_consumed_offsets:
                raise ValueError("At least one offset is required.")

            seen: set[tuple[str, int]] = set()

            for item in last_consumed_offsets:
                if not isinstance(item, dict):
                    raise ValueError("Each offset must be a dictionary.")

                topic = item.get("topic")
                partition = item.get("partition")
                offset = item.get("offset")

                if not isinstance(topic, str) or not topic.strip():
                    raise ValueError("Offset entry requires a valid topic.")

                if (
                    not isinstance(partition, int)
                    or isinstance(partition, bool)
                    or partition < 0
                ):
                    raise ValueError(
                        "Partition must be a non-negative integer."
                    )

                if (
                    not isinstance(offset, int)
                    or isinstance(offset, bool)
                    or offset < 0
                ):
                    raise ValueError(
                        "Offset must be a non-negative integer."
                    )

                key = (topic, partition)

                if key in seen:
                    raise ValueError(
                        "Only one committed offset per topic partition is allowed."
                    )

                seen.add(key)

            self._request(
                "post",
                f"{self.consumer_uri}/offsets",
                json={"offsets": last_consumed_offsets},
                headers=self.headers,
            )

    def delete_consumer(self) -> None:
        """Delete the consumer instance from the REST Proxy."""

        if not self.consumer_uri:
            return

        consumer_uri = self.consumer_uri

        self._request(
            "delete",
            consumer_uri,
            headers=self.headers,
        )

        self.consumer_uri = None

    def close(self) -> None:
        """Close the underlying HTTP session."""

        self.session.close()

    def __enter__(self) -> "KafkaRestConsumer":
        return self

    def __exit__(
        self,
        exc_type: Any,
        exc_value: Any,
        traceback: Any,
    ) -> bool:
        """Delete the consumer and close the HTTP session."""

        cleanup_error: Exception | None = None

        try:
            self.delete_consumer()
        except Exception as exc:
            cleanup_error = exc
        finally:
            self.close()

        # Preserve the original exception if the with-block failed.
        if cleanup_error is not None and exc_type is None:
            raise cleanup_error

        return False
