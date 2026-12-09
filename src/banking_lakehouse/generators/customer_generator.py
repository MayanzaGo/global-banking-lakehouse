"""
Synthetic customer lifecycle event generator.

Generates CUSTOMER_CREATED and CUSTOMER_UPDATED events
that comply with customer_event_v1.schema.json.

Maintains an in-memory customer state so updates preserve
existing attributes and modify only explicitly requested fields.

No real customer PII is generated.
"""

import random
import re
import uuid

from copy import deepcopy
from datetime import datetime, timezone
from typing import Callable


class CustomerEventGenerator:
    """Generate synthetic banking customer lifecycle events."""

    CUSTOMER_TYPES = ["INDIVIDUAL", "CORPORATE"]

    CUSTOMER_STATUSES = [
        "PENDING",
        "ACTIVE",
        "SUSPENDED",
        "CLOSED",
    ]

    INITIAL_STATUSES = ["PENDING", "ACTIVE"]

    RISK_RATINGS = ["LOW", "MEDIUM", "HIGH"]

    COUNTRIES = [
        "US", "GB", "FR", "DE", "SN",
        "CA", "SG", "CH", "AE", "JP",
    ]

    LANGUAGES = [
        "en", "en-US", "fr", "fr-FR",
        "de", "es", "ja",
    ]

    CUSTOMER_SEGMENTS = {
        "INDIVIDUAL": ["RETAIL", "PREMIUM"],
        "CORPORATE": ["SMALL_BUSINESS", "CORPORATE"],
    }

    # Customer type is treated as immutable.
    # Only these fields can be changed by an update event.
    UPDATABLE_FIELDS = {
        "customer_status",
        "country_code",
        "customer_segment",
        "risk_rating",
        "preferred_language",
    }

    def __init__(
        self,
        starting_customer_number: int = 1,
        rng: random.Random | None = None,
        clock: Callable[[], datetime] | None = None,
    ):
        if starting_customer_number < 1:
            raise ValueError(
                "starting_customer_number must be positive."
            )

        self._customer_counter = starting_customer_number
        self._rng = rng if rng is not None else random.Random()

        self._clock = (
            clock
            if clock is not None
            else lambda: datetime.now(timezone.utc)
        )

        # In-memory source-system customer state.
        # Key: customer_id
        # Value: latest customer payload snapshot.
        self._customers: dict[str, dict] = {}

    @staticmethod
    def _format_timestamp(value: datetime) -> str:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError(
                "Timestamp must include timezone information."
            )

        return (
            value.astimezone(timezone.utc)
            .isoformat(timespec="seconds")
            .replace("+00:00", "Z")
        )

    @staticmethod
    def _parse_timestamp(value: str | datetime) -> datetime:
        if isinstance(value, str):
            try:
                value = datetime.fromisoformat(
                    value.replace("Z", "+00:00")
                )
            except ValueError as exc:
                raise ValueError(
                    "Invalid ISO 8601 timestamp."
                ) from exc

        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError(
                "Timestamp must include timezone information."
            )

        return value.astimezone(timezone.utc)

    def _get_event_time(
        self,
        event_time: datetime | None = None,
    ) -> datetime:
        timestamp = (
            event_time
            if event_time is not None
            else self._clock()
        )

        return self._parse_timestamp(timestamp)

    def _generate_customer_id(self) -> str:
        customer_id = f"CUST-{self._customer_counter:06d}"
        self._customer_counter += 1
        return customer_id

    @staticmethod
    def _generate_event_id() -> str:
        return str(uuid.uuid4())

    @staticmethod
    def _generate_correlation_id() -> str:
        return f"CORR-{uuid.uuid4().hex[:12].upper()}"

    def _generate_customer_payload(
        self,
        created_at: str,
        updated_at: str,
    ) -> dict:
        customer_type = self._rng.choice(self.CUSTOMER_TYPES)

        customer_segment = self._rng.choice(
            self.CUSTOMER_SEGMENTS[customer_type]
        )

        return {
            "customer_type": customer_type,
            "customer_status": self._rng.choice(
                self.INITIAL_STATUSES
            ),
            "country_code": self._rng.choice(self.COUNTRIES),
            "customer_segment": customer_segment,
            "risk_rating": self._rng.choice(self.RISK_RATINGS),
            "preferred_language": self._rng.choice(self.LANGUAGES),
            "created_at": created_at,
            "updated_at": updated_at,
        }

    def _validate_updated_fields(
        self,
        updated_fields: dict,
        customer_type: str,
    ) -> None:
        if not isinstance(updated_fields, dict):
            raise ValueError("updated_fields must be a dictionary.")

        if not updated_fields:
            raise ValueError(
                "At least one customer field must be updated."
            )

        invalid_fields = (
            set(updated_fields.keys()) - self.UPDATABLE_FIELDS
        )

        if invalid_fields:
            raise ValueError(
                f"Unsupported or immutable fields: "
                f"{sorted(invalid_fields)}"
            )

        if "customer_status" in updated_fields:
            if updated_fields["customer_status"] not in self.CUSTOMER_STATUSES:
                raise ValueError("Invalid customer_status.")

        if "country_code" in updated_fields:
            country_code = updated_fields["country_code"]

            if (
                not isinstance(country_code, str)
                or not re.fullmatch(r"[A-Z]{2}", country_code)
            ):
                raise ValueError("Invalid country_code.")

        if "customer_segment" in updated_fields:
            segment = updated_fields["customer_segment"]

            if segment not in self.CUSTOMER_SEGMENTS[customer_type]:
                raise ValueError(
                    f"Invalid customer_segment for {customer_type}."
                )

        if "risk_rating" in updated_fields:
            if updated_fields["risk_rating"] not in self.RISK_RATINGS:
                raise ValueError("Invalid risk_rating.")

        if "preferred_language" in updated_fields:
            language = updated_fields["preferred_language"]

            if (
                not isinstance(language, str)
                or not re.fullmatch(
                    r"[a-z]{2}(-[A-Z]{2})?",
                    language,
                )
            ):
                raise ValueError("Invalid preferred_language.")

    def generate_created_event(
        self,
        event_time: datetime | None = None,
    ) -> dict:
        timestamp = self._format_timestamp(
            self._get_event_time(event_time)
        )

        customer_id = self._generate_customer_id()

        payload = self._generate_customer_payload(
            created_at=timestamp,
            updated_at=timestamp,
        )

        # Store a separate copy so external modifications to the
        # returned event cannot corrupt the generator's state.
        self._customers[customer_id] = deepcopy(payload)

        return {
            "event_id": self._generate_event_id(),
            "event_type": "CUSTOMER_CREATED",
            "event_version": "1.0",
            "source_system": "CUSTOMER_MASTER",
            "event_time": timestamp,
            "entity_type": "CUSTOMER",
            "entity_id": customer_id,
            "correlation_id": self._generate_correlation_id(),
            "payload": payload,
        }

    def generate_updated_event(
        self,
        customer_id: str,
        updated_fields: dict,
        event_time: datetime | None = None,
    ) -> dict:
        if (
            not isinstance(customer_id, str)
            or not re.fullmatch(r"CUST-[0-9]{6,}", customer_id)
        ):
            raise ValueError("Invalid customer ID.")

        if customer_id not in self._customers:
            raise ValueError(
                f"Customer {customer_id} is not known to this generator. "
                "Generate or register the customer before updating it."
            )

        current_payload = self._customers[customer_id]

        self._validate_updated_fields(
            updated_fields,
            current_payload["customer_type"],
        )

        timestamp = self._get_event_time(event_time)

        previous_updated_at = self._parse_timestamp(
            current_payload["updated_at"]
        )

        if timestamp <= previous_updated_at:
            raise ValueError(
                "Update event time must be later than the "
                "customer's previous updated_at timestamp."
            )

        event_timestamp = self._format_timestamp(timestamp)

        # Start from the existing full customer snapshot.
        updated_payload = deepcopy(current_payload)

        # Apply only explicitly requested changes.
        updated_payload.update(updated_fields)

        # Preserve created_at and advance updated_at.
        updated_payload["updated_at"] = event_timestamp

        # Save the new state for subsequent updates.
        self._customers[customer_id] = deepcopy(updated_payload)

        return {
            "event_id": self._generate_event_id(),
            "event_type": "CUSTOMER_UPDATED",
            "event_version": "1.0",
            "source_system": "CUSTOMER_MASTER",
            "event_time": event_timestamp,
            "entity_type": "CUSTOMER",
            "entity_id": customer_id,
            "correlation_id": self._generate_correlation_id(),
            "payload": updated_payload,
        }