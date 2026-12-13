# ADR-001: Use Aiven Kafka REST Proxy for Databricks Integration

- **Status:** Accepted — initial implementation
- **Decision date:** December 2026
- **Decision owners:** Global Banking Lakehouse project
- **Related components:** Aiven Apache Kafka, Kafka REST Proxy (Karapace), Databricks, Delta Lake

## 1. Context

The Global Banking Data & Risk Intelligence Lakehouse uses Apache Kafka as its event distribution layer and Databricks as its data processing and storage platform.

The project requires a reliable integration between Aiven Kafka and Databricks to support:

- Publishing synthetic banking events from Python producers.
- Consuming customer, account, payment, credit and risk-finance events.
- Persisting source events in Delta Lake Bronze tables.
- Tracking Kafka topic, partition and offset metadata.
- Supporting incremental ingestion and consumer recovery.
- Preventing duplicate Bronze records during replay.

Two potential integration approaches were considered:

1. Aiven Kafka REST Proxy over HTTPS.
2. The native Apache Kafka connector for Spark Structured Streaming.

The REST Proxy provides an HTTP-based integration that can be accessed from Databricks using Python and the `requests` library.

Native Spark Kafka connectivity has not yet been validated in this project environment.

The initial implementation therefore needs to use the verified integration path while keeping the architecture modular enough to evaluate the native connector separately.

## 2. Decision

We will use the **Aiven Kafka REST Proxy over HTTPS** as the initial integration mechanism between Python applications, Databricks and Aiven Apache Kafka.

The integration will use:

- HTTPS communication.
- HTTP Basic Authentication.
- Credentials stored in Databricks secret scope `aws_scope`.
- Python `requests` for REST API operations.
- Explicit consumer instance management.
- Explicit partition assignment and offset management.
- Delta Lake for persistent Bronze storage and ingestion checkpoints.

The integration will be implemented as reusable components rather than embedding REST API calls throughout individual notebooks.

This decision applies to the initial project implementation. It does not prevent a future migration to the native Spark Kafka connector.

## 3. Target architecture

The intended end-to-end ingestion architecture is:

1. Python generators create synthetic banking events.
2. Python producers validate and publish events to Aiven Kafka through the REST Proxy.
3. Databricks creates a REST consumer instance.
4. The consumer retrieves records from the relevant Kafka topic.
5. Databricks extracts the event envelope and Kafka metadata.
6. Events are written to Delta Lake Bronze tables.
7. Delta ingestion checkpoints are updated after successful Bronze writes.
8. Kafka consumer offsets are committed after the corresponding Delta operations succeed.

The initial customer ingestion path uses:

- Kafka topic: `bank.customer.events`
- Delta target: `banking_lakehouse.bronze.customer_events`
- Delta checkpoint table: `banking_lakehouse.bronze.kafka_offset_checkpoints`
- Consumer group: `banking-lakehouse-customer-bronze-v1`

## 4. Verified implementation

The following capabilities have been tested successfully.

### 4.1 Connectivity and authentication

- Aiven Kafka REST Proxy is accessible over HTTPS.
- Databricks retrieves the REST credentials from secret scope `aws_scope`.
- Authenticated requests to the REST Proxy `/topics` endpoint return HTTP 200.
- The five banking topics are accessible:
  - `bank.customer.events`
  - `bank.account.events`
  - `bank.payment.events`
  - `bank.credit.events`
  - `bank.risk_finance.events`

### 4.2 Event production and consumption

The Python producer successfully published:

- A single customer event.
- A batch of five customer creation events.
- A customer lifecycle consisting of one creation event and two update events.

The consumer verification scripts retrieved the published records from Kafka and validated their event IDs, customer IDs and lifecycle ordering.

Databricks also successfully retrieved customer events through the REST Proxy.

### 4.3 Bronze ingestion and idempotency

The initial customer Bronze table was created in Delta Lake.

Nine distinct customer events were ingested and persisted with:

- Event identifiers.
- Event types and versions.
- Source system.
- Event timestamps.
- Customer identifiers.
- Serialized event payloads.
- Kafka topic, partition and offset metadata.
- Databricks ingestion timestamps.

The ingestion used a Delta `MERGE` keyed by `event_id`.

The first execution inserted nine records.

Re-executing the same `MERGE` inserted zero additional records.

Verification returned:

| Metric | Result |
|---|---:|
| Total Bronze records | 9 |
| Distinct event IDs | 9 |
| Duplicate event records | 0 |

This validates idempotent Bronze writes for the tested batch. It does not establish end-to-end exactly-once processing.

## 5. Kafka offset management

Offset management is a critical part of the REST Proxy integration.

The project encountered and resolved an offset convention issue during consumer restart testing.

### 5.1 REST Proxy commit offset convention

In the Aiven REST Proxy (Karapace) service and configuration tested for this project, the offset supplied in the manual commit request behaved as the **last consumed record offset**. This behavior is based on empirical verification and must not be assumed to apply to other REST Proxy implementations or versions.

The broker stores the next offset to consume.

For example:

| Partition | Last consumed offset supplied | Broker committed offset |
|---|---:|---:|
| 0 | 6 | 7 |
| 1 | 1 | 2 |

An earlier test supplied `7` and `2` directly to the REST Proxy commit request.

The native Kafka CLI subsequently showed committed positions of `8` and `3`, respectively. These positions were beyond the available log end offsets of `7` and `2`.

The commit requests were corrected to supply `6` and `1`.

The native Kafka CLI then independently confirmed:

| Partition | Current offset | Log-end offset | Lag |
|---|---:|---:|---:|
| 0 | 7 | 7 | 0 |
| 1 | 2 | 2 | 0 |

**Implementation rule:** The REST Proxy commit offset must not be confused with the next offset stored by Kafka. The implementation must follow the behavior verified against the Aiven REST Proxy service.

This behavior must also be covered by automated tests before the offset management component is reused across banking domains.

### 5.2 Consumer restart verification

A stable consumer group was used:

`banking-lakehouse-customer-bronze-v1`

The following test was completed:

1. A consumer retrieved the nine existing customer events.
2. The consumer group offsets were committed.
3. The native Kafka CLI verified the broker's committed positions.
4. The temporary consumer instance was deleted.
5. A new consumer was created using the same group ID.
6. Both partitions were assigned to the new consumer.
7. The new consumer was polled five times.
8. No historical records were returned.
9. The new consumer was deleted.
10. The native Kafka CLI confirmed that the committed positions remained unchanged.

Final broker verification:

| Partition | Committed offset | Log-end offset | Lag |
|---|---:|---:|---:|
| 0 | 7 | 7 | 0 |
| 1 | 2 | 2 | 0 |

**Result:** Consumer restart behavior was successfully verified for this test scenario.

This establishes that the tested consumer group resumed without replaying the nine previously consumed events.

It does not yet validate every possible failure scenario or prove end-to-end exactly-once processing.

## 6. Delta checkpoint strategy

Kafka committed offsets and Delta ingestion checkpoints serve different purposes.

### Kafka committed offsets

These represent the consumer group's position in Kafka and are used when resuming consumption.

### Delta ingestion checkpoints

The Delta checkpoint table records ingestion progress for the Lakehouse.

The project uses:

`banking_lakehouse.bronze.kafka_offset_checkpoints`

The table stores:

- `kafka_topic`
- `kafka_partition`
- `next_offset`
- `records_processed`
- `batch_id`
- `checkpointed_at`

The initial checkpoint baseline was populated from the Bronze Delta table.

The verified initial values were:

| Topic | Partition | Next offset | Records processed |
|---|---:|---:|---:|
| bank.customer.events | 0 | 7 | 7 |
| bank.customer.events | 1 | 2 | 2 |

The two checkpoint mechanisms must remain separate and explicitly maintained.

## 7. Processing and recovery requirements

Kafka and Delta Lake do not participate in one shared atomic transaction in this architecture.

Consequently, the ingestion implementation must account for failures between processing stages.

The required processing order is:

1. Retrieve Kafka records.
2. Preserve the event IDs and Kafka metadata.
3. Write records to Bronze using an idempotent `MERGE` keyed by `event_id`.
4. Update the Delta ingestion checkpoint after the Bronze write succeeds.
5. Commit the corresponding Kafka offsets after the Delta operations succeed.

The following failure scenarios must be tested:

| Failure point | Required behavior |
|---|---|
| Before Bronze write | Records must remain eligible for reprocessing. |
| During Bronze write | No checkpoint or Kafka commit should advance prematurely. |
| After Bronze write but before Delta checkpoint | Reprocessing must not create duplicate Bronze records. |
| After Delta checkpoint but before Kafka commit | Reprocessing must remain safe through idempotent Bronze writes. |
| After Kafka commit | Consumer must resume from the committed position. |

The implementation must never advance the Delta checkpoint before the corresponding Bronze write succeeds.

Similarly, Kafka offsets must not be committed before the required Delta operations have succeeded.

Because these operations are separate transactions, replay remains possible. Idempotency and recovery controls are therefore essential.

## 8. Security considerations

The REST Proxy connection uses HTTPS and HTTP Basic Authentication.

The following security requirements apply:

- Store Aiven REST credentials in Databricks secret scope `aws_scope`.
- Do not hardcode passwords in notebooks or Python source files.
- Do not print credentials in logs.
- Keep `.env` and `client.properties` out of Git.
- Keep local CA certificates out of Git.
- Use the Aiven CA certificate for native Kafka CLI TLS verification.
- Use separate temporary consumer names for verification runs.
- Delete temporary consumer instances after use.

## 9. Limitations and open questions

The following items remain outside the scope of what has been verified:

1. Native Spark Structured Streaming Kafka connectivity has not yet been validated.
2. The current consumer verification does not constitute a production-grade continuous ingestion service.
3. Delta writes and Kafka commits are not atomic across systems.
4. Failure recovery between Bronze writes, Delta checkpoints and Kafka commits still requires systematic testing.
5. Automated retries, backoff, structured logging and operational monitoring must be implemented.
6. Malformed events and schema evolution require additional handling.
7. Consumer behavior under multiple concurrent consumers and partition rebalancing has not been validated.
8. The restart test has been performed against the customer topic and the nine existing test events; broader load and failure testing remains outstanding.

## 10. Consequences

### Positive consequences

- Databricks can communicate with Aiven Kafka using standard HTTPS requests.
- No native Kafka connector dependency is required for the initial implementation.
- Python-based integration is straightforward to test locally and in Databricks.
- Consumer lifecycle and offset behavior can be explicitly controlled.
- The architecture remains modular for future connector evaluation.

### Trade-offs

- REST API polling requires explicit consumer management.
- The implementation must manage partition assignment, offsets and recovery.
- REST-based ingestion requires more custom code than a native Spark streaming integration.
- Offset commits and Delta transactions must be coordinated by application logic.
- Continuous ingestion performance and scalability must be measured rather than assumed.

## 11. Decision review criteria

This decision should be revisited if:

- Native Spark Kafka connectivity is successfully validated in the Databricks workspace.
- REST Proxy polling becomes a material performance or operational limitation.
- The ingestion architecture requires capabilities better supported by Spark's native Kafka source.
- Reliability or recovery testing identifies limitations that cannot be addressed cleanly through the REST Proxy.

Any migration must preserve event contracts, Bronze schemas, event identifiers, checkpoint semantics and recovery guarantees.

## 12. References and implementation evidence

Project artifacts supporting this decision include:

- `src/banking_lakehouse/kafka/producer.py`
- `src/banking_lakehouse/generators/customer_generator.py`
- `scripts/publish_one_customer_event.py`
- `scripts/publish_batch_customer_events.py`
- `scripts/publish_customer_lifecycle.py`
- `scripts/consume_verify_customer_event.py`
- `scripts/consume_verify_customer_batch.py`
- `scripts/consume_verify_customer_lifecycle.py`
- `notebooks/01_bronze_customer_ingestion`
- `banking_lakehouse.bronze.customer_events`
- `banking_lakehouse.bronze.kafka_offset_checkpoints`

Native Kafka consumer-group verification was performed using the Apache Kafka CLI and the Aiven native Kafka endpoint.

---

**Final decision:** Use Aiven Kafka REST Proxy as the initial Databricks integration mechanism. Implement explicit consumer and offset management, idempotent Bronze writes and independently persisted Delta checkpoints. Evaluate native Spark Kafka connectivity separately before considering a migration.
