# spring-boot-kafka-control-center-service: Project Requirements

| | |
|---|---|
| Document | Requirements specification |
| Project | spring-boot-kafka-control-center-service |
| Base package | `com.sid.app.kafka` |
| Status | Implemented and verified (see section 12) |
| Related | [README](../README.md) for setup and usage, [Postman collection](../collection) for the API |

---

## 1. Purpose

Provide a complete, runnable reference project that teaches Apache Kafka end to end. Two independent Spring Boot
microservices exchange events asynchronously through Kafka. The project demonstrates publishing, consuming, partitioning,
consumer groups, offsets, retry, dead-letter handling, idempotent processing, Kafka administration through REST,
monitoring and containerized deployment.

The project is a **learning and demonstration asset**: every feature must work out of the box, be observable
(logs, UI, metrics) and be explained in the documentation.

### 1.1 Goals

* A developer can start the whole system with one command and run the full demonstration without further setup.
* Every Kafka concept in section 11 is backed by working code, configuration and a demonstration step.
* The code is readable and documented so that a new developer can understand it without outside help.
* All configuration is externalized; no credentials are hard coded.

### 1.2 Out of scope

* Multi-broker clusters, TLS/SASL on the broker, Kafka Streams, Kafka Connect, schema registry.
* Production hardening (high availability, backups, secrets management). Security topics are documented, not fully
  implemented, except for the protected admin API.
* Distributed exactly-once processing across Kafka and PostgreSQL. The project must not claim it (see FR-C06).

---

## 2. Technology requirements

| Area | Requirement |
|---|---|
| Language | Java 21 |
| Framework | Latest stable Spring Boot 3.x compatible with Java 21 (implemented with 3.5.x), Spring Kafka, Spring Data JPA |
| Messaging | Apache Kafka in **KRaft mode** (no ZooKeeper), latest stable compatible version (3.9.x) |
| Database | PostgreSQL 16 |
| Migrations | Liquibase with **SQL changesets** and rollback statements; Hibernate schema generation is never used |
| Build | Maven multi-module project |
| Containers | Docker, Docker Compose, multi-stage Dockerfiles |
| Monitoring | Spring Boot Actuator, Micrometer, Prometheus, Grafana, Kafka exporter, Prometheus JMX exporter |
| Kafka UI | Kafbat Kafka UI (maintained fork of Provectus Kafka UI) |
| API docs | springdoc OpenAPI / Swagger UI |
| Logging | SLF4J / Logback, correlation id in every log line, optional JSON logs |
| Testing | JUnit 5, Mockito, AssertJ, Awaitility, Testcontainers |
| Code | Lombok, Java records for immutable DTOs, constructor injection, no deprecated APIs |

---

## 3. System overview

```text
Client --> kafka-producer-service (8081) --> Kafka topic demo_events --> kafka-consumer-service (8082) --> PostgreSQL
                  |                                  |                          |
                  |                          demo_events_retry          retry / dead-letter handling
          Kafka management API                demo_events_dlt           FAILED events queryable by REST
```

Supporting services: Kafka UI (8085), Prometheus (9090), Grafana (3000), kafka-exporter (9308), JMX exporter (7071),
PostgreSQL (5432), Kafka (9092 external, 19092 internal).

### 3.1 Naming

* Project and Maven parent: `spring-boot-kafka-control-center-service`; modules `kafka-producer-service`,
  `kafka-consumer-service`.
* Java packages: `com.sid.app.kafka.producer.*` and `com.sid.app.kafka.consumer.*` with sub-packages `config`,
  `controller`, `dto`, `exception`, `service`, `kafka`, `mapper`, `constants` (consumer also `entity`, `repository`).
* Kafka topics use **underscores**: `demo_events`, `demo_events_retry`, `demo_events_dlt`.
* Consumer groups: `demo-events-consumer-group`, `demo-events-retry-group`, `demo-events-dlt-group`.

---

## 4. Functional requirements: producer service

Application `kafka-producer-service`, port 8081.

| ID | Requirement |
|---|---|
| FR-P01 | `POST /api/orders` validates the request (customer id, product id, quantity >= 1, amount >= 0.01 with at most 2 decimals), creates an order id and an event id, builds an `ORDER_CREATED` event and publishes it to `demo_events`. It returns the publish result (partition, offset) with HTTP 201. |
| FR-P02 | Every event contains: event id, event type, event timestamp, correlation id, source service and payload. The same metadata is written as Kafka headers (`X-Correlation-Id`, `event-id`, `event-type`, `source-service`). |
| FR-P03 | The customer id is the Kafka **message key**, so all orders of one customer land in one partition and keep their order. Generic messages use the supplied key or the event id. |
| FR-P04 | Events are serialized as JSON (`StringSerializer` key, `JsonSerializer` value). No Java type headers are written. |
| FR-P05 | Publishing supports **synchronous** mode (waits for the broker acknowledgement, HTTP 200 with partition and offset) and **asynchronous** mode (HTTP 202, result handled in a callback). |
| FR-P06 | Publishing is reliable: `acks=all`, idempotent producer, bounded timeouts. Failures (broker unreachable, unknown topic) return HTTP 503 with a problem description, are logged and counted. |
| FR-P07 | The correlation id of the HTTP request (`X-Correlation-Id`, sanitized, generated when missing) is put into the logging context, the response header, the event and the Kafka headers. |
| FR-P08 | Errors use RFC 7807 problem responses with consistent status codes (400, 401, 403, 404, 409, 502, 503, 500). |
| FR-P09 | The service exposes health, metrics (Prometheus format) and Swagger UI. |

### 4.1 Kafka management API (producer service, admin protected)

All endpoints under `/api/kafka` use the Kafka `AdminClient` (or a diagnostic `KafkaConsumer`) and talk to the real
broker. They require HTTP Basic authentication; credentials come from environment variables.

| ID | Endpoint | Requirement |
|---|---|---|
| FR-A01 | `POST /api/kafka/topics` | Create a topic (name, partitions, replication factor, optional topic configs). 409 if it exists. |
| FR-A02 | `GET /api/kafka/topics` | List topics. |
| FR-A03 | `GET /api/kafka/topics/{topicName}` | Topic details: configs, partitions, offsets. 404 if unknown. |
| FR-A04 | `GET /api/kafka/topics/{topicName}/partitions` | Leader, replicas, in-sync replicas, begin and end offset, message count per partition. |
| FR-A05 | `DELETE /api/kafka/topics/{topicName}` | Delete a topic. **Disabled by default** (403) and enabled only by configuration. |
| FR-A06 | `POST /api/kafka/messages` | Publish a generic message (topic, key, event type, JSON payload, SYNC or ASYNC). |
| FR-A07 | `POST /api/kafka/messages/bulk` | Publish up to 500 messages; report successes, failures and the partition distribution. |
| FR-A08 | `GET /api/kafka/topics/{topicName}/messages` | Inspect messages by topic, partition, offset and limit using a **group-less diagnostic consumer**: no consumer group is joined, no offset is committed, the application consumer group is not affected. Documents retention limits. |
| FR-A09 | `GET /api/kafka/consumer-groups` | List consumer groups. |
| FR-A10 | `GET /api/kafka/consumer-groups/{groupId}` | State, assignor, coordinator, members and assigned partitions. |
| FR-A11 | `GET /api/kafka/consumer-groups/{groupId}/lag` | Committed offset, log end offset and lag per partition and in total. |

Topics are **not** created implicitly: broker side auto creation is disabled. Optionally the producer can create the
three demo topics at start up (`KAFKA_BOOTSTRAP_TOPICS=true`).

---

## 5. Functional requirements: consumer service

Application `kafka-consumer-service`, port 8082, database `kafka_demo_db`.

| ID | Requirement |
|---|---|
| FR-C01 | Consume `demo_events` with a Kafka listener (consumer group `demo-events-consumer-group`, configurable concurrency, `auto.offset.reset=earliest`, auto commit disabled, **manual acknowledgment after the database commit**). |
| FR-C02 | Deserialize JSON with `ErrorHandlingDeserializer` + `JsonDeserializer`, trusted packages restricted, default target type instead of type headers. A malformed message must not block the partition. |
| FR-C03 | Validate every event (envelope fields, order payload fields and ranges). Invalid events are not retryable. |
| FR-C04 | Process an `ORDER_CREATED` event in **one database transaction**: save the event row (original payload, correlation id, source service, Kafka topic, partition, offset, status, timestamps) and the order row. Money uses `BigDecimal` / `NUMERIC(19,2)`. A failure rolls back both rows. |
| FR-C05 | **Idempotent processing:** a unique constraint on `event_id` plus an existence check make redelivered events harmless; duplicates are acknowledged, logged and counted. A race between two deliveries is resolved through the constraint. |
| FR-C06 | The documentation explains how Kafka at-least-once delivery and database transactions interact and states that Kafka and PostgreSQL do **not** provide a distributed exactly-once transaction. |
| FR-C07 | **Retry:** a failing record is retried in place (exponential back off), then published to `demo_events_retry`. A second listener (own group) processes it after a delay with further retries. |
| FR-C08 | **Dead letter:** records that still fail, invalid events and undeserializable messages are published to `demo_events_dlt` with exception headers. Invalid records skip the retry stage. |
| FR-C09 | A dead-letter listener stores these records as events with status `FAILED` and the error message; unparsable messages get a synthetic event id. |
| FR-C10 | The consumer supports **single record** and **batch** consumption, selectable by configuration (`KAFKA_CONSUMER_MODE`). Batch failures are reported per index so that only the failing record is retried. |
| FR-C11 | The consumer starts and recovers when topics are created after start up. |
| FR-C12 | Demonstration triggers: product ids starting with `FAIL` always fail, product ids starting with `FLAKY` fail the first attempts and then succeed. |
| FR-C13 | Statuses: `PROCESSED`, `FAILED`. |

### 5.1 Consumer REST API

| ID | Endpoint | Requirement |
|---|---|---|
| FR-E01 | `GET /api/events` | All events with pagination (`page`, `size` up to 100) and sorting (`sort=field,asc|desc`), newest first by default. |
| FR-E02 | `GET /api/events/{eventId}` | Event details, 404 if unknown. |
| FR-E03 | `GET /api/events/status/{status}` | Events by status (case insensitive), paginated. |
| FR-E04 | `GET /api/events/failed` | Failed events, paginated. |
| FR-E05 | `GET /api/events/consumer-stats` | Statistics from the database (survive restarts) and runtime counters of the running instance. |

JPA entities are never returned; DTOs and mappers are used.

---

## 6. Data requirements

Database `kafka_demo_db`, managed only by Liquibase. Master changelog `db.changelog-master.yaml` includes the SQL
changesets in `db/changelog/`:

| Changeset | Content |
|---|---|
| `001-create-events-table.sql` | Table `events` with columns `id`, `event_id`, `event_type`, `event_payload`, `correlation_id`, `source_service`, `kafka_topic`, `kafka_partition`, `kafka_offset`, `processing_status`, `received_at`, `processed_at`, `error_message`, `created_at`, `updated_at`; non-negative partition/offset check |
| `002-add-event-indexes.sql` | Unique index on `event_id`; indexes on `event_type`, `processing_status`, Kafka position |
| `003-add-processing-status.sql` | Check constraint `processing_status IN ('PROCESSED','FAILED')`; partial index for failed events |
| `004-create-orders-table.sql` | Table `orders` (`amount NUMERIC(19,2)`, unique `order_id`, foreign key to `events.event_id`, positive quantity and amount checks) |

Every changeset has rollback statements. Connection pooling (HikariCP) is configured explicitly. Hibernate runs in
`validate` mode only.

---

## 7. Kafka requirements

| ID | Requirement |
|---|---|
| FR-K01 | Single node KRaft broker in Docker Compose (`process.roles=broker,controller`). |
| FR-K02 | Separate **INTERNAL** (`kafka:19092`, containers) and **EXTERNAL** (`localhost:9092`, host applications) listeners with correct advertised listeners, plus the controller listener. |
| FR-K03 | Auto topic creation disabled; configurable replication factor, partition count (3 for `demo_events`) and retention (7 days). |
| FR-K04 | Topics `demo_events`, `demo_events_retry`, `demo_events_dlt`. |
| FR-K05 | Producer, consumer, retry and dead-letter settings are documented property by property in the README. |
| FR-K06 | A manual setup (Kafka downloaded and started locally, the services started manually, Docker only for Kafka UI, Prometheus, Grafana and the exporter) is documented and supported by files in `manual-setup/`. |

---

## 8. Monitoring requirements

| ID | Requirement |
|---|---|
| FR-M01 | All components expose Prometheus metrics: services through Actuator/Micrometer (JVM, HTTP, Kafka client, custom), broker through the JMX exporter, topics and consumer groups through kafka-exporter. |
| FR-M02 | Custom metrics: events published (result, topic), publish latency, events consumed, processed (processed/duplicate), processing failures, retry and dead-letter routing, processing latency, stored events by status. |
| FR-M03 | Prometheus (port 9090) scrapes the broker JMX exporter, kafka-exporter, both services and itself, using Docker service names. |
| FR-M04 | Grafana (port 3000) is provisioned automatically (datasource and dashboards) with four dashboards: **Kafka Overview**, **Kafka Producer Monitoring**, **Kafka Consumer Monitoring**, **Microservices Monitoring**, containing the panels listed in the README. Every PromQL expression must match a metric that is really exposed. |
| FR-M05 | Kafka UI (port 8085) connects through the internal listener and is used to inspect brokers, topics, partitions, messages, headers, consumer groups, offsets and lag. |
| FR-M06 | The README documents which metrics come from which source (broker, JMX exporter, kafka-exporter, Actuator, custom instrumentation). No metric may be documented that is not exposed. |

---

## 9. Deployment requirements

| ID | Requirement |
|---|---|
| FR-D01 | One root `docker-compose.yml`: Kafka (with JMX exporter), PostgreSQL, both services, Kafka UI, kafka-exporter, Prometheus, Grafana. |
| FR-D02 | Start with `docker compose up --build -d`, stop with `docker compose down`; `down` keeps data, `down -v` deletes it (documented). |
| FR-D03 | Separate multi-stage Dockerfiles per service, Java 21 runtime, non-root user, health checks. |
| FR-D04 | Named volumes for Kafka, PostgreSQL, Prometheus and Grafana; one internal network; start order enforced by health conditions. |
| FR-D05 | Containers use service names, never `localhost`, to reach each other. |
| FR-D06 | Configuration through environment variables (`.env.example` lists all). Demo credentials default to `admin`; the admin password and database credentials have no default in application code. |

---

## 10. Non-functional requirements

| ID | Requirement |
|---|---|
| NFR-01 | **Code quality:** layered design (controller, service, repository, mapper), SOLID, constructor injection, DTO records, no business logic in controllers, centralized exception handling, no swallowed exceptions. |
| NFR-02 | **Readability:** standard formatting (line length 120), Javadoc on every class, comments on non obvious logic. |
| NFR-03 | **Security:** admin API protected (HTTP Basic), destructive operations off by default, input validated (topic names, correlation ids), trusted packages limited, secrets only in environment, no sensitive data in logs. |
| NFR-04 | **Observability:** correlation id in all logs, structured JSON logging available (`SPRING_PROFILES_ACTIVE=json`), metrics for every key flow. |
| NFR-05 | **Resilience:** bounded producer timeouts, graceful behaviour when Kafka or the topics are missing at start up, no message loss on consumer crash (offset commit after processing). |
| NFR-06 | **Portability:** runs on Windows, macOS and Linux with Docker; no host specific paths. |
| NFR-07 | **Maintainability:** dependencies limited to what is needed; schema changes only through new changesets. |

---

## 11. Learning requirements

The README must explain each of the following with a simple explanation, the implementation in this project, a
practical demonstration and the relevant configuration or code:

Apache Kafka basics, architecture, broker, topic, partition, offset, producer, consumer, consumer groups, message keys,
partition assignment, replication and fault tolerance, leader and follower replicas, KRaft, serialization and
deserialization, consumer acknowledgment, auto commit versus manual commit, at-most-once, at-least-once, exactly-once
limitations, idempotent consumers, retry topics, dead-letter topics, consumer lag, retention, Kafka transactions,
monitoring, performance tuning, scaling producers and consumers, security basics.

---

## 12. Acceptance criteria and test requirements

### 12.1 Demonstration flow (must work)

1. Start the whole system with Docker Compose and verify the broker.
2. Open Kafka UI and inspect the broker.
3. Create `demo_events` (and the retry and dead-letter topics) through the management API; verify through the API and
   Kafka UI.
4. Publish an order; see the message in Kafka UI (key, payload, headers).
5. See the consumer process it and the event and order rows in PostgreSQL; read them through the consumer REST API.
6. Publish many orders and observe the partition distribution.
7. Show consumer groups, committed offsets and lag (including non zero lag while the consumer is stopped).
8. Demonstrate retry (`FLAKY` product) and dead-letter handling (`FAIL` product and an invalid message).
9. Inspect metrics in Prometheus and the four dashboards in Grafana.
10. Restart the stack and verify that the data persists and nothing is consumed twice.

### 12.2 Automated tests (`mvn clean verify`)

| Area | Tests |
|---|---|
| Producer | successful publishing, validation errors, publishing failure, message key, event metadata and headers, async mode, bulk publishing, admin API security (401, 403), topic creation, partition consistency of keys, inspection API without consumer group side effects |
| Consumer | successful consumption and persistence, duplicate handling, invalid message handling, retry and recovery through the retry topic, dead-letter publishing, undeserializable messages, **transaction rollback on database failure**, processing status, REST API (paging, sorting, errors), statistics |
| Integration | Testcontainers with a real Kafka (KRaft) broker and a real PostgreSQL database |

Unit tests run without Docker; integration tests need Docker.

### 12.3 Documentation

README with: overview, architecture diagrams (Mermaid), stack, responsibilities, structure, services and ports,
application links, Kafka design, property by property configuration, delivery guarantees, database and Liquibase,
complete API reference with requests and responses, monitoring guide and dashboard explanations, Docker setup,
manual setup, local development and tests, troubleshooting and common Kafka errors, Kafka concepts, cleanup. A Postman
collection with all endpoints is provided in `collection/`.

---

## 13. Traceability

| Requirement area | Implementation |
|---|---|
| Producer (FR-P) | `kafka-producer-service`: `OrderController`, `OrderService`, `KafkaProducerService`, `KafkaEventFactory`, `CorrelationIdFilter` |
| Management API (FR-A) | `KafkaTopicController`, `KafkaMessageController`, `KafkaConsumerGroupController`, `Kafka*AdminService`, `KafkaMessageInspectionService`, `SecurityConfig` |
| Consumer (FR-C) | `kafka-consumer-service`: `KafkaConsumerService`, `BatchKafkaConsumerService`, `EventRecordHandler`, `EventProcessingService`, `RetryTopicConsumer`, `DeadLetterTopicConsumer`, `FailedEventService`, `DeadLetterTopicConfig`, `KafkaConsumerConfig` |
| Consumer API (FR-E) | `EventController`, `EventQueryService` |
| Data (section 6) | `db/changelog/*.sql`, `EventEntity`, `OrderEntity` |
| Monitoring (FR-M) | `monitoring/` (Prometheus, Grafana dashboards, JMX rules), `ConsumerMetrics`, `StoredEventsMetricsConfig` |
| Deployment (FR-D, FR-K06) | `docker-compose.yml`, Dockerfiles, `.env.example`, `manual-setup/` |
