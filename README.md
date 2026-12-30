# spring-boot-kafka-control-center-service

An end-to-end Apache Kafka learning project: two independent Spring Boot 3.5 / Java 21 microservices that talk
asynchronously through Kafka (KRaft, no ZooKeeper), store data in PostgreSQL (Liquibase), and are observed with
Prometheus, Grafana and Kafka UI. Everything starts with one command:

```bash
docker compose up --build -d
```

**What was verified.** The stack was built and started with Docker Compose. The demo flow in section 6 was executed
against it: topic creation, order publishing, consumption, PostgreSQL persistence, consumer group and lag APIs,
message inspection, retry and dead-letter handling, restart with persistent data. All 88 PromQL expressions of the four
Grafana dashboards were run against the live Prometheus and return data. `mvn clean verify` runs 30 unit tests and
14 integration tests (real Kafka and PostgreSQL through Testcontainers).

**Management UI.** The React console [`react-kafka-control-center-ui`](../react-kafka-control-center-ui) (a separate
project next to this one) manages both services through the REST APIs in section 11: topics, publishing, consumer
groups and offsets, stored events, orders and listener control. Start it with `npm run dev` (http://localhost:5173) or
`docker compose up --build -d` inside that project (http://localhost:4173). Both origins are allowed by CORS
(`CORS_ALLOWED_ORIGINS`).

> **Project name.** This project was renamed from `spring-boot-kafka-integration-service` to
> `spring-boot-kafka-control-center-service`. The Docker Compose project name changed with it, so Compose creates new
> volumes and a new network. Data from the old stack stays in the volumes named
> `spring-boot-kafka-integration-service_*`. Remove them with `docker volume rm` when no longer needed.

---

## Table of contents

1. [Architecture](#1-architecture)
2. [Technology stack](#2-technology-stack)
3. [Services and ports](#3-services-and-ports) and [Application links](#application-links)
4. [Microservice responsibilities](#4-microservice-responsibilities)
5. [Project structure](#5-project-structure), [How it works in plain words, code reading order, IntelliJ, glossary, FAQ](#5a-how-the-application-works-in-plain-words)
6. [Quick start and demonstration flow](#6-quick-start-and-demonstration-flow)
7. [Kafka design](#7-kafka-design)
8. [Configuration reference](#8-configuration-reference)
9. [Delivery guarantees, transactions and idempotency](#9-delivery-guarantees-transactions-and-idempotency)
10. [Database and Liquibase](#10-database-and-liquibase)
11. [REST API](#11-rest-api)
12. [Monitoring: Kafka UI, Prometheus, Grafana](#12-monitoring-kafka-ui-prometheus-grafana)
13. [Docker and Docker Compose](#13-docker-and-docker-compose)
14. [Local development, build and tests](#14-local-development-build-and-tests), including [running the services manually with a local Kafka download and Docker only for the tools](#14a-run-the-services-manually-local-kafka-docker-only-for-the-tools)
15. [Troubleshooting and common Kafka errors](#15-troubleshooting-and-common-kafka-errors)
16. [Kafka concepts demonstrated](#16-kafka-concepts-demonstrated)
17. [Cleanup](#17-cleanup)

---

## 1. Architecture

```mermaid
flowchart LR
    user([Operator / Developer])

    subgraph host["Host machine"]
        direction TB
        react["react-kafka-control-center-ui<br/>Vite dev :5173 or nginx :4173<br/>runtime config.js"]
        swagger["Swagger UI / curl / Postman"]
    end

    subgraph docker["Docker network: spring-boot-kafka-control-center-service-net"]
        direction LR

        subgraph apps["Spring Boot services"]
            direction TB
            producer["kafka-producer-service :8081<br/>Orders + events API<br/>Admin API: topics, configs, purge<br/>Basic auth + CORS"]
            consumer["kafka-consumer-service :8082<br/>Listeners, events, orders<br/>Groups, offsets, replay, export<br/>Admin API: Basic auth + CORS"]
        end

        subgraph kafkabox["Apache Kafka 3.9 (KRaft, single node)"]
            direction TB
            kafka[("Broker + Controller<br/>INTERNAL kafka:19092<br/>EXTERNAL localhost:9092<br/>CONTROLLER kafka:9093")]
            t1["demo_events<br/>3 partitions"]
            t2["demo_events_retry"]
            t3["demo_events_dlt"]
        end

        pg[("PostgreSQL :5432<br/>kafka_demo_db<br/>events, orders, retry attempts<br/>Liquibase")]

        subgraph obs["Observability"]
            direction TB
            kui["Kafka UI :8085"]
            exporter["kafka-exporter :9308<br/>topic, offset, lag"]
            jmx["JMX exporter agent :7071<br/>broker JVM metrics"]
            prom["Prometheus :9090<br/>7 day retention"]
            graf["Grafana :3000<br/>filters: topic, group, service"]
        end
    end

    user --> react
    user --> swagger
    user --> kui
    user --> graf

    react -->|"REST: publish, topics, configs<br/>(Basic auth)"| producer
    react -->|"REST: events, orders, groups,<br/>listeners, replay, export"| consumer
    swagger --> producer
    swagger --> consumer

    producer -->|"produce JSON<br/>key = customerId, acks=all"| t1
    t1 -->|"group demo-events-consumer-group"| consumer
    consumer -->|"in-place retries exhausted"| t2
    t2 -->|"retry group, delayed"| consumer
    consumer -->|"retries exhausted or invalid"| t3
    t3 -->|"dlt group: store as FAILED"| consumer
    consumer -->|"JPA + Liquibase<br/>events + orders in one transaction"| pg

    t1 --- kafka
    t2 --- kafka
    t3 --- kafka

    producer -. "AdminClient: topics, configs,<br/>partitions, purge" .-> kafka
    consumer -. "AdminClient: groups, offsets,<br/>reset / skip" .-> kafka
    kui -. "admin / browse" .-> kafka
    exporter -. "AdminClient" .-> kafka
    jmx -. "inside broker JVM" .- kafka

    prom -->|"scrape /actuator/prometheus"| producer
    prom -->|"scrape /actuator/prometheus"| consumer
    prom -->|scrape| exporter
    prom -->|scrape| jmx
    graf -->|PromQL| prom

    classDef svc fill:#e8f1ff,stroke:#2f6fed,color:#0b2a66
    classDef store fill:#fff4e0,stroke:#e08a00,color:#5a3600
    classDef mon fill:#eaf7ee,stroke:#2e9e55,color:#0f4a25
    classDef ui fill:#f3e8ff,stroke:#8b45d6,color:#3b1466
    class producer,consumer svc
    class kafka,pg,t1,t2,t3 store
    class kui,exporter,jmx,prom,graf mon
    class react,swagger ui
```

The same diagrams are available as separate files: [`architecture/architecture.mmd`](architecture/architecture.mmd), [`architecture/kafka-message-flow.mmd`](architecture/kafka-message-flow.mmd) and
[`architecture/control-center-admin-flow.mmd`](architecture/control-center-admin-flow.mmd).

### Message flow

```mermaid
sequenceDiagram
    autonumber
    actor C as Client / React UI
    participant P as kafka-producer-service
    participant K as Kafka demo_events
    participant L as Consumer listener
    participant DB as PostgreSQL
    participant R as demo_events_retry
    participant D as demo_events_dlt
    participant M as Prometheus metrics

    rect rgb(232, 241, 255)
    Note over C,K: Publish
    C->>P: POST /api/orders (X-Correlation-Id)
    P->>P: validate, create orderId, eventId, envelope
    P->>K: send(key=customerId, ORDER_CREATED) acks=all
    alt broker accepts
        K-->>P: partition + offset
        P-->>C: 201 Created (partition, offset)
        P->>M: published counter
    else send fails
        P->>M: publishing error counter
        P-->>C: 5xx / 503 problem details
    end
    end

    rect rgb(234, 247, 238)
    Note over K,DB: Consume
    K->>L: poll() -> record
    L->>L: log "Consumed kafka message", validate event
    alt new event id
        L->>DB: BEGIN, INSERT events, INSERT orders, COMMIT
        L->>K: acknowledge -> commit offset
    else duplicate event id
        L->>DB: existsByEventId = true, nothing written
        L->>K: acknowledge -> commit offset
    else invalid event
        L->>D: publish (no retry)
        L->>K: commit offset of the recovered record
    else processing error
        L->>L: retry in place (exponential back off)
        L->>M: retry attempt metric
        L->>R: still failing: publish to retry topic
        R->>L: after retry-topic-delay-ms
        alt succeeds
            L->>DB: store event + order
        else fails again
            L->>D: publish to dead-letter topic
        end
    end
    end

    rect rgb(255, 240, 240)
    Note over D,DB: Dead letter
    D->>L: dead-letter listener
    L->>DB: INSERT events (status FAILED, error message)
    L->>M: failed in consumer counter
    end

    rect rgb(243, 232, 255)
    Note over C,DB: Operator recovery (Basic auth)
    C->>L: GET /api/events/failed/summary
    L-->>C: failures grouped by error and topic
    C->>L: POST /api/events/{id}/replay or /failed/replay
    L->>DB: load FAILED event (same eventId)
    L->>L: reprocess through EventProcessingService
    alt now succeeds
        L->>DB: update event to PROCESSED, INSERT order
    else fails again
        L->>DB: keep FAILED row, update error message
    end
    L-->>C: replay result
    end
```

### Admin and recovery APIs

```mermaid
flowchart TB
    ui["react-kafka-control-center-ui"]

    subgraph guard["Security and cross-cutting (both services)"]
        cors["CORS<br/>CORS_ALLOWED_ORIGINS<br/>exposes Content-Disposition"]
        auth["AdminAccessInterceptor<br/>HTTP Basic kafka-admin<br/>/api/kafka/**, /api/consumer/**, /api/events/**"]
        corr["X-Correlation-Id<br/>MDC logging"]
        err["Problem details<br/>400 / 401 / 404 / 409 / 503"]
    end

    ui --> cors --> auth --> corr

    subgraph prod["kafka-producer-service :8081"]
        ptopics["Topics<br/>list, create, configs,<br/>partitions, purge, delete"]
        ppub["Publish<br/>single, bulk, order"]
        pcfg["GET /api/kafka/config"]
    end

    subgraph cons["kafka-consumer-service :8082"]
        cev["Events<br/>search, correlation, timeline,<br/>export CSV / JSON"]
        crep["Replay<br/>one or all FAILED events<br/>failed summary"]
        cord["Orders<br/>list, summary, export"]
        cgrp["Consumer groups<br/>lag, reset, reset preview,<br/>skip, delete"]
        clis["Listener control<br/>start, stop, pause, resume"]
        ccfg["GET /api/consumer/config"]
    end

    corr --> prod
    corr --> cons

    kafka[("Kafka<br/>AdminClient + producer")]
    pg[("PostgreSQL")]

    ptopics -->|AdminClient| kafka
    ppub -->|KafkaTemplate| kafka
    pcfg --> kafka
    cgrp -->|AdminClient| kafka
    clis -->|MessageListenerContainer| kafka
    cev --> pg
    cord --> pg
    crep -->|reprocess in one transaction| pg
    crep -.->|"error again: keep FAILED"| pg

    err -.-> ui
```

---

## 2. Technology stack

| Area | Technology |
|---|---|
| Language / runtime | Java 21 (virtual threads enabled in the producer), runtime image `eclipse-temurin:21-jre-alpine` |
| Framework | Spring Boot 3.5.16 (Web MVC, Validation, Actuator), Spring Kafka 3.3, Spring Data JPA (Hibernate 6) in the consumer, Spring Security (HTTP Basic, producer admin API) |
| Messaging | Apache Kafka 3.9.1 in KRaft mode (`apache/kafka` image), Kafka clients 3.9, Kafka `AdminClient` for the management API |
| Database | PostgreSQL 16 (`postgres:16.3-alpine`), PostgreSQL JDBC driver |
| Migrations | Liquibase (plain SQL changesets with rollback statements) |
| Build | Maven 3.9 (multi-module), multi-stage Docker builds |
| Containers | Docker, Docker Compose |
| Metrics | Spring Boot Actuator, Micrometer, Prometheus 3, Grafana 13, kafka-exporter, Prometheus JMX exporter (java agent) |
| Log search | Elasticsearch 8.17, Kibana 8.17, Filebeat 8.17 (JSON logs from container stdout) |
| Kafka UI | Kafbat Kafka UI (the maintained fork of Provectus Kafka UI) |
| API docs | springdoc OpenAPI 2.8 / Swagger UI |
| Logging | SLF4J / Logback, correlation id in every log line, JSON (Logstash format) logs via `SPRING_PROFILES_ACTIVE=json`, enabled in Docker |
| Tests | JUnit 5, Mockito, AssertJ, Awaitility, Spring Security Test, Testcontainers 1.21 (Kafka, PostgreSQL) |
| Code style | Lombok, Java records for DTOs, constructor injection |
| Frontend (separate project) | React 19, Vite, TypeScript (`react-kafka-control-center-ui`) |

---

## 3. Services and ports

| Service | Port | Notes |
|---|---|---|
| Producer microservice | 8081 | REST, Swagger UI at `/swagger-ui.html`, actuator |
| Consumer microservice | 8082 | REST, Swagger UI at `/swagger-ui.html`, actuator |
| Kafka (EXTERNAL listener) | 9092 | for applications on the host: `localhost:9092` |
| Kafka (INTERNAL listener) | 19092 | Docker network only: `kafka:19092` |
| Kafka controller (KRaft) | 9093 | internal quorum port `kafka:9093`, not published to the host |
| Kafka JMX exporter | 7071 | internal, scraped by Prometheus |
| Kafka UI | 8085 | http://localhost:8085 |
| PostgreSQL | 5432 | database `kafka_demo_db` |
| Prometheus | 9090 | http://localhost:9090 |
| Grafana | 3000 | http://localhost:3000 (admin / see `.env`) |
| Kibana | 5601 | http://localhost:5601/app/discover, application logs (see "Kibana" in section 12) |
| Elasticsearch | 9200 | http://localhost:9200, log storage, no authentication |
| kafka-exporter | 9308 | http://localhost:9308/metrics |
| React management UI | 4173 (Docker) / 5173 (dev) | separate project `react-kafka-control-center-ui`, see its README. Both origins are allowed by CORS (`CORS_ALLOWED_ORIGINS`) |

### Application links

Everything below is available after `docker compose up --build -d`.

| Application | URL | Login |
|---|---|---|
| Producer Swagger UI | http://localhost:8081/swagger-ui.html | admin API: `kafka-admin` / `admin` (Authorize button) |
| Producer OpenAPI JSON | http://localhost:8081/v3/api-docs | none |
| Producer health | http://localhost:8081/actuator/health | none |
| Producer Prometheus metrics | http://localhost:8081/actuator/prometheus | none |
| Consumer Swagger UI | http://localhost:8082/swagger-ui.html | none |
| Consumer OpenAPI JSON | http://localhost:8082/v3/api-docs | none |
| Consumer health | http://localhost:8082/actuator/health | none |
| Consumer Prometheus metrics | http://localhost:8082/actuator/prometheus | none |
| Kafka UI | http://localhost:8085 | none |
| Kafka UI, topics | http://localhost:8085/ui/clusters/kafka-demo/all-topics | none |
| Kafka UI, consumer groups | http://localhost:8085/ui/clusters/kafka-demo/consumer-groups | none |
| Prometheus | http://localhost:9090 | none |
| Prometheus targets | http://localhost:9090/targets | none |
| Grafana | http://localhost:3000 | `admin` / `admin` |
| Grafana, Kafka Overview | http://localhost:3000/d/kafka-overview | same |
| Grafana, Kafka Producer Monitoring | http://localhost:3000/d/kafka-producer | same |
| Grafana, Kafka Consumer Monitoring | http://localhost:3000/d/kafka-consumer | same |
| Grafana, Microservices Monitoring | http://localhost:3000/d/microservices | same |
| kafka-exporter metrics | http://localhost:9308/metrics | none |
| Kibana (Discover, application logs) | http://localhost:5601/app/discover | none |
| Kibana, kafka-producer-service dashboard | http://localhost:5601/app/dashboards#/view/producer-dashboard | none |
| Kibana, kafka-consumer-service dashboard | http://localhost:5601/app/dashboards#/view/consumer-dashboard | none |
| Elasticsearch indices | http://localhost:9200/_cat/indices?v | none |
| Kafka bootstrap (host applications) | `localhost:9092` | none (PLAINTEXT) |
| PostgreSQL JDBC | `jdbc:postgresql://localhost:5432/kafka_demo_db` | `kafka_demo` / `admin` |

Postman: import [`collection/spring-boot-kafka-control-center-service.postman_collection.json`](collection/spring-boot-kafka-control-center-service.postman_collection.json)
from the project root. It contains all 32 requests with saved example responses and test scripts. The base URLs, the
admin credentials and the ids of the last created order are collection variables.

Default demo credentials (override in `.env`, copy from `.env.example`):

| Purpose | User | Password |
|---|---|---|
| Kafka admin API (HTTP Basic) | `kafka-admin` | `admin` |
| PostgreSQL | `kafka_demo` | `admin` |
| Grafana | `admin` | `admin` |

These are demo values. Change them in `.env` for anything beyond a local demo. Changing the PostgreSQL password after
the first start needs `docker compose down -v` because the database stores the password when it is initialised.

No credentials exist in the Java code or in `application.yml`; the admin password and database credentials have no
default there and must come from environment variables.

---

## 4. Microservice responsibilities

### kafka-producer-service (8081)

* `POST /api/orders` validates the request, creates `orderId` and `eventId`, wraps the order in an event envelope
  (event id, type, timestamp, correlation id, source service, payload) and publishes it to `demo_events` with the
  customer id as message key.
* `POST /api/kafka/messages` and `/bulk` publish arbitrary JSON, synchronously (waits for the broker ack) or
  asynchronously (returns 202, result is logged and counted in a callback).
* Kafka management API (`/api/kafka/**`, HTTP Basic): topics, partitions, consumer groups, lag and a diagnostic message
  reader. Built on the Kafka `AdminClient` and a group-less `KafkaConsumer`.
* Exposes Actuator, Prometheus metrics (`demo_events_published_*`, `kafka_producer_*`) and Swagger.

### kafka-consumer-service (8082)

* Consumes `demo_events` (consumer group `demo-events-consumer-group`, 3 listener threads), validates, processes and
  stores events and orders in PostgreSQL in one transaction.
* Idempotent: unique constraint on `events.event_id` plus an existence check; duplicates are acknowledged and ignored.
* Two stage retry (in-place back off, then `demo_events_retry`), then `demo_events_dlt`. A dead-letter listener stores
  those records as `FAILED` events so they can be queried.
* REST API for stored events (pagination, sorting, status filter, statistics) and monitoring endpoints.

---

## 5. Project structure

```text
.
â”œâ”€â”€ pom.xml                         parent pom (Spring Boot 3.5.16, Java 21, module list)
â”œâ”€â”€ docker-compose.yml              whole stack
â”œâ”€â”€ .env.example                    all overridable settings
â”œâ”€â”€ architecture/                   Mermaid diagrams (.mmd)
â”œâ”€â”€ manual-setup/                   files for running Kafka and the services manually (section 14a)
â”œâ”€â”€ collection/                     Postman collection (spring-boot-kafka-control-center-service.postman_collection.json)
â”œâ”€â”€ monitoring/
â”‚   â”œâ”€â”€ prometheus/prometheus.yml
â”‚   â”œâ”€â”€ kafka-jmx/                  Kafka image + JMX exporter agent + broker rules (kafka-broker.yml)
â”‚   â”œâ”€â”€ kafka-exporter/README.md    kafka-exporter is started from docker-compose.yml
â”‚   â”œâ”€â”€ filebeat/filebeat.yml       ships producer and consumer logs to Elasticsearch (Kibana)
â”‚   â”œâ”€â”€ kibana/                     dashboards.ndjson (imported by kibana-setup) + generate-dashboards.ps1
â”‚   â””â”€â”€ grafana/
â”‚       â”œâ”€â”€ provisioning/datasources|dashboards
â”‚       â””â”€â”€ dashboards/             kafka-overview.json, kafka-producer.json, kafka-consumer.json, microservices.json
â”œâ”€â”€ kafka-producer-service/
â”‚   â”œâ”€â”€ Dockerfile, pom.xml
â”‚   â””â”€â”€ src/main/java/com/sid/app/kafka/producer
â”‚       â”œâ”€â”€ config      KafkaProducerConfig, KafkaTopicConfig, SecurityConfig, OpenApiConfig, CorrelationIdFilter
â”‚       â”œâ”€â”€ controller  OrderController, KafkaMessageController, KafkaTopicController, KafkaConsumerGroupController
â”‚       â”œâ”€â”€ dto         KafkaEvent, PublishEventRequest/Response, OrderRequest/Response, topic + group DTOs
â”‚       â”œâ”€â”€ exception   GlobalExceptionHandler (RFC 7807), domain exceptions
â”‚       â”œâ”€â”€ kafka       KafkaEventFactory, AdminCalls
â”‚       â”œâ”€â”€ mapper      OrderEventMapper, KafkaAdminMapper
â”‚       â”œâ”€â”€ service     KafkaProducerService, OrderService, KafkaTopicAdminService,
â”‚       â”‚               KafkaConsumerGroupAdminService, KafkaMessageInspectionService
â”‚       â””â”€â”€ constants
â””â”€â”€ kafka-consumer-service/
    â”œâ”€â”€ Dockerfile, pom.xml
    â””â”€â”€ src/main
        â”œâ”€â”€ java/com/sid/app/kafka/consumer
        â”‚   â”œâ”€â”€ config      KafkaConsumerConfig, DeadLetterTopicConfig, StoredEventsMetricsConfig, AppKafkaProperties
        â”‚   â”œâ”€â”€ controller  EventController
        â”‚   â”œâ”€â”€ dto         KafkaEventMessage, OrderPayload, EventResponse, PagedResponse, ConsumerStatsResponse
        â”‚   â”œâ”€â”€ entity      EventEntity, OrderEntity, EventProcessingStatus
        â”‚   â”œâ”€â”€ exception   GlobalExceptionHandler, InvalidEventException, RetryableProcessingException
        â”‚   â”œâ”€â”€ repository  EventRepository, OrderRepository
        â”‚   â”œâ”€â”€ service     EventProcessingService, EventValidator, FailedEventService, EventQueryService, FailureSimulator
        â”‚   â”œâ”€â”€ kafka       KafkaConsumerService, BatchKafkaConsumerService, RetryTopicConsumer,
        â”‚   â”‚               DeadLetterTopicConsumer, EventRecordHandler, ConsumerMetrics
        â”‚   â””â”€â”€ mapper      EventMapper
        â””â”€â”€ resources
            â”œâ”€â”€ application.yml
            â””â”€â”€ db/changelog/ db.changelog-master.yaml, 001..004 SQL changesets
```

Both services are built from the repository root because they share the parent pom; the Dockerfiles live in the
service folders and use the root as build context (see `docker-compose.yml`).

---

## 5a. How the application works (in plain words)

Think of two small programs that never call each other. They only talk through Kafka, a durable message log.

1. **A client creates an order.** `POST /api/orders` reaches the **producer service**. It checks the request
   (`@Valid`), invents an `orderId`, wraps the order in an *event* (an envelope with event id, type, time, correlation id
   and the order as payload) and writes it to the Kafka topic `demo_events`. The customer id is the message *key*,
   so Kafka puts all orders of one customer into the same partition and keeps their order. The producer waits until
   Kafka confirms, then answers `201` with the partition and offset where the message was stored.
2. **Kafka keeps the message.** It stays in the topic for 7 days, whether anybody reads it or not.
3. **The consumer service reads it.** A listener in the **consumer service** takes the message from `demo_events`,
   checks it, and in **one database transaction** saves a row in `events` (the raw event plus its Kafka partition and
   offset) and a row in `orders` (the business data). Only after the commit does it tell Kafka "done"
   (offset commit). If the service crashes before that, Kafka delivers the message again, and the unique `event_id`
   makes sure it is not stored twice.
4. **Things can go wrong, and the application reacts:**

   | Situation | What happens |
   |---|---|
   | Same event delivered twice | Detected by `event_id`, ignored, counted as `duplicate` |
   | Temporary error (for example database down) | Retried 2 more times in place, then moved to `demo_events_retry`, retried again after a delay |
   | Still failing, or the event is invalid, or not even JSON | Moved to `demo_events_dlt` (dead-letter topic) |
   | A record arrives in the dead-letter topic | The consumer stores it with status `FAILED` and the error text, visible at `/api/events/failed` |

5. **You can look inside at any time.** REST APIs of the consumer show what was stored; the producer's admin API shows
   topics, partitions, consumer groups, lag and raw messages; Kafka UI shows the same graphically; Prometheus and
   Grafana show rates, latencies, failures and lag over time.

### Where to start reading the code

| Step | File | Why |
|---|---|---|
| 1 | `kafka-producer-service/.../controller/OrderController.java` | entry point of the order flow |
| 2 | `.../service/OrderService.java` and `KafkaProducerService.java` | event creation, key, headers, sync and async publishing |
| 3 | `kafka-producer-service/.../service/Kafka*AdminService.java`, `KafkaMessageInspectionService.java` | management API (AdminClient, diagnostic consumer) |
| 4 | `kafka-consumer-service/.../kafka/KafkaConsumerService.java` | the listener (one record) |
| 5 | `.../kafka/EventRecordHandler.java` | correlation id, metrics, duplicate detection |
| 6 | `.../service/EventProcessingService.java` | validation, idempotency, the database transaction |
| 7 | `.../config/DeadLetterTopicConfig.java`, `KafkaConsumerConfig.java` | retry, retry topic, dead-letter routing, acknowledgment mode |
| 8 | `.../kafka/RetryTopicConsumer.java`, `DeadLetterTopicConsumer.java`, `service/FailedEventService.java` | second stage and failure storage |
| 9 | `.../controller/EventController.java`, `service/EventQueryService.java` | read API and statistics |
| 10 | `src/main/resources/application.yml` (both services), `db/changelog/*.sql` | configuration and schema |

Every class has a Javadoc that explains its role; non obvious steps have inline comments.

### Layers and conventions

* `controller` only translates HTTP to a service call. `service` holds the logic. `kafka` holds Kafka specific
  components (listeners, factories, metrics). `repository` is Spring Data. `mapper` converts between entities, DTOs
  and Kafka types. `dto` are immutable Java records; JPA entities never leave the service.
* Errors are thrown as exceptions and converted in one place (`GlobalExceptionHandler`) to RFC 7807 JSON.
* Configuration lives in `application.yml`; secrets and environment specific values come from environment variables.
* Logs contain the correlation id: `INFO [kafka-consumer-service,correlationId=demo-1] ...`. Search both services'
  logs for the same id to follow one request: `docker compose logs | grep demo-1`.

### Open the project in IntelliJ IDEA

1. *File > Open*, select the project root folder (the one containing the root `pom.xml`), choose *Open as Project*.
2. Let IntelliJ import the Maven modules `kafka-producer-service` and `kafka-consumer-service`. Use JDK 21.
3. Install the Lombok plugin if IntelliJ does not offer it, and enable *Annotation Processing*.
4. Run `KafkaProducerServiceApplication` and `KafkaConsumerServiceApplication` with the environment variables of
   section 14, or just use Docker Compose for everything.

### Glossary

| Term | Meaning here |
|---|---|
| Event | The JSON envelope written to Kafka (`KafkaEvent`), with a unique `eventId` |
| Topic | Named log in Kafka (`demo_events`, `demo_events_retry`, `demo_events_dlt`) |
| Partition | Ordered sub-log of a topic; the message key decides which one |
| Offset | Position of a message inside one partition |
| Consumer group | Consumers sharing the partitions of a topic; Kafka remembers one committed offset per partition and group |
| Lag | Messages in a partition that the group has not processed yet (end offset minus committed offset) |
| Acknowledgment | The listener's "processed" signal, which commits the offset |
| Idempotent | Processing the same event twice has the same effect as once |
| Retry topic | Topic for records whose first attempts failed; processed later by a separate listener |
| Dead-letter topic (DLT) | Final parking place for records that cannot be processed; stored as `FAILED` for inspection |
| Correlation id | Id of the originating HTTP request, copied into the event, Kafka headers and all logs |
| KRaft | Kafka's built in metadata quorum (no ZooKeeper) |

### Frequently asked questions

* **Why is there no message in the consumer after publishing?** The topics must exist first (step 3 of the demo) and the
  consumer needs up to 10 seconds to notice a new topic. Check `docker compose logs kafka-consumer-service`.
* **How do I run the services without Docker?** Section 14 (`docker compose up -d kafka postgres`, then run the apps).
* **How do I reset everything?** `docker compose down -v` (deletes all data), then `docker compose up --build -d`.
* **How do I change a password or topic name?** Copy `.env.example` to `.env` (credentials) or set
  `KAFKA_TOPIC_EVENTS`, `KAFKA_TOPIC_RETRY`, `KAFKA_TOPIC_DLT` for the services.
* **Which file contains what?** See the tree in section 5; each module is self contained (Dockerfile, pom, `src`).

---

## 6. Quick start and demonstration flow

Requirements: Docker with Compose v2. Java 21 and Maven are only needed for local builds and tests.

```bash
cp .env.example .env          # optional, every value has a default in docker-compose.yml
docker compose up --build -d
docker compose ps             # wait until kafka, postgres and both services are "healthy"
```

On Windows use `curl.exe` (not the PowerShell alias `curl`) and put JSON in a file with `--data-binary "@file.json"`,
or use `Invoke-RestMethod`. The commands below use bash quoting.

Variables used in the examples:

```bash
ADMIN="kafka-admin:admin"      # KAFKA_ADMIN_USERNAME:KAFKA_ADMIN_PASSWORD
```

### Step by step

1. **Verify the broker.**
   ```bash
   docker compose ps kafka                                   # STATUS (healthy)
   docker exec kafka sh -c "KAFKA_OPTS= /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server kafka:19092 | head -1"
   ```
2. **Open Kafka UI** at http://localhost:8085. The cluster `kafka-demo` shows 1 broker (controller type KRAFT).
3. **Create the topics through the management API.** Auto topic creation is disabled on the broker, so this is
   required before publishing.
   ```bash
   for t in demo_events demo_events_retry demo_events_dlt; do
     curl -s -u $ADMIN -X POST http://localhost:8081/api/kafka/topics \
       -H "Content-Type: application/json" \
       -d "{\"topicName\":\"$t\",\"partitions\":3,\"replicationFactor\":1}" ; echo
   done
   ```
   With the provided `docker-compose.yml` this is done for you: `KAFKA_BOOTSTRAP_TOPICS` defaults to `true`, so the producer creates the three topics when it starts (3 partitions, 7 days retention). Set `KAFKA_BOOTSTRAP_TOPICS=false` in `.env` to create them yourself as shown above.
   The consumer starts without the topics and begins consuming within about 10 seconds after they exist
   (`metadata.max.age.ms=10000`).
4. **Verify the topic** through the API (`GET /api/kafka/topics`, `GET /api/kafka/topics/demo_events`) and in Kafka UI
   (Topics â†’ demo_events â†’ Overview, Settings).
5. **Publish an order.**
   ```bash
   curl -s -X POST http://localhost:8081/api/orders -H "Content-Type: application/json" \
     -H "X-Correlation-Id: demo-1" \
     -d '{"customerId":"CUST-1001","productId":"PROD-101","quantity":2,"amount":2500.00}'
   ```
6. **See the message in Kafka UI:** Topics â†’ demo_events â†’ Messages. Key `CUST-1001`, the JSON value and the headers
   `X-Correlation-Id`, `event-id`, `event-type`, `source-service`. Or use the diagnostic API:
   `curl -s -u $ADMIN "http://localhost:8081/api/kafka/topics/demo_events/messages?limit=5"`.
7. **Check that the consumer received it and saved it in PostgreSQL.**
   ```bash
   docker compose logs kafka-consumer-service | grep -E "Consumed|Processed"
   curl -s "http://localhost:8082/api/events?size=5"
   docker exec postgres psql -U kafka_demo -d kafka_demo_db -c "select event_id,event_type,kafka_partition,kafka_offset,processing_status from events order by id desc limit 5;"
   docker exec postgres psql -U kafka_demo -d kafka_demo_db -c "select order_id,customer_id,quantity,amount from orders order by id desc limit 5;"
   ```
8. **Retrieve one event** with `GET /api/events/{eventId}` (use the `eventId` from step 5).
9. **Partition distribution.** Publish orders for several customers and look at the partition in each response, or use
   the bulk endpoint which returns `partitionDistribution`:
   ```bash
   for i in 1 2 3 4 5 6 7 8; do
     curl -s -X POST http://localhost:8081/api/orders -H "Content-Type: application/json" \
       -d "{\"customerId\":\"CUST-20$i\",\"productId\":\"PROD-1\",\"quantity\":1,\"amount\":10.50}" | grep -o '"partition":[0-9]*'
   done
   curl -s -u $ADMIN http://localhost:8081/api/kafka/topics/demo_events/partitions
   ```
   Same key, same partition: repeat the same `customerId` and the partition never changes. With few distinct keys,
   several keys can hash to the same partition.
10. **Consumer groups, offsets, lag.**
    ```bash
    curl -s -u $ADMIN http://localhost:8081/api/kafka/consumer-groups
    curl -s -u $ADMIN http://localhost:8081/api/kafka/consumer-groups/demo-events-consumer-group
    curl -s -u $ADMIN http://localhost:8081/api/kafka/consumer-groups/demo-events-consumer-group/lag
    ```
    To see non zero lag, stop the consumer, publish orders, then look at the lag and start it again:
    ```bash
    docker compose stop kafka-consumer-service
    # publish some orders, then:
    curl -s -u $ADMIN http://localhost:8081/api/kafka/consumer-groups/demo-events-consumer-group/lag   # totalLag > 0
    docker compose start kafka-consumer-service                                                       # lag returns to 0
    ```
    Kafka UI: Consumers â†’ demo-events-consumer-group shows members, assigned partitions, committed offsets and lag.
11. **Retry handling** (transient failure that recovers). A product id starting with `FLAKY` fails the first 3
    attempts and then succeeds:
    ```bash
    curl -s -X POST http://localhost:8081/api/orders -H "Content-Type: application/json" \
      -d '{"customerId":"CUST-3","productId":"FLAKY-1","quantity":1,"amount":5.00}'
    docker compose logs -f kafka-consumer-service     # 3 failed attempts, "Routing record ... to demo_events_retry", then Processed
    ```
    The stored event has `kafkaTopic = demo_events_retry` because it was finally processed from the retry topic.
12. **Dead-letter handling** (permanent failure). A product id starting with `FAIL` always fails:
    ```bash
    curl -s -X POST http://localhost:8081/api/orders -H "Content-Type: application/json" \
      -d '{"customerId":"CUST-4","productId":"FAIL-1","quantity":1,"amount":5.00}'
    curl -s "http://localhost:8082/api/events/failed"          # status FAILED, error message, original topic/partition/offset
    ```
    Invalid message that cannot even be parsed (goes straight to the dead-letter topic, no retries):
    ```bash
    echo "this is not json" | docker exec -i -e KAFKA_OPTS= kafka /opt/kafka/bin/kafka-console-producer.sh \
      --bootstrap-server kafka:19092 --topic demo_events
    curl -s "http://localhost:8082/api/events/failed"          # eventId INVALID-demo_events-<partition>-<offset>
    ```
    Look at `demo_events_retry` and `demo_events_dlt` in Kafka UI to see the forwarded records and their headers
    (`kafka_dlt-original-topic`, `kafka_dlt-exception-message`, ...).
13. **Prometheus** http://localhost:9090: Status â†’ Targets (5 targets UP). Try `demo_events_published_total`,
    `kafka_consumergroup_lag`, `rate(kafka_server_brokertopicmetrics_messagesinpersec_total{topic=""}[1m])`.
14. **Grafana** http://localhost:3000: folder *Kafka Demo* with four dashboards (section 12).
15. **Persistence.** `docker compose down` followed by `docker compose up -d`: events, topics, offsets, Grafana and
    Prometheus data are still there because they live in named volumes. The consumer does not process old messages
    again because offsets were committed.

---

## 7. Kafka design

### Topics

| Topic | Partitions | Purpose |
|---|---|---|
| `demo_events` | 3 | primary topic, written by the producer service |
| `demo_events_retry` | 3 | second processing stage after in-place retries failed |
| `demo_events_dlt` | 3 | dead-letter topic: retries exhausted or invalid message |

Replication factor is 1 because the demo has one broker (`KAFKA_DEFAULT_REPLICATION_FACTOR`). Retention is 7 days
(`KAFKA_LOG_RETENTION_HOURS=168`, topic default; per topic override through `configs` in the create topic request).

### Message format

Key: `customerId` for orders (all orders of one customer land in one partition and are consumed in order).
Value (JSON):

```json
{
  "eventId": "6343651d-4e65-45c8-b2f0-6e0ba342c3c0",
  "eventType": "ORDER_CREATED",
  "eventTimestamp": "2026-12-29T16:20:28.777Z",
  "correlationId": "demo-corr-1",
  "sourceService": "kafka-producer-service",
  "payload": {"orderId": "ORD-...", "customerId": "CUST-1001", "productId": "PROD-101", "quantity": 2, "amount": 2500.00}
}
```

Headers: `X-Correlation-Id`, `event-id`, `event-type`, `source-service`. The producer writes no Java type headers
(`spring.json.add.type.headers=false`), the consumer deserializes into its own `KafkaEventMessage` class
(`spring.json.use.type.headers=false`, `spring.json.value.default.type`). The two services share a JSON contract, not
a class.

### Broker listeners (docker-compose.yml)

| Listener | Address | Used by |
|---|---|---|
| INTERNAL | `kafka:19092` (advertised `kafka:19092`) | containers: both services, Kafka UI, kafka-exporter, inter-broker |
| EXTERNAL | `0.0.0.0:9092` (advertised `localhost:9092`) | applications on your machine, `KAFKA_EXTERNAL_HOST` changes the advertised host |
| CONTROLLER | `kafka:9093` | KRaft quorum, not for clients |

A client first contacts the *bootstrap* address and then reconnects to the *advertised* address returned in the
metadata. If the advertised address is not reachable from the client, the connection works and the first request
hangs. That is why there are two listeners with different advertised hosts.

### Retry and dead-letter flow

```text
demo_events  -- processing fails --> in-place retries (500 ms, 1 s, then record is recovered)
                                  -> publish to demo_events_retry
demo_events_retry (own consumer group, waits retry-topic-delay-ms = 5 s)
             -- processing fails --> 2 retries (1 s apart) -> publish to demo_events_dlt
invalid event / undeserializable --> demo_events_dlt immediately (retrying cannot help)
demo_events_dlt (own consumer group) -> stored in PostgreSQL with status FAILED
```

Why a separate retry topic? The in-place retries block the partition (ordering is kept, throughput is not). After a
few attempts the record moves to the retry topic so the main topic keeps flowing while the failing record waits.

### Batch versus single message consumption

`KAFKA_CONSUMER_MODE=single` (default) uses `KafkaConsumerService`: one record per listener call, manual
acknowledgment (`MANUAL_IMMEDIATE`) after the database commit. `KAFKA_CONSUMER_MODE=batch` activates
`BatchKafkaConsumerService`: one `poll()` result (up to `max.poll.records=50`) per call, offsets committed after the
batch (`BATCH`). Failures use `BatchListenerFailedException(index)`: records before the failing one are committed, the
failing one goes through retry and dead-lettering, the rest is redelivered. Switch with
`KAFKA_CONSUMER_MODE=batch docker compose up -d kafka-consumer-service` and watch the log line
`Received batch of N records`. Use `bulk` publishing to produce enough records for visible batches.

---

## 8. Configuration reference

### Producer: `kafka-producer-service/src/main/resources/application.yml`

| Property | Value | Meaning |
|---|---|---|
| `spring.kafka.bootstrap-servers` | `${KAFKA_BOOTSTRAP_SERVERS:localhost:9092}` | initial broker address. Docker: `kafka:19092` |
| `producer.key-serializer` / `value-serializer` | `StringSerializer` / `JsonSerializer` | message key as text, value as JSON |
| `producer.acks` | `all` | the leader answers only after all in-sync replicas have the record. No acknowledged message is lost while one in-sync replica survives |
| `producer.compression-type` | `gzip` | batches are compressed on the wire and on disk; saves bandwidth, costs CPU |
| `producer.batch-size` | `32KB` | maximum bytes the producer collects per partition before sending |
| `producer.buffer-memory` | `32MB` | memory for records waiting to be sent; `send()` blocks when full |
| `enable.idempotence` | `true` | broker discards duplicates caused by producer retries (needs `acks=all`) |
| `max.in.flight.requests.per.connection` | `5` | parallel unacknowledged requests; 5 is the maximum that keeps ordering with idempotence |
| `linger.ms` | `5` | wait up to 5 ms to fill a batch: more throughput, slightly more latency |
| `retries` | `2147483647` | retry transient errors until `delivery.timeout.ms` |
| `delivery.timeout.ms` | `15000` | upper bound for `send()` to succeed or fail, including retries |
| `request.timeout.ms` | `5000` | wait for one broker response |
| `max.block.ms` | `8000` | how long `send()` waits for metadata (unknown topic) before failing |
| `spring.json.add.type.headers` | `false` | do not add Java class names to headers |
| `app.kafka.topics.*` | `demo_events`, `.retry`, `.dlt` | topic names; `bootstrap-enabled` (env `KAFKA_BOOTSTRAP_TOPICS`) creates them at start up. Default `false` in `application.yml`, `true` in `docker-compose.yml` |
| `app.kafka.topic-defaults.*` | 3 partitions, RF 1, 7 days | defaults for start up topic creation |
| `app.kafka.publish.sync-timeout-ms` | `10000` | wait for the ack in SYNC mode |
| `app.kafka.admin.delete-enabled` | `false` | topic deletion through the API is off by default |
| `app.kafka.admin.inspect-max-limit` | `100` | maximum messages returned by the diagnostic reader |
| `app.security.admin.username/password` | env only | HTTP Basic credentials for `/api/kafka/**` |

### Consumer: `kafka-consumer-service/src/main/resources/application.yml`

| Property | Value | Meaning |
|---|---|---|
| `consumer.group-id` | `demo-events-consumer-group` | consumers with the same group id share the partitions of a topic. Retry and dead-letter listeners use their own groups |
| `consumer.auto-offset-reset` | `earliest` | where a group without a committed offset starts. `latest` would skip existing messages |
| `consumer.enable-auto-commit` | `false` | the listener container commits offsets after processing (manual acknowledgment) |
| `consumer.max-poll-records` | `50` | maximum records per `poll()`, also the maximum batch size |
| `consumer.key-deserializer` | `StringDeserializer` | |
| `consumer.value-deserializer` | `ErrorHandlingDeserializer` | wraps the JSON deserializer; a bad message becomes a `DeserializationException` instead of an endless failing poll |
| `spring.deserializer.value.delegate.class` | `JsonDeserializer` | the real deserializer |
| `spring.json.trusted.packages` | `com.sid.app.kafka.consumer.dto` | the only package whose classes may be instantiated from JSON (protection against deserialization gadgets) |
| `spring.json.use.type.headers` | `false` | ignore producer class names |
| `spring.json.value.default.type` | `KafkaEventMessage` | target class |
| `isolation.level` | `read_committed` | do not read records of aborted transactions (no transactions are used here) |
| `session.timeout.ms` | `30000` | the broker removes a consumer without heartbeat after this time and rebalances |
| `heartbeat.interval.ms` | `10000` | about one third of the session timeout |
| `max.poll.interval.ms` | `300000` | maximum time between `poll()` calls; processing plus back off of one batch must fit in it |
| `metadata.max.age.ms` | `10000` | topics created later are discovered within 10 s |
| `allow.auto.create.topics` | `false` | consumers never create topics |
| `listener.missing-topics-fatal` | `false` | start even if topics do not exist yet |
| `app.kafka.consumer.mode` | `single` | `single` or `batch` (section 7) |
| `app.kafka.consumer.concurrency` | `3` | listener threads for the main topic, at most the partition count |
| `app.kafka.retry.in-place-*` | 2 retries, 500 ms start, x2, max 5 s | blocking retries on the main listener |
| `app.kafka.retry.retry-topic-*` | 5 s delay, 2 retries, 1 s apart | second stage on the retry topic |
| `app.kafka.simulation.*` | `FAIL`, `FLAKY`, 3 | demo failure triggers by product id prefix |
| `spring.datasource.hikari.*` | max 10, min idle 2, 10 s timeout | connection pool; at least listener threads (3) + REST threads in use |
| `spring.jpa.hibernate.ddl-auto` | `validate` | Hibernate only checks the schema, Liquibase owns it |

Environment overrides: every `${VAR:default}` in both files, for example `KAFKA_BOOTSTRAP_SERVERS`, `DB_HOST`,
`DB_USERNAME`, `DB_PASSWORD`, `KAFKA_CONSUMER_MODE`, `KAFKA_CONSUMER_CONCURRENCY`, `KAFKA_RETRY_TOPIC_DELAY_MS`.

### Broker: `docker-compose.yml`

| Setting | Meaning |
|---|---|
| `KAFKA_PROCESS_ROLES=broker,controller` | one KRaft node plays both roles, no ZooKeeper |
| `KAFKA_CONTROLLER_QUORUM_VOTERS=1@kafka:9093` | the voter list of the metadata quorum |
| `KAFKA_ADVERTISED_LISTENERS` | addresses given to clients (see section 7) |
| `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false` | topics only through the admin API / AdminClient |
| `KAFKA_NUM_PARTITIONS=3` | default partitions for topics created without a count |
| `KAFKA_DEFAULT_REPLICATION_FACTOR` / `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR` | 1 on a single broker; use 3 in a real cluster |
| `KAFKA_MIN_INSYNC_REPLICAS=1` | with `acks=all`, writes need this many in-sync replicas |
| `KAFKA_LOG_RETENTION_HOURS=168` | time based retention (also `log.retention.bytes` for size based) |
| `KAFKA_LOG_SEGMENT_BYTES` | segment size; retention deletes whole segments only |
| `KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0` | no start up delay for the first rebalance (demo speed) |

---

## 9. Delivery guarantees, transactions and idempotency

Kafka and PostgreSQL are two systems and **do not share a transaction**. This project does not claim distributed
exactly-once processing. The guarantees are:

* **Producer to Kafka:** `acks=all` + `enable.idempotence=true` means an acknowledged record is stored once in the
  partition even if the producer retries. If the producer crashes after sending but before the HTTP response, the
  caller may retry the HTTP call and create a second event with a new event id. Real systems pass a client supplied
  idempotency key; this demo keeps the generated event id for simplicity.
* **Kafka to consumer:** at-least-once. The consumer commits an offset only after the database transaction committed
  (`MANUAL_IMMEDIATE`, `acknowledge()` after `EventProcessingService.process` returned).
* **Failure window:** if the service crashes after the database commit but before the offset commit, Kafka redelivers
  the record. Without protection it would be stored twice.
* **Protection (idempotent consumer):** `events.event_id` has a unique index and `existsByEventId` is checked first.
  A redelivery is detected, logged as duplicate, counted (`demo_events_processed_total{result="duplicate"}`) and
  acknowledged. If two deliveries race past the check, the unique constraint rejects the second insert; the handler
  catches the `DataIntegrityViolationException`, confirms the event exists and treats it as a duplicate.
* **Net effect:** at-least-once delivery plus idempotent processing gives *effectively-once* results in the database.
* **Transaction boundary:** the event row and the order row are written in one `@Transactional` method. If the order
  insert fails, the event row is rolled back too (covered by an integration test using a duplicate `order_id`).
* **Recovered records:** after retries are exhausted the record is published to the next topic and
  `DefaultErrorHandler.setCommitRecovered(true)` commits its offset. Without this setting, manual acknowledgment would
  leave the offset uncommitted and the record would be redelivered after a restart.
* **Kafka transactions** (`transactional.id`, `read_committed`) make writes to several Kafka topics and offset commits
  atomic *within Kafka*. They cannot make a PostgreSQL commit and a Kafka commit atomic. The consumer is set to
  `read_committed` so it would ignore aborted transactional writes, but the demo producer is not transactional.
  An outbox table (write the event into the database in the business transaction, publish it from there) would be the
  next step to remove the dual-write problem on the producer side.

---

## 10. Database and Liquibase

PostgreSQL database `kafka_demo_db`. The schema is created and changed only by Liquibase
(`spring.jpa.hibernate.ddl-auto=validate`). Master file:
`kafka-consumer-service/src/main/resources/db/changelog/db.changelog-master.yaml`.

| Changeset file | Content | Rollback |
|---|---|---|
| `001-create-events-table.sql` | table `events` with all columns of the requirement, `processing_status` default `PROCESSED`, check constraint for non negative partition and offset | drop table |
| `002-add-event-indexes.sql` | unique index `ux_events_event_id` (idempotency), indexes on `event_type`, `processing_status`, `(kafka_topic, kafka_partition, kafka_offset)` | drop indexes |
| `003-add-processing-status.sql` | check constraint `processing_status IN ('PROCESSED','FAILED')`, partial index for failed events | drop constraint / index |
| `004-create-orders-table.sql` | table `orders` (`amount NUMERIC(19,2)`, unique `order_id`, foreign key to `events.event_id`, positive quantity/amount checks) | drop table |

The changesets are Liquibase "formatted SQL" files (`--changeset`, `--rollback`), included by the YAML master file in order.

Table `events`:

| Column | Type | Description |
|---|---|---|
| `id` | bigint identity PK | |
| `event_id` | varchar(100) unique | event identifier from the producer |
| `event_type` | varchar(100) | |
| `event_payload` | text | original JSON payload (raw text for unparsable messages) |
| `correlation_id` | varchar(100) | |
| `source_service` | varchar(100) | |
| `kafka_topic`, `kafka_partition`, `kafka_offset` | varchar / int / bigint | where the message came from. For `FAILED` rows: the first hop (`demo_events`) taken from the dead-letter headers |
| `processing_status` | varchar(20) | `PROCESSED` / `FAILED` |
| `received_at`, `processed_at` | timestamptz | |
| `error_message` | varchar(2000) | failure reason for `FAILED` rows |
| `created_at`, `updated_at` | timestamptz | |

Money is `BigDecimal` in Java and `NUMERIC(19,2)` in the database. Connection pool: HikariCP, `maximum-pool-size=10`,
`connection-timeout=10 s`, `max-lifetime=25 min`. Credentials come from `DB_USERNAME` / `DB_PASSWORD`.

Useful queries:

```bash
docker exec postgres psql -U kafka_demo -d kafka_demo_db -c "select processing_status, count(*) from events group by 1;"
docker exec postgres psql -U kafka_demo -d kafka_demo_db -c "select id,author,filename from databasechangelog;"
```

---

## 11. REST API

Swagger UI: http://localhost:8081/swagger-ui.html (producer, use *Authorize* for the admin API) and
http://localhost:8082/swagger-ui.html (consumer). Errors use RFC 7807 `application/problem+json` with `title`,
`detail`, `timestamp`, `correlationId` and, for validation, `errors`.

### Producer: business API (open)

| Method | Endpoint | Description | Success |
|---|---|---|---|
| POST | `/api/orders` | create order, publish `ORDER_CREATED` to `demo_events` | 201 |

Request validation: `customerId` / `productId` required, letters, digits, `.`, `_`, `-`; `quantity >= 1`;
`amount >= 0.01` with at most 2 decimals. Invalid: 400. Kafka unavailable or topic missing: 503.

```bash
curl -s -X POST http://localhost:8081/api/orders -H "Content-Type: application/json" -H "X-Correlation-Id: demo-corr-1" \
  -d '{"customerId":"CUST-1001","productId":"PROD-101","quantity":2,"amount":2500.00}'
```
```json
{
  "orderId": "ORD-64972fd0-0e26-4a7e-a49f-d685dc843f74",
  "publishResult": {
    "eventId": "6343651d-4e65-45c8-b2f0-6e0ba342c3c0",
    "correlationId": "demo-corr-1",
    "eventType": "ORDER_CREATED",
    "topic": "demo_events",
    "key": "CUST-1001",
    "partition": 2,
    "offset": 0,
    "publishedAt": "2026-12-29T16:20:28.777Z",
    "mode": "SYNC",
    "status": "PUBLISHED"
  }
}
```

Validation error (400):

```json
{"type":"about:blank","title":"Validation failed","status":400,"detail":"Request validation failed","instance":"/api/orders",
 "timestamp":"2026-12-29T16:32:59.985887480Z","correlationId":"61892bf3-1a06-4534-8956-00cff398ba4f",
 "errors":["amount: must be greater than or equal to 0.01","customerId: must contain only letters, digits, '.', '_' or '-'",
           "customerId: must not be blank","quantity: must be greater than or equal to 1"]}
```

### Producer: Kafka management API (HTTP Basic, role KAFKA_ADMIN)

Unauthenticated calls return 401. Destructive operations are disabled unless configured.

| Method | Endpoint | Description |
|---|---|---|
| POST | `/api/kafka/topics` | create topic (201, 409 if it exists, 400 for invalid replication factor) |
| GET | `/api/kafka/topics` | list topics |
| GET | `/api/kafka/topics/{topicName}` | details: configs, partitions, offsets (404 if unknown) |
| GET | `/api/kafka/topics/{topicName}/partitions` | leader, replicas, ISR, begin/end offset, message count |
| DELETE | `/api/kafka/topics/{topicName}` | delete topic. **403 unless `KAFKA_ADMIN_DELETE_ENABLED=true`** |
| POST | `/api/kafka/messages` | publish one message, `mode` SYNC (200) or ASYNC (202) |
| POST | `/api/kafka/messages/bulk` | publish up to 500 messages, returns partition distribution |
| GET | `/api/kafka/topics/{topicName}/messages` | inspect messages (`partition`, `offset`, `limit`) |
| GET | `/api/kafka/consumer-groups` | list consumer groups |
| GET | `/api/kafka/consumer-groups/{groupId}` | state, assignor, members and assigned partitions |
| GET | `/api/kafka/consumer-groups/{groupId}/lag` | committed offset, log end offset and lag per partition |
| GET | `/api/kafka/cluster` | cluster id, controller, brokers, topic/partition counts, under-replicated and offline partitions |
| GET | `/api/kafka/cluster/brokers/{brokerId}/configs` | effective broker configuration with source (sensitive values hidden, 404 for an unknown broker) |
| PUT | `/api/kafka/topics/{topicName}/configs` | change topic configs, body `{"configs":{"retention.ms":"86400000"}}`. A blank value restores the broker default. Internal topics are refused (400) |
| POST | `/api/kafka/topics/{topicName}/partitions` | increase the partition count, body `{"totalPartitions":6}`. Only an increase is possible (400 otherwise) |
| DELETE | `/api/kafka/topics/{topicName}/messages` | purge records without deleting the topic. Optional `partition` and `beforeOffset`. **403 unless `KAFKA_ADMIN_DELETE_ENABLED=true`** |
| POST | `/api/kafka/consumer-groups/{groupId}/offsets/reset` | reset committed offsets, strategy `EARLIEST`, `LATEST`, `OFFSET` or `TIMESTAMP`. **409 while the group has active members** |
| DELETE | `/api/kafka/consumer-groups/{groupId}` | delete an empty group (409 if it has members). **403 unless `KAFKA_ADMIN_DELETE_ENABLED=true`** |
| POST | `/api/kafka/consumer-groups/{groupId}/offsets/reset/preview` | dry run of an offset reset: previous and new offsets per partition, whether it can be applied now. Changes nothing |
| POST | `/api/kafka/consumer-groups/{groupId}/offsets/skip` | skip the next message of one partition, body `{"topic":"demo_events","partition":0}`. The group must be EMPTY (409 otherwise) |
| GET | `/api/kafka/config` | effective producer configuration: topics, topic defaults, timeouts, whether delete is enabled. No secrets |

```bash
ADMIN="kafka-admin:admin"

# cluster overview and broker 1 configuration
curl -s -u $ADMIN http://localhost:8081/api/kafka/cluster
curl -s -u $ADMIN http://localhost:8081/api/kafka/cluster/brokers/1/configs

# change retention to one day, then restore the default with a blank value
curl -s -u $ADMIN -X PUT http://localhost:8081/api/kafka/topics/demo_events/configs \
  -H "Content-Type: application/json" -d '{"configs":{"retention.ms":"86400000"}}'
curl -s -u $ADMIN -X PUT http://localhost:8081/api/kafka/topics/demo_events/configs \
  -H "Content-Type: application/json" -d '{"configs":{"retention.ms":""}}'

# add partitions (keyed messages may map to a different partition afterwards)
curl -s -u $ADMIN -X POST http://localhost:8081/api/kafka/topics/demo_events/partitions \
  -H "Content-Type: application/json" -d '{"totalPartitions":6}'

# purge: all partitions, or only partition 2 before offset 10 (needs KAFKA_ADMIN_DELETE_ENABLED=true)
curl -s -u $ADMIN -X DELETE "http://localhost:8081/api/kafka/topics/demo_events/messages"
curl -s -u $ADMIN -X DELETE "http://localhost:8081/api/kafka/topics/demo_events/messages?partition=2&beforeOffset=10"

# replay a topic from the beginning: stop the consumer listeners first (see consumer API), then reset
curl -s -u $ADMIN -X POST http://localhost:8081/api/kafka/consumer-groups/demo-events-consumer-group/offsets/reset \
  -H "Content-Type: application/json" -d '{"topic":"demo_events","strategy":"EARLIEST"}'
# reset one partition to a time (epoch milliseconds)
curl -s -u $ADMIN -X POST http://localhost:8081/api/kafka/consumer-groups/demo-events-consumer-group/offsets/reset \
  -H "Content-Type: application/json" -d '{"topic":"demo_events","partition":0,"strategy":"TIMESTAMP","value":1767000000000}'

# create topic with a custom retention
curl -s -u $ADMIN -X POST http://localhost:8081/api/kafka/topics -H "Content-Type: application/json" \
  -d '{"topicName":"demo_events","partitions":3,"replicationFactor":1,"configs":{"retention.ms":"86400000"}}'

curl -s -u $ADMIN http://localhost:8081/api/kafka/topics
curl -s -u $ADMIN http://localhost:8081/api/kafka/topics/demo_events/partitions

# generic publish, synchronous
curl -s -u $ADMIN -X POST http://localhost:8081/api/kafka/messages -H "Content-Type: application/json" \
  -d '{"key":"user-1","eventType":"USER_REGISTERED","payload":{"user":"alice"}}'

# asynchronous (HTTP 202, no partition/offset in the response, result is logged)
curl -s -u $ADMIN -X POST http://localhost:8081/api/kafka/messages -H "Content-Type: application/json" \
  -d '{"key":"user-1","eventType":"PING","payload":{"n":1},"mode":"ASYNC"}'

# bulk
curl -s -u $ADMIN -X POST http://localhost:8081/api/kafka/messages/bulk -H "Content-Type: application/json" \
  -d '{"messages":[{"key":"A","eventType":"T","payload":{"n":1}},{"key":"B","eventType":"T","payload":{"n":2}}]}'

# inspect: last 10 messages of all partitions, one partition from an offset, latest message of a partition
curl -s -u $ADMIN "http://localhost:8081/api/kafka/topics/demo_events/messages?limit=10"
curl -s -u $ADMIN "http://localhost:8081/api/kafka/topics/demo_events/messages?partition=2&offset=0&limit=5"
curl -s -u $ADMIN "http://localhost:8081/api/kafka/topics/demo_events/messages?partition=2&limit=1"
```

Create topic response (shortened):

```json
{"name":"demo_events","internal":false,"topicId":"FjYM87nnS42BumpMTlJf5Q","partitionCount":3,"replicationFactor":1,
 "configs":{"retention.ms":"604800000","cleanup.policy":"delete","...":"..."},
 "partitions":[{"partition":0,"leader":1,"replicas":[1],"inSyncReplicas":[1],"beginningOffset":0,"endOffset":0,"messageCount":0}]}
```

Consumer group lag:

```json
{"groupId":"demo-events-consumer-group","totalLag":0,"partitions":[
  {"topic":"demo_events","partition":0,"currentOffset":5,"logEndOffset":5,"lag":0},
  {"topic":"demo_events","partition":1,"currentOffset":1,"logEndOffset":1,"lag":0},
  {"topic":"demo_events","partition":2,"currentOffset":5,"logEndOffset":5,"lag":0}]}
```

**How message inspection works.** `KafkaMessageInspectionService` opens a short lived `KafkaConsumer` with **no
`group.id`**, `enable.auto.commit=false`, and uses `assign()` + `seek()` instead of `subscribe()`. It never joins a
group, never triggers a rebalance and never commits an offset, so `demo-events-consumer-group` is unaffected (an
integration test asserts that the call creates no consumer group).

* Without `offset`, the **latest** `limit` messages are returned (per partition `ceil(limit / partitions)` when no
  partition is given, merged by timestamp). With `offset`, `partition` is required and reading starts there.
* An offset older than the earliest retained offset is moved up to it: **Kafka deletes data by retention**, so only
  messages still in the log can be read. Kafka is not a database; there is no search by content.
* `limit` is capped (`app.kafka.admin.inspect-max-limit`, default 100) and values longer than 16 KB are truncated.
* Values are shown as text. Offsets shown are those of the log, never of a consumer group.

### Consumer API (open)

| Method | Endpoint | Description |
|---|---|---|
| GET | `/api/events` | all events, `page`, `size` (max 100), `sort=field,asc|desc` (default `receivedAt,desc`) |
| GET | `/api/events/{eventId}` | event details (404 if unknown) |
| GET | `/api/events/status/{status}` | `PROCESSED` or `FAILED` (case insensitive, paginated) |
| GET | `/api/events/failed` | events that ended in the dead-letter topic (paginated) |
| GET | `/api/events/consumer-stats` | statistics from the database and runtime counters |
| GET | `/api/events/search` | filtered search: `eventType`, `status`, `correlationId`, `topic`, `partition`, `from`, `to` (ISO-8601), `text` (event id or payload, case insensitive) plus `page`, `size`, `sort` |
| GET | `/api/events/correlation/{correlationId}` | every event of one request flow, oldest first |
| GET | `/api/events/timeline?hours=24` | events per hour (1-168 hours) split into processed and failed, empty hours included |
| GET | `/api/events/topics` | Kafka topics that appear in stored events |
| GET | `/api/events/failed/summary?limit=20` | FAILED events grouped by cause (ids and numbers in the message replaced by placeholders), most frequent first, with count, last seen, an example event id and the affected event types |
| POST | `/api/events/{eventId}/replay` | send one FAILED event back to the main topic so it is processed again. **Admin Basic auth**. 409 if the event is not FAILED or cannot be replayed, 404 if unknown |
| POST | `/api/events/failed/replay?eventType=&limit=50` | replay the oldest FAILED events (1-100), optionally one event type. Events that cannot be replayed are listed in `errors`. **Admin Basic auth** |
| GET | `/api/events/export?format=csv|json&limit=1000` | download events. Accepts the same filters as `/search` (`eventType`, `status`, `correlationId`, `topic`, `partition`, `from`, `to`, `text`). Max 10000 rows. CSV starts with a UTF-8 byte order mark and neutralises spreadsheet formulas |
| GET | `/api/orders/export?format=csv|json&customerId=&limit=1000` | download orders, same rules |
| GET | `/api/consumer/config` | effective consumer configuration: mode, concurrency, topics, groups, retry timing and the failure-simulation prefixes. No secrets |
| GET | `/api/orders` | orders created from `ORDER_CREATED` events, paged, optional `customerId` |
| GET | `/api/orders/summary` | order count, unique customers, total and average amount |
| GET | `/api/orders/{orderId}` | one order (404 if unknown) |
| GET | `/api/consumer/listeners` | Kafka listeners with state (running, paused), group, topics and assigned partitions |
| GET | `/api/consumer/listeners/{id}` | one listener (404 if unknown) |
| POST | `/api/consumer/listeners/{id}/pause` | stop fetching, keep the group membership. **Admin Basic auth** |
| POST | `/api/consumer/listeners/{id}/resume` | continue after a pause. **Admin Basic auth** |
| POST | `/api/consumer/listeners/{id}/stop` | stop and leave the group (group becomes EMPTY). **Admin Basic auth** |
| POST | `/api/consumer/listeners/{id}/start` | start a stopped listener. **Admin Basic auth** |

**Replaying failed events.** A FAILED event is stored with its payload, so it can be sent again after the cause was fixed
(for example a duplicate order id removed, or a bug fixed and the consumer redeployed).

1. `POST /api/events/{eventId}/replay` publishes a new record to the main topic with the **same event id**. The key is the
   payload's `customerId` when present (same partition as the original order), otherwise the event id. The record has the
   header `replayed=true`, and the original correlation id is kept.
2. The consumer sees that the stored event is FAILED and processes it again instead of ignoring it as a duplicate. On success
   the stored row becomes **PROCESSED** (error cleared, new partition and offset, order created). If it fails again it goes
   through the retries and the dead-letter topic as usual, and the row stays FAILED with the **latest error**.
3. Events whose original message was not readable (id starts with `INVALID-`) or whose payload is not valid JSON cannot be
   replayed (409). A PROCESSED event is never replayed (409), so replaying cannot create duplicates.

Replay and listener control use the same admin credentials (`POST` under `/api/consumer/**` and `/api/events/**`).

```bash
curl -s http://localhost:8082/api/events/failed/summary
curl -s -u kafka-admin:admin -X POST http://localhost:8082/api/events/<eventId>/replay
curl -s -u kafka-admin:admin -X POST "http://localhost:8082/api/events/failed/replay?eventType=ORDER_CREATED&limit=20"
curl -s -o events.csv "http://localhost:8082/api/events/export?format=csv&status=FAILED"
curl -s -u kafka-admin:admin -X POST http://localhost:8081/api/kafka/consumer-groups/demo-events-consumer-group/offsets/reset/preview \
  -H "Content-Type: application/json" -d '{"topic":"demo_events","strategy":"EARLIEST"}'
```

Listener control (`POST /api/consumer/**`) is protected with the same credentials as the producer admin API
(`KAFKA_ADMIN_USERNAME`, `KAFKA_ADMIN_PASSWORD`, passed to the consumer container by `docker-compose.yml`).
Without a valid `Authorization: Basic` header it returns 401; if no credentials are configured it returns 403, so the
endpoints are never open by accident. Reads stay open. Pausing or stopping a listener keeps messages in Kafka until
the listener runs again. Listener ids are `events-single-listener` (or `events-batch-listener`),
`events-retry-listener` and `events-dlt-listener`.

```bash
curl -s "http://localhost:8082/api/events/search?eventType=ORDER_CREATED&status=FAILED&text=FAIL"
curl -s "http://localhost:8082/api/events/search?from=2026-12-29T00:00:00Z&to=2026-12-30T00:00:00Z"
curl -s http://localhost:8082/api/events/correlation/demo-corr-1
curl -s "http://localhost:8082/api/events/timeline?hours=12"
curl -s "http://localhost:8082/api/orders?customerId=CUST-1001&sort=amount,desc"
curl -s http://localhost:8082/api/orders/summary

curl -s http://localhost:8082/api/consumer/listeners
curl -s -u kafka-admin:admin -X POST http://localhost:8082/api/consumer/listeners/events-single-listener/stop
curl -s -u kafka-admin:admin -X POST http://localhost:8082/api/consumer/listeners/events-single-listener/start
```

```bash
curl -s "http://localhost:8082/api/events?page=0&size=5&sort=receivedAt,desc"
curl -s "http://localhost:8082/api/events?sort=eventType,asc&size=20"
curl -s http://localhost:8082/api/events/6343651d-4e65-45c8-b2f0-6e0ba342c3c0
curl -s http://localhost:8082/api/events/status/PROCESSED
curl -s http://localhost:8082/api/events/failed
curl -s http://localhost:8082/api/events/consumer-stats
```

```json
{"content":[{"id":1,"eventId":"6343651d-...","eventType":"ORDER_CREATED",
  "eventPayload":"{\"orderId\":\"ORD-64972fd0-...\",\"customerId\":\"CUST-1001\",\"productId\":\"PROD-101\",\"quantity\":2,\"amount\":2500.00}",
  "correlationId":"demo-corr-1","sourceService":"kafka-producer-service","kafkaTopic":"demo_events","kafkaPartition":2,
  "kafkaOffset":0,"processingStatus":"PROCESSED","receivedAt":"...","processedAt":"...","createdAt":"...","updatedAt":"..."}],
 "page":0,"size":5,"totalElements":31,"totalPages":7,"sort":"receivedAt: DESC"}
```

```json
{"storedTotal":31,"storedProcessed":30,"storedFailed":1,"storedByEventType":{"ORDER_CREATED":26,"PING":1,"USER_REGISTERED":4},
 "lastProcessedAt":"2026-12-29T16:33:00.687250Z","runtimeConsumed":19,"runtimeProcessed":10,"runtimeDuplicates":0,
 "runtimeProcessingFailures":9,"runtimeRoutedToRetryTopic":2,"runtimeRoutedToDeadLetterTopic":1,"runtimeDeadLetterRecorded":1}
```

`stored*` values come from PostgreSQL and survive restarts. `runtime*` counters belong to the running instance.
An unknown sort property returns 400, an unknown status 400, an unknown event id 404.

---

### Endpoint reference with request and response

Base URLs: producer `http://localhost:8081`, consumer `http://localhost:8082`. Admin endpoints need
`-u kafka-admin:admin`. All of them are also in the Postman collection (`collection/` folder).
Error responses always use this shape: `{"type","title","status","detail","instance","timestamp","correlationId"}`.

| # | Service | Method and path | Auth | Success | Errors |
|---|---|---|---|---|---|
| 1 | producer | `POST /api/orders` | none | 201 | 400 validation, 503 Kafka |
| 2 | producer | `POST /api/kafka/topics` | admin | 201 | 400, 401, 409 exists, 502 |
| 3 | producer | `GET /api/kafka/topics` | admin | 200 | 401, 502 |
| 4 | producer | `GET /api/kafka/topics/{topicName}` | admin | 200 | 401, 404 |
| 5 | producer | `GET /api/kafka/topics/{topicName}/partitions` | admin | 200 | 401, 404 |
| 6 | producer | `DELETE /api/kafka/topics/{topicName}` | admin | 204 | 401, 403 disabled, 404 |
| 7 | producer | `POST /api/kafka/messages` | admin | 200 SYNC, 202 ASYNC | 400, 401, 503 |
| 8 | producer | `POST /api/kafka/messages/bulk` | admin | 200 | 400, 401 |
| 9 | producer | `GET /api/kafka/topics/{topicName}/messages` | admin | 200 | 400, 401, 404 |
| 10 | producer | `GET /api/kafka/consumer-groups` | admin | 200 | 401, 502 |
| 11 | producer | `GET /api/kafka/consumer-groups/{groupId}` | admin | 200 | 401, 404 |
| 12 | producer | `GET /api/kafka/consumer-groups/{groupId}/lag` | admin | 200 | 401, 404 |
| 13 | consumer | `GET /api/events` | none | 200 | 400 bad sort |
| 14 | consumer | `GET /api/events/{eventId}` | none | 200 | 404 |
| 15 | consumer | `GET /api/events/status/{status}` | none | 200 | 400 bad status |
| 16 | consumer | `GET /api/events/failed` | none | 200 | |
| 17 | consumer | `GET /api/events/consumer-stats` | none | 200 | |

**1. `POST /api/orders`**

```json
{"customerId": "CUST-1001", "productId": "PROD-101", "quantity": 2, "amount": 2500.00}
```
```json
{"orderId": "ORD-64972fd0-0e26-4a7e-a49f-d685dc843f74",
 "publishResult": {"eventId": "6343651d-4e65-45c8-b2f0-6e0ba342c3c0", "correlationId": "demo-corr-1",
   "eventType": "ORDER_CREATED", "topic": "demo_events", "key": "CUST-1001", "partition": 2, "offset": 0,
   "publishedAt": "2026-12-29T16:20:28.777Z", "mode": "SYNC", "status": "PUBLISHED"}}
```

**2. `POST /api/kafka/topics`** (optional `configs` map for topic settings)

```json
{"topicName": "demo_events", "partitions": 3, "replicationFactor": 1, "configs": {"retention.ms": "86400000"}}
```
Response 201 with `Location: /api/kafka/topics/demo_events`:
```json
{"name": "demo_events", "internal": false, "topicId": "FjYM87nnS42BumpMTlJf5Q", "partitionCount": 3,
 "replicationFactor": 1, "configs": {"retention.ms": "86400000", "cleanup.policy": "delete"},
 "partitions": [{"partition": 0, "leader": 1, "replicas": [1], "inSyncReplicas": [1],
                 "beginningOffset": 0, "endOffset": 0, "messageCount": 0}]}
```
409 body: `{"title": "Conflict", "status": 409, "detail": "Topic already exists", ...}`

**3. `GET /api/kafka/topics`** request has no body.

```json
[{"name": "__consumer_offsets", "internal": true}, {"name": "demo_events", "internal": false},
 {"name": "demo_events_dlt", "internal": false}, {"name": "demo_events_retry", "internal": false}]
```

**4. `GET /api/kafka/topics/demo_events`** returns the same body as the create response (all topic configs included).

**5. `GET /api/kafka/topics/demo_events/partitions`**

```json
[{"partition": 0, "leader": 1, "replicas": [1], "inSyncReplicas": [1],
  "beginningOffset": 0, "endOffset": 5, "messageCount": 5}]
```

**6. `DELETE /api/kafka/topics/demo_events`** returns 204 without body when `KAFKA_ADMIN_DELETE_ENABLED=true`,
otherwise 403:
```json
{"title": "Operation disabled", "status": 403, "detail": "Topic deletion is disabled. Set KAFKA_ADMIN_DELETE_ENABLED=true (app.kafka.admin.delete-enabled) to enable it."}
```

**7. `POST /api/kafka/messages`** (`topic`, `key` and `mode` are optional; defaults: `demo_events`, event id, `SYNC`)

```json
{"key": "user-1", "eventType": "USER_REGISTERED", "payload": {"user": "alice"}, "mode": "SYNC"}
```
```json
{"eventId": "7316e37a-2f56-4bf4-a4cc-882e88957a40", "correlationId": "caa86f37-900f-4edc-82dd-08f8708bf7b5",
 "eventType": "USER_REGISTERED", "topic": "demo_events", "key": "user-1", "partition": 1, "offset": 10,
 "publishedAt": "2026-12-29T16:33:00.368Z", "mode": "SYNC", "status": "PUBLISHED"}
```
With `"mode": "ASYNC"` the answer is HTTP 202 and has `"status": "ACCEPTED"` without `partition` and `offset`.

**8. `POST /api/kafka/messages/bulk`**

```json
{"messages": [{"key": "A", "eventType": "T", "payload": {"n": 1}}, {"key": "B", "eventType": "T", "payload": {"n": 2}}]}
```
```json
{"total": 2, "succeeded": 2, "failed": 0, "partitionDistribution": {"0": 1, "1": 1},
 "results": [{"eventId": "...", "topic": "demo_events", "key": "A", "partition": 0, "offset": 12, "status": "PUBLISHED"},
             {"eventId": "...", "topic": "demo_events", "key": "B", "partition": 1, "offset": 13, "status": "PUBLISHED"}],
 "errors": []}
```

**9. `GET /api/kafka/topics/demo_events/messages?partition=2&offset=0&limit=1`** (`partition`, `offset` optional, `limit` 1 to 100, default 10)

```json
{"topic": "demo_events", "requestedLimit": 1, "returned": 1,
 "note": "Read with a group-less diagnostic consumer; no offsets were committed. Only records within the topic retention window can be read.",
 "messages": [{"topic": "demo_events", "partition": 2, "offset": 0, "timestamp": "2026-12-29T16:20:28.777Z",
   "key": "CUST-1001", "value": "{\"eventId\":\"...\",\"eventType\":\"ORDER_CREATED\",\"payload\":{...}}",
   "headers": {"X-Correlation-Id": "demo-corr-1", "event-id": "...", "event-type": "ORDER_CREATED",
               "source-service": "kafka-producer-service"}}]}
```

**10. `GET /api/kafka/consumer-groups`**

```json
[{"groupId": "demo-events-consumer-group", "state": "STABLE", "type": "CLASSIC"},
 {"groupId": "demo-events-dlt-group", "state": "STABLE", "type": "CLASSIC"},
 {"groupId": "demo-events-retry-group", "state": "STABLE", "type": "CLASSIC"}]
```

**11. `GET /api/kafka/consumer-groups/demo-events-consumer-group`**

```json
{"groupId": "demo-events-consumer-group", "state": "STABLE", "partitionAssignor": "range", "coordinator": "kafka:19092",
 "members": [{"memberId": "kafka-consumer-service-0-3b7e7c49-...", "clientId": "kafka-consumer-service-0",
              "host": "/172.20.0.9", "assignedPartitions": ["demo_events-0"]}]}
```

**12. `GET /api/kafka/consumer-groups/demo-events-consumer-group/lag`**

```json
{"groupId": "demo-events-consumer-group", "totalLag": 0,
 "partitions": [{"topic": "demo_events", "partition": 0, "currentOffset": 5, "logEndOffset": 5, "lag": 0}]}
```

**13. `GET /api/events?page=0&size=5&sort=receivedAt,desc`**, **15. `GET /api/events/status/PROCESSED`** and
**16. `GET /api/events/failed`** return the paged shape below. `size` is at most 100, `status` is `PROCESSED` or `FAILED`.

```json
{"content": [{"id": 1, "eventId": "6343651d-4e65-45c8-b2f0-6e0ba342c3c0", "eventType": "ORDER_CREATED",
   "eventPayload": "{\"orderId\":\"ORD-...\",\"customerId\":\"CUST-1001\",\"productId\":\"PROD-101\",\"quantity\":2,\"amount\":2500.00}",
   "correlationId": "demo-corr-1", "sourceService": "kafka-producer-service", "kafkaTopic": "demo_events",
   "kafkaPartition": 2, "kafkaOffset": 0, "processingStatus": "PROCESSED",
   "receivedAt": "2026-12-29T16:20:28.9Z", "processedAt": "2026-12-29T16:20:29.0Z",
   "createdAt": "2026-12-29T16:20:29.0Z", "updatedAt": "2026-12-29T16:20:29.0Z"}],
 "page": 0, "size": 5, "totalElements": 31, "totalPages": 7, "sort": "receivedAt: DESC"}
```

**14. `GET /api/events/{eventId}`** returns one element of `content` (without the paging fields). A failed event
additionally contains `"processingStatus": "FAILED"` and an `errorMessage`, for example
`"errorMessage": "Simulated permanent processing failure for product FAIL-1"`. Unknown id: 404 `Event not found`.

**17. `GET /api/events/consumer-stats`**

```json
{"storedTotal": 31, "storedProcessed": 30, "storedFailed": 1,
 "storedByEventType": {"ORDER_CREATED": 26, "PING": 1, "USER_REGISTERED": 4},
 "lastProcessedAt": "2026-12-29T16:33:00.687250Z", "runtimeConsumed": 19, "runtimeProcessed": 10,
 "runtimeDuplicates": 0, "runtimeProcessingFailures": 9, "runtimeRoutedToRetryTopic": 2,
 "runtimeRoutedToDeadLetterTopic": 1, "runtimeDeadLetterRecorded": 1}
```

---

## 12. Monitoring: Kafka UI, Prometheus, Grafana

### Kafka UI (http://localhost:8085)

Configured with `KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS=kafka:19092` (the INTERNAL listener, because the UI runs inside
Docker). Where to look:

| Need | Location |
|---|---|
| Brokers, controller type, version | Brokers |
| Topics, partitions, replicas, sizes | Topics |
| Topic configuration (retention, cleanup) | Topics â†’ *topic* â†’ Settings |
| Message payload, key, headers, partition, offset, timestamp | Topics â†’ *topic* â†’ Messages (filter by partition, offset, seek type) |
| Consumer groups, members, assigned partitions | Consumers |
| Committed offsets and lag per partition | Consumers â†’ *group* |

**Inspect a published message:** publish an order, open Topics â†’ `demo_events` â†’ Messages, pick the partition from the
API response and read the entry with the matching offset. **Verify consumer offsets:** Consumers â†’
`demo-events-consumer-group`: *Current offset* must equal *End offset* (lag 0) after the consumer processed everything;
it is smaller while the consumer is stopped. The same data is available from the producer's
`/consumer-groups/{id}/lag` API.

### Prometheus (http://localhost:9090)

`monitoring/prometheus/prometheus.yml`, scrape interval 10 s, jobs:

| Job | Target (Docker network) | Metrics |
|---|---|---|
| `kafka-broker-jmx` | `kafka:7071` | broker and controller metrics, broker JVM |
| `kafka-exporter` | `kafka-exporter:9308` | topics, offsets, consumer groups |
| `kafka-producer-service` | `kafka-producer-service:8081/actuator/prometheus` | JVM, HTTP, Kafka client, custom |
| `kafka-consumer-service` | `kafka-consumer-service:8082/actuator/prometheus` | JVM, HTTP, Kafka client, custom |
| `prometheus` | `prometheus:9090` | Prometheus itself |

### Where each metric comes from

| Source | Metric examples | Notes |
|---|---|---|
| **Kafka broker via JMX exporter** | `kafka_server_brokertopicmetrics_{messagesinpersec,bytesinpersec,bytesoutpersec,failedproducerequestspersec,failedfetchrequestspersec}_total`, `kafka_server_replicamanager_{underreplicatedpartitions,partitioncount,leadercount}`, `kafka_controller_kafkacontroller_{activecontrollercount,offlinepartitionscount}`, `kafka_server_kafkaserver_brokerstate`, `kafka_network_requestmetrics_*`, broker `jvm_*` | Rules in `monitoring/kafka-jmx/kafka-broker.yml`; only these MBeans are exported. Series without a `topic` label are the all-topics totals |
| **kafka-exporter** | `kafka_brokers`, `kafka_topic_partitions`, `kafka_topic_partition_current_offset`, `kafka_topic_partition_oldest_offset`, `kafka_topic_partition_under_replicated_partition`, `kafka_consumergroup_current_offset`, `kafka_consumergroup_lag`, `kafka_consumergroup_members` | topic count, partition count and consumer group count are derived with `count()` / `sum()` |
| **Spring Boot Actuator / Micrometer** | `http_server_requests_seconds_*`, `jvm_memory_used_bytes`, `jvm_gc_pause_seconds_*`, `jvm_threads_live_threads`, `process_cpu_usage`, `system_cpu_usage`, `up` | label `application` is added through `management.metrics.tags` |
| **Kafka client metrics via Micrometer** | `kafka_producer_request_rate`, `kafka_producer_record_send_rate`, `kafka_producer_request_latency_avg`, `kafka_producer_record_error_total`, `kafka_consumer_fetch_manager_records_lag_max`, `kafka_consumer_coordinator_commit_rate`, `spring_kafka_listener_seconds_*`, `spring_kafka_template_seconds_*` | bound with `MicrometerProducerListener` / `MicrometerConsumerListener` |
| **Custom instrumentation** | producer: `demo_events_published_total{result,topic}`, `demo_events_publish_duration_seconds_*`. consumer: `demo_events_consumed_total`, `demo_events_processed_total{result}`, `demo_events_processing_failures_total`, `demo_events_retry_routed_total`, `demo_events_dlt_routed_total`, `demo_events_dlt_recorded_total`, `demo_events_processing_duration_seconds_*`, `demo_events_stored{status}` | `demo_events_stored` is read from PostgreSQL at scrape time |

Note: after a service restart its in-memory counters start again at 0; PromQL `rate()` and `increase()` handle this.
The broker-side `*_total` counters restart when the broker restarts.

### Grafana (http://localhost:3000)

The Prometheus datasource (`uid: prometheus`) and the four dashboards are provisioned from files at start up
(`monitoring/grafana/provisioning`, `monitoring/grafana/dashboards`); the home dashboard is *Kafka Overview*.
Login: `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD`.

| Dashboard | Filters | Content |
|---|---|---|
| **Kafka Overview** | Topic, Consumer group, Partition | Cluster health (always global): broker health and state, controller, brokers, topic / partition / group counts, under-replicated and offline partitions. **Volume and selection** (filtered): messages produced and consumed, total lag, partitions, retained messages, groups reading the selection, under-replicated partitions. **Throughput**: messages per second per topic, bytes in/out. **Consumers and partitions**: lag per group and topic, group members, messages per partition. **Topic details**: message rate per topic and per partition, retained messages, a *partition table* (end and oldest offset, replicas, in-sync replicas, leader). **Consumer group details**: consumption rate, lag per partition, estimated time to drain the lag, a *group offsets table* (committed offset and lag, coloured). **Errors and latency**: failed requests, request rate and latency, handler idle |
| **Kafka Producer Monitoring** | Topic, Publish endpoint | Publishing: successful publishes, **publishing errors**, publish rate, latency, success rate, rejected requests (4xx), server errors (5xx), failed in consumer, publish API responses by status, failed publishes by topic. **Topic statistics**: a table of published / failed / average latency per topic, latency per topic, published per topic, messages written per partition, publish API latency, requests by endpoint and status. Kafka client producer metrics. **Logs and JVM**: warnings and errors, heap usage |
| **Kafka Consumer Monitoring** | Topic, Consumer group, Retry stage | Processing: **new messages**, processed, duplicates, failed attempts, routed to retry topic, dead-lettered. **Retries**: attempts in place and via retry topic, recovered after retry, rates per stage. **Processing performance**: attempt success rate, retry share, share of messages ending dead-lettered, processing time by result (average and slowest). Retry and dead-letter handling, topic sizes. **Lag and stored events**. **Consumer group details**: lag by group, consumption rate, members, lag per partition, time to drain, offsets table. Kafka client and listener container. **Database and logs**: connection pool, acquire time, warnings and errors, connection timeouts |
| **Microservices Monitoring** | Application | Health, uptime, 5xx rate, threads, JVM memory, heap, CPU, GC, HTTP count, latency, error rate, requests per endpoint. **Logs, database and system**: ERROR and WARN lines, connection timeouts, open file descriptors, log events by level, connection pool, load average, file descriptors |

**How the filters work.** The variables are at the top of each dashboard and support multi-select and *All*. Panels
that depend on a variable use it in their query (for example `topic=~"$topic"`), so changing a selection updates the
whole dashboard. Cluster-level health panels stay global on purpose. A counter that has no label for a variable always
shows the whole service. For example `processed` and dead-letter counters have no topic label, so the *Topic* filter
does not change them. The *Kafka dashboards* menu (top right) switches between the dashboards and keeps the selected
variables and time range, and the crosshair is shared across charts. Orange markers on the charts show service
restarts (the in-memory counters of a service start from 0 again after a restart).

| Variable | Dashboards | Values come from |
|---|---|---|
| Topic | Overview, Consumer, Producer | kafka-exporter topics (Overview, Consumer); topics that were published to, including failed ones (Producer) |
| Consumer group | Overview, Consumer | kafka-exporter consumer groups |
| Partition | Overview | partitions of the selected topics |
| Retry stage | Consumer | `in_place`, `retry_topic` |
| Publish endpoint | Producer | `/api/kafka/messages`, `/api/kafka/messages/bulk`, `/api/orders` |
| Application | Microservices | applications reporting JVM metrics |

**New messages versus retries (consumer).** `New messages consumed` counts a message once, on its first delivery.
Every re-delivery is counted as a *retry attempt*, split into `in_place` (the same record handled again on the main
topic after a failure) and `retry_topic` (delivery from the retry topic). *Failed attempts* counts every failed try, so
one bad message can add several. For a message that always fails the numbers are: 1 new, 2 in-place retries, 3
retry-topic attempts, 6 failed attempts and 1 dead-lettered. A message that fails and later succeeds also increments
*Recovered after retry*. The same numbers are available from the API at `GET /api/events/consumer-stats`
(`runtimeRetryAttemptsInPlace`, `runtimeRetryAttemptsRetryTopic`, `runtimeRecoveredAfterRetry`). In batch mode
(`KAFKA_CONSUMER_MODE=batch`) in-place retries cannot be told apart, so only retry-topic deliveries are counted as
retries.

**Where does a failure show up?** *Publishing errors* (producer dashboard) count only producer-side failures: Kafka
rejected the record or could not be reached, for example a topic that does not exist. A message that is published
successfully but fails later in the consumer is **not** a publishing error. It shows on the producer dashboard as
*Failed in consumer* and on the consumer dashboard as failed attempts, retries and dead-lettered messages.

**Changing the dashboards.** The JSON files in `monitoring/grafana/dashboards` are the source of truth. Grafana reloads
them every 30 seconds, and editing them in the Grafana UI is allowed (`allowUiUpdates: true`). Export the JSON from
the UI and copy it into the folder to keep a change permanently, otherwise a re-provision or `docker compose down -v`
discards it. After editing a file, increase its `version`.
### Logging

Both services log through SLF4J (Lombok `@Slf4j`, Logback). Every line starts with the service name and the
**correlation id** (`[kafka-producer-service,correlationId=...]`). The same id is sent in the HTTP header
`X-Correlation-Id`, written into the Kafka headers and the event, and appears in the consumer's log lines, so one request
can be followed through both services with a single search:

```powershell
docker logs kafka-producer-service 2>&1 | Select-String "correlationId=log-test-ok"
docker logs kafka-consumer-service 2>&1 | Select-String "correlationId=log-test-ok"
```

**Key messages** (INFO unless stated, fields are `key=value`):

| Service | Message | When | Main fields |
|---|---|---|---|
| Producer | `Publishing message :` | Before every record is sent (SYNC, ASYNC, bulk, orders) | eventId, type, topic, key, correlationId, **payload** (compact JSON) |
| Producer | `Published message successfully :` | Kafka acknowledged a record (SYNC, ASYNC and every record of a bulk call) | eventId, type, topic, partition, offset, key, mode, durationMs |
| Producer | `Failed to publish message :` (ERROR) | Kafka rejected the record or could not be reached | eventId, type, topic, key, mode, durationMs, reason |
| Producer | `Bulk publish completed :` (WARN when some failed) | End of a bulk request | total, succeeded, failed, partitions, durationMs |
| Producer | `Order accepted :` | `POST /api/orders` succeeded | orderId, customerId, productId, quantity, amount, eventId, partition, offset |
| Consumer | `Consumed kafka message :` | Every delivery of a record, including retries | eventId, type, key, topic, partition, offset, **attempt**, **stage**, correlationId, source, **payload** (compact JSON, for example `payload={"orderId":"ORD-1","amount":10.5}`) |
| Consumer | `Processed kafka message :` | The event was stored | eventId, type, topic, partition, offset, orderStored |
| Consumer | `Failed to process kafka message :` (WARN) | One failed attempt | same plus attempt, stage, durationMs, reason (root cause) |
| Consumer | `Recovered kafka message after retry :` | A retried message succeeded | eventId, topic, partition, offset, attempt, stage |
| Consumer | `Skipped duplicate kafka message :` | The event id was already stored | eventId |
| Consumer | `Consumed dead-letter kafka message :` (WARN) | A record reached the dead-letter topic and is stored as FAILED | originalTopic, partition, offset, error |

`stage` is `new` for the first delivery, `in_place` for a re-delivery on the main topic and `retry_topic` for the retry
topic. Example for a message that always fails: attempt 1 `new`, attempts 2 and 3 `in_place`, attempts 1 to 3
`retry_topic`, then the dead-letter message. This is the same split that the Grafana dashboards use.

**Log levels.**

| Level | What is logged |
|---|---|
| INFO (default) | One line per message and per outcome as above. Administrative actions (topic created or deleted, configs changed, offsets reset, listener paused or stopped) |
| WARN | Failed attempts, dead-lettered messages, routing to the retry or dead-letter topic, destructive admin actions |
| ERROR | Publishing failures and unexpected errors with the stack trace |
| DEBUG | Additionally the start of each bulk publish, per-record handling time and the stack trace of every failed attempt |

The producer (`Publishing message`) and the consumer (`Consumed kafka message`) write the payload of every message at
INFO level as JSON, so payloads that contain personal data end up in the logs and in Kibana. Remove `payload=` from
`KafkaProducerService` and `EventRecordHandler` if that is not acceptable. To switch the application packages to DEBUG:

```powershell
$env:LOG_LEVEL_APP = "DEBUG"     # or put LOG_LEVEL_APP=DEBUG in .env
docker compose up -d             # recreates the services with the new level
```

Without Docker use `LOG_LEVEL_APP=DEBUG` or `--logging.level.com.sid.app.kafka=DEBUG`. Kafka client logs stay at WARN
(`org.apache.kafka.clients`). Set `SPRING_PROFILES_ACTIVE=json` for structured (Logstash JSON) output that log
collectors can parse. The Docker stack already sets this profile for both services (see Kibana below).

### Kibana (http://localhost:5601)

Logs of both services are searchable in Kibana. Pipeline:

```text
producer / consumer stdout (JSON) -> Filebeat -> Elasticsearch (:9200) -> Kibana (:5601)
```

* Both services run with `SPRING_PROFILES_ACTIVE=json` in `docker-compose.yml`, so every log line is one JSON object
  (`@timestamp`, `level`, `logger_name`, `message`, `correlationId`, ...). As a result `docker logs` shows JSON, not the
  plain text pattern. Remove that variable from the two services to get plain text back (Kibana then gets no parsed fields).
* **Filebeat** (`monitoring/filebeat/filebeat.yml`) reads the container logs of `kafka-producer-service` and
  `kafka-consumer-service` only, decodes the JSON and writes to the index `kafka-demo-logs-YYYY.MM.DD`. It mounts
  `/var/lib/docker/containers` and the Docker socket read-only.
* **kibana-setup** is a one-shot container that creates the data view `kafka-demo-logs-*` and imports the two
  dashboards from `monitoring/kibana/dashboards.ndjson`. It exits after it ran.

**Dashboards** (menu **Analytics > Dashboard**). Each one shows only the logs of one service, selected by the
container name:

| Dashboard | Direct link | Service |
|---|---|---|
| kafka-producer-service | http://localhost:5601/app/dashboards#/view/producer-dashboard | `kafka-producer-service` |
| kafka-consumer-service | http://localhost:5601/app/dashboards#/view/consumer-dashboard | `kafka-consumer-service` |

Each dashboard has: total log lines, errors, warnings, a bar chart of log lines over time split by level, a donut of
log levels, and a searchable table of the log lines (level, logger, message). Default range is the last hour with a
10 second refresh. To change a dashboard, edit `monitoring/kibana/generate-dashboards.ps1`, run it
(`powershell -File monitoring/kibana/generate-dashboards.ps1`) and run `docker compose up -d kibana-setup` again.
Edits made in the Kibana UI are overwritten by that import.
* Elasticsearch runs single node with security **disabled** and a 512 MB heap. Demo only.
* Data lives in the named volumes `elasticsearch_data` and `filebeat_data`.

**First use.** The first start needs one to two minutes for Elasticsearch and Kibana. Then open
http://localhost:5601, menu **Analytics > Discover**, data view **Kafka demo logs**, and set the time range to
"Last 15 minutes". Logs only appear after the services wrote something, for example after publishing an order.

Useful searches (KQL in the Discover search bar):

| Goal | Query |
|---|---|
| One service | `container.name : "kafka-consumer-service"` |
| Errors and warnings | `log.level : ("ERROR" or "WARN")` or `level : ("ERROR" or "WARN")` |
| Follow one request through both services | `correlationId : "log-test-ok"` |
| Published messages | `message : "Published message successfully"` |
| Dead-letter messages | `message : "Consumed dead-letter kafka message"` |

Field names depend on the Logstash JSON format. If a field is missing, open one document in Discover and check its
fields. Check Elasticsearch directly with `curl http://localhost:9200/_cat/indices/kafka-demo-logs-*?v`.

If Discover is empty: `docker compose logs filebeat` (errors show up there), `docker compose ps` (elasticsearch, kibana
and filebeat must be running), and make sure the services produced logs after Filebeat started.

---

## 13. Docker and Docker Compose

```bash
docker compose up --build -d     # build images and start everything in the background
docker compose ps                # health status
docker compose logs -f kafka-consumer-service
docker compose down              # stop and remove containers and network, KEEP volumes
docker compose down -v           # additionally DELETE the named volumes
```

| Command | Containers + network | Named volumes (Kafka log, PostgreSQL, Prometheus, Grafana) |
|---|---|---|
| `docker compose down` | removed | **kept**: all data is back after `up` |
| `docker compose down -v` | removed | **deleted**: topics, messages, offsets, database, dashboards edited in the UI and metrics history are gone |

Design points:

* **Multi-stage builds.** Maven build stage, `eclipse-temurin:21-jre-alpine` runtime stage, non-root user `app`,
  container `HEALTHCHECK` on `/actuator/health`, `MaxRAMPercentage=75`.
* **Named volumes:** `kafka_data`, `postgres_data`, `prometheus_data`, `grafana_data`, `elasticsearch_data`,
  `filebeat_data`. **Network:** `kafka-demo-net`.
* **Log stack:** `elasticsearch`, `kibana`, `filebeat` and the one-shot `kibana-setup` (see Kibana in section 12).
* **Dependencies:** both services wait for a healthy Kafka (`kafka-broker-api-versions.sh` health check); the consumer
  also waits for healthy PostgreSQL.
* **Kafka image** (`monitoring/kafka-jmx/Dockerfile`): `apache/kafka:3.9.1` plus the JMX exporter java agent
  (`KAFKA_OPTS=-javaagent:...=7071:...`). The health check clears `KAFKA_OPTS`, otherwise the CLI would try to start a
  second agent on port 7071.
* **Containers talk by service name** (`kafka:19092`, `postgres:5432`, `prometheus:9090`); `localhost` is only used by
  the host. Host applications use `localhost:9092`.
* **Environment configuration:** all credentials and switches come from `.env` / the environment.

Running a host application against the Dockerized broker needs no change: use `localhost:9092`
(`KAFKA_BOOTSTRAP_SERVERS` default). If the host cannot resolve `localhost` to the Docker host (remote Docker),
set `KAFKA_EXTERNAL_HOST` to the reachable host name and recreate Kafka.

---

## 14. Local development, build and tests

Requirements: JDK 21, Maven 3.9+, Docker (for integration tests and the stack).

```bash
mvn clean verify                                    # everything: unit tests + integration tests
mvn -DskipTests clean package                       # build the jars only
mvn -pl kafka-producer-service clean verify         # one service
mvn -pl kafka-consumer-service clean verify
mvn -pl kafka-producer-service test                 # unit tests only (no Docker needed)
mvn -pl kafka-consumer-service test
mvn -pl kafka-consumer-service verify -Dit.test=ConsumerKafkaIT       # one integration test class
mvn -pl kafka-producer-service test -Dtest=KafkaProducerServiceTest   # one unit test class
```

Unit tests are `*Test` (Surefire), integration tests are `*IT` (Failsafe, started by `mvn verify`). The first run pulls
`apache/kafka:3.9.1` and `postgres:16.3-alpine`.

Run a service on the host against the stack (start only the infrastructure first):

```bash
docker compose up -d kafka postgres
# producer
KAFKA_ADMIN_USERNAME=kafka-admin KAFKA_ADMIN_PASSWORD=admin mvn -pl kafka-producer-service spring-boot:run
# consumer
DB_USERNAME=kafka_demo DB_PASSWORD=admin mvn -pl kafka-consumer-service spring-boot:run
```

(PowerShell: `$env:DB_USERNAME="kafka_demo"; $env:DB_PASSWORD="admin"; mvn ...`.)

### Test coverage

| Area | Test |
|---|---|
| Producer: success, metadata, key, headers | `KafkaProducerServiceTest`, `OrderServiceTest`, `ProducerKafkaIT` |
| Producer: validation, malformed JSON, 503 on Kafka failure, 401 on admin API | `OrderControllerTest`, `ProducerKafkaIT` |
| Producer: publishing failure (missing topic with real broker) | `ProducerKafkaIT.publishingToMissingTopicFailsWithServiceUnavailable` |
| Producer: topic API, same key same partition, inspection, no consumer group created, delete disabled | `ProducerKafkaIT` |
| Consumer: consumption + persistence + status | `ConsumerKafkaIT.consumesAndPersistsOrder`, `EventProcessingServiceTest` |
| Consumer: duplicates | `ConsumerKafkaIT.duplicateEventIsIgnored`, `EventProcessingServiceTest` |
| Consumer: invalid and garbage messages | `ConsumerKafkaIT.invalidEventGoesStraightToDeadLetterTopic`, `garbageMessageIsDeadLettered` |
| Consumer: retry, recovery, dead-letter | `ConsumerKafkaIT.transientFailureRecoversOnRetryTopic`, `permanentFailureTravelsThroughRetryTopicToDeadLetterTopic`, `DeadLetterRoutingTest` |
| Consumer: database transaction failure rolls back | `ConsumerKafkaIT.databaseFailureRollsBackTransaction` |
| REST API, pagination, sorting | `EventControllerTest`, `ConsumerKafkaIT` |

Producer-to-consumer communication is covered in two parts: the producer test reads the real record from Kafka and
checks the JSON, the consumer test writes the identical JSON format (`TestData.orderEventJson`) into Kafka. The full
chain of both running services was verified manually with Docker Compose (section 6); there is no single Maven test
that starts both services.

---

### 14a. Run the services manually (local Kafka, Docker only for the tools)

Use this when you want to start Kafka and the two Spring Boot services yourself (to debug in the IDE, to see the
Kafka installation, or because you do not want Kafka in Docker), and still use Docker for Kafka UI, Prometheus,
Grafana and kafka-exporter. This setup was tested on Windows 11 with Rancher Desktop (Docker 29) and Kafka 3.9.1.

| Component | Runs | Started by |
|---|---|---|
| Kafka broker (KRaft) | your machine | Kafka download, steps 1 to 4 |
| PostgreSQL | Docker (or your own installation) | `docker-compose.manual.yml --profile db` (step 5) |
| kafka-producer-service, kafka-consumer-service | your machine | `java -jar` or the IDE (step 7) |
| Kafka UI, kafka-exporter, Prometheus, Grafana | Docker | `docker-compose.manual.yml` (step 6) |

Files used from the repository: `manual-setup/kafka-server.properties`, `manual-setup/docker-compose.manual.yml`,
`manual-setup/prometheus-manual.yml`.

**Why a second broker listener?** The services on your machine reach Kafka at `localhost:9092`. A container cannot:
for a container `localhost` is the container itself. So the broker has a second listener, `DOCKER` on port 19092,
that advertises `host.docker.internal`, the name under which containers reach your machine. Kafka UI and
kafka-exporter use `host.docker.internal:19092`, your services use `localhost:9092`.

**Step 0. Stop the full Docker stack** (it uses the same ports):

```bash
docker compose down
```

**Step 1. Prerequisites.** JDK 21 (`java -version` must say 21; the services are compiled for Java 21 and fail with
`UnsupportedClassVersionError` on an older `java`), Maven 3.9+, Docker. Kafka itself runs on Java 17 or 21.

**Step 2. Download Kafka.** Download the binary release (Scala 2.13) from https://kafka.apache.org/downloads. The demo
uses 3.9.1; releases that are no longer on the main download page are in the archive:

```bash
# Linux / macOS
curl -O https://archive.apache.org/dist/kafka/3.9.1/kafka_2.13-3.9.1.tgz
tar -xzf kafka_2.13-3.9.1.tgz && mv kafka_2.13-3.9.1 kafka && cd kafka
```
```powershell
# Windows (PowerShell, tar is included in Windows 10/11). Use a short path without spaces, for example C:\kafka
curl.exe -O https://archive.apache.org/dist/kafka/3.9.1/kafka_2.13-3.9.1.tgz
tar -xzf kafka_2.13-3.9.1.tgz
Move-Item kafka_2.13-3.9.1 C:\kafka
cd C:\kafka
```

A newer Kafka 4.x also works with these services (same commands, KRaft only). The archive server can be slow; the file
is about 110 MB.

**Step 3. Configure and format the storage.** Run all Kafka commands from the Kafka folder.

```bash
# Linux / macOS
cp /path/to/project/manual-setup/kafka-server.properties config/kraft/manual-server.properties
KAFKA_CLUSTER_ID=$(bin/kafka-storage.sh random-uuid)
bin/kafka-storage.sh format -t $KAFKA_CLUSTER_ID -c config/kraft/manual-server.properties
```
```powershell
# Windows
Copy-Item D:\path\to\project\manual-setup\kafka-server.properties config\kraft\manual-server.properties
$id = (.\bin\windows\kafka-storage.bat random-uuid | Select-Object -Last 1).Trim()
.\bin\windows\kafka-storage.bat format -t $id -c .\config\kraft\manual-server.properties
```

`format` writes the cluster id into `data/kafka-logs` (set by `log.dirs`). Do it **once**. To start from scratch,
stop Kafka, delete the `data` folder and format again.

**Step 4. Start Kafka** (keep this terminal open):

```bash
# Linux / macOS
bin/kafka-server-start.sh config/kraft/manual-server.properties
```
```powershell
# Windows: the supplied .bat scripts call "wmic", which newer Windows versions no longer contain, so they stop
# immediately with "'wmic' is not recognized". Start the broker class directly (same result, tested):
java -Xmx1G -Xms1G "-Dkafka.logs.dir=logs" "-Dlog4j.configuration=file:config/log4j.properties" -cp "libs/*" kafka.Kafka config/kraft/manual-server.properties
```
```bat
:: Windows cmd.exe
java -Xmx1G -Xms1G -Dkafka.logs.dir=logs -Dlog4j.configuration=file:config/log4j.properties -cp "libs/*" kafka.Kafka config/kraft/manual-server.properties
```

On Windows you can also run Kafka in WSL2 with the Linux commands. Check that the broker listens on 9092, 19092 and
9093: `netstat -ano | findstr "9092 9093"` (Windows) or `ss -ltn | grep -E '9092|9093|19092'` (Linux).
Stop it with `Ctrl+C`.

**Step 5. PostgreSQL.** Pick one:

* *Docker* (used in the next step): `--profile db` starts it on `localhost:5432`, database `kafka_demo_db`,
  user `kafka_demo`, password `admin`.
* *Your own installation*: create the user and database once:
  ```sql
  CREATE USER kafka_demo WITH PASSWORD 'admin';
  CREATE DATABASE kafka_demo_db OWNER kafka_demo;
  ```
* If port 5432 is already used by a PostgreSQL on your machine (`netstat` shows a listener), start the Docker one
  on another port and tell the consumer: `POSTGRES_PORT=5433 docker compose ... up -d` and `DB_PORT=5433` in step 7.

**Step 6. Start the tools in Docker** from the project root:

```bash
docker compose -f manual-setup/docker-compose.manual.yml --profile db up -d     # with PostgreSQL in Docker
docker compose -f manual-setup/docker-compose.manual.yml up -d                  # without PostgreSQL
docker compose -f manual-setup/docker-compose.manual.yml ps
```

This starts Kafka UI (http://localhost:8085), kafka-exporter (9308), Prometheus (http://localhost:9090) and Grafana
(http://localhost:3000, `admin` / `admin`) with the same dashboards as the full stack. Prometheus uses
`manual-setup/prometheus-manual.yml`, which scrapes the services on your machine through `host.docker.internal`.
On Linux, `host.docker.internal` is not defined by default: add `extra_hosts: ["host.docker.internal:host-gateway"]` to
the kafka-ui, kafka-exporter and prometheus services of `docker-compose.manual.yml`.

**Step 7. Build and start the two services** (two more terminals, from the project root):

```bash
mvn -DskipTests clean package
```
```bash
# terminal 1: producer (Linux / macOS)
KAFKA_ADMIN_USERNAME=kafka-admin KAFKA_ADMIN_PASSWORD=admin java -jar kafka-producer-service/target/kafka-producer-service.jar

# terminal 2: consumer
DB_USERNAME=kafka_demo DB_PASSWORD=admin java -jar kafka-consumer-service/target/kafka-consumer-service.jar
```
```powershell
# terminal 1: producer (Windows PowerShell)
$env:KAFKA_ADMIN_USERNAME="kafka-admin"; $env:KAFKA_ADMIN_PASSWORD="admin"
java -jar kafka-producer-service/target/kafka-producer-service.jar

# terminal 2: consumer
$env:DB_USERNAME="kafka_demo"; $env:DB_PASSWORD="admin"       # add $env:DB_PORT="5433" if you moved PostgreSQL
java -jar kafka-consumer-service/target/kafka-consumer-service.jar
```

Without environment variables the services use the defaults of `application.yml`: Kafka at `localhost:9092`,
PostgreSQL at `localhost:5432/kafka_demo_db`. The admin password and the database credentials have no default and
must be set. In IntelliJ, put the same variables into the run configuration of each application.

**Step 8. Create the topics and try it.** Same as the quick start:

```bash
for t in demo_events demo_events_retry demo_events_dlt; do
  curl -s -u kafka-admin:admin -X POST http://localhost:8081/api/kafka/topics -H "Content-Type: application/json" \
    -d "{\"topicName\":\"$t\",\"partitions\":3,\"replicationFactor\":1}"; echo
done
curl -s -X POST http://localhost:8081/api/orders -H "Content-Type: application/json" \
  -d '{"customerId":"CUST-1001","productId":"PROD-101","quantity":2,"amount":2500.00}'
curl -s "http://localhost:8082/api/events?size=5"
```

Then open Kafka UI (cluster `manual-kafka` must be ONLINE with 1 broker) and the Grafana dashboards.

**Step 9 (optional). Broker metrics in Grafana.** Prometheus gets topic and consumer group metrics from
kafka-exporter without any change. The broker panels of *Kafka Overview* (messages per second, bytes in/out, failed
requests, under-replicated partitions, request latency) need the Prometheus JMX exporter inside the broker JVM. Without it
the target `kafka-broker-jmx` is shown as DOWN in Prometheus and those panels stay empty; nothing else is affected.

```bash
# in the Kafka folder
mkdir jmx
curl -L -o jmx/jmx_prometheus_javaagent.jar https://repo1.maven.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/1.0.1/jmx_prometheus_javaagent-1.0.1.jar
cp /path/to/project/monitoring/kafka-jmx/kafka-broker.yml jmx/kafka-broker.yml

# Linux / macOS: start Kafka with the agent
KAFKA_OPTS="-javaagent:jmx/jmx_prometheus_javaagent.jar=7071:jmx/kafka-broker.yml" bin/kafka-server-start.sh config/kraft/manual-server.properties
```
```powershell
# Windows: add the -javaagent argument to the java command of step 4
java -Xmx1G -Xms1G "-javaagent:jmx/jmx_prometheus_javaagent.jar=7071:jmx/kafka-broker.yml" "-Dkafka.logs.dir=logs" "-Dlog4j.configuration=file:config/log4j.properties" -cp "libs/*" kafka.Kafka config/kraft/manual-server.properties
```

Restart the broker, wait about 30 seconds, then http://localhost:9090/targets must show all five targets `UP`.
With the agent attached, all 88 dashboard queries return data (checked); only error counters stay empty until an
error happens.

**Stop everything and clean up**

```bash
# the two services and Kafka: Ctrl+C in their terminals
docker compose -f manual-setup/docker-compose.manual.yml --profile db down       # stop the tools, keep data
docker compose -f manual-setup/docker-compose.manual.yml --profile db down -v    # also delete PostgreSQL, Prometheus, Grafana data
# Kafka data: delete the "data" folder of the Kafka installation (then format again, step 3)
```

**Problems specific to the manual setup**

| Symptom | Cause and fix |
|---|---|
| `UnsupportedClassVersionError ... class file version 65.0` when starting a service | `java` on the PATH is older than 21. Install JDK 21 and set `JAVA_HOME` and `PATH` for that terminal. |
| `'wmic' is not recognized` when starting Kafka on Windows | Use the `java ... kafka.Kafka` command of step 4, or WSL2. |
| PowerShell: `Could not find or load main class .logs.dir=logs` | PowerShell splits `-Dname.x=y` at the dot. Put each `-D...` argument in double quotes as shown. |
| Kafka UI shows the cluster OFFLINE, kafka-exporter container exits | The broker is not running, or it was not started with `manual-server.properties` (no listener on 19092), or a firewall blocks 19092. Test from a container: `docker run --rm alpine nc -zv host.docker.internal 19092`. |
| Same test fails only after adding `host-gateway` | On Docker Desktop / Rancher Desktop remove the `extra_hosts` entry; `host.docker.internal` is already defined and `host-gateway` replaces it with a wrong address. |
| Consumer: `password authentication failed for user "kafka_demo"` | You connected to a different PostgreSQL than you think (another one on port 5432). Check `netstat -ano \| findstr :5432`, use `POSTGRES_PORT` and `DB_PORT`. |
| `curl http://localhost:3000` answers with another application or `Invalid username or password` | Something else listens on `localhost:3000` (IPv6 `::1`). Use `http://127.0.0.1:3000`. |
| Prometheus target of a service is DOWN: `connection refused` | The service is not running yet or listens on another port. Open `http://localhost:8081/actuator/health` on the host first. |
| Prometheus target `kafka-broker-jmx` is DOWN | Expected without step 9. |
| Services cannot reach Kafka: `Connection to node -1 (localhost/...:9092) could not be established` | Broker not running, or started with a configuration that has no `PLAINTEXT://localhost:9092` listener. |

---

## 15. Troubleshooting and common Kafka errors

| Symptom | Cause and fix |
|---|---|
| `docker compose up` fails: `dependency failed to start: container kafka is unhealthy` | Look at `docker compose logs kafka`. Typical causes: port 9092 taken on the host, stale volume from another cluster id (`docker compose down -v`), not enough memory. |
| Producer returns **503** `Topic demo_events not present in metadata after 8000 ms` | Topic does not exist and auto creation is off. Create it (step 3) or make sure `KAFKA_BOOTSTRAP_TOPICS=true` (the Docker Compose default). |
| Producer returns 503 `Timed out waiting for a node assignment` / admin API 502 `timed out` | Broker not reachable. Check `KAFKA_BOOTSTRAP_SERVERS` (`kafka:19092` in Docker, `localhost:9092` on the host) and `docker compose ps`. |
| Host application connects but hangs / `Connection to node -1 could not be established` | Advertised listener not reachable from the client. Containers must use `kafka:19092`, the host `localhost:9092`. |
| `UnknownTopicOrPartitionException` in logs | Topic missing or deleted. Create it; consumer recovers within ~10 s (`metadata.max.age.ms`). |
| Admin API returns 401 | Missing or wrong Basic credentials (`KAFKA_ADMIN_USERNAME` / `KAFKA_ADMIN_PASSWORD`). |
| `DELETE /api/kafka/topics/x` returns 403 | Disabled by default. Set `KAFKA_ADMIN_DELETE_ENABLED=true` and recreate the producer. |
| Consumer logs `Topic(s) [...] is/are not present and missing topics fatal is false` | Expected until the topics exist. |
| Consumer: `Application run failed ... Could not resolve placeholder 'DB_USERNAME'` | Local run without `DB_USERNAME` / `DB_PASSWORD` environment variables. |
| Consumer: Liquibase `Validation Failed` / `checksum` error | A changeset that was already applied was edited. Never edit applied changesets; add a new one. In the demo: `docker compose down -v`. |
| Hibernate `Schema-validation: missing column` | Entity and Liquibase out of sync; add a changeset. |
| `CommitFailedException` / `Offset commit cannot be completed since the consumer is not part of an active group` | Processing exceeded `max.poll.interval.ms`; reduce `max.poll.records` or the work per record. |
| `Rebalance` loops, `Member ... sending LeaveGroup request` | Slow processing or too short `session.timeout.ms`; check GC and database. |
| `RecordTooLargeException` | Message above `max.message.bytes` (1 MB default). |
| `SerializationException` / `DeserializationException` | Wrong format. The consumer dead-letters such records; look at `/api/events/failed`. |
| `InvalidReplicationFactorException` | Replication factor larger than the number of brokers (this demo has 1). |
| `NotEnoughReplicasException` | `acks=all` with `min.insync.replicas` larger than the available ISR. |
| Lag does not drop | Consumer stopped or stuck on a failing record with long back off; check consumer logs and `kafka_consumergroup_members`. |
| Grafana panels show *No data* | Publish some orders; check Prometheus â†’ Status â†’ Targets; metrics with `rate()` need two scrapes (20 s). |
| Prometheus target `kafka-broker-jmx` down | JMX agent did not start: `docker compose logs kafka | head`. Rebuild with `docker compose build kafka`. |
| Port already in use | Change the host port in `docker-compose.yml` (left side of `ports`). |
| Windows: `curl` complains about JSON | Use `curl.exe` with `--data-binary "@file.json"`, or `Invoke-RestMethod`. |
| Testcontainers cannot find Docker | Start Docker Desktop / Rancher Desktop; the test needs a reachable Docker socket. |

---

## 16. Kafka concepts demonstrated

Each concept lists: **E**xplanation, **I**mplementation here, **D**emonstration, **C**onfiguration or code.

**What is Apache Kafka?**
E: a distributed, durable, append-only log. Producers append records to topics, consumers read them at their own pace.
I: `demo_events` carries order events between two services that never call each other.
D: stop the consumer, publish orders (producer still answers 201), start the consumer, it catches up.
C: `docker-compose.yml`, `KafkaProducerService`, `KafkaConsumerService`.

**Kafka architecture, broker, topic, partition, offset**
E: a *broker* stores partitions. A *topic* is split into *partitions*; each partition is an ordered log and every record
has an *offset* in it. Order is guaranteed only within a partition.
I: one broker, `demo_events` has 3 partitions; every API response and DB row carries partition and offset.
D: `GET /api/kafka/topics/demo_events/partitions` (begin/end offset), `/api/events/{id}` (`kafkaPartition`, `kafkaOffset`), Kafka UI â†’ Messages.
C: `CreateTopicRequest`, `KafkaTopicAdminService`, table `events` columns `kafka_*`.

**Producer and consumer**
E: producers append, consumers `poll()` and track their position.
I: `KafkaTemplate` in the producer; `@KafkaListener` containers in the consumer.
D: section 6 steps 5 to 7.
C: `KafkaProducerConfig`, `KafkaConsumerConfig`.

**Consumer groups and partition assignment**
E: consumers with one `group.id` split the partitions; each partition goes to exactly one member. More consumers than partitions leaves some idle.
I: the main listener runs 3 threads (`concurrency=3`) in group `demo-events-consumer-group`; retry and dead-letter listeners have their own groups.
D: `GET /api/kafka/consumer-groups/demo-events-consumer-group` shows 3 members with `demo_events-0/1/2`. To watch a rebalance, start a second consumer instance (for example run the consumer on the host as in section 14 with `server.port` changed) and read the member list again; each member then owns fewer partitions.
C: `app.kafka.consumer.*`, assignor `range` (client default `range, cooperative-sticky`).

**Message keys**
E: the key is hashed (murmur2) to pick the partition, so the same key always lands in the same partition and keeps order.
I: order events use `customerId`; generic messages use the supplied key or the event id.
D: publish three orders for `CUST-1001`: identical `partition` each time; the bulk endpoint returns `partitionDistribution`.
C: `OrderService.createOrder`, `KafkaProducerService.resolveKey`.

**Replication, fault tolerance, leader and follower replicas**
E: each partition has a leader and followers on other brokers; the *in-sync replica set* (ISR) holds the replicas that are caught up. If the leader dies, an ISR member becomes leader.
I: the demo has one broker (RF 1), so there is no failover to show, but `replicas`, `inSyncReplicas`, `leader` are exposed, and `acks=all`, `min.insync.replicas` and `KAFKA_DEFAULT_REPLICATION_FACTOR` are configured for a real cluster.
D: partitions API shows `leader`, `replicas`, `inSyncReplicas`; dashboard panel *Under-replicated partitions*.
C: `docker-compose.yml` replication settings, `acks: all`.

**KRaft architecture**
E: Kafka manages its own metadata with a Raft quorum of controllers instead of ZooKeeper.
I: one node with `process.roles=broker,controller`, quorum voter `1@kafka:9093`, fixed `CLUSTER_ID`.
D: Kafka UI shows controller type `KRAFT`; metric `kafka_controller_kafkacontroller_activecontrollercount = 1`.
C: `KAFKA_PROCESS_ROLES`, `KAFKA_CONTROLLER_QUORUM_VOTERS`.

**Serialization and deserialization**
E: Kafka stores bytes; clients convert objects to bytes and back.
I: `StringSerializer` key, `JsonSerializer` value; consumer `ErrorHandlingDeserializer` around `JsonDeserializer`, trusted packages, default type instead of type headers.
D: send garbage with `kafka-console-producer` (step 12): it does not block the partition; it ends in the dead-letter table.
C: `spring.kafka.producer.*`, `spring.kafka.consumer.*`.

**Consumer acknowledgment, auto commit versus manual commit**
E: the committed offset is the group's bookmark. Auto commit commits periodically, regardless of whether processing succeeded. Manual commit commits after processing.
I: `enable-auto-commit=false`, `AckMode.MANUAL_IMMEDIATE`, `acknowledge()` after the database commit.
D: kill the consumer in the middle of processing; the record is redelivered, not lost.
C: `KafkaConsumerService.onMessage`, `KafkaConsumerConfig`.

**At-most-once, at-least-once, exactly-once limitations**
E: commit before processing gives at-most-once (may lose), commit after processing gives at-least-once (may duplicate). Exactly-once across Kafka and an external database is not provided by Kafka alone.
I: at-least-once + idempotent consumer (see section 9).
D: publish the same JSON twice with the same `eventId` using the generic API; one row exists, counter `duplicate` increases.
C: `EventProcessingService`, unique index `ux_events_event_id`.

**Idempotent consumers**
E: processing the same message twice has the same effect as once.
I: unique `event_id` + existence check + constraint violation fallback.
D: `ConsumerKafkaIT.duplicateEventIsIgnored`.
C: `EventRecordHandler`, `002-add-event-indexes.sql`.

**Retry topics and dead-letter topics**
E: a failing record must not block the partition forever. Retry later (retry topic), and after the last attempt park it (dead-letter topic) for inspection.
I: `DefaultErrorHandler` + `DeadLetterPublishingRecoverer`; classification: invalid events are not retried.
D: section 6 steps 11 and 12.
C: `DeadLetterTopicConfig`, `RetryTopicConsumer`, `DeadLetterTopicConsumer`, `app.kafka.retry.*`.

**Consumer lag**
E: lag = log end offset - committed offset. Growing lag means consumers are slower than producers.
I: lag API, kafka-exporter metric `kafka_consumergroup_lag`, Grafana panels.
D: stop the consumer, publish, read lag, start the consumer (step 10).
C: `KafkaConsumerGroupAdminService.getLag`.

**Retention policies**
E: Kafka deletes old segments by time or size, independent of consumption. Compacted topics keep the latest value per key.
I: `log.retention.hours=168`, per topic `retention.ms` through the create topic API, `cleanup.policy=delete`.
D: create a topic with `"configs":{"retention.ms":"60000"}` and read `configs` back; messages older than the window disappear (after segment roll, so deletion is not instant).
C: `KAFKA_LOG_RETENTION_HOURS`, `KAFKA_LOG_SEGMENT_BYTES`, `CreateTopicRequest.configs`.

**Kafka transactions**
E: a transactional producer writes to several partitions/topics and commits consumer offsets atomically; `read_committed` consumers see only committed data.
I: not used by the demo producer (the demo does not need cross-topic atomicity); the consumer reads with `read_committed`. Section 9 explains why this does not span PostgreSQL.
D: n/a, documented limitation.
C: `isolation.level` in the consumer yml; add `spring.kafka.producer.transaction-id-prefix` to experiment.

**Kafka monitoring**
E: watch broker health, replication, throughput, errors, lag.
I: JMX exporter + kafka-exporter + Micrometer, Prometheus, four Grafana dashboards, Kafka UI.
D: section 12.
C: `monitoring/`.

**Performance tuning**
E: trade latency for throughput with batching and compression; scale with partitions.
I: `linger.ms`, `batch.size`, `compression.type`, `acks`, `max.poll.records`, `concurrency`, bulk publishing sends all records before waiting for acks.
D: compare `POST /api/kafka/messages/bulk` with 500 messages against 500 single SYNC calls; watch *Average batch size* and *Request rate* panels.
C: producer yml, `KafkaProducerService.publishBulk`.

**Scaling producers and consumers**
E: producers scale freely. Consumers scale up to the number of partitions per group; add partitions to scale further (key to partition mapping changes when partitions are added).
I: 3 partitions, `concurrency=3`; additional service instances join the same group and share partitions.
D: raise partitions only for new topics in this demo; run a second consumer instance and read the group's member list.
C: `app.kafka.consumer.concurrency`.

**Kafka security basics**
E: in production use TLS (encryption), SASL (authentication) and ACLs (authorization) on the broker; never expose PLAINTEXT listeners.
I: the broker uses PLAINTEXT for the local demo. The management API is protected by HTTP Basic with credentials from the environment, destructive operations are off by default, `spring.json.trusted.packages` limits deserialization, user supplied topic names are validated, correlation ids are sanitized, secrets live in `.env`.
D: call the admin API without credentials: 401; call delete: 403.
C: `SecurityConfig`, `AppKafkaProperties.Admin`, `.env.example`.

---

## 17. Cleanup

```bash
docker compose down            # stop, keep data
docker compose down -v         # stop and delete all demo data (Kafka, PostgreSQL, Prometheus, Grafana)
docker image rm kafka-demo/kafka-jmx:3.9.1 kafka-demo/kafka-producer-service:1.0.0 kafka-demo/kafka-consumer-service:1.0.0
mvn clean                      # remove target/ directories
```
