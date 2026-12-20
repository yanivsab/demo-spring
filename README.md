# Message services

Two independently scalable Spring Boot applications have separate Docker images. The collector accepts HTTP requests and publishes keyed JSON commands to Kafka; the handler consumes them and uses PostgreSQL through JPA. Kafka runs in single-broker KRaft mode. The Compose stack is intended for local development, not production.

The root Maven project aggregates three modules:

| Module | Java package | Purpose |
| --- | --- | --- |
| `collector` | `com.example.demo.collector` | HTTP API and Kafka replies; starts with `CollectorApplication` |
| `handler` | `com.example.demo.handler` | Kafka commands and JPA persistence; starts with `HandlerApplication` |
| `contracts` | `com.example.demo.contracts` | Shared JSON records and correlation-header constant; a library, not a service |

Both applications depend on `contracts`, not on each other. The collector has no database dependencies. The handler has no business REST API or OpenAPI dependency; servlet support hosts internal management endpoints only. Each starts its role directly without a Spring profile.

## Start and scale

```sh
read -rsp 'Grafana admin password: ' GRAFANA_ADMIN_PASSWORD; echo
export GRAFANA_ADMIN_PASSWORD
docker compose up --build -d
docker compose up -d --scale collector=2 --scale handler=2
docker compose ps
docker compose logs -f collector handler
```

Compose requires `GRAFANA_ADMIN_PASSWORD`; choose a strong local password and do not commit it. Grafana uses it to initialize the `admin` account on a new data volume. Changing the variable does not reset an existing account's password.

The gateway listens on `http://localhost:8080`; Swagger UI is at **http://localhost:8080/swagger-ui/index.html** and the OpenAPI document is at `/v3/api-docs`. Only the collector exposes REST endpoints; the handler is a Kafka consumer. Compose builds `message-collector:local` using `collector/Dockerfile` and `message-handler:local` using `handler/Dockerfile`. The gateway resolves collector replicas through Docker DNS. Expect a short delay while Kafka consumers join after startup or scaling.

## Build separately

Use JDK 21 and the repository root for all build commands. `./mvnw package` builds both applications and the contracts library. To build one application and its library dependency:

```sh
./mvnw -pl collector -am package
./mvnw -pl handler -am package
```

Run the resulting applications with `java -jar collector/target/app.jar` or `java -jar handler/target/app.jar`, supplying the Kafka and database environment variables as appropriate. For local execution outside Compose, Kafka must advertise an address reachable from the host.

Each Docker build uses the repository root as its context and packages only its selected application:

```sh
docker build -f collector/Dockerfile -t message-collector:local .
docker build -f handler/Dockerfile -t message-handler:local .
```

Set Compose variables in the shell or a `.env` file: `HTTP_PORT` (8080), `TOPIC_PARTITIONS` (6), `READ_TIMEOUT_MS` (10000), `POSTGRES_DB` (messages), `POSTGRES_USER` (messages), `POSTGRES_PASSWORD` (messages), and `HANDLER_GROUP` (message-handlers). Change the default database password for any non-local use. Topic partitions are set on initial creation; changing the variable does not resize existing topics. Each handler has one consumer per command topic, so parallelism per operation is limited by that topic's partition count. PostgreSQL and Kafka data persist in named volumes. `docker compose down` stops the stack; `docker compose down -v` **deletes all stored data**. The SQL initialization script runs only on a new PostgreSQL volume.

## API

All endpoints accept JSON. IDs must be integers and `msg` must be nonblank. Create, update and delete return `202 Accepted` when Kafka acknowledges the command, not when PostgreSQL has applied it. Duplicate creates do nothing; updates and deletes of absent IDs do nothing. No result or completion notification is provided for these asynchronous writes.

```sh
curl -i -X POST localhost:8080/messages -H 'Content-Type: application/json' -d '{"id":1,"msg":"hello"}'
curl -i -X PUT localhost:8080/messages -H 'Content-Type: application/json' -d '{"id":1,"msg":"updated"}'
curl -i -X POST localhost:8080/messages/read -H 'Content-Type: application/json' -d '{"id":1}'
curl -i -X POST localhost:8080/messages/delete -H 'Content-Type: application/json' -d '{"id":1}'
```

Read publishes to `message-read` and waits for a correlated response on the additional `message-read-replies` topic. It returns `200` with the message or `404` if absent; `504` means the handler did not reply in time, and `503` means publishing failed or could not be acknowledged. A publish timeout is ambiguous: Kafka may still accept the command. Each collector has its own reply consumer group so any replica can receive its own reply; replies are retained for one hour. Timed-out replies are ignored.

## Logging

Application logs use INFO for REST entry into all four actions and successful handler create/update/delete operations. Command publication, processing, skipped writes, and read/reply stages use DEBUG. Logs identify messages by ID and reads by correlation ID without including message contents. Enable detailed application logging with `LOGGING_LEVEL_COM_EXAMPLE_DEMO=DEBUG` in the collector and handler environments.

## Request tracing

Both applications use Micrometer Tracing with OpenTelemetry. HTTP requests, Kafka producers, and Kafka listeners propagate W3C trace context and export spans to the local Zipkin service. Existing log lines include trace and span IDs while a span is active, without changing INFO/DEBUG levels.

Open **http://localhost:9411** to search by service (`message-collector` or `message-handler`), time range, duration, or trace ID. Each collector HTTP response includes `X-Trace-Id`, including validation and read-error responses:

```sh
curl -i -X POST localhost:8080/messages/read \
  -H 'Content-Type: application/json' -d '{"id":1}'
```

Copy `X-Trace-Id` into Zipkin's trace-ID lookup to follow the request through the applications. A valid incoming `traceparent` continues the caller's trace. The existing Kafka `request-id` header is a separate read correlation ID used by `pending` to match replies; tracing does not replace it.

Create/update/delete HTTP spans end when the collector returns `202`, but their handler spans may finish later under the same trace. Read traces also include the handler's reply producer and the collector reply listener. With multiple collectors, additional reply-consumer spans from replicas ignoring unmatched replies are expected.

Compose uses **in-memory Zipkin storage**: trace history is bounded, can be evicted, and is lost when Zipkin restarts. This is local diagnostic history, not a durable audit log or request-status store. The UI is bound to loopback; `ZIPKIN_PORT` changes its host port. Local sampling defaults to 100%; set `TRACING_SAMPLING_PROBABILITY` between `0.0` and `1.0` to reduce it. Incoming parent sampling decisions may still be respected. Span export is asynchronous; allow a short delay before searching. Requests do not depend on Zipkin availability, but missing exports mean missing traces.

For standalone JARs, `ZIPKIN_ENDPOINT` defaults to `http://localhost:9411/api/v2/spans`; Compose points it at the internal Zipkin service. Traces include handler processing time, not separate SQL statement spans. No message contents or credentials are added as custom trace attributes.

## Metrics dashboard

Open **http://localhost:3000**, log in as `admin` with your configured password, and select **Applications / Message Services**. Prometheus is at **http://localhost:9090**. Both UIs bind to loopback; `GRAFANA_PORT` and `PROMETHEUS_PORT` change their host ports.

Both applications expose `/actuator/health` and `/actuator/prometheus` on **internal port 9091**, not through the gateway or a host-published management port. The collector's business API remains on 8080. The handler disables its main HTTP connector (`server.port=-1`) and runs only the separate management server. Management-network isolation is not a substitute for authentication in production.

Prometheus scrapes every replica using Compose DNS every **15 seconds** and retains **seven days** in `prometheus-data`. Grafana settings persist in `grafana-data`; its Prometheus datasource and dashboard are provisioned from `docker/grafana/`. The provisioned dashboard is read-only: edit its JSON in source, not the UI. Neither application depends on Prometheus or Grafana availability.

Use the dashboard's **Application** and **Instance** selectors for aggregate or per-replica views. Panels cover HTTP throughput/status/p95 latency, Kafka producer/listener attempts and durations/errors, pending reads, handler outcomes, JVM/CPU/GC, and handler Hikari pool usage. HTTP panels exclude management scrape traffic. Target `up` means scrape reachability, not full dependency health. Empty error/timeout series can mean no such events have been observed; consult target and traffic panels instead of interpreting missing data as healthy.

`app_message_operations_total` has bounded `action` and `outcome` labels: create `created`/`existing`, update `updated`/`missing`, delete `completed`, and read `found`/`missing`. These count completed handler **attempts**, including no-ops/replays, not unique messages. Same-value updates count as `updated`; a completed delete does not imply a row existed. Reads count only after reply acknowledgement. Failed attempts use framework Kafka error metrics rather than successful-outcome counters. `app_read_pending` measures each collector's outstanding requests, summed across selected replicas.

Counters reset on application restart. Prometheus retains samples, but rate/increase queries cannot reconstruct events that occurred before a first scrape or between restarts. A 202 response still means Kafka acceptance, not handler completion. Metric labels do not contain message IDs, correlation/trace IDs, or message contents. Kafka panels are application observations, not dedicated broker metrics or authoritative consumer-group lag.

The dashboard links to Zipkin's default local UI; edit the link if you change `ZIPKIN_PORT`. Metrics summarize all observed activity, independent of trace sampling. Persistent monitoring volumes survive recreation but are deleted by `docker compose down -v`.

## Semantics and limitations

The four command topics are `message-create`, `message-update`, `message-delete`, and `message-read`, keyed by ID. Kafka preserves ordering only within a single topic partition. **There is no ordering across these four topics**, even for the same ID: a read, update or delete may run before an earlier acknowledged create. Clients needing read-after-write or strict cross-operation ordering need a different design, such as a single command topic with per-ID sequencing and completion tracking.

Delivery is at least once: a crash between a database operation and committing the Kafka offset can cause replay. Operations are individually repeatable, but replay combined with cross-topic concurrency is not exactly-once and can change the final state. The handler retries failed records indefinitely; malformed or permanently failing records block their partition until repaired. The broker has one replica, no authentication or encryption, and no high-availability guarantee. For production, use a secured multi-broker Kafka cluster with replicated topics, managed credentials, monitoring, schema migrations, and a dead-letter/recovery policy. Limit access to the reply topic because it contains message contents. This demo provides no authentication or authorization.

Spring Framework 6.2.19 is currently reported as affected by CVE-2026-47884 and CVE-2026-47890, with no patched version reported for this branch. Their described prerequisites (XsltView with an implicit catch-all view, and SSE view fragments, respectively) are not used by this application. Reassess the advisories and upgrade when a fix is available, particularly before adding view rendering or SSE.

## Tests

Run `./mvnw test` with JDK 21 to test all modules, or use `./mvnw -pl collector -am test` / `./mvnw -pl handler -am test` for one application and its dependency. Alternatively, run the reactor tests using Docker:

```sh
docker run --rm -v "$PWD:/app" -w /app eclipse-temurin:21-jdk ./mvnw test
```

With the Compose stack running, `python3 scripts/smoke_test.py` exercises validation, OpenAPI, and all four operations through Kafka and PostgreSQL. Set `BASE_URL` to test a different gateway address.

Run `python3 scripts/tracing_smoke_test.py` to additionally verify exported trace IDs and connected HTTP/Kafka spans for all four operations, missing reads, and invalid payloads. Use `BASE_URL` and `ZIPKIN_URL` for different gateway/UI addresses, and 100% sampling for this check. It also works with scaled collectors/handlers.

Run `python3 scripts/metrics_smoke_test.py` with `GRAFANA_ADMIN_PASSWORD` set to verify fresh per-replica scraping, all business outcomes, bounded labels, pending cleanup, management isolation, and provisioned dashboard queries. Set `BASE_URL`, `PROMETHEUS_URL`, and `GRAFANA_URL` for other UI addresses. When scaled, set `EXPECTED_COLLECTORS` and `EXPECTED_HANDLERS` to the replica counts. The check polls across scrape intervals; use an otherwise idle local stack for reliable gauge assertions.


