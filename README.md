# Kafka Reliability Lab

## Local Kafka topics

With Docker Compose running from the repository directory, initialize the required topics from PowerShell:

```powershell
.\scripts\initialize-topics.ps1
```

The script uses Kafka CLI tools inside the existing `kafka` container. It checks each topic before creating it, never deletes or recreates topics, and verifies the partition count and replication factor. If an existing topic has different settings, the script reports the mismatch without changing it.

| Topic | Partitions | Replication factor |
|---|---:|---:|
| `orders` | 3 | 1 |
| `orders.DLT` | 3 | 1 |
| `orders.replay` | 3 | 1 |

## Publish and verify a sample order

Publish the built-in sample event with key `order-001`:

```powershell
.\scripts\publish-sample-event.ps1
```

The script records the end offsets of all `orders` partitions first, then publishes using the key so Kafka selects the partition. It consumes from those offsets to verify the newly published record and prints the topic, partition, offset, key, and JSON payload. Publishing again creates another sample record; it does not overwrite or delete prior messages.

To publish a different event, pass a key and a JSON string:

```powershell
$event = @{
    eventId = 'event-002'
    orderId = 'order-002'
    customerId = 'customer-002'
    amount = 75.50
    timestamp = '2026-12-17T12:05:00Z'
} | ConvertTo-Json -Compress

.\scripts\publish-sample-event.ps1 -Key 'order-002' -EventJson $event
```

The scripts expect `docker compose` to be available and the Compose services to be running. They do not modify `compose.yaml` or Kafka volumes.

## Spring Cloud Stream consumer

The application targets Java 21 and uses Spring Boot `4.2.0` with Spring Cloud `2026.0.0` (Spring Cloud Stream `5.1.0`). Spring's [compatibility matrix](https://spring.io/projects/spring-cloud#overview) maps Spring Cloud `2026.0.0` to Spring Boot `4.2.0`; see also the [Spring Cloud 2026.0 release notes](https://github.com/spring-cloud/spring-cloud-release/wiki/Spring-Cloud-2026.0-Release-Notes). The Kafka binder version is managed by the Spring Cloud BOM.

The functional consumer is named `processOrder` and reads `OrderEvent` records from `orders` using group `kafka-reliability-lab`. It logs event/order IDs, Kafka topic/partition/offset/key, and the processing time. It does not persist data. The binder is configured not to auto-create topics; use the existing Compose infrastructure and topic initializer.

### Build and test

From the repository root, with Java 21 and Maven installed:

```powershell
mvn clean verify
```

In IntelliJ IDEA, open the repository as a Maven project, set the Project SDK and Maven runner JRE to Java 21, reload the Maven project, and run `KafkaReliabilityLabApplication` from `src/main/java/com/aignat/kafkareliabilitylab/KafkaReliabilityLabApplication.java`.

To run from PowerShell with Maven:

```powershell
mvn spring-boot:run
```

The machine used to verify this project had Java 25; Maven compiles with `--release 21`. Use a Java 21 runtime in IntelliJ or on the command line when running the application in your normal environment.

### Publish a test order

With the application running and connected to Kafka, publish a new event using a unique event ID and order key:

```powershell
$event = @{
    eventId = 'event-phase2-001'
    orderId = 'order-phase2-001'
    customerId = 'customer-phase2-001'
    amount = 149.99
    timestamp = '2026-12-17T13:00:00Z'
} | ConvertTo-Json -Compress

.\scripts\publish-sample-event.ps1 -Key 'order-phase2-001' -EventJson $event
```

The consumer logs a record similar to:

```text
order_received eventId=event-phase2-001 orderId=order-phase2-001 topic=orders partition=2 offset=... key=order-phase2-001 processedAt=...
```

The partition and offset are assigned by Kafka and will vary. The sample event is only a local demonstration; do not reuse an event ID when verifying a new delivery.

### Consumer group, committed offsets, and lag

Open [Kafka UI](http://localhost:8081), select the local cluster, and inspect **Consumers** / **Consumer Groups** for `kafka-reliability-lab`. The group view shows its members, topic partitions, committed positions, and lag.

You can inspect the same committed offsets from PowerShell:

```powershell
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group kafka-reliability-lab
```

`CURRENT-OFFSET` is the group's committed next position for a partition; `LOG-END-OFFSET` is the current end position. `LAG` is the number of records between them: zero means the group is caught up, while a positive value means records remain to be processed. An uninitialized group may show `-` until it commits an offset.

### Initial retry and offset behavior

No retry, acknowledgment, or dead-letter properties are overridden in `application.yml`. For this imperative `Consumer<Message<OrderEvent>>`, Spring Cloud Stream's binder retry defaults to **3 total attempts** (including the first), with a **1-second** initial backoff, **2.0** multiplier, and **10-second** maximum backoff. The Kafka binder performs these retries in the binding by default, rather than delegating them to the Kafka listener container. With no DLQ configured, an exception that exhausts retries is logged and dropped by the default error handling; this is not durable failure recovery.

On successful processing, Spring Kafka's listener container manages commits with auto-commit disabled and defaults to `BATCH` acknowledgment: it commits offsets after all records from a `poll()` have been processed. A newly created, explicitly named group starts from the earliest available offset unless configured otherwise; an existing group resumes from its committed offsets. Because failures are handled by the binder's retry/error path, do not assume an exhausted record will be redelivered on restart. Failed-message retention and replay are deliberately not implemented in this phase.

### Test binder and real Kafka

`OrderEventJsonBindingTest` sends JSON bytes with `application/json` through Spring Cloud Stream's in-memory test binder and verifies that the consumer receives a converted `OrderEvent`. `OrderConsumerConfigurationTest` unit-tests logging with Kafka metadata headers. The test binder validates function wiring, message conversion, and application behavior without starting Kafka; it does not verify broker connectivity, partition assignment, real consumer-group offsets, or broker commits. The separate local-broker run above verifies those runtime connections.
