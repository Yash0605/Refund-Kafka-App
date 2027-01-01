# Kafka learning and interview revision

This is a living question-and-answer notebook for the Spring Boot refund lab. It combines our main learning sessions, side-chat doubts, debugging exercises and mock interview corrections. Open a question, answer aloud, then expand the answer to compare your reasoning. The code samples are reference excerpts; use the current project package names and configuration when applying them.

## Contents

- [Day 1 — Events, topics and the refund flow](#day-1--events-topics-and-the-refund-flow)
- [Day 2 — Partitions, brokers and replication](#day-2--partitions-brokers-and-replication)
- [Day 3 — Consumers, offsets and replay](#day-3--consumers-offsets-and-replay)
- [Day 4 — Kafka and Docker lab](#day-4--kafka-and-docker-lab)
- [Day 5 — Partition keys and ordering](#day-5--partition-keys-and-ordering)
- [Day 6 — Consumer groups and recovery](#day-6--consumer-groups-and-recovery)
- [Day 7 — Retention, compaction and durability](#day-7--retention-compaction-and-durability)
- [Day 8 — Spring Boot producer, REST and listener](#day-8--spring-boot-producer-rest-and-listener)
- [Day 9 — H2, JPA, transactions and idempotency](#day-9--h2-jpa-transactions-and-idempotency)
- [Day 10 — Retries, DLT and serialization failures](#day-10--retries-dlt-and-serialization-failures)
- [Topics to add next](#topics-to-add-next)
- [Template for future questions](#template-for-future-questions)

## Day 1 — Events, topics and the refund flow

<details>
<summary><strong>D01-Q01. What are an event, topic, producer and consumer in our refund application?</strong></summary>

**Recall.** An event represents an occurrence, a topic stores events, the producer publishes and the consumer reads them.

Our application publishes `RequestSubmitted`, `RequestApproved` and `RequestCompleted` to `customer-requests`. A status consumer applies the event to the refund database. An audit consumer can independently build the event history.

```text
Request API → Producer → customer-requests → Status consumer → Database
                                          → Audit consumer
```

</details>

<details>
<summary><strong>D01-Q02. What is the difference between the Kafka key and the event value?</strong></summary>

The key is separate record metadata. We send `cust-42` as a String key. The value contains the business event serialized as JSON, including fields such as `eventId`, `eventType`, `customerId`, `requestId` and `occurredAt`.

**Recall.** The Kafka key influences default partition selection; the `eventId` identifies a business event for consumer idempotency. They serve different purposes.

</details>

<details>
<summary><strong>D01-Q03. Why use Kafka between services?</strong></summary>

The producer publishes an event once and independent consumers can process it at their own pace. Kafka retains events, buffers bursts and supports replay while the relevant data remains available. The producer can acknowledge publication independently of downstream business processing.

</details>

**Milestone.** Confluent Apache Kafka Fundamentals Accreditation earned on 16 December 2026. [Kafka 101](https://developer.confluent.io/courses/apache-kafka/events/)

## Day 2 — Partitions, brokers and replication

<details>
<summary><strong>D02-Q01. What is a partition and how does it differ from a topic?</strong></summary>

A topic is a named collection of records. Each partition is an ordered log with its own offsets. Partitions allow records to be distributed and consumed in parallel.

</details>

<details>
<summary><strong>D02-Q02. What is a Kafka broker and what do a leader and follower do?</strong></summary>

A broker is a Kafka server. Each replicated partition has a leader that handles writes and normally serves reads. Followers copy the leader's log. An eligible replica can take over after leader failure.

</details>

<details>
<summary><strong>D02-Q03. How do partition count and replication factor differ?</strong></summary>

With three partitions and a replication factor of three, there are three distinct logs with three replicas each. In our one-broker lab we have three partitions and replication factor one, so each log has a single replica.

**Recall.** Partitions support parallelism. Replication supports durability and failover.

</details>

<details>
<summary><strong>D02-Q04. Why does a record key help preserve ordering?</strong></summary>

Under default keyed partitioning, a fixed serialized key and unchanged partition count ordinarily map to the same partition. All records in that partition are consumed in offset order when read forward. The application must also preserve processing order when using asynchronous concurrency.

</details>

## Day 3 — Consumers, offsets and replay

<details>
<summary><strong>D03-Q01. What is the difference between a record offset and a committed offset?</strong></summary>

A record offset identifies its position in a partition. The group's committed offset normally identifies the next position from which the group should resume.

| Record just processed | Committed position after processing |
|---:|---:|
| 0 | 1 |
| 1 | 2 |
| 2 | 3 |

**Common mistake.** If the last committed offset is `1`, recovery resumes at record `1`, not `2`.

</details>

<details>
<summary><strong>D03-Q02. What is consumer lag?</strong></summary>

For committed-offset lag, subtract the group's committed offset from the log-end offset. With records 0, 1 and 2, the log end is 3. If the group committed 1, lag is 2 and it resumes with records 1 and 2. Lag can include records already handled by application code whose offsets have not yet been committed.

</details>

<details>
<summary><strong>D03-Q03. Can two consumer groups read the same Kafka event?</strong></summary>

Yes. `status-service`, `audit-service` and later `refund-status-app` have independent membership, assignments and committed offsets. A rebalance within one group leaves the other group's membership unchanged.

</details>

<details>
<summary><strong>D03-Q04. Why can a consumer replay an event that it previously read?</strong></summary>

Consumption does not remove a record from the topic. A consumer can read retained data again using a new group, an explicit offset reset or `seek()`. A crashed consumer can also receive a record again when the group's committed position is behind its actual processing progress.

</details>

<details>
<summary><strong>D03-Q05. What happens if the consumer updates the database and crashes before committing the offset?</strong></summary>

The database transaction may already be committed. Kafka resumes from the last committed consumer offset and may deliver the event again. The receiving application must make its business effects idempotent. Producer acknowledgements cannot solve this consumer-side failure window.

</details>

## Day 4 — Kafka and Docker lab

<details>
<summary><strong>D04-Q01. Why did we first publish records with PowerShell instead of Spring Boot?</strong></summary>

We used Kafka's console tools inside Docker to verify the broker, topic and partitioning independently. This established a working baseline before introducing Spring Boot, Java serialization and HTTP handling.

</details>

<details>
<summary><strong>D04-Q02. How do I start and inspect the lab broker and topic?</strong></summary>

```powershell
docker start kafka-day4
docker ps
docker exec kafka-day4 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic customer-requests
```

The original container was created using `apache/kafka:4.4.0` with host port 9092 mapped to Kafka's port 9092. The topic has three partitions and replication factor one. Restarting this existing container preserved our lab data.

</details>

<details>
<summary><strong>D04-Q03. How do I publish a keyed record and inspect its metadata?</strong></summary>

```powershell
'cust-42|{"eventId":"example-cli","eventType":"RequestSubmitted","customerId":"cust-42","requestId":"req-cli"}' | docker exec -i kafka-day4 /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic customer-requests --reader-property parse.key=true --reader-property 'key.separator=|'
```

```powershell
docker exec kafka-day4 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic customer-requests --from-beginning --timeout-ms 5000 --formatter-property print.key=true --formatter-property print.partition=true --formatter-property print.offset=true
```

The producer splits the line at `|`. The consumer prints the key, partition, offset and payload. A console consumer with a new group can read the retained history.

</details>

<details>
<summary><strong>D04-Q04. What did the first refund experiment actually demonstrate?</strong></summary>

| Event | Key | Partition | Offset |
|---|---|---:|---:|
| evt-001, RequestSubmitted | cust-42 | 2 | 0 |
| evt-002, RequestApproved | cust-42 | 2 | 1 |
| evt-003, RequestCompleted | cust-42 | 2 | 2 |

All three events mapped to partition 2 and were appended in lifecycle order.

</details>

## Day 5 — Partition keys and ordering

<details>
<summary><strong>D05-Q01. Do different keys necessarily map to different partitions?</strong></summary>

No. The partitioner maps many possible key hashes to a finite number of partitions. Different keys can land on the same partition.

</details>

<details>
<summary><strong>D05-Q02. Do events with the same key necessarily receive consecutive offsets?</strong></summary>

No. Another key may map to the same partition and be appended between them, even with a single producer. This actually happened in our exercise.

| Event | Key | Partition | Offset |
|---|---|---:|---:|
| evt-004 | cust-42 | 2 | 3 |
| evt-005 | cust-99 | 2 | 4 |
| evt-006 | cust-42 | 2 | 5 |
| evt-007 | cust-17 | 1 | 0 |

**Recall.** Offsets belong to partitions, and the partition's append order includes every key stored there.

</details>

<details>
<summary><strong>D05-Q03. Why did evt-007 receive offset 0 even though it was published last?</strong></summary>

It was the first record on partition 1. Partition 2, offset 5 and partition 1, offset 0 cannot establish which event was globally received first. A consumer may observe them in either order across partitions.

</details>

<details>
<summary><strong>D05-Q04. What is a hot partition? Will increasing partitions fix it?</strong></summary>

A heavily used key can overload one partition, causing skew and lag. More partitions do not divide a single key across different partitions under ordinary keyed routing. More consumers can help if that consumer is also responsible for other busy partitions. Investigate per-partition arrival rate, processing rate, key distribution and downstream bottlenecks.

</details>

<details>
<summary><strong>D05-Q05. Should our key be customerId or requestId?</strong></summary>

`customerId` preserves order among all events for one customer under fixed keyed partitioning. `requestId` preserves each refund's lifecycle order and can spread separate requests belonging to one customer across partitions. Choose the key according to the business ordering boundary and traffic distribution.

</details>

<details>
<summary><strong>D05-Q06. What if the application publishes the exact same event again?</strong></summary>

Kafka can append another record with a fresh offset even if its key, JSON and `eventId` exactly match a previous record. The consumer's database idempotency prevents duplicate business effects. Producer retry idempotence addresses a narrower duplication scenario covered on Day 8.

</details>

## Day 6 — Consumer groups and recovery

<details>
<summary><strong>D06-Q01. How are three partitions assigned to one, two or four consumers in the same group?</strong></summary>

One consumer can own all three. Two consumers can split the partitions 2+1. With four consumers, at most three can have assigned partitions, so one is idle in this standard consumer group.

In our actual experiment, consumer A owned 0 and 1, and B owned 2. When A stopped, B acquired all three partitions.

</details>

<details>
<summary><strong>D06-Q02. How did we inspect group assignments and offsets?</strong></summary>

```powershell
docker exec kafka-day4 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group status-service --members --verbose
docker exec kafka-day4 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group status-service
```

After publishing `evt-008` and `evt-009`, our observed committed offsets and log-end offsets were 0 for partition 0, 2 for partition 1 and 7 for partition 2. Lag was zero everywhere. The last new record offsets were 1 and 6 respectively.

</details>

<details>
<summary><strong>D06-Q03. Does --from-beginning force a previously used group to replay everything?</strong></summary>

A valid committed offset takes precedence. `auto.offset.reset` determines the starting position when the committed position is missing or invalid.

| Value | Position when reset is needed |
|---|---|
| `earliest` | Oldest retained record |
| `latest` | Current log end, then new records |
| `none` | Raise an error |

An explicit reset on an inactive group or a fresh group ID can initiate replay. `seek()` can also reposition a consumer. A new `audit-service` group can read all retained events independently of `status-service`.

</details>

<details>
<summary><strong>D06-Q04. How does Kafka detect a consumer crash?</strong></summary>

With the classic protocol, consumers send periodic heartbeats to the group coordinator. If heartbeats stop beyond the session timeout, Kafka removes that member and reassigns its partitions. The remaining consumer resumes each acquired partition from its group's committed position.

</details>

<details>
<summary><strong>D06-Q05. What is the difference between session.timeout.ms and max.poll.interval.ms?</strong></summary>

| Configuration | Purpose | Classic lab reference default |
|---|---|---|
| `heartbeat.interval.ms` | Periodic liveness signals | 3 seconds |
| `session.timeout.ms` | How long missing heartbeats are tolerated | 45 seconds |
| `max.poll.interval.ms` | Time allowed between polls | 5 minutes |
| `max.poll.records` | Maximum records returned by one poll | 500 |

A consumer can still send heartbeats but exceed the poll interval because processing is too slow. It may lose partition ownership and fail to commit. The subsequent poll may require rejoining the group.

</details>

<details>
<summary><strong>D06-Q06. If processing 500 records takes one second per record, what would you change?</strong></summary>

The batch takes around 500 seconds, beyond a 300-second poll limit. Reduce `max.poll.records`, optimize business processing or increase `max.poll.interval.ms` with headroom. Increasing the interval prevents unnecessary rebalances but does not directly increase business throughput. Uncommitted processing can be redelivered after a rebalance.

</details>

<details>
<summary><strong>D06-Q07. What is the difference between eager, cooperative and KIP-848 consumer rebalancing?</strong></summary>

Eager rebalancing revokes existing assignments during reassignment. Cooperative rebalancing transfers partitions incrementally, reducing disruption. The newer `consumer` group protocol (KIP-848) uses broker-managed incremental assignments and broker-controlled heartbeat and session settings. Our CLI logs referred to this option; the classic protocol was still the configured default.

</details>

<details>
<summary><strong>D06-Q08. How should I investigate rising lag with low CPU usage?</strong></summary>

Inspect lag by partition, input rate, processing rate, DB latency, connection pool utilization, REST call latency, retries, batch processing time and rebalances. A hot partition cannot be split among several active members of a standard consumer group. Scale only after identifying the bottleneck.

</details>

[Kafka consumer configurations](https://kafka.apache.org/44/configuration/consumer-configs/) · [Kafka group operations](https://kafka.apache.org/44/operations/basic-kafka-operations/)

## Day 7 — Retention, compaction and durability

<details>
<summary><strong>D07-Q01. How do time-based retention and log compaction differ?</strong></summary>

`cleanup.policy=delete` removes eligible old segments according to configured time or size. `cleanup.policy=compact` eventually retains the latest record for each key, subject to tombstone and segment-cleaner behaviour. Compaction is asynchronous; active segments and cleaner eligibility can delay removal of older records.

</details>

<details>
<summary><strong>D07-Q02. What is a tombstone? Is {"status":null} a tombstone?</strong></summary>

A tombstone is a record with a key and a genuine null value. On a compacted topic it marks the key for removal. A JSON document containing a null field is still a non-null payload. After compaction, deleted key history is eventually removed, and the tombstone itself can later expire. The consumer must explicitly handle any deletion of external database state.

CLI example using the `refund-status` compacted topic:

```powershell
'req-101|NULL' | docker exec -i kafka-day4 /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic refund-status --reader-property parse.key=true --reader-property 'key.separator=|' --reader-property null.marker=NULL
```

</details>

<details>
<summary><strong>D07-Q03. How should the refund system store latest status and a 90-day audit history?</strong></summary>

Use a compacted `refund-status` topic keyed by `requestId` for the latest state of each refund. Use a lifecycle event topic such as `customer-requests` with `cleanup.policy=delete` and `retention.ms=7776000000` for 90 days of history. Plan sufficient storage and ensure other limits do not delete history prematurely.

If the compacted topic were keyed by `customerId`, only the latest state record for that customer would eventually survive, which could erase the separate state of other refunds.

</details>

<details>
<summary><strong>D07-Q04. What do producer acks=0, acks=1 and acks=all mean?</strong></summary>

| Setting | Acknowledgement requirement | Failure trade-off |
|---|---|---|
| `0` | Producer waits for no broker acknowledgement | Delivery cannot be confirmed |
| `1` | Leader accepts the append | A leader failure before replication may lose the record |
| `all` | All current in-sync replicas acknowledge | Strongest normal durability guarantee, subject to ISR availability |

</details>

<details>
<summary><strong>D07-Q05. What is the ISR? How does min.insync.replicas work?</strong></summary>

The ISR contains the leader and sufficiently caught-up followers. Assuming the ordinary ISR semantics, with replication factor 3, `min.insync.replicas=2` and `acks=all`:

| ISR size | Write outcome |
|---:|---|
| 3 | All three acknowledge |
| 2 | Both acknowledge |
| 1 | Write fails; minimum ISR is unmet |

**Common mistakes.** The leader counts toward ISR. When three replicas are in sync, all three must acknowledge even though the minimum is two. With `acks=1`, leader failure after acknowledgement may cause acknowledged data loss; it is not primarily a stale-read problem.

</details>

<details>
<summary><strong>D07-Q06. Which acknowledgement policy is appropriate for financial refunds?</strong></summary>

For durability-sensitive writes, `acks=all` with multiple replicas and a suitable minimum ISR is usually preferred. It can reject writes when the cluster cannot meet the configured durability threshold. A single-broker learning environment cannot demonstrate replicated availability.

</details>

[Kafka log design and compaction](https://kafka.apache.org/design/) · [Producer configs](https://kafka.apache.org/44/configuration/producer-configs/) · [Topic configs](https://kafka.apache.org/44/configuration/topic-configs/)

## Day 8 — Spring Boot producer, REST and listener

The project uses Spring Boot 4.2.1, Maven, Java 17 target (a Java 21 JDK was available), Web MVC, Spring Kafka and Jakarta Validation. Our development process is to state a requirement, implement it, inspect the failure, identify the missing dependency or configuration and retry.

<details>
<summary><strong>D08-Q01. What roles do the Spring Web MVC, Kafka and Validation starters play?</strong></summary>

Web MVC provides `@RestController`, HTTP mapping and JSON request/response handling. Kafka provides producer and listener infrastructure. Validation provides runtime request validation. Spring Boot dependency management supplies compatible library versions.

If an import such as `@RestController` is unresolved, inspect `pom.xml` and `mvn dependency:tree` first. If Maven has already resolved `spring-web`, check IDE Maven synchronization, module configuration and SDK rather than adding an unrelated dependency.

</details>

<details>
<summary><strong>D08-Q02. Why configure separate key and value serializers and JSON type properties?</strong></summary>

Our key is a string and our event value is a Java object. `StringSerializer` encodes the key; Spring Kafka 4.x `JacksonJsonSerializer` encodes the event as JSON. The consumer uses matching deserializers. The default JSON type tells the consumer what Java class to build for headerless records from the CLI. Disabling type headers makes our wire format independent of producer-side Java class names for this known event shape.

```properties
spring.kafka.bootstrap-servers=localhost:9092
spring.kafka.producer.key-serializer=org.apache.kafka.common.serialization.StringSerializer
spring.kafka.consumer.key-deserializer=org.apache.kafka.common.serialization.StringDeserializer
spring.kafka.consumer.properties[spring.json.value.default.type]=com.example.refundkafkalab.event.RefundEvent
spring.kafka.consumer.properties[spring.json.use.type.headers]=false
spring.kafka.producer.properties[spring.json.add.type.headers]=false
```

The Day 10 configuration supplies the custom value serializer in Java and wraps the JSON consumer deserializer for poison records. Use the actual class package in the configured default type.

</details>

<details>
<summary><strong>D08-Q03. Why use a new group called refund-status-app?</strong></summary>

The application needs independent partition assignments and progress from the CLI's `status-service` and `audit-service` groups. With `auto-offset-reset=earliest`, a new group can read retained CLI records. After committing offsets, restarting the same group resumes from those positions.

We verified on Day 8 that all three new same-key events landed on partition 2 and were not replayed automatically after restart.

</details>

<details>
<summary><strong>D08-Q04. Why use @Service, @Component and constructor injection?</strong></summary>

`@Service` represents business or application services, `@Component` is a general managed bean, `@Repository` identifies persistence components and `@RestController` exposes REST endpoints. All are stereotypes that allow Spring to manage the appropriate beans. Constructor injection expresses required dependencies and supports `final` instance fields, simpler testing and immutable references.

```java
import org.springframework.stereotype.Service;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
```

Use `@Value("${app.kafka.topic}")` on a constructor parameter or field to access the configured topic. Passing the placeholder as an ordinary Java string leaves it literal.

</details>

<details>
<summary><strong>D08-Q05. What does KafkaTemplate.send() return and why return it from the producer?</strong></summary>

`send()` returns a `CompletableFuture<SendResult<K,V>>`. Its result exposes broker record metadata, including partition and offset. Return the future so the controller can observe asynchronous publication success or failure. Use `whenComplete()` for logging without transforming the result.

```java
kafkaTemplate.send(topic, event.customerId(), event)
    .whenComplete((result, ex) -> {
        if (ex == null) {
            log.info("Published partition={}, offset={}",
                    result.getRecordMetadata().partition(),
                    result.getRecordMetadata().offset());
        } else {
            log.error("Kafka publish failed", ex);
        }
    });
```

The producer's return type started as `CompletableFuture<SendResult<String, RefundEvent>>` and broadened to `CompletableFuture<SendResult<String, Object>>` in the Day 10 multi-type serializer configuration.

</details>

<details>
<summary><strong>D08-Q06. How does SLF4J replace System.out.println?</strong></summary>

```java
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

private static final Logger log = LoggerFactory.getLogger(RefundEventProducer.class);

log.info("Published key={}, offset={}", key, offset);
log.error("Failed to publish refund event", exception);
```

Use INFO for normal lifecycle events, DEBUG for additional diagnostics, WARN for abnormal conditions and ERROR for failures requiring attention. Expected duplicate delivery can be INFO or DEBUG.

</details>

<details>
<summary><strong>D08-Q07. How can a REST controller handle the future without blocking?</strong></summary>

```java
return producer.publish(event)
    .thenApply(result -> ResponseEntity.ok(
        "Published at offset " + result.getRecordMetadata().offset()))
    .exceptionally(ex -> {
        log.error("Publish failed", ex);
        return ResponseEntity.internalServerError().body("Publish failed");
    });
```

Spring MVC can return a `CompletableFuture<ResponseEntity<String>>`. The original servlet thread is released when the request enters async processing, while the client waits for the result. The callback completes the response future, and the servlet container processes the async dispatch on an available thread. The Kafka producer background thread typically executes a lightweight `thenApply()` callback if it completes the future; an already-completed future may run it on the attaching thread.

Calling `.get()` or `.join()` in the controller would block that request thread. Some work inside `send()` itself can still block, for example waiting for metadata or buffer availability.

</details>

<details>
<summary><strong>D08-Q08. When should I use thenApplyAsync() instead of thenApply()?</strong></summary>

Use `thenApply()` for lightweight transformations, such as constructing a response from record metadata. Heavy CPU work, blocking database or REST calls should use an appropriately sized explicit executor with `thenApplyAsync()`. A slow inline callback can delay the Kafka producer thread. Without an explicit executor, async callbacks commonly use the shared ForkJoinPool.

</details>

<details>
<summary><strong>D08-Q09. Does HTTP 200 from POST /api/refund-events mean the database update succeeded?</strong></summary>

HTTP success from this producer endpoint means Kafka acknowledged publication. A downstream consumer can later succeed, retry or send the record to the DLT. HTTP submission and consumer business processing are independent stages.

</details>

<details>
<summary><strong>D08-Q10. Why use Jakarta @Valid and @NotBlank instead of JSpecify @NonNull?</strong></summary>

`@Valid` on the REST request body invokes Jakarta Bean Validation for the DTO. `@NotBlank` rejects null, empty and whitespace-only text. `@NotNull` rejects null. JSpecify describes nullability for static analysis and does not automatically make Spring reject invalid HTTP requests.

```java
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
```

For HTTP 400, examine the request JSON, content type, field names, enum or date parsing, and validation exceptions. Kafka records read directly from the topic do not automatically pass through REST controller validation. Our earlier CLI events sometimes omitted `occurredAt`, so listener handling must account for that historical data.

</details>

<details>
<summary><strong>D08-Q11. How do @KafkaListener, ConsumerRecord and @Header capture the Kafka metadata?</strong></summary>

```java
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;

@KafkaListener(topics = "${app.kafka.topic}")
public void consume(ConsumerRecord<String, RefundEvent> record) {
    log.info("Key={}, partition={}, offset={}",
        record.key(), record.partition(), record.offset());
    refundService.process(record.value());
}
```

Alternatively, use `@Payload RefundEvent` alongside `@Header(KafkaHeaders.RECEIVED_KEY)`, `@Header(KafkaHeaders.RECEIVED_PARTITION)` and `@Header(KafkaHeaders.OFFSET)`. A nullable key requires an optional header declaration. `ConsumerRecord` gives convenient access to the whole record, useful for debugging retries and DLTs. `@Header` is useful when only specific metadata is required.

</details>

<details>
<summary><strong>D08-Q12. What does producer enable.idempotence protect against?</strong></summary>

If the broker stores a record and the acknowledgement is lost, the producer may retry. Kafka's producer IDs and sequence numbers can deduplicate these retry attempts. Modern Kafka producers default to idempotence when compatible settings are used (`acks=all`, retries enabled, and at most five in-flight requests per connection).

A separate application-level send of the same business event can still append another record. Our database deduplicates based on `eventId`.

</details>

<details>
<summary><strong>D08-Q13. What is the difference between Spring Kafka RECORD and BATCH ack modes?</strong></summary>

With automatic offset commits disabled, `RECORD` commits progress following successful handling of individual records. `BATCH` (the default) generally commits processed progress after handling the records returned by a poll. Error handling can commit successfully processed records within a failing poll as well.

For offsets 0, 1 and 2, RECORD can commit 1, then 2, then 3. BATCH ordinarily commits the final progress after all three succeed. More frequent commits reduce some replay exposure but cost additional commit overhead. Neither mode makes the database and Kafka offset atomically committed together.

</details>

<details>
<summary><strong>D08-Q14. Where is KafkaConsumer.poll() called when using @KafkaListener?</strong></summary>

Spring registers the annotated method and creates a listener container through its factory. The container runs a consumer thread, subscribes the Kafka client, invokes `poll()` and dispatches returned records to the listener. Deserialization takes place within the Kafka poll process before the listener sees a usable record. The container also coordinates offset commits, retries, rebalancing and lifecycle.

```text
@KafkaListener registration → Listener container factory → Listener container
                                                        ↓
                                   poll() + deserialize → listener → offset management → repeat
```

</details>

[Spring Kafka Quick Tour](https://docs.spring.io/spring-kafka/reference/quick-tour.html) · [Spring Boot Kafka support](https://docs.spring.io/spring-boot/reference/messaging/kafka.html) · [Listener container reference](https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/message-listener-container.html)

## Day 9 — H2, JPA, transactions and idempotency

<details>
<summary><strong>D09-Q01. What is H2? Why use file mode for our test?</strong></summary>

H2 is a Java relational database that can run in-memory or with persistent file storage, including embedded mode. It is convenient for development and testing without a separate server. Our duplicate and crash-recovery tests need database state to survive application restarts, so file mode is appropriate.

```properties
spring.datasource.url=jdbc:h2:file:./data/refunddb
spring.datasource.username=sa
spring.datasource.password=
spring.jpa.hibernate.ddl-auto=update
spring.jpa.show-sql=true
```

The file path is relative to the process working directory. The generated `data/refunddb.mv.db` should be excluded from Git using `data/`. In-memory mode (`jdbc:h2:mem:refunddb`) normally loses data when the database closes.

</details>

<details>
<summary><strong>D09-Q02. Why consider PostgreSQL in production? Could MongoDB also work?</strong></summary>

PostgreSQL fits structured refund data, unique constraints, relational queries and multi-row ACID transactions. MongoDB also supports unique indexes and multi-document transactions, and is a valid choice when document-oriented access patterns fit. The requirement is durable atomic storage of the event marker and status change; choose the database based on modelling, operations and consistency requirements. Embedded H2 is primarily our lightweight local lab database.

</details>

<details>
<summary><strong>D09-Q03. What caused Entity and DataSource startup errors?</strong></summary>

`cannot find symbol: Entity` indicates an unresolved JPA annotation or dependency. `Failed to determine a suitable driver class` indicates Spring could not establish a datasource. `ClassNotFoundException: org.h2.Driver` points to a missing runtime driver or unresolved classpath.

The relevant dependencies are `org.springframework.boot:spring-boot-starter-data-jpa` and `com.h2database:h2` (runtime scope). Refresh Maven and verify `mvn dependency:tree` if a declared dependency is still unresolved. `jakarta.persistence.Entity` is supplied through JPA. H2 is needed on the runtime classpath because it is the JDBC database driver.

</details>

<details>
<summary><strong>D09-Q04. What is ddl-auto and which option should we use?</strong></summary>

| Value | Hibernate behaviour |
|---|---|
| `create` | Drops and recreates the schema on startup |
| `create-drop` | Recreates it on startup and drops it on shutdown |
| `update` | Attempts to create or adapt schema while keeping existing data |
| `validate` | Checks mappings against the schema; fails on incompatibility |
| `none` | Skips schema management |

Use `update` for the lab so the processed-event records can survive restarts. Production schema evolution commonly uses explicit migrations (Flyway or Liquibase), with Hibernate validation.

</details>

<details>
<summary><strong>D09-Q05. How does the entire Spring Boot database mechanism work?</strong></summary>

```text
application.properties + JPA starter
        ↓
Spring Boot → DataSource → HikariCP connection pool → H2
        ↓
Hibernate / EntityManagerFactory → persistence context
        ↓
Spring Data JPA repository proxies
        ↓
Application service → EntityManager → Hibernate SQL → JDBC → database
```

Spring Boot creates the database infrastructure and discovers JPA entities and repository interfaces. Spring Data supplies repository implementations. Hibernate is the JPA provider that translates entity operations into SQL, and JDBC uses database connections to execute it.

</details>

<details>
<summary><strong>D09-Q06. How are RefundStatus and ProcessedEvent represented as entities?</strong></summary>

`@Entity` registers a persistent Java class, `@Table(name = "refund_status")` maps the intended table, `@Id` identifies the primary key and `@Enumerated(EnumType.STRING)` maps the status enum. `RefundStatus` uses `requestId` as its ID; `ProcessedEvent` uses `eventId` to enforce uniqueness. Fields should be private. Both entities require a protected or public no-argument constructor in addition to convenient business constructors.

```java
@Entity
@Table(name = "processed_event")
public class ProcessedEvent {
    @Id private String eventId;
    private Instant processedAt;

    protected ProcessedEvent() {}

    public ProcessedEvent(String eventId, Instant processedAt) {
        this.eventId = eventId;
        this.processedAt = processedAt;
    }
}
```

Declaring any parameterized constructor removes Java's implicit zero-argument default. JPA needs the explicit zero-argument constructor to reconstruct entities.

</details>

<details>
<summary><strong>D09-Q07. How do I create repositories? Should their fields be static?</strong></summary>

```java
public interface RefundStatusRepository extends JpaRepository<RefundStatus, String> {}
public interface ProcessedEventRepository extends JpaRepository<ProcessedEvent, String> {}
```

Spring Data creates the implementations. A separate implementation or explicit `@Repository` on these interfaces is unnecessary. Inject both repository instances into `RefundProcessingService` using a constructor with `private final` instance fields. A static repository field interferes with normal instance dependency injection and lifecycle. Use `findById()` for `Optional<T>` retrieval and `existsById()` to check presence.

</details>

<details>
<summary><strong>D09-Q08. What exactly is EntityManager? How does dirty checking work internally?</strong></summary>

The JPA `EntityManager` manages entities in a persistence context. Hibernate keeps identity and loaded-state snapshots (including metadata such as `EntityEntry`). When a managed entity changes, dirty checking compares current persistent values with the snapshot during flush. It schedules SQL for changed entities. Hibernate can also use bytecode-enhanced dirty tracking.

```java
@Transactional
public void approve(String requestId) {
    RefundStatus status = refundStatusRepository.findById(requestId).orElseThrow();
    status.setStatus(RefundState.APPROVED);
}
```

No additional `save()` is needed for this managed entity. The change is flushed before commit. By default Hibernate may update unchanged mapped columns as well; `@DynamicUpdate` can restrict the statement to dirty columns. Detached entities are outside that persistence context's automatic tracking.

</details>

<details>
<summary><strong>D09-Q09. What is the difference between persist(), merge(), save() and flush()?</strong></summary>

| Operation | Purpose |
|---|---|
| `persist()` | Makes a new entity managed and schedules its insertion |
| `merge()` | Copies state into a managed entity and returns that instance |
| `JpaRepository.save()` | Chooses persist or merge based on the entity's newness determination |
| `flush()` | Synchronizes pending persistence changes with the database |

`save()` on an entity with an assigned ID can choose merge. An existing event ID may be merged into an existing row, so this method alone does not implement an exclusive event claim.

</details>

<details>
<summary><strong>D09-Q10. How does flush differ from commit?</strong></summary>

Flush executes pending SQL inside the active database transaction. Commit makes the transaction durable and concludes it. A flushed insert or update can still be rolled back. Flush may also occur before queries or when invoked explicitly.

If the application flushes a `ProcessedEvent` and later throws an unchecked exception, the transaction rolls back both that marker and any refund update. Therefore, Kafka offset advancement must follow successful database commit, not merely flush.

</details>

<details>
<summary><strong>D09-Q11. Where does the @Transactional boundary belong?</strong></summary>

Use a public processing method on a separate Spring-managed service called by the Kafka listener. This lets the Spring proxy begin and commit or roll back the transaction. An unchecked exception normally triggers rollback. Avoid bypassing the proxy through ordinary self-invocation and avoid swallowing processing failures inside the listener.

**Recall.** The processed-event marker and refund status update belong to one DB transaction. Either both commit or both roll back.

</details>

<details>
<summary><strong>D09-Q12. Why is existsById() followed by save() vulnerable to concurrent duplicates?</strong></summary>

Two transactions can both observe that a marker is absent. `save()` may merge with an existing assigned-ID row. Use the primary key constraint with an explicit insert and flush to claim the event inside the same transaction as its business update.

```java
if (processedEventRepository.existsById(event.eventId())) {
    log.info("Duplicate event {}", event.eventId());
    return;
}
entityManager.persist(new ProcessedEvent(event.eventId(), Instant.now()));
entityManager.flush();
// Update the refund status inside the same transaction.
```

With a competing insert, the losing transaction must roll back. If the winner commits, a retry observes the marker and returns. If the winner rolls back, the competing transaction may acquire the claim. A lock timeout or other database error requires normal failure handling. Never swallow a constraint exception and continue using the failed transaction; classify a confirmed duplicate outside that transaction and let unrelated failures propagate.

</details>

<details>
<summary><strong>D09-Q13. Is EntityManager appropriate in production? What other atomic claim designs exist?</strong></summary>

Yes. Use Spring Data repositories for routine CRUD and use a custom repository with `EntityManager` for specific persistence control. A database-native atomic insert can also claim a unique event ID. For example in PostgreSQL:

```sql
INSERT INTO processed_event (event_id, processed_at)
VALUES (?, ?) ON CONFLICT (event_id) DO NOTHING;
```

The affected row count indicates whether the claim succeeded. The claim and status update must share the same transaction. PostgreSQL syntax is database-specific; our H2 lab uses `persist()` and `flush()`.

</details>

<details>
<summary><strong>D09-Q14. Why convert eventType into a RefundState enum? How do state transitions work?</strong></summary>

Use a domain enum in the `domain` package to capture valid business states and transitions.

```java
public enum RefundState {
    SUBMITTED, APPROVED, COMPLETED;

    public static RefundState fromEventType(String eventType) {
        return switch (eventType) {
            case "RequestSubmitted" -> SUBMITTED;
            case "RequestApproved" -> APPROVED;
            case "RequestCompleted" -> COMPLETED;
            default -> throw new IllegalArgumentException("Unknown event: " + eventType);
        };
    }

    public boolean canTransitionTo(RefundState next) {
        return switch (this) {
            case SUBMITTED -> next == APPROVED;
            case APPROVED -> next == COMPLETED;
            case COMPLETED -> false;
        };
    }
}
```

A new refund starts at SUBMITTED. Existing refunds advance through valid transitions. Update `updatedAt` on a successful status change. Duplicate IDs return before transition checks. Invalid transitions throw an exception and roll back both database writes. The design makes out-of-order business events explicit.

</details>

<details>
<summary><strong>D09-Q15. What does @Enumerated(EnumType.STRING) do? What happens without it?</strong></summary>

For our ordinary enum, `@Enumerated(EnumType.STRING)` stores names such as `APPROVED`. `@Enumerated(EnumType.ORDINAL)`, bare `@Enumerated` and omission of the annotation normally use numeric positions (0, 1, 2) absent a converter or an explicit enum-value mapping. Numeric positions are vulnerable to reordering constants. String mapping is readable and reordering-safe, although renaming a constant requires data migration. An `AttributeConverter` can supply custom stable database codes.

</details>

<details>
<summary><strong>D09-Q16. How can I query the H2 database and diagnose console problems?</strong></summary>

Spring Boot 4.x requires the `org.springframework.boot:spring-boot-h2console` module and `spring.h2.console.enabled=true` for this console configuration. The development console is at `http://localhost:8080/h2-console`; use the exact datasource URL, `sa` and the configured password.

If the console is unavailable, H2 also includes a CLI SQL Shell. Stop the app first if using the embedded file database so the shell can open it, then run the shell with the installed H2 JAR and connect using `jdbc:h2:file:./data/refunddb;IFEXISTS=TRUE`. Use the H2 version resolved by Maven.

```sql
SELECT * FROM refund_status WHERE request_id = 'req-107';
SELECT * FROM processed_event;
SELECT COUNT(*) FROM processed_event WHERE event_id = 'evt-day9-001';
```

**Observed Day 9 result.** Submit, approve, then replay the original submit. Kafka received three records, the database had two unique processed-event IDs, and the refund stayed APPROVED. This demonstrated at-least-once delivery with an idempotent consumer.

</details>

<details>
<summary><strong>D09-Q17. What are group coordinator, member ID, generationId and partition assignment in startup logs?</strong></summary>

The Kafka client starts, subscribes to the topic, discovers the broker coordinating its group, joins/synchronizes membership, receives partition assignments and restores committed offsets. The group coordinator manages group state, and the member ID identifies the consumer. In the classic protocol, `generationId` identifies a version of group membership; completed rebalances normally advance it. Ordinary dynamic-member restarts can change it even with a single consumer. Static membership may avoid some rebalances. Offsets remain stored independently from generation versions, and stale members can have offset commits rejected.

</details>

[Spring transactional annotations](https://docs.spring.io/spring-framework/reference/data-access/transaction/declarative/annotations.html) · [Hibernate ORM guide](https://docs.hibernate.org/orm/current/userguide/html_single/) · [Spring Boot SQL and H2](https://docs.spring.io/spring-boot/reference/data/sql.html)

## Day 10 — Retries, DLT and serialization failures

<details>
<summary><strong>D10-Q01. Why can the producer return HTTP 200 even when the consumer later fails?</strong></summary>

`RequestUnsupported` serialized and was accepted by Kafka. The producer reports successful publication. The consumer then fails because its business-state mapping rejects the unsupported value. The transactional database marker and status update roll back; a different stage is responsible for error recovery.

</details>

<details>
<summary><strong>D10-Q02. How do I interpret the default retry log?</strong></summary>

We saw `FixedBackOffExecution[interval=0, currentAttempts=10, maxAttempts=9] exhausted for customer-requests-2@14`. It indicates zero delay, nine retries after the initial delivery, and an exhausted failure at partition 2, offset 14. The default `DefaultErrorHandler` normally logs the terminal record for this ordinary retryable listener exception and allows the container to move on. Some fatal exceptions bypass retries.

</details>

<details>
<summary><strong>D10-Q03. How do I configure two retries with a one-second delay?</strong></summary>

```java
@Configuration
public class KafkaConsumerConfig {
    @Bean
    public DefaultErrorHandler errorHandler() {
        return new DefaultErrorHandler(new FixedBackOff(1000L, 2L));
    }
}
```

Imports: `org.springframework.kafka.listener.DefaultErrorHandler` and `org.springframework.util.backoff.FixedBackOff`. This produces three total delivery attempts for a retryable exception. Spring Boot associates a `CommonErrorHandler` bean with its auto-configured listener container factory. A listener that catches and suppresses an exception may prevent error handling from running.

</details>

<details>
<summary><strong>D10-Q04. Why do retries need a limit? What happens to later records?</strong></summary>

Blocking retries preserve the ordering of attempted records but delay later records from the failed partition and can also delay other partitions assigned to the same consumer thread. Transient failures can succeed within a bounded retry period; permanent failures need recovery or operational intervention. Log-only recovery can advance the original consumer progress once the failure is handled, but leaves no durable failed-event copy.

</details>

<details>
<summary><strong>D10-Q05. What is a dead-letter topic and what does it retain?</strong></summary>

A DLT is a normal Kafka topic used to store failed records for investigation and controlled replay. Spring Kafka's `DeadLetterPublishingRecoverer` republishes the original key and payload and appends diagnostic headers, including original topic, partition, offset, group and exception details. The DLT record has its own offset within the destination partition.

Our DLT is `customer-requests-dlt`, with three partitions and replication factor one. We observed `evt-day10-003` on DLT partition 2, offset 0.

</details>

<details>
<summary><strong>D10-Q06. How is the DLT created at startup? Does TopicBuilder.name("${app.kafka.topic}") resolve a property?</strong></summary>

```java
@Bean
public NewTopic deadLetterTopic(@Value("${app.kafka.topic}") String topic) {
    return TopicBuilder.name(topic + "-dlt")
            .partitions(3).replicas(1).build();
}
```

`NewTopic` describes the destination. Spring Boot's `KafkaAdmin` discovers the bean and uses AdminClient to provision it on startup. A plain Java string placeholder is literal; `@Value` resolves it. If the DLT already exists, KafkaAdmin can check its partition count and increase it when required. Omitting the bean relies on an externally provisioned DLT or broker auto-creation with broker defaults; absent both, DLT publication can fail.

</details>

<details>
<summary><strong>D10-Q07. How does the recoverer select a DLT? Do we need one DLT per source topic?</strong></summary>

Spring Kafka 4.2 uses `<original-topic>-dlt` and the same partition by default. A custom destination resolver can implement other routing.

```java
(record, exception) -> new TopicPartition(record.topic() + "-dlt", record.partition())
```

The recoverer identifies a destination using the Kafka topic name and partition. `NewTopic` beans provision the destinations; the recoverer does not select beans by name. One error handler can cover several source topics. Each destination can be provisioned with separate `NewTopic` beans, or grouped through `KafkaAdmin.NewTopics`. Shared DLTs are possible using custom routing; separate DLTs simplify monitoring and replay. Same-partition routing requires enough destination partitions.

</details>

<details>
<summary><strong>D10-Q08. How do DefaultErrorHandler, DeadLetterPublishingRecoverer and KafkaTemplate work together?</strong></summary>

```java
@Bean
public DefaultErrorHandler errorHandler(KafkaTemplate<String, Object> template) {
    DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(template);
    recoverer.setFailIfSendResultIsError(true);
    return new DefaultErrorHandler(recoverer, new FixedBackOff(1000L, 2L));
}
```

The error handler controls retries and delegates terminal record recovery. The recoverer uses the template to publish the failed record to Kafka and confirms the send. Keeping the send-failure check ensures a failed DLT publication is reported as a recovery failure, leaving the original record eligible for redelivery. Once recovery succeeds under our normal acknowledgement configuration, the original group can commit past the recovered record and continue. DLT offsets are independent from source offsets.

</details>

<details>
<summary><strong>D10-Q09. How did we simulate a temporary database failure? Why is AtomicBoolean final?</strong></summary>

```java
private final AtomicBoolean seenEvent = new AtomicBoolean(false);

if ("evt-day10-transient".equals(event.eventId())
        && seenEvent.compareAndSet(false, true)) {
    throw new IllegalStateException("Simulated temporary failure");
}
```

Place the deliberate exception after the event marker is flushed and before the status update. `compareAndSet` atomically changes the Boolean once. `final` fixes the reference; the internal atomic value remains mutable.

**Observed result.** The first delivery rolled back, the second attempt succeeded, one processed-event database row remained and no new DLT record was created for this transient event.

</details>

<details>
<summary><strong>D10-Q10. What is a poison message and why did RecordDeserializationException repeat?</strong></summary>

A poison message is a record that repeatedly fails processing, for example malformed JSON, incompatible input or permanently invalid business data. Kafka accepts serialized bytes and does not enforce our JSON schema by itself. For malformed JSON, deserialization fails within `poll()` before the listener is called. The ordinary error handler cannot recover a usable record from this raw poll exception alone, so the consumer can repeatedly encounter the same offset.

</details>

<details>
<summary><strong>D10-Q11. Where do we add ErrorHandlingDeserializer and what does it do?</strong></summary>

```properties
spring.kafka.consumer.value-deserializer=org.springframework.kafka.support.serializer.ErrorHandlingDeserializer
spring.kafka.consumer.properties[spring.deserializer.value.delegate.class]=org.springframework.kafka.support.serializer.JacksonJsonDeserializer
```

Retain the existing JSON default-type and type-header configuration. The outer deserializer invokes its delegate during the poll, captures deserialization failure and the original bytes in exception information, and enables the Spring container/error handler to recover the record. Deserialization exceptions are normally classified as non-retryable. `DeadLetterPublishingRecoverer` can publish the original failed bytes without calling our normal business listener.

</details>

<details>
<summary><strong>D10-Q12. Why was the malformed payload displayed as Base64 in the DLT?</strong></summary>

Our producer previously used `JacksonJsonSerializer` for every value. Upon deserialization failure, the recoverer obtains a raw `byte[]`. Jackson serializes a Java byte array as a Base64-encoded JSON string. The raw malformed message is thereby wrapped in an unintended encoding.

**Solution.** Choose `JacksonJsonSerializer` for a normal `RefundEvent` and `ByteArraySerializer` for a raw `byte[]`, preserving its bytes as received.

</details>

<details>
<summary><strong>D10-Q13. What are KafkaTemplate, ProducerFactory and KafkaProducer?</strong></summary>

```text
Application producer or DLT recoverer → KafkaTemplate → ProducerFactory
                                                       ↓
                                                KafkaProducer
                                                       ↓
                                    Serializer → batching → Kafka broker
```

`KafkaTemplate` is Spring Kafka's high-level publishing abstraction. `DefaultKafkaProducerFactory` creates and manages underlying producer instances, typically reusing a shared producer for non-transactional publishing. The Kafka producer handles records, metadata, batching, acknowledgements and the network. The serializer turns key/value objects into bytes. Both our REST producer and DLT recoverer reuse the configured producer infrastructure.

</details>

<details>
<summary><strong>D10-Q14. How do I configure KafkaProducerConfig for both JSON events and raw bytes?</strong></summary>

```java
import java.util.Map;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.springframework.boot.kafka.autoconfigure.KafkaConfigBuilder;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;

@Configuration
public class KafkaProducerConfig {
    @Bean
    public ProducerFactory<?, ?> producerFactory(KafkaProperties properties) {
        Map<String, Object> config = KafkaConfigBuilder.of(properties).producer().build();

        DelegatingByTypeSerializer serializer = new DelegatingByTypeSerializer(Map.of(
            RefundEvent.class, new JacksonJsonSerializer<>(),
            byte[].class, new ByteArraySerializer()
        ));

        return new DefaultKafkaProducerFactory<String, Object>(config, null, serializer);
    }
}
```

`KafkaConfigBuilder` reuses the configured broker and producer settings. The `null` key serializer constructor argument tells the factory to obtain the key serializer from configuration. The value serializer is supplied programmatically, so the old fixed value-serializer property can be removed. The delegated serializer supports the registered Java types. The producer and recoverer now use `KafkaTemplate<String, Object>`, and the producer result is `CompletableFuture<SendResult<String, Object>>`.

</details>

<details>
<summary><strong>D10-Q15. Why return ProducerFactory<?, ?> instead of ProducerFactory<String, Object>?</strong></summary>

Java generics are invariant. `ProducerFactory<String, Object>` and `ProducerFactory<Object, Object>` are distinct types. Spring uses generic type information during injection. Spring Kafka recommends wildcard types on the custom factory bean return signature to integrate with Boot's remaining auto-configuration. The constructed factory can still be `DefaultKafkaProducerFactory<String, Object>`.

If we explicitly configure the matching template as well, we can use concrete types for both beans. The wider `Object` value type enables refund events and raw bytes; the actual serializer mapping determines which types are supported.

</details>

<details>
<summary><strong>D10-Q16. How does Spring Boot's KafkaTemplate know to use our custom ProducerFactory?</strong></summary>

Spring registers the `@Bean` from `KafkaProducerConfig` in the application context. Boot's default factory auto-configuration backs off when a suitable custom factory exists. Boot still creates a default `KafkaTemplate` when one is absent, and dependency injection supplies our factory. The template itself does not scan configurations or manually choose a factory.

```text
Custom ProducerFactory bean registered → default factory backs off
                                      → Boot creates KafkaTemplate with custom factory
```

</details>

<details>
<summary><strong>D10-Q17. What if multiple ProducerFactory beans exist? What do @Primary and @Qualifier do?</strong></summary>

If several beans qualify for an unqualified dependency, Spring may report `NoUniqueBeanDefinitionException`. `@Primary` marks the preferred candidate. `@Qualifier` selects a particular bean explicitly. For multiple independent producer configurations, define appropriately typed templates and inject the intended template with a qualifier.

Our single factory with `DelegatingByTypeSerializer` supports both values required by the lab. Multiple templates become useful when independent producers require different clusters, configuration or serialization behaviour.

</details>

<details>
<summary><strong>D10-Q18. What should I verify next in the malformed-payload test?</strong></summary>

Restart with the custom factory, publish a fresh malformed record directly through the CLI, and consume the DLT. Confirm the original bytes appear without Base64 JSON wrapping, the recoverer includes original source metadata, and a subsequent valid event is processed normally. The earlier malformed record reached the DLT in Base64 form; the final raw-byte configuration still needs this verification.

</details>

[Spring Kafka error handling](https://docs.spring.io/spring-kafka/reference/kafka/annotation-error-handling.html) · [Spring Kafka serializers](https://docs.spring.io/spring-kafka/reference/kafka/serdes.html) · [KafkaConfigBuilder API](https://docs.spring.io/spring-boot/api/java/org/springframework/boot/kafka/autoconfigure/KafkaConfigBuilder.html)

## Topics to add next

- [ ] Day 10 remaining verification — raw-byte DLT recovery, retry classification and blocking versus non-blocking retries.
- [ ] Day 11 — integration testing, duplicate delivery, crash recovery and DLT test coverage.
- [ ] Day 12 — schema evolution, Schema Registry, throughput, monitoring and troubleshooting.
- [ ] Day 13 — Kafka transactions, exactly-once boundaries, transactional outbox and CDC; senior interview scenarios.
- [ ] Day 14 — complete lab README, final mock interview and revisiting difficult questions.

These are planned revision sections. Add Q&A entries as the concepts are covered and experiments are verified.

## Template for future questions

Copy this structure under the appropriate day. Keep question IDs stable, continue numbering within the day, and update the contents when adding a new day.

```markdown
<details>
<summary><strong>D11-Q01. What was my doubt or interview question?</strong></summary>

**Recall.** A one-sentence answer you can say aloud.

**Explanation.** How it works and why it matters in our refund application.

**Example.** A code snippet, configuration, observed output or failure scenario, if relevant.

**Common mistake.** A specific misunderstanding and its correction, if applicable.

</details>
```
