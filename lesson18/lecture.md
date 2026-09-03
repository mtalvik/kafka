# Lesson 18 — Choreography

This lesson covers the choreography pattern: coordinating a distributed
business process without a central coordinator. Services publish facts
about themselves; other services decide independently which facts to react
to. Nobody owns the process.

The pattern is usually taught as the counterpart to orchestration, and the
comparison is worth making, but the interesting content is not the
comparison. It is what choreography costs operationally, and which of those
costs Kafka can absorb and which it cannot.

The prerequisite is lesson 17 (event-driven architecture). The Spring
project from that lesson — six services, a saga, DLT handling — is extended
here rather than replaced.

## The problem being solved

A monolith has one database and one ACID transaction. Rollback is free.

Microservices have one database per service and no shared transaction. A
business process — place an order, take payment, reserve stock, create a
shipment — crosses service, database and network boundaries. Two-phase
commit could span them, and is rejected in practice: it holds locks across
network calls and couples the availability of every participant to every
other.

What remains is a coordination problem. Two patterns answer it.

**Orchestration.** A coordinator holds the process definition and the
process state. It sends commands, waits for replies, enforces timeouts,
triggers compensation. The logic reads as code in one place.

**Choreography.** No coordinator. Each service publishes events about what
happened to it; each service subscribes to the events it cares about. The
process is not written down anywhere.

The difference is not technological. Both are implementable on the same
Kafka cluster — an orchestrator is just a service that reads a reply topic
and writes to command topics. The difference is **where knowledge of the
process lives**, and that is an architectural decision with organisational
consequences.

## Commands and events

The distinction is the foundation of everything that follows, and it is
routinely violated in naming.

| | Command | Event |
|---|---|---|
| Grammatical mood | imperative: `ReserveStock` | past fact: `OrderPlaced` |
| Recipient | one, known | unknown, any number |
| Can be rejected | yes | no — it already happened |
| Dependency direction | sender → recipient | recipient → sender |

The last row is the entire point of the pattern. In a command model the
sender must know the recipient; adding a consumer means changing the
producer. In an event model the consumer knows the producer; adding a
consumer changes nothing. This is **inversion of the coupling direction**,
and it is what buys team autonomy.

Two naming failures give away a command wearing an event costume:

- `SendToInventory` — imperative mood, single named recipient. This is a
  command. Publishing it to a topic does not make it an event; it makes it
  a command with extra latency and no error channel.
- `OrderUpdated` — not a domain fact. It leaks the data model outward and
  forces every consumer to diff state to work out what actually happened.
  The fact was `OrderAddressChanged` or `OrderCancelled`; say so.

The naming rule: past tense, domain vocabulary, no technical detail, no
recipient in the name.

> **Note on attribution.** The three-type taxonomy used later in this
> lesson (event notification, event-carried state transfer, event sourcing)
> is Martin Fowler's, from *What do you mean by "Event-Driven"?* (2017).
> Fowler lists four patterns; the fourth, CQRS, is covered separately in
> lesson 19. Event sourcing is **not** a prerequisite for choreography —
> "we publish events" and "our source of truth is an event log" are
> different claims, and conflating them is the most common misreading of
> the article.

## What choreography actually costs

Three properties are lost, and all three have to be rebuilt by hand.

**The process stops being an artifact.** There is no file that describes
the scenario. It exists only as the sum of subscriptions across four
repositories. A hand-drawn diagram diverges from reality within a couple of
sprints. The requirement that follows: the subscription graph must be
*generated* from code — from `@KafkaListener` annotations, from topology
descriptions, from a service registry — not drawn.

**There is no process status.** "Where is order 4271?" has no owner.
Nobody waits for a reply, so nobody notices a reply that never comes. An
order can sit in state `paid` forever without triggering a single alert.

**There is no timeout.** In orchestration the timeout is structural: the
coordinator is waiting, so the coordinator can time out. In choreography
nothing is waiting, so a timeout has to be built as a separate component.
In practice this is the most common reason teams migrate back to an
orchestrator two years in.

What is gained is real and worth the cost in the right context: team
autonomy, cheap addition of observers, and replay.

## Kafka mechanics

This is where the architecture stops being abstract.

### Partition key is the process identifier

The key determines the partition, the partition determines ordering. For an
order process the natural key is `orderId`: every event for one order lands
in one partition and is processed in order, while different orders proceed
in parallel. Scalability is not sacrificed.

A `null` key means lost ordering and races. Note that a null key does not
produce per-record round-robin — since KIP-480 (default in 2.4+) the
producer uses the sticky partitioner, filling a batch for one partition
before switching. The distribution is uniform over batches, not records.

Partition count is the ceiling on consumer parallelism, and changing it is
painful in a way worth stating explicitly: **adding partitions rehashes the
key space**, so events for an in-flight order can be split across the old
and the new partition and lose their ordering guarantee mid-process. Size
the topic for the process, not for today's throughput.

Producer-side ordering also depends on idempotence. With
`enable.idempotence=false` and `retries > 0`, a retried batch can be
appended after a later batch. Kafka 3.0+ defaults `enable.idempotence=true`
and `acks=all`, which makes this safe up to
`max.in.flight.requests.per.connection=5`. Do not turn it off.

### Topic granularity

Two options, and the trade-off is ordering versus proliferation.

*Topic per event type* (`order.placed`, `order.paid`, `order.cancelled`)
is flexible and ends with hundreds of topics. Worse: ordering is only
guaranteed within a partition, and these are different topics, so nothing
orders `order.paid` against `order.cancelled` for the same order.

*Topic per aggregate* (`orders`, carrying all order events) preserves
ordering for the aggregate. The event type moves into a header and into the
schema. This is the correct default.

The consequence is usually missed: **one topic now carries several event
types, which breaks the default Schema Registry subject naming strategy.**
`TopicNameStrategy` derives the subject from the topic alone and therefore
permits exactly one schema per topic. Multi-type topics require
`TopicRecordNameStrategy` (subject = `topic-RecordName`, so compatibility
is still scoped per topic) or `RecordNameStrategy` (subject = record name,
global). Configure it on producer and consumer:

```properties
value.subject.name.strategy=io.confluent.kafka.serializers.subject.TopicRecordNameStrategy
```

The alternative is a single envelope schema per topic with a union payload
field. Either works; silently leaving the default does not.

### Consumer groups are what make subscription cheap

One group is one logical subscriber; partitions are divided among its
instances. Different groups receive every event independently. A new
subscriber is a new group — the producer is untouched. The entire "coupling
inversion" argument rests on this one Kafka property.

Instances beyond the partition count sit idle.

> **Correction — rebalancing is not stop-the-world.** Course material
> commonly states that a rebalance halts processing for the whole group.
> That describes the eager protocol. Cooperative sticky assignment
> (KIP-429, available since 2.4) removes the global revoke, and KIP-848
> moves rebalancing to the broker entirely, incrementally, with no
> group-wide pause; it is GA since 4.0 and enabled per client with
> `group.protocol=consumer`. The default `partition.assignment.strategy` is
> still `[RangeAssignor, CooperativeStickyAssignor]`, so the eager
> behaviour is what you get unless you remove `RangeAssignor` — the claim
> describes the default, not the capability.

### Retention, compaction and replay

A normal topic keeps events for `retention.ms` (7 days by default) and then
deletes them. A subscriber started later does not see that history.

A compacted topic keeps the last value per key. The pattern that follows:
process events go to a normal topic, entity state goes to a compacted one.

Two caveats the slides omit:

**Replaying a compacted topic gives you state, not history.** Intermediate
values for a key are gone. You can rebuild a snapshot; you cannot replay a
process. If replay of the process matters, the topic must not be compacted.

**Tiered storage changes the economics.** With KIP-405 (GA in the 4.x line)
retention is no longer bounded by broker disk — old segments move to object
storage and remain readable by ordinary consumers. "History is gone" became
a budget decision rather than a physical constraint.

Replay is only safe if handlers are idempotent and free of external side
effects. Replaying a topic that triggers emails sends the emails again.

### Delivery guarantees, and where they stop

At-most-once loses data and is almost never acceptable for business
processes. At-least-once is the default and guarantees duplicates.

Exactly-once in Kafka means read-process-write within a Kafka transaction:
consumed offsets and produced records commit atomically. It works **inside
the Kafka boundary only.** It does not extend to your database and it does
not extend to a payment gateway. A charge at an external provider is not
covered by a Kafka transaction, and no configuration makes it so.

The operational conclusion is not optional: **handler idempotence is a
correctness condition, not an optimisation.**

> **Correction — how auto-commit actually loses data.** Course material
> describes `enable.auto.commit=true` as a background timer that advances
> the offset independently of processing. It is not a background thread.
> The commit happens inside `poll()`, and it commits the offsets of the
> *previously returned* batch. In a single-threaded `poll → process → poll`
> loop, the previous batch has already been processed by the time the
> commit fires, so the loss window in the usual diagram does not exist.
> Loss requires handing records to a thread pool, or exiting the loop with
> a batch half-processed. This matters because the incorrect version
> teaches students that `enable.auto.commit=false` is the fix, when the
> real fix is "do not process asynchronously." Spring Kafka defaults to
> `enable.auto.commit=false` with `AckMode.BATCH`, so in the lesson 17
> codebase the exposure is duplicates, not loss.

## The two holes that must be closed

Every choreographed system has the same two gaps. Neither is optional.

### Hole 1 — dual write, on the producer side

A service must atomically change its own database and publish an event.
These are two different systems with no shared transaction.

Crash after the database commit and before the send: the state changed and
nobody was told. The process hangs silently. The production symptom is
"the money was taken but the order did not move."

Crash after the send and before the commit: the event exists and the state
does not. Downstream services act on a fact that never became true.

Publishing directly from business code always contains this hole.

**Transactional outbox** closes it. The event is written to an `outbox`
table in the same local transaction as the state change. A separate process
reads the table and publishes to Kafka.

Two implementations:

*Polling publisher.* A loop selects unpublished rows, sends them, marks
them sent. To run more than one instance safely the select needs
`FOR UPDATE SKIP LOCKED`, otherwise instances contend on the same rows or
block each other. Nobody thinks about outbox table cleanup until it is the
largest table in the schema — plan the retention job with the feature.

*CDC over the database log.* Debezium reads the WAL and publishes. The
Outbox Event Router SMT is the canonical form: it unwraps the outbox row,
routes to a topic derived from the `aggregatetype` column, and maps
`aggregateid` to the record key so partitioning by aggregate comes for
free. This is the same mechanism used in lesson 22 and in the diploma
pipeline; the difference is only which table is being watched.

Outbox gives at-least-once on the producer side. Duplicates remain. That is
the next hole.

### Hole 2 — duplicates, on the consumer side

The handler must produce the same result when the same event arrives twice.

Two mechanisms, and they are **not alternatives** — they answer different
questions.

*Deduplication by `eventId`* catches redelivery: the same event, sent
twice, by the broker or by the outbox publisher. Store processed ids in a
table; check before acting.

*Business invariant check* catches semantic duplication: "a payment for
this order already exists." A user double-clicking produces two events with
**different** `eventId`s and identical business meaning. `eventId`
deduplication does nothing here.

Production systems need both. Two implementation constraints:

- The dedup table must live in the same database as the state, so that
  "change state" and "record that this event was handled" are one local
  transaction. Split across two databases, the gap reopens.
- The dedup table needs a TTL or a partition-drop strategy from day one.

Commit the offset only after the transaction succeeds. That yields
at-least-once, which combined with idempotence is sufficient.

### Effectively-once into your own database

There is a third option the slides never reach. Instead of relying on
`__consumer_offsets`, store the offset **inside the same database
transaction as the state change**, and on partition assignment seek to the
stored offset:

```java
consumer.subscribe(List.of("orders"), new ConsumerRebalanceListener() {
    @Override
    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
        for (TopicPartition tp : partitions) {
            Long offset = repository.loadOffset(tp);   // same DB as state
            if (offset != null) consumer.seek(tp, offset);
            else consumer.seekToBeginning(List.of(tp));
        }
    }

    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> partitions) { }
});
```

State and read position now advance atomically. This is effectively-once
into the database — the strongest guarantee available, and it does not need
Kafka transactions at all. The cost is that `kafka-consumer-groups.sh` no
longer reports meaningful lag, since the group's committed offsets are not
the truth. Emit lag as an application metric instead.

## Choreographed saga

A saga is a sequence of local transactions. Each step publishes a success
or failure event, and the next step reacts to it. Rollback is performed by
**compensating operations**, not by `rollback`.

A compensation is a new business operation with its own visible effect. A
refund appears on the customer's statement; a transaction rollback does
not. They are not the same thing and should not be described in the same
language.

Some steps cannot be compensated: an email was sent, goods physically
shipped. The design rule that follows is stated on the slides without being
named — it is the **pivot transaction** rule from Richardson's
compensatable / pivot / retriable classification. Steps before the pivot
must be compensatable; steps after it must be retriable until they succeed;
the pivot is the point of no return. Order the chain accordingly and put
non-compensatable steps last. (Original source: Garcia-Molina & Salem,
*Sagas*, SIGMOD 1987.)

Compensations fail too. They need retries, alerts and tests. The
compensation branch is the least-tested code in any saga and the most
likely to be needed at 3 a.m.

Compensation order should be the reverse of step order, and **in
choreography nothing guarantees it.** There is no coordinator to sequence
the unwind.

## The contradiction nobody resolves

This is the most important section of the lesson.

Earlier we established: key = `orderId` gives per-order ordering.

Standard error handling says: on failure, move the record to a retry topic
with increasing backoff, and to a DLQ if it is unfixable. The reasoning is
sound — infinite retry in the main topic blocks the partition, and one bad
record stops the order flow for every order sharing that partition.

**But retry topics destroy the per-key ordering that the key was chosen
for.** Order 4271's `PaymentCompleted` goes to `retry-5s`; meanwhile
`OrderCancelled` for 4271 flows through the main topic and is handled
first. The service now compensates a step that has not happened yet.

Neither Spring's `DefaultErrorHandler` with a `BackOff`, nor
`@RetryableTopic`, warns about this. Four honest options:

**Block the partition.** Retry in place. Ordering preserved, throughput
dies for every key in the partition. Correct when correctness dominates —
payments, ledgers.

**Retry topics.** Throughput preserved, ordering gone. Acceptable only if
handlers for that aggregate are commutative — if the outcome does not
depend on arrival order.

**Pause the key.** Track failing keys, `consumer.pause()` the partition or
buffer subsequent records for that key only. Ordering preserved per key,
everything else flows. Correct, and there is no library that does it for
you.

**Share groups (KIP-932).** Kafka's own answer, and new. A share group
acknowledges, releases or rejects individual records rather than committing
a partition offset, so a poison record does not head-of-line block anything
— it is redelivered or rejected on its own. Early access in 4.0, GA in the
4.1 line, available on the 4.3 broker used in this course. It removes the
partition-blocking dilemma and, with it, the per-key ordering guarantee:
share groups are queues, not ordered logs. Right tool for notifications and
fan-out work, wrong tool for a state machine keyed by `orderId`.

The honest teaching point: there is no configuration that gives ordering
and non-blocking error handling at the same time. Pick per topic, and write
down which one you picked.

One more, since it applies to the diploma pipeline: Kafka Streams has a
built-in DLQ since 4.0 (`errors.dead.letter.queue.topic.name`, KIP-1034),
covering deserialisation, processing and production exceptions. A DLQ with
no alert and no owner is silent data loss; DLQ review is a scheduled
process, not an incident response.

## Getting visibility back

Not by abandoning the pattern.

**Process projection.** A separate consumer group reads every process event
and maintains a table: `orderId → current step → timestamp`. It is not an
orchestrator — it issues no commands and nothing waits for it. It answers
"order 4271 has been waiting for stock reservation since 14:02", and the
same table feeds the stuck-process detector. It is built retroactively from
topics that already exist; no existing service changes.

**Timeout watcher.** Either a scanner over the projection looking for
instances older than SLA, or a timer service publishing expiry events. In
Kafka Streams this is a wall-clock `Punctuator` over the projection state
store — the same mechanism as lesson 16, exercise 3.

**Correlation and causation.** `correlationId` groups every event of one
process and is set at the system edge, never lost. `causationId` points at
the event that produced this one. The slides mention only the first. The
second is what lets you reconstruct the actual chain rather than an
unordered bag of events with a shared id — and it is what turns cycle
detection into something better than counting hops.

**Tracing does not cross the broker for free.** W3C `traceparent` must be
injected into record headers by the producer and extracted by the consumer.
spring-kafka with Micrometer Observation does it; a raw `KafkaProducer`
does not.

> **Consumer lag is the wrong headline metric.** Course material calls it
> the main operational metric of choreography. Lag measures whether
> messages are being read, not whether processes are completing. Every
> event consumed, lag zero, and order 4271 stuck at `paid` forever — that
> is the characteristic choreography failure and lag reports it as healthy.
> The metric that matters is **age of the oldest incomplete process**,
> which comes from the projection. Lag, DLQ depth and incomplete-process
> age together; lag alone is misleading.

## Cycles and hidden coupling

Subscriptions form a graph that nobody designed as a whole. `A` triggers
`B`; `B` publishes an event that triggers `A`. `Order → OrderUpdated →
Pricing → PriceRecalculated → Order` is the canonical shape, and note that
it starts with the anaemic `OrderUpdated` event named earlier as an
anti-pattern — vague events are what make cycles easy to build.

Cycles surface under production load, not in tests. Defences: a hop counter
in the header with a hard ceiling, `causationId` chains to identify the
loop after the fact, and static analysis of the subscription graph in CI.
Periodic review of the event graph is a team practice, not a one-off.

## Schema evolution

An event is a public contract with an unknown number of consumers.

Backward compatibility lets a new consumer read old events; forward
compatibility lets an old consumer survive events with new fields.
Choreography needs both, because producers and consumers are deployed by
different teams on different schedules.

Removing a field is more expensive than adding one — you cannot enumerate
who reads it. A breaking change is a new topic version, not an edit to the
schema in place.

With the topic-per-aggregate decision from earlier, remember the subject
naming strategy. It is the single most common reason schema evolution
"stops working" in a choreographed system.

## Testing

Unit tests of a single service do not verify that the process exists.
Nothing in the codebase asserts that `OrderPlaced` has a consumer at all;
delete the `@KafkaListener` in Payment and every unit test still passes.

Three tests that are mandatory and usually missing:

1. **Contract test** fixing the shape of the event between teams.
2. **Double delivery** — feed the same event twice, assert state is
   identical. This is the idempotence claim, and it is the cheapest test in
   the list.
3. **Compensation branch** — force a mid-saga failure and assert the
   unwind. Almost never covered.

Integration tests with Testcontainers cover the end-to-end path.

Anti-patterns to name explicitly: a command disguised as an event
(`SendToInventory`); synchronous waiting for a reply over an asynchronous
bus; and choreography stretched over twelve steps with branching and
timeouts — at that size the process needs an owner.

## Choosing

Orchestration when: an explicit process status and a completion SLA are
required; the business logic changes often; audit and dispute resolution
matter; there is branching and conditional logic.

Choreography when: many independent owning teams; many observers of the
same fact; the process is short and linear.

The "3–5 steps means choreography" figure that appears on the slides is a
rule of thumb, not a criterion. Treat it as one.

**Hybrid is the mature answer, not a compromise.** Orchestration inside a
domain, where control, status and SLA are needed. Choreography between
domains, where team autonomy is needed. A domain publishes facts outward
and accepts commands inward. One domain's orchestrator is an ordinary
subscriber to another's events.

## Summary

Choreography moves knowledge of the process from a centre into
subscriptions. It buys team autonomy and pays in process observability.

The engineering effort does not go into the happy path. It goes into
failure: outbox on the producer, idempotence on the consumer, retry and DLQ
with an owner, timeout detection, and a process projection. That set is the
minimum, not the advanced material.

What Kafka contributes: the key is the process identifier and the partition
is the unit of ordering; the consumer group is what makes a new subscriber
free; at-least-once is the default and exactly-once does not leave the
Kafka boundary; offset and commit point decide whether you get loss or
duplicates; retention and compaction decide whether replay is available;
Schema Registry protects the contract and the DLQ protects the flow.

What Kafka does not contribute: process state, timeouts, and the guarantee
that anyone is listening.

## References

- Fowler, M. *What do you mean by "Event-Driven"?* (2017) —
  martinfowler.com/articles/201701-event-driven.html
- Richardson, C. *Saga pattern* — microservices.io/patterns/data/saga.html
  (compensatable / pivot / retriable)
- Garcia-Molina, H., Salem, K. *Sagas.* SIGMOD 1987 — the original paper
- Debezium documentation — Outbox Event Router SMT
- KIP-429 (cooperative rebalancing), KIP-848 (new group protocol),
  KIP-932 (share groups), KIP-1034 (Streams DLQ), KIP-405 (tiered storage)
- Newman, S. *Building Microservices*, 2nd ed. O'Reilly, 2021
- Shapira, G. et al. *Kafka: The Definitive Guide*, 2nd ed. O'Reilly, 2021

