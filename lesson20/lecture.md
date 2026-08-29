# Lesson 20 — Designing resilient event-driven systems at scale

Lessons 17–19 built the vocabulary: events instead of calls (17),
choreography instead of a central coordinator (18), separate write and
read models (19). Each of those was argued on design grounds — coupling,
autonomy, model complexity.

This lesson argues on operational grounds. The question is no longer
"is this a good decomposition" but "what does this system do at 21:40 on
the busiest evening of the year, when one service is slow, one consumer
is stuck, and nobody has noticed yet".

Resilience decomposes into four properties, and each has a section
below: data survives failure, the system keeps working under load, it
recovers without a human, and you can see what it is doing.

## The incident this lesson explains

A payment pipeline. Normal traffic is 6 000 events/s; during a sale it
peaks at 40 000 events/s. On the night of the sale:

- payment `PAY-88129` is charged twice — the customer sees two receipts
- processing falls 4 million messages behind; notifications arrive
  40 minutes late
- every service dashboard is green — each one is individually alive
- the outage is reported by customers, not by monitoring

Four symptoms, four separate causes, all of them ordinary. By the end of
the lesson each one has a name, a mechanism and a fix.

A note on the arithmetic, because it matters for how the numbers are
read: 6 000 events/s is about **518 million events per day**, not the
1.2 billion the source slides claim. At that rate a failure mode with
probability 0.001 % occurs roughly **5 200 times a day**, and the p99
tail covers **5.2 million events a day**. The conclusion the slides draw
is unchanged and is the important part — at this volume, "rare" is a
synonym for "several thousand times a day, every day" — but the
multiplication should survive a student checking it.

## Part 1 — What breaks in a synchronous chain

### Availability multiplies

Checkout calls Payment, Payment calls Antifraud and Ledger, Ledger calls
the ledger database. Five participants, each with 99.9 % availability.
The request path is available only when all five are:

```
0.999^5 = 0.99501  ->  0.499 % of requests fail
```

At 518 million events/day that is roughly **2.6 million failed
processings per day**, produced by five services that each hit their SLO
exactly. Nobody is at fault, and the system still fails.

Two caveats worth stating out loud, because the product formula is often
taught as if it were a law of nature:

- it assumes **independent** failures. Shared infrastructure — one
  database, one availability zone, one config service — makes failures
  correlated, and correlated failure is worse than the product, not
  better.
- it describes the availability of the **synchronous request path**, not
  of the business outcome. Making the path asynchronous does not make
  Antifraud more available; it changes what happens while Antifraud is
  down, from "the customer gets an error" to "the decision is delayed".

### Latency stacks, and the tail dominates

Response times add along the chain, but tails add faster than averages.
If each hop has p50 = 10 ms and p99 = 200 ms, the chain's p50 is close
to 50 ms while its p99 is worse than the worst single hop — a request is
slow if *any* hop is slow, and with five hops the chance of hitting at
least one tail is roughly five times higher.

This produces the failure mode that no dashboard shows: a service that
never returns an error, only returns slowly, and stops the caller
anyway. Availability metrics stay green; the chain is down.

### Retry amplifies exactly when it must not

The caller times out and retries. The callee was not dead — it was
saturated. The retry adds load to a service that is already failing to
keep up, and each upstream layer multiplies the traffic of the layer
below. This is the retry storm, and it is the mechanism by which one
slow dependency takes down a whole platform.

## Part 2 — Choosing a transport

There is no best transport; there is a position in a trade-off. Latency,
throughput and durability cannot all be maximised at once.

| Property | REST / gRPC | Queue (AMQP) | Kafka |
|---|---|---|---|
| p99 latency | single-digit ms | tens of ms | tens of ms (config-dependent) |
| Throughput | bounded by connection and thread pools | moderate | hundreds of thousands of events/s |
| Behaviour at peak | rejection, timeout | in-memory queue growth | consumer lag on disk |
| Ordering | none | per queue | per partition |
| Replay | no | no | yes, within retention |
| New consumer | requires producer change | requires binding | zero producer change |
| Coupling | temporal — all parties must be live | temporal decoupling | temporal decoupling |

Two clarifications the source deck gets loose:

**Fan-out is not the differentiator.** AMQP has fan-out exchanges and
they are cheap. What Kafka adds is the *retained log with independent
per-consumer offsets*: a seventh consumer can start today and read the
last seven days of history at its own pace, and a bug fixed on Tuesday
can be repaired by replaying from Monday's offset. That is a different
capability, not a faster version of the same one.

**"Tens of milliseconds" is a choice, not a property.** A producer
configured with `linger.ms=10` has bought 10 ms of latency in exchange
for batching. Set `linger.ms=0` and Kafka's p99 is single-digit
milliseconds on a healthy cluster. The number on the slide is the
consequence of the configuration on the same slide.

What the log buys, stated precisely:

- **Buffering.** A 40 000 events/s peak becomes lag rather than
  rejection. The producer stays fast; the consumer falls behind and
  catches up.
- **Temporal decoupling.** The producer is unaffected by a dead
  consumer.
- **Replay.** An incident is repaired by reprocessing from an offset,
  not by restoring a backup.
- **Independent subscribers.** Adding a consumer is a consumer-side
  decision.

What it costs: end-to-end latency is no longer instantaneous, and
consistency is no longer immediate. Every remaining section is about
paying that price deliberately.

## Part 3 — The event contract

Every field below exists because something breaks without it.

| Field | Where | Why |
|---|---|---|
| `eventId` | value | deduplication key at the consumer |
| partition key | record key | ordering unit; determines the partition |
| `occurredAt` | value | event time, distinct from processing time |
| schema version | header or registry | consumers upgrade at different times |
| `traceparent` | header | correlation across the broker boundary |

Four rules:

**Name the fact, in the past tense.** `PaymentAuthorized`, not
`AuthorizePayment`. An imperative name means the producer has decided
what the consumer should do, which is RPC with extra latency.

**Event time and processing time are different fields.** Without both,
end-to-end latency cannot be measured at all. Note that they are
produced by different machines: comparing them measures clock skew as
well as latency. Either accept the NTP error or anchor on broker time
(see `message.timestamp.type` in Part 10).

**Telemetry lives in headers.** The value is the business contract. A
consumer that does not care about tracing must not have to parse it, and
a change to the tracing standard must not be a schema change.

**Version from the first event.** Retrofitting a version field onto a
topic with live consumers is an incident. With Schema Registry the
version rides in the payload's magic-byte header and the registry
enforces compatibility (lesson 23); without it, an explicit
`schemaVersion` header is the minimum.

## Part 4 — Durable writes

### `acks=all` does not mean "all replicas"

It means all replicas **currently in sync**. This is the single most
misread setting in Kafka. If the ISR has shrunk to one — two brokers
restarting, one slow disk — then `acks=all` acknowledges after one copy,
and a subsequent leader failure loses acknowledged data. The producer
saw success.

`min.insync.replicas` is what makes the promise real. It is a *topic*
setting, and it defines the minimum ISR size at which writes are still
accepted:

```
RF=3, min.insync.replicas=2

ISR = 3   ->  write accepted, 3 copies
ISR = 2   ->  write accepted, 2 copies      (one broker lost: degraded)
ISR = 1   ->  NOT_ENOUGH_REPLICAS           (two lost: halt, not loss)
```

The third line is the point of the whole configuration. Under failure
the system stops accepting writes rather than accepting writes it cannot
guarantee. `acks=all` without `min.insync.replicas` is a promise with no
mechanism behind it.

### The rest of the producer settings

```properties
# producer
acks=all
enable.idempotence=true                      # default since 3.0
max.in.flight.requests.per.connection=5      # <=5 keeps order with idempotence
linger.ms=10
batch.size=65536
compression.type=zstd
delivery.timeout.ms=120000                   # the real retry budget
```

```properties
# topic / broker
replication.factor=3
min.insync.replicas=2
unclean.leader.election.enable=false
retention.ms=604800000                       # 7 days of replay depth
```

`enable.idempotence=true` has been the default since Kafka 3.0. It
removes duplicates caused by the producer's *own* retries, using a
producer ID and per-partition sequence numbers, and it preserves
ordering across those retries. It does not remove duplicates from any
other source, and Part 6 enumerates the other sources.

`retries` defaults to `Integer.MAX_VALUE`; the setting that actually
bounds retrying is `delivery.timeout.ms`. Tune that one.

`unclean.leader.election.enable=false` forbids promoting an
out-of-sync replica to leader — availability sacrificed for durability,
which is the correct trade for payments. Kafka 4.x adds Eligible Leader
Replicas (KIP-966), which changes how unclean recovery is expressed;
check the current status of that KIP before teaching it as settled.

`retention.ms` is the depth of your replay window, which means it is
also the deadline for incident response: seven days of retention is
seven days to notice a bug and reprocess. It is a durability setting
disguised as a storage setting.

## Part 5 — Durable reads: where the commit goes

The order of two statements in the consumer loop decides which failure
mode you get.

```
commit, then process   ->  crash between them = message lost
process, then commit   ->  crash between them = message reprocessed
```

There is no third option. Choose reprocessing, then make reprocessing
harmless — that is Part 7.

### What auto-commit actually does

`enable.auto.commit=true` is usually described as "commits on a timer".
That is not the mechanism, and the mechanism is what you need in order
to reason about the consequences. The commit happens **inside `poll()`**:
when the next `poll()` is called and `auto.commit.interval.ms` has
elapsed, the client commits the offsets of the records returned by the
*previous* poll — whether or not your code finished processing them.

So auto-commit does not lose records that were never handed to you. It
loses records that were handed to you and not yet processed when the
process died. With `max.poll.records=500`, that is up to 500 payments.

The production shape is manual commit after processing, plus
idempotency at the receiver:

```properties
enable.auto.commit=false
max.poll.records=500
max.poll.interval.ms=300000
isolation.level=read_committed
```

`max.poll.records` and `max.poll.interval.ms` are one setting in two
parts: the batch must finish inside the interval. Exceed it and the
consumer is removed from the group, its partitions are reassigned, and
the commit for the batch it *did* finish fails with
`CommitFailedException` — so the work is redone by someone else. This is
duplicate source number four, and it is triggered by nothing more exotic
than a slow afternoon.

### Kafka 4.x: which group protocol are you describing?

The consumer settings above are protocol-independent. Two very common
ones are not:

```properties
session.timeout.ms=45000
heartbeat.interval.ms=3000
partition.assignment.strategy=...CooperativeStickyAssignor
```

These belong to the **classic** rebalance protocol. Kafka 4.0 ships the
new consumer group protocol (KIP-848) as generally available; a client
that sets `group.protocol=consumer` gets a different model:

- the assignment is computed **on the broker**, by the group
  coordinator. `partition.assignment.strategy` no longer applies;
  `group.remote.assignor` selects the server-side assignor.
- session and heartbeat timing become **broker** configuration
  (`group.consumer.session.timeout.ms`,
  `group.consumer.heartbeat.interval.ms`). The client-side properties
  are ignored.
- reconciliation is incremental by construction. The eager /
  cooperative choice, and the stop-the-world rebalance it was invented
  to avoid, are gone.

`group.instance.id` (static membership) and `max.poll.interval.ms`
survive in both protocols.

Any slide showing `CooperativeStickyAssignor` in 2026 must say which
protocol it assumes. Both answers are defensible; silence is not.

## Part 6 — Three guarantees, four sources of duplicates

| Guarantee | Meaning | Cost |
|---|---|---|
| at-most-once | may lose, never duplicates | data loss |
| at-least-once | never loses, may duplicate | duplicates |
| exactly-once | effect applied once | at-least-once + deduplication |

The third row is the honest definition. Nothing prevents a message from
arriving twice; what is engineered is that the second arrival changes
nothing.

Duplicates originate in four places, all of them normal operation:

1. **Producer retry.** The write succeeded, the acknowledgement was lost
   on the network, the producer retried. Removed by
   `enable.idempotence=true` — but only for retries by that producer
   instance, within its session.
2. **Outbox relay.** The relay published to Kafka and crashed before
   marking the row as sent. On restart it publishes again.
3. **Consumer crash after processing, before commit.** The effect
   happened; the offset did not move.
4. **Rebalance mid-batch.** The partition is reassigned while records
   from it are in flight; the new owner starts from the last committed
   offset.

For a payment pipeline, at-least-once without deduplication is the
double charge from the opening incident. Not a rare bug — the designed
behaviour of an undesigned system.

## Part 7 — Transactional Outbox

A database and a broker cannot be updated in one transaction without a
distributed commit protocol, and nobody wants a distributed commit
protocol. The naive code loses events:

```java
repository.save(payment);          // committed
kafkaTemplate.send(event);         // process dies here -> event never exists
```

The fix is to make the event part of the database transaction:

```
+------------------ one DB transaction ------------------+
|   INSERT INTO payments ...                             |
|   INSERT INTO outbox (event_id, aggregate_id, payload) |
+--------------------------------------------------------+
                         |
           CDC (Debezium) or a polling relay
                         v
                    Kafka topic  ->  consumers
```

Either the business row and the outbox row both exist, or neither does.
Publication is a separate, retryable step.

Two implementation notes the slides skip:

- **CDC preserves per-row order; a parallel polling relay does not.** A
  relay that reads with `SELECT ... FOR UPDATE SKIP LOCKED` across
  several workers will publish two events for the same aggregate out of
  order. Partition the claim by aggregate id, or use CDC.
- **The outbox table grows forever** unless it is pruned or partitioned
  by insertion date.

Debezium's outbox event router SMT implements the read side directly —
relevant material for lesson 21.

The guarantee outbox provides is **at-least-once publication**. It does
not deduplicate. The receiver does.

## Part 8 — The idempotent consumer

Idempotency means processing the same event twice produces the same
state as processing it once. The deduplication key is `eventId` — not
the payload, not a hash, not a timestamp.

The inbox table lives **in the same database as the effect**, so that
recording "handled" and applying the effect commit together:

```sql
CREATE TABLE processed_events (
  event_id      uuid PRIMARY KEY,
  processed_at  timestamptz NOT NULL DEFAULT now()
);
```

The source slide writes the insert and the update as two statements with
a comment saying "if 0 rows, exit" — but that check is not in the SQL,
so as written the balance is debited on every replay. One statement does
it correctly:

```sql
WITH ins AS (
  INSERT INTO processed_events(event_id) VALUES (:eventId)
  ON CONFLICT DO NOTHING
  RETURNING 1
)
UPDATE accounts
   SET balance = balance - :amount
 WHERE id = :accountId
   AND EXISTS (SELECT 1 FROM ins);
```

A primary-key conflict means "already done", and the update is skipped.

Two operational constraints:

- **Retention of the inbox must be at least the retention of the
  topic.** Keeping deduplication keys for one day while the topic keeps
  seven days of history means a replay re-applies six days of effects.
- **The table needs a lifecycle.** Partition by `processed_at`, drop old
  partitions.

Idempotency costs one row per event and works anywhere — a database, a
payment gateway, an email provider. That is its advantage over the
mechanism in the next section.

## Part 9 — Kafka transactions, and when to prefer them

For the read-process-write pattern entirely inside Kafka, transactions
make the output records and the input offsets atomic:

```properties
# producer                              # consumer
transactional.id=payment-processor-1    isolation.level=read_committed
enable.idempotence=true                 enable.auto.commit=false
transaction.timeout.ms=60000
```

`transactional.id` must be **stable across restarts** — that is what
lets the coordinator fence a zombie instance of the same processor. A
random UUID prefix disables fencing entirely and breaks prefixed ACLs.

Since KIP-447 (Kafka 2.5) the offsets are committed with
`sendOffsetsToTransaction(offsets, consumerGroupMetadata)`, fenced by
the consumer group epoch. The older requirement of one
`transactional.id` per input partition is gone; one stable id per
instance is enough. Kafka 4.0 also defaults to `transaction.version=2`
(KIP-890), which hardens the protocol broker-side.

The cost is concrete and mechanical. A `read_committed` consumer cannot
read past the **last stable offset** — the offset of the earliest open
transaction. So the effect of a long or hung transaction is not "latency
grows a bit"; it is that *every* reader of that partition stalls until
the transaction resolves or times out.

The boundary is the thing to remember: a Kafka transaction covers writes
to Kafka and the offsets. A REST call, a database update, an email are
not in it and cannot be.

| Criterion | Kafka transactions | Idempotent receiver |
|---|---|---|
| Scope | Kafka only | any receiver |
| Cost | commit overhead + `read_committed` | one row per event |
| Latency impact | noticeable on small batches | minimal |
| Survives replay | yes | yes, if inbox TTL >= topic retention |

The rule, which is the most useful sentence in this lesson:

> **Effect inside Kafka — use transactions. Effect outside Kafka — use
> idempotency.** Both together is normal: exactly-once inside the
> pipeline, deduplication at the boundary with the outside world.

## Part 10 — Retry that does not finish the system off

An immediate retry inside the loop converts a partial failure into a
total one. Three rules:

**Back off exponentially, with jitter.** 1 s, 2 s, 4 s, 8 s, each
multiplied by a random factor around ±30 %. Without jitter, every
consumer that failed at the same moment retries at the same moment and
hits the recovering service as a single wave.

**Classify the error first.** Network errors and 5xx are worth
retrying. A validation error, a missing field, an unknown schema will
fail identically a thousand times. Retrying non-retryable errors is a
slow way to build a denial-of-service tool aimed at yourself.

**Do not block the poll loop.** Sleeping inside `poll()` stalls the
entire partition and eventually trips `max.poll.interval.ms`, which
causes a rebalance, which causes duplicates. The retry ladder solves
this by moving the message to another topic:

```
message -> process --success--> done
              |
            error
              v
          retry-5s -> retry-1m -> retry-10m --exhausted--> DLQ
```

The implementation detail that matters: a retry-topic consumer must
**pause the partition until the record's due time**, not sleep. Spring
Kafka's `@RetryableTopic` does exactly this — non-blocking retry with
partition pause — and it is already wired into the lesson 17 project.

### The dead letter queue

The DLQ receives what retrying cannot fix: a broken schema, a missing
referenced entity, a genuine logic error.

Store context, not just the payload: source topic, partition, offset,
exception text, attempt count, `traceId`. Without those, the DLQ is a
pile of JSON nobody can act on.

A DLQ needs an **owner and an alert on its growth rate**. Unowned, it
becomes an archive of ignored failures — the 300 000-message graveyard
is a real and common outcome. Treat "share of messages in DLQ" as part
of the error budget, on the same footing as unavailability.

Recovery is not hand-editing records. Fix the code or the data, then
replay from the DLQ into the source topic.

Kafka Streams 4.x has this built in — `errors.dead.letter.queue.topic.name`
(KIP-1034) plus `ProcessingExceptionHandler` — which is the natural
bridge back to lesson 16.

## Part 11 — Ordering, and everything that breaks it

Ordering is guaranteed **within a partition**, which means within a key.
There is no global ordering at scale, and designing as if there were is
the root of a whole class of bugs.

What breaks ordering:

- **Changing the partition count.** `hash(key) % partitions` maps
  existing keys to new partitions; events for one entity end up split
  across two, and their relative order is lost. Partition counts can be
  increased but the ordering of existing keys cannot be preserved.
- **A thread pool inside the consumer**, unless work is dispatched to
  threads by key.
- **Retry topics**, deliberately: a delayed message arrives after the
  messages that followed it.

The design conclusion is not "preserve order everywhere". It is: make
handlers order-independent wherever order is not part of the business
rule, and confine ordering requirements to the few keys that truly need
them.

## Part 12 — Partitions, parallelism and skew

The number of active consumers in a group cannot exceed the number of
partitions. Extra instances idle. Partition count is therefore the real
ceiling on consumer autoscaling, and no amount of HPA or KEDA changes
it.

Size it from throughput: 40 000 events/s at ~2 000 events/s per consumer
instance needs at least 20 partitions, plus headroom for growth, because
increasing later breaks ordering (Part 11).

On upper limits: the familiar "a few thousand partitions per broker" is
a ZooKeeper-era rule, driven by controller failover time. KRaft removed
that bottleneck, and tens of thousands of partitions per broker is now
operationally ordinary. The costs that remain are real but different:
open file descriptors, page-cache fragmentation, memory for replica
fetchers, and producer batching efficiency — spreading the same traffic
over more partitions means smaller batches.

### The hot partition

The payments topic is keyed by `paymentId` and distributes evenly. The
notifications topic is deliberately keyed by `merchantId`, because
notifications for one merchant must stay ordered. One large merchant
produces 35 % of the traffic.

```
key = merchantId
  partition 3   ->  35 % of traffic, lag 4 000 000
  partitions 0-2, 4-29  ->  lag ~ 0
```

The symptom is deceptive. Average group utilisation is 30 %, total lag
looks moderate, and adding consumers changes nothing — the bottleneck is
a partition, not capacity, and the new instances have nothing to be
assigned.

Three treatments:

1. **Higher-cardinality key.** Use `paymentId` if per-merchant ordering
   is not actually required. Cheapest fix; check the requirement first.
2. **Composite key**, `merchantId:bucket` over N buckets. Ordering is
   preserved within a bucket, load spreads across N partitions. Note
   that changing N later re-breaks ordering, so choose it once.
3. **A dedicated topic and consumer group** for the largest tenants.

The mirror-image case is **no key at all**: with `null` keys the
uniform sticky partitioner (KIP-794, default since 3.3) batches to one
partition at a time, which is good for throughput and surprising if you
expected round-robin.

## Part 13 — Backpressure and failure isolation

In a synchronous system, overload is returned to the caller as an error.
In an asynchronous one it accumulates as lag. Both need a limit.

**Quotas** protect the cluster from one noisy client:

```
producer_byte_rate      bytes/s a client may write
consumer_byte_rate      bytes/s a client may read
request_percentage      share of broker request-handler time
```

The third one is the one people forget, and it is the one that stops a
client that is not moving much data but is hammering the coordinator
with metadata and offset requests.

**Load shedding.** Under overload, drop what is not critical —
analytics, recommendations — and keep payments. This only works if
criticality was decided in advance.

**Priority through separate topics.** Payments and notifications must
not share a stream; a notification backlog must not delay a charge.

**Circuit breaker** in front of every external call: after a run of
failures, stop calling and fail fast instead of holding threads.

**Bulkheads**: separate connection and thread pools per integration, so
a slow Antifraud cannot consume the capacity Ledger needs.

**Timeouts on every external call.** Without one, a thread is occupied
indefinitely, and thread exhaustion looks exactly like a memory leak.

At cluster level, `broker.rack` spreads replicas across availability
zones, so with RF=3 across three zones and `min.insync.replicas=2` the
loss of a zone degrades but does not stop writes. The related setting
`client.rack` (KIP-392) lets consumers fetch from the nearest follower —
not a durability feature, but usually the difference between an
acceptable and an absurd cross-AZ traffic bill.

A recovery plan that has never been exercised is a document, not a
plan. Kill a broker in staging and work through the accumulated lag.

## Part 14 — Observability in an asynchronous system

### Why the trace breaks at the broker

In a synchronous chain the call itself holds the context: the parent
span is open while the child runs, and the tree assembles naturally.
Publishing to a topic ends that. The producer's span closes; the
consumer's span opens minutes later. The parent is already finished when
the child begins, so there is no tree — and six services' logs are
related by nothing but coincidence in time.

That is the actual cause of "all services are green": each service has
a correct, local, useless view.

The fix is context propagation through the message:

- put `traceparent` (W3C Trace Context) in the **headers** of every
  record, and carry it through every topic in the chain
- express the asynchronous relationship with **span links** rather than
  parent-child nesting: the effect links to its cause without claiming
  to be nested inside it
- the OpenTelemetry Kafka instrumentation does this automatically for
  standard clients; Spring Boot with Micrometer Tracing wires it in
- put `traceId`, `paymentId` and `eventId` in **every log line**, so
  any one of them retrieves the whole history

The acceptance test is operational, not technical: given a payment id
from a customer phone call, the full path should be reconstructable in
a minute.

### The two different lags

This distinction is worth a slide of its own, because getting it wrong
produces precisely the failure in the opening incident.

| | Group lag | `records-lag-max` |
|---|---|---|
| Definition | log end offset − **committed** offset | log end offset − consumer's **fetch position** |
| Computed by | broker / `kafka-consumer-groups`, exporter, Burrow | the consumer client itself |
| If the consumer dies | keeps growing, still visible | **stops being reported** |
| Reflects processing | yes — committed means handled | no — fetched, not necessarily handled |

A dashboard built on `records-lag-max` goes *green* when the consumer
crashes, because the metric's source is the thing that died. Alert on
broker-side group lag; treat **absence of the metric** as an alert
condition; use `records-lag-max` for per-thread diagnosis only.

One more subtlety: for a `read_committed` consumer, lag is measured
against the last stable offset, so an open transaction shows as lag that
no amount of consumer capacity will clear.

### Four metrics that describe the flow

| Metric | Source | Example threshold |
|---|---|---|
| Lag per partition | group lag, broker-side | projected drain time > 5 min |
| End-to-end latency p99 | `occurredAt` vs `processedAt` | > 2 s |
| Share in retry / DLQ | application counter | > 0.1 % over 5 min |
| Ingress rate vs processing rate | broker + application | divergence > 10 % over 10 min |

Three notes on using them:

- **Lag is a derivative, not a level.** 4 million messages is fine if
  it drains in two minutes and a disaster if it drains in nine hours.
  Alert on projected drain time against the SLA.
- **Per partition, not in total.** A summed lag hides the skew from
  Part 12 completely.
- **End-to-end latency spans two clocks.** `occurredAt` is written by
  the producer's host, `processedAt` by the consumer's; NTP skew is
  measured along with latency. Anchor on broker time
  (`message.timestamp.type=LogAppendTime`) when the number needs to be
  trustworthy.

Alert on business consequence — "notifications are more than five
minutes late" — not on "CPU 80 %". A single "payment path" dashboard
with these four metrics is enough to run an on-call shift.

## Part 15 — The incident, explained

| Symptom | Mechanism | Fix |
|---|---|---|
| `PAY-88129` charged twice | non-idempotent handler; redelivery after a rebalance | inbox deduplication on `eventId` (Part 8) |
| The rebalance itself | a 500-record batch could not finish inside `max.poll.interval.ms` at peak | `max.poll.records=200`, or the KIP-848 protocol (Part 5) |
| 4 M message backlog | hot partition on one merchant's key, not lack of capacity | composite key `merchantId:bucket` (Part 12) |
| Everything green | service health monitored, flow not monitored; client-side lag metric died with its consumer | broker-side group lag + flow dashboard (Part 14) |

Four independent defects, no villains, every one of them a default
behaviour that was never deliberately chosen.

## Part 16 — Antipatterns

**Contract**

- *Event as command.* `SendEmailToUser` on a topic is RPC in disguise:
  the sender has decided who acts and how. Command topics are a
  legitimate pattern — the antipattern is calling a command an event
  and expecting the decoupling that events give.
- *CRUD events.* `UserUpdated` with no statement of what changed forces
  every consumer to fetch the entity, which reintroduces the
  synchronous coupling the topic was supposed to remove.
- *Giant payload.* A file inside a message. Use claim-check: the data
  goes to object storage, the event carries the reference.
- *No schema version.* Every field becomes permanent and every change
  becomes an incident.
- *Shared database under the topic.* Two services writing one table and
  "synchronising through events" have no boundary at all.

**Flow and operations**

- *Retry storm.* Retry with no backoff and no ceiling.
- *DLQ graveyard.* A queue with no owner and no alert.
- *Blocking call inside the poll loop.* Waiting on an external API
  where the consumer should be pausing the partition.
- *Kafka as a database.* Infinite retention plus point queries over
  history, instead of a projection (lesson 19). Infinite retention with
  compaction is legitimate; `SELECT`-by-scan over a log is not.
- *Monitoring services instead of monitoring flow.* Where this lesson
  started.

## Checklist

- every event carries `eventId`, a partition key, event time, a schema
  version and `traceparent`
- publication is atomic with the state change — outbox or CDC, never
  "save then send"
- handlers are idempotent on `eventId`; inbox retention >= topic
  retention
- retry is exponential with jitter, error classes are separated,
  nothing blocks the poll loop
- the DLQ has an owner, an alert on growth rate, and a replay procedure
- the partition key has been checked for skew; partition count has
  headroom, because raising it later breaks ordering
- `acks=all` is paired with `min.insync.replicas`; the halt-instead-of-
  lose behaviour has been observed, not assumed
- the flow dashboard exists: group lag per partition, end-to-end
  latency, DLQ share, ingress vs processing
- degradation is designed and agreed with the business in advance
- duplicate handling is tested deliberately, with a forced rebalance in
  CI

## Notes for this course's infrastructure

The lab cluster is a single broker, so RF=3, multi-AZ replica placement
and Eligible Leader Replicas cannot be demonstrated directly. Rather
than pretend otherwise, the lab inverts the constraint: create a topic
with `replication.factor=1` and `min.insync.replicas=2`, produce with
`acks=all`, and observe `NOT_ENOUGH_REPLICAS`. The configuration does
exactly what Part 4 claims, and the halt-instead-of-lose behaviour is
visible on hardware that cannot replicate.

Everything else in this lesson is reproducible on one broker: key skew
and the hot partition, a rebalance provoked through
`max.poll.interval.ms`, the retry ladder and DLT, inbox deduplication,
`traceparent` propagation, and the group-lag dashboard. Multi-broker
failure isolation belongs to the graduation project's three-broker
cluster.

As everywhere in this course: topics and ACLs are owned by Terraform in
`lesson7/gitops/`, auto-creation is disabled, and RF=1 is set
explicitly on every topic including internal ones.

## References

1. Apache Kafka documentation — https://kafka.apache.org/documentation/
2. KIP-848 — the next generation consumer rebalance protocol
3. KIP-447 — producer scalability for exactly-once semantics
4. KIP-890 — transactions server-side defence
5. KIP-392 — fetch from the closest replica
6. KIP-1034 — dead letter queue in Kafka Streams
7. Shapira G., Palino T., Sivaram R., Petty K. *Kafka: The Definitive
   Guide*, 2nd ed., O'Reilly, 2021
8. Kleppmann M. *Designing Data-Intensive Applications*, O'Reilly
9. Bellemare A. *Building Event-Driven Microservices*, O'Reilly
10. Richardson C. *Pattern: Transactional Outbox* —
    https://microservices.io/patterns/data/transactional-outbox.html
11. W3C *Trace Context*, Level 1 — https://www.w3.org/TR/trace-context/
12. OpenTelemetry — semantic conventions for Kafka
