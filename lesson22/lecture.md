# Kafka Connect: transforms, error handling, streaming pipeline

Target runtime: Apache Kafka **4.3.0**, KRaft, single-node broker with SASL/PLAIN.
Everything below assumes the lab infrastructure (AWS EC2, Terraform-managed topics
and ACLs), **not** a local three-broker Docker stack.

## 1. What Connect is for

You reach for the producer/consumer API when you own the code on both ends. You reach
for **Kafka Connect** when one end is a system you do not write — a database, an object
store, a search index. Connect turns "move data in/out of Kafka" into configuration
(a JSON POST to a REST API) instead of a bespoke application.

Four concepts, and confusing them is where debugging time goes:

- **Worker** — the JVM process that runs connectors and tasks. In distributed mode
  workers form a cluster keyed by `group.id`; state lives in Kafka, not on the worker's
  disk, so workers are interchangeable.
- **Connector** — coordinates a data flow. It does **not** move data itself. It produces
  task configurations and monitors the source/target for changes that need
  reconfiguration (new tables, partition changes).
- **Task** — the unit that actually copies records. Connect assigns each task a subset of
  the source partitions.
- **Converter** — serializes/deserializes the record key and value (JSON, Avro, Protobuf).
  Chosen with `key.converter` / `value.converter`. Independent of the connector.

Because state (config, offsets, status) is stored in Kafka topics, a worker crash does not
lose progress — another worker picks up the tasks. Rebalance is triggered at the **worker**
level; a single failed task does not rebalance the cluster and must be restarted through the
REST API.

## 2. Connect's internal topics — the first single-node trap

A distributed worker keeps three internal topics:

| Topic (worker property)          | Default RF | Purpose                        |
|----------------------------------|-----------:|--------------------------------|
| `config.storage.topic`           | 3          | connector/task configuration   |
| `offset.storage.topic`           | 3          | source-connector offsets       |
| `status.storage.topic`           | 3          | connector/task status          |

**Default replication factor is 3.** On a single-node broker the worker fails to create
these topics and never reaches `RUNNING`. This is the same silent failure as the internal
`__consumer_offsets` / `_schemas` traps. On our infra you set them explicitly:

```properties
config.storage.replication.factor=1
offset.storage.replication.factor=1
status.storage.replication.factor=1
```

The offset topic is also compacted and must be `cleanup.policy=compact` — the worker
creates it correctly if it owns creation; if Terraform pre-creates it, get the policy right.

## 3. Source and sink connectors: JDBC

The lecture examples use the **Confluent JDBC connector**:

```
connector.class = io.confluent.connect.jdbc.JdbcSourceConnector
connector.class = io.confluent.connect.jdbc.JdbcSinkConnector
```

Two things the slides do not say and that matter on Apache Kafka:

1. **This connector is not part of Apache Kafka.** It ships under the Confluent Community
   License, is downloaded from Confluent Hub, and is unpacked into `plugin.path`. The stock
   Apache Kafka 4.3.0 distribution does not contain it. The JDBC **driver** (the PostgreSQL
   JAR) must be placed on `plugin.path` too — the connector does not bundle it.
2. **Schema Registry is not bundled with Apache Kafka 4.x.** If you convert with Avro
   (`numeric.mapping`, schema evolution), you need a separate Schema Registry — on our
   infra that is `confluentinc/cp-schema-registry:7.6.1` on the `elastic` host, and its
   `_schemas` topic must use `kafkastore.topic.replication.factor=1`.

### JDBC Source — polling modes

`mode` decides how the source finds new rows:

- `bulk` — re-read the whole table every poll.
- `incrementing` — track a monotonically increasing column (`incrementing.column.name`);
  captures inserts only, never updates.
- `timestamp` — track a timestamp column (`timestamp.column.name`); captures inserts and
  updates, but a fast burst inside one timestamp tick can be missed.
- `timestamp+incrementing` — both columns; the robust choice for insert **and** update
  capture without a CDC connector.

JDBC polling is a snapshot-diff approach: it cannot see deletes and it hammers the DB with
`SELECT`s. For real change capture — including deletes — you use CDC (§5).

`numeric.mapping=best_fit` is worth setting explicitly: without it a `numeric(7,2)` column
arrives as a `Decimal`/`bytes` logical type that breaks naive downstream consumers.

### JDBC Sink — write modes and key

- `insert.mode`: `insert` (plain INSERT), `upsert` (dialect UPSERT), `update`.
- `pk.mode`: `none`, `kafka` (topic/partition/offset as PK), `record_key`, `record_value`.
- `auto.create` / `auto.evolve` — let the connector `CREATE` / `ALTER` the target table.

For upsert you need a primary key, and the PK usually has to come from the record **key**
(`pk.mode=record_key`). CDC/JSON messages frequently carry the key inside the value, so you
lift it with an SMT (`ValueToKey` + `ExtractField`) before the sink — see §4.

## 4. Single Message Transforms (SMT)

An SMT is per-record logic applied in the Connect pipeline between converter and connector.
Map/filter, not join/aggregate — no state, no cross-record work.

```
Source  → [Connector] → [Transform(s)] → [Converter] → Kafka
Kafka   → [Converter] → [Transform(s)] → [Connector] → Sink
```

Transforms bundled with Apache Kafka (`org.apache.kafka.connect.transforms.*`):

| SMT                  | Effect                                             |
|----------------------|----------------------------------------------------|
| `Cast`               | change a field's data type                         |
| `MaskField`          | replace a field's value (null / a set value)       |
| `Filter`             | drop or keep records — **requires a predicate**    |
| `Flatten`            | nested structure → flat, dotted field names        |
| `HeaderFrom`         | move/copy fields into the record header            |
| `InsertHeader`       | add a static header                                |
| `InsertField`        | add a field (static, or from metadata)             |
| `ReplaceField`       | drop / rename / include fields                      |
| `ValueToKey`         | copy value field(s) into the record key            |
| `ExtractField`       | replace key/value with one of its fields           |
| `RegexRouter`        | rewrite the destination topic name                 |
| `TimestampConverter` | change timestamp format                            |
| `TimestampRouter`    | route to a topic based on the record timestamp     |
| `SetSchemaMetadata`  | set schema name/version                            |
| `DropHeaders`        | remove headers                                      |

Two corrections to the naive picture:

- **`Filter` does not work alone.** It needs a **predicate** attached via `predicates`.
  Predicates: `TopicNameMatches`, `HasHeaderKey`, `RecordIsTombstone`. Without one, the
  connector fails config validation.
- **`ExtractNewRecordState` is a Debezium SMT, not an Apache Kafka one**
  (`io.debezium.transforms.ExtractNewRecordState`). It is the bridge between the verbose
  CDC envelope (§5) and a flat downstream record, and it belongs in every CDC → sink path.

Predicate + `.type` / `.predicate` / `.negate` chaining example (route errors, keep the rest):

```properties
transforms=routeErrors
transforms.routeErrors.type=org.apache.kafka.connect.transforms.RegexRouter
transforms.routeErrors.regex=(.*)
transforms.routeErrors.replacement=$1.high-priority
predicates=isError
predicates.isError.type=org.apache.kafka.connect.transforms.predicates.TopicNameMatches
predicates.isError.pattern=.*errors.*
transforms.routeErrors.predicate=isError
```

## 5. CDC and Debezium

Change Data Capture reads the database's transaction log instead of polling tables. It sees
every insert, update **and delete**, in commit order, with before/after images — none of
which JDBC polling can give you.

**Debezium** is the CDC platform: a set of source connectors (PostgreSQL, MySQL, …) that run
inside Kafka Connect.

Version pin for this stack: broker is Kafka **4.3.0**, so **Debezium 3.6.x** — it is built
against Kafka Connect 4.3.0. Not 2.x, not 3.0. Debezium connectors need **Java 17+**. Use the
`quay.io/debezium/connect:3.6` image, which bundles the connectors and skips manual
`plugin.path` setup.

### PostgreSQL prerequisites (missing from the naive 7-step version)

The connector will not start without these:

1. **`wal_level = logical`** in `postgresql.conf`. Default is `replica`; logical decoding is
   off and the connector fails at start. Changing it requires a **Postgres restart**, not a
   reload.
2. **A role with `REPLICATION` and `LOGIN`.** Table ownership does not grant it:
   `CREATE ROLE debezium WITH LOGIN REPLICATION PASSWORD '...';`
3. **`plugin.name=pgoutput`.** Built into PostgreSQL 10+, nothing to install. Old guides pull
   `decoderbufs`/`wal2json` — external extensions absent from the stock image, producing
   "plugin not found". Pin `pgoutput`.
4. **`topic.prefix`, not `database.server.name`.** Renamed in Debezium 2.0; the old name is
   gone. Russian-language guides almost all still say `database.server.name` — first source of
   "why doesn't it work".

### The envelope, and the snapshot surprise

A Debezium message value is an envelope: `before`, `after`, `source`, `op`, `ts_ms`. `op` is
`c` (create), `u` (update), `d` (delete), `r` (read, from snapshot).

`snapshot.mode=initial` (default) means: at registration Debezium first **snapshots** existing
rows and emits them as `op=r`, then switches to streaming. A student inserts one row and sees
the whole table in the topic — that is the snapshot, not duplication. Snapshot (`r`) → stream
(`c`/`u`/`d`).

Topic naming is `{topic.prefix}.{schema}.{table}` — e.g. `postgres.inventory.customers`.

For downstream consumers that just want the current row, apply `ExtractNewRecordState`: it
unwraps `after` into a flat record and turns deletes into tombstones.

## 6. Error handling

Default is **fail fast**: `errors.tolerance=none`. A bad record kills the task; the connector
goes `FAILED`.

```bash
$ curl -s ".../connectors/file_sink_01/status" | jq -c '[.name,.task[].state]'
["file_sink_01","FAILED"]
```

`errors.tolerance=all` skips bad records and keeps running ("YOLO"). But it silently drops
data, so you pair it with observability:

```properties
errors.tolerance=all
errors.log.enable=true
errors.log.include.messages=true
errors.deadletterqueue.topic.name=dlq_<connector>
errors.deadletterqueue.topic.replication.factor=1
errors.deadletterqueue.context.headers.enable=true
```

Two limits the slides gloss over:

- **The DLQ is sink-only.** `errors.deadletterqueue.*` applies to sink connectors. A source
  connector has no dead-letter topic — its errors are governed by `errors.tolerance` and
  `errors.log.*` only. Putting a DLQ on a JDBC/Debezium **source** does nothing.
- **`errors.tolerance` does not cover everything.** Only the **convert** and **transform**
  stages are handled. `start`, `poll` (source), and `put` (sink) are **not**. A dropped DB
  connection in `put()` or an unreachable source in `poll()` still fails the task —
  `errors.tolerance=all` is not immortality. DLQ protects against poison records
  (deserialization, SMT), nothing more.

| Lifecycle stage | Handled by tolerance/DLQ? |
|-----------------|:-------------------------:|
| start           | No  |
| poll (source)   | No  |
| convert         | Yes |
| transform       | Yes |
| put (sink)      | No  |

Because bad records can be dropped invisibly, verify by comparing input vs output counts:
`records read` vs `records sent` + `record errors` on the sink metrics.

The `errors.tolerance` → `errors.log.enable` → `errors.log.include.messages` →
`errors.deadletterqueue.topic.name` → `...context.headers.enable` chain is a decision tree:
each "yes I want more visibility" adds one property.

## 7. Writing a connector

The lecture reads the built-in FileStream connectors. On Kafka 4.3 use the `4.3` tag, not
`3.5`; note that since Kafka 3.x the FileStream connectors are **excluded from the default
Connect classpath** and must be added to `plugin.path`. They are demo-only — never production.

- `connect/file/src/main/java/org/apache/kafka/connect/file/FileStreamSourceConnector.java` (branch `4.3`)
- `.../FileStreamSourceTask.java`
- `.../FileStreamSinkConnector.java`
- `.../FileStreamSinkTask.java`

You implement two classes.

**Connector** — configuration and task planning, no data movement:

```java
public abstract class Connector implements Versioned {
    public abstract void start(Map<String, String> props);
    public abstract List<Map<String, String>> taskConfigs(int maxTasks);
    public abstract void stop();
    public abstract Class<? extends Task> taskClass();
    public abstract ConfigDef config();
}
```

`taskConfigs(maxTasks)` splits the work (e.g. tables across tasks). A monitoring thread
watches the source and calls `context.requestTaskReconfiguration()` when the layout changes.

**Task** — the code that copies records:

```java
public abstract class SourceTask {
    public abstract List<SourceRecord> poll() throws InterruptedException;
}
```

Data is modelled as a **partitioned stream** (like Kafka topics): each partition is an
ordered sequence of key/value records with offsets. Values use standard Java types,
`org.apache.kafka.connect.data` classes, or `Struct` for named fields with a schema.

`SinkTask` lifecycle: `initialize(SinkTaskContext)` → `start(Map)` → `open(Collection)`
(partitions assigned) → `put(Collection<SinkRecord>)` (records delivered) →
`preCommit(Map)` / `flush(Map)` (commit offsets) → `close(Collection)` (rebalance) →
`stop()`. Partitions assigned in `open` belong to the task exclusively until `close`.

## Takeaways

- Connect = configuration, not code, for foreign systems.
- State lives in Kafka topics with **RF=3 by default** → set RF=1 on a single-node broker.
- JDBC and Schema Registry are Confluent components, not shipped with Apache Kafka.
- Prefer CDC (Debezium) over JDBC polling when you need updates, deletes, and commit order.
- SMT `Filter` needs a predicate; CDC unwrap is `ExtractNewRecordState` (Debezium).
- DLQ is sink-only; `errors.tolerance` covers convert/transform, not start/poll/put.

## Sources

- Apache Kafka Connect — https://kafka.apache.org/documentation/#connect
- Connect REST API — https://kafka.apache.org/documentation/#connect_rest
- Confluent JDBC connector — https://docs.confluent.io/kafka-connectors/jdbc/current/
- Debezium — https://debezium.io (3.6.x for Kafka 4.3)
- Debezium PostgreSQL connector — https://debezium.io/documentation/reference/stable/connectors/postgresql.html
- Confluent Connector Developer Guide — https://docs.confluent.io/platform/current/connect/devguide.html
