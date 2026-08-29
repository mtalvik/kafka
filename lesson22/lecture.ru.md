# Kafka Connect: трансформации, обработка ошибок, потоковый конвейер

Целевой рантайм: Apache Kafka **4.3.0**, KRaft, один брокер, SASL/PLAIN.
Всё ниже — под лабораторную инфру (AWS EC2, топики и ACL под управлением Terraform),
а **не** под локальный трёх-брокерный Docker-стенд.

## 1. Зачем нужен Connect

Producer/consumer API берут, когда владеешь кодом на обоих концах. **Kafka Connect** берут,
когда один конец — чужая система: база, объектное хранилище, поисковый индекс. Connect
превращает «перекачать данные в/из Kafka» в конфигурацию (JSON-POST на REST API) вместо
отдельного приложения.

Четыре понятия — и путаница между ними съедает время отладки:

- **Worker** — JVM-процесс, который исполняет коннекторы и задачи. В distributed-режиме
  worker'ы образуют кластер по `group.id`; состояние живёт в Kafka, а не на диске worker'а,
  поэтому worker'ы взаимозаменяемы.
- **Connector** — координирует поток данных. Сам данные **не** двигает. Он формирует
  конфигурации задач и мониторит источник/приёмник на изменения, требующие реконфигурации
  (новые таблицы, изменение партиций).
- **Task** — единица, которая фактически копирует записи. Connect назначает каждой задаче
  подмножество партиций источника.
- **Converter** — сериализует/десериализует key и value записи (JSON, Avro, Protobuf).
  Задаётся через `key.converter` / `value.converter`. От коннектора не зависит.

Поскольку состояние (config, offsets, status) хранится в топиках Kafka, падение worker'а не
теряет прогресс — задачи подхватит другой worker. Ребаланс запускается на уровне **worker'а**;
падение одной задачи ребаланс не вызывает, её надо перезапускать через REST API руками.

## 2. Внутренние топики Connect — первый капкан на одном брокере

Distributed-worker держит три внутренних топика:

| Топик (свойство worker'а)        | RF по умолчанию | Назначение                     |
|----------------------------------|:---------------:|--------------------------------|
| `config.storage.topic`           | 3               | конфигурации коннекторов/задач |
| `offset.storage.topic`           | 3               | offset'ы source-коннекторов    |
| `status.storage.topic`           | 3               | статус коннекторов/задач       |

**RF по умолчанию — 3.** На одном брокере worker не может создать эти топики и никогда не
доходит до `RUNNING`. Тот же тихий провал, что с `__consumer_offsets` / `_schemas`. На нашей
инфре задаём явно:

```properties
config.storage.replication.factor=1
offset.storage.replication.factor=1
status.storage.replication.factor=1
```

Offset-топик ещё и compacted, `cleanup.policy=compact` — worker создаёт его правильно сам;
если предсоздаёшь через Terraform, не забудь про политику.

## 3. Source и sink коннекторы: JDBC

В лекции примеры на **Confluent JDBC connector**:

```
connector.class = io.confluent.connect.jdbc.JdbcSourceConnector
connector.class = io.confluent.connect.jdbc.JdbcSinkConnector
```

Два момента, о которых слайды молчат и которые важны на Apache Kafka:

1. **Этот коннектор не входит в Apache Kafka.** Он под Confluent Community License, качается
   с Confluent Hub и распаковывается в `plugin.path`. В стоковой поставке Apache Kafka 4.3.0
   его нет. JDBC-**драйвер** (JAR PostgreSQL) тоже кладётся в `plugin.path` — коннектор его не
   тащит.
2. **Schema Registry не входит в Apache Kafka 4.x.** Если сериализуешь через Avro
   (`numeric.mapping`, эволюция схем) — нужен отдельный Schema Registry; у нас это
   `confluentinc/cp-schema-registry:7.6.1` на хосте `elastic`, и его топик `_schemas` требует
   `kafkastore.topic.replication.factor=1`.

### JDBC Source — режимы опроса

`mode` определяет, как source ищет новые строки:

- `bulk` — перечитывать всю таблицу каждый опрос.
- `incrementing` — отслеживать монотонно растущий столбец (`incrementing.column.name`);
  ловит только вставки, обновления — никогда.
- `timestamp` — отслеживать столбец с временной меткой (`timestamp.column.name`); ловит
  вставки и обновления, но пачку внутри одного тика метки можно потерять.
- `timestamp+incrementing` — оба столбца; надёжный выбор для вставок **и** обновлений без
  CDC-коннектора.

JDBC-опрос — это диф по снапшотам: он не видит удалений и долбит базу `SELECT`-ами. За
настоящим захватом изменений — включая удаления — идут в CDC (§5).

`numeric.mapping=best_fit` стоит задать явно: без него столбец `numeric(7,2)` прилетает как
логический тип `Decimal`/`bytes` и ломает наивных downstream-потребителей.

### JDBC Sink — режимы вставки и ключ

- `insert.mode`: `insert` (обычный INSERT), `upsert` (UPSERT по диалекту), `update`.
- `pk.mode`: `none`, `kafka` (topic/partition/offset как PK), `record_key`, `record_value`.
- `auto.create` / `auto.evolve` — разрешить коннектору `CREATE` / `ALTER` целевой таблицы.

Для upsert нужен первичный ключ, и он обычно должен приходить из **key** записи
(`pk.mode=record_key`). CDC/JSON-сообщения часто держат ключ внутри value, поэтому его
поднимают SMT-ой (`ValueToKey` + `ExtractField`) перед sink'ом — см. §4.

## 4. Single Message Transforms (SMT)

SMT — логика на одну запись, применяемая в конвейере Connect между converter'ом и
коннектором. Map/filter, не join/aggregate — без состояния, без работы между записями.

```
Source  → [Connector] → [Transform(s)] → [Converter] → Kafka
Kafka   → [Converter] → [Transform(s)] → [Connector] → Sink
```

SMT, входящие в Apache Kafka (`org.apache.kafka.connect.transforms.*`):

| SMT                  | Эффект                                             |
|----------------------|----------------------------------------------------|
| `Cast`               | изменить тип данных поля                            |
| `MaskField`          | заменить значение поля (null / заданное)           |
| `Filter`             | отбросить/оставить записи — **нужен предикат**      |
| `Flatten`            | вложенная структура → плоская, поля через точку     |
| `HeaderFrom`         | перенести/скопировать поля в заголовок              |
| `InsertHeader`       | добавить статический заголовок                      |
| `InsertField`        | добавить поле (статическое или из метаданных)       |
| `ReplaceField`       | отбросить / переименовать / включить поля           |
| `ValueToKey`         | скопировать поле(я) value в key                     |
| `ExtractField`       | заменить key/value одним из его полей               |
| `RegexRouter`        | переписать имя топика назначения                    |
| `TimestampConverter` | изменить формат временной метки                     |
| `TimestampRouter`    | маршрутизация по временной метке записи             |
| `SetSchemaMetadata`  | задать имя/версию схемы                             |
| `DropHeaders`        | удалить заголовки                                   |

Две поправки к наивной картинке:

- **`Filter` сам по себе не работает.** Ему нужен **предикат** через `predicates`.
  Предикаты: `TopicNameMatches`, `HasHeaderKey`, `RecordIsTombstone`. Без предиката коннектор
  падает на валидации конфига.
- **`ExtractNewRecordState` — это SMT из Debezium, не из Apache Kafka**
  (`io.debezium.transforms.ExtractNewRecordState`). Это мост от многословного CDC-envelope
  (§5) к плоской downstream-записи, и он нужен в каждом пути CDC → sink.

Пример цепочки предиката (`.predicate` / `.negate`) — маршрутизировать ошибки, остальное
оставить:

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

## 5. CDC и Debezium

Change Data Capture читает журнал транзакций базы вместо опроса таблиц. Он видит каждую
вставку, обновление **и удаление**, в порядке коммитов, с образами before/after — ничего из
этого JDBC-опрос дать не может.

**Debezium** — платформа CDC: набор source-коннекторов (PostgreSQL, MySQL, …), которые
работают внутри Kafka Connect.

Пин версии под этот стек: брокер Kafka **4.3.0**, значит **Debezium 3.6.x** — он собран против
Kafka Connect 4.3.0. Не 2.x, не 3.0. Коннекторам Debezium нужна **Java 17+**. Используем образ
`quay.io/debezium/connect:3.6` — коннекторы уже внутри, ручной `plugin.path` не нужен.

### Предусловия PostgreSQL (которых нет в наивных 7 шагах)

Без этого коннектор не стартует:

1. **`wal_level = logical`** в `postgresql.conf`. Дефолт `replica`; логическое декодирование
   выключено, коннектор падает на старте. Изменение требует **RESTART** Postgres, не reload.
2. **Роль с `REPLICATION` и `LOGIN`.** Владение таблицей этого не даёт:
   `CREATE ROLE debezium WITH LOGIN REPLICATION PASSWORD '...';`
3. **`plugin.name=pgoutput`.** Встроен в PostgreSQL 10+, ставить нечего. Старые гайды тянут
   `decoderbufs`/`wal2json` — внешние расширения, которых в стоковом образе нет → «plugin not
   found». Фиксируем `pgoutput`.
4. **`topic.prefix`, а не `database.server.name`.** Переименовано в Debezium 2.0, старое имя
   удалено. Русскоязычные методички почти все ещё пишут `database.server.name` — первый
   источник «а почему не работает».

### Envelope и сюрприз со снапшотом

Value сообщения Debezium — это envelope: `before`, `after`, `source`, `op`, `ts_ms`. `op` —
это `c` (create), `u` (update), `d` (delete), `r` (read, из снапшота).

`snapshot.mode=initial` (дефолт) означает: при регистрации Debezium сначала делает **снапшот**
существующих строк и шлёт их как `op=r`, затем переходит в стриминг. Студент вставляет одну
строку и видит в топике всю таблицу — это снапшот, не дублирование. Снапшот (`r`) → стрим
(`c`/`u`/`d`).

Именование топиков — `{topic.prefix}.{schema}.{table}`, напр. `postgres.inventory.customers`.

Для downstream-потребителей, которым нужна просто текущая строка, применяют
`ExtractNewRecordState`: он разворачивает `after` в плоскую запись и превращает удаления в
tombstone.

## 6. Обработка ошибок

По умолчанию — **fail fast**: `errors.tolerance=none`. Плохая запись убивает задачу; коннектор
уходит в `FAILED`.

```bash
$ curl -s ".../connectors/file_sink_01/status" | jq -c '[.name,.task[].state]'
["file_sink_01","FAILED"]
```

`errors.tolerance=all` пропускает плохие записи и продолжает работу («YOLO»). Но это молча
теряет данные, поэтому его сопровождают наблюдаемостью:

```properties
errors.tolerance=all
errors.log.enable=true
errors.log.include.messages=true
errors.deadletterqueue.topic.name=dlq_<connector>
errors.deadletterqueue.topic.replication.factor=1
errors.deadletterqueue.context.headers.enable=true
```

Два ограничения, которые слайды сглаживают:

- **DLQ — только для sink.** `errors.deadletterqueue.*` работает на sink-коннекторах. У
  source-коннектора dead-letter топика нет вообще — его ошибки регулируются только
  `errors.tolerance` и `errors.log.*`. Повесить DLQ на JDBC/Debezium **source** — no-op.
- **`errors.tolerance` покрывает не всё.** Обрабатываются только стадии **convert** и
  **transform**. `start`, `poll` (source) и `put` (sink) — **нет**. Обрыв соединения с БД в
  `put()` или недоступный источник в `poll()` всё равно валят задачу — `errors.tolerance=all`
  не бессмертие. DLQ спасает от «отравленных» записей (десериализация, SMT), не более.

| Стадия жизненного цикла | Обрабатывается tolerance/DLQ? |
|-------------------------|:-----------------------------:|
| start                   | Нет |
| poll (source)           | Нет |
| convert                 | Да  |
| transform               | Да  |
| put (sink)              | Нет |

Поскольку плохие записи могут отбрасываться незаметно, проверяют сопоставлением счётчиков
входа и выхода: `records read` против `records sent` + `record errors` на метриках sink'а.

Цепочка `errors.tolerance` → `errors.log.enable` → `errors.log.include.messages` →
`errors.deadletterqueue.topic.name` → `...context.headers.enable` — это дерево решений: каждое
«да, хочу больше видимости» добавляет одно свойство.

## 7. Разработка коннектора

В лекции читают встроенные FileStream-коннекторы. На Kafka 4.3 берём тег `4.3`, не `3.5`; и
учти: с Kafka 3.x FileStream-коннекторы **исключены из classpath Connect по умолчанию**, их
надо добавлять в `plugin.path`. Они demo-only — в прод никогда.

- `connect/file/src/main/java/org/apache/kafka/connect/file/FileStreamSourceConnector.java` (ветка `4.3`)
- `.../FileStreamSourceTask.java`
- `.../FileStreamSinkConnector.java`
- `.../FileStreamSinkTask.java`

Реализуешь два класса.

**Connector** — конфигурация и планирование задач, без движения данных:

```java
public abstract class Connector implements Versioned {
    public abstract void start(Map<String, String> props);
    public abstract List<Map<String, String>> taskConfigs(int maxTasks);
    public abstract void stop();
    public abstract Class<? extends Task> taskClass();
    public abstract ConfigDef config();
}
```

`taskConfigs(maxTasks)` делит работу (например, таблицы между задачами). Поток мониторинга
следит за источником и зовёт `context.requestTaskReconfiguration()`, когда меняется раскладка.

**Task** — код, который копирует записи:

```java
public abstract class SourceTask {
    public abstract List<SourceRecord> poll() throws InterruptedException;
}
```

Данные моделируются как **partitioned stream** (как топики Kafka): каждая партиция —
упорядоченная последовательность записей key/value со смещениями. Значения — стандартные типы
Java, классы `org.apache.kafka.connect.data` или `Struct` для именованных полей со схемой.

Жизненный цикл `SinkTask`: `initialize(SinkTaskContext)` → `start(Map)` → `open(Collection)`
(назначены партиции) → `put(Collection<SinkRecord>)` (доставлены записи) →
`preCommit(Map)` / `flush(Map)` (коммит offset'ов) → `close(Collection)` (ребаланс) →
`stop()`. Партиции, назначенные в `open`, принадлежат задаче эксклюзивно до `close`.

## Выводы

- Connect = конфигурация, а не код, для чужих систем.
- Состояние живёт в топиках Kafka с **RF=3 по умолчанию** → на одном брокере ставь RF=1.
- JDBC и Schema Registry — компоненты Confluent, не входят в Apache Kafka.
- Предпочитай CDC (Debezium) опросу JDBC, когда нужны обновления, удаления и порядок коммитов.
- SMT `Filter` требует предиката; разворот CDC — `ExtractNewRecordState` (Debezium).
- DLQ — только для sink; `errors.tolerance` покрывает convert/transform, не start/poll/put.

## Источники

- Apache Kafka Connect — https://kafka.apache.org/documentation/#connect
- Connect REST API — https://kafka.apache.org/documentation/#connect_rest
- Confluent JDBC connector — https://docs.confluent.io/kafka-connectors/jdbc/current/
- Debezium — https://debezium.io (3.6.x под Kafka 4.3)
- Debezium PostgreSQL connector — https://debezium.io/documentation/reference/stable/connectors/postgresql.html
- Confluent Connector Developer Guide — https://docs.confluent.io/platform/current/connect/devguide.html
