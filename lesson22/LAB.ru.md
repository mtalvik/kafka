# Лаба: Kafka Connect — CDC, трансформации, обработка ошибок

**Где выполняется:** AWS EC2. Broker — существующий single-node `kafka` (Kafka 4.3.0,
KRaft, SASL/PLAIN). Postgres и Kafka Connect (Debezium 3.6) поднимаем в Docker **на хосте
`kafka`** (Docker на EC2 рабочий; на Mac — нет). Топики и ACL — через Terraform.

**Что соберём:** PostgreSQL → Debezium CDC → Kafka → (SMT-разворот) → JDBC sink → PostgreSQL.
По дороге — снапшот vs стрим, `ExtractNewRecordState`, DLQ и границы `errors.tolerance`.

**Принципал Connect:** используем существующего `bob` (пароль `bob-pass`) как SASL-принципал
worker'а. Все нужные ACL добавляет Terraform (§0) — руками через CLI ничего не создаём.

**Формат работы:** перед каждым запуском — блок «Предсказание». Сначала пишешь, что ждёшь
увидеть, потом запускаешь, потом сверяешь. Расхождение предсказания с фактом — это и есть точка
обучения, не пропускай её.

---

## 0. Подготовка инфры

### 0.1 Terraform: топики Connect + ACL для bob

Файл `gitops/connect.tf` уже в репозитории. Он создаёт внутренние топики Connect (RF=1),
CDC-топик, DLQ и целевой топик, и выдаёт `bob` ACL на них + Group Read на префикс `connect-`.

Из CloudShell (`~/otus-kafka/`):

```bash
cd lesson7/gitops
terraform plan   # прочитай план: должны добавиться 5 топиков + ACL для bob
terraform apply
```

> **Предсказание 0.1.** Сколько топиков создаст `apply` и с каким RF? Что произойдёт, если RF
> оставить дефолтным (3)?

**Самопроверка:** `terraform state list | grep connect` показывает топики; RF у каждого = 1.

### 0.2 Postgres + Debezium Connect на хосте kafka

```bash
./aws-lab.sh ssh kafka
cd ~/kafka-repo/lesson22/connect
docker compose up -d
docker compose ps        # postgres — healthy, connect — up
```

`docker-compose.yml` поднимает Postgres с `wal_level=logical` (через `command`) и Debezium
Connect 3.6 в host-network, чтобы достучаться до брокера на `localhost:9092`. Init-SQL создаёт
схему `inventory`, таблицу `customers`, роль `debezium WITH REPLICATION`.

> **Предсказание 0.2.** Connect стартует не мгновенно. Что он должен сделать в брокере в первую
> очередь и почему без ACL из §0.1 он застрянет?

**Самопроверка — Connect жив и видит брокер:**

```bash
curl -s localhost:8083/ | jq          # версия worker'а
curl -s localhost:8083/connector-plugins | jq -r '.[].class' | grep -i debezium
```

Во втором выводе должен быть `io.debezium.connector.postgresql.PostgresConnector`. Если списка
плагинов нет или worker не отвечает — смотри `docker compose logs connect`: почти всегда это
либо RF внутренних топиков, либо SASL (`Authentication failed` / `TopicAuthorizationException`).

**На t3.small (2 ГБ) тесно.** Broker + Postgres + Connect-JVM конкурируют за память. В compose
героям задан `KAFKA_HEAP_OPTS`/лимиты. Если Connect уходит в OOM — это ожидаемо для учебного
стенда; в дипломном проекте Connect живёт на `apps` (t3.medium) с `advertised.listeners` на
приватный IP брокера, а не на `localhost`.

---

## 1. Debezium CDC: снапшот и стрим

Регистрируем source-коннектор. Конфиг — `connectors/debezium-postgres-source.json`
(schemaless JSON, чтобы envelope читался глазами).

> **Предсказание 1.** В таблице `customers` уже 3 строки (из init-SQL). Сразу после регистрации
> коннектора, **до** любых INSERT/UPDATE — сколько сообщений появится в топике
> `postgres.inventory.customers` и с каким `op`?

```bash
curl -s -X POST -H "Content-Type: application/json" \
  --data @/kafka-repo/lesson22/connectors/debezium-postgres-source.json \
  localhost:8083/connectors | jq

curl -s localhost:8083/connectors/pg-source/status | jq -c '[.name,.connector.state,.tasks[].state]'
```

Читаем топик (broker SASL → нужен `--command-config`):

```bash
~/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --consumer.config ~/client.properties \
  --topic postgres.inventory.customers \
  --from-beginning --property print.key=true | jq .
```

**Наблюдение (RO).** У первых сообщений `"op":"r"` — это **снапшот** существующих строк, не
дубликаты. Envelope: `before`/`after`/`source`/`op`/`ts_ms`.

Теперь генерируем реальные изменения:

```bash
docker exec -ti postgres psql -U postgres -c \
  "UPDATE inventory.customers SET first_name='Sarah' WHERE id=1001;"
docker exec -ti postgres psql -U postgres -c \
  "DELETE FROM inventory.customers WHERE id=1003;"
```

> **Предсказание 1.2.** Какой `op` у сообщения от UPDATE? Что в `before` и `after`? Что придёт
> от DELETE, и сколько сообщений (подсказка: посмотри, есть ли сразу после `d` пустое value)?

**Осмысление (AC).** DELETE в Debezium — это `op:"d"` (с `before`, `after:null`) **плюс**
tombstone (сообщение с тем же key и `value:null`). Tombstone нужен для compaction downstream.
Именование топика — `{topic.prefix}.{schema}.{table}` = `postgres.inventory.customers`.

**Самопроверка §1:**
- [ ] снапшот-строки пришли с `op=r` до моих изменений;
- [ ] UPDATE → `op=u` с непустыми `before` и `after`;
- [ ] DELETE → `op=d` + tombstone (`value=null`).

---

## 2. Трансформация: ExtractNewRecordState

Envelope удобен для аудита, но downstream (JDBC/OpenSearch sink) обычно хочет плоскую текущую
строку. Разворачиваем SMT-ой.

Конфиг — `connectors/debezium-postgres-source-unwrap.json`: тот же source + блок
`transforms.unwrap` = `io.debezium.transforms.ExtractNewRecordState` + `RegexRouter`, пишет в
топик `postgres.inventory.customers.flat`. Converter здесь **со схемой**
(`schemas.enable=true`) — это тот же топик, что кормит JDBC sink в §3, а sink без схемы не
построит таблицу. Поэтому value = `{schema, payload}`, плоскую строку смотрим в `.payload`.

> **Предсказание 2.** Как изменится форма сообщения после `unwrap`? Что станет с DELETE-событием
> при `delete.tombstone.handling.mode=rewrite`?

```bash
# сначала снимаем предыдущий коннектор, чтобы не плодить дубли-writer'ов на ту же таблицу
curl -s -X DELETE localhost:8083/connectors/pg-source

curl -s -X POST -H "Content-Type: application/json" \
  --data @/kafka-repo/lesson22/connectors/debezium-postgres-source-unwrap.json \
  localhost:8083/connectors | jq

~/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --consumer.config ~/client.properties \
  --topic postgres.inventory.customers.flat \
  --from-beginning --property print.key=true | jq '.payload'
```

**Осмысление.** Теперь `.payload` — плоский `{id, first_name, last_name, ...}`, без envelope.
`add.fields=op,ts_ms` дописал `__op`/`__ts_ms`; `__deleted` помечает удаления (режим `rewrite`),
а не выбрасывает их. Это ровно та форма, которую примет JDBC/OpenSearch sink.

**Самопроверка §2:**
- [ ] `.payload` плоский, без `before/after/source/op`;
- [ ] удаления не потерялись (видно `__deleted:"true"`).

---

## 3. Sink и обработка ошибок

Пишем поток обратно в Postgres через **JDBC Sink** (Confluent-коннектор). Важно: JDBC Sink
**требует схему** — из schemaless JSON он не построит таблицу. Именно поэтому unwrap-source из
§2 сериализует со схемой, и sink читает его топик `postgres.inventory.customers.flat`.

> **Предсказание 3.0.** Почему JDBC Sink не может работать с топиком из §2 (schemaless)? Что
> именно ему нужно, чтобы сгенерировать `CREATE TABLE`?

Регистрируем sink (`connectors/jdbc-sink.json`): `insert.mode=upsert`, `pk.mode=record_key`,
`auto.create=true`, целевая таблица `inventory.customers_sink`, и полный блок DLQ.

```bash
curl -s -X POST -H "Content-Type: application/json" \
  --data @/kafka-repo/lesson22/connectors/jdbc-sink.json \
  localhost:8083/connectors | jq

curl -s localhost:8083/connectors/jdbc-sink/status | jq -c '[.name,.tasks[].state]'
docker exec -ti postgres psql -U postgres -c "SELECT * FROM inventory.customers_sink;"
```

> **Предсказание 3.0b.** Если JDBC-коннектор Confluent **не** установлен в `plugin.path`, что
> вернёт POST? (Подсказка: это самая частая ошибка «почему коннектор не регистрируется».)

### 3.1 DLQ: отравленная запись

Кинем в исходный топик заведомо битый JSON — sink не сможет его десериализовать.

```bash
echo 'not-a-json' | ~/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --producer.config ~/client.properties \
  --topic postgres.inventory.customers
```

> **Предсказание 3.1.** При `errors.tolerance=all` + DLQ — коннектор упадёт в `FAILED` или
> останется `RUNNING`? Куда денется битое сообщение?

```bash
curl -s localhost:8083/connectors/jdbc-sink/status | jq -c '[.name,.tasks[].state]'
~/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --consumer.config ~/client.properties \
  --topic dlq_jdbc_sink --from-beginning --property print.headers=true
```

**Осмысление.** Коннектор остаётся `RUNNING`, битая запись уходит в `dlq_jdbc_sink`, а её причина
— в заголовках (`errors.deadletterqueue.context.headers.enable=true`). Сравни с
`errors.tolerance=none`: там та же запись увела бы задачу в `FAILED`.

### 3.2 Граница: DLQ спасает не от всего

> **Предсказание 3.2.** Останови Postgres (`docker compose stop postgres`) и оставь sink
> запущенным. `errors.tolerance=all` защитит задачу от падения? В какой стадии жизненного цикла
> происходит ошибка?

```bash
docker compose stop postgres
curl -s localhost:8083/connectors/jdbc-sink/status | jq -c '[.name,.tasks[].state,.tasks[].trace]' | head
docker compose start postgres
curl -s -X POST localhost:8083/connectors/jdbc-sink/tasks/0/restart
```

**Осмысление (AC).** Ошибка в `put()` (запись в БД) **не** покрывается `errors.tolerance` —
задача уходит в `FAILED`. `errors.tolerance` ловит только `convert` и `transform`, не
`start`/`poll`/`put`. DLQ — про «отравленные» записи, не про недоступность внешней системы.

**Самопроверка §3:**
- [ ] строки доехали в `inventory.customers_sink` (upsert по `id`);
- [ ] битый JSON в `dlq_jdbc_sink`, причина — в заголовках;
- [ ] остановка Postgres → `FAILED` (а не «проглочено»), после `start` + restart задачи — снова `RUNNING`.

---

## 4. Активное экспериментирование (AE)

Выбери минимум одно, измени **один** параметр, предскажи результат, проверь:

1. **`snapshot.mode=never`** на source — перерегистрируй и вставь новую строку. Придут ли старые
   строки? Почему это меняет поведение из §1?
2. **`pk.mode=none`** на sink — что станет с upsert? Что покажет `customers_sink` при повторном
   UPDATE той же строки?
3. **`Filter` + предикат** — добавь на source SMT `Filter` с предикатом `RecordIsTombstone`,
   чтобы sink не получал tombstone. Заработает ли `Filter` без блока `predicates`?
4. **Диплом:** замени JDBC Sink на OpenSearch sink (хост `elastic`, порт OpenSearch) — это
   ровно тот коннектор, что убирает ручного консьюмера-писателя из твоего конвейера телеметрии.

---

## Уборка

```bash
curl -s -X DELETE localhost:8083/connectors/jdbc-sink
curl -s -X DELETE localhost:8083/connectors/pg-source-flat
docker compose down -v          # снести Postgres + Connect и их тома
# топики Connect остаются под Terraform; если нужно снести — terraform destroy -target=... (осторожно)
```

## Итоговый чек-лист

- [ ] понимаю, почему RF внутренних топиков Connect должен быть 1 на одном брокере;
- [ ] отличаю снапшот (`op=r`) от стрима (`c`/`u`/`d`) и знаю, откуда tombstone у DELETE;
- [ ] развернул CDC-envelope через `ExtractNewRecordState`;
- [ ] знаю, что DLQ — только для sink и только для poison-записей, а не для сбоя внешней системы;
- [ ] знаю, что JDBC/Schema Registry — Confluent, не Apache Kafka, и ставятся в `plugin.path`.
