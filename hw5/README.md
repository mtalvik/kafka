# hw5 — Kafka Connect + Debezium CDC

Change Data Capture: изменения таблицы PostgreSQL долетают в топик Kafka через
Debezium source-коннектор. Выполнено на защищённом трёхнодовом кластере дипломного
проекта (`kafka-telemetry-pipeline`), а не на одиночном учебном стенде: реальный
KRaft-кластер из 3 брокеров, SASL_SSL, principal `connect`, топики и ACL из Terraform.

## Что построено

```
PostgreSQL (inventory.customers, WAL/pgoutput)
      │  logical replication, publication dbz_publication
      ▼
Debezium PostgreSQL source (Kafka Connect 3.6, нода apps)
      │  SASL_SSL, User:connect
      ▼
топик postgres.inventory.customers  (RF=3, создан Terraform)
      │
      ▼
kafka-console-consumer (SASL_SSL) — Screenshot.png
```

Файлы стенда — в `connect/`:
- `docker-compose.postgres.yml` — источник (Postgres 16, `wal_level=logical`)
- `docker-compose.connect.yml` — Kafka Connect / Debezium 3.6, SASL_SSL, truststore
- `postgres-init.sql` — схема `inventory`, таблица, роль `debezium`, publication
- `connectors/debezium-postgres-source.json` — конфиг source-коннектора

Кластер (брокеры, PKI/TLS, топики, ACL) поднят как IaC в дипломном репозитории:
ansible (`ansible/`) + Terraform (`gitops/`, topics.tf/acls.tf, `User:connect`).

## Ключевые решения

- **Топики предсозданы Terraform** (auto-create на брокере выключен), RF=3.
- **SASL_SSL, truststore-only** (`ssl.client.auth=none`; keystore клиенту не нужен).
  Principal `connect` — своя identity, точечные ACL.
- **pgoutput** (встроен в Postgres); publication `dbz_publication` и роль `debezium`
  (LOGIN REPLICATION) предсозданы в `postgres-init.sql`.
- **snapshot.mode=initial**: при старте отдаёт существующие строки как `op=r`,
  далее ловит стрим (`op=c/u/d`).
- **JSON без схем** (`schemas.enable=false`) — событие читается глазами.

## Доказательство (Screenshot.png)

Статус коннектора:
```
GET /connectors/pg-source/status
  connector.state = RUNNING
  tasks[0].state  = RUNNING
```

INSERT в источник:
```sql
INSERT INTO inventory.customers (id, first_name, last_name, email)
VALUES (2001, 'Maria', 'Talvik', 'maria@example.com');
```

Чтение топика (console consumer, SASL_SSL, группа с префиксом `connect-`):
```
Processed a total of 4 messages
  op="r"  id=1001 Anne   (снапшот)
  op="r"  id=1002 Mart   (снапшот)
  op="r"  id=1003 Liis   (снапшот)
  op="c"  id=2001 Maria  (INSERT через CDC, snapshot=false, txId=751)
```

## Критерий

«Записи появились в Kafka» — INSERT в PostgreSQL пришёл в топик
`postgres.inventory.customers` событием `op="c"`, прочитан консьюмером по SASL_SSL.
Выполнено на защищённом кластере.

## Замечания по первому запуску

- Kafka pinned на 4.3.1 + `archive.apache.org` (downloads.apache.org держит только текущий патч).
- `KAFKA_HEAP_OPTS` Connect = 256m (Debezium FAQ: 256M heap тянет <10k колонок; таблица — 4).
- Console-consumer: группа с префиксом `connect-` (ACL `connect_group`), иначе `GroupAuthorizationException`.
- `--command-config` вместо `--consumer.config` (deprecated в Kafka 4.x).
