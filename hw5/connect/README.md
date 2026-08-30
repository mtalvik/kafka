# connect — CDC-тир (hw5)

Postgres (источник) + Kafka Connect / Debezium (интеграция), разнесённые по нодам,
подключение к кластеру по SASL_SSL. Топики и ACL — из `../gitops` (Terraform, RF=3,
principal `connect`), auto-create на брокере выключен.

## Порядок

Предусловия: кластер собран по `../LAB.md`; `terraform apply` в `../gitops` прошёл
(есть топики `connect-*`, `postgres.inventory.customers`, `.flat` и ACL для `User:connect`).

1. **Источник — на ноде Postgres:**
   ```bash
   docker compose -f docker-compose.postgres.yml up -d
   ```
   `postgres-init.sql` создаёт схему `inventory`, таблицу `customers` (+seed), роль
   `debezium` (LOGIN REPLICATION) и publication `dbz_publication`.

2. **Truststore — на ноду apps.** Скопировать кластерный `truststore.jks` (из сборки
   кластера, `../LAB.md`) в `./ssl/truststore.jks`. Он содержит только CA;
   `ssl.client.auth=none`, keystore клиенту не нужен.

3. **Интеграция — на ноде apps:**
   - вписать приватные адреса: брокеры в `/etc/hosts` (из `aws-lab.sh hosts`),
     `POSTGRES_PRIVATE_IP` в `connectors/debezium-postgres-source.json`.
   ```bash
   docker compose -f docker-compose.connect.yml up -d
   curl -s localhost:8083/connector-plugins | jq -r '.[].class' | grep -i postgres
   curl -s -X POST -H 'Content-Type: application/json' \
     --data @connectors/debezium-postgres-source.json localhost:8083/connectors | jq
   curl -s localhost:8083/connectors/pg-source/status | jq
   ```

4. **Проверка CDC:**
   - INSERT в `inventory.customers` на ноде Postgres;
   - читать топик `postgres.inventory.customers` (console consumer с SASL_SSL client
     config, либо Kafbat на `observe`): снапшот `op=r`, затем INSERT `op=c`.

## Отличия от учебного варианта (lesson22)
- `SASL_SSL` вместо `SASL_PLAINTEXT`; truststore обязателен.
- Principal `connect` (своя identity), не общий `bob`.
- Внутренние топики Connect RF=3 (совпадает с Terraform).
- `database.hostname` = приватный IP ноды Postgres (не localhost).
- `topic.creation.*` убран — топики предсозданы Terraform.

## Секреты
`connect-pass`, пароль Postgres и `changeit` здесь — лабораторные заглушки. Для защиты
вынести в env/secret-store; в git не коммитить реальные значения.
