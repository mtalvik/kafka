# CQRS + Kafka: demo целиком в Docker

Учебный пример для занятия **CQRS (Command and Query Responsibility Segregation)**. На Windows устанавливается только **Docker Desktop**. Python, Kafka и PostgreSQL на Windows не нужны: всё запускается контейнерами.

## Что показывает пример

```text
                 COMMAND SIDE                          QUERY SIDE

POST :8081/orders                                  GET :8082/orders
       |                                                   ^
       v                                                   |
+----------------+     +----------+     +-----------+  +---------------+
| Command Service| --> | Write DB |     | Read DB   |<-| Query Service |
+----------------+     +----------+     +-----------+  +---------------+
       |
       | OrderCreated
       v
   +---------+       consumer        +-----------+
   |  Kafka  | --------------------> | Projector |
   +---------+                       +-----------+
                                           |
                                           +----> строит Read Model
```

**Главная идея показа:** команда записывается в write-модель. Query Service **не читает Write DB**. Он читает отдельную Read DB, которую асинхронно обновляет Kafka consumer (`projector`). Поэтому read-модель может на короткое время отставать — это наглядная eventual consistency.

## Состав контейнеров

- `cqrs-command` — Command API, порт `8081`.
- `cqrs-write-db` — PostgreSQL write model, наружу `5433`.
- `cqrs-kafka` — Apache Kafka в KRaft mode, наружу `9092`.
- `cqrs-projector` — Kafka consumer; читает `OrderCreated` и строит read model.
- `cqrs-read-db` — PostgreSQL read model, наружу `5434`.
- `cqrs-query` — Query API, порт `8082`.

## Требования

1. Windows 10/11.
2. Docker Desktop запущен.
3. PowerShell или Windows Terminal.

Ничего больше устанавливать не нужно.

## 1. Запуск

Открыть PowerShell в каталоге проекта и выполнить:

```powershell
docker compose up --build -d
```

Посмотреть контейнеры:

```powershell
docker compose ps
```

Дождитесь, пока сервисы будут `Up`, а Kafka/PostgreSQL — `healthy`.

## 2. Открыть Swagger

В браузере:

- Command API: http://localhost:8081/docs
- Query API: http://localhost:8082/docs

Это самый удобный способ показывать demo без установленного `curl`.

## 3. Демонстрация CQRS

### Шаг A. Сначала показать Query side

Откройте `http://localhost:8082/docs`, выполните `GET /orders`.

Результат в начале:

```json
[]
```

Объяснение: Query Service читает **только Read DB**.

### Шаг B. Отправить Command

Откройте `http://localhost:8081/docs` → `POST /orders` → **Try it out**:

```json
{
  "customer": "Alice",
  "product": "Kafka course",
  "quantity": 2
}
```

Ответ будет примерно таким:

```json
{
  "accepted": true,
  "orderId": "...uuid...",
  "event": "OrderCreated"
}
```

Объяснение: Command Service изменил write-модель и опубликовал событие `OrderCreated` в Kafka.

### Шаг C. Показать Kafka consumer

```powershell
docker compose logs -f projector
```

После создания заказа будут строки:

```text
EVENT -> {... OrderCreated ...}
READ MODEL updated: <order-id>
```

Нажмите `Ctrl+C`, чтобы выйти из просмотра логов — контейнер продолжит работать.

### Шаг D. Снова Query side

Повторите `GET /orders` в Query API.

Теперь заказ есть в Read Model. Это цепочка:

```text
Command -> Write DB -> Kafka -> Consumer/Projector -> Read DB -> Query
```

## 4. Показать, что базы действительно разные

### Write DB

```powershell
docker exec -it cqrs-write-db psql -U cqrs -d write_db -c "select * from orders;"
```

### Read DB

```powershell
docker exec -it cqrs-read-db psql -U cqrs -d read_db -c "select * from order_view;"
```

У таблиц разные имена и независимое хранение.

## 5. Показать события прямо в Kafka

```powershell
docker exec -it cqrs-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic order-events --from-beginning
```

Вы увидите JSON-события `OrderCreated`. Для выхода нажмите `Ctrl+C`.

## 6. Самая наглядная демонстрация eventual consistency

Остановить projector:

```powershell
docker compose stop projector
```

Создать ещё один заказ через Command API. Затем сделать `GET /orders` — нового заказа там **нет**, хотя команда уже прошла и Write DB изменена.

Проверить событие в Kafka можно командой из раздела 5.

Теперь вернуть consumer:

```powershell
docker compose start projector
```

И посмотреть лог:

```powershell
docker compose logs -f projector
```

Projector дочитает событие из Kafka. После этого `GET /orders` покажет новый заказ.

**Это ключевой момент занятия:** write-side доступен независимо от read projection; Kafka хранит событие, consumer может восстановиться и догнать поток.

## 7. Показать горизонтальное масштабирование Query side

Query service stateless, поэтому можно объяснить, что в production перед несколькими экземплярами ставится load balancer. В этом demo порт привязан к одному контейнеру, поэтому для лекции достаточно показать принцип командой:

```powershell
docker compose ps
```

и на схеме объяснить: Command и Query side масштабируются независимо в зависимости от нагрузки.

## 8. Полезные команды преподавателю

Все логи:

```powershell
docker compose logs -f
```

Только Kafka/projector:

```powershell
docker compose logs -f kafka projector
```

Перезапуск проекта:

```powershell
docker compose restart
```

Остановка:

```powershell
docker compose down
```

Полный сброс вместе с данными:

```powershell
docker compose down -v
```

После полного сброса повторный запуск:

```powershell
docker compose up --build -d
```

## 9. Сценарий показа на 10–15 минут

1. Нарисовать две стороны: **Command** и **Query**.
2. Показать пустой `GET /orders`.
3. Создать заказ через `POST /orders`.
4. Показать Write DB.
5. Показать событие `OrderCreated` в Kafka.
6. Показать логи `projector`: «consumer читает Kafka».
7. Показать Read DB.
8. Снова вызвать `GET /orders`.
9. Остановить projector и создать второй заказ.
10. Показать, что Query side ещё его не видит.
11. Запустить projector и показать, как он «догоняет» Kafka.
12. Связать увиденное с availability, eventual consistency и независимым масштабированием read/write частей.

## 10. Важное замечание для занятия

Демо намеренно упрощено. Между записью в Write DB и публикацией в Kafka нет production-grade **Transactional Outbox**. На занятии это удобно использовать как следующий вопрос: «Что будет, если БД уже закоммитилась, а отправка события в Kafka не произошла?» Типичный следующий шаг архитектуры — Outbox + CDC/relay.

## Архитектурные тезисы

- **Command** выражает намерение изменить состояние.
- **Query** не изменяет состояние и работает с оптимизированной read-моделью.
- Write и Read модели могут иметь разные схемы и даже разные технологии хранения.
- Kafka развязывает write-side и построение проекций.
- Consumer/projector может масштабироваться и восстанавливаться независимо.
- Read model является производной проекцией и допускает eventual consistency.
- CQRS не требует Kafka, но event broker хорошо демонстрирует асинхронное разделение сторон.
