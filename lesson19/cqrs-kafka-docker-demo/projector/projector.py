import json, os, time
import psycopg
from confluent_kafka import Consumer
DB=os.environ["DATABASE_URL"]
TOPIC=os.getenv("KAFKA_TOPIC","order-events")

def init_db():
    for _ in range(30):
        try:
            with psycopg.connect(DB) as conn:
                conn.execute("""CREATE TABLE IF NOT EXISTS order_view(
                  id uuid PRIMARY KEY, customer text NOT NULL, product text NOT NULL,
                  quantity int NOT NULL, status text NOT NULL, created_at timestamptz NOT NULL)""")
            return
        except Exception: time.sleep(2)
    raise RuntimeError("read-db unavailable")

init_db()
consumer=Consumer({"bootstrap.servers":os.environ["KAFKA_BOOTSTRAP_SERVERS"],
                   "group.id":os.getenv("KAFKA_GROUP_ID","order-projector"),
                   "auto.offset.reset":"earliest","enable.auto.commit":False})
consumer.subscribe([TOPIC])
print(f"Projector reads {TOPIC} and builds READ MODEL")
try:
    while True:
        msg=consumer.poll(1.0)
        if msg is None: continue
        if msg.error(): print(msg.error()); continue
        event=json.loads(msg.value())
        print("EVENT ->", event)
        if event.get("eventType") == "OrderCreated":
            with psycopg.connect(DB) as conn:
                conn.execute("""INSERT INTO order_view(id,customer,product,quantity,status,created_at)
                    VALUES (%s,%s,%s,%s,%s,%s)
                    ON CONFLICT(id) DO UPDATE SET status=EXCLUDED.status""",
                    (event["orderId"],event["customer"],event["product"],event["quantity"],event["status"],event["createdAt"]))
            consumer.commit(msg)
            print("READ MODEL updated:", event["orderId"])
finally:
    consumer.close()
