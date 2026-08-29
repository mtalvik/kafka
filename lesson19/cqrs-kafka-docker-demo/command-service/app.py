import json, os, uuid
from datetime import datetime, timezone
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
import psycopg
from confluent_kafka import Producer

DB = os.environ["DATABASE_URL"]
TOPIC = os.getenv("KAFKA_TOPIC", "order-events")
producer = Producer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"]})
app = FastAPI(title="CQRS Command Service", version="1.0")

class CreateOrder(BaseModel):
    customer: str = Field(min_length=1)
    product: str = Field(min_length=1)
    quantity: int = Field(gt=0)

@app.on_event("startup")
def startup():
    with psycopg.connect(DB) as conn:
        conn.execute("""CREATE TABLE IF NOT EXISTS orders(
            id uuid PRIMARY KEY, customer text NOT NULL, product text NOT NULL,
            quantity int NOT NULL, status text NOT NULL, created_at timestamptz NOT NULL)""")

@app.get("/health")
def health(): return {"status":"ok","side":"command"}

@app.post("/orders", status_code=202)
def create_order(cmd: CreateOrder):
    order_id = str(uuid.uuid4())
    created_at = datetime.now(timezone.utc).isoformat()
    event = {"eventType":"OrderCreated","orderId":order_id,"customer":cmd.customer,
             "product":cmd.product,"quantity":cmd.quantity,"status":"CREATED","createdAt":created_at}
    try:
        with psycopg.connect(DB) as conn:
            conn.execute("INSERT INTO orders VALUES (%s,%s,%s,%s,%s,%s)",
                         (order_id, cmd.customer, cmd.product, cmd.quantity, "CREATED", created_at))
        producer.produce(TOPIC, key=order_id, value=json.dumps(event).encode())
        producer.flush(5)
    except Exception as e:
        raise HTTPException(500, str(e))
    return {"accepted": True, "orderId": order_id, "event": "OrderCreated"}
