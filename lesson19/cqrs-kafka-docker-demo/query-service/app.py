import os
from fastapi import FastAPI, HTTPException
import psycopg
from psycopg.rows import dict_row
DB=os.environ["DATABASE_URL"]
app=FastAPI(title="CQRS Query Service", version="1.0")
@app.on_event("startup")
def startup():
    with psycopg.connect(DB) as conn:
        conn.execute("""CREATE TABLE IF NOT EXISTS order_view(
          id uuid PRIMARY KEY, customer text NOT NULL, product text NOT NULL,
          quantity int NOT NULL, status text NOT NULL, created_at timestamptz NOT NULL)""")
@app.get("/health")
def health(): return {"status":"ok","side":"query"}
@app.get("/orders")
def list_orders():
    with psycopg.connect(DB, row_factory=dict_row) as conn:
        return conn.execute("SELECT * FROM order_view ORDER BY created_at DESC").fetchall()
@app.get("/orders/{order_id}")
def get_order(order_id: str):
    with psycopg.connect(DB, row_factory=dict_row) as conn:
        row=conn.execute("SELECT * FROM order_view WHERE id=%s", (order_id,)).fetchone()
    if not row: raise HTTPException(404, "Order is not in read model yet")
    return row
