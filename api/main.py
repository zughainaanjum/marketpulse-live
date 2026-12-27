# API - FastAPI
# REST:
#   /api/summary   latest prices, inflation, news count per topic, batch counts
#   /api/news      latest headlines (?topic=gold)
#   /api/batches   latest batches
# WebSocket:
#   /ws   browser keeps one connection open. when a worker sends an event
#         to redis we push it to all browsers. no polling.
# Metrics:
#   /metrics   numbers for prometheus (same idea as the lab's app.py)

import asyncio
import json
import os

import psycopg2
import psycopg2.extras
import redis.asyncio as aioredis
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from prometheus_client import Gauge, make_asgi_app

app = FastAPI()
app.mount("/metrics", make_asgi_app())  # prometheus reads http://api:8000/metrics
browsers_connected = Gauge("websocket_clients", "browsers connected to /ws")
TOPICS = ["economy", "gold", "inflation", "crypto", "tech"]
clients = set()  # open websockets


def query(sql, params=None):
    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        dbname=os.getenv("POSTGRES_DB", "marketpulse"),
        user=os.getenv("POSTGRES_USER", "marketpulse"),
        password=os.getenv("POSTGRES_PASSWORD", "marketpulse"),
    )
    cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)  # rows as dicts
    cur.execute(sql, params)
    rows = [dict(row) for row in cur.fetchall()]
    conn.close()
    return rows


def get_summary():
    # newest price of each asset
    prices = query("SELECT DISTINCT ON (asset) asset, price_usd, change_24h, move_level, price_time "
                   "FROM prices ORDER BY asset, price_time DESC")
    # last 45 prices of each asset for the chart
    history = query("""
        SELECT asset, price_usd, price_time FROM (
            SELECT asset, price_usd, price_time,
                   ROW_NUMBER() OVER (PARTITION BY asset ORDER BY price_time DESC) AS n
            FROM prices) t
        WHERE n <= 45 ORDER BY price_time
    """)
    # newest year for each country
    inflation = query("SELECT DISTINCT ON (country) country, year, inflation_pct "
                      "FROM inflation ORDER BY country, year DESC")
    topics = query("SELECT topic, COUNT(*) AS n FROM news GROUP BY topic")
    batches = query("SELECT status, COUNT(*) AS n FROM batches GROUP BY status")
    last = query("SELECT MAX(updated_at) AS t FROM batches WHERE status = 'done'")[0]["t"]

    for row in prices + history:
        row["price_time"] = row["price_time"].isoformat()

    topic_count = {}
    for t in TOPICS:
        topic_count[t] = 0
    for row in topics:
        topic_count[row["topic"]] = row["n"]

    return {
        "prices": prices,
        "history": history,
        "inflation": inflation,
        "topics": topic_count,
        "total_news": sum(topic_count.values()),
        "batches": {row["status"]: row["n"] for row in batches},
        "last_update": last.isoformat() if last else None,
    }


@app.get("/api/summary")
def summary():
    return get_summary()


@app.get("/api/news")
def news(topic: str = "all", limit: int = 30):
    limit = min(limit, 200)
    if topic in TOPICS:
        rows = query("SELECT * FROM news WHERE topic = %s ORDER BY published_at DESC LIMIT %s",
                     (topic, limit))
    else:
        rows = query("SELECT * FROM news ORDER BY published_at DESC LIMIT %s", (limit,))
    for row in rows:
        row["published_at"] = row["published_at"].isoformat()
        row["updated_at"] = row["updated_at"].isoformat()
    return rows


@app.get("/api/batches")
def batches(limit: int = 20):
    rows = query("SELECT batch_id, source, status, attempts, rows_written, error, updated_at "
                 "FROM batches ORDER BY updated_at DESC LIMIT %s", (min(limit, 200),))
    for row in rows:
        row["updated_at"] = row["updated_at"].isoformat()
    return rows


@app.websocket("/ws")
async def websocket(ws: WebSocket):
    await ws.accept()
    clients.add(ws)
    browsers_connected.set(len(clients))
    try:
        # send current data first so the page is not empty
        data = await asyncio.to_thread(get_summary)
        await ws.send_json({"type": "snapshot", "summary": data})
        while True:
            await ws.receive_text()  # just wait until the browser disconnects
    except WebSocketDisconnect:
        pass
    finally:
        clients.discard(ws)
        browsers_connected.set(len(clients))


async def redis_listener():
    # runs forever: event from redis -> send to every browser
    while True:
        try:
            r = aioredis.Redis(host="redis", port=6379)
            pubsub = r.pubsub()
            await pubsub.subscribe("marketpulse.events")
            print("listening to redis")
            async for item in pubsub.listen():
                if item["type"] != "message":
                    continue
                event = json.loads(item["data"])
                data = await asyncio.to_thread(get_summary)
                for ws in list(clients):
                    try:
                        await ws.send_json({"type": "event", "event": event, "summary": data})
                    except Exception:
                        clients.discard(ws)  # tab was closed
        except Exception as e:
            print("redis error, trying again:", e)
            await asyncio.sleep(3)


tasks = []


@app.on_event("startup")
async def startup():
    tasks.append(asyncio.create_task(redis_listener()))
